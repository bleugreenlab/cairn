use super::{detached, BatchControl};
use crate::orchestrator::Orchestrator;

#[derive(Default)]
pub struct SteerableCalls(std::sync::Mutex<std::collections::HashMap<String, SteerableEntry>>);

struct SteerableEntry {
    run_id: String,
    tool_use_id: Option<String>,
    call: SteerableCall,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StillOpen {
    pub ids: std::collections::BTreeSet<String>,
    pub unidentified: bool,
}

impl StillOpen {
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty() && !self.unidentified
    }
}

#[derive(Clone)]
enum SteerableCall {
    Batch {
        label: Option<String>,
        control: std::sync::Arc<BatchControl>,
    },
    Wait(std::sync::Arc<InlineWait>),
}

pub enum InlineWaitKind {
    WaitFor { label: String, duration: bool },
    Tasks { addresses: Vec<String> },
}

#[derive(Clone)]
pub enum SetAside {
    Message(crate::messages::delivery::MessageRef),
    TurnEnded,
    Notice,
}

impl SetAside {
    pub fn describe(&self) -> String {
        match self {
            Self::Message(message) => format!("steered message {}", message.message_id),
            Self::TurnEnded => "the end of its turn".to_string(),
            Self::Notice => "a waking notice".to_string(),
        }
    }
}

struct InlineWait {
    what: InlineWaitKind,
    steered_by: std::sync::OnceLock<SetAside>,
    steered: tokio::sync::Notify,
}

impl InlineWait {
    fn steer(&self, cause: &SetAside) {
        let _ = self.steered_by.set(cause.clone());
        self.steered.notify_one();
    }

    fn is_duration(&self) -> bool {
        matches!(self.what, InlineWaitKind::WaitFor { duration: true, .. })
    }

    pub async fn steered(&self) -> SetAside {
        loop {
            if let Some(cause) = self.steered_by.get() {
                return cause.clone();
            }
            self.steered.notified().await;
        }
    }
}

pub struct OpenInlineWait {
    calls: std::sync::Arc<SteerableCalls>,
    key: String,
    run_id: String,
    wait: std::sync::Arc<InlineWait>,
}

impl OpenInlineWait {
    pub async fn steered(&self, orch: &Orchestrator, model_facing: bool) -> SetAside {
        tokio::select! {
            biased;
            cause = self.wait.steered() => return cause,
            pending = self.pending_at_open(orch, model_facing) => {
                if let Some(cause) = pending {
                    self.wait.steer(&cause);
                }
            }
        }
        self.wait.steered().await
    }

    async fn pending_at_open(&self, orch: &Orchestrator, model_facing: bool) -> Option<SetAside> {
        if model_facing {
            if let Some(message) = pending_steer_at_open(orch, &self.run_id).await {
                return Some(SetAside::Message(message));
            }
        }
        if !self.wait.is_duration() {
            return None;
        }
        match crate::messages::delivery::waking_notice_for_inline_durations(orch, &self.run_id)
            .await
        {
            Ok(found) => found.map(|_| {
                park_open_duration_waits(orch, &self.run_id);
                SetAside::Notice
            }),
            Err(error) => {
                log::warn!(
                    "could not look for a waking notice at a duration wait's opening for run {}: {error}",
                    self.run_id
                );
                None
            }
        }
    }

    pub fn set_aside_cause(&self) -> Option<SetAside> {
        self.wait.steered_by.get().cloned()
    }
}

impl Drop for OpenInlineWait {
    fn drop(&mut self) {
        self.calls.close(&self.key);
    }
}

impl SteerableCalls {
    pub fn open(
        &self,
        run_id: &str,
        tool_use_id: Option<String>,
        label: Option<String>,
        control: &std::sync::Arc<BatchControl>,
    ) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).insert(
            control.request_id.clone(),
            SteerableEntry {
                run_id: run_id.to_string(),
                tool_use_id,
                call: SteerableCall::Batch {
                    label,
                    control: control.clone(),
                },
            },
        );
    }

    pub fn open_wait(
        self: &std::sync::Arc<Self>,
        run_id: &str,
        tool_use_id: Option<String>,
        what: InlineWaitKind,
    ) -> OpenInlineWait {
        let key = uuid::Uuid::new_v4().to_string();
        let wait = std::sync::Arc::new(InlineWait {
            what,
            steered_by: std::sync::OnceLock::new(),
            steered: tokio::sync::Notify::new(),
        });
        self.0.lock().unwrap_or_else(|p| p.into_inner()).insert(
            key.clone(),
            SteerableEntry {
                run_id: run_id.to_string(),
                tool_use_id: tool_use_id.filter(|id| !id.is_empty()),
                call: SteerableCall::Wait(wait.clone()),
            },
        );
        OpenInlineWait {
            calls: self.clone(),
            key,
            run_id: run_id.to_string(),
            wait,
        }
    }

    pub fn close(&self, key: &str) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).remove(key);
    }

    fn of_run(&self, run_id: &str) -> Vec<(Option<String>, SteerableCall)> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|entry| entry.run_id == run_id)
            .map(|entry| (entry.tool_use_id.clone(), entry.call.clone()))
            .collect()
    }

    pub fn has_open(&self, run_id: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|entry| entry.run_id == run_id)
    }

    pub fn still_open(&self, run_id: &str) -> StillOpen {
        let mut open = StillOpen::default();
        for entry in self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|entry| entry.run_id == run_id)
        {
            match &entry.tool_use_id {
                Some(id) => {
                    open.ids.insert(id.clone());
                }
                None => open.unidentified = true,
            }
        }
        open
    }
}

#[derive(Debug, Default)]
pub struct Steering {
    pub detached: Vec<String>,
    pub kept: Vec<crate::messages::delivery::UnsteeredCall>,
    pub ended_waits: Vec<String>,
    pub set_aside_tasks: Vec<String>,
    pub detaching: std::collections::BTreeMap<String, String>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Steering {
    pub fn is_empty(&self) -> bool {
        self.detached.is_empty()
            && self.kept.is_empty()
            && self.ended_waits.is_empty()
            && self.set_aside_tasks.is_empty()
    }
}

pub(crate) fn set_aside_open_calls(
    orch: &Orchestrator,
    run_id: &str,
    cause: &SetAside,
) -> Steering {
    let mut steering = Steering::default();
    for (tool_use_id, call) in orch.steerable_calls().of_run(run_id) {
        let (label, control) = match call {
            SteerableCall::Batch { label, control } => (label, control),
            SteerableCall::Wait(wait) => {
                wait.steer(cause);
                match &wait.what {
                    InlineWaitKind::WaitFor { label, .. } => {
                        steering.ended_waits.push(label.clone())
                    }
                    InlineWaitKind::Tasks { addresses } => {
                        steering.set_aside_tasks.extend(addresses.iter().cloned())
                    }
                }
                continue;
            }
        };
        let steered = control.steer(cause);
        if let (Ok(()), Some(tool_use_id)) = (&steered, tool_use_id) {
            steering
                .detaching
                .insert(tool_use_id, control.request_id.clone());
        }
        match steered {
            Ok(()) => steering
                .detached
                .push(match control.owner().and_then(|owner| owner.home) {
                    Some(home) => detached::batch_uri_under(
                        &home,
                        control.ledger.number(),
                        &control.request_id,
                    ),
                    None => control.handle(),
                }),
            Err(why) => steering
                .kept
                .push(crate::messages::delivery::UnsteeredCall {
                    label: label.unwrap_or_else(|| "run".to_string()),
                    why: why.to_string(),
                    queued: control.unplaced().is_some(),
                    since_ms: control.arrived_ms,
                }),
        }
    }
    steering
}

pub fn park_open_duration_waits(orch: &Orchestrator, run_id: &str) -> Vec<String> {
    let mut parked = Vec::new();
    for (_, call) in orch.steerable_calls.of_run(run_id) {
        let SteerableCall::Wait(wait) = call else {
            continue;
        };
        if let InlineWaitKind::WaitFor {
            label,
            duration: true,
        } = &wait.what
        {
            wait.steer(&SetAside::Notice);
            parked.push(label.clone());
        }
    }
    parked
}

pub fn open_duration_waits(orch: &Orchestrator, run_id: &str) -> (usize, bool) {
    let (mut durations, mut others) = (0, false);
    for (_, call) in orch.steerable_calls.of_run(run_id) {
        match call {
            SteerableCall::Wait(wait) if wait.is_duration() => durations += 1,
            _ => others = true,
        }
    }
    (durations, others)
}

// WHY: callers check only after registering the call, so a send this read misses
// already sees the open call; programmatic replies cannot deliver it to the model.
pub async fn pending_steer_at_open(
    orch: &Orchestrator,
    run_id: &str,
) -> Option<crate::messages::delivery::MessageRef> {
    match crate::messages::delivery::waiting_steered_message_for_run(orch, run_id).await {
        Ok(found) => found.map(|(_, message)| message),
        Err(error) => {
            log::warn!(
                "could not look for a steered message at call opening for run {run_id}: {error}"
            );
            None
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn set_aside_open_calls_for_test(
    orch: &Orchestrator,
    run_id: &str,
    cause: &SetAside,
) -> Steering {
    set_aside_open_calls(orch, run_id, cause)
}

#[cfg(any(test, feature = "test-utils"))]
impl SteerableCalls {
    pub fn is_empty_for_run(&self, run_id: &str) -> bool {
        self.of_run(run_id).is_empty()
    }
}
