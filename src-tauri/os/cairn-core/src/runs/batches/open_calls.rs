//! Open calls of a turn that a steered message or the turn's end can set aside.

use super::{detached, BatchControl};
use crate::orchestrator::Orchestrator;

/// The open calls of an orchestrator's turns that may be set aside, by key:
/// `run` calls still waiting on their batches, and inline waits (a `waitFor`
/// inside its inline budget, a sub-agent task append waiting on its tasks). A
/// steered message sets them aside so the turn reaches the tool boundary that
/// carries it (tenet 1439); the end of the turn sets them aside because their
/// answers would reach nobody. A `run` call is entered once it is known to be
/// one its turn issued itself and leaves when it answers or is dropped; an
/// inline wait is entered for as long as its [`OpenInlineWait`] lives.
#[derive(Default)]
pub struct SteerableCalls(std::sync::Mutex<std::collections::HashMap<String, SteerableEntry>>);

/// One open call, the run whose turn issued it, and the provider's id for the
/// call when the callback carried one.
struct SteerableEntry {
    run_id: String,
    tool_use_id: Option<String>,
    call: SteerableCall,
}

/// The calls of a run still open in the registry: the provider ids known, and
/// whether any open call came without one.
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
    /// A `run` call: its batch's label and its batch.
    Batch {
        label: Option<String>,
        control: std::sync::Arc<BatchControl>,
    },
    /// An inline wait, ended by firing its handle.
    Wait(std::sync::Arc<InlineWait>),
}

/// What an inline wait is waiting on, as the sender is told it was set aside.
pub enum InlineWaitKind {
    /// A `waitFor`, by its label. `duration` marks a timer, which a waking
    /// notice cuts short ([`park_open_duration_waits`]).
    WaitFor { label: String, duration: bool },
    /// A sub-agent task append, by each task's address.
    Tasks { addresses: Vec<String> },
}

/// Why an open call of a turn is set aside before it answers.
#[derive(Clone)]
pub enum SetAside {
    /// A steered message must reach the turn at its next tool boundary
    /// (tenet 1439).
    Message(crate::messages::delivery::MessageRef),
    /// The turn that made the call ended while the call was still open, so an
    /// answer on the call's socket would reach nobody. A wait is kept durably
    /// and a batch runs on detached; each reports to the job as a notice.
    TurnEnded,
    /// A waking notice Cairn sent the job is pending, so an inline `waitFor`
    /// duration leaves its inline budget now and parks, and the park ends for
    /// the notice as it lands. Only duration waits are ever set aside for it.
    Notice,
}

impl SetAside {
    /// What set the call aside, for a log line.
    pub fn describe(&self) -> String {
        match self {
            Self::Message(message) => format!("steered message {}", message.message_id),
            Self::TurnEnded => "the end of its turn".to_string(),
            Self::Notice => "a waking notice".to_string(),
        }
    }
}

/// An inline wait's handle: setting it aside records the cause in
/// `steered_by` and fires `steered`, and the wait ends as that cause says.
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

    /// Resolves once this wait is set aside, with the cause.
    pub async fn steered(&self) -> SetAside {
        loop {
            if let Some(cause) = self.steered_by.get() {
                return cause.clone();
            }
            self.steered.notified().await;
        }
    }
}

/// An inline wait entered in [`SteerableCalls`], which leaves it when dropped.
pub struct OpenInlineWait {
    calls: std::sync::Arc<SteerableCalls>,
    key: String,
    run_id: String,
    wait: std::sync::Arc<InlineWait>,
}

impl OpenInlineWait {
    /// Resolves once this wait is set aside, with the cause: a steered message,
    /// including one already waiting when the wait opened, or its turn's end.
    /// A duration wait is also set aside for a waking notice already pending
    /// when it opened, so a notice that reached the turn mid-turn does not
    /// cost it its inline budget.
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
        // A sibling duration that opened first may have found its turn still
        // issuing calls and gone on waiting; the notice is for the turn, so
        // every open duration parks with this one.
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

    /// What this wait was already set aside for, if anything, without waiting.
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

    /// Enter an inline wait of `run_id`'s turn until the returned handle drops.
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

    /// Whether a call of `run_id`'s turn is still open: its process may yet
    /// have to carry that call's answer, or set it aside.
    pub fn has_open(&self, run_id: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|entry| entry.run_id == run_id)
    }

    /// The calls of `run_id` still open, by provider id where known.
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

/// What setting aside a run's open calls did to them.
#[derive(Debug, Default)]
pub struct Steering {
    /// Each `run` call answered early, by its batch's address beneath its
    /// owner's home, which the sender can read.
    pub detached: Vec<String>,
    /// Each `run` call left to answer in its own time, and why.
    pub kept: Vec<crate::messages::delivery::UnsteeredCall>,
    /// Each inline `waitFor` ended, by its label.
    pub ended_waits: Vec<String>,
    /// Each sub-agent task whose inline wait was set aside, by its address.
    pub set_aside_tasks: Vec<String>,
    /// Each `run` call asked to detach whose provider id is known, as
    /// `(tool_use_id, request_id)`: what the end-of-turn settlement reads its
    /// batch's state by.
    pub detaching: std::collections::BTreeMap<String, String>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Steering {
    /// Whether the run had no open call to steer at all.
    pub fn is_empty(&self) -> bool {
        self.detached.is_empty()
            && self.kept.is_empty()
            && self.ended_waits.is_empty()
            && self.set_aside_tasks.is_empty()
    }
}

/// Set aside every open call of `run_id`'s turn that runs on by itself, for
/// `cause`: a steered message (tenet 1439), so the turn reaches the tool
/// boundary that carries the message instead of waiting out a declared timeout
/// or an inline budget, or the end of the turn itself, after which an answer on
/// the call's socket would reach nobody. Each `run` call answers now with its
/// batch's handle, and its batch keeps running detached exactly as a call that
/// cannot take its answer leaves it; a batch still waiting for a machine keeps
/// its place in the queue. Each inline `waitFor` ends for a message, or
/// becomes a durable wait whose result reaches the job as a notice when its
/// turn ended, and each inline task wait answers while its tasks run on and
/// report by notice. Reports each set-aside batch's address beneath its
/// owner's home, which a sender can read, each wait and task set aside, and
/// each call it left, with why and since when.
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

/// Cut short every open inline `waitFor` duration of `run_id`'s turn for a
/// waking notice pending for its job: each leaves its inline budget now and
/// parks, and the park ends with `superseded_by_notice` as it lands
/// ([`crate::messages::delivery::steer_park_for_waiting_wake`]). Parking is what
/// delivers the notice, through the resume that follows. Every other open call
/// is left alone. Returns the labels of the waits it cut short.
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

/// How many of `run_id`'s registered open calls are inline `waitFor`
/// durations, and whether any other call is registered beside them.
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

/// Check after publishing the registration: a send missed by this read can
/// already see the open call. Only check calls whose callback boundary can
/// deliver the message to the model; programmatic replies cannot claim it.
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
