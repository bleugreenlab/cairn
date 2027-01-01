use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
use cairn_db::storage::requests as store;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum FactsInput {
    Executor(String),
    Drains,
    ProjectMain(String),
    MainChecks,
    SecretSlots,
    Sweep,
}

#[doc(hidden)]
pub const INTERVAL: Duration = Duration::from_secs(2);

static SENDER: OnceLock<mpsc::UnboundedSender<FactsInput>> = OnceLock::new();

#[cfg(any(test, feature = "test-utils"))]
static SIGNALLED: std::sync::Mutex<Vec<FactsInput>> = std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn signalled() -> Vec<FactsInput> {
    SIGNALLED.lock().unwrap().clone()
}

pub(crate) fn signal(input: FactsInput) {
    #[cfg(any(test, feature = "test-utils"))]
    SIGNALLED.lock().unwrap().push(input.clone());
    if let Some(sender) = SENDER.get() {
        let _ = sender.send(input);
    }
}

#[derive(Debug, Clone, Copy)]
struct Slot {
    last: Instant,
    due: bool,
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Coalescer {
    slots: HashMap<String, Slot>,
}

impl Coalescer {
    pub fn signal(&mut self, id: &str, now: Instant) -> bool {
        match self.slots.get_mut(id) {
            Some(slot) if slot.due || now < slot.last + INTERVAL => {
                slot.due = true;
                false
            }
            Some(slot) => {
                slot.last = now;
                true
            }
            None => {
                self.slots.insert(
                    id.to_string(),
                    Slot {
                        last: now,
                        due: false,
                    },
                );
                true
            }
        }
    }

    pub fn next_due(&self) -> Option<Instant> {
        self.slots
            .values()
            .filter(|slot| slot.due)
            .map(|slot| slot.last + INTERVAL)
            .min()
    }

    pub fn take_due(&mut self, now: Instant) -> Vec<String> {
        let mut due = Vec::new();
        self.slots.retain(|id, slot| {
            if now < slot.last + INTERVAL {
                return true;
            }
            if slot.due {
                slot.due = false;
                slot.last = now;
                due.push(id.clone());
                return true;
            }
            false
        });
        due.sort();
        due
    }
}

pub(crate) fn spawn(orch: Orchestrator) {
    let (sender, mut receiver) = mpsc::unbounded_channel();
    if SENDER.set(sender).is_err() {
        return;
    }
    signal(FactsInput::Sweep);
    cairn_common::task::spawn(async {
        let mut settled = crate::execution::checks::requests::subscribe_settlements();
        while settled.changed().await.is_ok() {
            signal(FactsInput::MainChecks);
        }
    });
    cairn_common::task::spawn(async move {
        let mut coalescer = Coalescer::default();
        loop {
            let next = coalescer.next_due();
            let input = tokio::select! {
                input = receiver.recv() => match input {
                    Some(input) => Some(input),
                    None => return,
                },
                () = async {
                    match next {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => None,
            };
            let now = Instant::now();
            let mut run = Vec::new();
            if matches!(input, Some(FactsInput::Executor(_) | FactsInput::Sweep)) {
                let orch = orch.clone();
                cairn_common::task::spawn(async move {
                    orch.fleet.await_restart_adoptions_loaded().await;
                    if let Err(error) = super::carry::sweep(&orch).await {
                        let error = super::scrub_text(error);
                        tracing::warn!(%error, "operator request carry sweep failed");
                    }
                });
            }
            if let Some(input) = input {
                for id in concerned(&orch, &input).await {
                    if coalescer.signal(&id, now) {
                        run.push(id);
                    }
                }
            }
            run.extend(coalescer.take_due(now));
            for id in run {
                recompute(&orch, &id).await;
            }
        }
    });
}

#[doc(hidden)]
pub async fn concerned(orch: &Orchestrator, input: &FactsInput) -> Vec<String> {
    let kind = match input {
        FactsInput::Executor(_) => Some(RequestKind::FencedCommand),
        FactsInput::Drains => Some(RequestKind::LiftDrain),
        FactsInput::ProjectMain(_) | FactsInput::MainChecks => Some(RequestKind::Rebuild),
        FactsInput::SecretSlots => Some(RequestKind::SecretSlot),
        FactsInput::Sweep => None,
    };
    let filter = RequestFilter {
        status: Some(RequestState::Open),
        kind,
        ..RequestFilter::default()
    };
    let open = match store::list_requests(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &filter,
        None,
    )
    .await
    {
        Ok(open) => open,
        Err(error) => {
            tracing::warn!(%error, "operator request facts republish could not list open requests");
            return vec![];
        }
    };
    open.into_iter()
        .filter(|request| match input {
            FactsInput::Executor(executor_id) => {
                super::fenced_command::decode_act(request.target.as_deref())
                    .is_ok_and(|act| &act.executor_id == executor_id)
            }
            _ => true,
        })
        .map(|request| request.id)
        .collect()
}

#[doc(hidden)]
pub async fn recompute(orch: &Orchestrator, id: &str) {
    let request = match store::get_request(&orch.db.local, id).await {
        Ok(Some(request)) if request.state == RequestState::Open => request,
        Ok(_) => return,
        Err(error) => {
            tracing::warn!(request_id = %id, %error, "operator request facts republish could not read the request");
            return;
        }
    };
    let Ok(adapter) = super::consumer(orch, request.kind).await else {
        return;
    };
    if let Err(error) = super::publish(orch, &request, adapter.as_ref()).await {
        let error = super::scrub_text(error);
        tracing::debug!(request_id = %id, %error, "operator request facts republish failed");
    }
}
