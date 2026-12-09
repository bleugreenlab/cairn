//! Facts republish themselves when what they describe changes. Emitters send a
//! [`FactsInput`] naming what moved; the worker maps it to the open requests
//! whose facts read it and recomputes each through
//! [`super::publish`], which writes a version only for a change the card
//! prints or the operator authorises. No timer polls: the material inputs are
//! events (a link attaching or detaching, a containment re-measurement, the
//! drain set, main advancing, a check settling, a slot or MCP configuration
//! write), and the acceptance recomputes at the press whatever the worker
//! missed. The scratch head is deliberately not an input: it is immaterial.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
use cairn_db::storage::requests as store;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::orchestrator::Orchestrator;

/// What moved, as an emitter knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FactsInput {
    /// An executor's link, health or containment measurement, by stable id.
    Executor(String),
    /// The fleet's drain set.
    Drains,
    /// A project's default bookmark moved in the store. Emitted only after the
    /// move, so a recomputation reads the new tip.
    ProjectMain(String),
    /// A check verdict settled.
    MainChecks,
    /// A secret slot's stored value or an MCP server's configuration.
    SecretSlots,
    /// Every open request, once at startup.
    Sweep,
}

/// Each request is recomputed at most once per interval, and always once more
/// after the last signal. The inputs change rarely; this guards a reconnect
/// or re-measurement loop, capping one request at 30 recomputations a minute
/// while keeping the card within a glance of the machine. Correctness never
/// depends on it: the acceptance recomputes at the press.
pub(crate) const INTERVAL: Duration = Duration::from_secs(2);

static SENDER: OnceLock<mpsc::UnboundedSender<FactsInput>> = OnceLock::new();

/// Every signal sent in this test process, so an emitter's test can assert
/// when it signalled. Filter by the id an input carries: tests share it.
#[cfg(test)]
static SIGNALLED: std::sync::Mutex<Vec<FactsInput>> = std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn signalled() -> Vec<FactsInput> {
    SIGNALLED.lock().unwrap().clone()
}

/// Tell the worker something moved. Never blocks, and is a no-op before the
/// worker runs (a test, or a host that runs no operator requests).
pub(crate) fn signal(input: FactsInput) {
    #[cfg(test)]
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

/// The per-request rate limit: the leading signal runs at once, later ones
/// within the interval collapse into one trailing run.
#[derive(Debug, Default)]
pub(crate) struct Coalescer {
    slots: HashMap<String, Slot>,
}

impl Coalescer {
    /// Whether `id` runs now; otherwise it is due at the end of its interval.
    pub(crate) fn signal(&mut self, id: &str, now: Instant) -> bool {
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

    /// When the next trailing run is due.
    pub(crate) fn next_due(&self) -> Option<Instant> {
        self.slots
            .values()
            .filter(|slot| slot.due)
            .map(|slot| slot.last + INTERVAL)
            .min()
    }

    /// The requests whose trailing run is due at `now`, each starting a new
    /// interval. Idle slots past their interval are forgotten.
    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<String> {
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

/// Hosts call this once beside the request outbox's delivery worker.
pub(crate) fn spawn(orch: Orchestrator) {
    let (sender, mut receiver) = mpsc::unbounded_channel();
    if SENDER.set(sender).is_err() {
        return;
    }
    signal(FactsInput::Sweep);
    // A rebuild card prints check verdicts.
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
            // A machine attaching or being re-measured, and startup, are
            // when an acceptance a restart interrupted can be carried.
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

/// The open requests whose facts read what `input` names.
pub(crate) async fn concerned(orch: &Orchestrator, input: &FactsInput) -> Vec<String> {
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

/// Recompute one request's facts under the publish rule.
pub(crate) async fn recompute(orch: &Orchestrator, id: &str) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_burst_runs_the_leading_signal_and_one_trailing_run() {
        let start = Instant::now();
        let mut coalescer = Coalescer::default();
        let mut runs = Vec::new();
        // Fifty link flaps within one second.
        for flap in 0..50u64 {
            let at = start + Duration::from_millis(flap * 20);
            if coalescer.signal("r", at) {
                runs.push(at);
            }
            runs.extend(coalescer.take_due(at).into_iter().map(|_| at));
        }
        let last_flap = start + Duration::from_millis(49 * 20);
        assert_eq!(
            runs,
            vec![start],
            "only the leading flap ran inside the burst"
        );
        let due = coalescer.next_due().expect("a trailing run is due");
        assert_eq!(due, start + INTERVAL);
        assert!(due > last_flap);
        assert_eq!(coalescer.take_due(due), vec!["r".to_string()]);
        runs.push(due);
        // At most ceil(1s / 2s) + 1 runs, and exactly one after the last flap.
        assert!(runs.len() <= 2);
        assert_eq!(runs.iter().filter(|at| **at > last_flap).count(), 1);
        assert_eq!(coalescer.next_due(), None);
        // Quiet afterwards: the slot is forgotten and the next signal leads.
        assert!(coalescer.take_due(due + INTERVAL).is_empty());
        assert!(coalescer.signal("r", due + INTERVAL * 2));
    }
}
