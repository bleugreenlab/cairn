//! The host's own record that it is serving a tool call for a run.
//!
//! A provider can reach Cairn's gateway without announcing a tool item of its
//! own: a Codex agent's `functions.exec` cell calls `read`, `write` and `run`
//! directly, so the provider's event stream says nothing while the host works.
//! Whatever supervises that provider's silence still has to know the provider is
//! waiting on the host. A backend registers a [`HostCallWitness`] for its run;
//! the gateway opens a [`HostCallGuard`] for every call it serves, and the guard
//! reports the answer when it drops, which includes a call dropped unanswered.
//!
//! The same supervision has to hear when Cairn itself settles one of the run's
//! turns. A provider can keep its own turn open after Cairn is done with it (a
//! terminal artifact interrupts it at a tool boundary), so the provider's
//! stream cannot be the only thing that disarms a lease. A backend registers a
//! [`TurnSettleWitness`] and the host tells it the moment it settles a turn.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, Weak};

/// One witness per run at a time, held weakly so a backend that goes away
/// simply stops being told.
pub struct RunWitnesses<W: ?Sized> {
    witnesses: Mutex<HashMap<String, Weak<W>>>,
}

impl<W: ?Sized> Default for RunWitnesses<W> {
    fn default() -> Self {
        Self {
            witnesses: Mutex::new(HashMap::new()),
        }
    }
}

impl<W: ?Sized> RunWitnesses<W> {
    /// Make `witness` the one told about `run_id`, replacing any other.
    pub fn register(&self, run_id: &str, witness: Weak<W>) {
        if let Ok(mut witnesses) = self.witnesses.lock() {
            witnesses.insert(run_id.to_string(), witness);
        }
    }

    /// Withdraw `witness` from `run_id`, leaving a witness that replaced it.
    pub fn unregister(&self, run_id: &str, witness: &Weak<W>) {
        if let Ok(mut witnesses) = self.witnesses.lock() {
            if witnesses
                .get(run_id)
                .is_some_and(|current| Weak::ptr_eq(current, witness))
            {
                witnesses.remove(run_id);
            }
        }
    }

    fn get(&self, run_id: &str) -> Option<Weak<W>> {
        self.witnesses.lock().ok()?.get(run_id).cloned()
    }
}

/// Told when Cairn settles one of its run's turns while the process lives on.
pub trait TurnSettleWitness: Send + Sync {
    /// Cairn settled `cairn_turn_id` on this run (complete, yielded, failed or
    /// interrupted). A lease armed for that turn is disarmed with `reason`; one
    /// armed for any other turn is left alone.
    fn turn_settled(&self, cairn_turn_id: &str, reason: &str);
}

pub type TurnSettleWitnesses = RunWitnesses<dyn TurnSettleWitness>;

impl RunWitnesses<dyn TurnSettleWitness> {
    /// Tell `run_id`'s witness that Cairn settled `cairn_turn_id`.
    pub fn settle(&self, run_id: &str, cairn_turn_id: &str, reason: &str) {
        if let Some(witness) = self.get(run_id).and_then(|weak| weak.upgrade()) {
            witness.turn_settled(cairn_turn_id, reason);
        }
    }
}

/// Told when the host starts and finishes serving a tool call for its run.
pub trait HostCallWitness: Send + Sync {
    /// The host began serving `call_id`. Returns the scope the call was taken
    /// under (for Codex, the provider turn), or `None` when the witness has
    /// nothing live to attribute it to and will not hear of it again.
    fn call_started(&self, call_id: &str) -> Option<String>;

    /// The host answered or dropped `call_id`, which was taken under `scope`.
    /// A witness whose scope has since ended must ignore it.
    fn call_answered(&self, call_id: &str, scope: &str);
}

/// The witnesses registered per run, one per run at a time.
#[derive(Default)]
pub struct HostCallWitnesses {
    witnesses: RunWitnesses<dyn HostCallWitness>,
    sequence: AtomicU64,
}

impl HostCallWitnesses {
    /// Make `witness` the one told about `run_id`'s calls, replacing any other.
    pub fn register(&self, run_id: &str, witness: Weak<dyn HostCallWitness>) {
        self.witnesses.register(run_id, witness);
    }

    /// Withdraw `witness` from `run_id`, leaving a witness that replaced it.
    pub fn unregister(&self, run_id: &str, witness: &Weak<dyn HostCallWitness>) {
        self.witnesses.unregister(run_id, witness);
    }

    /// Begin serving a call for `run_id`. The returned guard reports the answer
    /// when it drops; `None` when nothing is watching the run.
    ///
    /// The call id is the provider's tool use id with a host sequence number,
    /// so two calls one exec cell makes concurrently stay distinct.
    pub fn serve(&self, run_id: &str, tool_use_id: Option<&str>) -> Option<HostCallGuard> {
        let witness = self.witnesses.get(run_id)?;
        let live = witness.upgrade()?;
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let call_id = format!("{}#host-{sequence}", tool_use_id.unwrap_or("call"));
        let scope = live.call_started(&call_id)?;
        Some(HostCallGuard {
            witness,
            call_id,
            scope,
        })
    }
}

/// A call the host is serving. Dropping it reports the answer.
pub struct HostCallGuard {
    witness: Weak<dyn HostCallWitness>,
    call_id: String,
    scope: String,
}

impl HostCallGuard {
    pub fn call_id(&self) -> &str {
        &self.call_id
    }
}

impl Drop for HostCallGuard {
    fn drop(&mut self) {
        if let Some(witness) = self.witness.upgrade() {
            witness.call_answered(&self.call_id, &self.scope);
        }
    }
}

/// Time from the persisted assistant event's creation timestamp (stream-open
/// time for Claude), or the latest preceding sibling result, whichever is later.
pub const CALLBACK_ARRIVAL_BOUND_SECS: i64 = 450;

pub const CALLBACK_NEAR_BOUND_SECS: i64 = CALLBACK_ARRIVAL_BOUND_SECS - 60;

/// Earlier calls in the same assistant message may hold a serial client's
/// dispatch queue. A missing answer is different from a late answer: until it
/// arrives, there is no eligible clock for its later siblings.
pub fn callback_eligible_since(
    issued_at: i64,
    preceding_answers: impl IntoIterator<Item = Option<i64>>,
) -> Option<i64> {
    preceding_answers
        .into_iter()
        .try_fold(issued_at, |since, answered_at| {
            answered_at.map(|answered_at| since.max(answered_at))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn serial_queue_time_is_not_counted_against_callback_delivery() {
        assert_eq!(callback_eligible_since(100, []), Some(100));
        assert_eq!(callback_eligible_since(100, [None]), None);
        assert_eq!(
            callback_eligible_since(100, [Some(80), Some(900)]),
            Some(900)
        );
        assert_eq!(callback_eligible_since(100, [Some(900), None]), None);
    }

    #[derive(Default)]
    struct Recording {
        scope: Option<String>,
        events: Mutex<Vec<String>>,
    }

    impl HostCallWitness for Recording {
        fn call_started(&self, call_id: &str) -> Option<String> {
            self.events.lock().unwrap().push(format!("start {call_id}"));
            self.scope.clone()
        }
        fn call_answered(&self, call_id: &str, scope: &str) {
            self.events
                .lock()
                .unwrap()
                .push(format!("answer {call_id} in {scope}"));
        }
    }

    fn witness(scope: Option<&str>) -> Arc<Recording> {
        Arc::new(Recording {
            scope: scope.map(str::to_string),
            ..Default::default()
        })
    }

    #[test]
    fn a_served_call_reports_its_answer_when_the_guard_drops() {
        let registry = HostCallWitnesses::default();
        let recording = witness(Some("turn-1"));
        let weak: Weak<dyn HostCallWitness> = Arc::downgrade(&recording) as _;
        registry.register("run-1", weak);

        let guard = registry.serve("run-1", Some("exec-7")).expect("watched");
        let call_id = guard.call_id().to_string();
        assert_eq!(
            *recording.events.lock().unwrap(),
            [format!("start {call_id}")]
        );
        drop(guard);
        assert_eq!(
            *recording.events.lock().unwrap(),
            [
                format!("start {call_id}"),
                format!("answer {call_id} in turn-1")
            ]
        );
    }

    #[test]
    fn concurrent_calls_with_one_tool_use_id_stay_distinct() {
        let registry = HostCallWitnesses::default();
        let recording = witness(Some("turn-1"));
        registry.register("run-1", Arc::downgrade(&recording) as _);
        let first = registry.serve("run-1", Some("exec-7")).unwrap();
        let second = registry.serve("run-1", Some("exec-7")).unwrap();
        assert_ne!(first.call_id(), second.call_id());
    }

    #[test]
    fn an_unwatched_run_or_unscoped_witness_serves_without_a_guard() {
        let registry = HostCallWitnesses::default();
        assert!(registry.serve("run-1", None).is_none());

        let idle = witness(None);
        registry.register("run-1", Arc::downgrade(&idle) as _);
        assert!(registry.serve("run-1", None).is_none());

        let gone = witness(Some("turn-1"));
        registry.register("run-2", Arc::downgrade(&gone) as _);
        drop(gone);
        assert!(registry.serve("run-2", None).is_none());
    }

    #[test]
    fn unregistering_a_replaced_witness_leaves_its_successor() {
        let registry = HostCallWitnesses::default();
        let old = witness(Some("turn-1"));
        let new = witness(Some("turn-2"));
        let old_weak: Weak<dyn HostCallWitness> = Arc::downgrade(&old) as _;
        registry.register("run-1", old_weak.clone());
        registry.register("run-1", Arc::downgrade(&new) as _);

        registry.unregister("run-1", &old_weak);
        let guard = registry
            .serve("run-1", None)
            .expect("successor still watches");
        drop(guard);
        assert!(old.events.lock().unwrap().is_empty());
        assert_eq!(new.events.lock().unwrap().len(), 2);
    }

    impl TurnSettleWitness for Recording {
        fn turn_settled(&self, cairn_turn_id: &str, reason: &str) {
            self.events
                .lock()
                .unwrap()
                .push(format!("settled {cairn_turn_id} {reason}"));
        }
    }

    #[test]
    fn a_settlement_reaches_only_the_run_s_live_witness() {
        let registry = TurnSettleWitnesses::default();
        registry.settle("run-1", "turn-1", "turn_settled");

        let recording = witness(None);
        let weak: Weak<dyn TurnSettleWitness> = Arc::downgrade(&recording) as _;
        registry.register("run-1", weak.clone());
        registry.settle("run-2", "turn-9", "turn_settled");
        registry.settle("run-1", "turn-1", "turn_settled");
        assert_eq!(
            *recording.events.lock().unwrap(),
            ["settled turn-1 turn_settled"]
        );

        registry.unregister("run-1", &weak);
        registry.settle("run-1", "turn-2", "turn_settled");
        assert_eq!(recording.events.lock().unwrap().len(), 1);
    }
}
