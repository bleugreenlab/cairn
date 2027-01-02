use std::panic::Location;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use super::super::LocalDb;
use super::report::CheckpointReport;

pub const CHECKPOINT_LIFECYCLE_HEARTBEAT: Duration = Duration::from_secs(1);

pub(in crate::storage::local_db) const CHECKPOINT_LIFECYCLE_PREFIX: &str = "checkpoint_lifecycle ";

pub(in crate::storage::local_db) struct CheckpointObserver {
    owner_id: uuid::Uuid,
    state: Mutex<ObserverState>,
    #[cfg(test)]
    pub(in crate::storage::local_db) lines: Mutex<Vec<String>>,
}

#[derive(Default)]
struct ObserverState {
    active: Option<ObservedPass>,
    stopped: bool,
}

#[derive(Clone, Copy)]
struct ObservedPass {
    id: uuid::Uuid,
    origin: &'static Location<'static>,
    unix_ms: i64,
    started: tokio::time::Instant,
}

impl CheckpointObserver {
    fn new() -> Self {
        Self {
            owner_id: uuid::Uuid::new_v4(),
            state: Mutex::new(ObserverState::default()),
            #[cfg(test)]
            lines: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, ObserverState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn emit(
        &self,
        event: &str,
        pass: Option<&ObservedPass>,
        outcome: &str,
        log_bytes: u64,
        in_engine: bool,
        report: Option<&CheckpointReport>,
    ) {
        let mut event = serde_json::json!({
            "version": 1,
            "event": event,
            "owner_id": self.owner_id.to_string(),
            "unix_ms": chrono::Utc::now().timestamp_millis(),
            "phase": pass.map_or_else(
                || "monitor".to_string(),
                |pass| format!("{}:{}", pass.origin.file(), pass.origin.line()),
            ),
            "pass_id": pass.map(|pass| pass.id.to_string()),
            "started_unix_ms": pass.map(|pass| pass.unix_ms),
            "elapsed_ms": pass.map_or(0, |pass| {
                pass.started.elapsed().as_millis().min(u64::MAX as u128) as u64
            }),
            "log_bytes": log_bytes,
            "outcome": outcome,
            "in_engine": in_engine,
        });
        if let Some((report, gate)) =
            report.and_then(|report| report.gate.as_ref().map(|gate| (report, gate)))
        {
            event["gate_closed_ms"] = serde_json::json!(gate.closed.as_millis() as u64);
            event["drain_ms"] = serde_json::json!(report.drain.waited.as_millis() as u64);
            event["net_log_bytes_removed"] = serde_json::json!(report
                .log_bytes_before
                .saturating_sub(report.log_bytes_after));
            event["longest_pending_waiter"] = gate
                .oldest_pending
                .map(|(caller, kind, waited)| {
                    serde_json::json!({
                        "caller": caller.to_string(),
                        "kind": kind.as_str(),
                        "wait_ms": waited.as_millis() as u64,
                    })
                })
                .unwrap_or(serde_json::Value::Null);
        }
        let line = format!("{CHECKPOINT_LIFECYCLE_PREFIX}{event}");
        log::info!("{line}");
        #[cfg(test)]
        self.lines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(line);
    }
}

pub(in crate::storage::local_db) struct ObservedPassGuard<'a> {
    db: &'a LocalDb,
    pass: Option<ObservedPass>,
}

impl ObservedPassGuard<'_> {
    pub(in crate::storage::local_db) fn end(mut self, report: Option<&CheckpointReport>) {
        let (outcome, reported_in_engine) = match report {
            Some(report) if report.maintenance_read.is_some() => ("skipped", report.in_engine),
            Some(report) if report.succeeded() => ("succeeded", report.in_engine),
            Some(report) => ("failed", report.in_engine),
            None => ("failed", false),
        };
        self.finish(outcome, reported_in_engine, report);
    }

    fn finish(
        &mut self,
        outcome: &str,
        reported_in_engine: bool,
        report: Option<&CheckpointReport>,
    ) {
        let Some(pass) = self.pass.take() else {
            return;
        };
        let Some(observer) = self.db.checkpoint_observer.get() else {
            return;
        };
        let mut state = observer.lock();
        state.active = None;
        if state.stopped {
            return;
        }
        observer.emit(
            "end",
            Some(&pass),
            outcome,
            self.db.logical_log_bytes(),
            reported_in_engine || self.db.checkpoint_in_flight(),
            report,
        );
    }
}

impl Drop for ObservedPassGuard<'_> {
    fn drop(&mut self) {
        self.finish("failed", false, None);
    }
}

impl LocalDb {
    pub fn observe_checkpoints(self: &Arc<Self>) {
        if self
            .checkpoint_observer
            .set(CheckpointObserver::new())
            .is_err()
        {
            return;
        }
        self.sample_checkpoint_lifecycle("ready");
        let db = Arc::downgrade(self);
        cairn_common::task::spawn(async move {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + CHECKPOINT_LIFECYCLE_HEARTBEAT,
                CHECKPOINT_LIFECYCLE_HEARTBEAT,
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let Some(db) = db.upgrade() else { return };
                if !db.sample_checkpoint_lifecycle("heartbeat") {
                    return;
                }
            }
        });
    }

    pub fn stop_observing_checkpoints(&self) {
        let Some(observer) = self.checkpoint_observer.get() else {
            return;
        };
        let mut state = observer.lock();
        if state.stopped {
            return;
        }
        state.stopped = true;
        observer.emit(
            "stopped",
            None,
            "stopped",
            self.logical_log_bytes(),
            self.checkpoint_in_flight(),
            None,
        );
    }

    fn sample_checkpoint_lifecycle(&self, event: &'static str) -> bool {
        let Some(observer) = self.checkpoint_observer.get() else {
            return false;
        };
        // WHY: under the state lock, so a pass's heartbeat never lands after that pass's `end`.
        let state = observer.lock();
        if state.stopped {
            return false;
        }
        let outcome = if state.active.is_some() {
            "running"
        } else {
            "idle"
        };
        observer.emit(
            event,
            state.active.as_ref(),
            outcome,
            self.logical_log_bytes(),
            self.checkpoint_in_flight(),
            None,
        );
        true
    }

    pub(in crate::storage::local_db) fn begin_observed_pass(
        &self,
        origin: &'static Location<'static>,
    ) -> ObservedPassGuard<'_> {
        let pass = self.checkpoint_observer.get().and_then(|observer| {
            let mut state = observer.lock();
            if state.stopped {
                return None;
            }
            let pass = ObservedPass {
                id: uuid::Uuid::new_v4(),
                origin,
                unix_ms: chrono::Utc::now().timestamp_millis(),
                started: tokio::time::Instant::now(),
            };
            state.active = Some(pass);
            observer.emit(
                "start",
                Some(&pass),
                "running",
                self.logical_log_bytes(),
                self.checkpoint_in_flight(),
                None,
            );
            Some(pass)
        });
        ObservedPassGuard { db: self, pass }
    }
}
