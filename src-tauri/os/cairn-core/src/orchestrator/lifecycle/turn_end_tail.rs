use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::orchestrator::Orchestrator;
use crate::resume_timing::ResumeTimingEvent;
use cairn_core_base::storage::{run_db_blocking, RowExt};
use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};

pub(crate) const SLOW_TAIL_MS: u64 = 10_000;

const OWED_MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

const RETRY_DELAYS: [Duration; 3] = if cfg!(any(test, feature = "test-utils")) {
    [Duration::from_millis(150); 3]
} else {
    [
        Duration::from_secs(2),
        Duration::from_secs(15),
        Duration::from_secs(90),
    ]
};

#[derive(Debug, Clone)]
pub struct TailOrder {
    pub(crate) run_id: String,
    pub(crate) job_id: Option<String>,
    pub(crate) turn_id: Option<String>,
    pub(crate) settled_at: Instant,
    pub settled_at_ms: u64,
    pub(crate) queued_at: Option<Instant>,
    pub(crate) attempt: usize,
    pub(crate) done: Vec<&'static str>,
    pub(crate) earlier_steps: Vec<StepTiming>,
}

pub(crate) type StepTiming = (&'static str, u64, usize);

impl TailOrder {
    #[doc(hidden)]
    pub fn settled_now(run_id: &str, job_id: Option<String>, turn_id: Option<&str>) -> Self {
        Self {
            run_id: run_id.to_string(),
            job_id,
            turn_id: turn_id.map(str::to_string),
            settled_at: Instant::now(),
            settled_at_ms: chrono::Utc::now().timestamp_millis().max(0) as u64,
            queued_at: None,
            attempt: 0,
            done: Vec::new(),
            earlier_steps: Vec::new(),
        }
    }

    fn lane_key(&self) -> String {
        self.job_id.clone().unwrap_or_else(|| self.run_id.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct TailReport {
    pub outcome: String,
    pub(crate) total_ms: u64,
    pub(crate) queue_ms: u64,
    pub steps: Vec<StepTiming>,
    pub(crate) failed: Option<&'static str>,
    pub(crate) done: Vec<&'static str>,
}

// WHY: Later steps can depend on earlier results, notably parent and inline-waiter notifications on recompute.
pub(crate) struct TailClock<'a> {
    order: &'a TailOrder,
    started: Instant,
    steps: Vec<(&'static str, u128)>,
    done: Vec<&'static str>,
    superseded_at: Option<&'static str>,
    failed: Option<&'static str>,
    halted: bool,
}

impl<'a> TailClock<'a> {
    pub(crate) fn start(order: &'a TailOrder) -> Self {
        Self {
            order,
            started: Instant::now(),
            steps: Vec::new(),
            done: order.done.clone(),
            superseded_at: None,
            failed: None,
            halted: false,
        }
    }

    pub(crate) fn pending(&self, step: &'static str) -> bool {
        !self.halted && !self.done.contains(&step)
    }

    pub(crate) fn fallible_step(
        &mut self,
        orch: &Orchestrator,
        name: &'static str,
        body: impl FnOnce() -> bool,
    ) -> bool {
        if self.step(orch, name, body) == Some(false) {
            self.fail(name);
            return false;
        }
        true
    }

    pub(crate) fn fail(&mut self, step: &'static str) {
        self.fail_without_stopping(step);
        self.halted = true;
    }

    pub(crate) fn fail_without_stopping(&mut self, step: &'static str) {
        self.done.retain(|done| *done != step);
        self.failed.get_or_insert(step);
    }

    // WHY: A failed later step can leave durable state that earlier steps must derive from again.
    pub(crate) fn redo(&mut self, steps: &[&'static str]) {
        self.done.retain(|done| !steps.contains(done));
    }

    pub(crate) fn step<T>(
        &mut self,
        orch: &Orchestrator,
        name: &'static str,
        body: impl FnOnce() -> T,
    ) -> Option<T> {
        if !self.pending(name) {
            return None;
        }
        #[cfg(any(test, feature = "test-utils"))]
        super::watchdog_recovery::test_hooks::reach(
            &orch.db.local,
            super::watchdog_recovery::test_hooks::Seam::TurnEndTailStep(name),
        );
        let started = Instant::now();
        #[cfg(any(test, feature = "test-utils"))]
        let out = if orch.turn_end_tails.take_injected_failure(name) {
            return {
                self.fail(name);
                None
            };
        } else {
            body()
        };
        #[cfg(not(any(test, feature = "test-utils")))]
        let out = {
            let _ = orch;
            body()
        };
        let step_us = started.elapsed().as_micros();
        emit_step(
            "turn_end_tail_step",
            &self.order.run_id,
            self.order.job_id.as_deref(),
            self.order.turn_id.as_deref(),
            name,
            step_us,
        );
        self.steps.push((name, step_us));
        self.done.push(name);
        Some(out)
    }

    pub(crate) fn is_superseded(&self) -> bool {
        self.superseded_at.is_some()
    }

    pub(crate) fn supersede(&mut self, step: &'static str) {
        if self.superseded_at.is_none() {
            log::info!(
                "turn-end tail for turn {} skips its run-facing steps from {step}: a newer turn owns job {}",
                self.order.turn_id.as_deref().unwrap_or("-"),
                self.order.job_id.as_deref().unwrap_or("-"),
            );
            self.superseded_at = Some(step);
        }
    }

    pub(crate) fn finish(self) -> TailReport {
        let total = self.order.settled_at.elapsed();
        let queue = self
            .order
            .queued_at
            .map(|queued| self.started.saturating_duration_since(queued))
            .unwrap_or_default();
        let outcome = match (self.failed, self.superseded_at) {
            (Some(step), _) => format!("failed:{step}"),
            (None, Some(step)) => format!("superseded:{step}"),
            (None, None) => "completed".to_string(),
        };
        let mut done = ResumeTimingEvent::new("turn_end_tail_done");
        done.run_id = Some(&self.order.run_id);
        done.job_id = self.order.job_id.as_deref();
        done.turn_id = self.order.turn_id.as_deref();
        done.duration_us = Some(total.as_micros());
        done.step_us = Some(self.started.elapsed().as_micros());
        done.reason = Some(&outcome);
        done.count = Some(self.order.attempt);
        done.emit();
        let attempt = self.order.attempt;
        TailReport {
            outcome,
            total_ms: total.as_millis() as u64,
            queue_ms: queue.as_millis() as u64,
            steps: self
                .order
                .earlier_steps
                .iter()
                .copied()
                .chain(
                    self.steps
                        .iter()
                        .map(|(name, us)| (*name, (*us / 1_000) as u64, attempt)),
                )
                .collect(),
            failed: self.failed,
            done: self.done,
        }
    }
}

pub(crate) fn emit_step(
    event: &str,
    run_id: &str,
    job_id: Option<&str>,
    turn_id: Option<&str>,
    step: &str,
    step_us: u128,
) {
    let mut timing = ResumeTimingEvent::new(event);
    timing.run_id = Some(run_id);
    timing.job_id = job_id;
    timing.turn_id = turn_id;
    timing.reason = Some(step);
    timing.step_us = Some(step_us);
    timing.emit();
}

fn record_slow_tail(
    orch: &Orchestrator,
    order: &TailOrder,
    report: &TailReport,
    lane_waited_on_ms: Option<u64>,
) {
    let steps: Vec<serde_json::Value> = report
        .steps
        .iter()
        .map(|(name, ms, attempt)| serde_json::json!({"step": name, "ms": ms, "attempt": attempt}))
        .collect();
    let mut detail = serde_json::json!({
        "run_id": order.run_id,
        "job_id": order.job_id,
        "turn_id": order.turn_id,
        "total_ms": report.total_ms,
        "queue_ms": report.queue_ms,
        "steps": steps,
        "outcome": report.outcome,
        "retries": order.attempt,
    });
    if let Some(wait) = lane_waited_on_ms {
        detail["lane_waited_on_ms"] = serde_json::json!(wait);
    }
    orch.fleet.runner_events().record(
        RunnerEvent::new(RunnerEventKind::TurnEndTailSlow)
            .at(order.settled_at_ms)
            .detail(detail),
    );
}

#[derive(Default)]
struct Lane {
    queue: VecDeque<TailOrder>,
    waited_on_since: Option<Instant>,
}

#[derive(Default)]
struct LaneState {
    // WHY: Remove an empty lane under the same lock that observes it empty so a submission cannot be stranded.
    lanes: HashMap<String, Lane>,
    unsettled: HashSet<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct TailWait {
    pub(crate) waited: Duration,
    pub settled: bool,
}

#[doc(hidden)]
pub struct TurnEndTails {
    state: Mutex<LaneState>,
    lane_ended: Condvar,
    inline: AtomicBool,
    slow_threshold_ms: AtomicU64,
    #[cfg(any(test, feature = "test-utils"))]
    injected_failures: Mutex<HashMap<&'static str, usize>>,
    #[cfg(any(test, feature = "test-utils"))]
    reader_releases: Mutex<Vec<Duration>>,
}

impl Default for TurnEndTails {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            lane_ended: Condvar::new(),
            // WHY: Unit tests inspect turn-end effects immediately after warm transition returns; lane tests opt into asynchronous tails.
            inline: AtomicBool::new(cfg!(test)),
            slow_threshold_ms: AtomicU64::new(SLOW_TAIL_MS),
            #[cfg(any(test, feature = "test-utils"))]
            injected_failures: Mutex::default(),
            #[cfg(any(test, feature = "test-utils"))]
            reader_releases: Mutex::default(),
        }
    }
}

impl TurnEndTails {
    pub(crate) fn slow_threshold_ms(&self) -> u64 {
        self.slow_threshold_ms.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn set_slow_threshold_ms(&self, ms: u64) {
        self.slow_threshold_ms.store(ms, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn set_inline(&self, inline: bool) {
        self.inline.store(inline, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn record_reader_release(&self, after_settle: Duration) {
        self.reader_releases.lock().unwrap().push(after_settle);
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn reader_releases(&self) -> Vec<Duration> {
        self.reader_releases.lock().unwrap().clone()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn inject_failure(&self, step: &'static str, times: usize) {
        self.injected_failures.lock().unwrap().insert(step, times);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn take_injected_failure(&self, step: &'static str) -> bool {
        let mut injected = self.injected_failures.lock().unwrap();
        match injected.get_mut(step) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, LaneState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    #[doc(hidden)]
    pub fn submit(&self, orch: &Orchestrator, mut order: TailOrder) {
        if self.inline.load(Ordering::Relaxed) {
            run_tail(orch, &order);
            return;
        }
        order.queued_at = Some(Instant::now());
        let key = order.lane_key();
        {
            let mut state = self.state();
            if let Some(lane) = state.lanes.get_mut(&key) {
                lane.queue.push_back(order);
                return;
            }
            state.lanes.insert(
                key.clone(),
                Lane {
                    queue: VecDeque::from([order]),
                    waited_on_since: None,
                },
            );
        }
        let drainer = orch.clone();
        let lane = key.clone();
        let spawned = std::thread::Builder::new()
            .name("turn-end-tail".to_string())
            .spawn(move || drainer.turn_end_tails.drain(&drainer, &lane));
        if let Err(error) = spawned {
            log::error!(
                "Could not start a turn-end tail lane for {key}; running it inline: {error}"
            );
            self.drain(orch, &key);
        }
    }

    fn drain(&self, orch: &Orchestrator, key: &str) {
        loop {
            let order = {
                let mut state = self.state();
                match state
                    .lanes
                    .get_mut(key)
                    .and_then(|lane| lane.queue.pop_front())
                {
                    Some(order) => order,
                    None => {
                        state.lanes.remove(key);
                        self.lane_ended.notify_all();
                        return;
                    }
                }
            };
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run_tail(orch, &order);
            }));
            if ran.is_err() {
                self.mark(key, false);
                log::error!(
                    "turn-end tail for run {} (turn {}) panicked; its owed marker is left for boot",
                    order.run_id,
                    order.turn_id.as_deref().unwrap_or("-"),
                );
            }
        }
    }

    fn mark(&self, key: &str, completed: bool) {
        let mut state = self.state();
        if completed {
            state.unsettled.remove(key);
        } else {
            state.unsettled.insert(key.to_string());
        }
    }

    fn waited_on_since(&self, key: &str) -> Option<Instant> {
        self.state()
            .lanes
            .get(key)
            .and_then(|lane| lane.waited_on_since)
    }

    #[doc(hidden)]
    pub fn live_jobs(&self) -> HashSet<String> {
        self.state().lanes.keys().cloned().collect()
    }

    // WHY: Never wait from within a tail: its lane cannot end while it waits on itself.
    #[doc(hidden)]
    pub fn wait_for_job(&self, job_id: &str) -> Option<TailWait> {
        let mut state = self.state();
        let started = Instant::now();
        if let Some(lane) = state.lanes.get_mut(job_id) {
            lane.waited_on_since.get_or_insert(started);
            while state.lanes.contains_key(job_id) {
                state = self
                    .lane_ended
                    .wait(state)
                    .unwrap_or_else(|p| p.into_inner());
            }
        } else if !state.unsettled.contains(job_id) {
            return None;
        }
        Some(TailWait {
            waited: started.elapsed(),
            settled: !state.unsettled.contains(job_id),
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn wait_idle(&self) {
        let mut state = self.state();
        while !state.lanes.is_empty() {
            state = self
                .lane_ended
                .wait(state)
                .unwrap_or_else(|p| p.into_inner());
        }
    }
}

// WHY: Keep the retry at the lane head so later tails cannot overtake it.
// Tests using synchronous tail mode skip the backoff; lane-spawn fallback does not.
fn run_tail(orch: &Orchestrator, order: &TailOrder) {
    let key = order.lane_key();
    let mut order = order.clone();
    loop {
        let report = super::finalize::run_turn_end_tail(orch, &order);
        let record_if_slow = |report: &TailReport| {
            if report.total_ms >= orch.turn_end_tails.slow_threshold_ms() {
                let waited = orch
                    .turn_end_tails
                    .waited_on_since(&key)
                    .map(|since| since.elapsed().as_millis() as u64);
                record_slow_tail(orch, &order, report, waited);
            }
        };
        let Some(failed) = report.failed else {
            if let Some(turn_id) = order.turn_id.as_deref() {
                delete_owed(orch, turn_id);
            }
            orch.turn_end_tails.mark(&key, true);
            record_if_slow(&report);
            return;
        };
        orch.turn_end_tails.mark(&key, false);
        let Some(delay) = RETRY_DELAYS.get(order.attempt).copied() else {
            log::error!(
                "turn-end tail for run {} (turn {}) still fails at {failed} after {} retries; its owed marker is left for boot",
                order.run_id,
                order.turn_id.as_deref().unwrap_or("-"),
                order.attempt,
            );
            record_if_slow(&report);
            return;
        };
        order.attempt += 1;
        order.done = report.done;
        order.earlier_steps = report.steps;
        if orch.turn_end_tails.inline.load(Ordering::Relaxed) {
            log::warn!(
                "turn-end tail for run {} (turn {}) stopped at {failed}; retrying from there",
                order.run_id,
                order.turn_id.as_deref().unwrap_or("-"),
            );
            continue;
        }
        log::warn!(
            "turn-end tail for run {} (turn {}) stopped at {failed}; retrying from there in {}ms",
            order.run_id,
            order.turn_id.as_deref().unwrap_or("-"),
            delay.as_millis(),
        );
        std::thread::sleep(delay);
    }
}

// WHY: Write the marker before settlement so a crash cannot leave a settled turn with no owed tail.
pub(super) fn record_owed(
    orch: &Orchestrator,
    turn_id: &str,
    job_id: &str,
    run_id: &str,
) -> Result<bool, String> {
    let db = orch.db.local.clone();
    let (turn_id, job_id, run_id) = (turn_id.to_string(), job_id.to_string(), run_id.to_string());
    let owed_at_ms = chrono::Utc::now().timestamp_millis();
    run_db_blocking(move || async move {
        db.execute(
            "INSERT OR IGNORE INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms)
             VALUES (?1, ?2, ?3, ?4)",
            (
                turn_id.as_str(),
                job_id.as_str(),
                run_id.as_str(),
                owed_at_ms,
            ),
        )
        .await
        .map(|inserted| inserted == 1)
        .map_err(|error| error.to_string())
    })
}

pub(super) fn delete_owed(orch: &Orchestrator, turn_id: &str) {
    let db = orch.db.local.clone();
    let turn_id = turn_id.to_string();
    let deleted = run_db_blocking(move || async move {
        db.execute(
            "DELETE FROM turn_end_tails_owed WHERE turn_id = ?1",
            (turn_id.as_str(),),
        )
        .await
        .map(drop)
        .map_err(|error| error.to_string())
    });
    if let Err(error) = deleted {
        log::warn!("Could not clear an owed turn-end tail marker: {error}");
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct OwedReplay {
    pub replayed: usize,
    pub dropped_unsettled: usize,
    pub dropped_stale: usize,
}

// WHY: Replay only ordinarily settled turns; cut-turn recovery owns interrupted or unsettled turns.
#[doc(hidden)]
pub fn replay_owed_turn_end_tails(orch: &Orchestrator) -> OwedReplay {
    let db = orch.db.local.clone();
    let owed = run_db_blocking(move || async move {
        db.query_all(
            "SELECT turn_id, job_id, run_id, owed_at_ms FROM turn_end_tails_owed
             ORDER BY owed_at_ms, turn_id",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)),
        )
        .await
        .map_err(|error| error.to_string())
    });
    let owed = match owed {
        Ok(owed) => owed,
        Err(error) => {
            log::warn!("boot could not read owed turn-end tails: {error}");
            return OwedReplay::default();
        }
    };
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let mut replay = OwedReplay::default();
    for (turn_id, job_id, run_id, owed_at_ms) in owed {
        let owed_at_ms = owed_at_ms.max(0) as u64;
        if now_ms.saturating_sub(owed_at_ms) > OWED_MAX_AGE_MS {
            delete_owed(orch, &turn_id);
            replay.dropped_stale += 1;
            continue;
        }
        let settled = super::common::turn_state(orch, &turn_id)
            .and_then(|state| state.parse::<crate::models::TurnState>().ok())
            .is_some_and(|state| state.is_terminal());
        let cut = super::common::turn_end_reason(orch, &turn_id)
            .and_then(|reason| reason.parse::<crate::models::TurnEndReason>().ok())
            .is_some_and(|reason| reason.is_cut());
        if !settled || cut {
            delete_owed(orch, &turn_id);
            replay.dropped_unsettled += 1;
            continue;
        }
        let mut order = TailOrder::settled_now(&run_id, Some(job_id), Some(&turn_id));
        order.settled_at_ms = owed_at_ms;
        orch.turn_end_tails.submit(orch, order);
        replay.replayed += 1;
    }
    if replay != OwedReplay::default() {
        log::info!(
            "Owed turn-end tails at boot: replayed={} dropped_unsettled={} dropped_stale={}",
            replay.replayed,
            replay.dropped_unsettled,
            replay.dropped_stale
        );
    }
    replay
}
