//! The turn-end tail: everything Cairn does for a turn once its reader has
//! settled it ([`super::finalize::run_turn_end_tail`]), and the per-job lanes
//! that run it off the provider's reader.
//!
//! ## Off the reader
//!
//! A provider reader settles a turn and hands the rest (the job's recompute, the
//! owed-output follow-ups, the goal reconcile, the idle flush, the parent wake)
//! to [`TurnEndTails`], so a slow database stalls the tail rather than the
//! stream. Tails for one job run in order on that job's lane, one at a time;
//! tails for different jobs run beside each other. A lane is a plain thread that
//! lives while it has tails to run.
//!
//! ## Owed until done
//!
//! The reader writes a `turn_end_tails_owed` row for the turn before it settles
//! it, and the lane deletes the row once the tail has run. A crash in between
//! leaves the row, and boot replays the tail ([`replay_owed_turn_end_tails`]).
//! The live sweeps that would otherwise call a just-ended job unowned
//! (`unowned_running`, the cut-turn resume) leave a job alone while it has one.
//!
//! ## Timing
//!
//! Each step logs a `turn_end_tail_step` timing event on `cairn.resume_timing`,
//! and the tail logs `turn_end_tail_done` when it ends. A tail whose time from
//! the settle to its end reaches the slow threshold ([`SLOW_TAIL_MS`]) is also
//! recorded as a `turn_end_tail_slow` runner event, so slow tails are a query
//! rather than a log search.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::fleet::runner_events::{RunnerEvent, RunnerEventKind};
use crate::orchestrator::Orchestrator;
use crate::resume_timing::ResumeTimingEvent;
use cairn_core_base::storage::{run_db_blocking, RowExt};

/// A tail that takes at least this long from its turn's settle to its end is
/// recorded as a `turn_end_tail_slow` runner event. Ordinary days produce a few
/// dozen such rows a week; the metric that reads them counts 30 s and over.
pub(crate) const SLOW_TAIL_MS: u64 = 10_000;

/// Owed markers older than this are dropped at boot without replay: whatever
/// the tail would have done, a week of the job's own life has overtaken it.
const OWED_MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// The delays before each retry of a tail whose step failed, slept on the
/// job's lane with the tail still at its head. Past the last, the marker is
/// left for boot.
const RETRY_DELAYS: [Duration; 3] = if cfg!(test) {
    [Duration::from_millis(150); 3]
} else {
    [
        Duration::from_secs(2),
        Duration::from_secs(15),
        Duration::from_secs(90),
    ]
};

/// One settled turn whose tail is owed.
#[derive(Debug, Clone)]
pub(crate) struct TailOrder {
    pub(crate) run_id: String,
    pub(crate) job_id: Option<String>,
    pub(crate) turn_id: Option<String>,
    pub(crate) settled_at: Instant,
    pub(crate) settled_at_ms: u64,
    /// When the order joined its lane; `None` for a tail run where it was made.
    pub(crate) queued_at: Option<Instant>,
    /// How many earlier runs of this tail stopped at a failed step.
    pub(crate) attempt: usize,
    /// Steps an earlier run of this tail already did. A retry resumes at the
    /// step that failed and never repeats these.
    pub(crate) done: Vec<&'static str>,
    /// The steps earlier runs of this tail timed, with their milliseconds and
    /// attempt, so the tail's one slow-tail fact accounts for its whole time.
    pub(crate) earlier_steps: Vec<StepTiming>,
}

/// One run of one step: its name, its milliseconds, and which attempt ran it.
pub(crate) type StepTiming = (&'static str, u64, usize);

impl TailOrder {
    pub(crate) fn settled_now(run_id: &str, job_id: Option<String>, turn_id: Option<&str>) -> Self {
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

/// What one run of a tail did and how long each step took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TailReport {
    /// `completed`; `superseded:<step>` naming the first step a newer turn on
    /// the job made the tail skip; or `failed:<step>` naming the step that
    /// failed for a reason a retry can mend, where this run stopped.
    pub(crate) outcome: String,
    pub(crate) total_ms: u64,
    pub(crate) queue_ms: u64,
    /// Every step this tail has run so far, across its attempts, in order.
    pub(crate) steps: Vec<StepTiming>,
    /// The step this run stopped at, owed a retry.
    pub(crate) failed: Option<&'static str>,
    /// Every step done so far, this run's and earlier runs'.
    pub(crate) done: Vec<&'static str>,
}

/// Runs a tail's steps in order, timing each, and stops at the first that
/// fails: every later step may depend on it (the parent wake and the inline
/// waiters' broadcast on the recompute above all), so a retry resumes there.
/// Running out of retries proves nothing about the status, so a tail that
/// still fails stops there and leaves its marker for boot.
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

    /// Whether `step` is still to run: no earlier run of this tail did it,
    /// and no step before it failed in a way that stops the tail.
    pub(crate) fn pending(&self, step: &'static str) -> bool {
        !self.halted && !self.done.contains(&step)
    }

    /// [`Self::step`] for a step that answers whether it did its work. False
    /// when it ran and failed, which stops the tail.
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

    /// Record that `step` failed for a reason a retry can mend: the tail runs
    /// nothing after it, and a retry starts there.
    pub(crate) fn fail(&mut self, step: &'static str) {
        self.fail_without_stopping(step);
        self.halted = true;
    }

    /// Record that `step` failed and is owed a retry, while what follows it
    /// still holds without it: the retry runs it again, and the marker stays.
    pub(crate) fn fail_without_stopping(&mut self, step: &'static str) {
        self.done.retain(|done| *done != step);
        self.failed.get_or_insert(step);
    }

    /// Run `steps` again on the retry although this run did them: a later
    /// step's failure left durable state they must derive from.
    pub(crate) fn redo(&mut self, steps: &[&'static str]) {
        self.done.retain(|done| !steps.contains(done));
    }

    /// Run one named step, if it is [`Self::pending`], and record how long it
    /// took. `None` when it did not run.
    pub(crate) fn step<T>(
        &mut self,
        orch: &Orchestrator,
        name: &'static str,
        body: impl FnOnce() -> T,
    ) -> Option<T> {
        if !self.pending(name) {
            return None;
        }
        #[cfg(test)]
        super::watchdog_recovery::test_hooks::reach(
            &orch.db.local,
            super::watchdog_recovery::test_hooks::Seam::TurnEndTailStep(name),
        );
        let started = Instant::now();
        #[cfg(test)]
        let out = if orch.turn_end_tails.take_injected_failure(name) {
            return {
                self.fail(name);
                None
            };
        } else {
            body()
        };
        #[cfg(not(test))]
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

    /// Whether a newer turn on the job has already made this tail skip a step.
    pub(crate) fn is_superseded(&self) -> bool {
        self.superseded_at.is_some()
    }

    /// Record that a newer turn owns the job from `step` on.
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

    /// End this run of the tail and log it. The durable record of a slow tail
    /// is written once per tail, by [`run_tail`], when it is finally settled.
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

/// One `cairn.resume_timing` step event for the turn-end path.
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

/// The one `turn_end_tail_slow` fact for a tail, written when it is settled
/// (done, or out of retries): its time from the settle to that end, every
/// step it ran across its attempts, and how many retries it took. When a goal
/// admission was waiting on the job's lane as the tail ended, how long that
/// lane had been waited on: a sample of the lane, not of this turn alone.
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

/// A job's lane: the orders not yet started, and since when a goal admission
/// has been waiting for it to end.
#[derive(Default)]
struct Lane {
    queue: VecDeque<TailOrder>,
    waited_on_since: Option<Instant>,
}

#[derive(Default)]
struct LaneState {
    /// A lane per job (a job-less run keys by its run id) while its drainer
    /// lives. A lane is removed by its drainer in the same critical section
    /// that finds it empty.
    lanes: HashMap<String, Lane>,
    /// Jobs whose latest tail stopped short (a failed step or a panic) and has
    /// not since completed, so the status the tail writes may be stale.
    unsettled: HashSet<String>,
}

/// What a wait on a job's lane found when the lane ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TailWait {
    pub(crate) waited: Duration,
    /// Every tail of the job completed: the status it writes is current.
    /// False when one stopped short and a retry, or boot, still owes it.
    pub(crate) settled: bool,
}

/// The per-job lanes that run turn-end tails off the provider readers.
pub(crate) struct TurnEndTails {
    state: Mutex<LaneState>,
    /// Signalled whenever a lane ends.
    lane_ended: Condvar,
    /// Run every tail where it was submitted instead of on a lane.
    inline: AtomicBool,
    slow_threshold_ms: AtomicU64,
    #[cfg(test)]
    injected_failures: Mutex<HashMap<&'static str, usize>>,
    /// Each warm transition's time from its settle to its return.
    #[cfg(test)]
    reader_releases: Mutex<Vec<Duration>>,
}

impl Default for TurnEndTails {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            lane_ended: Condvar::new(),
            // This crate's own unit tests assert a turn end's effects as soon
            // as the warm transition returns, so they run tails where they are
            // submitted. Tests of the lanes themselves opt in with
            // [`TurnEndTails::run_on_lanes`].
            inline: AtomicBool::new(cfg!(test)),
            slow_threshold_ms: AtomicU64::new(SLOW_TAIL_MS),
            #[cfg(test)]
            injected_failures: Mutex::default(),
            #[cfg(test)]
            reader_releases: Mutex::default(),
        }
    }
}

impl TurnEndTails {
    pub(crate) fn slow_threshold_ms(&self) -> u64 {
        self.slow_threshold_ms.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn set_slow_threshold_ms(&self, ms: u64) {
        self.slow_threshold_ms.store(ms, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn run_on_lanes(&self) {
        self.inline.store(false, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn record_reader_release(&self, after_settle: Duration) {
        self.reader_releases.lock().unwrap().push(after_settle);
    }

    /// Each warm transition's time from its settle to its return, in order.
    #[cfg(test)]
    pub(crate) fn reader_releases(&self) -> Vec<Duration> {
        self.reader_releases.lock().unwrap().clone()
    }

    /// Make the next `times` runs of the step fail.
    #[cfg(test)]
    pub(crate) fn inject_failure(&self, step: &'static str, times: usize) {
        self.injected_failures.lock().unwrap().insert(step, times);
    }

    #[cfg(test)]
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

    /// Queue `order` on its job's lane, starting the lane if it has none.
    /// Never drops a tail: if no lane thread can start, it runs here.
    pub(crate) fn submit(&self, orch: &Orchestrator, mut order: TailOrder) {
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

    /// Run `key`'s lane until it is empty, then end it.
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

    /// Record whether `key`'s latest tail completed.
    fn mark(&self, key: &str, completed: bool) {
        let mut state = self.state();
        if completed {
            state.unsettled.remove(key);
        } else {
            state.unsettled.insert(key.to_string());
        }
    }

    /// Since when a goal admission has been waiting on `key`'s lane.
    fn waited_on_since(&self, key: &str) -> Option<Instant> {
        self.state()
            .lanes
            .get(key)
            .and_then(|lane| lane.waited_on_since)
    }

    /// The jobs whose turn-end tail is live on this host: queued, running, or
    /// waiting out a retry delay. A live tail owns its job's turn end, so the
    /// sweeps that would otherwise claim a just-ended job leave these alone. A
    /// tail out of retries has no lane, and its job is the sweeps' again while
    /// its marker waits for boot.
    pub(crate) fn live_jobs(&self) -> HashSet<String> {
        self.state().lanes.keys().cloned().collect()
    }

    /// Block until no tail is queued, running or waiting out a retry delay for
    /// `job_id`, then say how long that took and whether the job's tails
    /// completed. `None` when there was no lane to wait for and nothing stopped
    /// short. Never call it from a tail: a lane waiting on itself never ends.
    pub(crate) fn wait_for_job(&self, job_id: &str) -> Option<TailWait> {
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

    /// Block until every lane has ended. Tests outside this crate run tails on
    /// lanes, and wait here before reading what a turn end did.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn wait_idle(&self) {
        let mut state = self.state();
        while !state.lanes.is_empty() {
            state = self
                .lane_ended
                .wait(state)
                .unwrap_or_else(|p| p.into_inner());
        }
    }
}

/// Run one tail and settle its marker. A tail that completes clears the
/// marker. One that stops at a failed step keeps it and is retried from that
/// step, still at the head of its lane: the lane sleeps out the delay, so no
/// later tail of the job overtakes it, and the lane stays live (or it retries
/// at once when tails run where they are submitted, which must not sleep on
/// the caller). Out of retries, it leaves the marker for boot. The slow-tail
/// fact is written once, when the tail is settled either way.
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

/// Record that `turn_id`'s tail is owed, answering whether this call inserted
/// the row (false: an earlier release of the same turn already owes it). The
/// reader calls it before it settles the turn, so no crash leaves a settled
/// turn with no owed tail.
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

/// What boot found owed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct OwedReplay {
    pub(crate) replayed: usize,
    /// Markers for a turn a restart cut, or that never settled: the cut-turn
    /// resume owns those.
    pub(crate) dropped_unsettled: usize,
    pub(crate) dropped_stale: usize,
}

/// Finish the tails a previous runner owed and never ran.
///
/// A marker whose turn settled with an ordinary end gets its tail. One whose
/// turn is not settled, or that a restart or crash cut, is dropped: the
/// cut-turn resume owns that job's continuation. A marker older than a week is
/// dropped unreplayed.
pub(crate) fn replay_owed_turn_end_tails(orch: &Orchestrator) -> OwedReplay {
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
