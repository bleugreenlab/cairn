//! The idle pipe budget (cairn/9043): idle sessions together may hold at most
//! [`IDLE_PIPE_BUDGET_BYTES`] of the kernel's fixed pipe-buffer budget, so the
//! room fresh pipes need is kept before the floor ever engages rather than
//! released after.
//!
//! Each process sweep measures every idle session's pipe buffers with the
//! descriptor census and retires the least relevant idle sessions through
//! the canonical Keep-policy retire until the rest fit. A retire is a cache
//! loss only: the job settles as after any Keep retire of a finished turn
//! (`complete`, never failed or cancelled), its terminals keep running, its
//! session stays open, and the next delivery resumes it cold. Only where the census measures buffers
//! (macOS), because that is where the fixed budget runs out.
//!
//! Pure over an injected [`BudgetWorld`]; the live world is in the parent
//! module.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use cairn_common::pipe_health::KERNEL_PIPE_BUDGET_BYTES;

use super::census::{Attribution, SessionState};
use super::release::RetireAttempt;
use super::PipeFloorShared;
use crate::agent_process::gc::PipeBudgetEvictions;

/// A quarter of the kernel's budget. At the 12-11 measurement that holds
/// about 36 idle Claude sessions or 15 Codex ones, and leaves 12 MiB for
/// active sessions, executor builds and the desktop. A byte budget, not a
/// count, because a Codex session holds about 2.5 times a Claude one. A
/// constant tuned by the floor-held metric, not an adaptive rule.
pub(crate) const IDLE_PIPE_BUDGET_BYTES: u64 = KERNEL_PIPE_BUDGET_BYTES / 4;
/// Retires one tick may make; the next tick re-measures.
pub(crate) const MAX_RETIRES_PER_TICK: usize = 10;
const HOUR_MS: u64 = 3_600_000;

/// Why the idle pool stays over budget after a tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stuck {
    /// Protected idle sessions alone hold more than the budget.
    ProtectedOverBudget,
    /// Every session the tick chose was refused by its fences.
    AllRefused,
}

impl Stuck {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::ProtectedOverBudget => "protected idle sessions alone exceed the budget",
            Self::AllRefused => "every idle session chosen to retire was refused by its fences",
        }
    }
}

/// The last tick's result, for the executor page.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct BudgetReport {
    /// Whether a tick has measured this host at all.
    pub measured: bool,
    pub idle_count: usize,
    /// What idle sessions hold after the tick's retires.
    pub idle_bytes: u64,
    /// Retire times within the last hour.
    pub retired_at_ms: VecDeque<u64>,
    pub stuck: Option<Stuck>,
}

/// The tick's shared state: one tick at a time, and its last report.
#[derive(Default)]
pub(crate) struct BudgetState {
    pub(super) in_flight: AtomicBool,
    pub(super) report: Mutex<BudgetReport>,
}

impl BudgetState {
    pub(crate) fn report(&self) -> BudgetReport {
        self.report
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Claim the one tick in flight; `None` while another holds it.
    pub(super) fn claim(&self) -> Option<InFlight<'_>> {
        // The guard is built only for a won claim: a lost claim's guard
        // would clear the winner's flag as it dropped.
        if self.in_flight.swap(true, Ordering::AcqRel) {
            None
        } else {
            Some(InFlight(&self.in_flight))
        }
    }
}

pub(super) struct InFlight<'a>(&'a AtomicBool);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub(crate) trait BudgetWorld {
    fn census(&mut self) -> Result<Attribution, String>;
    /// The collector's picks for `weights` under `budget`.
    fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions;
    fn retire(&mut self, run_id: &str) -> RetireAttempt;
    fn now_ms(&mut self) -> u64;
}

/// What one tick did, for its log lines and tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TickOutcome {
    pub retired: usize,
    pub stuck_began: Option<Stuck>,
    pub stuck_ended: Option<Stuck>,
}

/// Run one tick. `None` when it did not measure: a reactive release pass
/// holds the floor (so that pass's per-release deltas stay its own), the
/// census failed, or the platform does not measure buffers.
pub(crate) fn tick(world: &mut impl BudgetWorld, shared: &PipeFloorShared) -> Option<TickOutcome> {
    let Ok(_pass) = shared.window.try_lock() else {
        log::debug!("idle pipe budget: a release pass holds the floor; tick skipped");
        return None;
    };
    let census = match world.census() {
        Ok(census) => census,
        Err(error) => {
            log::debug!("idle pipe budget: the census failed: {error}");
            return None;
        }
    };
    if !census.pipe_buffers_measured {
        return None;
    }
    // A partial census can miss whole sessions; it never publishes an
    // under-budget pool or picks against short totals.
    if !census.comparable() {
        log::debug!("idle pipe budget: the census was partial; tick skipped");
        return None;
    }
    let weights: HashMap<String, u64> = census
        .sessions
        .iter()
        .filter(|session| session.state == SessionState::Idle)
        .map(|session| (session.run_id.clone(), session.pipe_buffer_bytes))
        .collect();
    let plan = world.plan(&weights, IDLE_PIPE_BUDGET_BYTES);
    let mut retired = 0usize;
    let mut freed = 0u64;
    let mut attempted = 0usize;
    let now = world.now_ms();
    let mut retired_at = Vec::new();
    let mut ages = Vec::new();
    for run_id in plan.runs.iter().take(MAX_RETIRES_PER_TICK) {
        attempted += 1;
        match world.retire(run_id) {
            RetireAttempt::Released => {
                retired += 1;
                freed += weights.get(run_id).copied().unwrap_or_default();
                retired_at.push(now);
                ages.push(match plan.idle_secs.get(run_id) {
                    Some(secs) => format!("{}m", secs / 60),
                    None => "?".to_string(),
                });
            }
            RetireAttempt::NotReleasable(why) => {
                log::debug!("idle pipe budget: run {run_id} not retired: {why}");
            }
            RetireAttempt::Failed(error) => {
                log::warn!("idle pipe budget: retiring run {run_id} failed: {error}");
            }
        }
    }
    let stuck = if plan.over_after > 0 {
        Some(Stuck::ProtectedOverBudget)
    } else if attempted > 0 && retired == 0 {
        Some(Stuck::AllRefused)
    } else {
        None
    };
    let idle_bytes = plan.idle_bytes.saturating_sub(freed);
    let mut report = shared
        .budget
        .report
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let previous = report.stuck;
    report.measured = true;
    report.idle_count = plan.idle_count - retired;
    report.idle_bytes = idle_bytes;
    report.retired_at_ms.extend(retired_at);
    while report
        .retired_at_ms
        .front()
        .is_some_and(|at| now.saturating_sub(*at) >= HOUR_MS)
    {
        report.retired_at_ms.pop_front();
    }
    report.stuck = stuck;
    drop(report);
    let outcome = TickOutcome {
        retired,
        stuck_began: stuck.filter(|now| previous != Some(*now)),
        stuck_ended: previous.filter(|was| stuck != Some(*was)),
    };
    // One line when a stuck state begins and one when it ends, never one a
    // tick: a host that stays stuck stays quiet.
    if let Some(ended) = outcome.stuck_ended {
        log::info!(
            "idle pipe budget: no longer stuck ({}); idle sessions hold {} B",
            ended.describe(),
            idle_bytes
        );
    }
    if let Some(began) = outcome.stuck_began {
        log::warn!(
            "idle pipe budget: stuck over {} B: {}; idle sessions hold {} B",
            IDLE_PIPE_BUDGET_BYTES,
            began.describe(),
            idle_bytes
        );
    }
    if retired > 0 {
        log::info!(
            "idle pipe budget: retired {retired} idle session(s) (idle {}), freeing {freed} B; idle sessions hold {idle_bytes} B",
            ages.join(", ")
        );
    } else {
        log::debug!(
            "idle pipe budget: {} idle session(s) hold {idle_bytes} B of {} B",
            plan.idle_count,
            IDLE_PIPE_BUDGET_BYTES
        );
    }
    Some(outcome)
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

/// The executor page's line for the idle budget.
pub(crate) fn render(report: &BudgetReport) -> String {
    if !report.measured {
        return "  - Idle pipe budget: not measured on this host\n".into();
    }
    let retired = report.retired_at_ms.len();
    format!(
        "  - Idle pipe budget: {} idle session{} hold {} of pipe buffers (budget {} of the \
         kernel's {}); {retired} retired in the last hour{}\n",
        report.idle_count,
        if report.idle_count == 1 { "" } else { "s" },
        mib(report.idle_bytes),
        mib(IDLE_PIPE_BUDGET_BYTES),
        mib(KERNEL_PIPE_BUDGET_BYTES),
        report
            .stuck
            .map(|stuck| format!("; stuck: {}", stuck.describe()))
            .unwrap_or_default()
    )
}

#[cfg(test)]
mod tests {
    use super::super::census::SessionCount;
    use super::*;

    struct World {
        idle: Vec<(String, u64)>,
        /// Runs whose fences refuse them.
        refuse: Vec<String>,
        /// Bytes protected sessions hold, never chosen.
        protected: u64,
        retired: Vec<String>,
        now: u64,
    }

    impl World {
        fn new(idle: usize, each: u64) -> Self {
            Self {
                idle: (0..idle)
                    .map(|index| (format!("run-{index}"), each))
                    .collect(),
                refuse: Vec::new(),
                protected: 0,
                retired: Vec::new(),
                now: 10 * HOUR_MS,
            }
        }
    }

    impl BudgetWorld for World {
        fn census(&mut self) -> Result<Attribution, String> {
            let sessions = self
                .idle
                .iter()
                .filter(|(run, _)| !self.retired.contains(run))
                .map(|(run, bytes)| SessionCount {
                    run_id: run.clone(),
                    session_id: None,
                    job_id: None,
                    family: "claude-cli".into(),
                    state: SessionState::Idle,
                    processes: 2,
                    pipe_fds: 8,
                    pipe_buffer_bytes: *bytes,
                })
                .collect();
            Ok(Attribution {
                supported: true,
                pipe_buffers_measured: true,
                sessions,
                ..Attribution::default()
            })
        }
        fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
            // Oldest first is index order here; the collector's ordering is
            // tested where it lives.
            let idle_bytes = weights.values().sum::<u64>() + self.protected;
            let mut runs: Vec<String> = weights.keys().cloned().collect();
            runs.sort_by_key(|run| run[4..].parse::<usize>().unwrap());
            let mut remaining = idle_bytes;
            let mut chosen = Vec::new();
            for run in runs {
                if remaining <= budget {
                    break;
                }
                remaining -= weights[&run];
                chosen.push(run);
            }
            PipeBudgetEvictions {
                idle_count: weights.len(),
                idle_bytes,
                over_after: remaining.saturating_sub(budget),
                idle_secs: chosen.iter().map(|run| (run.clone(), 600)).collect(),
                runs: chosen,
            }
        }
        fn retire(&mut self, run_id: &str) -> RetireAttempt {
            if self.refuse.iter().any(|run| run == run_id) {
                return RetireAttempt::NotReleasable("a launch holds its job".into());
            }
            self.retired.push(run_id.to_string());
            RetireAttempt::Released
        }
        fn now_ms(&mut self) -> u64 {
            self.now
        }
    }

    const KIB: u64 = 1024;

    #[test]
    fn a_tick_retires_at_most_ten_and_the_next_finishes_the_trim() {
        // 60 idle sessions of 112 KiB: 6.6 MiB against a 4 MiB budget needs
        // 24 retires, ten a tick.
        let shared = PipeFloorShared::default();
        let mut world = World::new(60, 112 * KIB);
        let outcome = tick(&mut world, &shared).unwrap();
        assert_eq!(outcome.retired, MAX_RETIRES_PER_TICK);
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 10);
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 4);
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 0);
        let report = shared.budget.report();
        assert!(report.idle_bytes <= IDLE_PIPE_BUDGET_BYTES, "{report:?}");
        assert_eq!(report.idle_count, 36);
        assert_eq!(report.retired_at_ms.len(), 24);
        assert_eq!(report.stuck, None);
        assert_eq!(&world.retired[..2], ["run-0", "run-1"]);
        assert!(
            render(&report).contains("24 retired in the last hour"),
            "{}",
            render(&report)
        );

        // An hour on, the retires age out of the page's count.
        world.now += HOUR_MS;
        tick(&mut world, &shared).unwrap();
        assert!(shared.budget.report().retired_at_ms.is_empty());
    }

    #[test]
    fn a_tick_waits_while_a_release_pass_holds_the_floor() {
        let shared = PipeFloorShared::default();
        let mut world = World::new(60, 112 * KIB);
        let held = shared.window.lock().unwrap();
        assert_eq!(tick(&mut world, &shared), None);
        assert!(world.retired.is_empty());
        drop(held);
        assert!(tick(&mut world, &shared).is_some());
    }

    #[test]
    fn a_stuck_state_is_reported_once_as_it_begins_and_once_as_it_ends() {
        let shared = PipeFloorShared::default();
        let mut world = World::new(2, 64 * KIB);
        world.protected = 5 * 1024 * KIB;
        let first = tick(&mut world, &shared).unwrap();
        assert_eq!(first.stuck_began, Some(Stuck::ProtectedOverBudget));
        assert_eq!(first.retired, 2, "every candidate still goes");
        let second = tick(&mut world, &shared).unwrap();
        assert_eq!((second.stuck_began, second.stuck_ended), (None, None));
        assert!(render(&shared.budget.report()).contains("stuck: protected idle sessions"));
        world.protected = 0;
        let third = tick(&mut world, &shared).unwrap();
        assert_eq!(third.stuck_ended, Some(Stuck::ProtectedOverBudget));
        assert_eq!(third.stuck_began, None);

        // Every pick refused is its own stuck state.
        let shared = PipeFloorShared::default();
        let mut world = World::new(60, 112 * KIB);
        world.refuse = (0..60).map(|index| format!("run-{index}")).collect();
        assert_eq!(
            tick(&mut world, &shared).unwrap().stuck_began,
            Some(Stuck::AllRefused)
        );
        assert_eq!(tick(&mut world, &shared).unwrap().stuck_began, None);
    }

    #[test]
    fn a_lost_claim_leaves_the_winners_claim_held() {
        let state = BudgetState::default();
        let held = state.claim().expect("the first claim wins");
        assert!(state.claim().is_none());
        assert!(state.claim().is_none());
        assert!(state.in_flight.load(Ordering::Acquire), "still held");
        drop(held);
        assert!(state.claim().is_some());
    }

    #[test]
    fn an_unmeasured_or_partial_census_does_nothing() {
        struct Partial(World);
        impl BudgetWorld for Partial {
            fn census(&mut self) -> Result<Attribution, String> {
                Ok(Attribution {
                    partial: true,
                    ..self.0.census()?
                })
            }
            fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
                self.0.plan(weights, budget)
            }
            fn retire(&mut self, run_id: &str) -> RetireAttempt {
                self.0.retire(run_id)
            }
            fn now_ms(&mut self) -> u64 {
                self.0.now_ms()
            }
        }
        let shared = PipeFloorShared::default();
        let mut partial = Partial(World::new(60, 112 * KIB));
        assert_eq!(tick(&mut partial, &shared), None);
        assert!(partial.0.retired.is_empty());
        assert!(!shared.budget.report().measured);

        struct Unmeasured(World);
        impl BudgetWorld for Unmeasured {
            fn census(&mut self) -> Result<Attribution, String> {
                Ok(Attribution {
                    pipe_buffers_measured: false,
                    ..self.0.census()?
                })
            }
            fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
                self.0.plan(weights, budget)
            }
            fn retire(&mut self, run_id: &str) -> RetireAttempt {
                self.0.retire(run_id)
            }
            fn now_ms(&mut self) -> u64 {
                self.0.now_ms()
            }
        }
        let shared = PipeFloorShared::default();
        let mut world = Unmeasured(World::new(60, 112 * KIB));
        assert_eq!(tick(&mut world, &shared), None);
        assert!(world.0.retired.is_empty());
        assert!(!shared.budget.report().measured);
    }
}
