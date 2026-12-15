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
use crate::agent_process::gc::{ChosenIdle, PipeBudgetEvictions};

/// Three eighths of the kernel's budget, 6 MiB. At the 12-13 measurement an
/// idle session holds about 280 KiB of pipe buffers, so this holds about
/// 21 to 24 of them, and it leaves 10 MiB for active sessions, executor
/// builds and the desktop: a peak of 27 active sessions at that size is
/// about 7.5 MiB, which rules out 8 MiB. A byte budget, not a count, because
/// a Codex session holds about 2.5 times a Claude one. A constant tuned by
/// the floor-held metric, with `harness.warm-continuation-share-daily` as
/// its guard, not an adaptive rule.
pub(crate) const IDLE_PIPE_BUDGET_BYTES: u64 = 3 * KERNEL_PIPE_BUDGET_BYTES / 8;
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
    /// Of `idle_bytes`, what protected idle sessions hold.
    pub protected_bytes: u64,
    /// Of `idle_bytes`, what unprotected (evictable) idle sessions hold.
    pub candidate_bytes: u64,
    pub active_count: usize,
    /// What active sessions hold: never the budget's, but the room it leaves.
    pub active_bytes: u64,
    /// Every pipe buffer on the host, sessions or not.
    pub host_bytes: u64,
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
    /// The info line logged when the tick retired anything.
    pub retire_line: Option<String>,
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
    let (active_count, active_bytes) = census
        .sessions
        .iter()
        .filter(|session| session.state == SessionState::Active)
        .fold((0usize, 0u64), |(count, bytes), session| {
            (count + 1, bytes + session.pipe_buffer_bytes)
        });
    let host_bytes = census.host_pipe_buffer_bytes;
    let plan = world.plan(&weights, IDLE_PIPE_BUDGET_BYTES);
    let mut retired = 0usize;
    let mut freed = 0u64;
    let mut attempted = 0usize;
    let now = world.now_ms();
    let mut retired_at = Vec::new();
    let mut victims = Vec::new();
    for run_id in plan.runs.iter().take(MAX_RETIRES_PER_TICK) {
        attempted += 1;
        match world.retire(run_id) {
            RetireAttempt::Released => {
                let bytes = weights.get(run_id).copied().unwrap_or_default();
                retired += 1;
                freed += bytes;
                retired_at.push(now);
                victims.push(describe_victim(run_id, plan.chosen.get(run_id), bytes));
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
    let census_headroom = Headroom {
        idle_bytes: plan.idle_bytes,
        protected_bytes: plan.protected_bytes,
        candidate_bytes: plan.candidate_bytes,
        active_count,
        active_bytes,
        host_bytes,
    };
    let mut report = shared
        .budget
        .report
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let previous = report.stuck;
    report.measured = true;
    report.idle_count = plan.idle_count - retired;
    report.idle_bytes = idle_bytes;
    report.protected_bytes = plan.protected_bytes;
    report.candidate_bytes = plan.candidate_bytes.saturating_sub(freed);
    report.active_count = active_count;
    report.active_bytes = active_bytes;
    report.host_bytes = host_bytes;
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
        retire_line: (retired > 0).then(|| {
            format!(
                "idle pipe budget: retired {retired} idle session(s) [{}], freeing {freed} B; {}",
                victims.join("; "),
                census_headroom.describe()
            )
        }),
    };
    // One line when a stuck state begins and one when it ends, never one a
    // tick: a host that stays stuck stays quiet.
    if let Some(ended) = outcome.stuck_ended {
        log::info!(
            "idle pipe budget: no longer stuck ({}); {}",
            ended.describe(),
            census_headroom.describe()
        );
    }
    if let Some(began) = outcome.stuck_began {
        log::warn!(
            "idle pipe budget: stuck over {} B: {}; {}",
            IDLE_PIPE_BUDGET_BYTES,
            began.describe(),
            census_headroom.describe()
        );
    }
    if let Some(line) = &outcome.retire_line {
        log::info!("{line}");
    } else {
        log::debug!(
            "idle pipe budget: {} idle session(s); {}",
            plan.idle_count,
            census_headroom.describe()
        );
    }
    Some(outcome)
}

/// The pool, active and host figures every tick line ends with: one
/// snapshot, the census the tick planned from, before any of its retires,
/// so the evictable bytes are the pool its victims were chosen out of.
struct Headroom {
    idle_bytes: u64,
    protected_bytes: u64,
    candidate_bytes: u64,
    active_count: usize,
    active_bytes: u64,
    host_bytes: u64,
}

impl Headroom {
    fn describe(&self) -> String {
        format!(
            "at the census: idle sessions held {} B of {} B (protected {} B, evictable {} B); \
             {} active session(s) held {} B; host pipe buffers {} B of {} B",
            self.idle_bytes,
            IDLE_PIPE_BUDGET_BYTES,
            self.protected_bytes,
            self.candidate_bytes,
            self.active_count,
            self.active_bytes,
            self.host_bytes,
            KERNEL_PIPE_BUDGET_BYTES
        )
    }
}

/// One retired run for the retire line: how long it sat idle (in seconds,
/// since the question is how short an idle the budget takes), what it held,
/// and which relevance bonuses it carried.
fn describe_victim(run_id: &str, chosen: Option<&ChosenIdle>, bytes: u64) -> String {
    let Some(chosen) = chosen else {
        return format!("{run_id} (idle ?, {bytes} B)");
    };
    format!(
        "{run_id} (idle {}s, {bytes} B{}{})",
        chosen.idle_secs,
        if chosen.blocked { ", blocked" } else { "" },
        if chosen.viewed { ", viewed" } else { "" }
    )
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
    let protected = if report.protected_bytes > 0 {
        format!(" (protected {})", mib(report.protected_bytes))
    } else {
        String::new()
    };
    format!(
        "  - Idle pipe budget: {} idle session{} hold {}{protected} of pipe buffers (budget {} \
         of the kernel's {}); {retired} retired in the last hour; {} active session{} hold {}; \
         host pipe buffers {} of the kernel's {}{}\n",
        report.idle_count,
        if report.idle_count == 1 { "" } else { "s" },
        mib(report.idle_bytes),
        mib(IDLE_PIPE_BUDGET_BYTES),
        mib(KERNEL_PIPE_BUDGET_BYTES),
        report.active_count,
        if report.active_count == 1 { "" } else { "s" },
        mib(report.active_bytes),
        mib(report.host_bytes),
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
        /// Active sessions: counted for headroom, never weighed.
        active: Vec<(String, u64)>,
        host: u64,
        /// Runs whose fences refuse them.
        refuse: Vec<String>,
        /// Runs the collector reports as viewed recently.
        viewed: Vec<String>,
        /// Bytes protected sessions hold, never chosen.
        protected: u64,
        /// The runs the last plan was asked to weigh.
        weighed: Vec<String>,
        retired: Vec<String>,
        now: u64,
    }

    impl World {
        fn new(idle: usize, each: u64) -> Self {
            Self {
                idle: (0..idle)
                    .map(|index| (format!("run-{index}"), each))
                    .collect(),
                active: Vec::new(),
                host: 0,
                refuse: Vec::new(),
                viewed: Vec::new(),
                protected: 0,
                weighed: Vec::new(),
                retired: Vec::new(),
                now: 10 * HOUR_MS,
            }
        }
    }

    fn session(run: &str, state: SessionState, bytes: u64) -> SessionCount {
        SessionCount {
            run_id: run.to_string(),
            session_id: None,
            job_id: None,
            family: "claude-cli".into(),
            state,
            processes: 2,
            pipe_fds: 8,
            pipe_buffer_bytes: bytes,
        }
    }

    impl BudgetWorld for World {
        fn census(&mut self) -> Result<Attribution, String> {
            let idle = self
                .idle
                .iter()
                .filter(|(run, _)| !self.retired.contains(run))
                .map(|(run, bytes)| session(run, SessionState::Idle, *bytes));
            let active = self
                .active
                .iter()
                .map(|(run, bytes)| session(run, SessionState::Active, *bytes));
            Ok(Attribution {
                supported: true,
                pipe_buffers_measured: true,
                sessions: idle.chain(active).collect(),
                host_pipe_buffer_bytes: self.host,
                ..Attribution::default()
            })
        }
        fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
            self.weighed = weights.keys().cloned().collect();
            // Oldest first is index order here; the collector's ordering is
            // tested where it lives.
            let candidate_bytes = weights.values().sum::<u64>();
            let idle_bytes = candidate_bytes + self.protected;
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
                protected_bytes: self.protected,
                candidate_bytes,
                over_after: remaining.saturating_sub(budget),
                chosen: chosen
                    .iter()
                    .map(|run| {
                        let idle = ChosenIdle {
                            idle_secs: 600,
                            blocked: false,
                            viewed: self.viewed.contains(run),
                        };
                        (run.clone(), idle)
                    })
                    .collect(),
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
    const MIB: u64 = 1024 * KIB;

    #[test]
    fn the_budget_is_six_mib() {
        assert_eq!(IDLE_PIPE_BUDGET_BYTES, 6 * MIB);
    }

    #[test]
    fn a_tick_retires_at_most_ten_and_the_next_finishes_the_trim() {
        // 80 idle sessions of 112 KiB: 8.75 MiB against a 6 MiB budget
        // needs 26 retires, ten a tick.
        let shared = PipeFloorShared::default();
        let mut world = World::new(80, 112 * KIB);
        let outcome = tick(&mut world, &shared).unwrap();
        assert_eq!(outcome.retired, MAX_RETIRES_PER_TICK);
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 10);
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 6);
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 0);
        let report = shared.budget.report();
        assert!(report.idle_bytes <= IDLE_PIPE_BUDGET_BYTES, "{report:?}");
        assert_eq!(report.idle_count, 54);
        assert_eq!(report.retired_at_ms.len(), 26);
        assert_eq!(report.stuck, None);
        assert_eq!(&world.retired[..2], ["run-0", "run-1"]);
        assert!(
            render(&report).contains("26 retired in the last hour"),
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
        world.protected = 7 * MIB;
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
        let mut world = World::new(80, 112 * KIB);
        world.refuse = (0..80).map(|index| format!("run-{index}")).collect();
        assert_eq!(
            tick(&mut world, &shared).unwrap().stuck_began,
            Some(Stuck::AllRefused)
        );
        assert_eq!(tick(&mut world, &shared).unwrap().stuck_began, None);
    }

    #[test]
    fn a_tick_reports_active_and_host_headroom() {
        let shared = PipeFloorShared::default();
        let mut world = World::new(2, 64 * KIB);
        world.active = (0..3)
            .map(|index| (format!("active-{index}"), 280 * KIB))
            .collect();
        world.host = 9 * MIB;
        assert_eq!(tick(&mut world, &shared).unwrap().retired, 0);
        let report = shared.budget.report();
        assert_eq!(report.active_count, 3);
        assert_eq!(report.active_bytes, 840 * KIB);
        assert_eq!(report.host_bytes, 9 * MIB);
        assert!(
            world.weighed.iter().all(|run| run.starts_with("run-")),
            "active sessions are never weighed: {:?}",
            world.weighed
        );
        let line = render(&report);
        assert!(line.contains("3 active sessions hold 0.8 MiB"), "{line}");
        assert!(line.contains("host pipe buffers 9.0 MiB"), "{line}");
        assert!(!line.contains("protected"), "{line}");
    }

    #[test]
    fn a_retire_reports_each_victims_bonuses_and_the_pools_split() {
        // 80 x 112 KiB evictable plus 1 MiB protected; the first tick
        // retires ten.
        let shared = PipeFloorShared::default();
        let mut world = World::new(80, 112 * KIB);
        world.protected = MIB;
        let outcome = tick(&mut world, &shared).unwrap();
        assert_eq!(outcome.retired, 10);
        // The log names the pool the victims were chosen from; the report
        // keeps what remains after them.
        let line = outcome.retire_line.unwrap();
        assert!(line.contains("freeing 1146880 B"), "{line}");
        assert!(
            line.contains("idle sessions held 10223616 B of 6291456 B"),
            "{line}"
        );
        assert!(
            line.contains("(protected 1048576 B, evictable 9175040 B)"),
            "{line}"
        );
        assert!(line.contains("run-0 (idle 600s, 114688 B)"), "{line}");
        let report = shared.budget.report();
        assert_eq!(report.protected_bytes, MIB);
        assert_eq!(report.candidate_bytes, 70 * 112 * KIB);
        assert_eq!(report.idle_bytes, MIB + 70 * 112 * KIB);
        assert!(render(&report).contains("(protected 1.0 MiB)"));

        let viewed = ChosenIdle {
            idle_secs: 7,
            blocked: false,
            viewed: true,
        };
        assert_eq!(
            describe_victim("run-0", Some(&viewed), 280 * KIB),
            "run-0 (idle 7s, 286720 B, viewed)"
        );
        let both = ChosenIdle {
            blocked: true,
            ..viewed
        };
        assert_eq!(
            describe_victim("run-1", Some(&both), 10),
            "run-1 (idle 7s, 10 B, blocked, viewed)"
        );
        assert_eq!(describe_victim("run-2", None, 10), "run-2 (idle ?, 10 B)");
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
