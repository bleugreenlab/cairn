use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use cairn_common::pipe_health::KERNEL_PIPE_BUDGET_BYTES;

use super::census::{Attribution, SessionState};
use super::release::RetireAttempt;
use super::PipeFloorShared;
use crate::agent_process::gc::{ChosenIdle, PipeBudgetEvictions};

#[doc(hidden)]
pub const IDLE_PIPE_BUDGET_BYTES: u64 = 3 * KERNEL_PIPE_BUDGET_BYTES / 8;
#[doc(hidden)]
pub const MAX_RETIRES_PER_TICK: usize = 10;
#[doc(hidden)]
pub const HOUR_MS: u64 = 3_600_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Stuck {
    ProtectedOverBudget,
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct BudgetReport {
    pub measured: bool,
    pub idle_count: usize,
    pub idle_bytes: u64,
    pub protected_bytes: u64,
    pub candidate_bytes: u64,
    pub active_count: usize,
    pub active_bytes: u64,
    pub host_bytes: u64,
    pub retired_at_ms: VecDeque<u64>,
    pub stuck: Option<Stuck>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct BudgetState {
    pub in_flight: AtomicBool,
    pub(super) report: Mutex<BudgetReport>,
}

impl BudgetState {
    #[doc(hidden)]
    pub fn report(&self) -> BudgetReport {
        self.report
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    #[doc(hidden)]
    pub fn claim(&self) -> Option<InFlight<'_>> {
        // WHY: Dropping a guard for a lost claim would clear the winner's flag.
        if self.in_flight.swap(true, Ordering::AcqRel) {
            None
        } else {
            Some(InFlight(&self.in_flight))
        }
    }
}

#[doc(hidden)]
pub struct InFlight<'a>(&'a AtomicBool);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[doc(hidden)]
pub trait BudgetWorld {
    fn census(&mut self) -> Result<Attribution, String>;
    fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions;
    fn retire(&mut self, run_id: &str) -> RetireAttempt;
    fn now_ms(&mut self) -> u64;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct TickOutcome {
    pub retired: usize,
    pub stuck_began: Option<Stuck>,
    pub stuck_ended: Option<Stuck>,
    pub retire_line: Option<String>,
}

#[doc(hidden)]
pub fn tick(world: &mut impl BudgetWorld, shared: &PipeFloorShared) -> Option<TickOutcome> {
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

#[doc(hidden)]
pub fn describe_victim(run_id: &str, chosen: Option<&ChosenIdle>, bytes: u64) -> String {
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

#[doc(hidden)]
pub fn render(report: &BudgetReport) -> String {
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
