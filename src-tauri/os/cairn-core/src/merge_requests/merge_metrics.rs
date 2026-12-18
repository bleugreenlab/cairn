use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use crate::messages::delivery::NudgeOutcome;

tokio::task_local! {
    static CURRENT: Arc<MergeAttempt>;
}

const LISTED_BRANCHES: usize = 20;

const LISTED_RESUME_JOBS: usize = 500;

const ERROR_CHARS: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Fetch,
    Prepare,
    Build,
    Validate,
    Publish,
    Bookkeeping,
    Settle,
    LockWait,
    Fold,
    Gates,
    ReservationWait,
    Take,
    ConfigPreflight,
    Recheck,
    Admission,
    SetAside,
    Install,
    RecordPublication,
}

impl Phase {
    const ALL: [Phase; 18] = [
        Phase::Fetch,
        Phase::Prepare,
        Phase::Build,
        Phase::Validate,
        Phase::Publish,
        Phase::Bookkeeping,
        Phase::Settle,
        Phase::LockWait,
        Phase::Fold,
        Phase::Gates,
        Phase::ReservationWait,
        Phase::Take,
        Phase::ConfigPreflight,
        Phase::Recheck,
        Phase::Admission,
        Phase::SetAside,
        Phase::Install,
        Phase::RecordPublication,
    ];

    fn key(self) -> &'static str {
        match self {
            Phase::Fetch => "fetch_ms",
            Phase::Prepare => "prepare_ms",
            Phase::Build => "build_ms",
            Phase::Validate => "validate_ms",
            Phase::Publish => "publish_ms",
            Phase::Bookkeeping => "bookkeeping_ms",
            Phase::Settle => "settle_ms",
            Phase::LockWait => "lock_wait_ms",
            Phase::Fold => "fold_ms",
            Phase::Gates => "gates_ms",
            Phase::ReservationWait => "reservation_wait_ms",
            Phase::Take => "take_ms",
            Phase::ConfigPreflight => "config_preflight_ms",
            Phase::Recheck => "recheck_ms",
            Phase::Admission => "admission_ms",
            Phase::SetAside => "set_aside_ms",
            Phase::Install => "install_ms",
            Phase::RecordPublication => "record_publication_ms",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum PreparationNote<'a> {
    Prepared {
        head_before: &'a str,
        head_after: &'a str,
        base_commit: &'a str,
        advanced: bool,
    },
    Refused {
        kind: &'static str,
    },
}

#[derive(Debug, Default)]
struct State {
    job_id: String,
    attempt_id: Option<String>,
    merge_request_id: Option<String>,
    pr_number: Option<i32>,
    source: Option<String>,
    target: Option<String>,
    route: Option<&'static str>,
    phases: [Option<Duration>; Phase::ALL.len()],
    open: Vec<OpenPhase>,
    next_timer: u64,
    landing_attempts: u32,
    source_preparations: u32,
    replays_issued: u32,
    last_refusal: Option<&'static str>,
    source_head_before: Option<String>,
    source_head_after: Option<String>,
    target_before: Option<String>,
    target_after: Option<String>,
    siblings: BTreeSet<String>,
    sibling_replays: u32,
    unattributed_branch_work: u32,
    wakes: BTreeMap<&'static str, u32>,
    resume_requested_jobs: BTreeSet<String>,
    bookmark_writes: Vec<BookmarkWrite>,
    unobserved_writes: BTreeSet<String>,
}

#[derive(Debug)]
struct OpenPhase {
    timer: u64,
    phase: Phase,
    since: Instant,
}

#[derive(Debug)]
struct BookmarkWrite {
    branch: String,
    role: &'static str,
    before: String,
    after: String,
}

const LISTED_WRITES: usize = 50;

impl State {
    fn add_phase(&mut self, phase: Phase, elapsed: Duration) {
        let slot = &mut self.phases[phase.index()];
        *slot = Some(slot.unwrap_or_default() + elapsed);
    }

    fn open_phase(&mut self, phase: Phase, now: Instant) -> u64 {
        if let Some(outer) = self.open.last_mut() {
            let (outer_phase, ran) = (outer.phase, now.saturating_duration_since(outer.since));
            outer.since = now;
            self.add_phase(outer_phase, ran);
        }
        self.next_timer += 1;
        self.open.push(OpenPhase {
            timer: self.next_timer,
            phase,
            since: now,
        });
        self.next_timer
    }

    fn close_phase(&mut self, timer: u64, now: Instant) {
        let Some(at) = self.open.iter().rposition(|open| open.timer == timer) else {
            return;
        };
        let closed = self.open.remove(at);
        if at < self.open.len() {
            return;
        }
        self.add_phase(closed.phase, now.saturating_duration_since(closed.since));
        if let Some(outer) = self.open.last_mut() {
            outer.since = now;
        }
    }

    fn role(&self, branch: &str) -> Option<Role> {
        let source = self.source.as_deref()?;
        Some(if branch == source {
            Role::Source
        } else if self.target.as_deref() == Some(branch) {
            Role::Target
        } else {
            Role::Sibling
        })
    }

    fn role_label(&self, branch: &str) -> &'static str {
        match self.role(branch) {
            Some(Role::Source) => "source",
            Some(Role::Target) => "target",
            Some(Role::Sibling) => "sibling",
            None => "unattributed",
        }
    }

    fn writes_by(&self, role: &str) -> usize {
        self.bookmark_writes
            .iter()
            .filter(|write| write.role == role)
            .count()
    }

    fn branch_work(&mut self, branch: &str, advanced: bool) -> Option<Role> {
        let role = self.role(branch);
        match role {
            Some(Role::Source | Role::Target) => {
                if advanced {
                    self.replays_issued += 1;
                }
            }
            Some(Role::Sibling) => {
                self.siblings.insert(branch.to_string());
                if advanced {
                    self.sibling_replays += 1;
                }
            }
            None => self.unattributed_branch_work += 1,
        }
        role
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Source,
    Target,
    Sibling,
}

#[derive(Debug)]
pub struct MergeAttempt {
    record: &'static str,
    started: Instant,
    state: Mutex<State>,
}

impl MergeAttempt {
    pub fn begin(job_id: &str) -> Arc<Self> {
        Arc::new(Self {
            record: "merge_attempt",
            started: Instant::now(),
            state: Mutex::new(State {
                job_id: job_id.to_string(),
                ..State::default()
            }),
        })
    }

    fn downstream_of(parent: &MergeAttempt) -> Arc<Self> {
        let identity = parent.with(|state| State {
            job_id: state.job_id.clone(),
            attempt_id: state.attempt_id.clone(),
            merge_request_id: state.merge_request_id.clone(),
            pr_number: state.pr_number,
            source: state.source.clone(),
            target: state.target.clone(),
            route: state.route,
            ..State::default()
        });
        Arc::new(Self {
            record: "merge_downstream",
            started: Instant::now(),
            state: Mutex::new(identity),
        })
    }

    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        f(&mut state)
    }

    pub fn record(&self, outcome: Result<(), &str>) -> serde_json::Value {
        let total = self.started.elapsed();
        self.with(|state| {
            let attributed: Duration = state.phases.iter().flatten().sum();
            let mut record = serde_json::json!({
                "record": self.record,
                "job_id": state.job_id,
                "attempt_id": state.attempt_id,
                "merge_request_id": state.merge_request_id,
                "pr_number": state.pr_number,
                "source": state.source,
                "target": state.target,
                "route": state.route,
                "outcome": if outcome.is_ok() { "succeeded" } else { "failed" },
                "error": outcome.err().map(|error| error.chars().take(ERROR_CHARS).collect::<String>()),
                "target_before": state.target_before,
                "target_after": state.target_after,
                "source_head_before": state.source_head_before,
                "source_head_after": state.source_head_after,
                "total_ms": millis(total),
                "unattributed_ms": millis(total.saturating_sub(attributed)),
                "landing_attempts": state.landing_attempts,
                "source_preparations": state.source_preparations,
                "replays_issued": state.replays_issued,
                "last_preparation_refusal": state.last_refusal,
                "sibling_preparations": state.siblings.len(),
                "sibling_preparation_branches": state.siblings.iter().take(LISTED_BRANCHES).collect::<Vec<_>>(),
                "sibling_replays": state.sibling_replays,
                "branch_write_coverage": "preparer_only",
                "retained_bookmark_writes": state.bookmark_writes.iter().take(LISTED_WRITES).map(|write| serde_json::json!({
                    "branch": write.branch,
                    "role": write.role,
                    "before": write.before,
                    "after": write.after,
                })).collect::<Vec<_>>(),
                "retained_bookmark_writes_truncated": state.bookmark_writes.len() > LISTED_WRITES,
                "retained_source_bookmark_writes": state.writes_by("source"),
                "retained_target_bookmark_writes": state.writes_by("target"),
                "retained_sibling_bookmark_writes": state.writes_by("sibling"),
                "unobserved_bookmark_writes": state.unobserved_writes,
                "unattributed_branch_work": state.unattributed_branch_work,
                "wake_requests": state.wakes.values().sum::<u32>(),
                "wakes": state.wakes,
                "resume_requested_job_count": state.resume_requested_jobs.len(),
                "resume_requested_jobs": state.resume_requested_jobs.iter().take(LISTED_RESUME_JOBS).collect::<Vec<_>>(),
                "resume_requested_jobs_truncated": state.resume_requested_jobs.len() > LISTED_RESUME_JOBS,
                "resumes_triggered": "unobserved",
            });
            for phase in Phase::ALL {
                record[phase.key()] = state.phases[phase.index()].map(millis).into();
            }
            record
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn phase_total(&self, phase: Phase) -> Option<Duration> {
        self.with(|state| state.phases[phase.index()])
    }

    pub fn finish(&self, result: &Result<String, String>) {
        emit(self.record(result.as_ref().map(|_| ()).map_err(String::as_str)));
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn build_id() -> &'static str {
    static BUILD: OnceLock<String> = OnceLock::new();
    BUILD.get_or_init(|| {
        cairn_common::build_identity::current_executable_build_id()
            .unwrap_or_else(|error| format!("unavailable:{error}"))
    })
}

fn emit(record: serde_json::Value) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => drop(runtime.spawn_blocking(move || log_record(record))),
        Err(_) => log_record(record),
    }
}

fn log_record(mut record: serde_json::Value) {
    record["build"] = build_id().into();
    record["boot"] = cairn_common::build_identity::process_boot_generation().into();
    record["emitted_at"] = chrono::Utc::now().to_rfc3339().into();
    let kind = record["record"]
        .as_str()
        .unwrap_or("merge_attempt")
        .to_string();
    log::info!("{kind} {record}");
}

fn current() -> Option<Arc<MergeAttempt>> {
    CURRENT.try_with(Arc::clone).ok()
}

fn update(f: impl FnOnce(&mut State)) {
    if let Some(attempt) = current() {
        attempt.with(f);
    }
}

pub async fn measured<F: Future>(attempt: Arc<MergeAttempt>, future: F) -> F::Output {
    CURRENT.scope(attempt, future).await
}

pub fn downstream<F>(future: F) -> impl Future<Output = Result<(), String>> + Send + 'static
where
    F: Future<Output = Result<(), String>> + Send + 'static,
{
    let parent = current();
    async move {
        let Some(parent) = parent else {
            return future.await;
        };
        let child = MergeAttempt::downstream_of(&parent);
        let output = CURRENT.scope(Arc::clone(&child), future).await;
        emit(child.record(output.as_ref().map(|_| ()).map_err(String::as_str)));
        output
    }
}

pub fn identify(merge_request_id: &str, pr_number: Option<i32>, source: &str, target: &str) {
    update(|state| {
        state.merge_request_id = Some(merge_request_id.to_string());
        state.pr_number = pr_number;
        state.source = Some(source.to_string());
        state.target = Some(target.to_string());
    });
}

pub fn journaled(attempt_id: &str) {
    update(|state| state.attempt_id = Some(attempt_id.to_string()));
}

pub fn route(route: &'static str) {
    update(|state| state.route = Some(route));
}

pub fn landed(commit: &str) {
    update(|state| state.target_after = Some(commit.to_string()));
}

pub fn landing_attempt() {
    update(|state| state.landing_attempts += 1);
}

// WHY: Time phases serially on the attempt's task; concurrent phases would be attributed by timer
// nesting rather than by the work they perform.
pub fn time(phase: Phase) -> PhaseTimer {
    let attempt = current();
    let timer = attempt.as_ref().map_or(0, |attempt| {
        attempt.with(|state| state.open_phase(phase, Instant::now()))
    });
    PhaseTimer { attempt, timer }
}

#[must_use = "a phase timer measures until it is dropped"]
pub struct PhaseTimer {
    attempt: Option<Arc<MergeAttempt>>,
    timer: u64,
}

impl Drop for PhaseTimer {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            let now = Instant::now();
            attempt.with(|state| state.close_phase(self.timer, now));
        }
    }
}

pub(crate) fn note_preparation(branch: &str, elapsed: Duration, note: PreparationNote<'_>) {
    update(|state| {
        let advanced = matches!(note, PreparationNote::Prepared { advanced: true, .. });
        let role = state.branch_work(branch, advanced);
        if !matches!(role, Some(Role::Source | Role::Target)) {
            return;
        }
        state.add_phase(Phase::Prepare, elapsed);
        if role != Some(Role::Source) {
            return;
        }
        state.source_preparations += 1;
        match note {
            PreparationNote::Prepared {
                head_before,
                head_after,
                base_commit,
                ..
            } => {
                if state.source_head_before.is_none() {
                    state.source_head_before = Some(head_before.to_string());
                }
                state.source_head_after = Some(head_after.to_string());
                state.target_before = Some(base_commit.to_string());
            }
            PreparationNote::Refused { kind } => state.last_refusal = Some(kind),
        }
    });
}

// WHY: Report on the attempt's task, not inside spawn_blocking, which cannot see its collector.
pub(crate) fn note_bookmark_writes(moves: &[(&str, &str, &str)]) {
    update(|state| {
        for (branch, before, after) in moves {
            let role = state.role_label(branch);
            state.bookmark_writes.push(BookmarkWrite {
                branch: branch.to_string(),
                role,
                before: before.to_string(),
                after: after.to_string(),
            });
        }
    });
}

pub(crate) fn note_unobserved_writes(branches: &[&str]) {
    update(|state| {
        state
            .unobserved_writes
            .extend(branches.iter().map(|branch| branch.to_string()));
    });
}

pub(crate) fn note_wake(job_id: &str, outcome: &Result<NudgeOutcome, String>) {
    update(|state| {
        let kind = match outcome {
            Ok(NudgeOutcome::NotWaking) => "not_waking",
            Ok(NudgeOutcome::Refused(_)) => "refused",
            Ok(NudgeOutcome::QueuedForActiveTurn) => "queued_for_active_turn",
            Ok(NudgeOutcome::Interrupted) => "interrupted",
            Ok(NudgeOutcome::Steered { .. }) => "steered",
            Ok(NudgeOutcome::Resumed) => "resume_dispatched",
            Ok(NudgeOutcome::SupersededWait { .. }) => "superseded_wait",
            Ok(NudgeOutcome::SetAsideTasks { .. }) => "set_aside_tasks",
            Ok(NudgeOutcome::Held(_)) => "held",
            Ok(NudgeOutcome::Declined(_)) => "declined",
            Err(_) => "failed",
        };
        *state.wakes.entry(kind).or_default() += 1;
        if matches!(
            outcome,
            Ok(NudgeOutcome::Resumed
                | NudgeOutcome::Interrupted
                | NudgeOutcome::SupersededWait { .. }
                | NudgeOutcome::SetAsideTasks { .. })
        ) {
            state.resume_requested_jobs.insert(job_id.to_string());
        }
    });
}
