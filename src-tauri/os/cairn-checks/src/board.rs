use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

pub fn check_phase_status(
    phase: Option<&str>,
    label: Option<&str>,
    diagnostic: Option<String>,
) -> CheckPhaseStatus {
    let label = match phase {
        Some("queued") => Some("queued".to_string()),
        _ => label.map(str::to_string),
    };
    debug_assert!(label.as_deref().is_none_or(|value| {
        !value.contains('·') && !value.to_ascii_lowercase().contains("behind")
    }));
    CheckPhaseStatus {
        phase: phase.map(str::to_string),
        label,
        diagnostic,
        ..CheckPhaseStatus::default()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CheckPhaseStatus {
    pub phase: Option<String>,
    pub label: Option<String>,
    pub diagnostic: Option<String>,
    pub executor: Option<String>,
    pub since_unix_ms: Option<u64>,
    pub held_by: Option<String>,
}

pub type CheckStatusNotify = Arc<dyn Fn(Vec<CheckStatusEntry>, CheckPhaseStatus) + Send + Sync>;

#[derive(Debug, Clone)]
pub enum BatchProgress {
    Request(String),
    Phase(CheckPhaseStatus),
    Output(String),
}

pub type BatchObserver = Arc<dyn Fn(BatchProgress) + Send + Sync>;

#[derive(Clone)]
pub struct CheckStatusBoard {
    pub entries: Arc<std::sync::Mutex<Vec<CheckStatusEntry>>>,
    pub phase: Arc<std::sync::Mutex<CheckPhaseStatus>>,
    pub lanes: Arc<std::sync::Mutex<BTreeMap<usize, CheckPhaseStatus>>>,
    pub durability_errors: Arc<std::sync::Mutex<Vec<ReviewDurabilityError>>>,
    pub lane: Option<usize>,
    pub notify: CheckStatusNotify,
    pub engine_owned: bool,
    pub observer: Option<BatchObserver>,
    pub request: Arc<std::sync::Mutex<Option<String>>>,
}

impl cairn_fleet::CheckProgress for CheckStatusBoard {
    fn transition(&self, index: usize, state: &str, annotation: Option<String>) {
        CheckStatusBoard::transition(self, index, state, annotation);
    }

    fn note_output(&self, chunk: &str) {
        CheckStatusBoard::note_output(self, chunk);
    }
}

impl CheckStatusBoard {
    pub fn new(names: impl IntoIterator<Item = String>, notify: CheckStatusNotify) -> Self {
        Self {
            entries: Arc::new(std::sync::Mutex::new(
                names
                    .into_iter()
                    .enumerate()
                    .map(|(index, name)| CheckStatusEntry {
                        index,
                        name,
                        state: "pending".into(),
                        annotation: None,
                        cached: false,
                        since_unix_ms: None,
                    })
                    .collect(),
            )),
            phase: Arc::new(std::sync::Mutex::new(CheckPhaseStatus::default())),
            lanes: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            durability_errors: Arc::new(std::sync::Mutex::new(Vec::new())),
            lane: None,
            notify,
            engine_owned: false,
            observer: None,
            request: Arc::default(),
        }
    }

    pub fn observed(name: &str, observer: BatchObserver) -> Self {
        let phases = observer.clone();
        Self {
            entries: Arc::new(std::sync::Mutex::new(vec![CheckStatusEntry {
                index: 0,
                name: name.to_string(),
                state: "pending".into(),
                annotation: None,
                cached: false,
                since_unix_ms: None,
            }])),
            phase: Arc::new(std::sync::Mutex::new(CheckPhaseStatus::default())),
            lanes: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            durability_errors: Arc::new(std::sync::Mutex::new(Vec::new())),
            lane: None,
            notify: Arc::new(move |_, phase| phases(BatchProgress::Phase(phase))),
            engine_owned: false,
            observer: Some(observer),
            request: Arc::default(),
        }
    }

    pub fn is_observed(&self) -> bool {
        self.observer.is_some()
    }

    pub fn note_request(&self, request_id: &str) {
        *self.request.lock().unwrap() = Some(request_id.to_string());
        if let Some(observer) = &self.observer {
            observer(BatchProgress::Request(request_id.to_string()));
        }
    }

    pub fn note_output(&self, chunk: &str) {
        if let Some(observer) = &self.observer {
            observer(BatchProgress::Output(chunk.to_string()));
        }
    }

    pub fn for_review_wave(
        names: impl IntoIterator<Item = String>,
        on_change: impl Fn(&[CheckStatusEntry]) + Send + Sync + 'static,
    ) -> Self {
        let mut board = Self::new(
            names,
            Arc::new(move |entries: Vec<CheckStatusEntry>, _| on_change(&entries)),
        );
        board.engine_owned = true;
        board
    }

    pub fn for_write_wave(
        names: impl IntoIterator<Item = String>,
        notify: CheckStatusNotify,
    ) -> Self {
        let mut board = Self::new(names, notify);
        board.engine_owned = true;
        board
    }

    pub fn engine_owns_verdicts(&self) -> bool {
        self.engine_owned
    }

    pub fn snapshot(&self) -> Vec<CheckStatusEntry> {
        self.entries.lock().unwrap().clone()
    }

    pub fn record_durability_error(&self, failure: ReviewDurabilityError) {
        let mut failures = self
            .durability_errors
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !failures.contains(&failure) {
            failures.push(failure);
        }
        drop(failures);
        self.emit();
    }

    pub fn durability_errors(&self) -> Vec<ReviewDurabilityError> {
        self.durability_errors
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn for_lane(&self, index: usize) -> Self {
        self.lanes.lock().unwrap().entry(index).or_default();
        Self {
            lane: Some(index),
            request: Arc::default(),
            ..self.clone()
        }
    }

    pub fn own_report(
        &self,
    ) -> impl Fn(Vec<CheckStatusEntry>, CheckPhaseStatus) -> (Vec<CheckStatusEntry>, CheckPhaseStatus)
           + Send
           + Sync
           + 'static {
        let lanes = self.lanes.clone();
        let lane = self.lane;
        move |entries, phase| match lane {
            None => (entries, phase),
            Some(index) => (
                entries
                    .into_iter()
                    .filter(|entry| entry.index == index)
                    .collect(),
                lanes
                    .lock()
                    .unwrap()
                    .get(&index)
                    .cloned()
                    .unwrap_or_default(),
            ),
        }
    }

    pub fn lane_snapshot(&self, name: &str) -> Vec<CheckStatusEntry> {
        let entries = self.snapshot();
        let Some(entry) = entries.iter().find(|entry| entry.name == name) else {
            return Vec::new();
        };
        let lanes = self.lanes.lock().unwrap();
        if lanes.contains_key(&entry.index) {
            vec![entry.clone()]
        } else {
            entries
                .into_iter()
                .filter(|entry| !lanes.contains_key(&entry.index))
                .collect()
        }
    }

    pub fn lane_phase(&self, name: &str) -> CheckPhaseStatus {
        let index = self
            .entries
            .lock()
            .unwrap()
            .iter()
            .find(|entry| entry.name == name)
            .map(|entry| entry.index);
        let lanes = self.lanes.lock().unwrap();
        index
            .and_then(|index| lanes.get(&index).cloned())
            .unwrap_or_else(|| self.phase.lock().unwrap().clone())
    }

    pub fn executor(&self) -> Option<String> {
        let lanes = self.lanes.lock().unwrap();
        if let Some(lane) = self.lane {
            return lanes.get(&lane).and_then(|phase| phase.executor.clone());
        }
        let Some(first) = lanes.values().next() else {
            return self.phase.lock().unwrap().executor.clone();
        };
        let executor = first.executor.clone()?;
        lanes
            .values()
            .all(|phase| phase.executor.as_ref() == Some(&executor))
            .then_some(executor)
    }

    fn phase_lane(&self, index: Option<usize>) -> Option<usize> {
        let lanes = self.lanes.lock().unwrap();
        self.lane
            .or_else(|| index.filter(|index| lanes.contains_key(index)))
    }

    pub fn update_phase(&self, index: Option<usize>, update: impl FnOnce(&mut CheckPhaseStatus)) {
        match self.phase_lane(index) {
            Some(lane) => update(self.lanes.lock().unwrap().entry(lane).or_default()),
            None => update(&mut self.phase.lock().unwrap()),
        }
    }

    pub fn request_is_recorded(&self, index: usize) -> bool {
        let lane = self.phase_lane(Some(index));
        let lanes = self.lanes.lock().unwrap();
        self.entries
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| match lane {
                Some(lane) => lane == entry.index,
                None => !lanes.contains_key(&entry.index),
            })
            .all(|entry| matches!(entry.state.as_str(), "passed" | "failed" | "unverified"))
    }

    pub fn wave_phase(&self) -> CheckPhaseStatus {
        // WHY: Copy entries before locking lanes to avoid deadlock with request_is_recorded, which locks lanes first.
        let entries = self.snapshot();
        let lanes = self.lanes.lock().unwrap();
        if lanes.is_empty() {
            return self.phase.lock().unwrap().clone();
        }
        let shared_pending = entries.iter().any(|entry| {
            !lanes.contains_key(&entry.index)
                && !matches!(entry.state.as_str(), "passed" | "failed" | "unverified")
        });
        let shared = shared_pending.then(|| self.phase.lock().unwrap().clone());
        let rank = |phase: &CheckPhaseStatus| match phase.phase.as_deref() {
            Some("running") => 3,
            Some("queued") => 2,
            Some(_) => 1,
            None => 0,
        };
        let mut furthest = CheckPhaseStatus::default();
        for phase in lanes.values().cloned().chain(shared) {
            if rank(&phase) > rank(&furthest) {
                furthest = phase;
            }
        }
        furthest
    }

    pub fn emit(&self) {
        let entries = self.entries.lock().unwrap().clone();
        (self.notify)(entries, self.wave_phase());
    }

    pub fn emit_initial(&self) {
        self.emit();
    }

    pub fn transition(&self, index: usize, state: &str, annotation: Option<String>) {
        self.transition_with_cache(index, state, annotation, false);
    }

    pub fn transition_cached(&self, index: usize, state: &str, annotation: Option<String>) {
        self.transition_with_cache(index, state, annotation, true);
    }

    pub fn transition_with_cache(
        &self,
        index: usize,
        state: &str,
        annotation: Option<String>,
        cached: bool,
    ) {
        {
            let mut entries = self.entries.lock().unwrap();
            if let Some(entry) = entries.get_mut(index) {
                if entry.state != state || entry.since_unix_ms.is_none() {
                    entry.since_unix_ms = Some(chrono::Utc::now().timestamp_millis().max(0) as u64);
                }
                entry.state = state.to_string();
                entry.annotation = annotation;
                entry.cached = cached;
            }
        }
        if state == "running" {
            self.update_phase(Some(index), |phase| {
                if phase.phase.as_deref() != Some("running") {
                    phase.phase = Some("running".into());
                    phase.label = Some("running checks".into());
                    phase.diagnostic = None;
                    phase.held_by = None;
                }
            });
        } else if self.request_is_recorded(index) {
            self.update_phase(Some(index), |phase| *phase = CheckPhaseStatus::default());
        }
        self.emit();
    }

    pub fn set_phase(&self, phase: Option<&str>, label: Option<&str>, diagnostic: Option<String>) {
        self.update_phase(None, |status| {
            *status = check_phase_status(phase, label, diagnostic)
        });
        self.emit();
    }

    pub fn show_phase(&self, status: CheckPhaseStatus) {
        self.update_phase(None, |phase| *phase = status);
        self.emit();
    }
}

#[derive(Default)]
pub struct WriteWaveBoards {
    next: std::sync::atomic::AtomicU64,
    boards: std::sync::Mutex<HashMap<String, Vec<(u64, CheckStatusBoard)>>>,
}

impl WriteWaveBoards {
    pub fn publish(
        self: &Arc<Self>,
        job_id: &str,
        board: &CheckStatusBoard,
    ) -> PublishedWriteWaveBoard {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.boards
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(job_id.to_string())
            .or_default()
            .push((id, board.clone()));
        PublishedWriteWaveBoard {
            boards: self.clone(),
            job_id: job_id.to_string(),
            id,
        }
    }

    pub fn lane(&self, job_id: &str, name: &str) -> Option<CheckStatusBoard> {
        self.boards
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(job_id)?
            .iter()
            .rev()
            .map(|(_, board)| board)
            .find(|board| board.snapshot().iter().any(|entry| entry.name == name))
            .cloned()
    }
}

pub struct PublishedWriteWaveBoard {
    boards: Arc<WriteWaveBoards>,
    job_id: String,
    id: u64,
}

impl Drop for PublishedWriteWaveBoard {
    fn drop(&mut self) {
        let mut boards = self
            .boards
            .boards
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(published) = boards.get_mut(&self.job_id) {
            published.retain(|(id, _)| *id != self.id);
            if published.is_empty() {
                boards.remove(&self.job_id);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WaveStage {
    #[default]
    Planning,
    Preparing,
    Queued,
    Running,
}

impl WaveStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planning => "planning",
            Self::Preparing => "preparing",
            Self::Queued => "queued",
            Self::Running => "running",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WaveProgress {
    pub stage: WaveStage,
    pub executor: Option<String>,
    pub since_unix_ms: Option<u64>,
    pub reason: Option<String>,
    pub admitted: bool,
    pub phases: WavePhases,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WavePhases {
    pub planning_ms: Option<u64>,
    pub suite_count: Option<usize>,
    pub fixer_count: Option<usize>,
    pub dispatch_started_unix_ms: Option<u64>,
    pub admitted_unix_ms: Option<u64>,
    pub lanes: BTreeMap<String, LaneClock>,
    pub recording_since: Option<std::time::Instant>,
    pub record_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LaneClock {
    pub running_unix_ms: Option<u64>,
    pub settled_unix_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneTiming<'a> {
    pub name: &'a str,
    pub queue_ms: u64,
    pub exec_ms: u64,
}

impl WavePhases {
    fn observe_lanes(&mut self, entries: &[CheckStatusEntry]) {
        for entry in entries.iter().filter(|entry| !entry.cached) {
            let stamp = entry
                .since_unix_ms
                .unwrap_or_else(|| chrono::Utc::now().timestamp_millis().max(0) as u64);
            match entry.state.as_str() {
                "pending" => {}
                "running" => {
                    let clock = self.lanes.entry(entry.name.clone()).or_default();
                    clock.running_unix_ms.get_or_insert(stamp);
                    clock.settled_unix_ms = None;
                }
                _ => {
                    if let Some(clock) = self.lanes.get_mut(&entry.name) {
                        clock.settled_unix_ms.get_or_insert(stamp);
                    }
                }
            }
        }
    }

    pub fn lane_timings(&self, now_unix_ms: u64) -> Vec<LaneTiming<'_>> {
        self.lanes
            .iter()
            .filter_map(|(name, clock)| {
                let running = clock.running_unix_ms?;
                let dispatched = self.dispatch_started_unix_ms.unwrap_or(running);
                Some(LaneTiming {
                    name,
                    queue_ms: running.saturating_sub(dispatched),
                    exec_ms: clock
                        .settled_unix_ms
                        .unwrap_or(now_unix_ms)
                        .saturating_sub(running),
                })
            })
            .collect()
    }
}

pub fn wave_progress(
    previous: &WaveProgress,
    entries: &[CheckStatusEntry],
    phase: &CheckPhaseStatus,
) -> WaveProgress {
    let mut next = wave_stage_progress(previous, entries, phase);
    next.phases = previous.phases.clone();
    next.phases.observe_lanes(entries);
    if next.admitted && next.phases.admitted_unix_ms.is_none() {
        next.phases.admitted_unix_ms = Some(chrono::Utc::now().timestamp_millis().max(0) as u64);
    }
    next
}

fn wave_stage_progress(
    previous: &WaveProgress,
    entries: &[CheckStatusEntry],
    phase: &CheckPhaseStatus,
) -> WaveProgress {
    let running_phase = phase.phase.as_deref() == Some("running");
    if running_phase || entries.iter().any(|entry| entry.state == "running") {
        let carried = (previous.stage == WaveStage::Running).then_some(previous);
        let claimed = running_phase.then_some(phase);
        return WaveProgress {
            stage: WaveStage::Running,
            executor: claimed
                .and_then(|phase| phase.executor.clone())
                .or_else(|| carried.and_then(|previous| previous.executor.clone())),
            since_unix_ms: claimed
                .and_then(|phase| phase.since_unix_ms)
                .or_else(|| carried.and_then(|previous| previous.since_unix_ms)),
            reason: None,
            admitted: true,
            phases: WavePhases::default(),
        };
    }
    match phase.phase.as_deref() {
        Some("queued") => WaveProgress {
            stage: WaveStage::Queued,
            executor: None,
            since_unix_ms: phase.since_unix_ms,
            reason: phase.held_by.clone().or_else(|| phase.diagnostic.clone()),
            admitted: previous.admitted,
            phases: WavePhases::default(),
        },
        Some("dispatching" | "provisioning") => WaveProgress {
            stage: WaveStage::Preparing,
            executor: None,
            since_unix_ms: phase.since_unix_ms,
            reason: phase.diagnostic.clone(),
            admitted: previous.admitted,
            phases: WavePhases::default(),
        },
        _ => previous.clone(),
    }
}

pub fn wave_status_notify(
    emit: impl Fn(Vec<CheckStatusEntry>, CheckPhaseStatus) + Send + Sync + 'static,
    progress: tokio::sync::watch::Sender<WaveProgress>,
) -> CheckStatusNotify {
    Arc::new(move |checks, phase_status| {
        progress.send_if_modified(|current| {
            let next = wave_progress(current, &checks, &phase_status);
            let changed = *current != next;
            *current = next;
            changed
        });
        emit(checks, phase_status);
    })
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckStatusEntry {
    pub index: usize,
    pub name: String,
    pub state: String,
    pub annotation: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReviewDurabilityError {
    pub member: String,
    pub step: String,
    pub error: String,
}

#[cfg(test)]
mod tests;

use cairn_core_base::duration::human_duration;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "phase")]
pub enum LaneProgress {
    #[serde(rename_all = "camelCase")]
    Running { since_unix_ms: Option<u64> },
    #[serde(rename_all = "camelCase")]
    Finished {
        since_unix_ms: Option<u64>,
        annotation: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Queued { behind: Option<String> },
    #[serde(rename_all = "camelCase")]
    Shared { request_id: Option<String> },
    #[serde(rename_all = "camelCase")]
    Dispatching {
        dispatch_phase: String,
        label: Option<String>,
        diagnostic: Option<String>,
        since_unix_ms: Option<u64>,
    },
}

impl LaneProgress {
    pub fn is_started(&self) -> bool {
        match self {
            Self::Queued { .. } => false,
            Self::Dispatching { dispatch_phase, .. } => dispatch_phase == "running",
            _ => true,
        }
    }

    pub fn describe(&self, now_unix_ms: u64) -> String {
        match self {
            Self::Running {
                since_unix_ms: Some(since),
            } => format!(
                "running for {}",
                human_duration(now_unix_ms.saturating_sub(*since))
            ),
            Self::Running {
                since_unix_ms: None,
            } => "running".to_string(),
            Self::Finished {
                annotation: Some(annotation),
                ..
            } => annotation.clone(),
            Self::Finished { .. } => "finished; awaiting recording".to_string(),
            Self::Queued { behind: Some(name) } => format!("queued behind {name}"),
            Self::Queued { behind: None } => "queued".to_string(),
            Self::Shared {
                request_id: Some(id),
            } => format!("answered by a shared execution (request {id})"),
            Self::Shared { request_id: None } => "answered by a shared execution".to_string(),
            Self::Dispatching {
                dispatch_phase,
                label,
                diagnostic,
                ..
            } => {
                let label = label.as_deref().unwrap_or(dispatch_phase);
                match diagnostic {
                    Some(diagnostic) => format!("{label}: {diagnostic}"),
                    None => label.to_string(),
                }
            }
        }
    }

    pub fn summary(&self, now_unix_ms: u64) -> String {
        let Self::Dispatching {
            dispatch_phase,
            label,
            diagnostic,
            since_unix_ms,
        } = self
        else {
            return self.describe(now_unix_ms);
        };
        let label = label.as_deref().unwrap_or(dispatch_phase);
        let head = match since_unix_ms {
            Some(since) => format!(
                "{label} for {}",
                human_duration(now_unix_ms.saturating_sub(*since))
            ),
            None => label.to_string(),
        };
        let reasons = placement_reason_clauses(diagnostic.as_deref().unwrap_or_default());
        if reasons.is_empty() {
            return clip_summary(&head, LANE_SUMMARY_CHARS);
        }
        let budget = LANE_SUMMARY_CHARS.saturating_sub(head.chars().count() + 2);
        let mut reason = String::new();
        for clause in &reasons {
            let joined = if reason.is_empty() {
                clause.to_string()
            } else {
                format!("{reason}; {clause}")
            };
            if joined.chars().count() > budget.saturating_sub(3) {
                reason = if reason.is_empty() {
                    clip_summary(clause, budget)
                } else {
                    format!("{reason}; \u{2026}")
                };
                break;
            }
            reason = joined;
        }
        clip_summary(&format!("{head}: {reason}"), LANE_SUMMARY_CHARS)
    }
}

pub fn placement_reason_clauses(account: &str) -> Vec<&str> {
    account
        .split("; ")
        .map(|clause| match clause.split_once("): ") {
            Some((account, rest)) if account.starts_with("placement of request ") => rest,
            _ => clause,
        })
        .map(str::trim)
        .filter(|clause| {
            !clause.is_empty()
                && !clause.starts_with("placement of request ")
                && !clause.starts_with("parked since ")
                && !clause.starts_with("superseded refusals: ")
                && !clause.starts_with("earlier declined by ")
        })
        .collect()
}

pub const LANE_SUMMARY_CHARS: usize = 300;

fn clip_summary(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let kept: String = text.chars().take(limit.saturating_sub(1)).collect();
    format!("{}\u{2026}", kept.trim_end())
}

pub fn wave_lane_progress(
    board: &[CheckStatusEntry],
    name: &str,
    request_id: Option<&String>,
) -> Option<LaneProgress> {
    let entry = board.iter().find(|entry| entry.name == name)?;
    Some(match entry.state.as_str() {
        "running" => LaneProgress::Running {
            since_unix_ms: entry.since_unix_ms,
        },
        "finished" | "passed" | "failed" | "unverified" => LaneProgress::Finished {
            since_unix_ms: entry.since_unix_ms,
            annotation: (entry.state == "finished")
                .then(|| entry.annotation.clone())
                .flatten(),
        },
        "shared" => LaneProgress::Shared {
            request_id: request_id.cloned(),
        },
        _ => LaneProgress::Queued {
            behind: board
                .iter()
                .find(|other| other.state == "running")
                .map(|other| other.name.clone()),
        },
    })
}

pub fn grouped_lane_progress(
    board: &CheckStatusBoard,
    name: &str,
    request_id: Option<&String>,
) -> Option<LaneProgress> {
    let progress = wave_lane_progress(&board.lane_snapshot(name), name, request_id)?;
    if matches!(
        progress,
        LaneProgress::Queued { behind: None } | LaneProgress::Running { .. }
    ) {
        let phase = board.lane_phase(name);
        if let Some(dispatch_phase) = phase.phase.filter(|dispatch_phase| {
            !matches!(progress, LaneProgress::Running { .. })
                || (dispatch_phase == "running" && phase.diagnostic.is_some())
        }) {
            return Some(LaneProgress::Dispatching {
                dispatch_phase,
                label: phase.label,
                diagnostic: phase.diagnostic,
                since_unix_ms: phase.since_unix_ms,
            });
        }
    }
    Some(progress)
}
