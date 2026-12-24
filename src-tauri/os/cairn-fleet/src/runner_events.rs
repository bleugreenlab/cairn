use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{
    sync_channel, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError,
};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{
    ReachHistory, ReachReport, ReachReportSource, ReachVerdict, RecordedReachReport,
};
use serde_json::{json, Value};

use cairn_common::deliberate_exits::{DeliberateExit, DeliberateExitKind};

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub const RETENTION_MS: u64 = 14 * 24 * 60 * 60 * 1_000;
// WHY: a stall storm logged about 30,000 rows a day, so this binds at about a
// week in a storm and the age bound binds otherwise.
pub const RETENTION_ROWS: u64 = 200_000;

const CHANNEL_CAPACITY: usize = 4_096;
const PRE_ATTACH_CAPACITY: usize = 256;
const BATCH_MAX: usize = 256;
const SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);
const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(60);
const CAUSE_MAX_BYTES: usize = 4_096;

// WHY: `runner_events.kind` has no CHECK constraint; this enum is the one
// definition of its strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunnerEventKind {
    RunnerStarted,
    RunnerHandoff,
    RuntimeStall,
    RuntimeRecovered,
    DatabaseWriteStalled,
    DatabaseWriteRecovered,
    DatabaseWriteSelfRestart,
    DatabaseWriteSelfRestartDeclined,
    ExecutorAttached,
    ExecutorDrainChanged,
    ExecutorLeaseChanged,
    ExecutorReachProbed,
    ExecutorAttachRefused,
    ExecutorProtocolIncompatible,
    ExecutorDetached,
    ExecutorLinkReset,
    ExecutorSubstrateFailed,
    ExecutorSelfUpdate,
    ListenerRestaged,
    ListenerAckMismatch,
    TransportOutage,
    JournalGap,
    MemoryEvidenceUnreadable,
    RetentionPass,
    CheckpointPass,
    DatabaseFoldsFailing,
    DatabaseFoldsRecovered,
    OperatorRequestAcceptChanged,
    OperatorRequestAcceptRefused,
    PreviewSeedRefreshed,
    PreviewSeedFailed,
    IssueResolutionSettled,
    ResidentFloorEpisode,
    AppVersionChanged,
    FencedCommandServedByRead,
    FencedCommandRanDirectly,
    TurnEndTailSlow,
    ClaudeTranscriptRetention,
    HeadroomReleaseSent,
}

impl RunnerEventKind {
    pub const ALL: [Self; 39] = [
        Self::RunnerStarted,
        Self::RunnerHandoff,
        Self::RuntimeStall,
        Self::RuntimeRecovered,
        Self::DatabaseWriteStalled,
        Self::DatabaseWriteRecovered,
        Self::DatabaseWriteSelfRestart,
        Self::DatabaseWriteSelfRestartDeclined,
        Self::ExecutorAttached,
        Self::ExecutorDrainChanged,
        Self::ExecutorLeaseChanged,
        Self::ExecutorReachProbed,
        Self::ExecutorAttachRefused,
        Self::ExecutorProtocolIncompatible,
        Self::ExecutorDetached,
        Self::ExecutorLinkReset,
        Self::ExecutorSubstrateFailed,
        Self::ExecutorSelfUpdate,
        Self::ListenerRestaged,
        Self::ListenerAckMismatch,
        Self::TransportOutage,
        Self::JournalGap,
        Self::MemoryEvidenceUnreadable,
        Self::RetentionPass,
        Self::CheckpointPass,
        Self::DatabaseFoldsFailing,
        Self::DatabaseFoldsRecovered,
        Self::OperatorRequestAcceptChanged,
        Self::OperatorRequestAcceptRefused,
        Self::PreviewSeedRefreshed,
        Self::PreviewSeedFailed,
        Self::IssueResolutionSettled,
        Self::ResidentFloorEpisode,
        Self::AppVersionChanged,
        Self::FencedCommandServedByRead,
        Self::FencedCommandRanDirectly,
        Self::TurnEndTailSlow,
        Self::ClaudeTranscriptRetention,
        Self::HeadroomReleaseSent,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunnerStarted => "runner_started",
            Self::RunnerHandoff => "runner_handoff",
            Self::RuntimeStall => "runtime_stall",
            Self::RuntimeRecovered => "runtime_recovered",
            Self::DatabaseWriteStalled => "database_write_stalled",
            Self::DatabaseWriteRecovered => "database_write_recovered",
            Self::DatabaseWriteSelfRestart => "database_write_self_restart",
            Self::DatabaseWriteSelfRestartDeclined => "database_write_self_restart_declined",
            Self::ExecutorAttached => "executor_attached",
            Self::ExecutorDrainChanged => "executor_drain_changed",
            Self::ExecutorLeaseChanged => "executor_lease_changed",
            Self::ExecutorReachProbed => "executor_reach_probed",
            Self::ExecutorAttachRefused => "executor_attach_refused",
            Self::ExecutorProtocolIncompatible => "executor_protocol_incompatible",
            Self::ExecutorDetached => "executor_detached",
            Self::ExecutorLinkReset => "executor_link_reset",
            Self::ExecutorSubstrateFailed => "executor_substrate_failed",
            Self::ExecutorSelfUpdate => "executor_self_update",
            Self::ListenerRestaged => "listener_restaged",
            Self::ListenerAckMismatch => "listener_ack_mismatch",
            Self::TransportOutage => "transport_outage",
            Self::JournalGap => "journal_gap",
            Self::MemoryEvidenceUnreadable => "memory_evidence_unreadable",
            Self::RetentionPass => "retention_pass",
            Self::CheckpointPass => "checkpoint_pass",
            Self::DatabaseFoldsFailing => "database_folds_failing",
            Self::DatabaseFoldsRecovered => "database_folds_recovered",
            Self::OperatorRequestAcceptChanged => "operator_request_accept_changed",
            Self::OperatorRequestAcceptRefused => "operator_request_accept_refused",
            Self::PreviewSeedRefreshed => "preview_seed_refreshed",
            Self::PreviewSeedFailed => "preview_seed_failed",
            Self::IssueResolutionSettled => "issue_resolution_settled",
            Self::AppVersionChanged => "app_version_changed",
            Self::ResidentFloorEpisode => "resident_floor_episode",
            Self::FencedCommandServedByRead => "fenced_command_served_by_read",
            Self::FencedCommandRanDirectly => "fenced_command_ran_directly",
            Self::TurnEndTailSlow => "turn_end_tail_slow",
            Self::ClaudeTranscriptRetention => "claude_transcript_retention",
            Self::HeadroomReleaseSent => "headroom_release_sent",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunnerEvent {
    pub kind: RunnerEventKind,
    pub occurred_at_ms: u64,
    pub executor_id: Option<String>,
    pub generation: Option<u64>,
    pub cause: Option<String>,
    pub detail: Value,
}

pub fn capacity_snapshot(
    capabilities: &cairn_common::executor_protocol::ExecutorCapabilities,
    role: cairn_common::executor_protocol::MachineRole,
    protocol: cairn_common::executor_protocol::PeerProtocol,
    colocated: bool,
) -> Value {
    let concurrency = capabilities.admission_concurrency_budget();
    json!({
        "os": capabilities.os,
        "arch": capabilities.arch,
        "role": role,
        "logicalCores": capabilities.logical_cores,
        "concurrencyLimit": concurrency,
        "totalMemoryBytes": Value::Null,
        "memoryBudgetBytes": capabilities.memory_budget_bytes,
        "compileSlots": cairn_common::executor_protocol::CompileSlots::of(concurrency).slots,
        "peerProtocolVersion": protocol.version(),
        "colocated": colocated,
    })
}

impl RunnerEvent {
    pub fn drain_changed(
        executor_id: &str,
        generation: u64,
        state: &cairn_common::executor_protocol::ExecutorDrainState,
    ) -> Self {
        Self::new(RunnerEventKind::ExecutorDrainChanged)
            .executor(executor_id)
            .generation(generation)
            .detail(json!({
                "enabled": state.effective_refusal,
                "admissionEffect": state.effective_effect,
                "drainState": state,
            }))
    }

    pub fn new(kind: RunnerEventKind) -> Self {
        Self {
            kind,
            occurred_at_ms: crate::unix_time_ms(),
            executor_id: None,
            generation: None,
            cause: None,
            detail: json!({}),
        }
    }

    pub fn at(mut self, occurred_at_ms: u64) -> Self {
        self.occurred_at_ms = occurred_at_ms;
        self
    }

    pub fn executor(mut self, executor_id: impl Into<String>) -> Self {
        self.executor_id = Some(executor_id.into());
        self
    }

    pub fn generation(mut self, generation: u64) -> Self {
        self.generation = Some(generation);
        self
    }

    pub fn cause(mut self, cause: impl Into<String>) -> Self {
        self.cause = Some(cause.into());
        self
    }

    pub fn detail(mut self, detail: Value) -> Self {
        self.detail = detail;
        self
    }
}

fn reach_report(event: &RunnerEvent) -> Option<(String, RecordedReachReport)> {
    let source = match event.kind {
        RunnerEventKind::ExecutorAttached => ReachReportSource::Attach,
        RunnerEventKind::ExecutorReachProbed => ReachReportSource::Bootstrap,
        _ => return None,
    };
    let report: ReachReport =
        serde_json::from_value(event.detail.get("reach_report")?.clone()).ok()?;
    let legacy_bootstrap_verdicts = event
        .detail
        .get("legacy_bootstrap_verdicts")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default();
    Some((
        event.executor_id.clone()?,
        RecordedReachReport {
            received_at_unix_ms: event.occurred_at_ms,
            source,
            report,
            legacy_bootstrap_verdicts,
        },
    ))
}

fn observe_reach(
    cache: &mut HashMap<String, ReachHistory>,
    id: String,
    report: RecordedReachReport,
) {
    match cache.get_mut(&id) {
        Some(history) => history.observe(report),
        None => {
            cache.insert(id, ReachHistory::from_report(report));
        }
    }
}

async fn store_reach_history(
    db: &LocalDb,
    snapshot: HashMap<String, ReachHistory>,
    forgotten: HashSet<String>,
) -> DbResult<()> {
    db.write(move |conn| {
        let snapshot = snapshot.clone();
        let forgotten = forgotten.clone();
        Box::pin(async move {
            for id in forgotten {
                conn.execute(
                    "DELETE FROM executor_reach_history WHERE executor_id = ?1",
                    [id.as_str()],
                )
                .await?;
            }
            for (id, history) in snapshot {
                let encoded = serde_json::to_string(&history).map_err(|error| {
                    cairn_core_base::storage::DbError::internal(error.to_string())
                })?;
                conn.execute(
                    "INSERT INTO executor_reach_history(executor_id, history_json) VALUES (?1, ?2)
                     ON CONFLICT(executor_id) DO UPDATE SET history_json = excluded.history_json",
                    (id.as_str(), encoded.as_str()),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn load_reach_history(db: &LocalDb) -> DbResult<Vec<(String, ReachHistory)>> {
    db.query_all(
        "SELECT executor_id, history_json FROM executor_reach_history",
        (),
        |row| {
            let history = serde_json::from_str(&row.text(1)?)
                .map_err(|error| cairn_core_base::storage::DbError::internal(error.to_string()))?;
            Ok((row.text(0)?, history))
        },
    )
    .await
}

fn journal_gap(reason: &str, count: u64, horizon_ms: Option<u64>) -> RunnerEvent {
    RunnerEvent::new(RunnerEventKind::JournalGap).detail(json!({
        "reason": reason,
        "count": count,
        "horizon_ms": horizon_ms,
    }))
}

fn bounded_cause(cause: &str) -> String {
    if cause.len() <= CAUSE_MAX_BYTES {
        return cause.to_string();
    }
    let mut end = CAUSE_MAX_BYTES;
    while !cause.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &cause[..end])
}

#[derive(Default)]
struct Shared {
    reach: Mutex<HashMap<String, ReachHistory>>,
    forgotten_reach: Mutex<HashSet<String>>,
    reach_revision: AtomicU64,
    dropped: AtomicU64,
    write_failed: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl Shared {
    fn set_error(&self, error: String) {
        *self.last_error.lock().unwrap_or_else(|p| p.into_inner()) = Some(error);
    }
}

enum Message {
    Event(RunnerEvent),
    Flush(SyncSender<()>),
}

enum Mode {
    Unattached(VecDeque<RunnerEvent>),
    Attached(SyncSender<Message>),
}

struct Inner {
    unreadable_queries: Mutex<HashSet<String>>,
    mode: Mutex<Mode>,
    shared: Arc<Shared>,
    created_at_ms: u64,
    restart_history: std::sync::OnceLock<(Arc<LocalDb>, u64)>,
    restart_bound: tokio::sync::OnceCell<u64>,
    deliberate_exits: Mutex<Option<Vec<DeliberateExit>>>,
}

#[derive(Clone)]
pub struct RunnerEvents {
    inner: Arc<Inner>,
}

impl Default for RunnerEvents {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                unreadable_queries: Mutex::default(),
                mode: Mutex::new(Mode::Unattached(VecDeque::new())),
                shared: Arc::default(),
                created_at_ms: crate::unix_time_ms(),
                restart_history: std::sync::OnceLock::new(),
                restart_bound: tokio::sync::OnceCell::new(),
                deliberate_exits: Mutex::new(None),
            }),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalState {
    pub attached: bool,
    pub dropped: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Retention {
    max_age_ms: u64,
    max_rows: u64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            max_age_ms: RETENTION_MS,
            max_rows: RETENTION_ROWS,
        }
    }
}

impl RunnerEvents {
    pub async fn placement_restart_bound(&self) -> u64 {
        let Some((db, attached_at)) = self.inner.restart_history.get() else {
            return RESTART_BOUND_CEILING_MS;
        };
        *self.inner.restart_bound.get_or_init(|| async {
            match load_restart_bound(db, *attached_at, self.inner.created_at_ms).await {
                Ok(bound) => bound,
                Err(error) => {
                    log::warn!("runner starts could not be read; restart bound stays at its ceiling: {error}");
                    RESTART_BOUND_CEILING_MS
                }
            }
        }).await
    }

    pub fn memory_evidence_unreadable(
        &self,
        failure: &cairn_common::executor_protocol::MemoryEvidenceFailure,
        executor_id: &str,
    ) {
        if !self
            .inner
            .unreadable_queries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(failure.query.clone())
        {
            return;
        }
        self.record(
            RunnerEvent::new(RunnerEventKind::MemoryEvidenceUnreadable)
                .executor(executor_id)
                .cause(failure.describe())
                .detail(json!(failure)),
        );
    }

    fn mode(&self) -> std::sync::MutexGuard<'_, Mode> {
        self.inner
            .mode
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn record_resident_floor_episodes(
        &self,
        executor_id: &str,
        generation: u64,
        prior: Option<&cairn_common::executor_protocol::StorageGuardReport>,
        report: Option<&cairn_common::executor_protocol::StorageGuardReport>,
    ) {
        let Some(report) = report else {
            return;
        };
        for episode in &report.quiet_resident_episodes {
            if prior.is_some_and(|prior| {
                prior
                    .quiet_resident_episodes
                    .iter()
                    .any(|seen| seen.episode_id == episode.episode_id)
            }) {
                continue;
            }
            if !episode.is_well_formed() {
                tracing::warn!(
                    executor_id,
                    episode = ?episode,
                    "resident floor episode dropped: inconsistent counts"
                );
                continue;
            }
            self.record(
                RunnerEvent::new(RunnerEventKind::ResidentFloorEpisode)
                    .executor(executor_id)
                    .generation(generation)
                    .at(episode.ended_at_unix_ms)
                    .detail(json!(episode)),
            );
        }
    }

    pub fn record(&self, event: RunnerEvent) {
        if let Some((executor_id, report)) = reach_report(&event) {
            let mut cache = self
                .inner
                .shared
                .reach
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            self.inner
                .shared
                .forgotten_reach
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&executor_id);
            observe_reach(&mut cache, executor_id, report);
            self.inner
                .shared
                .reach_revision
                .fetch_add(1, Ordering::Relaxed);
        }
        let mut mode = self.mode();
        match &mut *mode {
            Mode::Unattached(ring) => {
                if ring.len() == PRE_ATTACH_CAPACITY {
                    ring.pop_front();
                    self.inner.shared.dropped.fetch_add(1, Ordering::Relaxed);
                }
                ring.push_back(event);
            }
            Mode::Attached(sender) => match sender.try_send(Message::Event(event)) {
                Ok(()) => {}
                Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                    self.inner.shared.dropped.fetch_add(1, Ordering::Relaxed);
                }
            },
        }
    }

    pub fn forget_reach_history(&self, executor_id: &str) {
        let mut cache = self
            .inner
            .shared
            .reach
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        cache.remove(executor_id);
        self.inner
            .shared
            .forgotten_reach
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(executor_id.into());
        self.inner
            .shared
            .reach_revision
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn reach_history(&self, executor_id: &str) -> Option<ReachHistory> {
        self.inner
            .shared
            .reach
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(executor_id)
            .cloned()
    }

    pub fn record_reach_probe(&self, executor_id: &str, verdicts: &[ReachVerdict]) {
        let report = ReachReport {
            candidates: verdicts
                .iter()
                .filter_map(|verdict| verdict.measurement.clone())
                .collect(),
        };
        let legacy: Vec<_> = verdicts
            .iter()
            .filter(|verdict| verdict.measurement.is_none())
            .cloned()
            .collect();
        self.record(
            RunnerEvent::new(RunnerEventKind::ExecutorReachProbed)
                .executor(executor_id)
                .detail(json!({"reach_report": report, "legacy_bootstrap_verdicts": legacy})),
        );
    }

    pub fn recent(&self) -> Vec<RunnerEvent> {
        match &*self.mode() {
            Mode::Unattached(ring) => ring.iter().cloned().collect(),
            Mode::Attached(_) => Vec::new(),
        }
    }

    pub fn flush(&self, timeout: Duration) -> bool {
        let sender = match &*self.mode() {
            Mode::Unattached(_) => return true,
            Mode::Attached(sender) => sender.clone(),
        };
        let deadline = Instant::now() + timeout;
        let (ack_tx, ack_rx) = sync_channel(1);
        let mut message = Message::Flush(ack_tx);
        loop {
            match sender.try_send(message) {
                Ok(()) => break,
                Err(TrySendError::Full(returned)) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    message = returned;
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(TrySendError::Disconnected(_)) => return false,
            }
        }
        ack_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .is_ok()
    }

    pub fn journal_state(&self) -> JournalState {
        JournalState {
            attached: matches!(&*self.mode(), Mode::Attached(_)),
            dropped: self.inner.shared.dropped.load(Ordering::Relaxed),
            last_error: self
                .inner
                .shared
                .last_error
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone(),
        }
    }

    pub fn attach_journal(&self, db: Arc<LocalDb>, runner_incarnation: &str) -> Result<(), String> {
        let _ = self
            .inner
            .restart_history
            .set((db.clone(), crate::unix_time_ms()));
        self.attach_with(
            db,
            runner_incarnation,
            CHANNEL_CAPACITY,
            Retention::default(),
        )
    }

    fn attach_with(
        &self,
        db: Arc<LocalDb>,
        runner_incarnation: &str,
        capacity: usize,
        retention: Retention,
    ) -> Result<(), String> {
        let (sender, receiver) = sync_channel(capacity);
        let pending = self.install(sender)?;
        let mut initial = Vec::with_capacity(pending.len() + 1);
        initial.push(self.runner_started(runner_incarnation));
        initial.extend(pending);
        let deliberate_exits = self
            .inner
            .deliberate_exits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .unwrap_or_else(|| {
                cairn_common::deliberate_exits::at_boot()
                    .map(|ledger| ledger.entries().to_vec())
                    .unwrap_or_default()
            });
        spawn_writer(
            receiver,
            db,
            runner_incarnation.to_string(),
            initial,
            self.inner.shared.clone(),
            retention,
            deliberate_exits,
        )
    }

    #[cfg(test)]
    fn stage_deliberate_exits(&self, entries: Vec<DeliberateExit>) {
        *self
            .inner
            .deliberate_exits
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(entries);
    }

    fn install(&self, sender: SyncSender<Message>) -> Result<Vec<RunnerEvent>, String> {
        let mut mode = self.mode();
        match &mut *mode {
            Mode::Unattached(ring) => {
                let pending = ring.drain(..).collect();
                *mode = Mode::Attached(sender);
                Ok(pending)
            }
            Mode::Attached(_) => Err("the runner event journal is already attached".into()),
        }
    }

    fn runner_started(&self, runner_incarnation: &str) -> RunnerEvent {
        RunnerEvent::new(RunnerEventKind::RunnerStarted)
            .at(self.inner.created_at_ms)
            .detail(json!({
                "pid": std::process::id(),
                "build_id": cairn_checkenv::implementation_identity(),
                "runner_incarnation": runner_incarnation,
                "attached_at_ms": crate::unix_time_ms(),
                "predecessor": serde_json::to_value(cairn_common::abnormal_exit::predecessor())
                    .unwrap_or(Value::Null),
            }))
    }
}

fn spawn_writer(
    receiver: Receiver<Message>,
    db: Arc<LocalDb>,
    runner_incarnation: String,
    initial: Vec<RunnerEvent>,
    shared: Arc<Shared>,
    retention: Retention,
    deliberate_exits: Vec<DeliberateExit>,
) -> Result<(), String> {
    let on_failure = shared.clone();
    std::thread::Builder::new()
        .name("runner-events-journal".into())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    let error = format!("runner event journal runtime could not start: {error}");
                    log::error!("{error}");
                    shared.set_error(error);
                    return;
                }
            };
            Writer {
                runtime,
                db,
                runner_incarnation,
                shared,
                retention,
                last_error_logged: None,
                reach_loaded: false,
                reach_saved_revision: 0,
                deliberate_exits,
            }
            .run(receiver, initial);
        })
        .map(|_| ())
        .map_err(|error| {
            let error = format!("runner event journal thread could not start: {error}");
            on_failure.set_error(error.clone());
            error
        })
}

struct Writer {
    runtime: tokio::runtime::Runtime,
    db: Arc<LocalDb>,
    runner_incarnation: String,
    shared: Arc<Shared>,
    retention: Retention,
    last_error_logged: Option<Instant>,
    reach_loaded: bool,
    reach_saved_revision: u64,
    deliberate_exits: Vec<DeliberateExit>,
}

impl Writer {
    fn run(mut self, receiver: Receiver<Message>, mut initial: Vec<RunnerEvent>) {
        let started_at = initial
            .first()
            .map_or_else(crate::unix_time_ms, |event| event.occurred_at_ms);
        let mut imported = match self.runtime.block_on(deliberate_exit_imports(
            &self.db,
            &self.deliberate_exits,
            started_at,
        )) {
            Ok(imported) => imported,
            Err(error) => {
                self.note_error(format!("self-restart ledger import failed: {error}"));
                Vec::new()
            }
        };
        // WHY: read before queued transitions or retention can hide the previous
        // incarnation's last edge, and on this runtime, never the runner's.
        match self.runtime.block_on(database_write_restart_recovery(
            &self.db,
            &self.runner_incarnation,
            started_at,
            &self.deliberate_exits,
        )) {
            Ok(Some(recovery)) => imported.push(recovery),
            Ok(None) => {}
            Err(error) => self.note_error(format!(
                "database write restart reconciliation failed: {error}"
            )),
        }
        let at = 1.min(initial.len());
        initial.splice(at..at, imported);
        self.write(initial, Vec::new());
        self.sweep();
        let mut last_sweep = Instant::now();
        loop {
            let first = match receiver.recv_timeout(
                SWEEP_INTERVAL
                    .saturating_sub(last_sweep.elapsed())
                    .min(Duration::from_secs(1)),
            ) {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => {
                    self.write(Vec::new(), Vec::new());
                    if last_sweep.elapsed() >= SWEEP_INTERVAL {
                        self.sweep();
                        last_sweep = Instant::now();
                    }
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            };
            let mut events = Vec::new();
            let mut acks = Vec::new();
            let mut disconnected = false;
            let mut next = Some(first);
            while let Some(message) = next.take() {
                match message {
                    Message::Event(event) => events.push(event),
                    Message::Flush(ack) => acks.push(ack),
                }
                if !acks.is_empty() || events.len() >= BATCH_MAX {
                    break;
                }
                match receiver.try_recv() {
                    Ok(message) => next = Some(message),
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => disconnected = true,
                }
            }
            self.write(events, acks);
            if last_sweep.elapsed() >= SWEEP_INTERVAL {
                self.sweep();
                last_sweep = Instant::now();
            }
            if disconnected {
                break;
            }
        }
    }

    fn write(&mut self, mut events: Vec<RunnerEvent>, acks: Vec<SyncSender<()>>) {
        let recorded = events.len() as u64;
        let dropped = self.shared.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            events.push(journal_gap("overflow", dropped, None));
        }
        let failed = self.shared.write_failed.load(Ordering::Relaxed);
        if failed > 0 {
            events.push(journal_gap("write_failed", failed, None));
        }
        if !events.is_empty() {
            let written =
                self.runtime
                    .block_on(insert_events(&self.db, &self.runner_incarnation, &events));
            match written {
                Ok(()) => {
                    self.shared
                        .write_failed
                        .fetch_sub(failed, Ordering::Relaxed);
                    *self
                        .shared
                        .last_error
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = None;
                }
                Err(error) => {
                    self.shared.dropped.fetch_add(dropped, Ordering::Relaxed);
                    self.shared
                        .write_failed
                        .fetch_add(recorded, Ordering::Relaxed);
                    self.note_error(format!("runner event journal write failed: {error}"));
                }
            }
        }
        self.checkpoint_reach();
        for ack in acks {
            let _ = ack.try_send(());
        }
    }

    fn checkpoint_reach(&mut self) {
        if !self.reach_loaded {
            match self.runtime.block_on(load_reach_history(&self.db)) {
                Ok(stored) => {
                    let mut cache = self.shared.reach.lock().unwrap_or_else(|p| p.into_inner());
                    let forgotten = self
                        .shared
                        .forgotten_reach
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    for (id, history) in stored {
                        if forgotten.contains(&id) {
                            continue;
                        }
                        match cache.get_mut(&id) {
                            Some(current) => current.merge(history),
                            None => {
                                cache.insert(id, history);
                            }
                        }
                    }
                    self.reach_loaded = true;
                }
                Err(error) => {
                    self.note_error(format!("executor reach history could not load: {error}"));
                    return;
                }
            }
        }
        let (revision, snapshot, forgotten) = {
            let cache = self.shared.reach.lock().unwrap_or_else(|p| p.into_inner());
            let revision = self.shared.reach_revision.load(Ordering::Relaxed);
            if revision == self.reach_saved_revision {
                return;
            }
            (
                revision,
                cache.clone(),
                self.shared
                    .forgotten_reach
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone(),
            )
        };
        match self
            .runtime
            .block_on(store_reach_history(&self.db, snapshot, forgotten))
        {
            Ok(()) => {
                self.reach_saved_revision = revision;
                let _cache = self.shared.reach.lock().unwrap_or_else(|p| p.into_inner());
                if self.shared.reach_revision.load(Ordering::Relaxed) == revision {
                    self.shared
                        .forgotten_reach
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clear();
                }
            }
            Err(error) => {
                self.note_error(format!("executor reach history checkpoint failed: {error}"))
            }
        }
    }

    fn sweep(&mut self) {
        let swept = self.runtime.block_on(sweep_and_record(
            &self.db,
            &self.runner_incarnation,
            crate::unix_time_ms(),
            self.retention,
        ));
        if let Err(error) = swept {
            self.note_error(format!(
                "runner event journal retention sweep failed: {error}"
            ));
        }
    }

    fn note_error(&mut self, error: String) {
        if self
            .last_error_logged
            .is_none_or(|at| at.elapsed() >= ERROR_LOG_INTERVAL)
        {
            log::warn!("{error}");
            self.last_error_logged = Some(Instant::now());
        }
        self.shared.set_error(error);
    }
}

async fn database_write_restart_recovery(
    db: &LocalDb,
    runner_incarnation: &str,
    now: u64,
    deliberate_exits: &[DeliberateExit],
) -> DbResult<Option<RunnerEvent>> {
    let latest = db
        .query_opt(
            "SELECT kind, runner_incarnation, id, occurred_at_ms, detail_json FROM runner_events
             WHERE kind IN ('database_write_stalled', 'database_write_recovered')
             ORDER BY occurred_at_ms DESC, id DESC LIMIT 1",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.i64(3)?,
                    row.text(4)?,
                ))
            },
        )
        .await?;
    let Some((kind, previous_incarnation, stall_id, stalled_at_ms, detail)) = latest else {
        return Ok(None);
    };
    if kind != RunnerEventKind::DatabaseWriteStalled.as_str()
        || previous_incarnation == runner_incarnation
    {
        return Ok(None);
    }
    let detail: Value = serde_json::from_str(&detail)
        .map_err(|error| cairn_core_base::storage::DbError::internal(error.to_string()))?;
    let stalled_at_ms = stalled_at_ms.max(0) as u64;
    let ended_by = deliberate_exits
        .iter()
        .filter(|exit| {
            exit.kind == DeliberateExitKind::DatabaseWriteSelfRestart
                && exit.at_unix_ms >= stalled_at_ms
        })
        .min_by_key(|exit| exit.at_unix_ms);
    Ok(Some(
        RunnerEvent::new(RunnerEventKind::DatabaseWriteRecovered)
            .at(now)
            .cause(if ended_by.is_some() {
                "runner restarted itself"
            } else {
                "runner restarted"
            })
            .detail(json!({
                "restarted": true,
                "self_restart": ended_by.is_some(),
                "restart_id": ended_by.map(|exit| exit.id.as_str()),
                "stall_event_id": stall_id,
                "stalled_event_write_started_at_ms": detail.get("journal_write_started_at_ms"),
                "previous_runner_incarnation": previous_incarnation,
                "stalled_for_ms": now.saturating_sub(stalled_at_ms),
            })),
    ))
}

async fn deliberate_exit_imports(
    db: &LocalDb,
    deliberate_exits: &[DeliberateExit],
    now: u64,
) -> DbResult<Vec<RunnerEvent>> {
    let candidates: Vec<&DeliberateExit> = deliberate_exits
        .iter()
        .filter(|exit| {
            exit.kind == DeliberateExitKind::DatabaseWriteSelfRestart
                && now.saturating_sub(exit.at_unix_ms) < cairn_common::deliberate_exits::KEEP_FOR_MS
        })
        .collect();
    let Some(since) = candidates.iter().map(|exit| exit.at_unix_ms).min() else {
        return Ok(Vec::new());
    };
    let recorded: HashSet<String> = db
        .query_all(
            "SELECT COALESCE(json_extract(detail_json, '$.restart_id'), '') FROM runner_events
             WHERE kind = 'database_write_self_restart' AND occurred_at_ms >= ?1",
            (since as i64,),
            |row| row.text(0),
        )
        .await?
        .into_iter()
        .collect();
    Ok(candidates
        .into_iter()
        .filter(|exit| !recorded.contains(&exit.id))
        .map(|exit| {
            let mut detail = exit.detail.clone();
            if !detail.is_object() {
                detail = json!({});
            }
            detail["restart_id"] = json!(exit.id);
            detail["pid"] = json!(exit.pid);
            RunnerEvent::new(RunnerEventKind::DatabaseWriteSelfRestart)
                .at(exit.at_unix_ms)
                .cause(exit.cause.clone().unwrap_or_else(|| exit.sentence.clone()))
                .detail(detail)
        })
        .collect())
}

#[derive(Clone)]
struct EventRow {
    id: String,
    kind: &'static str,
    occurred_at_ms: i64,
    executor_id: Option<String>,
    generation: Option<i64>,
    cause: Option<String>,
    detail_json: String,
}

async fn insert_events(
    db: &LocalDb,
    runner_incarnation: &str,
    events: &[RunnerEvent],
) -> DbResult<()> {
    // WHY: ids are minted outside the transaction closure so a retried
    // transaction writes the same rows.
    let rows: Vec<EventRow> = events
        .iter()
        .map(|event| EventRow {
            id: uuid::Uuid::now_v7().to_string(),
            kind: event.kind.as_str(),
            occurred_at_ms: event.occurred_at_ms as i64,
            executor_id: event.executor_id.clone(),
            generation: event.generation.map(|generation| generation as i64),
            cause: event.cause.as_deref().map(bounded_cause),
            detail_json: event.detail.to_string(),
        })
        .collect();
    let incarnation = runner_incarnation.to_string();
    db.write(move |conn| {
        let rows = rows.clone();
        let incarnation = incarnation.clone();
        Box::pin(async move {
            for row in &rows {
                conn.execute(
                    "INSERT INTO runner_events(
                         id, runner_incarnation, kind, occurred_at_ms,
                         executor_id, generation, cause, detail_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7,
                         CASE WHEN ?3 IN ('database_write_stalled', 'database_write_recovered',
                                          'database_folds_failing', 'database_folds_recovered')
                           THEN json_set(?8, '$.journal_write_started_at_ms', ?9)
                           ELSE ?8
                         END)",
                    (
                        row.id.as_str(),
                        incarnation.as_str(),
                        row.kind,
                        row.occurred_at_ms,
                        row.executor_id.as_deref(),
                        row.generation,
                        row.cause.as_deref(),
                        row.detail_json.as_str(),
                        crate::unix_time_ms() as i64,
                    ),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn sweep_and_record(
    db: &LocalDb,
    runner_incarnation: &str,
    now_ms: u64,
    retention: Retention,
) -> DbResult<()> {
    let mut gaps = Vec::new();
    let age_horizon = now_ms.saturating_sub(retention.max_age_ms) as i64;
    // WHY: a one-shot measure reads a complete fourteen-day adoption cohort
    // after that window closes, so these two kinds outlive the age bound.
    let adoption_horizon = now_ms.saturating_sub(30 * 24 * 60 * 60 * 1_000) as i64;
    let aged = db
        .execute(
            "DELETE FROM runner_events WHERE occurred_at_ms < ?1
             AND (kind NOT IN ('request_subscription_filed','request_subscription_fired')
                  OR occurred_at_ms < ?2)",
            (age_horizon, adoption_horizon),
        )
        .await?;
    if aged > 0 {
        gaps.push(journal_gap("pruned_age", aged, Some(age_horizon as u64)));
    }
    let boundary = db
        .query_opt(
            "SELECT occurred_at_ms, id FROM runner_events
             WHERE kind NOT IN ('request_subscription_filed','request_subscription_fired')
             ORDER BY occurred_at_ms DESC, id DESC LIMIT 1 OFFSET ?1",
            (retention.max_rows as i64,),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await?;
    if let Some((horizon, id)) = boundary {
        let capped = db
            .execute(
                "DELETE FROM runner_events
                 WHERE (occurred_at_ms < ?1 OR (occurred_at_ms = ?1 AND id <= ?2))
                   AND kind NOT IN ('request_subscription_filed','request_subscription_fired')",
                (horizon, id),
            )
            .await?;
        if capped > 0 {
            gaps.push(journal_gap("pruned_cap", capped, Some(horizon as u64)));
        }
    }
    if gaps.is_empty() {
        return Ok(());
    }
    insert_events(db, runner_incarnation, &gaps).await
}

// WHY: the earlier-end probe pins the executor index because the planner
// otherwise seeks every machine's generation ends by kind; its redundant upper
// time bound enables a range seek.
pub const LANES_LOST_TO_GENERATION_END_SQL: &str = "\
SELECT e.id, COUNT(o.id) AS lanes_lost
FROM check_result_observations o
JOIN runner_events e
  ON e.executor_id = o.executor_id
 AND e.generation = o.executor_connection_generation
WHERE o.failure_kind = 'infrastructure'
  AND o.ran_at >= ?1
  AND e.kind IN ('executor_detached', 'executor_link_reset')
  AND e.occurred_at_ms >= ?1
  AND o.ran_at >= e.occurred_at_ms
  AND COALESCE(o.executor_started_at_unix_ms, o.ran_at - o.duration_ms)
      <= e.occurred_at_ms
  AND NOT EXISTS (
      SELECT 1 FROM runner_events s
      WHERE s.kind = 'runner_started'
        AND s.occurred_at_ms > COALESCE(o.executor_started_at_unix_ms,
                                        o.ran_at - o.duration_ms)
        AND s.occurred_at_ms <= e.occurred_at_ms)
  AND NOT EXISTS (
      SELECT 1 FROM runner_events f INDEXED BY idx_runner_events_executor
      WHERE f.kind IN ('executor_detached', 'executor_link_reset')
        AND f.runner_incarnation = e.runner_incarnation
        AND f.executor_id = e.executor_id
        AND f.generation = e.generation
        AND f.occurred_at_ms <= e.occurred_at_ms
        AND (f.occurred_at_ms < e.occurred_at_ms
             OR (f.occurred_at_ms = e.occurred_at_ms AND f.id < e.id)))
GROUP BY e.id";

#[derive(Debug, Clone, PartialEq)]
pub struct StoredRunnerEvent {
    pub id: String,
    pub kind: String,
    pub occurred_at_ms: u64,
    pub executor_id: Option<String>,
    pub generation: Option<u64>,
    pub cause: Option<String>,
    pub detail: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolRefusals {
    pub expected: i64,
    pub received: i64,
    pub machines: u64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunnerEventsWindow {
    pub since_ms: u64,
    pub recent: Vec<StoredRunnerEvent>,
    pub counts: Vec<(String, u64)>,
    pub protocol_refusals: Vec<ProtocolRefusals>,
    pub lanes_lost: HashMap<String, u64>,
    pub oldest_retained_ms: Option<u64>,
    pub last_gap: Option<StoredRunnerEvent>,
}

pub const RECENT_EVENTS_SHOWN: usize = 40;

const STORED_COLUMNS: &str =
    "id, kind, occurred_at_ms, executor_id, generation, cause, detail_json";

fn stored_event(row: &cairn_db::turso::Row) -> DbResult<StoredRunnerEvent> {
    Ok(StoredRunnerEvent {
        id: row.text(0)?,
        kind: row.text(1)?,
        occurred_at_ms: row.i64(2)?.max(0) as u64,
        executor_id: row.opt_text(3)?,
        generation: row.opt_i64(4)?.map(|generation| generation.max(0) as u64),
        cause: row.opt_text(5)?,
        detail: serde_json::from_str(&row.text(6)?).unwrap_or(Value::Null),
    })
}

pub async fn load_window(db: &LocalDb, since_ms: u64) -> DbResult<RunnerEventsWindow> {
    let since = since_ms as i64;
    let recent = db
        .query_all(
            format!(
                "SELECT {STORED_COLUMNS} FROM runner_events
                 WHERE occurred_at_ms >= ?1
                 ORDER BY occurred_at_ms DESC, id DESC LIMIT {RECENT_EVENTS_SHOWN}"
            ),
            (since,),
            stored_event,
        )
        .await?;
    let counts = db
        .query_all(
            "SELECT kind, COUNT(*) FROM runner_events
             WHERE occurred_at_ms >= ?1
             GROUP BY kind ORDER BY COUNT(*) DESC, kind",
            (since,),
            |row| Ok((row.text(0)?, row.i64(1)?.max(0) as u64)),
        )
        .await?;
    let protocol_refusals = db
        .query_all(
            "SELECT json_extract(detail_json, '$.expected'),
                    json_extract(detail_json, '$.received'),
                    COUNT(DISTINCT executor_id)
             FROM runner_events
             WHERE kind = 'executor_protocol_incompatible' AND occurred_at_ms >= ?1
             GROUP BY 1, 2 ORDER BY 3 DESC",
            (since,),
            |row| {
                Ok(ProtocolRefusals {
                    expected: row.opt_i64(0)?.unwrap_or_default(),
                    received: row.opt_i64(1)?.unwrap_or_default(),
                    machines: row.i64(2)?.max(0) as u64,
                })
            },
        )
        .await?;
    let lanes_lost = db
        .query_all(LANES_LOST_TO_GENERATION_END_SQL, (since,), |row| {
            Ok((row.text(0)?, row.i64(1)?.max(0) as u64))
        })
        .await?
        .into_iter()
        .collect();
    let oldest_retained_ms = db
        .query_opt("SELECT MIN(occurred_at_ms) FROM runner_events", (), |row| {
            row.opt_i64(0)
        })
        .await?
        .flatten()
        .map(|at| at.max(0) as u64);
    let last_gap = db
        .query_opt(
            format!(
                "SELECT {STORED_COLUMNS} FROM runner_events
                 WHERE kind = 'journal_gap'
                 ORDER BY occurred_at_ms DESC, id DESC LIMIT 1"
            ),
            (),
            stored_event,
        )
        .await?;
    Ok(RunnerEventsWindow {
        since_ms,
        recent,
        counts,
        protocol_refusals,
        lanes_lost,
        oldest_retained_ms,
        last_gap,
    })
}

pub const RESTART_BOUND_CEILING_MS: u64 = 60 * 60 * 1_000;
pub const RESTART_INTERVAL_WINDOW_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

pub fn restart_bound_ms(starts_ms: &[u64]) -> u64 {
    let mut starts = starts_ms.to_vec();
    starts.sort_unstable();
    starts.dedup();
    let mut intervals: Vec<u64> = starts.windows(2).map(|pair| pair[1] - pair[0]).collect();
    if intervals.is_empty() {
        return RESTART_BOUND_CEILING_MS;
    }
    intervals.sort_unstable();
    let middle = intervals.len() / 2;
    let median = if intervals.len().is_multiple_of(2) {
        (intervals[middle - 1] + intervals[middle]) / 2
    } else {
        intervals[middle]
    };
    median.min(RESTART_BOUND_CEILING_MS)
}

pub async fn load_restart_bound(db: &LocalDb, now_ms: u64, started_at_ms: u64) -> DbResult<u64> {
    let since = now_ms.saturating_sub(RESTART_INTERVAL_WINDOW_MS) as i64;
    let mut starts = db
        .query_all(
            "SELECT occurred_at_ms FROM runner_events
             WHERE kind = 'runner_started' AND occurred_at_ms >= ?1
             ORDER BY occurred_at_ms",
            (since,),
            |row| Ok(row.i64(0)?.max(0) as u64),
        )
        .await?;
    starts.push(started_at_ms);
    Ok(restart_bound_ms(&starts))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn test_db(runtime: &tokio::runtime::Runtime, name: &str) -> Arc<LocalDb> {
        cairn_checkenv::install_checkout_identity(env!("CARGO_MANIFEST_DIR"));
        Arc::new(runtime.block_on(cairn_core_base::storage::migrated_test_db(name)))
    }

    fn stored(
        runtime: &tokio::runtime::Runtime,
        db: &LocalDb,
    ) -> Vec<(String, Option<String>, Option<i64>, Value)> {
        runtime
            .block_on(db.query_all(
                "SELECT kind, executor_id, generation, detail_json FROM runner_events ORDER BY rowid",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.opt_text(1)?,
                        row.opt_i64(2)?,
                        serde_json::from_str(&row.text(3)?).unwrap(),
                    ))
                },
            ))
            .unwrap()
    }

    fn reach_event(at: u64, endpoint: &str, won: bool, pinned: bool) -> RunnerEvent {
        use cairn_common::executor_protocol::{ReachCandidateOutcome, ReachCandidateReport};
        RunnerEvent::new(RunnerEventKind::ExecutorAttached)
            .at(at)
            .executor("machine")
            .detail(
                json!({"reach_report": ReachReport { candidates: vec![ReachCandidateReport {
                    endpoint: endpoint.into(),
                    resolved_addresses: vec!["192.0.2.1:3850".into()],
                    outcome: ReachCandidateOutcome::Connected,
                    latency_ms: Some(12),
                    bound_ms: Some(2000),
                    won,
                    pinned,
                    detail: "measured TCP connect".into(),
                }]}}),
            )
    }

    #[test]
    fn reach_history_survives_restart_and_journal_pruning_and_unions_reports() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_reach_history.db");
        let first = RunnerEvents::default();
        first.attach_journal(db.clone(), "boot-1").unwrap();
        first.record(reach_event(10, "wss://wired/executor", true, true));
        first.record(reach_event(20, "wss://tailnet/executor", false, true));
        first.record(reach_event(30, "wss://impostor/executor", false, false));
        first.record(
            RunnerEvent::new(RunnerEventKind::ExecutorAttached)
                .at(40)
                .executor("machine"),
        );
        assert!(first.flush(Duration::from_secs(10)));
        let expected = first.reach_history("machine").unwrap();
        assert_eq!(
            expected.answered_endpoints,
            ["wss://tailnet/executor", "wss://wired/executor"]
        );
        assert_eq!(expected.latest.received_at_unix_ms, 30);
        assert_eq!(expected.latest.source, ReachReportSource::Attach);
        runtime
            .block_on(db.execute("DELETE FROM runner_events", ()))
            .unwrap();
        drop(first);

        let restarted = RunnerEvents::default();
        restarted.record(reach_event(50, "wss://new/executor", true, true));
        restarted.attach_journal(db.clone(), "boot-2").unwrap();
        assert!(restarted.flush(Duration::from_secs(10)));
        let actual = restarted.reach_history("machine").unwrap();
        assert_eq!(
            actual.answered_endpoints,
            [
                "wss://new/executor",
                "wss://tailnet/executor",
                "wss://wired/executor"
            ]
        );
        assert_eq!(actual.latest.received_at_unix_ms, 50);
        let durable = runtime.block_on(load_reach_history(&db)).unwrap();
        assert_eq!(durable, vec![("machine".into(), actual)]);
    }

    #[test]
    fn reach_checkpoint_survives_queue_overflow_write_failure_and_removal() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_reach_checkpoint.db");
        let events = RunnerEvents::default();
        let (sender, _receiver) = sync_channel(1);
        events.install(sender).unwrap();
        events.record(reach_event(10, "wss://wired/executor", true, true));
        events.record(reach_event(20, "wss://tailnet/executor", true, true));
        assert_eq!(events.journal_state().dropped, 1);
        let mut writer = Writer {
            runtime,
            db: db.clone(),
            runner_incarnation: "boot".into(),
            shared: events.inner.shared.clone(),
            retention: Retention::default(),
            last_error_logged: None,
            reach_loaded: false,
            reach_saved_revision: 0,
            deliberate_exits: Vec::new(),
        };
        writer.checkpoint_reach();
        let expected = events.reach_history("machine").unwrap();
        assert_eq!(
            writer.runtime.block_on(load_reach_history(&db)).unwrap(),
            vec![("machine".into(), expected)]
        );

        writer
            .runtime
            .block_on(db.execute(
                "ALTER TABLE executor_reach_history RENAME TO unavailable_reach",
                (),
            ))
            .unwrap();
        events.record(reach_event(30, "wss://new/executor", true, true));
        writer.checkpoint_reach();
        assert_ne!(
            writer.reach_saved_revision,
            events.inner.shared.reach_revision.load(Ordering::Relaxed)
        );
        writer
            .runtime
            .block_on(db.execute(
                "ALTER TABLE unavailable_reach RENAME TO executor_reach_history",
                (),
            ))
            .unwrap();
        writer.checkpoint_reach();
        let expected = events.reach_history("machine").unwrap();
        assert_eq!(expected.answered_endpoints.len(), 3);
        assert_eq!(
            writer.runtime.block_on(load_reach_history(&db)).unwrap(),
            vec![("machine".into(), expected)]
        );

        let restarted = RunnerEvents::default();
        restarted.attach_journal(db.clone(), "boot-next").unwrap();
        assert!(restarted.flush(Duration::from_secs(10)));
        assert_eq!(
            restarted.reach_history("machine"),
            events.reach_history("machine")
        );
        restarted.forget_reach_history("machine");
        assert!(restarted.flush(Duration::from_secs(10)));
        assert!(writer
            .runtime
            .block_on(load_reach_history(&db))
            .unwrap()
            .is_empty());
        assert!(restarted.reach_history("machine").is_none());
    }

    #[test]
    fn legacy_bootstrap_verdicts_are_history_not_invented_measurements() {
        use cairn_common::executor_protocol::ReachOutcome;
        let runtime = runtime();
        let db = test_db(&runtime, "runner_reach_legacy.db");
        let events = RunnerEvents::default();
        events.attach_journal(db.clone(), "boot").unwrap();
        events.record_reach_probe(
            "machine",
            &[ReachVerdict {
                measurement: None,
                endpoint: "wss://wired/executor".into(),
                outcome: ReachOutcome::Reached,
                detail: "pinned TLS".into(),
            }],
        );
        let history = events.reach_history("machine").unwrap();
        assert_eq!(history.latest.source, ReachReportSource::Bootstrap);
        assert!(history.latest.report.candidates.is_empty());
        assert_eq!(history.latest.legacy_bootstrap_verdicts.len(), 1);
        assert_eq!(history.answered_endpoints, ["wss://wired/executor"]);
        events.record(RunnerEvent::new(RunnerEventKind::ExecutorAttached).executor("old-peer"));
        assert!(events.reach_history("old-peer").is_none());
        assert!(events.flush(Duration::from_secs(10)));
        let restarted = RunnerEvents::default();
        restarted.attach_journal(db, "boot-next").unwrap();
        assert!(restarted.flush(Duration::from_secs(10)));
        assert_eq!(restarted.reach_history("machine"), Some(history));
        assert!(restarted.reach_history("old-peer").is_none());
    }

    #[test]
    fn unreadable_memory_is_one_stored_event_per_query_per_boot() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_memory_unreadable.db");
        for boot in ["boot-1", "boot-2"] {
            let events = RunnerEvents::default();
            events.attach_journal(db.clone(), boot).unwrap();
            for query in [
                "identity_process_peak",
                "suite_evidence",
                "class_prior",
                "fleet_prior",
            ] {
                let failure = cairn_common::executor_protocol::MemoryEvidenceFailure {
                    query: query.into(),
                    error_class: "schema".into(),
                    error: "no such column: evidence".into(),
                };
                for machine in ["spark-1", "spark-2", "fedora"] {
                    events.memory_evidence_unreadable(&failure, machine);
                    events.clone().memory_evidence_unreadable(&failure, machine);
                }
            }
            assert!(events.flush(Duration::from_secs(10)));
        }
        let rows = stored(&runtime, &db);
        let failures: Vec<_> = rows
            .iter()
            .filter(|row| row.0 == "memory_evidence_unreadable")
            .collect();
        assert_eq!(failures.len(), 8);
        for query in [
            "identity_process_peak",
            "suite_evidence",
            "class_prior",
            "fleet_prior",
        ] {
            assert_eq!(
                failures
                    .iter()
                    .filter(|row| row.3["query"] == query)
                    .count(),
                2
            );
        }
    }

    #[test]
    fn sweeps_prune_by_age_then_count_and_say_so() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_sweep.db");
        let retention = Retention {
            max_age_ms: 1_000,
            max_rows: 3,
        };
        let now = 10_000;
        let seed: Vec<RunnerEvent> = [100, 200, 9_100, 9_200, 9_300, 9_400, 9_500]
            .into_iter()
            .map(|at| RunnerEvent::new(RunnerEventKind::RuntimeStall).at(at))
            .collect();
        runtime
            .block_on(insert_events(&db, "runner-sweep", &seed))
            .unwrap();

        runtime
            .block_on(sweep_and_record(&db, "runner-sweep", now, retention))
            .unwrap();
        let rows = stored(&runtime, &db);
        let gaps: Vec<&Value> = rows
            .iter()
            .filter(|row| row.0 == "journal_gap")
            .map(|row| &row.3)
            .collect();
        assert_eq!(gaps.len(), 2, "{rows:?}");
        assert_eq!(gaps[0]["reason"], "pruned_age");
        assert_eq!(gaps[0]["count"], 2);
        assert_eq!(gaps[0]["horizon_ms"], 9_000);
        assert_eq!(gaps[1]["reason"], "pruned_cap");
        assert_eq!(gaps[1]["count"], 2);
        assert_eq!(gaps[1]["horizon_ms"], 9_200);
        let kept = runtime
            .block_on(db.query_all(
                "SELECT occurred_at_ms FROM runner_events WHERE kind = 'runtime_stall' ORDER BY occurred_at_ms",
                (),
                |row| row.i64(0),
            ))
            .unwrap();
        assert_eq!(kept, [9_300, 9_400, 9_500]);

        let before = stored(&runtime, &db).len();
        let roomy = Retention {
            max_age_ms: u64::MAX,
            max_rows: 100,
        };
        runtime
            .block_on(sweep_and_record(&db, "runner-sweep", now, roomy))
            .unwrap();
        assert_eq!(stored(&runtime, &db).len(), before);
    }

    fn seed_observation(
        runtime: &tokio::runtime::Runtime,
        db: &LocalDb,
        id: &str,
        failure_kind: Option<&str>,
        executor_started_at: Option<i64>,
        ran_at: i64,
        duration_ms: i64,
    ) {
        seed_observation_on(
            runtime,
            db,
            ("fedora", 5),
            id,
            failure_kind,
            executor_started_at,
            ran_at,
            duration_ms,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn seed_observation_on(
        runtime: &tokio::runtime::Runtime,
        db: &LocalDb,
        (executor_id, generation): (&str, i64),
        id: &str,
        failure_kind: Option<&str>,
        executor_started_at: Option<i64>,
        ran_at: i64,
        duration_ms: i64,
    ) {
        runtime
            .block_on(db.execute(
                "INSERT INTO check_result_observations (
                     id, project_id, commit_sha, tree_hash, check_name, input_hash,
                     environment_fingerprint, exit_code, verdict, failure_kind, complete,
                     reusable, parser_version, result_schema_version, ran_at, duration_ms,
                     cadence, executor_id, executor_connection_generation,
                     executor_started_at_unix_ms, output_tail)
                 VALUES (?1, 'project-a', 'commit', 'tree', 'rust-tests', 'input', 'env',
                         ?2, ?3, ?4, 1, 0, 1, 1, ?5, ?6, 'review', ?8, ?9, ?7, '')",
                (
                    id,
                    if failure_kind.is_some() { 1 } else { 0 },
                    if failure_kind.is_some() {
                        "failed"
                    } else {
                        "passed"
                    },
                    failure_kind,
                    ran_at,
                    duration_ms,
                    executor_started_at,
                    executor_id,
                    generation,
                ),
            ))
            .unwrap();
    }

    #[test]
    fn lanes_lost_count_only_this_incarnations_generation() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_lanes_lost.db");
        runtime
            .block_on(db.execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                 VALUES ('project-a', 'default', 'a', 'a', '/tmp/a', 1, 1, 0)",
                (),
            ))
            .unwrap();
        seed_observation(
            &runtime,
            &db,
            "previous-incarnation",
            Some("infrastructure"),
            Some(1_500),
            20_700,
            19_200,
        );
        seed_observation(
            &runtime,
            &db,
            "lost",
            Some("infrastructure"),
            None,
            20_500,
            9_000,
        );
        seed_observation(&runtime, &db, "passed", None, Some(12_000), 20_600, 8_600);
        let events = [
            RunnerEvent::new(RunnerEventKind::RunnerStarted).at(1_000),
            RunnerEvent::new(RunnerEventKind::RunnerStarted).at(10_000),
            RunnerEvent::new(RunnerEventKind::ExecutorDetached)
                .at(20_000)
                .executor("fedora")
                .generation(5)
                .cause("Connection reset by peer"),
        ];
        runtime
            .block_on(insert_events(&db, "runner-lanes", &events))
            .unwrap();

        let window = runtime.block_on(load_window(&db, 15_000)).unwrap();
        assert_eq!(window.recent.len(), 1);
        let detached = &window.recent[0];
        assert_eq!(detached.kind, "executor_detached");
        assert_eq!(window.lanes_lost.get(&detached.id), Some(&1));
        assert_eq!(window.counts, [("executor_detached".to_string(), 1)]);
        assert_eq!(window.oldest_retained_ms, Some(1_000));
        assert_eq!(window.last_gap, None);

        runtime
            .block_on(db.execute(
                "DELETE FROM runner_events WHERE kind = 'runner_started' AND occurred_at_ms = 10000",
                (),
            ))
            .unwrap();
        let window = runtime.block_on(load_window(&db, 15_000)).unwrap();
        assert_eq!(window.lanes_lost.get(&detached.id), Some(&2));
    }

    fn seed_project(runtime: &tokio::runtime::Runtime, db: &LocalDb) {
        runtime
            .block_on(db.execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                 VALUES ('project-a', 'default', 'a', 'a', '/tmp/a', 1, 1, 0)",
                (),
            ))
            .unwrap();
    }

    #[test]
    fn a_colocated_reset_is_credited_once_with_the_lanes_written_after_it() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_colocated_reset.db");
        seed_project(&runtime, &db);
        seed_observation_on(
            &runtime,
            &db,
            ("colocated", 3),
            "abandoned",
            Some("infrastructure"),
            None,
            30_050,
            5_000,
        );
        let events = [
            RunnerEvent::new(RunnerEventKind::RunnerStarted).at(10_000),
            RunnerEvent::new(RunnerEventKind::ExecutorLinkReset)
                .at(30_000)
                .executor("colocated")
                .generation(3),
            RunnerEvent::new(RunnerEventKind::ExecutorDetached)
                .at(30_080)
                .executor("colocated")
                .generation(3),
        ];
        runtime
            .block_on(insert_events(&db, "runner-colocated", &events))
            .unwrap();

        let window = runtime.block_on(load_window(&db, 20_000)).unwrap();
        let id_of = |kind: &str| {
            window
                .recent
                .iter()
                .find(|event| event.kind == kind)
                .unwrap()
                .id
                .clone()
        };
        assert_eq!(
            window.lanes_lost.get(&id_of("executor_link_reset")),
            Some(&1)
        );
        assert_eq!(window.lanes_lost.get(&id_of("executor_detached")), None);
        assert_eq!(window.lanes_lost.values().sum::<u64>(), 1);
    }

    #[test]
    fn protocol_refusals_count_distinct_machines() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_protocol.db");
        let refusal = |machine: &str| {
            RunnerEvent::new(RunnerEventKind::ExecutorProtocolIncompatible)
                .executor(machine)
                .detail(json!({"expected": 151, "received": 150}))
        };
        let events = [
            refusal("bbs"),
            refusal("bbs"),
            refusal("fedora"),
            refusal("bgsrv-ub"),
            refusal("bginf-sp1"),
        ];
        runtime
            .block_on(insert_events(&db, "runner-protocol", &events))
            .unwrap();
        let window = runtime.block_on(load_window(&db, 0)).unwrap();
        assert_eq!(
            window.protocol_refusals,
            [ProtocolRefusals {
                expected: 151,
                received: 150,
                machines: 4
            }]
        );
    }

    const UNATTRIBUTED_RESIDENT_FLOOR_STOP_RATE_SQL: &str = r#"WITH reported AS (
  SELECT executor_id,
         json_extract(detail_json, '$.episodeId') AS episode_id,
         json_extract(detail_json, '$.exposedResidents') AS exposed,
         json_extract(detail_json, '$.unattributedStops') AS unattributed,
         json_extract(detail_json, '$.unknownCoverageStops') AS unknown_coverage,
         json_extract(detail_json, '$.aggregateBudgetStops') AS aggregate_budget
  FROM runner_events
  WHERE kind = 'resident_floor_episode'
    AND occurred_at_ms >= (CAST(strftime('%s', 'now') AS INTEGER) - 86400) * 1000
    AND occurred_at_ms <= CAST(strftime('%s', 'now') AS INTEGER) * 1000 + 999
    AND executor_id IS NOT NULL
), episodes AS (
  SELECT executor_id, episode_id, MIN(exposed) AS exposed, MIN(unattributed) AS unattributed
  FROM reported
  WHERE typeof(episode_id) = 'text' AND episode_id <> ''
    AND typeof(exposed) = 'integer' AND exposed > 0
    AND typeof(unattributed) = 'integer' AND unattributed BETWEEN 0 AND exposed
    AND typeof(unknown_coverage) = 'integer' AND unknown_coverage >= 0
    AND typeof(aggregate_budget) = 'integer' AND aggregate_budget >= 0
    AND unknown_coverage + aggregate_budget <= unattributed
  GROUP BY executor_id, episode_id
  HAVING MIN(exposed) = MAX(exposed) AND MIN(unattributed) = MAX(unattributed)
     AND MIN(unknown_coverage) = MAX(unknown_coverage)
     AND MIN(aggregate_budget) = MAX(aggregate_budget)
)
SELECT COALESCE(1.0 * SUM(unattributed) / NULLIF(SUM(exposed), 0), 0.0) AS value,
       COALESCE(SUM(exposed), 0) AS n
FROM episodes"#;

    #[test]
    fn resident_floor_episodes_journal_once_per_link_and_feed_the_deduplicated_rate() {
        use cairn_common::executor_protocol::{QuietResidentEpisode, StorageGuardReport};

        fn episode(id: &str, at: u64, counts: [u32; 4]) -> QuietResidentEpisode {
            let [exposed, unattributed, unknown, aggregate] = counts;
            QuietResidentEpisode {
                episode_id: id.into(),
                ended_at_unix_ms: at,
                exposed_residents: exposed,
                unattributed_stops: unattributed,
                unknown_coverage_stops: unknown,
                aggregate_budget_stops: aggregate,
            }
        }
        let rate = |runtime: &tokio::runtime::Runtime, db: &LocalDb| {
            runtime
                .block_on(
                    db.query_all(UNATTRIBUTED_RESIDENT_FLOOR_STOP_RATE_SQL, (), |row| {
                        Ok((row.f64(0)?, row.i64(1)?))
                    }),
                )
                .unwrap()
        };

        let runtime = runtime();
        let db = test_db(&runtime, "resident_floor_episodes.db");
        assert_eq!(rate(&runtime, &db), [(0.0, 0)]);

        let old: StorageGuardReport = serde_json::from_value(json!({
            "observedAtUnixMs": 1000, "registrations": 1, "samplePeriodMs": 1000,
            "freshnessMs": 5000, "volumes": []
        }))
        .unwrap();
        let now = crate::unix_time_ms();
        let report = StorageGuardReport {
            quiet_resident_episodes: vec![
                episode("scope:1", now - 2 * 86_400_000, [5, 5, 0, 0]),
                episode("scope:2", now - 1000, [4, 2, 1, 1]),
                episode("scope:3", now - 500, [2, 0, 0, 0]),
                episode("scope:4", now - 400, [3, 1, 1, 1]),
                episode("scope:5", now - 300, [1, 2, 0, 0]),
                episode("", now - 200, [1, 0, 0, 0]),
                episode("scope:6", now + 600_000, [2, 2, 0, 0]),
            ],
            ..old.clone()
        };
        let report: StorageGuardReport =
            serde_json::from_value(serde_json::to_value(report).unwrap()).unwrap();
        let other = StorageGuardReport {
            quiet_resident_episodes: vec![episode("scope:2", now - 100, [3, 1, 1, 0])],
            ..old.clone()
        };
        let conflicting = StorageGuardReport {
            quiet_resident_episodes: vec![episode("scope:3", now - 500, [2, 1, 0, 0])],
            ..old.clone()
        };

        let events = RunnerEvents::default();
        events.record_resident_floor_episodes("box", 3, None, Some(&old));
        assert!(events.recent().is_empty());
        events.record_resident_floor_episodes("box", 3, Some(&old), Some(&report));
        events.record_resident_floor_episodes("box", 3, Some(&report), Some(&report));
        let recent = events.recent();
        assert_eq!(recent.len(), 4, "inconsistent and empty-id episodes drop");
        assert_eq!(recent[1].kind.as_str(), "resident_floor_episode");
        assert_eq!(recent[1].executor_id.as_deref(), Some("box"));
        assert_eq!(recent[1].occurred_at_ms, now - 1000);
        assert_eq!(
            recent[1].detail,
            json!({
                "episodeId": "scope:2", "endedAtUnixMs": now - 1000,
                "exposedResidents": 4, "unattributedStops": 2,
                "unknownCoverageStops": 1, "aggregateBudgetStops": 1
            })
        );

        events.attach_journal(db.clone(), "runner-1").unwrap();
        events.record_resident_floor_episodes("box", 4, None, Some(&report));
        events.record_resident_floor_episodes("other", 1, None, Some(&other));
        events.record_resident_floor_episodes("box", 5, None, Some(&conflicting));
        assert!(events.flush(Duration::from_secs(10)));
        let journaled = stored(&runtime, &db)
            .into_iter()
            .filter(|row| row.0 == "resident_floor_episode")
            .count();
        assert_eq!(journaled, 10);

        assert_eq!(rate(&runtime, &db), [(3.0 / 7.0, 7)]);
    }

    #[test]
    fn an_overlong_cause_is_bounded_on_a_character_boundary() {
        let cause = "é".repeat(CAUSE_MAX_BYTES);
        let bounded = bounded_cause(&cause);
        assert!(bounded.len() <= CAUSE_MAX_BYTES + "…".len());
        assert!(bounded.ends_with('…'));
        assert_eq!(bounded_cause("short"), "short");
    }

    #[test]
    fn events_recorded_before_attach_follow_runner_started_in_order() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_pre_attach.db");
        let events = RunnerEvents::default();
        events.record(RunnerEvent::new(RunnerEventKind::ListenerRestaged));
        let capabilities = serde_json::from_value(json!({
            "os": "linux", "arch": "aarch64", "logicalCores": 32,
            "concurrencyCapacity": 16, "memoryBudgetBytes": 4096,
        }))
        .unwrap();
        let capacity = capacity_snapshot(
            &capabilities,
            cairn_common::executor_protocol::MachineRole::General,
            cairn_common::executor_protocol::PeerProtocol::CURRENT,
            true,
        );
        assert_eq!(
            capacity,
            json!({
                "os": "linux", "arch": "aarch64", "role": "general",
                "logicalCores": 32, "concurrencyLimit": 16, "compileSlots": 2,
                "totalMemoryBytes": null, "memoryBudgetBytes": 4096,
                "peerProtocolVersion": cairn_common::executor_protocol::PeerProtocol::CURRENT.version(),
                "colocated": true,
            })
        );
        events.record(
            RunnerEvent::new(RunnerEventKind::ExecutorAttached)
                .executor("colocated")
                .generation(1)
                .detail(json!({"capacity": capacity.clone()})),
        );
        assert_eq!(events.recent().len(), 2);

        events.attach_journal(db.clone(), "runner-1").unwrap();
        events.record(
            RunnerEvent::new(RunnerEventKind::ExecutorDetached)
                .executor("colocated")
                .generation(1),
        );
        assert!(events.flush(Duration::from_secs(10)));

        let rows = stored(&runtime, &db);
        assert_eq!(
            kinds(&rows),
            [
                "runner_started",
                "listener_restaged",
                "executor_attached",
                "executor_detached"
            ]
        );
        assert_eq!(rows[0].3["runner_incarnation"], "runner-1");
        assert_eq!(rows[2].1.as_deref(), Some("colocated"));
        assert_eq!(rows[2].2, Some(1));
        assert_eq!(rows[2].3["capacity"], capacity);
        let times = runtime
            .block_on(db.query_all(
                "SELECT occurred_at_ms FROM runner_events ORDER BY rowid",
                (),
                |row| row.i64(0),
            ))
            .unwrap();
        assert!(times[1..].iter().all(|at| *at >= times[0]), "{times:?}");
        assert!(events.recent().is_empty());
        assert_eq!(events.journal_state().last_error, None);
        assert!(events.attach_journal(db, "runner-1").is_err());
    }

    #[test]
    fn database_write_stall_is_paired_once_across_restarts() {
        let runtime = runtime();
        let db = test_db(&runtime, "database_write_restart.db");
        let first = RunnerEvents::default();
        first.attach_journal(db.clone(), "boot-1").unwrap();
        first.record(RunnerEvent::new(RunnerEventKind::DatabaseWriteStalled));
        assert!(first.flush(Duration::from_secs(10)));
        assert!(runtime
            .block_on(database_write_restart_recovery(
                &db,
                "boot-1",
                crate::unix_time_ms(),
                &[]
            ))
            .unwrap()
            .is_none());
        let stall = stored(&runtime, &db)
            .into_iter()
            .find(|row| row.0 == "database_write_stalled")
            .unwrap();
        assert!(stall.3["journal_write_started_at_ms"].as_u64().is_some());
        let restarted = RunnerEvents::default();
        restarted.attach_journal(db.clone(), "boot-2").unwrap();
        assert!(restarted.flush(Duration::from_secs(10)));
        let again = RunnerEvents::default();
        again.attach_journal(db.clone(), "boot-3").unwrap();
        assert!(again.flush(Duration::from_secs(10)));
        let rows = runtime
            .block_on(db.query_all(
                "SELECT runner_incarnation, cause, detail_json FROM runner_events
             WHERE kind = 'database_write_recovered'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            ))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "boot-2");
        assert_eq!(rows[0].1, "runner restarted");
        let detail: Value = serde_json::from_str(&rows[0].2).unwrap();
        assert_eq!(detail["restarted"], true);
        assert_eq!(detail["previous_runner_incarnation"], "boot-1");
        assert_eq!(
            detail["stalled_event_write_started_at_ms"],
            stall.3["journal_write_started_at_ms"]
        );
        assert!(
            detail["journal_write_started_at_ms"].as_u64().unwrap()
                >= stall.3["journal_write_started_at_ms"].as_u64().unwrap()
        );
    }

    #[test]
    fn database_write_paired_stall_is_unchanged_at_startup() {
        let runtime = runtime();
        let db = test_db(&runtime, "database_write_paired.db");
        let first = RunnerEvents::default();
        first.attach_journal(db.clone(), "boot-1").unwrap();
        first.record(RunnerEvent::new(RunnerEventKind::DatabaseWriteStalled));
        first.record(RunnerEvent::new(RunnerEventKind::DatabaseWriteRecovered));
        assert!(first.flush(Duration::from_secs(10)));
        let before = stored(&runtime, &db);
        let restarted = RunnerEvents::default();
        restarted.attach_journal(db.clone(), "boot-2").unwrap();
        assert!(restarted.flush(Duration::from_secs(10)));
        let after: Vec<_> = stored(&runtime, &db)
            .into_iter()
            .filter(|row| row.0.starts_with("database_write_"))
            .collect();
        let before: Vec<_> = before
            .into_iter()
            .filter(|row| row.0.starts_with("database_write_"))
            .collect();
        assert_eq!(after, before);
        assert_eq!(after.len(), 2);

        assert!(RunnerEventKind::ALL.contains(&RunnerEventKind::DatabaseWriteStalled));
        assert!(RunnerEventKind::ALL.contains(&RunnerEventKind::DatabaseWriteRecovered));
    }

    #[test]
    fn fold_episode_rows_say_when_their_write_began() {
        let runtime = runtime();
        let db = test_db(&runtime, "fold_episode.db");
        let events = RunnerEvents::default();
        events.attach_journal(db.clone(), "boot-1").unwrap();
        for kind in [
            RunnerEventKind::DatabaseFoldsFailing,
            RunnerEventKind::DatabaseFoldsRecovered,
            RunnerEventKind::CheckpointPass,
        ] {
            assert!(RunnerEventKind::ALL.contains(&kind));
            events.record(RunnerEvent::new(kind));
        }
        assert!(events.flush(Duration::from_secs(10)));
        let rows = stored(&runtime, &db);
        let stamped = |kind: &str| {
            rows.iter()
                .find(|row| row.0 == kind)
                .unwrap_or_else(|| panic!("no {kind} row"))
                .3
                .get("journal_write_started_at_ms")
                .is_some()
        };
        assert!(stamped("database_folds_failing"));
        assert!(stamped("database_folds_recovered"));
        assert!(!stamped("checkpoint_pass"));
    }

    #[test]
    fn a_ledger_self_restart_is_imported_once_and_closes_the_stall() {
        let runtime = runtime();
        let db = test_db(&runtime, "database_write_self_restart.db");
        let now = crate::unix_time_ms();
        runtime
            .block_on(insert_events(
                &db,
                "wedged",
                &[RunnerEvent::new(RunnerEventKind::DatabaseWriteStalled).at(now - 300_000)],
            ))
            .unwrap();
        let restart = DeliberateExit {
            id: "restart-1".into(),
            kind: DeliberateExitKind::DatabaseWriteSelfRestart,
            at_unix_ms: now - 60_000,
            pid: 53971,
            sentence: "Cairn's runner restarted itself".into(),
            cause: Some("runner restarting itself: database writes stuck: …".into()),
            stuck_for_ms: Some(285_000),
            detail: json!({ "holder_age_ms": 285_000, "sample_status": "complete" }),
        };
        let outage = DeliberateExit {
            kind: DeliberateExitKind::TransportOutage,
            id: "outage-1".into(),
            ..restart.clone()
        };
        for boot in ["boot-2", "boot-3"] {
            let events = RunnerEvents::default();
            events.stage_deliberate_exits(vec![restart.clone(), outage.clone()]);
            events.attach_journal(db.clone(), boot).unwrap();
            assert!(events.flush(Duration::from_secs(10)));
        }
        let rows = runtime
            .block_on(db.query_all(
                "SELECT runner_incarnation, occurred_at_ms, cause, detail_json FROM runner_events
                 WHERE kind = 'database_write_self_restart'",
                (),
                |row| Ok((row.text(0)?, row.i64(1)?, row.text(2)?, row.text(3)?)),
            ))
            .unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].0, "boot-2");
        assert_eq!(rows[0].1, restart.at_unix_ms as i64);
        assert!(rows[0].2.starts_with("runner restarting itself: "));
        let detail: Value = serde_json::from_str(&rows[0].3).unwrap();
        assert_eq!(detail["restart_id"], "restart-1");
        assert_eq!(detail["pid"], 53971);
        assert_eq!(detail["sample_status"], "complete");
        let recovered = stored(&runtime, &db)
            .into_iter()
            .filter(|row| row.0 == "database_write_recovered")
            .collect::<Vec<_>>();
        assert_eq!(recovered.len(), 1, "{recovered:?}");
        assert_eq!(recovered[0].3["restarted"], true);
        assert_eq!(recovered[0].3["self_restart"], true);
        assert_eq!(recovered[0].3["restart_id"], "restart-1");
    }

    #[test]
    fn database_write_restart_orders_equal_time_edges_by_id() {
        let runtime = runtime();
        let db = test_db(&runtime, "database_write_equal_time.db");
        for (id, kind) in [
            ("edge-1", "database_write_stalled"),
            ("edge-2", "database_write_recovered"),
        ] {
            runtime
                .block_on(db.execute(
                    "INSERT INTO runner_events
                 (id, runner_incarnation, kind, occurred_at_ms, detail_json)
                 VALUES (?1, 'previous', ?2, 100, '{}')",
                    (id, kind),
                ))
                .unwrap();
        }
        assert!(runtime
            .block_on(database_write_restart_recovery(&db, "next", 200, &[]))
            .unwrap()
            .is_none());
        runtime
            .block_on(db.execute(
                "INSERT INTO runner_events
             (id, runner_incarnation, kind, occurred_at_ms, detail_json)
             VALUES ('edge-3', 'previous', 'database_write_stalled', 100, '{}')",
                (),
            ))
            .unwrap();
        let recovery = runtime
            .block_on(database_write_restart_recovery(&db, "next", 200, &[]))
            .unwrap()
            .unwrap();
        assert_eq!(recovery.detail["stall_event_id"], "edge-3");
        assert_eq!(recovery.detail["stalled_for_ms"], 100);
    }

    #[test]
    fn database_write_restart_precedes_preattach_stall_and_retention() {
        let runtime = runtime();
        let db = test_db(&runtime, "database_write_startup_order.db");
        runtime
            .block_on(insert_events(
                &db,
                "previous",
                &[RunnerEvent::new(RunnerEventKind::DatabaseWriteStalled).at(1)],
            ))
            .unwrap();
        let events = RunnerEvents::default();
        events.record(
            RunnerEvent::new(RunnerEventKind::DatabaseWriteStalled).at(events.inner.created_at_ms),
        );
        events.attach_journal(db.clone(), "current").unwrap();
        assert!(events.flush(Duration::from_secs(10)));
        let edges = runtime
            .block_on(db.query_all(
                "SELECT kind, occurred_at_ms, detail_json FROM runner_events
             WHERE kind IN ('database_write_stalled', 'database_write_recovered')
             ORDER BY occurred_at_ms, id",
                (),
                |row| Ok((row.text(0)?, row.i64(1)?, row.text(2)?)),
            ))
            .unwrap();
        assert_eq!(edges.len(), 2, "{edges:?}");
        assert_eq!(edges[0].0, "database_write_recovered");
        assert_eq!(edges[1].0, "database_write_stalled");
        assert_eq!(edges[0].1, events.inner.created_at_ms as i64);
        let detail: Value = serde_json::from_str(&edges[0].2).unwrap();
        assert_eq!(detail["restarted"], true);
        let next = runtime
            .block_on(database_write_restart_recovery(
                &db,
                "next",
                events.inner.created_at_ms + 1,
                &[],
            ))
            .unwrap()
            .unwrap();
        assert_eq!(next.detail["previous_runner_incarnation"], "current");
    }

    #[test]
    fn events_dropped_on_a_full_channel_become_exactly_one_gap_row() {
        let runtime = runtime();
        let db = test_db(&runtime, "runner_events_overflow.db");
        let events = RunnerEvents::default();
        let (sender, receiver) = sync_channel(2);
        assert!(events.install(sender).unwrap().is_empty());
        for generation in 0..5 {
            events.record(
                RunnerEvent::new(RunnerEventKind::ExecutorDetached)
                    .executor("fedora")
                    .generation(generation),
            );
        }
        assert_eq!(events.journal_state().dropped, 3);
        spawn_writer(
            receiver,
            db.clone(),
            "runner-overflow".into(),
            Vec::new(),
            events.inner.shared.clone(),
            Retention::default(),
            Vec::new(),
        )
        .unwrap();
        assert!(events.flush(Duration::from_secs(10)));

        let rows = stored(&runtime, &db);
        let gaps: Vec<&Value> = rows
            .iter()
            .filter(|row| row.0 == "journal_gap")
            .map(|row| &row.3)
            .collect();
        assert_eq!(gaps.len(), 1, "{rows:?}");
        assert_eq!(gaps[0]["reason"], "overflow");
        assert_eq!(gaps[0]["count"], 3);
        assert_eq!(
            rows.iter()
                .filter(|row| row.0 == "executor_detached")
                .count(),
            2
        );
        assert_eq!(events.journal_state().dropped, 0);
    }

    #[test]
    fn restart_bound_uses_deduplicated_starts_and_the_even_median() {
        const M: u64 = 60_000;
        assert_eq!(restart_bound_ms(&[]), RESTART_BOUND_CEILING_MS);
        assert_eq!(restart_bound_ms(&[M, M]), RESTART_BOUND_CEILING_MS);
        assert_eq!(restart_bound_ms(&[85 * M, 0, 40 * M]), 42 * M + M / 2);
        assert_eq!(
            restart_bound_ms(&[0, 154 * M, 314 * M]),
            RESTART_BOUND_CEILING_MS
        );
    }

    #[test]
    fn restart_bound_reads_seven_days_and_includes_the_unwritten_current_start() {
        const M: u64 = 60_000;
        let runtime = runtime();
        let db = test_db(&runtime, "restart-bound");
        let now = 30 * 24 * 60 * M;
        runtime.block_on(async {
            for (id, at) in [("ancient", now - 8*24*60*M), ("first", now - 80*M), ("second", now - 40*M)] {
                db.execute("INSERT INTO runner_events (id, runner_incarnation, kind, occurred_at_ms, detail_json) VALUES (?1, 'r', 'runner_started', ?2, '{}')", (id, at as i64)).await.unwrap();
            }
            assert_eq!(load_restart_bound(&db, now, now).await.unwrap(), 40*M);
        });
    }

    fn kinds(rows: &[(String, Option<String>, Option<i64>, Value)]) -> Vec<&str> {
        rows.iter().map(|row| row.0.as_str()).collect()
    }
}
