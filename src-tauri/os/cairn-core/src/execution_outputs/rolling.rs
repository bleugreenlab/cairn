//! Shared locator and writer admission for terminal and process output.

use super::*;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_paths::{read_build_root_marker, BuildRootDeclaration};
use cairn_common::home_retention::EXECUTION_OUTPUTS_DIR;
use cairn_db::storage::{DbError, TrackedConnection};
use cairn_uri::OutputOwner;
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, LazyLock, Weak};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

pub(super) const HOME_BUDGET: u64 = 1024 * 1024 * 1024;
pub(super) const BUILD_BUDGET: u64 = 16 * HOME_BUDGET;
const FIFO_PAGE: &str = "FROM execution_outputs
    WHERE storage_root = ?1 AND root_identity IS ?2
      AND capture <> 'capturing' AND pinned = 0
      AND evicted_at IS NULL AND (created_at, id) > (?3, ?4)
    ORDER BY created_at, id LIMIT ?5";

// One tally per output directory. Initial/restart accounting includes live,
// pinned and abandoned compaction temporaries, not just settled DB rows.
type DiskTally = Arc<Mutex<Usage>>;
static DISK: LazyLock<Mutex<HashMap<PathBuf, DiskTally>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Default)]
struct Usage {
    bytes: Option<u64>,
    reserved: u64,
    mutations: usize,
    epoch: u64,
}

fn disk_tally(dir: &Path) -> DiskTally {
    DISK.lock()
        .unwrap_or_else(|error| error.into_inner())
        .entry(dir.to_owned())
        .or_default()
        .clone()
}

struct DiskMutation {
    tally: DiskTally,
    growth: u64,
}

impl DiskMutation {
    fn begin(dir: &Path, cap: u64, growth: u64) -> io::Result<Self> {
        let tally = disk_tally(dir);
        let mut usage = tally.lock().unwrap_or_else(|error| error.into_inner());
        if usage.bytes.is_none() {
            drop(usage);
            let measured = measure_root(dir)?;
            usage = tally.lock().unwrap_or_else(|error| error.into_inner());
            // No mutation can begin before the first tally is published.
            usage.bytes.get_or_insert(measured);
        }
        let projected = usage
            .bytes
            .unwrap_or_default()
            .saturating_add(usage.reserved)
            .saturating_add(growth);
        if growth > 0 && projected.saturating_add(MAX_BYTES + KEEP_BYTES + 96) >= cap {
            PRESSURE.notify_one();
        }
        if growth > 0 && projected > cap {
            return Err(io::Error::other(
                "execution output storage budget is exhausted",
            ));
        }
        usage.reserved += growth;
        usage.mutations += 1;
        drop(usage);
        Ok(Self { tally, growth })
    }

    fn account(&self, old: u64, new: u64) {
        let mut usage = self.tally.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(bytes) = &mut usage.bytes {
            *bytes = bytes.saturating_sub(old).saturating_add(new);
        }
    }
}

impl Drop for DiskMutation {
    fn drop(&mut self) {
        let mut usage = self.tally.lock().unwrap_or_else(|error| error.into_inner());
        usage.reserved -= self.growth;
        usage.mutations -= 1;
        usage.epoch = usage.epoch.wrapping_add(1);
    }
}

type OwnerLock = AsyncMutex<()>;
static OWNERS: LazyLock<Mutex<HashMap<String, Weak<OwnerLock>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static PRESSURE: tokio::sync::Notify = tokio::sync::Notify::const_new();

pub(crate) fn spawn_maintenance(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let interval = std::time::Duration::from_secs(60);
        let throttle = std::time::Duration::from_secs(10);
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = PRESSURE.notified() => tokio::time::sleep(throttle).await,
            }
            match prune(&orch, now()).await {
                Ok(report) if report.failed > 0 => log::warn!("execution output prune: {report:?}"),
                Ok(report) if report.evicted > 0 || report.deleted > 0 => {
                    log::info!("execution output prune: {report:?}");
                }
                Ok(_) => {}
                Err(error) => log::warn!("execution output prune failed: {error}"),
            }
        }
    });
}

/// Serializes capture ownership changes with maintenance and accepted writers.
pub async fn ownership_guard(key: &str) -> OwnedMutexGuard<()> {
    owner_lock(key).lock_owned().await
}

fn owner_lock(key: &str) -> Arc<OwnerLock> {
    let mut owners = OWNERS.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(lock) = owners.get(key).and_then(Weak::upgrade) {
        return lock;
    }
    owners.retain(|_, lock| lock.strong_count() != 0);
    let lock = Arc::new(OwnerLock::new(()));
    owners.insert(key.to_owned(), Arc::downgrade(&lock));
    lock
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn project(owner: &OutputOwner) -> &str {
    match owner {
        OutputOwner::ProjectTerminal { project, .. }
        | OutputOwner::NodeTerminal { project, .. }
        | OutputOwner::TaskTerminal { project, .. }
        | OutputOwner::NodeBatchItem { project, .. }
        | OutputOwner::TaskBatchItem { project, .. } => project,
    }
}

#[derive(Default)]
pub(crate) struct WriterBook {
    writers: Mutex<HashMap<String, BatchWriter>>,
}

struct BatchWriter {
    _owner_lock: Arc<OwnerLock>,
    attempt: String,
    generation: String,
    log: TerminalLog,
}

impl BatchWriter {
    fn append(&mut self, attempt: &str, bytes: &[u8]) -> Option<(String, u64)> {
        if self.attempt != attempt {
            return None;
        }
        let before = committed_offset(self.log.len, self.log.dropped_bytes);
        self.log.append(bytes);
        let offset = committed_offset(self.log.len, self.log.dropped_bytes);
        (offset > before).then(|| (self.generation.clone(), offset))
    }
}

impl WriterBook {
    // The owner guard, not this map, serializes a writer's file operations.
    fn take(&self, key: &str) -> Option<BatchWriter> {
        self.writers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(key)
    }

    fn put(&self, key: String, writer: BatchWriter) {
        self.writers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(key, writer);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Location {
    pub(super) root: String,
    pub(super) identity: Option<String>,
    pub(super) relative_path: Option<String>,
}

#[derive(Clone)]
pub struct CaptureRoots {
    home: PathBuf,
    build: Option<BuildRootDeclaration>,
    build_verified: bool,
    home_budget: u64,
    headroom: u64,
}

impl CaptureRoots {
    pub fn configured(orch: &Orchestrator) -> Self {
        let build = crate::config::settings::load_fleet(&orch.config_dir).colocated_build_root;
        let build_verified = build
            .as_ref()
            .is_some_and(|build| verify(Some(build)).is_ok());
        Self {
            build,
            build_verified,
            ..Self::home_only()
        }
    }

    pub fn home_only() -> Self {
        Self {
            home: output_root(),
            build: None,
            build_verified: false,
            home_budget: HOME_BUDGET,
            headroom: MAX_BYTES + KEEP_BYTES + 96,
        }
    }

    pub(super) fn select(&self, id: &str) -> Location {
        let build = self.build.as_ref().filter(|root| {
            self.build_verified && root.path != self.home.parent().unwrap_or(&self.home)
        });
        Location {
            root: if build.is_some() { "build" } else { "home" }.to_owned(),
            identity: build.map(|root| root.id.clone()),
            relative_path: Some(format!("{id}.log")),
        }
    }

    pub(super) fn build_for(&self, location: &Location) -> Option<BuildRootDeclaration> {
        (location.root == "build")
            .then(|| self.build.clone())
            .flatten()
    }

    pub fn record_path(&self, record: &OutputRecord) -> io::Result<PathBuf> {
        self.path(&record.location, &record.id)
    }

    fn path(&self, location: &Location, id: &str) -> io::Result<PathBuf> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid output locator");
        if !is_output_id(id) {
            return Err(invalid());
        }
        let filename = format!("{id}.log");
        let dir = match location.root.as_str() {
            "legacy_home" => {
                let legacy = self
                    .home
                    .with_file_name(cairn_common::home_retention::LEGACY_TERMINAL_OUTPUT_DIR)
                    .join(&filename);
                // A previous drain may have renamed before publishing the new locator.
                return Ok(if legacy.exists() {
                    legacy
                } else {
                    self.home.join(filename)
                });
            }
            "home" => self.home.clone(),
            "build" => {
                let root = self.build.as_ref().ok_or_else(|| unavailable(None))?;
                if Some(root.id.as_str()) != location.identity.as_deref()
                    || !read_build_root_marker(&root.path).is_ok_and(|id| id == root.id)
                {
                    return Err(unavailable(Some(&root.path)));
                }
                root.path.join(EXECUTION_OUTPUTS_DIR)
            }
            _ => return Err(invalid()),
        };
        if location.relative_path.as_deref() != Some(filename.as_str()) {
            return Err(invalid());
        }
        Ok(dir.join(filename))
    }
}

pub(super) fn verify(build: Option<&BuildRootDeclaration>) -> io::Result<()> {
    if let Some(build) = build {
        if !read_build_root_marker(&build.path).is_ok_and(|id| id == build.id) {
            return Err(unavailable(Some(&build.path)));
        }
    }
    Ok(())
}

pub(super) fn ensure_dir(dir: &Path, build: Option<&BuildRootDeclaration>) -> io::Result<()> {
    verify(build)?;
    // Never recursively recreate the mount point or its configured root.
    match std::fs::create_dir(dir) {
        Ok(()) => Ok(()),
        Err(error)
            if error.kind() == io::ErrorKind::AlreadyExists
                && std::fs::symlink_metadata(dir).is_ok_and(|meta| meta.is_dir()) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn measure(dir: &Path) -> io::Result<u64> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut total = 0u64;
    for entry in entries {
        let entry = entry?;
        match std::fs::symlink_metadata(entry.path()) {
            Ok(meta) if meta.is_file() => total = total.saturating_add(meta.len()),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(total)
}

fn disk_root(dir: &Path) -> PathBuf {
    if dir
        .file_name()
        .is_some_and(|name| name == cairn_common::home_retention::LEGACY_TERMINAL_OUTPUT_DIR)
    {
        dir.with_file_name(EXECUTION_OUTPUTS_DIR)
    } else {
        dir.to_owned()
    }
}

fn measure_root(dir: &Path) -> io::Result<u64> {
    let total = measure(dir)?;
    if dir == output_root() {
        let legacy = dir.with_file_name(cairn_common::home_retention::LEGACY_TERMINAL_OUTPUT_DIR);
        return Ok(total.saturating_add(measure(&legacy)?));
    }
    Ok(total)
}

fn file_bytes(path: &Path) -> u64 {
    std::fs::symlink_metadata(path)
        .ok()
        .filter(|meta| meta.is_file())
        .map_or(0, |meta| meta.len())
}

pub(super) fn with_growth(
    path: &Path,
    cap: u64,
    growth: u64,
    write: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let dir = disk_root(path.parent().expect("capture path has a directory"));
    let mutation = DiskMutation::begin(&dir, cap, growth)?;
    let temp = path.with_extension("log.compacting");
    let old = file_bytes(path).saturating_add(file_bytes(&temp));
    let result = write();
    let new = file_bytes(path).saturating_add(file_bytes(&temp));
    mutation.account(old, new);
    result
}

fn unavailable(root: Option<&Path>) -> io::Error {
    let root = root
        .map(|root| root.display().to_string())
        .unwrap_or_else(|| "configured build volume".to_owned());
    io::Error::new(io::ErrorKind::NotConnected, root)
}

/// Prepared outside the receipt transaction so discovery never holds a write lock.
#[derive(Clone)]
pub struct BatchCapture {
    id: String,
    key: String,
    project_id: String,
    job_id: String,
    request_id: Option<String>,
    location: Location,
}

impl BatchCapture {
    pub fn prepare(
        orch: &Orchestrator,
        owner: &OutputOwner,
        project_id: &str,
        job_id: &str,
    ) -> Self {
        let id = mint_output_id();
        let location = CaptureRoots::configured(orch).select(&id);
        Self {
            id,
            key: owner.uri(),
            project_id: project_id.into(),
            job_id: job_id.into(),
            request_id: match owner {
                OutputOwner::NodeBatchItem { request_id, .. }
                | OutputOwner::TaskBatchItem { request_id, .. } => Some(request_id.clone()),
                _ => None,
            },
            location,
        }
    }

    pub async fn register_in(&self, conn: &TrackedConnection) -> DbResult<()> {
        let request_id = self
            .request_id
            .as_deref()
            .ok_or_else(|| DbError::Row("batch output needs a batch item owner".into()))?;
        let inserted = conn
            .execute(
                "INSERT INTO execution_outputs
                (id, job_id, project_id, slug, owner_uri, expiry_basis, created_at, updated_at,
                 storage_root, root_identity, relative_path, request_id, generation)
             SELECT ?1, ?2, ?3, '', ?4, 'resolution', ?5, ?5, ?6, ?7, ?8, ?9, 1
             WHERE NOT EXISTS (SELECT 1 FROM execution_outputs WHERE owner_uri = ?4)",
                params![
                    self.id.as_str(),
                    self.job_id.as_str(),
                    self.project_id.as_str(),
                    self.key.as_str(),
                    now(),
                    self.location.root.as_str(),
                    self.location.identity.as_deref(),
                    self.location.relative_path.as_deref(),
                    request_id,
                ],
            )
            .await?;
        if inserted > 0 {
            crate::execution::resolution_cleanups::note_acquisition_conn(conn, &self.job_id)
                .await?;
        }
        Ok(())
    }
}

pub async fn accept_batch_attempt(
    orch: &Orchestrator,
    owner: &OutputOwner,
    attempt: &str,
) -> DbResult<bool> {
    let key = owner.uri();
    let _guard = ownership_guard(&key).await;
    Ok(orch
        .db
        .for_project(project(owner))
        .await
        .execute(
            "UPDATE execution_outputs SET writer_attempt = ?2
          WHERE owner_uri = ?1 AND request_id IS NOT NULL AND capture = 'capturing'
            AND (writer_attempt IS NULL OR writer_attempt = ?2)",
            params![key, attempt],
        )
        .await?
        > 0)
}

pub async fn release_batch_attempt(
    orch: &Orchestrator,
    owner: &OutputOwner,
    attempt: &str,
) -> DbResult<bool> {
    let key = owner.uri();
    let _guard = ownership_guard(&key).await;
    let db = orch.db.for_project(project(owner)).await;
    let Some(record) = batch_record(&db, owner, Some(attempt)).await? else {
        return Ok(false);
    };
    let roots = CaptureRoots::configured(orch);
    let Ok(path) = roots.record_path(&record) else {
        return Ok(false);
    };
    match std::fs::metadata(&path) {
        Ok(metadata) if metadata.len() == 0 => {}
        Err(error)
            if error.kind() == io::ErrorKind::NotFound && roots.record_path(&record).is_ok() => {}
        _ => return Ok(false),
    }
    let released = db
        .execute(
            "UPDATE execution_outputs SET writer_attempt = NULL
          WHERE owner_uri = ?1 AND request_id IS NOT NULL AND capture = 'capturing'
            AND writer_attempt = ?2",
            params![key.as_str(), attempt],
        )
        .await?
        > 0;
    if released {
        orch.execution_output_writers.take(&key);
    }
    Ok(released)
}

pub(crate) async fn live_batch_writers(
    db: &LocalDb,
    request_id: &str,
) -> DbResult<Vec<(OutputOwner, Option<String>)>> {
    db.query_all(
        "SELECT owner_uri, writer_attempt FROM execution_outputs
         WHERE request_id = ?1 AND capture = 'capturing'",
        params![request_id],
        |row| match cairn_uri::parse_uri(&row.text(0)?) {
            Some(cairn_uri::CairnResource::ExecutionOutput { owner }) => {
                Ok((owner, row.opt_text(1)?))
            }
            _ => Err(DbError::Row("invalid stored batch output owner".into())),
        },
    )
    .await
}

async fn batch_record(
    db: &LocalDb,
    owner: &OutputOwner,
    attempt: Option<&str>,
) -> DbResult<Option<OutputRecord>> {
    let record = load_newest_for_uri(db, &owner.uri()).await?;
    Ok(record.filter(|record| {
        record.terminal_id.is_none()
            && record.is_capturing()
            && record.writer_attempt.as_deref() == attempt
    }))
}

pub async fn append_batch(
    orch: &Orchestrator,
    owner: &OutputOwner,
    attempt: &str,
    bytes: &[u8],
) -> DbResult<Option<(String, u64)>> {
    let key = owner.uri();
    let lock = owner_lock(&key);
    let _guard = lock.clone().lock_owned().await;
    let book = &orch.execution_output_writers;
    if let Some(mut writer) = book.take(&key) {
        let progress = writer.append(attempt, bytes);
        book.put(key, writer);
        return Ok(progress);
    }
    let db = orch.db.for_project(project(owner)).await;
    let Some(record) = batch_record(&db, owner, Some(attempt)).await? else {
        return Ok(None);
    };
    let roots = CaptureRoots::configured(orch);
    match roots.record_path(&record) {
        Ok(path) => {
            let log =
                TerminalLog::open_path(&record.id, path, false, roots.build_for(&record.location));
            if let Some(error) = &log.failure {
                note_gap(&db, &record.id, error).await?;
                return Ok(None);
            }
            let mut writer = BatchWriter {
                _owner_lock: lock,
                attempt: attempt.into(),
                generation: record.generation.to_string(),
                log,
            };
            let progress = writer.append(attempt, bytes);
            book.put(key, writer);
            Ok(progress)
        }
        Err(error) => {
            note_gap(&db, &record.id, &error.to_string()).await?;
            Ok(None)
        }
    }
}

pub async fn finish_batch(
    orch: &Orchestrator,
    owner: &OutputOwner,
    attempt: Option<&str>,
    mut end: CaptureEnd,
) -> DbResult<bool> {
    let key = owner.uri();
    let _guard = ownership_guard(&key).await;
    let db = orch.db.for_project(project(owner)).await;
    let Some(record) = batch_record(&db, owner, attempt).await? else {
        return Ok(false);
    };
    let log = orch
        .execution_output_writers
        .take(&key)
        .map(|writer| writer.log);
    let summary = end.summary.get_or_insert_with(|| CaptureSummary {
        failure: Some(NO_LIVE_CAPTURE_NOTE.to_owned()),
        ..Default::default()
    });
    summary.bytes = record.bytes.max(0) as u64;
    summary.dropped_bytes = record.dropped_bytes.max(0) as u64;
    if let Some(log) = log {
        let actual = log.summary();
        summary.bytes = actual.bytes;
        summary.dropped_bytes = actual.dropped_bytes;
        summary.failure = summary.failure.take().or(actual.failure);
    } else {
        let roots = CaptureRoots::configured(orch);
        let disk = roots.record_path(&record).and_then(|path| {
            let file = files::open_log(&path, roots.build_for(&record.location).as_ref())?;
            Ok((file.metadata()?.len(), dropped_from_file(file)))
        });
        match disk {
            Ok((bytes, dropped)) => {
                summary.bytes = bytes;
                summary.dropped_bytes = dropped;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                summary.failure.get_or_insert_with(|| error.to_string());
            }
        }
    }
    Ok(finalize(&db, &record.id, end, now()).await?.is_some())
}

pub(super) fn marker_bytes(dropped: u64) -> u64 {
    if dropped == 0 {
        0
    } else {
        format!("{COMPACTED_PREFIX}{dropped}{COMPACTED_SUFFIX}").len() as u64
    }
}

pub(super) fn committed_offset(len: u64, dropped: u64) -> u64 {
    dropped.saturating_add(len.saturating_sub(marker_bytes(dropped)))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputState {
    Pending,
    Live,
    Settled,
    Evicted { at: Option<i64> },
    VolumeUnavailable { root: String },
}

#[derive(Debug, Clone)]
pub struct OutputSnapshot {
    pub state: OutputState,
    pub generation: String,
    pub bytes: Vec<u8>,
    pub start_offset: u64,
    pub committed_offset: u64,
    pub dropped_bytes: u64,
    pub capture: String,
    pub capture_note: Option<String>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<String>,
}

pub async fn read_owner(
    orch: &Orchestrator,
    owner: &OutputOwner,
    tail_bytes: Option<usize>,
) -> DbResult<Option<OutputSnapshot>> {
    let db = orch.db.for_project(project(owner)).await;
    let Some(record) = load_newest_for_uri(&db, &owner.uri()).await? else {
        return Ok(None);
    };
    read_record(&CaptureRoots::configured(orch), &record, tail_bytes).map(Some)
}

/// The retained bytes of `owner` at logical offsets `from..from + max`. A
/// `from` below the first retained byte starts at that byte instead; one past
/// the end returns no bytes. The snapshot's `start_offset` says where the bytes
/// begin and its `committed_offset` whether more follow them.
pub async fn read_owner_range(
    orch: &Orchestrator,
    owner: &OutputOwner,
    from: u64,
    max: usize,
) -> DbResult<Option<OutputSnapshot>> {
    let db = orch.db.for_project(project(owner)).await;
    let Some(record) = load_newest_for_uri(&db, &owner.uri()).await? else {
        return Ok(None);
    };
    read_window(
        &CaptureRoots::configured(orch),
        &record,
        ReadWindow::Range { from, max },
    )
    .map(Some)
}

/// Which retained bytes a read loads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadWindow {
    /// The last `n` bytes, or the whole capture.
    Tail(Option<usize>),
    /// Logical offsets `from..from + max`, clamped to what is retained.
    Range { from: u64, max: usize },
}

impl ReadWindow {
    /// The file span `[start, end)` this window covers, for a file of `len`
    /// bytes whose captured bytes begin at `base` and stand for logical offset
    /// `dropped` onward.
    fn span(self, base: u64, len: u64, dropped: u64, whole_cap: usize) -> (u64, u64) {
        match self {
            Self::Tail(bytes) => {
                let cap = bytes.unwrap_or(whole_cap).min(whole_cap) as u64;
                (base.max(len.saturating_sub(cap)), len)
            }
            Self::Range { from, max } => {
                let start = base
                    .saturating_add(from.saturating_sub(dropped))
                    .min(len)
                    .max(base.min(len));
                (start, len.min(start.saturating_add(max as u64)))
            }
        }
    }
}

fn read_record(
    roots: &CaptureRoots,
    record: &OutputRecord,
    tail_bytes: Option<usize>,
) -> DbResult<OutputSnapshot> {
    read_window(roots, record, ReadWindow::Tail(tail_bytes))
}

fn read_window(
    roots: &CaptureRoots,
    record: &OutputRecord,
    window: ReadWindow,
) -> DbResult<OutputSnapshot> {
    let dropped = record.dropped_bytes.max(0) as u64;
    let mut snapshot = OutputSnapshot {
        state: if record.is_capturing() {
            OutputState::Live
        } else {
            OutputState::Settled
        },
        generation: record.generation.to_string(),
        bytes: Vec::new(),
        start_offset: 0,
        committed_offset: committed_offset(record.bytes.max(0) as u64, dropped),
        dropped_bytes: dropped,
        capture: record.capture.clone(),
        capture_note: record.capture_note.clone(),
        exit_code: record.exit_code,
        exit_reason: record.exit_reason.clone(),
    };
    if let Some(at) = record.evicted_at {
        snapshot.state = OutputState::Evicted { at: Some(at) };
        return Ok(snapshot);
    }
    let path = match roots.path(&record.location, &record.id) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotConnected => {
            snapshot.state = OutputState::VolumeUnavailable {
                root: error.to_string(),
            };
            return Ok(snapshot);
        }
        Err(error) => return Err(DbError::from(error)),
    };
    match files::open_log(&path, roots.build_for(&record.location).as_ref()) {
        Ok(mut file) => {
            let len = file.metadata()?.len();
            let mut head = [0; 96];
            let read = file.read(&mut head)?;
            let dropped = parse_compacted_marker(&head[..read]).unwrap_or_default();
            snapshot.dropped_bytes = dropped;
            let base = marker_bytes(dropped);
            // Unmoved legacy files can still have their original 24 MiB cap.
            let whole_cap = if record.location.root == "legacy_home" {
                24 * 1024 * 1024
            } else {
                MAX_BYTES as usize
            };
            let (start, end) = window.span(base, len, dropped, whole_cap);
            file.seek(SeekFrom::Start(start))?;
            file.take(end.saturating_sub(start))
                .read_to_end(&mut snapshot.bytes)?;
            snapshot.start_offset = dropped + start.saturating_sub(base);
            snapshot.committed_offset = committed_offset(len, dropped);
        }
        Err(error) if error.kind() == io::ErrorKind::NotConnected => {
            snapshot.state = OutputState::VolumeUnavailable {
                root: error.to_string(),
            };
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if let Err(error) = roots.path(&record.location, &record.id) {
                if error.kind() == io::ErrorKind::NotConnected {
                    snapshot.state = OutputState::VolumeUnavailable {
                        root: error.to_string(),
                    };
                    return Ok(snapshot);
                }
                return Err(error.into());
            }
            if record.is_capturing() {
                if record.terminal_id.is_some() || record.writer_attempt.is_some() {
                    // A backup keeps registrations, not their files or writer
                    // handles. An absent registered log is not a live stream.
                    snapshot.state = OutputState::Evicted { at: None };
                    snapshot.capture = "incomplete".to_owned();
                    snapshot.capture_note.get_or_insert_with(|| {
                        "the capture file is not present on this runner".to_owned()
                    });
                } else {
                    snapshot.state = OutputState::Pending;
                }
            } else if record.bytes > 0 || record.location.root == "legacy_home" {
                snapshot.state = OutputState::Evicted { at: None };
            }
        }
        Err(error) => return Err(error.into()),
    }
    Ok(snapshot)
}

impl TerminalLog {
    pub async fn open_registered(orch: &Orchestrator, id: &str) -> Option<Self> {
        let record = match load(&orch.db.local, id).await {
            Ok(Some(record)) => record,
            _ => return None,
        };
        let roots = CaptureRoots::configured(orch);
        let mut log = match roots.path(&record.location, id) {
            Ok(path) => Self::open_path(id, path, true, roots.build_for(&record.location)),
            Err(error) => {
                let build = roots
                    .build_for(&record.location)
                    .filter(|build| record.location.identity.as_deref() == Some(build.id.as_str()));
                if let Some(build) = build.filter(|_| error.kind() == io::ErrorKind::NotConnected) {
                    // The registration still names this volume. Keep a dormant
                    // writer so a later chunk can resume after the same drive reattaches.
                    let path = build
                        .path
                        .join(EXECUTION_OUTPUTS_DIR)
                        .join(format!("{id}.log"));
                    Self::open_path(id, path, false, Some(build))
                } else {
                    let _ = note_gap(&orch.db.local, id, &error.to_string()).await;
                    return None;
                }
            }
        };
        log.terminal_id = record.terminal_id;
        log.progress = Some(ProgressFeed::new(
            record.owner_uri,
            record.generation.to_string(),
            orch.services.emitter.clone(),
        ));
        Some(log)
    }

    pub fn terminal_id(&self) -> Option<&str> {
        self.terminal_id.as_deref()
    }
}

/// Finalize the terminal row that still owns this capture. Recovery can
/// repoint a capture to a successor while an older exit callback is queued.
pub async fn finalize_terminal(
    db: &LocalDb,
    roots: &CaptureRoots,
    terminal_id: &str,
    expected_id: Option<&str>,
    mut end: CaptureEnd,
    now: i64,
) -> DbResult<Option<OutputRecord>> {
    let Some(candidate) = load_for_terminal(db, terminal_id).await? else {
        return Ok(None);
    };
    let _guard = ownership_guard(&candidate.owner_uri).await;
    let Some(record) = reload_candidate(db, &candidate).await? else {
        return Ok(None);
    };
    if record.terminal_id.as_deref() != Some(terminal_id)
        || !record.is_capturing()
        || expected_id.is_some_and(|id| id != record.id)
    {
        return Ok(None);
    }
    if end.summary.is_none() {
        let mut summary = CaptureSummary {
            failure: Some(NO_LIVE_CAPTURE_NOTE.to_owned()),
            ..Default::default()
        };
        if let Ok(path) = roots.record_path(&record) {
            summary.bytes = file_bytes(&path);
            summary.dropped_bytes = read_dropped_bytes(&path);
        } else {
            summary.bytes = record.bytes.max(0) as u64;
            summary.dropped_bytes = record.dropped_bytes.max(0) as u64;
        }
        end.summary = Some(summary);
    }
    finalize(db, &record.id, end, now).await
}

/// The released residency proves no PTY writer survives. Keep any captured
/// bytes but never infer a process verdict or complete stream from the release.
pub async fn finish_released_terminals(
    orch: &Orchestrator,
    job_id: Option<&str>,
    project_id: Option<&str>,
) -> DbResult<()> {
    let db = &orch.db.local;
    let roots = CaptureRoots::configured(orch);
    loop {
        let page: Vec<String> = db
            .query_all(
                "SELECT terminal_id FROM execution_outputs
                 WHERE capture = 'capturing' AND terminal_id IS NOT NULL
                   AND delete_requested_at IS NOT NULL
                   AND (job_id = ?1 OR (job_id IS NULL AND project_id = ?2))
                 LIMIT ?3",
                params![job_id, project_id, PRUNE_PAGE_ROWS],
                |row| row.text(0),
            )
            .await?;
        if page.is_empty() {
            return Ok(());
        }
        let mut progressed = false;
        for terminal in page {
            progressed |= finalize_terminal(
                db,
                &roots,
                &terminal,
                None,
                CaptureEnd {
                    exit_reason: Some("terminal residency was released during cleanup".into()),
                    ..CaptureEnd::default()
                },
                now(),
            )
            .await?
            .is_some();
        }
        if !progressed {
            return Ok(());
        }
    }
}

/// Bounded maintenance never treats a missing writer handle as liveness evidence.
pub async fn prune(orch: &Orchestrator, now: i64) -> DbResult<PruneReport> {
    let roots = CaptureRoots::configured(orch);
    let mut report = PruneReport::default();
    for db in orch.db.all_dbs().await {
        let part = prune_db(&db, &roots, now).await?;
        report.pages += part.pages;
        report.deleted += part.deleted;
        report.evicted += part.evicted;
        report.bytes += part.bytes;
        report.live += part.live;
        report.failed += part.failed;
    }
    Ok(report)
}

#[cfg(test)]
pub(super) async fn prune_with_roots(
    db: &LocalDb,
    roots: &CaptureRoots,
    now: i64,
) -> DbResult<PruneReport> {
    prune_db(db, roots, now).await
}

const UNCLAIMED_INTERRUPTED: &str = "FROM execution_outputs o
              JOIN run_batch_requests r ON r.request_id = o.request_id
             WHERE o.request_id IS NOT NULL AND o.capture = 'capturing' AND o.pinned = 0
               AND o.writer_attempt IS NULL
               AND ((r.ended_ms IS NOT NULL AND r.\"end\" IN ('answered', 'resumed', 'refused'))
                    OR (r.attempt_id IS NULL AND r.first_process_dispatch_ms IS NULL
                        AND ((r.ended_ms IS NOT NULL AND r.\"end\" IN ('cancelled', 'dropped'))
                             OR EXISTS (
                                 SELECT 1 FROM execution_queue_closed_incarnations c
                                  WHERE c.runner_incarnation = r.incarnation
                             ))
                        AND NOT EXISTS (
                            SELECT 1 FROM execution_queue q
                             WHERE q.request_id = r.request_id AND q.state IN ('claimed', 'completed')
                        )))";

async fn reload_candidate(
    db: &LocalDb,
    candidate: &OutputRecord,
) -> DbResult<Option<OutputRecord>> {
    Ok(load(db, &candidate.id).await?.filter(|row| {
        row.owner_uri == candidate.owner_uri && row.generation == candidate.generation
    }))
}

// Hold the guards for the rows actually unlinked until their page commits.
// Never wait for a second guard while holding any of the page's guards.
#[derive(Default)]
struct PrunePage {
    guards: HashMap<String, OwnedMutexGuard<()>>,
    removed: Vec<String>,
}

impl PrunePage {
    async fn candidate(
        &mut self,
        db: &LocalDb,
        row: &OutputRecord,
    ) -> DbResult<Option<OutputRecord>> {
        if !self.guards.contains_key(&row.owner_uri) {
            let Ok(guard) = owner_lock(&row.owner_uri).try_lock_owned() else {
                return Ok(None);
            };
            self.guards.insert(row.owner_uri.clone(), guard);
        }
        reload_candidate(db, row).await
    }

    async fn publish(
        self,
        db: &LocalDb,
        delete: bool,
        now: i64,
        report: &mut PruneReport,
    ) -> DbResult<()> {
        publish_prune_page(db, self.removed, delete, now, report).await
    }
}

async fn prune_db(db: &LocalDb, roots: &CaptureRoots, now: i64) -> DbResult<PruneReport> {
    let mut report = PruneReport::default();

    // Claimed writers are settled by adoption, not by receipt maintenance.
    let interrupted = db
        .query_all(
            format!("SELECT o.id {UNCLAIMED_INTERRUPTED} LIMIT ?1"),
            params![PRUNE_PAGE_ROWS],
            |row| row.text(0),
        )
        .await?;
    for id in interrupted {
        let Some(candidate) = load(db, &id).await? else {
            continue;
        };
        let Ok(_guard) = owner_lock(&candidate.owner_uri).try_lock_owned() else {
            continue;
        };
        if reload_candidate(db, &candidate).await?.is_none()
            || db
                .query_opt(
                    format!("SELECT 1 {UNCLAIMED_INTERRUPTED} AND o.id = ?1"),
                    params![id.as_str()],
                    |row| row.i64(0),
                )
                .await?
                .is_none()
        {
            continue;
        }
        finalize(
            db,
            &id,
            CaptureEnd {
                exit_reason: Some("interrupted".into()),
                summary: Some(CaptureSummary {
                    failure: Some("the batch ended without registering an output writer".into()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            now,
        )
        .await?;
    }

    drain_legacy(db, roots, &mut report).await?;

    // Explicit deletion and age expiry are separate seeks. The latter keeps a
    // tombstone while the owning address still exists.
    for explicit in [true, false] {
        let (column, state_filter) = if explicit {
            ("delete_requested_at", "")
        } else {
            ("expires_at", "AND evicted_at IS NULL")
        };
        let sql = format!(
            "SELECT {RECORD_COLUMNS}, {column} FROM execution_outputs
              WHERE {column} IS NOT NULL AND {column} <= ?1
                AND ({column}, id) > (?2, ?3) {state_filter}
              ORDER BY {column}, id LIMIT ?4"
        );
        let mut after = (i64::MIN, String::new());
        for _ in 0..PRUNE_PAGES {
            let page = db
                .query_all(
                    &sql,
                    params![now, after.0, after.1.as_str(), PRUNE_PAGE_ROWS],
                    |row| Ok((row.i64(24)?, record_from_row(row)?)),
                )
                .await?;
            if page.is_empty() {
                break;
            }
            report.pages += 1;
            let mut removals = PrunePage::default();
            for (key, candidate) in page {
                after = (key, candidate.id.clone());
                if candidate.is_capturing() || candidate.pinned {
                    report.live += 1;
                    continue;
                }
                let Some(record) = removals.candidate(db, &candidate).await? else {
                    continue;
                };
                let eligible = if explicit {
                    db.query_opt(
                        "SELECT 1 FROM execution_outputs WHERE id = ?1 AND delete_requested_at <= ?2",
                        params![record.id.as_str(), now],
                        |row| row.i64(0),
                    ).await?.is_some()
                } else {
                    record.expires_at.is_some_and(|at| at <= now) && record.evicted_at.is_none()
                };
                if !eligible {
                    continue;
                }
                if record.is_capturing() || record.pinned {
                    report.live += 1;
                } else if unlink_record(roots, &record, &mut report) {
                    removals.removed.push(record.id);
                }
            }
            removals.publish(db, explicit, now, &mut report).await?;
        }
    }

    for (root, directory, identity, cap) in [
        ("home", Some(roots.home.clone()), None, roots.home_budget),
        (
            "build",
            roots
                .build
                .as_ref()
                .filter(|build| verify(Some(build)).is_ok())
                .map(|build| build.path.join(EXECUTION_OUTPUTS_DIR)),
            roots.build.as_ref().map(|build| build.id.as_str()),
            BUILD_BUDGET,
        ),
    ] {
        let Some(dir) = directory else { continue };
        let mut remaining = match refresh_disk(&dir) {
            Ok(usage) => usage,
            Err(_) => {
                report.failed += 1;
                continue;
            }
        };
        // Leave headroom for an appending chunk and a compaction replacement.
        let target = cap.saturating_sub(roots.headroom);
        let mut after = (i64::MIN, String::new());
        for _ in 0..PRUNE_PAGES {
            if remaining <= target {
                break;
            }
            let page = db
                .query_all(
                    format!("SELECT {RECORD_COLUMNS} {FIFO_PAGE}"),
                    params![root, identity, after.0, after.1.as_str(), PRUNE_PAGE_ROWS],
                    record_from_row,
                )
                .await?;
            if page.is_empty() {
                break;
            }
            report.pages += 1;
            let mut removals = PrunePage::default();
            for candidate in page {
                after = (candidate.created_at, candidate.id.clone());
                let Some(record) = removals.candidate(db, &candidate).await? else {
                    continue;
                };
                if record.is_capturing()
                    || record.pinned
                    || record.evicted_at.is_some()
                    || record.location.root != root
                    || record.location.identity.as_deref() != identity
                {
                    continue;
                }
                let before = report.bytes;
                if unlink_record(roots, &record, &mut report) {
                    removals.removed.push(record.id);
                }
                remaining = remaining.saturating_sub(report.bytes.saturating_sub(before));
                if remaining <= target {
                    break;
                }
            }
            removals.publish(db, false, now, &mut report).await?;
        }
    }

    // Superseded generations are no longer addressable. Preserve the newest
    // tombstone, using the same indexed chain as owner reads.
    report.deleted += db
        .execute(
            "DELETE FROM execution_outputs WHERE id IN (
             SELECT old.id FROM execution_outputs old
              WHERE old.evicted_at IS NOT NULL AND EXISTS (
                 SELECT 1 FROM execution_outputs new WHERE new.owner_uri = old.owner_uri
                    AND new.generation > old.generation
              )
              ORDER BY old.evicted_at, old.id LIMIT ?1
         )",
            params![PRUNE_PAGE_ROWS],
        )
        .await? as usize;
    Ok(report)
}

fn refresh_disk(dir: &Path) -> io::Result<u64> {
    let tally = disk_tally(dir);
    let epoch = {
        let usage = tally.lock().unwrap_or_else(|error| error.into_inner());
        if usage.mutations != 0 {
            return Ok(usage
                .bytes
                .unwrap_or_default()
                .saturating_add(usage.reserved));
        }
        usage.epoch
    };
    let total = measure_root(dir)?;
    let mut usage = tally.lock().unwrap_or_else(|error| error.into_inner());
    // A scan overlapping writes is not an authoritative replacement tally.
    if usage.mutations == 0 && usage.epoch == epoch {
        usage.bytes = Some(total);
    }
    Ok(usage.bytes.unwrap_or(total).saturating_add(usage.reserved))
}

fn unlink(path: &Path, build: Option<&BuildRootDeclaration>) -> io::Result<u64> {
    let mut removed = 0u64;
    let (path_dir, _) = files::split_path(path)?;
    let mutation = DiskMutation::begin(&disk_root(path_dir), u64::MAX, 0)?;
    let dir = match files::Directory::open(path_dir, build, false) {
        Ok(dir) => dir,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            verify(build)?;
            return Ok(0);
        }
        Err(error) => return Err(error),
    };
    for path in [path.to_owned(), path.with_extension("log.compacting")] {
        verify(build)?;
        let (_, name) = files::split_path(&path)?;
        let bytes = dir
            .read(name)
            .and_then(|file| file.metadata())
            .map_or(0, |meta| meta.len());
        match dir.unlink(name) {
            Ok(()) => {
                removed = removed.saturating_add(bytes);
                mutation.account(bytes, 0);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => verify(build)?,
            Err(error) => return Err(error),
        }
    }
    Ok(removed)
}

fn unlink_record(roots: &CaptureRoots, record: &OutputRecord, report: &mut PruneReport) -> bool {
    if record.evicted_at.is_some() {
        return true;
    }
    let result = roots
        .record_path(record)
        .and_then(|path| unlink(&path, roots.build_for(&record.location).as_ref()));
    match result {
        Ok(bytes) => {
            report.bytes += bytes;
            true
        }
        Err(_) => {
            report.failed += 1;
            false
        }
    }
}

async fn publish_prune_page(
    db: &LocalDb,
    ids: Vec<String>,
    delete: bool,
    now: i64,
    report: &mut PruneReport,
) -> DbResult<()> {
    let count = ids.len();
    if count == 0 {
        return Ok(());
    }
    db.write(move |conn| {
        let ids = ids.clone();
        Box::pin(async move {
            for id in ids {
                if delete {
                    conn.execute("DELETE FROM execution_outputs WHERE id = ?1", params![id])
                        .await?;
                } else {
                    conn.execute(
                        "UPDATE execution_outputs SET evicted_at = ?2,
                             relative_path = NULL, root_identity = NULL, writer_attempt = NULL
                          WHERE id = ?1 AND evicted_at IS NULL",
                        params![id, now],
                    )
                    .await?;
                }
            }
            Ok(())
        })
    })
    .await?;
    if delete {
        report.deleted += count;
    } else {
        report.evicted += count;
    }
    Ok(())
}

// The FIFO index also starts with storage_root, but cannot supply this order.
const LEGACY_DRAIN_PAGE: &str =
    "SELECT id FROM execution_outputs INDEXED BY execution_outputs_legacy
    WHERE storage_root = 'legacy_home' AND capture <> 'capturing'
      AND pinned = 0 AND evicted_at IS NULL
    ORDER BY id LIMIT ?1";

async fn drain_legacy(
    db: &LocalDb,
    roots: &CaptureRoots,
    report: &mut PruneReport,
) -> DbResult<()> {
    let legacy = roots
        .home
        .with_file_name(cairn_common::home_retention::LEGACY_TERMINAL_OUTPUT_DIR);
    let rows = db
        .query_all(LEGACY_DRAIN_PAGE, params![PRUNE_PAGE_ROWS], |row| {
            row.text(0)
        })
        .await?;
    for id in rows {
        if !is_output_id(&id) {
            continue;
        }
        let Some(candidate) = load(db, &id).await? else {
            continue;
        };
        let Ok(_guard) = owner_lock(&candidate.owner_uri).try_lock_owned() else {
            continue;
        };
        let Some(record) = reload_candidate(db, &candidate).await? else {
            continue;
        };
        if record.is_capturing()
            || record.pinned
            || record.evicted_at.is_some()
            || record.location.root != "legacy_home"
        {
            continue;
        }
        let filename = format!("{id}.log");
        let source = legacy.join(&filename);
        let target = roots.home.join(&filename);
        if source.exists() {
            if target.exists() {
                report.failed += 1;
                continue;
            }
            // Both directories share the home budget. Rename does not grow it.
            let moved = {
                DiskMutation::begin(&roots.home, u64::MAX, 0).and_then(|_mutation| {
                    ensure_dir(&roots.home, None).and_then(|()| std::fs::rename(&source, &target))
                })
            };
            if moved.is_err() {
                report.failed += 1;
                continue;
            }
        }
        // A rename already visible here is adopted after an interrupted pass.
        // Legacy files used a larger cap. The settled writer cannot be holding
        // the file open, so normalize it before publishing the new locator.
        let mut bytes = file_bytes(&target);
        if bytes > MAX_BYTES {
            let mut log = TerminalLog::open_path(&id, target.clone(), false, None);
            log.compact();
            bytes = file_bytes(&target);
            if bytes > MAX_BYTES {
                report.failed += 1;
                continue;
            }
        }
        let dropped = read_dropped_bytes(&target);
        db.execute(
            "UPDATE execution_outputs SET storage_root = 'home', relative_path = ?2,
                 bytes = CASE WHEN ?3 > 0 THEN ?3 ELSE bytes END,
                 dropped_bytes = MAX(dropped_bytes, ?4)
              WHERE id = ?1 AND storage_root = 'legacy_home' AND capture <> 'capturing' AND pinned = 0",
            params![id, filename, bytes as i64, dropped as i64],
        ).await?;
    }

    // Only the old writer's exact names belong to this drain. A registered
    // writer owns its file (and temp file) even when orch has no live handle.
    if let Ok(entries) = std::fs::read_dir(&legacy) {
        let mut removed = 0;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(id) = name
                .strip_suffix(".log")
                .or_else(|| name.strip_suffix(".log.compacting"))
            else {
                continue;
            };
            if !is_output_id(id) {
                continue;
            }
            let claimed = db
                .query_opt(
                    "SELECT 1 FROM execution_outputs WHERE id = ?1
                      AND storage_root = 'legacy_home' AND evicted_at IS NULL",
                    params![id],
                    |row| row.i64(0),
                )
                .await?
                .is_some();
            if claimed {
                continue;
            }
            let path = entry.path();
            let result = DiskMutation::begin(&roots.home, u64::MAX, 0).and_then(|mutation| {
                let bytes = file_bytes(&path);
                std::fs::remove_file(&path)?;
                mutation.account(bytes, 0);
                Ok(())
            });
            match result {
                Ok(()) => removed += 1,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => report.failed += 1,
            }
            if removed >= PRUNE_PAGE_ROWS {
                break;
            }
        }
        match std::fs::remove_dir(&legacy) {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                ) => {}
            Err(_) => report.failed += 1,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_paths::write_build_root_marker;

    fn roots(dir: &Path, build: Option<BuildRootDeclaration>) -> CaptureRoots {
        CaptureRoots {
            home: dir.join(EXECUTION_OUTPUTS_DIR),
            build_verified: build
                .as_ref()
                .is_some_and(|root| verify(Some(root)).is_ok()),
            build,
            home_budget: 16,
            headroom: 0,
        }
    }

    async fn register(db: &LocalDb, roots: &CaptureRoots, owner: &str, at: i64) -> OutputRecord {
        let roots = roots.clone();
        let owner = owner.to_owned();
        let id = db
            .write(move |conn| {
                let roots = roots.clone();
                let owner = owner.clone();
                Box::pin(async move {
                    attach_in(
                        conn,
                        &owner,
                        None,
                        &NewCapture {
                            owner: OutputOwner::ProjectTerminal {
                                project: "test".into(),
                                slug: owner.clone(),
                            },
                            slug: owner.clone(),
                            project_id: "project".into(),
                            job_id: None,
                            basis: ExpiryBasis::Exit,
                        },
                        &roots,
                        at,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        load(db, &id).await.unwrap().unwrap()
    }

    fn write_capture(roots: &CaptureRoots, record: &OutputRecord, bytes: &[u8]) {
        let path = roots.record_path(record).unwrap();
        ensure_dir(
            path.parent().unwrap(),
            roots.build_for(&record.location).as_ref(),
        )
        .unwrap();
        std::fs::write(path, bytes).unwrap();
    }

    async fn settle(db: &LocalDb, record: &OutputRecord, bytes: u64) -> OutputRecord {
        finalize(
            db,
            &record.id,
            CaptureEnd {
                exit_code: Some(7),
                exit_reason: Some("failed".into()),
                summary: Some(CaptureSummary {
                    bytes,
                    ..Default::default()
                }),
            },
            10,
        )
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test]
    async fn maintenance_skips_a_held_owner_without_stalling_an_unrelated_writer() {
        use crate::execution::resolution_cleanups::testing::{fixture, orchestrator};
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let orch = orchestrator(
            fixture("execution_output_owner_isolation.db").await,
            dir.path(),
        );
        let db = &orch.db.local;
        let roots = CaptureRoots::configured(&orch);
        let record = register(db, &roots, "held-for-restart", 1).await;
        write_capture(&roots, &record, b"old terminal");
        let record = settle(db, &record, 12).await;
        let at = record.expires_at.unwrap();

        let owner = OutputOwner::NodeBatchItem {
            project: "p".into(),
            number: 1,
            exec_seq: 1,
            node_id: "builder".into(),
            request_id: "owner-isolation".into(),
            item: 1,
        };
        let registration = BatchCapture::prepare(&orch, &owner, "p", "open-job");
        db.write(move |conn| {
            let registration = registration.clone();
            Box::pin(async move { registration.register_in(conn).await })
        })
        .await
        .unwrap();
        assert!(accept_batch_attempt(&orch, &owner, "writer").await.unwrap());
        assert_eq!(
            append_batch(&orch, &owner, "writer", b"before")
                .await
                .unwrap(),
            Some(("1".into(), 6))
        );

        let held = ownership_guard(&record.owner_uri).await;
        let (pruned, appended) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                prune_db(db, &roots, at),
                append_batch(&orch, &owner, "writer", b" after"),
            )
        })
        .await
        .expect("an unrelated writer and maintenance can both proceed");
        assert_eq!(pruned.unwrap().evicted, 0);
        assert_eq!(appended.unwrap(), Some(("1".into(), 12)));
        assert!(roots.record_path(&record).unwrap().exists());
        drop(held);

        assert_eq!(prune_db(db, &roots, at).await.unwrap().evicted, 1);
        assert!(!roots.record_path(&record).unwrap().exists());
    }

    #[tokio::test]
    async fn detached_volume_is_not_eviction_and_does_not_lose_cleanup_intent() {
        let db = crate::storage::migrated_test_db("execution_outputs_volume.db").await;
        let fixture = tempfile::tempdir().unwrap();
        let build = BuildRootDeclaration {
            path: fixture.path().join("build"),
            id: "original".into(),
        };
        std::fs::create_dir(&build.path).unwrap();
        write_build_root_marker(&build.path, &build.id).unwrap();
        let attached = roots(fixture.path(), Some(build.clone()));
        let record = register(&db, &attached, "build", 1).await;
        assert_eq!(record.location.root, "build");
        write_capture(&attached, &record, b"build data");
        let record = settle(&db, &record, 10).await;

        write_build_root_marker(&build.path, "replacement").unwrap();
        let detached = roots(fixture.path(), Some(build.clone()));
        let snapshot = read_record(&detached, &record, None).unwrap();
        assert!(
            matches!(snapshot.state, OutputState::VolumeUnavailable { root } if Path::new(&root) == build.path)
        );
        let fallback = register(&db, &detached, "fallback", 2).await;
        assert_eq!(fallback.location.root, "home");
        write_capture(&detached, &fallback, b"home data");
        assert_eq!(
            read_record(&detached, &fallback, None).unwrap().bytes,
            b"home data"
        );

        expire_for_project(&db, "project", 12).await.unwrap();
        prune_with_roots(&db, &detached, 13).await.unwrap();
        assert!(load(&db, &record.id).await.unwrap().is_some());
        write_build_root_marker(&build.path, &build.id).unwrap();
        assert_eq!(
            read_record(&attached, &record, None).unwrap().bytes,
            b"build data"
        );
        prune_with_roots(&db, &attached, 14).await.unwrap();
        assert!(!attached.record_path(&record).unwrap().exists());
        assert!(load(&db, &record.id).await.unwrap().is_none());
        assert!(load(&db, &fallback.id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn fifo_releases_only_settled_unpinned_bytes_and_keeps_the_current_tombstone() {
        let db = crate::storage::migrated_test_db("execution_outputs_fifo.db").await;
        let fixture = tempfile::tempdir().unwrap();
        let roots = roots(fixture.path(), None);
        let explain = db
            .query_all(
                format!("EXPLAIN QUERY PLAN SELECT {RECORD_COLUMNS} {FIFO_PAGE}"),
                params!["home", Option::<&str>::None, 0i64, "", PRUNE_PAGE_ROWS],
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(explain.contains("execution_outputs_fifo"), "{explain}");
        assert!(!explain.to_uppercase().contains("TEMP"), "{explain}");
        let a = register(&db, &roots, "a", 1).await;
        let live = register(&db, &roots, "live", 2).await;
        let pinned = register(&db, &roots, "pinned", 3).await;
        let b = register(&db, &roots, "b", 4).await;
        for record in [&a, &live, &pinned, &b] {
            write_capture(&roots, record, b"12345");
        }
        for record in [&a, &pinned, &b] {
            settle(&db, record, 5).await;
        }
        db.execute(
            "UPDATE execution_outputs SET pinned = 1 WHERE id = ?1",
            params![pinned.id.as_str()],
        )
        .await
        .unwrap();

        let report = prune_with_roots(&db, &roots, 20).await.unwrap();
        assert_eq!(report.bytes, 5);
        let a = load(&db, &a.id).await.unwrap().unwrap();
        let snapshot = read_record(&roots, &a, None).unwrap();
        assert_eq!(snapshot.state, OutputState::Evicted { at: Some(20) });
        assert_eq!(snapshot.exit_code, Some(7));
        assert_eq!(snapshot.committed_offset, 5);
        for record in [&live, &pinned, &b] {
            assert_eq!(read_record(&roots, record, None).unwrap().bytes, b"12345");
        }

        // A crash after unlink but before the page publishes must not present
        // a successful empty result or invent an eviction timestamp.
        let b = load(&db, &b.id).await.unwrap().unwrap();
        std::fs::remove_file(roots.record_path(&b).unwrap()).unwrap();
        let gap = read_record(&roots, &b, None).unwrap();
        assert_eq!(gap.state, OutputState::Evicted { at: None });
        assert_eq!(gap.committed_offset, 5);

        let fresh = register(&db, &roots, "a", 5).await;
        assert_eq!(
            load_newest_for_uri(&db, &a.owner_uri)
                .await
                .unwrap()
                .unwrap()
                .id,
            fresh.id
        );
        prune_with_roots(&db, &roots, 21).await.unwrap();
        assert!(load(&db, &a.id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn legacy_drain_adopts_a_rename_and_never_touches_a_live_external_descriptor() {
        let db = crate::storage::migrated_test_db("execution_outputs_legacy.db").await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {LEGACY_DRAIN_PAGE}"),
                params![PRUNE_PAGE_ROWS],
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(plan.contains("execution_outputs_legacy"), "{plan}");
        assert!(!plan.to_uppercase().contains("TEMP"), "{plan}");
        let fixture = tempfile::tempdir().unwrap();
        let mut roots = roots(fixture.path(), None);
        roots.home_budget = HOME_BUDGET;
        let live = register(&db, &roots, "live", 1).await;
        let finished = register(&db, &roots, "finished", 2).await;
        let legacy = roots
            .home
            .with_file_name(cairn_common::home_retention::LEGACY_TERMINAL_OUTPUT_DIR);
        std::fs::create_dir(&legacy).unwrap();
        ensure_dir(&roots.home, None).unwrap();
        let live_path = legacy.join(format!("{}.log", live.id));
        let mut writer = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&live_path)
            .unwrap();
        writer.write_all(b"first").unwrap();
        let completed_path = roots.record_path(&finished).unwrap();
        std::fs::write(&completed_path, b"moved first").unwrap();
        let interrupted_compaction = legacy.join(format!("{}.log.compacting", finished.id));
        std::fs::write(&interrupted_compaction, b"abandoned temporary").unwrap();
        settle(&db, &finished, 11).await;
        db.execute(
            "UPDATE execution_outputs SET storage_root='legacy_home', relative_path=NULL",
            (),
        )
        .await
        .unwrap();
        let stray = legacy.join(format!("{}.log", mint_output_id()));
        std::fs::write(&stray, b"orphan").unwrap();

        let db_path = db.path().to_path_buf();
        drop(db);
        let db = LocalDb::open(&db_path).await.unwrap();
        prune_with_roots(&db, &roots, 20).await.unwrap();
        writer.write_all(b" second").unwrap();
        let live = load(&db, &live.id).await.unwrap().unwrap();
        assert_eq!(live.location.root, "legacy_home");
        let tail = read_record(&roots, &live, Some(6)).unwrap();
        assert_eq!((tail.start_offset, tail.committed_offset), (6, 12));
        assert_eq!(tail.bytes, b"second");
        let finished = load(&db, &finished.id).await.unwrap().unwrap();
        assert_eq!(finished.location.root, "home");
        assert_eq!(
            read_record(&roots, &finished, None).unwrap().bytes,
            b"moved first"
        );
        assert!(!stray.exists());
        assert!(!interrupted_compaction.exists());

        drop(writer);
        settle(&db, &live, 12).await;
        prune_with_roots(&db, &roots, 21).await.unwrap();
        assert!(!legacy.exists());
        let live = load(&db, &live.id).await.unwrap().unwrap();
        assert_eq!(live.location.root, "home");
        assert_eq!(
            read_record(&roots, &live, None).unwrap().bytes,
            b"first second"
        );
    }

    #[tokio::test]
    async fn restart_settles_closed_unclaimed_receipts_without_closing_live_writers() {
        let db = crate::storage::migrated_test_db("execution_outputs_restart.db").await;
        let fixture = tempfile::tempdir().unwrap();
        let roots = roots(fixture.path(), None);
        db.execute_script(
            "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms,
                                             incarnation, attempt_id, ended_ms, \"end\")
             VALUES ('pre-grant', 'job', 'run', 'project', 1, 'runner-old', NULL, NULL, NULL),
                    ('claimed', 'job', 'run', 'project', 1, 'runner-old', 'attempt', NULL, NULL),
                    ('current', 'job', 'run', 'project', 2, 'runner-new', NULL, NULL, NULL),
                    ('ended', 'job', 'run', 'project', 2, 'runner-new', NULL, 3, 'refused'),
                    ('detached', 'job', 'run', 'project', 2, 'runner-new', NULL, 3, 'detached');
             INSERT INTO execution_outputs
                (id, owner_uri, slug, project_id, expiry_basis, request_id, writer_attempt,
                 created_at, updated_at)
             SELECT request_id, 'cairn://p/test/1/1/builder/batches/' || request_id || '/items/0/output',
                    '', project_id, 'exit', request_id, attempt_id, received_ms, received_ms
               FROM run_batch_requests;",
        )
        .await
        .unwrap();

        let sweep = crate::fleet::queue::expire_previous_incarnations(&db, "runner-new")
            .await
            .unwrap();
        assert_eq!((sweep.incarnations_closed, sweep.entries_expired), (1, 0));
        prune_with_roots(&db, &roots, 4).await.unwrap();
        for id in ["pre-grant", "ended"] {
            let record = load(&db, id).await.unwrap().unwrap();
            assert_eq!(record.capture, "incomplete");
            assert_eq!(record.exit_reason.as_deref(), Some("interrupted"));
        }
        for id in ["current", "claimed", "detached"] {
            assert!(load(&db, id).await.unwrap().unwrap().is_capturing(), "{id}");
        }
    }

    #[tokio::test]
    async fn restoring_database_only_keeps_capture_metadata_without_claiming_live_output() {
        use cairn_db::storage::reclaim::{self, ReclaimLimits};

        let source = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let db = crate::storage::migrated_test_db("execution_outputs_restore.db").await;
        let source_build = BuildRootDeclaration {
            path: source.path().join("build"),
            id: "original-build".into(),
        };
        std::fs::create_dir(&source_build.path).unwrap();
        write_build_root_marker(&source_build.path, &source_build.id).unwrap();
        let home = roots(source.path(), None);
        let build = roots(source.path(), Some(source_build));
        let settled_home = register(&db, &home, "settled-home", 1).await;
        let settled_build = register(&db, &build, "settled-build", 2).await;
        let live = register(&db, &home, "live-at-snapshot", 3).await;
        for (roots, record) in [
            (&home, &settled_home),
            (&build, &settled_build),
            (&home, &live),
        ] {
            write_capture(roots, record, b"some output");
        }
        settle(&db, &settled_home, 11).await;
        settle(&db, &settled_build, 11).await;
        let source_db = db.path().to_path_buf();
        drop(db);

        let restored_db = target.path().join("restored.db");
        let baseline = cairn_common::memory::own_resident_bytes().unwrap();
        let limits = ReclaimLimits::with_cap(baseline.saturating_add(2 * 1024 * 1024 * 1024));
        reclaim::copy_compacted(&source_db, &restored_db, limits, |_| {})
            .await
            .unwrap();
        let verification = reclaim::verify(&source_db, &restored_db).await.unwrap();
        assert!(
            verification.failures().is_empty(),
            "{:?}",
            verification.failures()
        );

        let target_build = BuildRootDeclaration {
            path: target.path().join("build"),
            id: "replacement-build".into(),
        };
        std::fs::create_dir(&target_build.path).unwrap();
        write_build_root_marker(&target_build.path, &target_build.id).unwrap();
        let restored_roots = roots(target.path(), Some(target_build.clone()));
        assert!(!restored_roots.home.exists());
        assert!(!target_build.path.join(EXECUTION_OUTPUTS_DIR).exists());
        let restored = LocalDb::open(&restored_db).await.unwrap();

        let home = load_newest_for_uri(&restored, &settled_home.owner_uri)
            .await
            .unwrap()
            .unwrap();
        let home = read_record(&restored_roots, &home, None).unwrap();
        assert_eq!(home.state, OutputState::Evicted { at: None });
        assert_eq!(
            (home.exit_code, home.capture.as_str()),
            (Some(7), "complete")
        );
        assert_eq!(home.committed_offset, 11);

        let build = load_newest_for_uri(&restored, &settled_build.owner_uri)
            .await
            .unwrap()
            .unwrap();
        let build = read_record(&restored_roots, &build, None).unwrap();
        assert_eq!(
            build.state,
            OutputState::VolumeUnavailable {
                root: target_build.path.display().to_string(),
            }
        );
        assert_eq!(
            (build.exit_code, build.capture.as_str()),
            (Some(7), "complete")
        );

        let live = load_newest_for_uri(&restored, &live.owner_uri)
            .await
            .unwrap()
            .unwrap();
        let live = read_record(&restored_roots, &live, None).unwrap();
        assert_eq!(
            (live.state, live.capture.as_str()),
            (OutputState::Evicted { at: None }, "incomplete")
        );
        assert!(live.bytes.is_empty());
        assert_eq!(live.exit_code, None);
    }

    #[test]
    fn hard_budget_refuses_a_chunk_without_growing_its_capture() {
        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().join("test.log");
        let mut writer = TerminalLog::open_path("test", path.clone(), false, None);
        writer.budget = 5;
        writer.append(b"12345");
        writer.append(b"6");
        assert_eq!(std::fs::read(path).unwrap(), b"12345");
        assert_eq!(writer.summary().bytes, 5);
        assert!(writer.summary().failure.unwrap().contains("budget"));

        let second = fixture.path().join("other.log");
        let pending = DiskMutation::begin(fixture.path(), 10, 4).unwrap();
        assert!(with_growth(&second, 10, 2, || panic!("over budget")).is_err());
        with_growth(&second, 10, 1, || std::fs::write(&second, b"x")).unwrap();
        assert_eq!(refresh_disk(fixture.path()).unwrap(), 10);
        drop(pending);
        assert_eq!(refresh_disk(fixture.path()).unwrap(), 6);
    }

    #[test]
    fn a_range_maps_logical_offsets_onto_the_retained_file() {
        // A compacted file: a 30-byte marker, then logical bytes 1000..1070.
        let (base, len, dropped) = (30, 100, 1000);
        let span = |from, max| ReadWindow::Range { from, max }.span(base, len, dropped, 1 << 20);
        assert_eq!(span(1010, 20), (40, 60), "inside the retained bytes");
        assert_eq!(span(0, 20), (30, 50), "below the first retained byte");
        assert_eq!(span(1060, 50), (90, 100), "cut at the end of the file");
        assert_eq!(span(5000, 10), (100, 100), "past the end reads nothing");
        assert_eq!(
            ReadWindow::Tail(Some(10)).span(base, len, dropped, 1 << 20),
            (90, 100)
        );
    }
}
