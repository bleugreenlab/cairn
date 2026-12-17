//! Continuous backup of this instance's durable state to the configured S3
//! backend, and verified restore from it (cairn/8450).
//!
//! Two streams run today, each a [`BackupJob`]:
//!
//! - [`db_job::DbJob`]: cairn.db. A copy-on-write clone of the live set under
//!   one held read (`LocalDb::clone_snapshot`), compacted and verified with
//!   `storage::reclaim`, tarred, zstd-compressed and streamed up as one object.
//! - [`jj_job::JjJob`]: each project's jj-store and the git objects and refs it
//!   rests on, as a content-addressed tree (`cairn_storage::backup::tree`):
//!   immutable files by hash, mutable state captured under the store lock.
//!
//! Every key sits under this instance's id (`backups/db/<instance>/...`,
//! `backups/jj/<instance>/<project>/...`), so each prefix has one writer and
//! one pruner. A snapshot exists once its manifest is written and read back;
//! retention prunes only in a pass that has just committed its own.
//!
//! The [`scheduler`] runs due passes every few minutes and serializes every
//! pass, scheduled or manual, through one permit. Restores never swap
//! anything: they lay a verified copy out in a fresh directory and say how to
//! swap it in. `CAIRN_STORAGE_BACKUP=off` stops all of it.
//!
//! A tick with nothing due costs one settings read and a few indexed reads of
//! the pass records. A jj pass on an unchanged store costs a cheap fingerprint
//! (a few `stat`s and directory listings) with no hashing and no requests
//! (tenet 1459). The database stream has no unchanged case: each pass records
//! itself in that database, so its interval bounds its cost.

pub mod db_job;
pub mod jj_job;
mod restore;
mod scheduler;
mod summary;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use cairn_config::storage::{BackupSettings, StorageBackendSettings, StorageSettings};
use cairn_db::storage::backups::{BackupRun, BackupStream, RunFinish};
use cairn_storage::backend::BlobBackend;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{ArchiveLocation, MANIFEST_NAME};
use cairn_storage::backup::retention::{self, Candidate, RetentionPolicy};
use cairn_storage::backup::BackupError;
use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::watch;

use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::{StorageCause, StorageUse};
use cairn_common::authorization::StorageUsePurpose;
use cairn_core_base::storage::LocalDb;

/// The stream type, under the name callers outside the crate use.
pub use cairn_db::storage::backups::BackupStream as BackupStreamName;
pub use restore::{RestoreKind, RestoreOptions, RestoreRequest, RestoreState, RestoreStatus};
pub use scheduler::{trigger_manual, ManualRequest};
pub use summary::{summary, BackupSummary, RunSummary, SubjectSummary};

/// The environment switch that stops every backup pass: `off`, `0`, `false`
/// or `no`.
pub const KILL_SWITCH_ENV: &str = "CAIRN_STORAGE_BACKUP";
/// The database stream's one subject.
pub const DB_SUBJECT: &str = "cairn.db";
/// Scratch for one pass at a time, under the home: wiped at scheduler start
/// and after every pass.
pub const STAGING_DIR: &str = "backup-staging";
/// The jj index cache, rebuildable from the newest remote index.
pub const STATE_DIR: &str = "backup-state";

/// Whether the environment lets backups run.
pub fn kill_switch_allows() -> bool {
    cairn_core_base::archival::switch_enabled(std::env::var(KILL_SWITCH_ENV).ok().as_deref())
}

/// The sentence a refused manual pass carries when the switch is off.
pub fn kill_switch_refusal() -> String {
    format!(
        "Backups are switched off by {KILL_SWITCH_ENV} in the runner's environment; unset it \
         (or set it to on) and restart Cairn to run one."
    )
}

pub(crate) fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

/// What one job backs up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Subject {
    pub id: String,
    /// A name a person recognizes (the project key).
    pub label: String,
}

/// A committed snapshot, as listed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotSummary {
    pub stream: &'static str,
    pub subject: String,
    pub snapshot_id: String,
    pub created_at: String,
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
    pub detail: String,
}

/// Everything a pass, listing or restore needs.
pub struct JobContext {
    pub orch: Orchestrator,
    pub db: Arc<LocalDb>,
    pub backend: Arc<dyn BlobBackend>,
    /// The backend's normalized key prefix: `""` or `"a/b/"`.
    pub prefix: String,
    /// This runner's instance: the one namespace it writes and prunes.
    pub instance_id: String,
    /// The instance whose snapshots listings, verifies and restores read:
    /// this one, unless a caller recovering another (a lost database's) names
    /// it with [`Self::reading_from`].
    pub source_instance: String,
    pub settings: BackupSettings,
    pub archive: ArchiveLocation,
    pub cancel: watch::Receiver<bool>,
    /// The Cairn home (the orchestrator's config directory).
    pub home: PathBuf,
    /// The storage session `backend` signs through, and what derives another
    /// operation's; `None` over a backend that signs no slot (a test's).
    pub signed: Option<SignedContext>,
}

/// A context's S3 backend as the broker signs it: its binding, the session
/// this context's requests are journaled under, and that session's cause.
#[derive(Clone)]
pub struct SignedContext {
    pub s3: cairn_storage::s3::S3Backend,
    pub binding: Arc<crate::security::broker::slot::SlotS3Binding>,
    pub session: Arc<StorageUse>,
    pub cause: StorageCause,
}

impl JobContext {
    /// The context the workspace settings configure, or `None` when backups
    /// are not active (a local backend, or `storage.backup.enabled: false`).
    /// Its requests are journaled as one `purpose` operation caused by
    /// `cause`; [`Self::finish`] ends it.
    pub async fn configured(
        orch: &Orchestrator,
        cancel: watch::Receiver<bool>,
        purpose: StorageUsePurpose,
        cause: StorageCause,
    ) -> Result<Option<Self>, String> {
        let settings = in_force(orch)?;
        if !settings.backup_active() {
            return Ok(None);
        }
        let db = orch.db.local.clone();
        let Some(signed) =
            crate::object_storage::s3_backend(db.clone(), &settings, purpose, cause.clone())
                .await?
        else {
            return Ok(None);
        };
        let mut ctx =
            Self::with_backend(orch, Arc::new(signed.backend.clone()), &settings, cancel).await?;
        ctx.signed = Some(SignedContext {
            s3: signed.backend,
            binding: signed.binding,
            session: signed.session,
            cause,
        });
        Ok(Some(ctx))
    }

    /// This context for another operation: the same bucket and settings,
    /// signing through a fresh session for `purpose` caused by `cause`.
    /// `None` when this context signs no slot.
    pub fn for_operation(&self, purpose: StorageUsePurpose, cause: StorageCause) -> Option<Self> {
        let signed = self.signed.as_ref()?;
        let session = signed.binding.session(purpose, cause.clone());
        let s3 = signed.s3.with_signer(session.clone());
        Some(Self {
            orch: self.orch.clone(),
            db: self.db.clone(),
            backend: Arc::new(s3.clone()),
            prefix: self.prefix.clone(),
            instance_id: self.instance_id.clone(),
            source_instance: self.source_instance.clone(),
            settings: self.settings.clone(),
            archive: self.archive.clone(),
            cancel: self.cancel.clone(),
            home: self.home.clone(),
            signed: Some(SignedContext {
                s3,
                binding: signed.binding.clone(),
                session,
                cause,
            }),
        })
    }

    /// The context one pass signs through: its own `backup_pass` session,
    /// naming `backup_run:<id>`, under the cause of the tick or trigger that
    /// started it. `None` over a backend that signs no slot.
    pub(crate) fn for_pass(&self, id: i64) -> Option<Arc<Self>> {
        let cause =
            self.cause()?
                .clone()
                .with_operation(cairn_common::authorization::OperationRef::new(
                    "backup_run",
                    id.to_string(),
                ));
        self.for_operation(StorageUsePurpose::BackupPass, cause)
            .map(Arc::new)
    }

    /// The cause this context's operation was opened for.
    pub fn cause(&self) -> Option<&StorageCause> {
        self.signed.as_ref().map(|signed| &signed.cause)
    }

    /// End this context's storage operation, journaling its last window.
    pub async fn finish(&self) {
        if let Some(signed) = &self.signed {
            signed.session.finish().await;
        }
    }

    /// A context over `backend`, with the bucket and prefix `settings` name.
    pub async fn with_backend(
        orch: &Orchestrator,
        backend: Arc<dyn BlobBackend>,
        settings: &StorageSettings,
        cancel: watch::Receiver<bool>,
    ) -> Result<Self, String> {
        let db = orch.db.local.clone();
        let (bucket, prefix) = cairn_core_base::object_storage::s3_bucket_prefix(settings)?
            .unwrap_or_else(|| (String::new(), String::new()));
        let archive = match &settings.backend {
            StorageBackendSettings::S3 { .. } => ArchiveLocation {
                backend: "s3".into(),
                bucket: Some(bucket),
                prefix: Some(prefix.clone()),
            },
            StorageBackendSettings::Local => ArchiveLocation {
                backend: "local".into(),
                bucket: None,
                prefix: None,
            },
        };
        let instance_id = records::instance_id(orch).await?;
        Ok(Self {
            orch: orch.clone(),
            db,
            backend,
            prefix,
            source_instance: instance_id.clone(),
            instance_id,
            settings: settings.backup(),
            archive,
            cancel,
            home: orch.config_dir.clone(),
            signed: None,
        })
    }

    /// Read snapshots from `instance` instead of this runner's own. Writing
    /// and pruning stay under [`Self::instance_id`].
    pub fn reading_from(mut self, instance: Option<String>) -> Result<Self, String> {
        if let Some(instance) = instance {
            if instance.is_empty()
                || !instance
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return Err(format!("invalid backup instance id {instance:?}"));
            }
            self.source_instance = instance;
        }
        Ok(self)
    }

    pub fn staging_root(&self) -> PathBuf {
        self.home.join(STAGING_DIR)
    }

    pub fn state_root(&self) -> PathBuf {
        self.home.join(STATE_DIR)
    }

    pub fn cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    pub fn retention(&self) -> RetentionPolicy {
        let retention = self.settings.retention;
        RetentionPolicy {
            hourly: retention.hourly,
            daily: retention.daily,
            weekly: retention.weekly,
            minimum: retention.minimum,
        }
    }
}

/// One backup stream: what it backs up, how a pass runs, and how a snapshot
/// is listed, verified and restored. The sealed secret store (cairn/8501)
/// registers as the `secrets` stream through this trait.
#[async_trait]
pub trait BackupJob: Send + Sync {
    fn stream(&self) -> BackupStream;
    fn interval(&self, settings: &BackupSettings) -> Duration;
    async fn subjects(&self, ctx: &JobContext) -> Result<Vec<Subject>, String>;
    /// One pass. `last_ok` is the newest committed pass of this subject.
    async fn run(
        &self,
        ctx: &JobContext,
        subject: &Subject,
        last_ok: Option<&BackupRun>,
    ) -> RunFinish;
    async fn list(&self, ctx: &JobContext, subject: &str) -> Result<Vec<SnapshotSummary>, String>;
    /// Download a snapshot and check every hash, keeping nothing.
    async fn verify(
        &self,
        ctx: &JobContext,
        subject: &str,
        snapshot: &SnapshotId,
    ) -> Result<String, String>;
    /// Lay a verified copy of a snapshot out in `work` (a private, empty
    /// directory the caller publishes as `publish_as` once this succeeds) and
    /// return the report, which names `publish_as` and ends with how to swap
    /// it in.
    async fn restore(
        &self,
        ctx: &JobContext,
        subject: &str,
        snapshot: &SnapshotId,
        work: &Path,
        publish_as: &Path,
        options: &RestoreOptions,
    ) -> Result<String, String>;
}

/// The storage settings backups run under: the backend this process booted
/// with, which the archive uses until a restart, and the backup section read
/// fresh, so schedule and retention edits apply on the next tick. A saved
/// backend change never sends backups to a bucket the archive is not using.
pub(crate) fn in_force(orch: &Orchestrator) -> Result<StorageSettings, String> {
    let booted = orch.db.booted_storage().clone()?;
    let saved = cairn_config::storage::load_storage_settings(&orch.config_dir)?;
    Ok(StorageSettings {
        backend: booted.backend,
        backup: saved.backup,
    })
}

/// The stream a name spells: `db`, `jj` or `secrets`.
pub fn parse_stream(name: &str) -> Result<BackupStream, String> {
    BackupStream::parse(name).ok_or_else(|| format!("unknown backup stream {name:?}: use db or jj"))
}

pub(crate) async fn read_context(
    orch: &Orchestrator,
    instance: Option<String>,
    purpose: StorageUsePurpose,
    cause: StorageCause,
) -> Result<Arc<JobContext>, String> {
    JobContext::configured(orch, orch.backups.cancel(), purpose, cause)
        .await?
        .ok_or_else(|| {
            "Snapshots live in the S3 backend: set storage.backend.kind s3 in settings.yaml."
                .to_string()
        })?
        .reading_from(instance)
        .map(Arc::new)
}

/// Committed snapshots, newest first: of one stream or both, of this
/// instance or `instance`, and for the jj stream of one project or every one
/// the source instance backed up. One `catalog` operation caused by `cause`.
pub async fn list(
    orch: &Orchestrator,
    stream: Option<BackupStream>,
    project: Option<String>,
    instance: Option<String>,
    cause: StorageCause,
) -> Result<Vec<SnapshotSummary>, String> {
    let ctx = read_context(orch, instance, StorageUsePurpose::Catalog, cause).await?;
    let listed = list_with(&ctx, stream, project).await;
    ctx.finish().await;
    listed
}

pub(crate) async fn list_with(
    ctx: &JobContext,
    stream: Option<BackupStream>,
    project: Option<String>,
) -> Result<Vec<SnapshotSummary>, String> {
    let mut out = Vec::new();
    if stream.is_none_or(|stream| stream == BackupStream::Db) {
        out.extend(db_job::DbJob.list(ctx, DB_SUBJECT).await?);
    }
    if stream.is_none_or(|stream| stream == BackupStream::Jj) {
        // The projects the source instance backed up, read from the bucket:
        // a recovering runner may not have their rows.
        let found = discover(ctx).await.map_err(backup_error)?;
        let projects = found
            .into_iter()
            .find(|instance| instance.instance_id == ctx.source_instance)
            .map(|instance| instance.jj_projects)
            .unwrap_or_default();
        let wanted = match &project {
            Some(project) => vec![restore::project_id(&ctx.orch, project).await],
            None => projects,
        };
        for project in wanted {
            out.extend(jj_job::JjJob.list(ctx, &project).await?);
        }
    }
    Ok(out)
}

/// One instance that has backups in the bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceSummary {
    pub instance_id: String,
    /// This runner's own.
    pub this_runner: bool,
    pub db_snapshots: u64,
    pub newest_db_snapshot: Option<String>,
    /// Project ids with jj snapshots.
    pub jj_projects: Vec<String>,
}

/// Every instance with keys under the backup namespaces, read from the
/// bucket alone, so a runner that lost its database can find its backups.
pub(crate) async fn discover(ctx: &JobContext) -> Result<Vec<InstanceSummary>, BackupError> {
    fn entry<'a>(
        found: &'a mut BTreeMap<String, InstanceSummary>,
        instance: &str,
        this_runner: &str,
    ) -> &'a mut InstanceSummary {
        found
            .entry(instance.to_string())
            .or_insert_with(|| InstanceSummary {
                instance_id: instance.to_string(),
                this_runner: instance == this_runner,
                db_snapshots: 0,
                newest_db_snapshot: None,
                jj_projects: Vec::new(),
            })
    }
    let mut found: BTreeMap<String, InstanceSummary> = BTreeMap::new();
    let db_root = format!("{}backups/db/", ctx.prefix);
    for key in cairn_storage::backup::list_all(ctx.backend.as_ref(), &db_root).await? {
        let rest = key.key.strip_prefix(&db_root).unwrap_or_default();
        let mut parts = rest.split('/');
        if let (Some(instance), Some(snapshot), Some(MANIFEST_NAME)) =
            (parts.next(), parts.next(), parts.next())
        {
            let summary = entry(&mut found, instance, &ctx.instance_id);
            summary.db_snapshots += 1;
            if summary
                .newest_db_snapshot
                .as_deref()
                .is_none_or(|newest| newest < snapshot)
            {
                summary.newest_db_snapshot = Some(snapshot.to_string());
            }
        }
    }
    let jj_root = format!("{}backups/jj/", ctx.prefix);
    for key in cairn_storage::backup::list_all(ctx.backend.as_ref(), &jj_root).await? {
        let rest = key.key.strip_prefix(&jj_root).unwrap_or_default();
        let mut parts = rest.split('/');
        if let (Some(instance), Some(project), Some("snapshots")) =
            (parts.next(), parts.next(), parts.next())
        {
            if key.key.ends_with(&format!("/{MANIFEST_NAME}")) {
                let summary = entry(&mut found, instance, &ctx.instance_id);
                if !summary.jj_projects.iter().any(|known| known == project) {
                    summary.jj_projects.push(project.to_string());
                }
            }
        }
    }
    Ok(found.into_values().collect())
}

/// The instances with backups in the configured bucket. One `catalog`
/// operation caused by `cause`.
pub async fn instances(
    orch: &Orchestrator,
    cause: StorageCause,
) -> Result<Vec<InstanceSummary>, String> {
    let ctx = read_context(orch, None, StorageUsePurpose::Catalog, cause).await?;
    let found = discover(&ctx).await.map_err(backup_error);
    ctx.finish().await;
    found
}

/// The recorded passes with these ids, for a caller waiting on them.
pub async fn runs(orch: &Orchestrator, ids: &[i64]) -> Result<Vec<RunSummary>, String> {
    let mut out = Vec::new();
    for id in ids {
        if let Some(run) = cairn_db::storage::backups::get_run(&orch.db.local, *id)
            .await
            .map_err(|error| error.to_string())?
        {
            out.push(RunSummary::from(&run));
        }
    }
    Ok(out)
}

/// Every registered job.
pub fn jobs() -> Vec<Arc<dyn BackupJob>> {
    vec![Arc::new(db_job::DbJob), Arc::new(jj_job::JjJob)]
}

pub fn job_for(stream: BackupStream) -> Option<Arc<dyn BackupJob>> {
    jobs().into_iter().find(|job| job.stream() == stream)
}

/// The orchestrator's backup state: the one pass permit, whether the kill
/// switch allowed the scheduler at boot, and the restores and verifies running
/// or finished in this process.
pub struct BackupService {
    pass: tokio::sync::Semaphore,
    allowed: OnceLock<bool>,
    shutdown: OnceLock<watch::Receiver<bool>>,
    restores: Mutex<BTreeMap<String, RestoreStatus>>,
    /// Write transactions the backup's own bookkeeping committed on the live
    /// database ([`records`]).
    own_writes: std::sync::atomic::AtomicU64,
    /// After the newest committed cairn.db pass: the database handle and its
    /// mutation count less [`Self::own_writes`]. Equal later means nothing but
    /// backup bookkeeping has written since. In memory, so the first pass of
    /// every process runs.
    db_baseline: Mutex<Option<(u64, u64)>>,
}

impl Default for BackupService {
    fn default() -> Self {
        Self::new()
    }
}

impl BackupService {
    pub fn new() -> Self {
        Self {
            pass: tokio::sync::Semaphore::new(1),
            allowed: OnceLock::new(),
            shutdown: OnceLock::new(),
            restores: Mutex::new(BTreeMap::new()),
            own_writes: std::sync::atomic::AtomicU64::new(0),
            db_baseline: Mutex::new(None),
        }
    }

    /// `db`'s mutation count less the backup's own writes. A write the
    /// backup is still making shows here before it is counted, which only
    /// ever makes the database look changed.
    fn foreign_generation(&self, db: &LocalDb) -> (u64, u64) {
        let own = self.own_writes.load(std::sync::atomic::Ordering::SeqCst);
        (db.instance(), db.mutation_generation().saturating_sub(own))
    }

    /// Record that a cairn.db pass just committed `db` as it now stands.
    pub(crate) fn mark_db_committed(&self, db: &LocalDb) {
        *self.db_baseline.lock().unwrap() = Some(self.foreign_generation(db));
    }

    /// Whether nothing but backup bookkeeping has written `db` since the
    /// last committed cairn.db pass in this process.
    pub(crate) fn db_unchanged(&self, db: &LocalDb) -> bool {
        *self.db_baseline.lock().unwrap() == Some(self.foreign_generation(db))
    }

    /// Whether passes may run: the kill switch as read when the scheduler
    /// started, or as the environment says now if it has not.
    pub fn allowed(&self) -> bool {
        self.allowed
            .get()
            .copied()
            .unwrap_or_else(kill_switch_allows)
    }

    pub(crate) fn cancel(&self) -> watch::Receiver<bool> {
        self.shutdown
            .get()
            .cloned()
            .unwrap_or_else(|| watch::channel(false).1)
    }
}

impl std::fmt::Debug for BackupService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupService")
            .field("allowed", &self.allowed.get())
            .finish()
    }
}

/// The backup's writes to the live database, each counted so a cairn.db
/// pass can tell the backup's own bookkeeping from a real change. Every
/// write to `backup_runs` and `backup_instance` goes through here.
pub(crate) mod records {
    use cairn_db::storage::backups::{self as rows, BackupStream, BackupTrigger, RunFinish};

    use super::now_ms;
    use crate::orchestrator::Orchestrator;

    fn counted<T>(
        orch: &Orchestrator,
        result: cairn_db::storage::DbResult<T>,
        writes: u64,
    ) -> Result<T, String> {
        let value = result.map_err(|error| error.to_string())?;
        orch.backups
            .own_writes
            .fetch_add(writes, std::sync::atomic::Ordering::SeqCst);
        Ok(value)
    }

    /// One insert-or-ignore write, then a read.
    pub async fn instance_id(orch: &Orchestrator) -> Result<String, String> {
        let result = rows::instance_id(&orch.db.local, now_ms()).await;
        counted(orch, result, 1).map_err(|error| format!("read the backup instance id: {error}"))
    }

    pub async fn start_run(
        orch: &Orchestrator,
        stream: BackupStream,
        subject: &str,
        trigger: BackupTrigger,
    ) -> Result<i64, String> {
        let result = rows::start_run(&orch.db.local, stream, subject, trigger, now_ms()).await;
        counted(orch, result, 1)
    }

    pub async fn finish_run(
        orch: &Orchestrator,
        id: i64,
        finish: &RunFinish,
    ) -> Result<(), String> {
        let result = rows::finish_run(&orch.db.local, id, finish, now_ms()).await;
        counted(orch, result, 1)
    }

    pub async fn interrupt_running(orch: &Orchestrator) -> Result<u64, String> {
        let result = rows::interrupt_running(&orch.db.local, now_ms()).await;
        counted(orch, result, 1)
    }

    pub async fn prune_runs(orch: &Orchestrator) -> Result<u64, String> {
        let result = rows::prune_runs(&orch.db.local, now_ms()).await;
        counted(orch, result, 1)
    }
}

pub(crate) fn backup_error(error: BackupError) -> String {
    error.to_string()
}

/// A snapshot under a listing prefix: its id, every key beneath it, and
/// whether its manifest is among them.
#[derive(Debug, Clone)]
pub(crate) struct ListedSnapshot {
    pub id: SnapshotId,
    pub keys: Vec<String>,
    pub committed: bool,
}

impl ListedSnapshot {
    pub fn manifest_key(&self) -> Option<&String> {
        self.keys
            .iter()
            .find(|key| key.ends_with(&format!("/{MANIFEST_NAME}")))
    }
}

/// Every snapshot directly under `prefix` (which ends in `/`), grouped by
/// the snapshot-id segment, oldest first. Keys whose segment is not a
/// snapshot id are ignored.
pub(crate) async fn list_snapshots(
    backend: &dyn BlobBackend,
    prefix: &str,
) -> Result<Vec<ListedSnapshot>, BackupError> {
    let mut grouped: BTreeMap<SnapshotId, Vec<String>> = BTreeMap::new();
    for entry in cairn_storage::backup::list_all(backend, prefix).await? {
        let Some(rest) = entry.key.strip_prefix(prefix) else {
            continue;
        };
        let Some((segment, _)) = rest.split_once('/') else {
            continue;
        };
        if let Ok(id) = SnapshotId::parse(segment) {
            grouped.entry(id).or_default().push(entry.key);
        }
    }
    Ok(grouped
        .into_iter()
        .map(|(id, keys)| {
            let committed = keys
                .iter()
                .any(|key| key.ends_with(&format!("/{MANIFEST_NAME}")));
            ListedSnapshot {
                id,
                keys,
                committed,
            }
        })
        .collect())
}

/// What [`apply_retention`] removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pruned {
    pub snapshots: Vec<SnapshotId>,
    pub orphans: Vec<SnapshotId>,
    /// The committed snapshots that remain, by verified manifest.
    pub kept: Vec<SnapshotId>,
}

impl Pruned {
    pub fn count(&self) -> i64 {
        (self.snapshots.len() + self.orphans.len()) as i64
    }
}

/// Delete what `policy` does not keep among `snapshots`: each pruned
/// snapshot's manifest first, so it stops existing before its objects go,
/// then the rest of its keys; then every orphan past the grace. Call only
/// from a pass that has just committed and read back its own manifest.
pub(crate) async fn apply_retention(
    backend: &dyn BlobBackend,
    snapshots: &[ListedSnapshot],
    policy: RetentionPolicy,
    now: DateTime<Utc>,
) -> Result<Pruned, BackupError> {
    // A manifest key is not yet a commit: only a manifest that parses as a
    // commit of its own snapshot counts, so a malformed or foreign one can
    // neither fill the retention floor nor be kept as a good snapshot.
    let mut checked = Vec::with_capacity(snapshots.len());
    for snapshot in snapshots {
        let committed = match snapshot.manifest_key() {
            Some(key) => backend
                .get_bytes(key)
                .await?
                .and_then(|bytes| cairn_storage::backup::manifest::committed_id(&bytes))
                .is_some_and(|id| id == snapshot.id),
            None => false,
        };
        checked.push(ListedSnapshot {
            committed,
            ..snapshot.clone()
        });
    }
    let snapshots = checked.as_slice();
    let candidates: Vec<Candidate> = snapshots
        .iter()
        .map(|snapshot| Candidate {
            id: snapshot.id.to_string(),
            created_at: snapshot.id.created_at(),
            committed: snapshot.committed,
        })
        .collect();
    let plan = retention::plan(&candidates, policy, now);
    let by_id: BTreeMap<String, &ListedSnapshot> = snapshots
        .iter()
        .map(|snapshot| (snapshot.id.to_string(), snapshot))
        .collect();
    let mut pruned = Pruned::default();
    for id in &plan.delete {
        let snapshot = by_id[id];
        if let Some(manifest) = snapshot.manifest_key() {
            backend.delete(manifest).await?;
        }
        for key in &snapshot.keys {
            if !key.ends_with(&format!("/{MANIFEST_NAME}")) {
                backend.delete(key).await?;
            }
        }
        pruned.snapshots.push(snapshot.id.clone());
    }
    for id in &plan.orphans {
        let snapshot = by_id[id];
        for key in &snapshot.keys {
            backend.delete(key).await?;
        }
        pruned.orphans.push(snapshot.id.clone());
    }
    pruned.kept = plan.keep.iter().map(|id| by_id[id].id.clone()).collect();
    Ok(pruned)
}

/// Remove `path` and everything beneath it, ignoring absence.
pub(crate) fn remove_tree(path: &Path) {
    match std::fs::remove_dir_all(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => log::warn!("backup: could not remove {}: {error}", path.display()),
    }
}

/// Wipe every pass's staging under `home`.
pub(crate) fn wipe_staging(home: &Path) {
    remove_tree(&home.join(STAGING_DIR));
}
