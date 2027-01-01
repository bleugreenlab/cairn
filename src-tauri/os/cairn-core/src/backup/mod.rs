pub mod compact_helper;
pub mod db_job;
pub mod destination;
#[doc(hidden)]
pub mod freshness;
pub mod jj_job;
pub mod migrate;
mod restore;
#[doc(hidden)]
pub mod scheduler;
mod secrets_job;
mod secrets_payload;
mod summary;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use cairn_config::storage::{BackupDestination, BackupSettings, DestinationTarget};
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

pub use cairn_db::storage::backups::BackupStream as BackupStreamName;
pub use restore::{RestoreKind, RestoreOptions, RestoreRequest, RestoreState, RestoreStatus};
pub use scheduler::{trigger_manual, ManualRequest};
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use secrets_payload::testing as secrets_payload_testing;
pub use summary::{
    readable_target, summary, BackupSummary, DestinationSummary, RunSummary, SubjectSummary,
};

pub const KILL_SWITCH_ENV: &str = "CAIRN_STORAGE_BACKUP";
pub const DB_SUBJECT: &str = "cairn.db";
pub use cairn_common::installation_move::STAGING_DIR;
pub const STATE_DIR: &str = "backup-state";

pub fn kill_switch_allows() -> bool {
    cairn_core_base::archival::switch_enabled(std::env::var(KILL_SWITCH_ENV).ok().as_deref())
}

pub fn kill_switch_refusal() -> String {
    format!(
        "Backups are switched off by {KILL_SWITCH_ENV} in the runner's environment; unset it \
         (or set it to on) and restart Cairn to run one."
    )
}

#[doc(hidden)]
pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Subject {
    pub id: String,
    pub label: String,
}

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

pub struct JobContext {
    pub orch: Orchestrator,
    pub db: Arc<LocalDb>,
    pub backend: Arc<dyn BlobBackend>,
    pub prefix: String,
    pub instance_id: String,
    pub source_instance: String,
    pub destination: BackupDestination,
    pub settings: BackupSettings,
    pub archive: ArchiveLocation,
    pub cancel: watch::Receiver<bool>,
    pub home: PathBuf,
    pub signed: Option<SignedContext>,
}

#[derive(Clone)]
pub struct SignedContext {
    pub s3: cairn_storage::s3::S3Backend,
    pub binding: Arc<crate::security::broker::slot::SlotS3Binding>,
    pub session: Arc<StorageUse>,
    pub cause: StorageCause,
}

#[derive(Clone)]
pub struct SnapshotSource {
    pub backend: Arc<dyn BlobBackend>,
    pub prefix: String,
    pub instance_id: String,
}

impl JobContext {
    pub fn source(&self) -> SnapshotSource {
        SnapshotSource {
            backend: self.backend.clone(),
            prefix: self.prefix.clone(),
            instance_id: self.source_instance.clone(),
        }
    }

    pub async fn for_destination(
        orch: &Orchestrator,
        destination: &BackupDestination,
        others: &[BackupDestination],
        cancel: watch::Receiver<bool>,
        purpose: StorageUsePurpose,
        cause: StorageCause,
    ) -> Result<Self, String> {
        match &destination.target {
            DestinationTarget::S3(location) => {
                let signed = crate::object_storage::location_backend(
                    orch.db.local.clone(),
                    location,
                    purpose,
                    cause.clone(),
                )
                .await?;
                let mut ctx =
                    Self::with_backend(orch, Arc::new(signed.backend.clone()), destination, cancel)
                        .await?;
                ctx.signed = Some(SignedContext {
                    s3: signed.backend,
                    binding: signed.binding,
                    session: signed.session,
                    cause,
                });
                Ok(ctx)
            }
            DestinationTarget::Directory { .. } => {
                let access = if purpose == StorageUsePurpose::BackupPass {
                    destination::Access::Write
                } else {
                    destination::Access::Read
                };
                let root = destination::destination_root(orch, destination, others, access).await?;
                let backend = Arc::new(cairn_storage::file::FileBackend::confined(root));
                Self::with_backend(orch, backend, destination, cancel).await
            }
        }
    }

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
            destination: self.destination.clone(),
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

    #[doc(hidden)]
    pub fn for_pass(&self, id: i64) -> Option<Arc<Self>> {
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

    pub fn cause(&self) -> Option<&StorageCause> {
        self.signed.as_ref().map(|signed| &signed.cause)
    }

    pub async fn finish(&self) {
        if let Some(signed) = &self.signed {
            signed.session.finish().await;
        }
    }

    pub async fn with_backend(
        orch: &Orchestrator,
        backend: Arc<dyn BlobBackend>,
        destination: &BackupDestination,
        cancel: watch::Receiver<bool>,
    ) -> Result<Self, String> {
        let db = orch.db.local.clone();
        let (archive, prefix) = match &destination.target {
            DestinationTarget::S3(location) => {
                let (bucket, prefix) =
                    cairn_core_base::object_storage::location_bucket_prefix(location)?;
                (
                    ArchiveLocation {
                        backend: "s3".into(),
                        bucket: Some(bucket),
                        prefix: Some(prefix.clone()),
                    },
                    prefix,
                )
            }
            DestinationTarget::Directory { path } => (
                ArchiveLocation {
                    backend: "directory".into(),
                    bucket: Some(path.clone()),
                    prefix: Some(String::new()),
                },
                String::new(),
            ),
        };
        let instance_id = records::instance_id(orch).await?;
        Ok(Self {
            orch: orch.clone(),
            db,
            backend,
            prefix,
            source_instance: instance_id.clone(),
            instance_id,
            destination: destination.clone(),
            settings: destination.schedule.clone(),
            archive,
            cancel,
            home: orch.config_dir.clone(),
            signed: None,
        })
    }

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
        self.home.join(STATE_DIR).join(&self.destination.id)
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

#[async_trait]
pub trait BackupJob: Send + Sync {
    fn stream(&self) -> BackupStream;
    fn interval(&self, settings: &BackupSettings) -> Duration;
    async fn subjects(&self, ctx: &JobContext) -> Result<Vec<Subject>, String>;
    async fn run(
        &self,
        ctx: &JobContext,
        subject: &Subject,
        last_ok: Option<&BackupRun>,
    ) -> RunFinish;
    async fn list(&self, ctx: &JobContext, subject: &str) -> Result<Vec<SnapshotSummary>, String>;
    fn validate_snapshot(&self, _ctx: &JobContext, snapshot: &str) -> Result<(), String> {
        SnapshotId::parse(snapshot).map(|_| ())
    }
    async fn verify(
        &self,
        ctx: &JobContext,
        subject: &str,
        snapshot: &str,
    ) -> Result<String, String>;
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

#[doc(hidden)]
pub struct InForce {
    pub destinations: Vec<BackupDestination>,
}

#[doc(hidden)]
pub fn in_force(orch: &Orchestrator) -> Result<InForce, String> {
    let booted = orch.db.booted_storage().clone()?.backend;
    let saved = cairn_config::storage::load_storage_settings(&orch.config_dir)?;
    Ok(InForce {
        destinations: saved.destinations(&booted),
    })
}

impl InForce {
    pub fn resolve(&self, id: Option<&str>) -> Result<&BackupDestination, String> {
        match id {
            Some(id) => self
                .destinations
                .iter()
                .find(|destination| destination.id == id)
                .ok_or_else(|| format!("No backup destination has the id {id}")),
            None => match self.destinations.as_slice() {
                [only] => Ok(only),
                [] => Err(
                    "No backup destination is configured: add one in Settings → Storage, or \
                     set storage.backend.kind s3."
                        .into(),
                ),
                many => Err(format!(
                    "Name a destination: {}",
                    many.iter()
                        .map(|destination| destination.id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
            },
        }
    }
}

pub fn parse_stream(name: &str) -> Result<BackupStream, String> {
    BackupStream::parse(name)
        .ok_or_else(|| format!("unknown backup stream {name:?}: use db, jj, or secrets"))
}

pub(crate) async fn read_context(
    orch: &Orchestrator,
    destination: Option<&str>,
    instance: Option<String>,
    purpose: StorageUsePurpose,
    cause: StorageCause,
) -> Result<Arc<JobContext>, String> {
    let in_force = in_force(orch)?;
    let chosen = in_force.resolve(destination)?;
    JobContext::for_destination(
        orch,
        chosen,
        &in_force.destinations,
        orch.backups.cancel(),
        purpose,
        cause,
    )
    .await?
    .reading_from(instance)
    .map(Arc::new)
}

#[derive(Debug, Serialize)]
pub struct BackupList {
    pub snapshots: Vec<SnapshotSummary>,
    pub warnings: Vec<String>,
}

#[cfg(test)]
pub(crate) async fn authorize_secrets_mutation_for_test(ctx: &JobContext) -> anyhow::Result<()> {
    secrets_job::authorize_mutation(ctx, 0).await
}

pub async fn list(
    orch: &Orchestrator,
    destination: Option<&str>,
    stream: Option<BackupStream>,
    project: Option<String>,
    instance: Option<String>,
    cause: StorageCause,
) -> Result<BackupList, String> {
    let ctx = read_context(
        orch,
        destination,
        instance,
        StorageUsePurpose::Catalog,
        cause,
    )
    .await?;
    let listed = list_with(&ctx, stream, project).await;
    ctx.finish().await;
    listed
}

#[doc(hidden)]
pub async fn list_with(
    ctx: &JobContext,
    stream: Option<BackupStream>,
    project: Option<String>,
) -> Result<BackupList, String> {
    if stream == Some(BackupStream::Secrets) && project.is_some() {
        return Err("Sealed secret store backups do not belong to a project.".into());
    }
    let mut snapshots = Vec::new();
    let mut warnings = Vec::new();
    if stream.is_none_or(|stream| stream == BackupStream::Db) {
        snapshots.extend(db_job::DbJob.list(ctx, DB_SUBJECT).await?);
    }
    if stream.is_none_or(|stream| stream == BackupStream::Jj) {
        let found = discover_with(ctx, false).await.map_err(backup_error)?;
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
            snapshots.extend(jj_job::JjJob.list(ctx, &project).await?);
        }
    }
    if project.is_none() && stream.is_none_or(|stream| stream == BackupStream::Secrets) {
        match secrets_job::SecretsJob
            .list(ctx, secrets_job::SUBJECT_ID)
            .await
        {
            Ok(sealed) => snapshots.extend(sealed),
            Err(error) if stream.is_some() => return Err(error),
            Err(error) => warnings.push(format!(
                "Could not list sealed secret store backups: {error}"
            )),
        }
    }
    Ok(BackupList {
        snapshots,
        warnings,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceSummary {
    pub instance_id: String,
    pub this_runner: bool,
    pub db_snapshots: u64,
    pub newest_db_snapshot: Option<String>,
    pub jj_projects: Vec<String>,
}

#[doc(hidden)]
pub async fn discover(ctx: &JobContext) -> Result<Vec<InstanceSummary>, BackupError> {
    discover_with(ctx, true).await
}

async fn discover_with(
    ctx: &JobContext,
    include_secrets: bool,
) -> Result<Vec<InstanceSummary>, BackupError> {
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
    if include_secrets {
        let secrets_root = format!("{}backups/secrets/", ctx.prefix);
        for key in cairn_storage::backup::list_all(ctx.backend.as_ref(), &secrets_root).await? {
            if let Some((instance, "index.json")) = key
                .key
                .strip_prefix(&secrets_root)
                .and_then(|rest| rest.split_once('/'))
            {
                if cairn_common::secret_store_backup_index::index_key(instance).is_ok() {
                    entry(&mut found, instance, &ctx.instance_id);
                }
            }
        }
    }
    Ok(found.into_values().collect())
}

pub async fn instances(
    orch: &Orchestrator,
    destination: Option<&str>,
    cause: StorageCause,
) -> Result<Vec<InstanceSummary>, String> {
    let ctx = read_context(orch, destination, None, StorageUsePurpose::Catalog, cause).await?;
    let found = discover(&ctx).await.map_err(backup_error);
    ctx.finish().await;
    found
}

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

pub fn jobs() -> Vec<Arc<dyn BackupJob>> {
    vec![
        Arc::new(db_job::DbJob),
        Arc::new(jj_job::JjJob),
        Arc::new(secrets_job::SecretsJob),
    ]
}

pub fn job_for(stream: BackupStream) -> Option<Arc<dyn BackupJob>> {
    jobs().into_iter().find(|job| job.stream() == stream)
}

pub struct BackupService {
    destination_permits: Mutex<BTreeMap<String, Arc<tokio::sync::Semaphore>>>,
    capture: tokio::sync::Semaphore,
    secrets_nudge: tokio::sync::Notify,
    secrets_holds: Arc<scheduler::SecretsHolds>,
    pub allowed: OnceLock<bool>,
    shutdown: OnceLock<watch::Receiver<bool>>,
    restores: Mutex<BTreeMap<String, RestoreStatus>>,
    own_writes: std::sync::atomic::AtomicU64,
    db_baseline: Mutex<BTreeMap<String, (u64, u64)>>,
    pub move_exports: crate::installation_move::export::MoveExports,
}

impl Default for BackupService {
    fn default() -> Self {
        Self::new()
    }
}

impl BackupService {
    pub fn new() -> Self {
        Self {
            destination_permits: Mutex::new(BTreeMap::new()),
            capture: tokio::sync::Semaphore::new(1),
            secrets_nudge: tokio::sync::Notify::new(),
            secrets_holds: Arc::default(),
            allowed: OnceLock::new(),
            shutdown: OnceLock::new(),
            restores: Mutex::new(BTreeMap::new()),
            own_writes: std::sync::atomic::AtomicU64::new(0),
            db_baseline: Mutex::new(BTreeMap::new()),
            move_exports: Default::default(),
        }
    }

    pub(crate) fn nudge_secrets(&self) {
        self.secrets_nudge.notify_one();
    }

    #[doc(hidden)]
    pub fn destination_permit(&self, id: &str) -> Arc<tokio::sync::Semaphore> {
        self.destination_permits
            .lock()
            .unwrap()
            .entry(id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1)))
            .clone()
    }

    pub(crate) async fn capture_permit(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.capture
            .acquire()
            .await
            .expect("the capture permit is never closed")
    }

    fn foreign_generation(&self, db: &LocalDb) -> (u64, u64) {
        let own = self.own_writes.load(std::sync::atomic::Ordering::SeqCst);
        (db.instance(), db.mutation_generation().saturating_sub(own))
    }

    #[doc(hidden)]
    pub fn mark_db_committed(&self, destination: &str, db: &LocalDb) {
        let generation = self.foreign_generation(db);
        self.db_baseline
            .lock()
            .unwrap()
            .insert(destination.to_string(), generation);
    }

    #[doc(hidden)]
    pub fn db_unchanged(&self, destination: &str, db: &LocalDb) -> bool {
        self.db_baseline.lock().unwrap().get(destination).copied()
            == Some(self.foreign_generation(db))
    }

    pub fn allowed(&self) -> bool {
        self.allowed
            .get()
            .copied()
            .unwrap_or_else(kill_switch_allows)
    }

    #[doc(hidden)]
    pub fn cancel(&self) -> watch::Receiver<bool> {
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

    pub async fn instance_id(orch: &Orchestrator) -> Result<String, String> {
        let result = rows::instance_id(&orch.db.local, now_ms()).await;
        counted(orch, result, 1).map_err(|error| format!("read the backup instance id: {error}"))
    }

    pub async fn start_run(
        orch: &Orchestrator,
        destination: &str,
        stream: BackupStream,
        subject: &str,
        trigger: BackupTrigger,
    ) -> Result<i64, String> {
        let result = rows::start_run(
            &orch.db.local,
            destination,
            stream,
            subject,
            trigger,
            now_ms(),
        )
        .await;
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

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ListedSnapshot {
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

#[doc(hidden)]
pub async fn list_snapshots(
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct Pruned {
    pub snapshots: Vec<SnapshotId>,
    pub orphans: Vec<SnapshotId>,
    pub kept: Vec<SnapshotId>,
}

impl Pruned {
    pub fn count(&self) -> i64 {
        (self.snapshots.len() + self.orphans.len()) as i64
    }
}

pub(crate) async fn apply_retention(
    backend: &dyn BlobBackend,
    snapshots: &[ListedSnapshot],
    policy: RetentionPolicy,
    now: DateTime<Utc>,
    pinned: Option<&SnapshotId>,
) -> Result<Pruned, BackupError> {
    let mut candidates = Vec::with_capacity(snapshots.len());
    for snapshot in snapshots {
        let committed_at = match snapshot.manifest_key() {
            Some(key) => backend
                .get_bytes(key)
                .await?
                .and_then(|bytes| cairn_storage::backup::manifest::committed_snapshot(&bytes))
                .filter(|(id, _)| *id == snapshot.id)
                .map(|(_, at)| at),
            None => None,
        };
        candidates.push(Candidate {
            id: snapshot.id.to_string(),
            created_at: committed_at.unwrap_or_else(|| snapshot.id.created_at()),
            committed: committed_at.is_some(),
        });
    }
    if let Some(pinned) = pinned {
        if !candidates
            .iter()
            .any(|candidate| candidate.committed && candidate.id == pinned.as_str())
        {
            return Err(BackupError::Integrity(format!(
                "newly committed snapshot {pinned} is not visible to retention"
            )));
        }
    }
    let plan = retention::plan(&candidates, policy, now, pinned.map(SnapshotId::as_str));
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn apply_retention_for_test(
    backend: &dyn BlobBackend,
    snapshots: &[ListedSnapshot],
    policy: RetentionPolicy,
    now: DateTime<Utc>,
    pinned: Option<&SnapshotId>,
) -> Result<Pruned, BackupError> {
    apply_retention(backend, snapshots, policy, now, pinned).await
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn restore_refusal_for_test(into: &Path, live: &[PathBuf]) -> Option<String> {
    restore::refusal(into, live)
}

pub(crate) fn remove_tree(path: &Path) {
    match std::fs::remove_dir_all(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => log::warn!("backup: could not remove {}: {error}", path.display()),
    }
}

pub(crate) fn wipe_staging(home: &Path) {
    remove_tree(&home.join(STAGING_DIR));
}

pub(crate) fn wipe_shared_state(home: &Path) {
    remove_tree(&home.join(STATE_DIR).join("jj"));
}
