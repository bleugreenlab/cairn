pub mod db_job;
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
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use cairn_config::storage::{BackupDestination, BackupSettings};
use cairn_db::storage::backups::{BackupRun, BackupStream, RunFinish};
use cairn_storage::backend::BlobBackend;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{ArchiveLocation, MANIFEST_NAME};
use cairn_storage::backup::retention::{self, Candidate, RetentionPolicy};
use cairn_storage::backup::BackupError;
use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::watch;

use cairn_common::authorization::StorageUsePurpose;
use cairn_core::backup_coordination::opening::{OpenedDestination, SignedContext};
use cairn_core::backup_coordination::KILL_SWITCH_ENV;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::broker::slot::storage_use::StorageCause;
use cairn_core_base::backup::{archive_location, destination, in_force, now_ms, DB_SUBJECT};
use cairn_core_base::storage::LocalDb;

pub use cairn_db::storage::backups::BackupStream as BackupStreamName;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use restore::start_restore_with;
pub use restore::{start_restore, start_verify, RestoreOptions, RestoreRequest};
pub use scheduler::{trigger_manual, ManualRequest};
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use secrets_payload::testing as secrets_payload_testing;
pub use summary::{
    readable_target, summary, BackupSummary, DestinationSummary, RunSummary, SubjectSummary,
};

pub use cairn_common::installation_move::STAGING_DIR;
pub const STATE_DIR: &str = "backup-state";

pub fn kill_switch_refusal() -> String {
    format!(
        "Backups are switched off by {KILL_SWITCH_ENV} in the runner's environment; unset it \
         (or set it to on) and restart Cairn to run one."
    )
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
        let opened = OpenedDestination::open(orch, destination, others, purpose, cause).await?;
        let mut ctx = Self::with_backend(orch, opened.backend, destination, cancel).await?;
        ctx.signed = opened.signed;
        Ok(ctx)
    }

    pub fn for_operation(&self, purpose: StorageUsePurpose, cause: StorageCause) -> Option<Self> {
        Some(self.signed_by(self.signed.as_ref()?.for_operation(purpose, cause)))
    }

    fn signed_by(&self, signed: SignedContext) -> Self {
        Self {
            orch: self.orch.clone(),
            db: self.db.clone(),
            backend: Arc::new(signed.s3.clone()),
            prefix: self.prefix.clone(),
            instance_id: self.instance_id.clone(),
            source_instance: self.source_instance.clone(),
            destination: self.destination.clone(),
            settings: self.settings.clone(),
            archive: self.archive.clone(),
            cancel: self.cancel.clone(),
            home: self.home.clone(),
            signed: Some(signed),
        }
    }

    #[doc(hidden)]
    pub fn for_pass(&self, id: i64) -> Option<Arc<Self>> {
        let signed = self.signed.as_ref()?.for_pass(id);
        Some(Arc::new(self.signed_by(signed)))
    }

    pub fn cause(&self) -> Option<&StorageCause> {
        self.signed.as_ref().map(|signed| &signed.cause)
    }

    pub async fn finish(&self) {
        if let Some(signed) = &self.signed {
            signed.finish().await;
        }
    }

    pub async fn with_backend(
        orch: &Orchestrator,
        backend: Arc<dyn BlobBackend>,
        destination: &BackupDestination,
        cancel: watch::Receiver<bool>,
    ) -> Result<Self, String> {
        let db = orch.db.local.clone();
        let archive = archive_location(destination)?;
        let prefix = archive.prefix.clone().unwrap_or_default();
        let instance_id = orch.backups.instance_id(&db).await?;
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
    let in_force = in_force(&orch.db, &orch.config_dir)?;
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

pub(crate) mod records {
    use cairn_db::storage::backups::{self as rows, BackupStream, BackupTrigger, RunFinish};

    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core_base::backup::now_ms;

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
        orch.backups.counted(result, 1)
    }

    pub async fn finish_run(
        orch: &Orchestrator,
        id: i64,
        finish: &RunFinish,
    ) -> Result<(), String> {
        let result = rows::finish_run(&orch.db.local, id, finish, now_ms()).await;
        orch.backups.counted(result, 1)
    }

    pub async fn interrupt_running(orch: &Orchestrator) -> Result<u64, String> {
        let result = rows::interrupt_running(&orch.db.local, now_ms()).await;
        orch.backups.counted(result, 1)
    }

    pub async fn prune_runs(orch: &Orchestrator) -> Result<u64, String> {
        let result = rows::prune_runs(&orch.db.local, now_ms()).await;
        orch.backups.counted(result, 1)
    }
}

pub(crate) async fn room_for(ctx: &JobContext, bytes: u64) -> Result<(), String> {
    let Some(path) = destination::folder(&ctx.destination) else {
        return Ok(());
    };
    let needed = bytes.saturating_add(ctx.settings.min_free_bytes);
    let at = PathBuf::from(path);
    let space = destination::off_the_runtime(path, Some(&ctx.destination.label), move || {
        cairn_common::volume::space(&at).map_err(|error| error.to_string())
    })
    .await?;
    if space.free_bytes >= needed {
        return Ok(());
    }
    Err(format!(
        "{} bytes free on {}'s volume where this pass needs {needed} ({bytes} to write, plus \
         minFreeBytes)",
        space.free_bytes, ctx.destination.label
    ))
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
