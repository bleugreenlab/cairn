//! Restores and verifies, run in the background because a restore moves
//! gigabytes and an invoke call should not be held for it.
//!
//! A restore refuses a target that is not empty, or that is, contains or
//! sits inside the live data directory, a live jj-store, or a project's
//! checkout. It lays a verified copy out in the target and never swaps
//! anything: its report ends with the steps to swap it in. A failed restore
//! removes what it wrote.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use cairn_db::storage::backups::BackupStream;
use cairn_storage::backup::id::SnapshotId;
use serde::Serialize;

use super::{job_for, now_ms, remove_tree, JobContext, DB_SUBJECT};
use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::StorageCause;
use cairn_common::authorization::{OperationRef, StorageUsePurpose};
use cairn_core_base::storage::RowExt;

#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    /// `quick_check` instead of `integrity_check` on a restored database.
    pub quick: bool,
    /// Give a restored database a new backup instance id.
    pub fork_instance: bool,
}

#[derive(Debug, Clone)]
pub struct RestoreRequest {
    pub stream: BackupStream,
    /// The project id or key, for the jj stream.
    pub project: Option<String>,
    pub snapshot: String,
    pub into: PathBuf,
    pub options: RestoreOptions,
    /// The instance whose snapshot this is, when it is not this runner's
    /// own: a lost database's, found with `cairn storage backup instances`.
    pub instance: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RestoreKind {
    Restore,
    Verify,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RestoreState {
    Running,
    Ok,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreStatus {
    pub id: String,
    pub kind: RestoreKind,
    pub stream: &'static str,
    pub subject: String,
    pub snapshot_id: String,
    pub into: Option<String>,
    pub state: RestoreState,
    pub report: Option<String>,
    pub error: Option<String>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
}

fn lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

/// `path` with its longest existing ancestor resolved through symlinks.
fn resolved(path: &Path) -> PathBuf {
    let path = lexical(path);
    let mut existing = path.as_path();
    let mut rest = Vec::new();
    loop {
        if let Ok(real) = existing.canonicalize() {
            let mut out = real;
            for part in rest.iter().rev() {
                out.push(part);
            }
            return out;
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_os_string());
                existing = parent;
            }
            _ => return path,
        }
    }
}

fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// Why `into` may not take a restore, if it may not: not absolute, not
/// empty, or overlapping a live path.
pub(crate) fn refusal(into: &Path, live: &[PathBuf]) -> Option<String> {
    if !into.is_absolute() {
        return Some(format!("{} is not an absolute path", into.display()));
    }
    let target = resolved(into);
    for live in live {
        let live = resolved(live);
        if overlaps(&target, &live) {
            return Some(format!(
                "{} overlaps {}, which Cairn is using; restore somewhere else",
                into.display(),
                live.display()
            ));
        }
    }
    let occupied = std::fs::read_dir(into).is_ok_and(|mut entries| entries.next().is_some());
    occupied.then(|| {
        format!(
            "{} is not empty; a restore needs an empty or new directory",
            into.display()
        )
    })
}

/// The paths a restore must stay clear of: the database's directory, the
/// jj-stores, and every project checkout.
async fn live_paths(orch: &Orchestrator) -> Vec<PathBuf> {
    let mut live = vec![orch.config_dir.join("jj-stores")];
    if let Some(dir) = orch.db.local.path().parent() {
        live.push(dir.to_path_buf());
    }
    if let Ok(repos) = orch
        .db
        .local
        .query_all(
            "SELECT repo_path FROM projects WHERE repo_path != ''",
            (),
            |row| row.text(0),
        )
        .await
    {
        live.extend(repos.into_iter().map(PathBuf::from));
    }
    live
}

/// The project id `project` names: a local project's key or id resolved to
/// its id, or, for a project this runner has no row for (one being
/// recovered), the id as given.
pub(crate) async fn project_id(orch: &Orchestrator, project: &str) -> String {
    orch.db
        .local
        .query_opt(
            "SELECT id FROM projects WHERE id = ?1 OR key = ?1",
            (project.to_string(),),
            |row| row.text(0),
        )
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| project.to_string())
}

/// The jj subject a request names.
async fn jj_subject(orch: &Orchestrator, project: Option<&str>) -> Result<String, String> {
    let project = project.ok_or("the jj stream needs --project")?;
    if project.is_empty()
        || !project
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        || project.starts_with('.')
    {
        return Err(format!("invalid project {project:?}"));
    }
    Ok(project_id(orch, project).await)
}

pub(crate) async fn subject_for(
    orch: &Orchestrator,
    stream: BackupStream,
    project: Option<&str>,
) -> Result<String, String> {
    match stream {
        BackupStream::Db => Ok(DB_SUBJECT.into()),
        BackupStream::Jj => jj_subject(orch, project).await,
        BackupStream::Secrets => Err("the secrets stream has no restore here yet".into()),
    }
}

fn record(orch: &Orchestrator, status: RestoreStatus) {
    orch.backups
        .restores
        .lock()
        .unwrap()
        .insert(status.id.clone(), status);
}

fn settle(orch: &Orchestrator, id: &str, outcome: Result<String, String>) {
    if let Some(status) = orch.backups.restores.lock().unwrap().get_mut(id) {
        status.finished_at = Some(now_ms());
        match outcome {
            Ok(report) => {
                status.state = RestoreState::Ok;
                status.report = Some(report);
            }
            Err(error) => {
                status.state = RestoreState::Failed;
                status.error = Some(error);
            }
        }
    }
}

/// A private directory beside `into`, on its volume, for one restore to
/// work in until it publishes.
fn claim_work_dir(into: &Path) -> Result<PathBuf, String> {
    let parent = into
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", into.display()))?;
    let name = into
        .file_name()
        .ok_or_else(|| format!("{} has no name", into.display()))?
        .to_string_lossy()
        .into_owned();
    std::fs::create_dir_all(parent)
        .map_err(|error| format!("create {}: {error}", parent.display()))?;
    let work = parent.join(format!(".{name}.cairn-restore-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&work).map_err(|error| format!("create {}: {error}", work.display()))?;
    Ok(work)
}

/// Move a finished restore into place in one rename, which fails, publishing
/// nothing, unless `into` is absent or still an empty directory.
fn publish(work: &Path, into: &Path) -> Result<(), String> {
    // Elsewhere a rename never replaces a directory, empty or not.
    #[cfg(not(unix))]
    let _ = std::fs::remove_dir(into);
    std::fs::rename(work, into).map_err(|error| {
        format!(
            "{} was filled while the restore ran ({error}); nothing was published there",
            into.display()
        )
    })
}

/// The context one restore or verify reads through: a single `purpose` act
/// caused by `cause`, naming the operation `id`.
async fn context(
    orch: &Orchestrator,
    instance: Option<String>,
    purpose: StorageUsePurpose,
    cause: StorageCause,
    id: &str,
) -> Result<Arc<JobContext>, String> {
    let (kind, uuid) = id.split_once('-').unwrap_or(("operation", id));
    super::read_context(
        orch,
        instance,
        purpose,
        cause.with_operation(OperationRef::new(kind, uuid)),
    )
    .await
}

impl Orchestrator {
    /// The restores and verifies this process has run, newest first.
    pub fn backup_restores(&self) -> Vec<RestoreStatus> {
        let mut all: Vec<RestoreStatus> = self
            .backups
            .restores
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        all.sort_by_key(|status| std::cmp::Reverse(status.started_at));
        all
    }

    pub fn backup_restore(&self, id: &str) -> Option<RestoreStatus> {
        self.backups.restores.lock().unwrap().get(id).cloned()
    }

    /// Check the request, then restore in the background. Returns its id.
    /// The restore is one act caused by `cause`, the verified invoker.
    pub async fn start_backup_restore(
        &self,
        request: RestoreRequest,
        cause: StorageCause,
    ) -> Result<String, String> {
        let id = format!("restore-{}", uuid::Uuid::new_v4());
        let ctx = context(
            self,
            request.instance.clone(),
            StorageUsePurpose::Restore,
            cause,
            &id,
        )
        .await?;
        self.start_restore_as(ctx, request, id).await
    }

    #[cfg(test)]
    pub(crate) async fn start_restore_with(
        &self,
        ctx: Arc<JobContext>,
        request: RestoreRequest,
    ) -> Result<String, String> {
        let id = format!("restore-{}", uuid::Uuid::new_v4());
        self.start_restore_as(ctx, request, id).await
    }

    async fn start_restore_as(
        &self,
        ctx: Arc<JobContext>,
        request: RestoreRequest,
        id: String,
    ) -> Result<String, String> {
        let snapshot = SnapshotId::parse(&request.snapshot)?;
        let subject = subject_for(self, request.stream, request.project.as_deref()).await?;
        let job = job_for(request.stream).ok_or("no job for that stream")?;
        if let Some(refused) = refusal(&request.into, &live_paths(self).await) {
            return Err(refused);
        }
        record(
            self,
            RestoreStatus {
                id: id.clone(),
                kind: RestoreKind::Restore,
                stream: request.stream.as_str(),
                subject: subject.clone(),
                snapshot_id: snapshot.to_string(),
                into: Some(request.into.display().to_string()),
                state: RestoreState::Running,
                report: None,
                error: None,
                started_at: now_ms(),
                finished_at: None,
            },
        );
        let orch = self.clone();
        let task_id = id.clone();
        cairn_common::task::spawn(async move {
            let into = request.into.clone();
            // The restore works in a directory of its own and publishes it
            // whole; a failure removes only that directory, never anything
            // another restore or process put at the target.
            let outcome = match claim_work_dir(&into) {
                Ok(work) => {
                    let restored = job
                        .restore(&ctx, &subject, &snapshot, &work, &into, &request.options)
                        .await
                        .and_then(|report| publish(&work, &into).map(|()| report));
                    if restored.is_err() {
                        remove_tree(&work);
                    }
                    restored
                }
                Err(error) => Err(error),
            };
            ctx.finish().await;
            settle(&orch, &task_id, outcome);
        });
        Ok(id)
    }

    /// Download a snapshot and check every hash in the background, keeping
    /// nothing. Returns its id. The verify is one act caused by `cause`, the
    /// verified invoker.
    pub async fn start_backup_verify(
        &self,
        stream: BackupStream,
        project: Option<String>,
        snapshot: String,
        instance: Option<String>,
        cause: StorageCause,
    ) -> Result<String, String> {
        let id = format!("verify-{}", uuid::Uuid::new_v4());
        let ctx = context(self, instance, StorageUsePurpose::Verify, cause, &id).await?;
        self.start_verify_as(ctx, stream, project, snapshot, id)
            .await
    }

    async fn start_verify_as(
        &self,
        ctx: Arc<JobContext>,
        stream: BackupStream,
        project: Option<String>,
        snapshot: String,
        id: String,
    ) -> Result<String, String> {
        let snapshot = SnapshotId::parse(&snapshot)?;
        let subject = subject_for(self, stream, project.as_deref()).await?;
        let job = job_for(stream).ok_or("no job for that stream")?;
        record(
            self,
            RestoreStatus {
                id: id.clone(),
                kind: RestoreKind::Verify,
                stream: stream.as_str(),
                subject: subject.clone(),
                snapshot_id: snapshot.to_string(),
                into: None,
                state: RestoreState::Running,
                report: None,
                error: None,
                started_at: now_ms(),
                finished_at: None,
            },
        );
        let orch = self.clone();
        let task_id = id.clone();
        cairn_common::task::spawn(async move {
            let outcome = job.verify(&ctx, &subject, &snapshot).await;
            ctx.finish().await;
            settle(&orch, &task_id, outcome);
        });
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_refuses_live_paths_and_non_empty_targets() {
        let temp = tempfile::tempdir().unwrap();
        let live_db = temp.path().join("home");
        let stores = live_db.join("jj-stores");
        let repo = temp.path().join("repo");
        for dir in [&stores, &repo] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let live = vec![live_db.clone(), stores.clone(), repo.clone()];
        assert!(refusal(Path::new("relative/dir"), &live).is_some());
        for bad in [
            live_db.clone(),
            live_db.join("restore"),
            stores.join("x"),
            repo.join(".git"),
            temp.path().to_path_buf(),
            repo.join("..").join("repo").join("sub"),
        ] {
            assert!(refusal(&bad, &live).is_some(), "{}", bad.display());
        }
        let full = temp.path().join("full");
        std::fs::create_dir_all(&full).unwrap();
        std::fs::write(full.join("x"), b"x").unwrap();
        assert!(refusal(&full, &live).unwrap().contains("not empty"));
        let fresh = temp.path().join("fresh").join("restore");
        assert_eq!(refusal(&fresh, &live), None);
        let empty = temp.path().join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        assert_eq!(refusal(&empty, &live), None);
    }
}
