use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use cairn_common::home_entries::{LIVE_ENTRIES, PROVIDER_HOMES};
use cairn_common::home_retention::{self, HomeRule, HOME_RETENTION};
use cairn_config::settings::{get_settings_path, read_archive_strict};
use cairn_config::storage::{load_storage_settings, StorageBackendSettings};
use cairn_core_base::archival::progress;
use cairn_core_base::storage::content_store::ARCHIVE_MARKER;
use cairn_core_base::storage::{LocalDb, RowExt};
use serde::Serialize;

use super::super::jj_job::StoreLayout;
use super::{blobs, checkout, home_objects};
use cairn_buckets::BucketBlobStore;

#[derive(Debug, Clone, Default)]
pub struct PreflightRequest {
    pub leave_behind: BTreeSet<String>,
    pub archive_path_chosen: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Severity {
    Blocker,
    Warning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum FindingCode {
    StoreUnavailable,
    LeftBehind,
    IncompleteHistory,
    RemoteCredential,
    CredentialInHistory,
    LocalRemote,
    UncommittedFiles,
    NotInSnapshot,
    FencedRecovery,
    HeldPublications,
    NodeScratch,
    LibraryTrust,
    StorageSettings,
    LocalOnlyArchive,
    LocalOnlyBucketBlobs,
    ArchiveOffline,
    CustomArchivePath,
    HostPath,
    HomeEntryStays,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Finding {
    pub severity: Severity,
    pub code: FindingCode,
    pub project: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", tag = "state")]
pub enum StoreHealth {
    Healthy,
    Missing,
    Broken { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectAudit {
    pub id: String,
    pub key: String,
    pub repo_path: String,
    pub hidden: bool,
    pub workspace: bool,
    pub store_path: String,
    pub store: StoreHealth,
    pub carried: bool,
    #[serde(skip)]
    pub(super) git_config: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreflightReport {
    pub storage_backend: String,
    pub archive_root: PathBuf,
    pub projects: Vec<ProjectAudit>,
    pub findings: Vec<Finding>,
}

impl PreflightReport {
    pub fn blockers(&self) -> impl Iterator<Item = &Finding> {
        self.findings
            .iter()
            .filter(|finding| finding.severity == Severity::Blocker)
    }
}

#[derive(Default)]
struct Findings(Vec<Finding>);

impl Findings {
    fn add(
        &mut self,
        severity: Severity,
        code: FindingCode,
        project: Option<&str>,
        detail: impl Into<String>,
    ) {
        self.0.push(Finding {
            severity,
            code,
            project: project.map(str::to_string),
            detail: detail.into(),
        });
    }

    fn block(&mut self, code: FindingCode, project: Option<&str>, detail: impl Into<String>) {
        self.add(Severity::Blocker, code, project, detail);
    }

    fn warn(&mut self, code: FindingCode, project: Option<&str>, detail: impl Into<String>) {
        self.add(Severity::Warning, code, project, detail);
    }
}

fn store_health(repo: &Path, store: &Path) -> StoreHealth {
    if !store.join(".jj").is_dir() {
        return StoreHealth::Missing;
    }
    let broken = |reason: String| StoreHealth::Broken { reason };
    let layout = match StoreLayout::resolve(store) {
        Ok(layout) => layout,
        Err(reason) => return broken(reason),
    };
    match checkout::git_dir(repo) {
        Ok(git) if git == layout.git => StoreHealth::Healthy,
        Ok(git) => broken(format!(
            "the store uses {} but the checkout uses {}",
            layout.git.display(),
            git.display()
        )),
        Err(reason) => broken(reason),
    }
}

fn has_entries(dir: &Path, counts: impl Fn(&str) -> bool) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|entry| counts(&entry.file_name().to_string_lossy()))
    })
}

const CREDENTIAL_REMEDY: &str = "A move carries everything in that repository. Remove the \
     file from every commit, prune the objects no commit uses any more, and replace the \
     credentials it held";

fn audit_home_history(project: &ProjectAudit, findings: &mut Findings) {
    let key = Some(project.key.as_str());
    let mut block = |detail: String| findings.block(FindingCode::CredentialInHistory, key, detail);
    match home_objects::held_logins(Path::new(&project.repo_path)) {
        Ok(held) => {
            for (name, commit) in held.committed {
                block(format!(
                    "commit {commit} in the Cairn home's repository holds {name}. \
                     {CREDENTIAL_REMEDY}"
                ));
            }
            for name in held.copied {
                block(format!(
                    "the Cairn home's repository holds a copy of {name} as it is now. \
                     {CREDENTIAL_REMEDY}"
                ));
            }
        }
        Err(reason) => block(format!(
            "the Cairn home's repository could not be searched for credentials: {reason}"
        )),
    }
}

fn audit_checkout(project: &mut ProjectAudit, findings: &mut Findings) -> Result<(), String> {
    let key = Some(project.key.as_str());
    let repo = Path::new(&project.repo_path);
    let git = checkout::git_dir(repo)?;
    if git.join("shallow").exists() {
        findings.block(
            FindingCode::IncompleteHistory,
            key,
            "the repository is a shallow clone; run git fetch --unshallow first",
        );
    }
    if std::fs::metadata(git.join("objects/info/alternates")).is_ok_and(|meta| meta.len() > 0) {
        findings.block(
            FindingCode::IncompleteHistory,
            key,
            "the repository borrows objects from another one through objects/info/alternates",
        );
    }
    if checkout::git(
        repo,
        &[
            "config",
            "--local",
            "--get-regexp",
            r"^(remote\..*\.promisor|extensions\.partialclone)$",
        ],
    )
    .is_ok()
    {
        findings.block(
            FindingCode::IncompleteHistory,
            key,
            "the repository is a partial clone, so some of its objects are only on its remote",
        );
    }
    project.git_config = checkout::remote_config(repo)?;
    for (name, url) in &project.git_config {
        if !checkout::is_url_key(name) {
            continue;
        }
        if checkout::holds_credential(url) {
            findings.block(
                FindingCode::RemoteCredential,
                key,
                format!("{name} holds a credential, which a move must not copy"),
            );
        } else if checkout::is_local(url) {
            findings.warn(
                FindingCode::LocalRemote,
                key,
                format!("{name} is the local path {url}, which the target host may not have"),
            );
        }
    }
    let uncommitted = checkout::uncommitted(repo, !project.workspace)?;
    if uncommitted > 0 {
        findings.warn(
            FindingCode::UncommittedFiles,
            key,
            format!("{uncommitted} uncommitted paths stay on this host"),
        );
    }
    let stashed = checkout::git(repo, &["stash", "list"])?.lines().count();
    for (present, what) in [
        (
            stashed > 0,
            "the stash list (only the newest stash's commit travels, as refs/stash)",
        ),
        (git.join("lfs/objects").is_dir(), "Git LFS content"),
        (git.join("modules").is_dir(), "submodule repositories"),
        (
            has_entries(&git.join("worktrees"), |_| true),
            "linked worktrees",
        ),
        (
            has_entries(&git.join("hooks"), |name| !name.ends_with(".sample")),
            "Git hooks",
        ),
    ] {
        if present {
            findings.warn(
                FindingCode::NotInSnapshot,
                key,
                format!("{what} will not travel"),
            );
        }
    }
    Ok(())
}

fn audit_projects(
    mut projects: Vec<ProjectAudit>,
    leave_behind: &BTreeSet<String>,
) -> (Vec<ProjectAudit>, Findings) {
    let mut findings = Findings::default();
    for project in &mut projects {
        let repo = Path::new(&project.repo_path);
        project.store = store_health(repo, Path::new(&project.store_path));
        let left = leave_behind.contains(&project.id) || leave_behind.contains(&project.key);
        project.carried = project.store == StoreHealth::Healthy && !left;
        if project.carried {
            if project.workspace {
                audit_home_history(project, &mut findings);
            }
            if let Err(reason) = audit_checkout(project, &mut findings) {
                findings.block(
                    FindingCode::StoreUnavailable,
                    Some(&project.key),
                    format!("the checkout could not be read: {reason}"),
                );
            }
            continue;
        }
        let why = match &project.store {
            StoreHealth::Healthy => "the operator chose to leave it".to_string(),
            StoreHealth::Missing => format!("no jj store at {}", project.store_path),
            StoreHealth::Broken { reason } => reason.clone(),
        };
        if left || project.hidden {
            findings.warn(
                FindingCode::LeftBehind,
                Some(&project.key),
                format!("the repository stays on this host: {why}"),
            );
        } else {
            findings.block(FindingCode::StoreUnavailable, Some(&project.key), why);
        }
    }
    (projects, findings)
}

async fn count(db: &LocalDb, sql: &'static str) -> Result<i64, String> {
    db.query_one(sql, (), |row| row.i64(0))
        .await
        .map_err(|error| format!("{sql}: {error}"))
}

async fn audit_database(db: &LocalDb, findings: &mut Findings) -> Result<(), String> {
    let fenced = count(
        db,
        "SELECT count(*) FROM jj_branch_recoveries WHERE status = 'fenced'",
    )
    .await?;
    if fenced > 0 {
        findings.block(
            FindingCode::FencedRecovery,
            None,
            format!("{fenced} branch recoveries are still fenced; let them finish repairing first"),
        );
    }
    let held = count(
        db,
        "SELECT count(*) FROM held_publications WHERE status IN ('held', 'unpublished')",
    )
    .await?;
    if held > 0 {
        findings.warn(
            FindingCode::HeldPublications,
            None,
            format!("{held} commits wait to be published and will be retried on the target"),
        );
    }
    let scratch = count(db, "SELECT count(*) FROM node_scratches").await?;
    if scratch > 0 {
        findings.warn(
            FindingCode::NodeScratch,
            None,
            format!("{scratch} nodes lose their scratch files, which no snapshot carries"),
        );
    }
    let trusted = count(db, "SELECT count(*) FROM project_library_trust").await?;
    if trusted > 0 {
        findings.warn(
            FindingCode::LibraryTrust,
            None,
            format!("{trusted} projects need their library trusted again if their path changes"),
        );
    }
    Ok(())
}

fn host_paths(value: &serde_yaml::Value, at: &str, out: &mut Vec<(String, String)>) {
    match value {
        serde_yaml::Value::String(text) if text.starts_with('/') || text.starts_with("~/") => {
            out.push((at.to_string(), text.clone()));
        }
        serde_yaml::Value::Sequence(items) => {
            for (index, item) in items.iter().enumerate() {
                host_paths(item, &format!("{at}[{index}]"), out);
            }
        }
        serde_yaml::Value::Mapping(fields) => {
            for (name, item) in fields {
                let name = name.as_str().unwrap_or("?");
                let at = if at.is_empty() {
                    name.to_string()
                } else {
                    format!("{at}.{name}")
                };
                host_paths(item, &at, out);
            }
        }
        _ => {}
    }
}

fn audit_home(home: &Path, findings: &mut Findings) {
    let tracked: BTreeSet<String> = checkout::git(home, &["ls-tree", "--name-only", "HEAD"])
        .map(|names| names.lines().map(str::to_string).collect())
        .unwrap_or_default();
    let mut stays: BTreeSet<String> = HOME_RETENTION
        .iter()
        .filter(|entry| {
            matches!(entry.rule, HomeRule::Authored(_)) || PROVIDER_HOMES.contains(&entry.name)
        })
        .map(|entry| entry.name.to_string())
        .collect();
    stays.extend(home_retention::unclaimed_entries(home).unwrap_or_default());
    for name in stays {
        if LIVE_ENTRIES.contains(&name.as_str())
            || tracked.contains(&name)
            || std::fs::symlink_metadata(home.join(&name)).is_err()
        {
            continue;
        }
        findings.warn(
            FindingCode::HomeEntryStays,
            None,
            format!("{name} stays in this host's Cairn home"),
        );
    }
}

async fn audit_blobs(
    db: &LocalDb,
    home: &Path,
    s3: bool,
    archive_root: &Path,
    buckets: Option<&BucketBlobStore>,
    findings: &mut Findings,
) -> Result<(), String> {
    let recorded = progress::load(db, progress::ARCHIVE_ROOT)
        .await
        .map_err(|error| error.to_string())?
        .cursor
        .is_some_and(|cursor| !cursor.is_empty());
    let expected = recorded || std::fs::symlink_metadata(archive_root).is_ok();
    if expected && !archive_root.join(ARCHIVE_MARKER).is_file() {
        // WHY: the drain's completion record names neither the archive nor the
        // bucket, and outlives a later spell in local mode, so it proves nothing here.
        findings.block(
            FindingCode::ArchiveOffline,
            None,
            format!(
                "the archive at {} is offline and may hold the only copy of archived history; \
                 mount it, or, if it was emptied and removed on purpose, create the directory \
                 with an empty {ARCHIVE_MARKER} file in it",
                archive_root.display()
            ),
        );
    }
    if !s3 {
        return Ok(());
    }
    let root = archive_root.to_path_buf();
    let archived = tokio::task::spawn_blocking(move || blobs::archive_objects(&root))
        .await
        .map_err(|error| error.to_string())??;
    if !archived.is_empty() {
        findings.block(
            FindingCode::LocalOnlyArchive,
            None,
            format!(
                "{} archived objects have not reached S3 yet and are still in {}",
                archived.len(),
                archive_root.display()
            ),
        );
    }
    let local: BTreeSet<String> = blobs::bucket_hashes(home).await?.into_iter().collect();
    if local.is_empty() {
        return Ok(());
    }
    let referenced = db
        .query_all(
            "SELECT DISTINCT sha256 FROM bucket_objects WHERE sha256 IS NOT NULL",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut stranded = 0;
    for sha in referenced.iter().filter(|sha| local.contains(*sha)) {
        let present = match buckets {
            Some(store) => {
                let key = store.blob_key(sha).map_err(|error| error.to_string())?;
                store
                    .backend()
                    .head(&key)
                    .await
                    .map_err(|error| format!("look for bucket blob {sha} in S3: {error}"))?
                    .is_some()
            }
            None => false,
        };
        stranded += usize::from(!present);
    }
    if stranded > 0 {
        let how = if buckets.is_some() {
            "exist only in"
        } else {
            "are in, and could not be looked for in S3 because no bucket store was given:"
        };
        findings.block(
            FindingCode::LocalOnlyBucketBlobs,
            None,
            format!("{stranded} referenced bucket blobs {how} bucket-blobs"),
        );
    }
    Ok(())
}

pub async fn preflight(
    db: &LocalDb,
    home: &Path,
    buckets: Option<&BucketBlobStore>,
    request: &PreflightRequest,
) -> Result<PreflightReport, String> {
    let rows = db
        .query_all(
            "SELECT id, key, repo_path, hidden, is_workspace FROM projects
              WHERE repo_path != '' ORDER BY key",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.i64(3)? != 0,
                    row.i64(4)? != 0,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let projects: Vec<ProjectAudit> = rows
        .into_iter()
        .map(|(id, key, repo_path, hidden, workspace)| ProjectAudit {
            store_path: cairn_core_base::jj::project_store_dir(home, Path::new(&repo_path))
                .to_string_lossy()
                .into_owned(),
            id,
            key,
            repo_path,
            hidden,
            workspace,
            store: StoreHealth::Missing,
            carried: false,
            git_config: Vec::new(),
        })
        .collect();
    if let Some(unknown) = request.leave_behind.iter().find(|name| {
        !projects
            .iter()
            .any(|project| project.id == **name || project.key == **name)
    }) {
        return Err(format!(
            "no project {unknown} with a repository to leave behind"
        ));
    }
    let leave_behind = request.leave_behind.clone();
    let (projects, mut findings) =
        tokio::task::spawn_blocking(move || audit_projects(projects, &leave_behind))
            .await
            .map_err(|error| error.to_string())?;
    audit_database(db, &mut findings).await?;
    if let Some(own) = projects.iter().find(|p| p.workspace && !p.carried) {
        let open = cairn_core::projects::crud::open_workspace_branches(db)
            .await?
            .len();
        if open > 0 {
            findings.warn(
                FindingCode::LeftBehind,
                Some(&own.key),
                format!(
                    "{open} of its branches are still open, so no agent can start in this project on the other machine without its repository. Close them first, or move the repository"
                ),
            );
        }
    }

    let archive = read_archive_strict(home)?;
    let archive_root = archive.root(home);
    if archive_root != home.join(blobs::ARCHIVE) && !request.archive_path_chosen {
        findings.block(
            FindingCode::CustomArchivePath,
            None,
            format!(
                "archive.path is {}; choose where the archive goes on the target",
                archive_root.display()
            ),
        );
    }
    let s3 = match load_storage_settings(home) {
        Ok(settings) => matches!(settings.backend, StorageBackendSettings::S3 { .. }),
        Err(error) => {
            findings.block(FindingCode::StorageSettings, None, error);
            false
        }
    };
    audit_blobs(db, home, s3, &archive_root, buckets, &mut findings).await?;

    if let Ok(text) = std::fs::read_to_string(get_settings_path(home)) {
        let mut paths = Vec::new();
        if let Ok(value) = serde_yaml::from_str(&text) {
            host_paths(&value, "", &mut paths);
        }
        for (at, path) in paths.iter().filter(|(at, _)| at != "archive.path") {
            findings.warn(
                FindingCode::HostPath,
                None,
                format!("settings.yaml {at} is {path}, a path on this host"),
            );
        }
    }
    audit_home(home, &mut findings);
    Ok(PreflightReport {
        storage_backend: if s3 { "s3" } else { "local" }.into(),
        archive_root,
        projects,
        findings: findings.0,
    })
}
