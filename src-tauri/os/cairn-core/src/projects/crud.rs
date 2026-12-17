use crate::config::project_source_context::ConfigSourceKind;
use crate::db_records::DbProject;
use crate::error::CairnError;
use crate::models::CreateProject;
use crate::services::Clock;
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_common::ids;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

/// Runtime paths required to establish the Cairn-managed jj store while a
/// project is created.
#[derive(Clone, Copy)]
pub struct StoreInit<'a> {
    pub jj_binary_path: &'a str,
    pub config_dir: &'a Path,
}

/// Full project creation: DB insert + filesystem setup.
///
/// Project keys cross their canonicalization boundary here and are stored in
/// lowercase. Callers and downstream persistence therefore receive one identity.
///
/// - If `repo_path` is empty and `projects_dir` is provided, creates a directory
///   and initializes a git repo there.
/// - Creates `.cairn/config.yaml`.
/// - Skips filesystem setup for remote project bookmarks.
///
/// `device_id` is the installation identity a rollback's deletion records as
/// the actor of the endorsements it releases.
pub async fn create(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateProject,
    projects_dir: Option<&Path>,
    store_init: Option<StoreInit<'_>>,
    device_id: &str,
) -> Result<DbProject, CairnError> {
    if input.config_source != crate::models::CreateProjectConfigSource::InTree {
        return Err(CairnError::Internal("InTree creation requires configSource: in_tree; Workspace creation requires an authenticated principal and the workspace creation API".into()));
    }
    create_with_source(
        db,
        clock,
        input,
        projects_dir,
        store_init,
        NewConfigSource::InTree,
        device_id,
    )
    .await
}

/// The effective default branch an in-tree project created at `checkout` is
/// born with: the checkout's declared `defaultBranch`, else `fallback`, else
/// `main`. Creation and the create mutation's pre-flight both answer it here,
/// so a requested default is refused against the value the row would store.
pub fn in_tree_creation_default(checkout: &Path, fallback: Option<&str>) -> String {
    crate::config::project_settings::effective_default_branch(
        Some(&crate::config::project_source::ProjectConfigSource::InTree { checkout }),
        fallback,
    )
}

/// Where a new project's configuration will live.
#[derive(Clone, Copy)]
enum NewConfigSource<'a> {
    InTree,
    Workspace {
        home: &'a Path,
        creator: &'a cairn_common::identity::PrincipalRef,
    },
}

/// [`create`] for a project whose configuration lives in the workspace store
/// at `<home>/project-config/<project-id>/` instead of its checkout's `.cairn/`.
///
/// The store and its default template are committed by `creator`, the
/// authenticated principal creating the project. No `.cairn/config.yaml` is
/// written into the checkout, and none there is ever read, including for the
/// initial default branch. A failure after the row is inserted rolls it back
/// and removes the store this call began, so the same project ID can be
/// retried; a store that already existed under the ID is refused, never
/// reused or removed.
#[allow(clippy::too_many_arguments)]
pub async fn create_with_workspace_config(
    db: &LocalDb,
    clock: &dyn Clock,
    input: CreateProject,
    projects_dir: Option<&Path>,
    store_init: Option<StoreInit<'_>>,
    home: &Path,
    creator: &cairn_common::identity::PrincipalRef,
    device_id: &str,
) -> Result<DbProject, CairnError> {
    if input.config_source != crate::models::CreateProjectConfigSource::Workspace {
        return Err(CairnError::Internal(
            "Workspace creation requires configSource: workspace".into(),
        ));
    }
    creator
        .validate_at(cairn_common::identity::PrincipalPosition::DecisionActor)
        .map_err(|error| {
            CairnError::Internal(format!(
                "Workspace project creation requires a valid authenticated principal: {error}"
            ))
        })?;
    if input.repo_path.is_empty() && projects_dir.is_none() {
        return Err(CairnError::Internal(
            "a workspace-configured project needs a checkout to populate code from".to_string(),
        ));
    }
    create_with_source(
        db,
        clock,
        input,
        projects_dir,
        store_init,
        NewConfigSource::Workspace { home, creator },
        device_id,
    )
    .await
}

async fn create_with_source(
    db: &LocalDb,
    clock: &dyn Clock,
    mut input: CreateProject,
    projects_dir: Option<&Path>,
    store_init: Option<StoreInit<'_>>,
    source: NewConfigSource<'_>,
    device_id: &str,
) -> Result<DbProject, CairnError> {
    let source_kind = match source {
        NewConfigSource::InTree => ConfigSourceKind::InTree,
        NewConfigSource::Workspace { .. } => ConfigSourceKind::Workspace,
    };
    input.key = cairn_uri::canonical_project(&input.key);
    if db
        .query_opt_text(
            "SELECT id FROM projects WHERE key = ?1 LIMIT 1",
            (input.key.clone(),),
        )
        .await?
        .is_some()
    {
        return Err(CairnError::Internal(format!(
            "a project with key '{}' already exists",
            input.key
        )));
    }

    if input.repo_path.is_empty() {
        if let Some(base) = projects_dir {
            let project_dir = base.join(input.key.to_lowercase());
            std::fs::create_dir_all(&project_dir)?;

            input.repo_path = project_dir.to_string_lossy().to_string();
        }
    }

    let detected_branch = if input.repo_path.is_empty() {
        None
    } else {
        let repo_path = Path::new(&input.repo_path);
        if repo_path.exists() {
            if repo_path.join(".git").exists() {
                detect_default_branch(repo_path)
            } else {
                Some("main".to_string())
            }
        } else {
            None
        }
    };

    // Establish that the row can be inserted before mutating a user-selected
    // folder. The default is part of that same insert, so creation cannot fail
    // later with a durable row left behind; it is the effective default, so a
    // repository that declares one is mirrored from the first write. A
    // Workspace project's store is born empty, so it declares none, and its
    // checkout's `.cairn/` is never consulted.
    let initial_default = if source_kind == ConfigSourceKind::InTree && !input.repo_path.is_empty()
    {
        in_tree_creation_default(Path::new(&input.repo_path), detected_branch.as_deref())
    } else {
        crate::config::project_settings::effective_default_branch(None, detected_branch.as_deref())
    };
    let db_project =
        create_db_with_default_branch(db, clock, &input, &initial_default, source_kind).await?;

    if !input.repo_path.is_empty() {
        let repo_path = Path::new(&input.repo_path);
        if !repo_path.exists() {
            let error = CairnError::Internal(format!(
                "project repository path does not exist: {}",
                repo_path.display()
            ));
            if let Err(rollback_error) = delete_db(db, &db_project.id, device_id).await {
                return Err(CairnError::Internal(format!(
                    "{error}; additionally failed to roll back project row: {rollback_error}"
                )));
            }
            return Err(error);
        }

        if let Err(error) = ensure_project_repository(repo_path, source_kind) {
            if let Err(rollback_error) = delete_db(db, &db_project.id, device_id).await {
                return Err(CairnError::Internal(format!(
                    "{error}; additionally failed to roll back project row: {rollback_error}"
                )));
            }
            return Err(error);
        }

        if let Some(upstream) = &input.upstream {
            if let Err(error) = ensure_upstream_remote(repo_path, upstream) {
                if let Err(rollback_error) = delete_db(db, &db_project.id, device_id).await {
                    return Err(CairnError::Internal(format!(
                        "{error}; additionally failed to roll back project row: {rollback_error}"
                    )));
                }
                return Err(CairnError::Internal(format!(
                    "{error}. The project row was rolled back"
                )));
            }
        }

        if let Some(store_init) = store_init {
            let jj_binary_path = store_init.jj_binary_path.to_string();
            let config_dir = store_init.config_dir.to_path_buf();
            let project_repo = repo_path.to_path_buf();
            let store_result = tokio::task::spawn_blocking(move || {
                let jj = crate::jj::environment_with_binary(jj_binary_path, &config_dir);
                crate::jj::coordinate_repository(&jj, &config_dir, &project_repo)
            })
            .await
            .map_err(|error| format!("jj store initialization task failed: {error}"))
            .and_then(|result| result);

            if let Err(error) = store_result {
                if let Err(rollback_error) = delete_db(db, &db_project.id, device_id).await {
                    return Err(CairnError::Internal(format!(
                        "failed to initialize the Cairn-managed jj store for {}: {error}; additionally failed to roll back project row: {rollback_error}",
                        repo_path.display()
                    )));
                }
                return Err(CairnError::Internal(format!(
                    "failed to initialize the Cairn-managed jj store for {}: {error}. The project row was rolled back; repository files were left in place, and retrying with the same folder is safe",
                    repo_path.display()
                )));
            }
        }
    }

    // The store this call began, owned until the project is born: a later
    // failure discards it before releasing the row, so the row keeps the ID
    // exclusive throughout and a retry under the same ID finds it free. A
    // store that already existed is never this call's, and is never touched.
    let mut begun_store = None;
    if let NewConfigSource::Workspace { home, creator } = source {
        let home = home.to_path_buf();
        let creator = creator.clone();
        let project_id = db_project.id.clone();
        let initialized = tokio::task::spawn_blocking(move || {
            use crate::config::project_config_store::{ProjectConfigStore, StoreEffect};
            let created = ProjectConfigStore::create(&home, &project_id, &creator)?;
            let published = (|| {
                let store = created.store();
                let snapshot = store.snapshot()?;
                store
                    .transaction(
                        snapshot.sha(),
                        &creator,
                        "Initialize default project configuration",
                        &[StoreEffect::Write {
                            path: "config.yaml".into(),
                            bytes:
                                crate::config::project_settings::default_project_config_template()
                                    .as_bytes()
                                    .to_vec(),
                        }],
                    )
                    .map_err(String::from)
            })();
            match published {
                Ok(_) => Ok(created),
                Err(error) => Err(format!("{error}{}", discarded_note(created))),
            }
        })
        .await
        .map_err(|error| format!("workspace config store initialization task failed: {error}"))
        .and_then(|result| result);
        match initialized {
            Ok(store) => begun_store = Some(store),
            Err(error) => {
                if let Err(rollback_error) = delete_db(db, &db_project.id, device_id).await {
                    return Err(CairnError::Internal(format!(
                        "failed to initialize the workspace config store for project {}: {error}; additionally failed to roll back project row: {rollback_error}",
                        db_project.key
                    )));
                }
                return Err(CairnError::Internal(format!(
                    "failed to initialize the workspace config store for project {}: {error}. The project row was rolled back",
                    db_project.key
                )));
            }
        }
    }

    // A project is born with its base camp, or not at all: a usable project
    // without base camp would have nowhere to deliver a notice owed to all of
    // its threads.
    if let Err(error) = crate::camps::ensure_project_base_camp(db, &db_project.id).await {
        let store_note = match begun_store {
            Some(created) => tokio::task::spawn_blocking(move || discarded_note(created))
                .await
                .unwrap_or_else(|join| {
                    format!("; the workspace config store it began may remain: {join}")
                }),
            None => String::new(),
        };
        if let Err(rollback_error) = delete_db(db, &db_project.id, device_id).await {
            return Err(CairnError::Internal(format!(
                "failed to establish base camp for project {}: {error}{store_note}; additionally failed to roll back project row: {rollback_error}",
                db_project.key
            )));
        }
        return Err(CairnError::Internal(format!(
            "failed to establish base camp for project {}: {error}{store_note}. The project row was rolled back",
            db_project.key
        )));
    }

    Ok(db_project)
}

/// Discard the workspace config store a failed creation began, reporting the
/// outcome as a suffix for the creation's error.
fn discarded_note(created: crate::config::project_config_store::CreatedStore) -> String {
    match created.discard() {
        Ok(()) => "; the workspace config store it began was removed".to_string(),
        Err(error) => format!("; the workspace config store it began was retained: {error}"),
    }
}

/// Repair project rows created before repository bootstrapping was enforced.
pub(crate) async fn reconcile_project_repositories(db: &LocalDb) {
    let projects = match list_db(db).await {
        Ok(projects) => projects,
        Err(e) => {
            log::warn!("repository repair: failed to load projects: {e}");
            return;
        }
    };

    for project in projects {
        if project.repo_path.is_empty() || project.is_workspace != 0 {
            continue;
        }
        let repo_path = Path::new(&project.repo_path);
        if !repo_path.exists() || repo_path.join(".git").exists() {
            continue;
        }
        let source = match ConfigSourceKind::parse(&project.config_source) {
            Ok(source) => source,
            Err(e) => {
                log::warn!("repository repair: skipping project {}: {e}", project.id);
                continue;
            }
        };
        match ensure_project_repository(repo_path, source) {
            Ok(()) => log::info!(
                "repository repair: initialized project {} at {}",
                project.id,
                repo_path.display()
            ),
            Err(e) => log::warn!(
                "repository repair: failed to initialize project {} at {}: {e}",
                project.id,
                repo_path.display()
            ),
        }
    }
}

/// The single repository answer for project-scoped Git and GitHub operations.
///
/// Portable project metadata comes from the owning database, while the checkout
/// path is resolved through this machine's private route overlay for team projects.
pub struct ProjectRepository {
    pub db: Arc<LocalDb>,
    pub project_id: String,
    pub project_key: String,
    pub local_repo_path: PathBuf,
    pub remote_url: Option<String>,
    pub default_branch: String,
    pub is_workspace: bool,
}

pub async fn resolve_project_repository(
    dbs: &crate::db::DbState,
    project_id: &str,
    config_dir: &Path,
) -> Result<ProjectRepository, CairnError> {
    let db = owning_db(dbs, project_id).await?;
    let project = get_db(&db, project_id)
        .await?
        .ok_or_else(|| CairnError::NotFound {
            entity: "project",
            id: project_id.to_string(),
        })?;
    let local_path = (!project.repo_path.trim().is_empty())
        .then_some(project.repo_path)
        .ok_or_else(|| {
            CairnError::Internal(format!(
                "project {} has no checkout registered on this machine",
                project.key
            ))
        })?;
    let local_repo_path = PathBuf::from(local_path);
    validate_project_checkout(&local_repo_path, config_dir)?;
    let remote_url = remote_url(&db, project_id)
        .await?
        .map(|url| crate::projects::remote::normalize_remote_url(&url))
        .transpose()?;

    Ok(ProjectRepository {
        db,
        project_id: project.id,
        project_key: project.key,
        local_repo_path,
        remote_url,
        default_branch: project.default_branch.unwrap_or_else(|| "main".to_string()),
        is_workspace: project.is_workspace != 0,
    })
}

fn validate_project_checkout(path: &Path, config_dir: &Path) -> Result<(), CairnError> {
    if !path.is_absolute() || !path.is_dir() {
        return Err(CairnError::Internal(format!(
            "registered project checkout is unavailable: {}",
            path.display()
        )));
    }
    let canonical = path.canonicalize()?;
    let config = config_dir
        .canonicalize()
        .unwrap_or_else(|_| config_dir.to_path_buf());
    if is_disposable_execution_storage(&canonical, &config) {
        return Err(CairnError::Internal(format!(
            "registered project checkout points into disposable execution storage: {}",
            canonical.display()
        )));
    }
    Ok(())
}

/// Whether a canonical path lies in storage Cairn reclaims: this install's
/// scratch, build slots, or executions, or any executor's `build-slots` tree.
/// Executor homes are configurable, so the last arm matches the directory name
/// anywhere rather than a known root. That includes a cell's own scratch, which
/// is where every writable path of a test run on a remote cell lives.
fn is_disposable_execution_storage(canonical: &Path, config: &Path) -> bool {
    canonical.starts_with(config.join("scratch"))
        || canonical.starts_with(config.join("build-slots"))
        || canonical.starts_with(config.join("executions"))
        || canonical
            .components()
            .any(|component| matches!(component, Component::Normal(name) if name == "build-slots"))
}

/// Make the selected folder a self-contained project repository with a usable
/// HEAD, in process, so a machine without the Git CLI can still create one.
/// Only an in-tree project gets a default `.cairn/config.yaml`, written before
/// the first commit so the commit carries it; a Workspace project's
/// configuration lives in its store. A folder nested in a parent repository is
/// still its own project boundary.
fn ensure_project_repository(repo_path: &Path, source: ConfigSourceKind) -> Result<(), CairnError> {
    let not_a_repository = |cause: String| {
        CairnError::Internal(format!(
            "could not make {} a Git repository: {cause}",
            repo_path.display()
        ))
    };
    cairn_vcs::init::ensure_repository(repo_path).map_err(not_a_repository)?;
    if source == ConfigSourceKind::InTree {
        crate::config::project_settings::create_default_project_config(repo_path)
            .map_err(CairnError::Internal)?;
    }
    cairn_vcs::init::ensure_initial_commit(repo_path).map_err(not_a_repository)
}

/// Give a forked checkout the `upstream` remote its recorded upstream names,
/// in the protocol its origin uses. An `upstream` that already names the
/// repository is left as it is; one naming anything else is the operator's
/// own and is refused, never rewritten, which also closes the window between
/// inspection and creation. `git remote add` (never `set-url`) is the only write.
fn ensure_upstream_remote(
    repo_path: &Path,
    upstream: &crate::models::ProjectUpstream,
) -> Result<(), CairnError> {
    let full_name = &upstream.full_name;
    if super::inspection::repository_full_name(full_name).as_deref() != Some(full_name.as_str()) {
        return Err(CairnError::Internal(format!(
            "refusing to add an upstream remote for invalid repository `{full_name}`"
        )));
    }
    let configured = |key: &str| {
        git_output(repo_path, &["config", "--get", key]).map(|value| value.trim().to_owned())
    };
    if let Some(existing) = configured("remote.upstream.url") {
        if super::inspection::remote_names(existing.as_bytes(), full_name) {
            return Ok(());
        }
        return Err(CairnError::Internal(format!(
            "this checkout's `upstream` remote points to `{existing}`, not `{full_name}`; Cairn left it unchanged"
        )));
    }
    let ssh = configured("remote.origin.url")
        .is_some_and(|origin| origin.starts_with("git@") || origin.starts_with("ssh://"));
    let url = if ssh {
        format!("git@github.com:{full_name}.git")
    } else {
        format!("https://github.com/{full_name}.git")
    };
    run_git(&["remote", "add", "upstream", &url], repo_path)
}

/// Detect a repository's default branch.
///
/// Prefers the remote's *real* default — `git ls-remote --symref origin HEAD`
/// reports `ref: refs/heads/<branch>\tHEAD`, which is authoritative even when the
/// local `refs/remotes/origin/HEAD` symref was never set. That unset-symref case
/// is exactly what left a repo whose trunk is e.g. "staging" stuck on the stored
/// "main". Falls back to the local symbolic-ref, then the currently checked-out
/// branch. Returns `None` when none resolve, in which case callers keep the
/// stored default.
fn detect_default_branch(repo_path: &Path) -> Option<String> {
    detect_default_branch_with_source(repo_path).map(|(branch, _)| branch)
}

/// Where a detected default branch came from. An *authoritative* detection (the
/// remote's real HEAD, or the local record of it) names the actual trunk; the
/// *checked-out-branch* fallback is a last resort that names whatever branch the
/// working tree happens to be on. The checked-out branch is acceptable as a
/// default only at create time / for a local-only repo with no remote signal —
/// the startup backfill must NOT persist it, because the user may be on any
/// feature or integration branch when the app starts, and persisting that would
/// corrupt the stored default exactly as the stale `main` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DefaultBranchSource {
    /// `git ls-remote --symref origin HEAD`, or local `refs/remotes/origin/HEAD`.
    Authoritative,
    /// `git rev-parse --abbrev-ref HEAD` — the transient checked-out branch.
    CheckedOut,
}

/// Detect a repository's default branch, tagging the result with its source so
/// callers can decide whether it is trustworthy enough to persist.
///
/// Prefers the remote's *real* default — `git ls-remote --symref origin HEAD`
/// reports `ref: refs/heads/<branch>\tHEAD`, authoritative even when the local
/// `refs/remotes/origin/HEAD` symref was never set. Falls back to that local
/// symbolic-ref (also authoritative — a deliberate record of the remote default),
/// then to the currently checked-out branch (NOT authoritative). Returns `None`
/// when none resolve, in which case callers keep the stored default.
fn detect_default_branch_with_source(repo_path: &Path) -> Option<(String, DefaultBranchSource)> {
    let git_line = |args: &[&str]| -> Option<String> {
        let output = cairn_platform::env::git()
            .args(args)
            .current_dir(repo_path)
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let line = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if line.is_empty() {
            None
        } else {
            Some(line)
        }
    };

    // Authoritative: ask the remote for its HEAD symref. Resolves even when the
    // local origin/HEAD was never set (the common cause of the stale "main").
    if let Some(stdout) = git_output(repo_path, &["ls-remote", "--symref", "origin", "HEAD"]) {
        if let Some(branch) = parse_ls_remote_symref(&stdout) {
            return Some((branch, DefaultBranchSource::Authoritative));
        }
    }

    // Authoritative: the local record of the remote default (origin/HEAD set
    // locally by clone or `git remote set-head`).
    if let Some(head) = git_line(&["symbolic-ref", "--short", "refs/remotes/origin/HEAD"]) {
        if let Some(branch) = head.strip_prefix("origin/") {
            if !branch.is_empty() {
                return Some((branch.to_string(), DefaultBranchSource::Authoritative));
            }
        }
    }

    // Last resort: the currently checked-out branch. NOT authoritative — a
    // transient signal the backfill must never persist.
    git_line(&["rev-parse", "--abbrev-ref", "HEAD"])
        .filter(|branch| branch != "HEAD")
        .map(|branch| (branch, DefaultBranchSource::CheckedOut))
}

/// Run a git command and return its stdout (untrimmed) when it succeeds. Unlike
/// the single-line helper inside `detect_default_branch`, this preserves the full
/// multi-line output that `ls-remote --symref` produces.
fn git_output(repo_path: &Path, args: &[&str]) -> Option<String> {
    let output = cairn_platform::env::git()
        .args(args)
        .current_dir(repo_path)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).to_string())
}

/// Parse the branch name out of `git ls-remote --symref origin HEAD` output. The
/// relevant line is `ref: refs/heads/<branch>\tHEAD`; the SHA line that follows is
/// ignored. Returns `None` when no symref line is present (e.g. a detached remote
/// HEAD).
fn parse_ls_remote_symref(stdout: &str) -> Option<String> {
    stdout.lines().find_map(|line| {
        let rest = line.strip_prefix("ref: refs/heads/")?;
        let branch = rest.split_whitespace().next()?.trim();
        (!branch.is_empty()).then(|| branch.to_string())
    })
}

/// Run a git command in a directory, returning an error with stderr if it fails.
fn run_git(args: &[&str], dir: &Path) -> Result<(), CairnError> {
    let output = cairn_platform::env::git()
        .args(args)
        .current_dir(dir)
        .output()?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(CairnError::Internal(format!(
            "`git {}` failed: {}",
            args.join(" "),
            stderr.trim()
        )));
    }

    Ok(())
}

pub async fn create_db(
    db: &LocalDb,
    clock: &dyn Clock,
    input: &CreateProject,
) -> Result<DbProject, CairnError> {
    if input.config_source != crate::models::CreateProjectConfigSource::InTree {
        return Err(CairnError::Internal("Database-only project creation requires explicit configSource: in_tree; Workspace creation requires an authenticated principal and the workspace creation API".into()));
    }
    create_db_with_default_branch(db, clock, input, "main", ConfigSourceKind::InTree).await
}

async fn create_db_with_default_branch(
    db: &LocalDb,
    clock: &dyn Clock,
    input: &CreateProject,
    default_branch: &str,
    config_source: ConfigSourceKind,
) -> Result<DbProject, CairnError> {
    let now = clock.now() as i32;
    let id = input.id.clone().unwrap_or_else(ids::mint_local);
    let name = input.name.clone();
    let key = input.key.clone();
    let repo_path = input.repo_path.clone();
    // Repository identity is its own durable column even though Cairn's current
    // one-repository-per-project creation flow initially assigns the project UUID.
    let repository_id = id.clone();
    let default_branch = default_branch.to_string();
    let (upstream_full_name, upstream_default_branch) = match &input.upstream {
        Some(upstream) => (
            Some(upstream.full_name.clone()),
            Some(upstream.default_branch.clone()),
        ),
        None => (None, None),
    };

    db.write(|conn| {
        let id = id.clone();
        let name = name.clone();
        let key = key.clone();
        let repo_path = repo_path.clone();
        let repository_id = repository_id.clone();
        let default_branch = default_branch.clone();
        let upstream_full_name = upstream_full_name.clone();
        let upstream_default_branch = upstream_default_branch.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects(
                    id, workspace_id, name, key, repo_path, repository_id, context, docs_enabled,
                    default_branch, next_issue_number, created_at, updated_at,
                    is_workspace, config_source, upstream_full_name, upstream_default_branch
                 )
                 VALUES (?1, 'default', ?2, ?3, ?4, ?5, '', 1, ?6, 1, ?7, ?8, 0, ?9, ?10, ?11)",
                cairn_db::turso::params![
                    id.as_str(),
                    name.as_str(),
                    key.as_str(),
                    repo_path.as_str(),
                    repository_id.as_str(),
                    default_branch.as_str(),
                    now,
                    now,
                    config_source.as_str(),
                    upstream_full_name,
                    upstream_default_branch,
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await?;

    get_db(db, &id).await?.ok_or_else(|| CairnError::NotFound {
        entity: "project",
        id,
    })
}

/// Resolve the database that owns the project with this `id`.
pub async fn owning_db(dbs: &crate::db::DbState, _id: &str) -> Result<Arc<LocalDb>, CairnError> {
    Ok(dbs.local.clone())
}

/// Resolve a project's effective local repository path and key by id.
pub async fn resolve_local_repo_path_and_key(
    dbs: &crate::db::DbState,
    project_id: &str,
) -> Result<(Option<String>, String), CairnError> {
    let (key, repo_path) = dbs
        .local
        .query_opt(
            "SELECT key, repo_path FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?
        .ok_or_else(|| CairnError::NotFound {
            entity: "project",
            id: project_id.to_string(),
        })?;
    Ok((Some(repo_path), key))
}

pub async fn remote_url(db: &LocalDb, id: &str) -> Result<Option<String>, CairnError> {
    let id = id.to_string();
    db.query_opt_text("SELECT remote_url FROM projects WHERE id = ?1", (id,))
        .await
        .map_err(CairnError::from)
}

pub async fn set_remote_url_db(db: &LocalDb, id: &str, remote_url: &str) -> Result<(), CairnError> {
    let id = id.to_string();
    let remote_url = remote_url.to_string();
    db.execute(
        "UPDATE projects SET remote_url = ?1, updated_at = strftime('%s','now') WHERE id = ?2",
        (remote_url, id),
    )
    .await?;
    Ok(())
}

/// Build the canonical `DbProject` SELECT for whichever schema this DB carries.
/// The private database roots projects at `workspace_id`; a team replica
/// re-roots them at `team_id` (CAIRN-2129). Aliasing `team_id AS workspace_id`
/// lets the single `db_project_from_row` decoder serve both, so a team project
/// surfaces with its team id in the `workspace_id` slot.
fn projects_select(_db: &LocalDb, tail: &str) -> String {
    format!(
        "SELECT id, workspace_id, name, key, repo_path, context, docs_enabled,
                default_branch, next_issue_number, created_at, updated_at,
                ci_commands, setup_commands, terminal_commands, config,
                hidden, is_workspace, human_base_merge_policy, config_source,
                upstream_full_name, upstream_default_branch, upstream_tracking,
                upstream_auto_sync
         FROM projects {tail}"
    )
}

pub async fn get_db(db: &LocalDb, id: &str) -> Result<Option<DbProject>, CairnError> {
    let id = id.to_string();
    let sql = projects_select(db, "WHERE id = ?1");
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, (id,)).await?;
            rows.next()
                .await?
                .map(|row| db_project_from_row(&row))
                .transpose()
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn list_db(db: &LocalDb) -> Result<Vec<DbProject>, CairnError> {
    let sql = projects_select(db, "ORDER BY name ASC");
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, ()).await?;
            let mut projects = Vec::new();
            while let Some(row) = rows.next().await? {
                projects.push(db_project_from_row(&row)?);
            }
            Ok(projects)
        })
    })
    .await
    .map_err(CairnError::from)
}

pub async fn seed_workspace_project_db(
    db: &LocalDb,
    clock: &dyn Clock,
    repo_path: &Path,
) -> Result<(), CairnError> {
    let now = clock.now() as i32;
    let repo_path = repo_path.to_string_lossy().to_string();
    // This boot singleton represents the workspace library itself, not a
    // local-folder add. Keep its existing home-backed InTree semantics; boot
    // has no authenticated creator to author a project configuration store.
    db.write(|conn| {
        let repo_path = repo_path.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT OR IGNORE INTO projects(
                    id, workspace_id, name, key, repo_path, repository_id, context, docs_enabled,
                    default_branch, next_issue_number, created_at, updated_at,
                    hidden, is_workspace, config_source
                 )
                 VALUES ('workspace', 'default', 'Workspace', 'WS', ?1, 'workspace', '', 1,
                         'main', 1, ?2, ?3, 0, 1, 'in_tree')",
                (repo_path.as_str(), now, now),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

/// The team's workspace `projects` row (its single `is_workspace = 1` row), if
/// seeded. Queried against a team replica; the config resolver uses it to find
/// the machine-local clone of the team's config home. Returns `None` before the
/// row is seeded, so callers degrade gracefully rather than erroring.
pub async fn team_workspace_project(team_db: &LocalDb) -> Result<Option<DbProject>, CairnError> {
    let sql = projects_select(team_db, "WHERE is_workspace = 1 LIMIT 1");
    team_db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(&sql, ()).await?;
                rows.next()
                    .await?
                    .map(|row| db_project_from_row(&row))
                    .transpose()
            })
        })
        .await
        .map_err(CairnError::from)
}

pub async fn unhide_workspace_project_db(db: &LocalDb) -> Result<(), CairnError> {
    db.write(|conn| {
        Box::pin(async move {
            conn.execute("UPDATE projects SET hidden = 0 WHERE is_workspace = 1", ())
                .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn update_timestamp_db(
    db: &LocalDb,
    clock: &dyn Clock,
    id: &str,
) -> Result<(), CairnError> {
    let now = clock.now() as i32;
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET updated_at = ?1 WHERE id = ?2",
                (now, id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

/// Persist a project's default branch while holding its store writer guard.
///
/// The default is the effective base of every job that records no base of its
/// own, so it is a declared-base relationship: base preparation and publication
/// read it under the same guard, and this write cannot land between their
/// validation and their install. The stored column mirrors the effective default
/// (see [`crate::config::project_settings::effective_default_branch`]), so
/// callers write the value that resolution yields; the canonical caller is
/// [`crate::projects::default_branch::write_project_settings`].
pub async fn set_default_branch_db(
    db: &LocalDb,
    _store: &crate::orchestrator::JjStoreGuard,
    id: &str,
    branch: &str,
) -> Result<(), CairnError> {
    seed_default_branch_db(db, id, branch).await
}

/// Persist a default branch with no store guard. Valid only for a project no
/// job can reference yet: the create path and test fixtures that set the row
/// up before any work exists. Every other writer goes through
/// [`set_default_branch_db`].
pub async fn seed_default_branch_db(
    db: &LocalDb,
    id: &str,
    branch: &str,
) -> Result<(), CairnError> {
    let id = id.to_string();
    let branch = branch.to_string();
    db.write(|conn| {
        let id = id.clone();
        let branch = branch.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET default_branch = ?1 WHERE id = ?2",
                (branch.as_str(), id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

/// Re-detect and persist the default branch for every project with a reachable
/// local checkout, correcting rows left on the unverified `'main'` schema default
/// (or any other stale value — e.g. a repo whose real trunk is `staging`).
///
/// Detection only runs at project-create time, and no SQL migration can shell out
/// to git, so a project created before detection became authoritative — or one
/// whose origin/HEAD was unset when it was created — keeps a wrong stored value
/// forever. That wrong value is the shared root cause of merges dragging the
/// checkout onto `main` and skipping the squash, so this one-time startup
/// reconciliation is what repairs an already-broken project.
///
/// Best-effort and idempotent: a no-op when the stored value already matches the
/// detected one, and a per-project detection or persist failure is logged and
/// never aborts the sweep (the same discipline as the local default-advance
/// sweep).
///
/// A checkout whose config declares `defaultBranch` has that as its effective
/// default, so the column is brought to the declared value rather than to a
/// detection the config overrides. Detection may ask the remote, so it runs
/// before the store guard is taken; under the guard the sweep only re-reads the
/// row and writes it, and skips a project whose default another writer changed
/// since the sweep first read it.
pub(crate) async fn reconcile_default_branches(orch: &crate::orchestrator::Orchestrator) {
    let db: &LocalDb = &orch.db.local;
    let projects = match list_db(db).await {
        Ok(projects) => projects,
        Err(e) => {
            log::warn!("default-branch backfill: failed to load projects: {e}");
            return;
        }
    };
    for project in projects {
        if project.repo_path.is_empty() {
            continue;
        }
        let repo_path = Path::new(&project.repo_path);
        if !repo_path.exists() {
            continue;
        }
        let stored = project.default_branch.unwrap_or_default();
        let context = match crate::config::project_source_context::ProjectSourceContext::load_in(
            db,
            &orch.config_dir,
            &project.id,
        )
        .await
        {
            Ok(context) => context,
            Err(e) => {
                log::warn!(
                    "default-branch backfill: skipping project {}: {e}",
                    project.id
                );
                continue;
            }
        };
        let declared =
            crate::config::project_settings::load_project_settings_read_only(&context.source())
                .default_branch;
        let target = match declared {
            Some(declared) => declared,
            None => {
                let Some((detected, source)) = detect_default_branch_with_source(repo_path) else {
                    continue;
                };
                // Persist ONLY an authoritative detection. The checked-out-branch
                // fallback names whatever branch the working tree happens to be on
                // at startup (a feature or integration branch, or a stale checkout
                // when the remote is unreachable) — overwriting the stored default
                // with that would corrupt it the same way the unverified 'main'
                // did, just in the other direction.
                if source != DefaultBranchSource::Authoritative {
                    continue;
                }
                detected
            }
        };
        if target == stored {
            continue;
        }
        let store = crate::jj::project_store_dir(&orch.config_dir, repo_path);
        let guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Background,
                format!(
                    "startup default-branch reconcile for project {}",
                    project.id
                ),
            )
            .await;
        match get_db(db, &project.id).await {
            Ok(Some(current))
                if current.default_branch.as_deref().unwrap_or_default() == stored => {}
            Ok(_) => continue,
            Err(e) => {
                log::warn!(
                    "default-branch backfill: failed to re-read project {}: {e}",
                    project.id
                );
                continue;
            }
        }
        match set_default_branch_db(db, &guard, &project.id, &target).await {
            Ok(()) => log::info!(
                "default-branch backfill: corrected project {} default '{}' -> '{}'",
                project.id,
                stored,
                target
            ),
            Err(e) => log::warn!(
                "default-branch backfill: failed to persist default for project {}: {e}",
                project.id
            ),
        }
    }
}

pub async fn set_name_db(db: &LocalDb, id: &str, name: &str) -> Result<(), CairnError> {
    let id = id.to_string();
    let name = name.to_string();
    db.write(|conn| {
        let id = id.clone();
        let name = name.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET name = ?1 WHERE id = ?2",
                (name.as_str(), id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub async fn set_hidden_db(db: &LocalDb, id: &str, hidden: bool) -> Result<(), CairnError> {
    let id = id.to_string();
    let hidden = if hidden { 1 } else { 0 };
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE projects SET hidden = ?1 WHERE id = ?2",
                (hidden, id.as_str()),
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

/// Turn following the recorded upstream on or off. Only
/// [`crate::orchestrator::upstream_sync::set_tracking`] calls this, because
/// turning tracking off also forgets the store's copy of upstream. Off also
/// withdraws the consent to sync automatically, in the same statement, so
/// turning tracking back on never resumes merging.
pub async fn set_upstream_tracking_db(
    db: &LocalDb,
    id: &str,
    tracking: bool,
) -> Result<(), CairnError> {
    db.execute(
        "UPDATE projects SET upstream_tracking = ?1,
                upstream_auto_sync = CASE WHEN ?1 = 0 THEN 0 ELSE upstream_auto_sync END
          WHERE id = ?2",
        (i64::from(tracking), id.to_string()),
    )
    .await?;
    Ok(())
}

/// Give or withdraw the operator's consent to syncing the default branch with
/// upstream automatically. Only
/// [`crate::orchestrator::upstream_sync::set_auto_sync`] calls this, under the
/// project's upstream gate, and only while tracking is on.
pub async fn set_upstream_auto_sync_db(
    db: &LocalDb,
    id: &str,
    auto_sync: bool,
) -> Result<(), CairnError> {
    db.execute(
        "UPDATE projects SET upstream_auto_sync = ?1 WHERE id = ?2 AND upstream_tracking = 1",
        (i64::from(auto_sync), id.to_string()),
    )
    .await?;
    Ok(())
}

/// Record that upstream's default branch is now `branch`. Written only by the
/// upstream poll, from upstream's own `HEAD`, and only while `previous` is
/// still the recorded value.
pub async fn set_upstream_default_branch_db(
    db: &LocalDb,
    id: &str,
    previous: &str,
    branch: &str,
) -> Result<(), CairnError> {
    db.execute(
        "UPDATE projects SET upstream_default_branch = ?1
         WHERE id = ?2 AND upstream_default_branch = ?3",
        (branch.to_string(), id.to_string(), previous.to_string()),
    )
    .await?;
    Ok(())
}

/// Returns whether endorsements were released; the caller settles after commit.
pub async fn delete_db(db: &LocalDb, id: &str, device_id: &str) -> Result<bool, CairnError> {
    let project_key = db
        .query_opt_text("SELECT key FROM projects WHERE id = ?1", (id.to_string(),))
        .await?
        .ok_or_else(|| CairnError::NotFound {
            entity: "project",
            id: id.to_string(),
        })?;
    crate::projects::migrate::sweep_project_with_route(db, id, Some(&project_key), device_id)
        .await
        .map_err(CairnError::from)
}

pub async fn repo_path(db: &LocalDb, id: &str) -> Result<Option<String>, CairnError> {
    let id = id.to_string();
    db.query_text("SELECT repo_path FROM projects WHERE id = ?1", (id,))
        .await
        .map_err(CairnError::from)
}

fn db_project_from_row(row: &cairn_db::turso::Row) -> Result<DbProject, DbError> {
    Ok(DbProject {
        id: row.text(0)?,
        workspace_id: row.text(1)?,
        name: row.text(2)?,
        key: row.text(3)?,
        repo_path: row.text(4)?,
        context: row.opt_text(5)?,
        docs_enabled: row.opt_i64(6)?.map(|value| value as i32),
        default_branch: row.opt_text(7)?,
        next_issue_number: row.opt_i64(8)?.map(|value| value as i32),
        created_at: row.i64(9)? as i32,
        updated_at: row.i64(10)? as i32,
        ci_commands: row.opt_text(11)?,
        setup_commands: row.opt_text(12)?,
        terminal_commands: row.opt_text(13)?,
        config: row.opt_text(14)?,
        hidden: row.i64(15)? as i32,
        is_workspace: row.i64(16)? as i32,
        human_base_merge_policy: row.text(17)?,
        config_source: row.text(18)?,
        upstream_full_name: row.opt_text(19)?,
        upstream_default_branch: row.opt_text(20)?,
        upstream_tracking: row.i64(21)? != 0,
        upstream_auto_sync: row.i64(22)? != 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::project_config_store::ProjectConfigStore;
    use crate::services::Clock;
    use crate::storage::{LocalDb, RowExt, SearchIndex};
    use tempfile::tempdir;

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> i64 {
            1234
        }
        fn now_u64(&self) -> u64 {
            1234
        }
    }

    async fn migrated_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("cairn.db"))
            .await
            .unwrap();
        db
    }

    fn orchestrator_over(db: LocalDb) -> crate::orchestrator::Orchestrator {
        let root = tempdir().unwrap().keep();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        crate::orchestrator::Orchestrator::builder(
            Arc::new(crate::db::DbState::new(Arc::new(db), search)),
            Arc::new(crate::services::testing::TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// A committed checkout whose origin is `origin` on GitHub. Network
    /// operations on any `github.com` URL are rewritten to a missing local
    /// path, so default-branch detection never leaves the machine.
    fn github_checkout(root: &Path, origin: &str) {
        std::fs::create_dir_all(root).unwrap();
        run_git(&["init", "-q", "-b", "main"], root).unwrap();
        let offline = root.join("offline").display().to_string();
        for prefix in ["git@github.com:", "https://github.com/"] {
            run_git(
                &[
                    "config",
                    "--add",
                    &format!("url.{offline}/.insteadOf"),
                    prefix,
                ],
                root,
            )
            .unwrap();
        }
        run_git(&["config", "remote.origin.url", origin], root).unwrap();
        cairn_vcs::init::ensure_initial_commit(root).unwrap();
    }

    fn in_tree_input(
        key: &str,
        path: &Path,
        upstream: Option<ProjectUpstreamFixture>,
    ) -> CreateProject {
        CreateProject {
            upstream: upstream.map(
                |(full_name, default_branch)| crate::models::ProjectUpstream {
                    full_name: full_name.into(),
                    default_branch: default_branch.into(),
                },
            ),
            id: None,
            name: key.into(),
            key: key.into(),
            repo_path: path.to_string_lossy().into_owned(),
            config_source: crate::models::CreateProjectConfigSource::InTree,
        }
    }

    type ProjectUpstreamFixture = (&'static str, &'static str);

    /// A lookup that answers `me/repo` as a fork of `up/repo` (default `trunk`).
    fn fork_lookup(
        request: super::super::inspection::GhRequest,
    ) -> std::future::Ready<Result<Vec<u8>, super::super::subprocess::GhError>> {
        use super::super::inspection::GhRequest;
        let body = match request {
            GhRequest::Repository(name) if name == "me/repo" => {
                r#"{"isFork":true,"viewerPermission":"ADMIN","parent":{"name":"repo","owner":{"login":"up"}},"defaultBranchRef":{"name":"main"}}"#
            }
            GhRequest::Repository(name) if name == "up/repo" => {
                r#"{"isFork":false,"viewerPermission":"READ","parent":null,"defaultBranchRef":{"name":"trunk"}}"#
            }
            other => panic!("unexpected lookup {other:?}"),
        };
        std::future::ready(Ok(body.as_bytes().to_vec()))
    }

    async fn project_key_exists(db: &LocalDb, key: &str) -> bool {
        db.query_opt_text("SELECT id FROM projects WHERE key = ?1", (key.to_owned(),))
            .await
            .unwrap()
            .is_some()
    }

    #[tokio::test]
    async fn an_owned_fork_records_its_upstream_and_gains_the_remote() {
        let db = migrated_db().await;
        for (key, origin, expected_remote) in [
            (
                "sshfork",
                "git@github.com:me/repo.git",
                "git@github.com:up/repo.git",
            ),
            (
                "webfork",
                "https://github.com/me/repo",
                "https://github.com/up/repo.git",
            ),
        ] {
            let temp = tempdir().unwrap();
            let repo = temp.path().join(key);
            github_checkout(&repo, origin);
            let mut input = in_tree_input(key, &repo, None);
            input.upstream =
                super::super::inspection::resolve_upstream_with(repo.clone(), fork_lookup).await;
            let project = create(&db, &FixedClock, input, None, None, "test-device")
                .await
                .unwrap();
            assert_eq!(project.upstream_full_name.as_deref(), Some("up/repo"));
            assert_eq!(project.upstream_default_branch.as_deref(), Some("trunk"));
            assert_eq!(
                git_stdout(&repo, &["config", "--get", "remote.upstream.url"]),
                expected_remote
            );
            // The read path decodes what the INSERT wrote.
            let reread = get_db(&db, &project.id).await.unwrap().unwrap();
            assert_eq!(reread.upstream_full_name.as_deref(), Some("up/repo"));
        }
    }

    #[tokio::test]
    async fn a_non_fork_or_unknown_lookup_leaves_the_checkout_unchanged() {
        use super::super::inspection::{resolve_upstream_with, GhRequest};
        use super::super::subprocess::GhError;
        let db = migrated_db().await;
        let plain = |_: GhRequest| {
            std::future::ready(Ok::<_, GhError>(
                br#"{"isFork":false,"viewerPermission":"ADMIN","parent":null,"defaultBranchRef":{"name":"main"}}"#.to_vec(),
            ))
        };
        let timed_out = |_: GhRequest| std::future::ready(Err::<Vec<u8>, _>(GhError::TimedOut));
        for (key, nonfork) in [("nonfork", true), ("unknown", false)] {
            let temp = tempdir().unwrap();
            let repo = temp.path().join(key);
            github_checkout(&repo, "git@github.com:me/repo.git");
            let before = std::fs::read(repo.join(".git/config")).unwrap();
            let upstream = if nonfork {
                resolve_upstream_with(repo.clone(), plain).await
            } else {
                resolve_upstream_with(repo.clone(), timed_out).await
            };
            assert_eq!(upstream, None);
            let mut input = in_tree_input(key, &repo, None);
            input.upstream = upstream;
            let project = create(&db, &FixedClock, input, None, None, "test-device")
                .await
                .unwrap();
            assert_eq!(
                (project.upstream_full_name, project.upstream_default_branch),
                (None, None)
            );
            assert_eq!(std::fs::read(repo.join(".git/config")).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn a_conflicting_upstream_remote_is_never_rewritten() {
        let db = migrated_db().await;
        let temp = tempdir().unwrap();
        let repo = temp.path().join("conflict");
        github_checkout(&repo, "git@github.com:me/repo.git");
        run_git(
            &[
                "remote",
                "add",
                "upstream",
                "git@github.com:mine/elsewhere.git",
            ],
            &repo,
        )
        .unwrap();
        let before = std::fs::read(repo.join(".git/config")).unwrap();

        // Seen at inspection: nothing is resolved, so nothing is recorded.
        let upstream =
            super::super::inspection::resolve_upstream_with(repo.clone(), fork_lookup).await;
        assert_eq!(upstream, None);

        // Appearing after inspection: creation refuses and rolls the row back.
        let input = in_tree_input("conflict", &repo, Some(("up/repo", "trunk")));
        let error = create(&db, &FixedClock, input, None, None, "test-device")
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("mine/elsewhere"), "{error}");
        assert!(error.contains("rolled back"), "{error}");
        assert!(!project_key_exists(&db, "conflict").await);
        assert_eq!(std::fs::read(repo.join(".git/config")).unwrap(), before);
    }

    #[tokio::test]
    async fn a_failed_remote_add_rolls_the_project_back() {
        let db = migrated_db().await;
        let temp = tempdir().unwrap();
        let repo = temp.path().join("locked");
        github_checkout(&repo, "https://github.com/me/repo");
        // Git cannot take the config lock, so `git remote add` fails.
        std::fs::write(repo.join(".git/config.lock"), "").unwrap();
        let input = in_tree_input("locked", &repo, Some(("up/repo", "trunk")));
        let error = create(&db, &FixedClock, input, None, None, "test-device")
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("remote add upstream"), "{error}");
        assert!(!project_key_exists(&db, "locked").await);
    }

    #[test]
    fn a_client_cannot_supply_an_upstream() {
        let input: CreateProject = serde_json::from_value(serde_json::json!({
            "name": "n",
            "key": "k",
            "repoPath": "/tmp/x",
            "upstream": {"fullName": "evil/repo", "defaultBranch": "main"},
        }))
        .unwrap();
        assert_eq!(input.upstream, None);
    }

    fn workspace_input(id: &str, path: &Path) -> CreateProject {
        CreateProject {
            upstream: None,
            id: Some(id.into()),
            name: id.into(),
            key: id.into(),
            repo_path: path.to_string_lossy().into_owned(),
            config_source: crate::models::CreateProjectConfigSource::Workspace,
        }
    }

    #[tokio::test]
    async fn workspace_creation_bootstraps_plain_and_unborn_without_checkout_config() {
        let db = migrated_db().await;
        let home = tempdir().unwrap();
        let principal = cairn_common::identity::PrincipalRef::Machine {
            device_id: "creation-test".into(),
        };
        for unborn in [false, true] {
            let repo = tempdir().unwrap();
            if unborn {
                run_git(&["init", "-q", "-b", "main"], repo.path()).unwrap();
            }
            std::fs::write(repo.path().join("code.txt"), "code\n").unwrap();
            let id = if unborn { "unborn" } else { "plain" };
            let project = create_with_workspace_config(
                &db,
                &FixedClock,
                workspace_input(id, repo.path()),
                None,
                None,
                home.path(),
                &principal,
                "test-device",
            )
            .await
            .unwrap();
            assert_eq!(project.config_source, "workspace");
            assert!(!repo.path().join(".cairn").exists());
            assert_eq!(git_stdout(repo.path(), &["show", "HEAD:code.txt"]), "code");
            let store = ProjectConfigStore::open(home.path(), id).unwrap();
            let snapshot = store.snapshot().unwrap();
            assert_eq!(
                snapshot.file("config.yaml").unwrap().unwrap(),
                crate::config::project_settings::default_project_config_template().as_bytes()
            );
            assert_eq!(
                git_stdout(
                    snapshot.repo_path(),
                    &["rev-list", "--count", "refs/heads/config"]
                ),
                "2"
            );
            let message = git_stdout(
                snapshot.repo_path(),
                &["log", "-1", "--format=%B", "refs/heads/config"],
            );
            assert!(message.contains("creation-test"), "{message}");
            assert!(db
                .query_opt_text("SELECT id FROM threads WHERE project_id = ?1", (id,))
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn workspace_creation_rolls_back_when_default_publication_cannot_prepare_a_view() {
        let db = migrated_db().await;
        let home = tempdir().unwrap();
        let repo = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "main"], repo.path()).unwrap();
        cairn_vcs::init::ensure_initial_commit(repo.path()).unwrap();
        let head = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
        // Initialization can commit its empty tree, but default publication
        // cannot prepare a snapshot under a non-directory view root.
        std::fs::write(home.path().join("project-config-views"), "blocked").unwrap();
        let principal = cairn_common::identity::PrincipalRef::Machine {
            device_id: "rollback-test".into(),
        };
        let error = create_with_workspace_config(
            &db,
            &FixedClock,
            workspace_input("failed-default", repo.path()),
            None,
            None,
            home.path(),
            &principal,
            "test-device",
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("rolled back"), "{error}");
        assert!(error.to_string().contains("was removed"), "{error}");
        assert!(get_db(&db, "failed-default").await.unwrap().is_none());
        let stores = home.path().join("project-config");
        assert_eq!(std::fs::read_dir(&stores).unwrap().count(), 0);
        assert_eq!(git_stdout(repo.path(), &["rev-parse", "HEAD"]), head);
        assert!(!repo.path().join(".cairn").exists());

        // The failure left the supplied ID free: the same request succeeds once
        // publication can.
        std::fs::remove_file(home.path().join("project-config-views")).unwrap();
        let retried = create_with_workspace_config(
            &db,
            &FixedClock,
            workspace_input("failed-default", repo.path()),
            None,
            None,
            home.path(),
            &principal,
            "test-device",
        )
        .await
        .unwrap();
        assert_eq!(retried.id, "failed-default");
        let snapshot = ProjectConfigStore::open(home.path(), "failed-default")
            .unwrap()
            .snapshot()
            .unwrap();
        assert!(snapshot.file("config.yaml").unwrap().is_some());
        assert_eq!(
            git_stdout(
                snapshot.repo_path(),
                &["rev-list", "--count", "refs/heads/config"]
            ),
            "2"
        );

        // A store that predates the request is not this creation's: it is
        // refused, and kept with its history intact.
        let other = cairn_common::identity::PrincipalRef::Machine {
            device_id: "earlier-owner".into(),
        };
        let existing = ProjectConfigStore::initialize(home.path(), "preexisting", &other).unwrap();
        let existing_head = git_stdout(
            existing.snapshot().unwrap().repo_path(),
            &["rev-parse", "refs/heads/config"],
        );
        let refused = create_with_workspace_config(
            &db,
            &FixedClock,
            workspace_input("preexisting", repo.path()),
            None,
            None,
            home.path(),
            &principal,
            "test-device",
        )
        .await
        .unwrap_err();
        assert!(refused.to_string().contains("already exists"), "{refused}");
        assert!(get_db(&db, "preexisting").await.unwrap().is_none());
        assert_eq!(
            git_stdout(
                &stores.join("preexisting"),
                &["rev-parse", "refs/heads/config"]
            ),
            existing_head
        );

        let missing = repo.path().join("must-not-be-created");
        let invalid = cairn_common::identity::PrincipalRef::Machine {
            device_id: String::new(),
        };
        assert!(create_with_workspace_config(
            &db,
            &FixedClock,
            workspace_input("invalid-author", &missing),
            None,
            None,
            home.path(),
            &invalid,
            "test-device",
        )
        .await
        .is_err());
        assert!(!missing.exists());
        assert!(get_db(&db, "invalid-author").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn project_deletion_releases_target_and_cross_project_thread_endorsements() {
        use crate::execution::placement::endorsement::{shares_of, support_for, Support};
        let db = Arc::new(migrated_db().await);
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('gone','default','Gone','gone','',1,1),('kept','default','Kept','kept','',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at)
             VALUES('gone-thread','gone','gone-thread',1,1),('kept-thread','kept','kept-thread',1,1);
             INSERT INTO issues(id,project_id,number,title,created_at,updated_at)
             VALUES('gone-issue','gone',1,'Gone',1,1),('kept-issue','kept',1,'Kept',1,1);
             INSERT INTO issue_endorsements(issue_id,principal_key,reason,since)
             VALUES('gone-issue','thread:kept-thread','target deleted',1),
                   ('kept-issue','thread:kept-thread','survives',1),
                   ('kept-issue','thread:gone-thread','pool deleted',1);"
        ).await.unwrap();
        let dbs = [db.clone()];
        let before = shares_of(&dbs, "kept-thread").await.unwrap();
        assert_eq!(before.len(), 2);
        assert!(before.iter().all(|share| share.share == Support::share(2)));

        // Invalid audit identity refuses the whole deletion, not just its history.
        assert!(delete_db(&db, "gone", "").await.is_err());
        assert!(get_db(&db, "gone").await.unwrap().is_some());
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM issue_endorsements WHERE ended_at IS NULL",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            3
        );
        assert!(delete_db(&db, "gone", "installation-delete").await.unwrap());
        assert!(get_db(&db, "gone").await.unwrap().is_none());
        assert!(shares_of(&dbs, "gone-thread").await.unwrap().is_empty());
        let remaining = shares_of(&dbs, "kept-thread").await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].issue_id, "kept-issue");
        assert_eq!(remaining[0].share, Support::share(1));
        let supporters = support_for(&dbs, "kept-issue").await.unwrap();
        assert_eq!(supporters.len(), 1);
        assert_eq!(supporters[0].thread_id, "kept-thread");
        assert_eq!(supporters[0].share, Support::share(1));
        assert_eq!(db.query_one("SELECT COUNT(*) FROM issue_endorsements WHERE principal_key='thread:gone-thread' AND ended_at IS NULL", (), |row| row.i64(0)).await.unwrap(), 0);
        let events = db.query_all(
            "SELECT issue_id,cause,actor_json,appearance_json FROM issue_endorsement_events WHERE action='release' ORDER BY issue_id",
            (), |row| Ok((row.text(0)?,row.text(1)?,row.text(2)?,row.text(3)?)),
        ).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!((&*events[0].0, &*events[0].1), ("gone-issue", "deleted"));
        assert_eq!(
            (&*events[1].0, &*events[1].1),
            ("kept-issue", "thread_deleted")
        );
        for (_, _, actor, appearance) in events {
            let authorship =
                crate::issues::crud::decode_issue_authorship(Some(actor), Some(appearance))
                    .unwrap()
                    .unwrap();
            assert_eq!(
                authorship.author,
                cairn_common::identity::PrincipalRef::Machine {
                    device_id: "installation-delete".into()
                }
            );
        }
    }

    #[tokio::test]
    async fn delete_releases_the_project_key_for_reuse() {
        let db = migrated_db().await;
        let input = |id: &str| CreateProject {
            upstream: None,
            config_source: crate::models::CreateProjectConfigSource::InTree,
            id: Some(id.to_string()),
            name: id.to_string(),
            key: "Reusable".to_string(),
            repo_path: String::new(),
        };

        create(&db, &FixedClock, input("first"), None, None, "test-device")
            .await
            .unwrap();
        delete_db(&db, "first", "test-device").await.unwrap();
        let replacement = create(&db, &FixedClock, input("second"), None, None, "test-device")
            .await
            .unwrap();

        assert_eq!(replacement.id, "second");
    }

    #[tokio::test]
    async fn create_initializes_the_coordinate_store_before_returning() {
        let Some(jj_binary_path) = crate::jj::tests::jj_bin() else {
            eprintln!("skipping create_initializes_the_coordinate_store_before_returning: jj not resolvable");
            return;
        };
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        let config_dir = tempdir().unwrap();
        let store_dir = crate::jj::project_store_dir(config_dir.path(), repo.path());
        assert!(!crate::jj::is_jj_dir(&store_dir));

        create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("store-ready".to_string()),
                name: "Store Ready".to_string(),
                key: "READY".to_string(),
                repo_path: repo.path().to_string_lossy().to_string(),
            },
            None,
            Some(StoreInit {
                jj_binary_path: &jj_binary_path,
                config_dir: config_dir.path(),
            }),
            "test-device",
        )
        .await
        .unwrap();

        assert!(crate::jj::is_jj_dir(&store_dir));
    }

    /// Creating a project from a plain folder runs no `git`. The test re-runs
    /// itself in a child process with no `git` anywhere it could be found:
    /// its PATH is an empty directory, so a bare `git` spawn fails, and every
    /// `git` the production resolver spawns names a missing program, since
    /// that resolver also searches the system directories. jj is handed over
    /// by absolute path. The child creates the project, store included where
    /// jj resolves, and this process checks the result with real Git and the
    /// store.
    #[tokio::test]
    async fn create_from_a_plain_folder_needs_no_git_cli() {
        const REPO: &str = "CAIRN_TEST_NO_GIT_REPO";
        const CONFIG: &str = "CAIRN_TEST_NO_GIT_CONFIG";
        const JJ: &str = "CAIRN_TEST_NO_GIT_JJ";
        if let (Some(repo), Some(config)) = (std::env::var_os(REPO), std::env::var_os(CONFIG)) {
            let jj_binary_path = std::env::var(JJ).ok().filter(|path| !path.is_empty());
            let db = migrated_db().await;
            create(
                &db,
                &FixedClock,
                CreateProject {
                    upstream: None,
                    config_source: crate::models::CreateProjectConfigSource::InTree,
                    id: Some("no-git".to_string()),
                    name: "No Git".to_string(),
                    key: "NOGIT".to_string(),
                    repo_path: repo.to_string_lossy().to_string(),
                },
                None,
                jj_binary_path.as_deref().map(|jj_binary_path| StoreInit {
                    jj_binary_path,
                    config_dir: Path::new(&config),
                }),
                "test-device",
            )
            .await
            .unwrap();
            return;
        }

        let jj_binary_path = crate::jj::tests::jj_bin().and_then(|jj| {
            if Path::new(&jj).is_absolute() {
                Some(jj)
            } else {
                cairn_platform::env::find_binary(&jj).ok()
            }
        });
        let repo = tempdir().unwrap();
        let config_dir = tempdir().unwrap();
        let no_tools = tempdir().unwrap();
        std::fs::write(repo.path().join("notes.txt"), "ship me\n").unwrap();
        let name = format!(
            "{}::create_from_a_plain_folder_needs_no_git_cli",
            module_path!().split_once("::").unwrap().1
        );
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact", "--nocapture"])
            .env(REPO, repo.path())
            .env(CONFIG, config_dir.path())
            .env(JJ, jj_binary_path.as_deref().unwrap_or_default())
            .env("PATH", no_tools.path())
            .env(cairn_platform::env::GIT_UNAVAILABLE_FOR_TEST, "1")
            .output()
            .unwrap();
        let report = format!(
            "{}{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        assert!(child.status.success(), "{report}");
        assert!(
            report.contains("1 passed"),
            "the child ran no test: {report}"
        );

        assert_eq!(
            git_stdout(repo.path(), &["symbolic-ref", "HEAD"]),
            "refs/heads/main"
        );
        let committed = git_stdout(repo.path(), &["ls-tree", "-r", "--name-only", "HEAD"]);
        assert!(committed.lines().any(|path| path == "notes.txt"));
        assert!(committed.lines().any(|path| path == ".cairn/config.yaml"));
        assert_eq!(git_stdout(repo.path(), &["status", "--porcelain"]), "");
        if jj_binary_path.is_some() {
            let store_dir = crate::jj::project_store_dir(config_dir.path(), repo.path());
            let head = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
            assert_eq!(
                cairn_vcs::resolve_coordinate(&store_dir, "main")
                    .await
                    .unwrap(),
                head
            );
        } else {
            eprintln!("jj not resolvable: the store step of create_from_a_plain_folder_needs_no_git_cli did not run");
        }
    }

    #[tokio::test]
    async fn create_stores_and_resolves_the_canonical_project_key() {
        let db = migrated_db().await;
        let project = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("mixed-case".to_string()),
                name: "Mixed Case".to_string(),
                key: "LCLTW".to_string(),
                repo_path: String::new(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();

        assert_eq!(project.key, "lcltw");
        assert_eq!(
            crate::callback::run_context::project_id_by_key(&db, "LCLTW")
                .await
                .unwrap(),
            project.id
        );
        assert_eq!(
            crate::callback::run_context::project_id_by_key(&db, "lcltw")
                .await
                .unwrap(),
            project.id
        );
    }

    #[tokio::test]
    async fn create_explicitly_refuses_a_duplicate_canonical_project_key() {
        let db = migrated_db().await;
        for (id, key) in [("first", "abc"), ("second", "ABC")] {
            let result = create(
                &db,
                &FixedClock,
                CreateProject {
                    upstream: None,
                    config_source: crate::models::CreateProjectConfigSource::InTree,
                    id: Some(id.to_string()),
                    name: id.to_string(),
                    key: key.to_string(),
                    repo_path: String::new(),
                },
                None,
                None,
                "test-device",
            )
            .await;
            if id == "first" {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "a project with key 'abc' already exists"
                );
            }
        }
    }

    #[tokio::test]
    async fn create_existing_empty_git_repo_creates_initial_commit() {
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        run_git(&["init", "-b", "main"], repo.path()).unwrap();

        create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("empty-repo".to_string()),
                name: "Empty Repo".to_string(),
                key: "ER".to_string(),
                repo_path: repo.path().to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();

        let output = std::process::Command::new("git")
            .args(["rev-parse", "--verify", "HEAD"])
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(output.status.success());

        let status = std::process::Command::new("git")
            .args(["status", "--porcelain"])
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(String::from_utf8_lossy(&status.stdout).trim().is_empty());
    }

    fn git_stdout(repo: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[tokio::test]
    async fn create_non_git_folder_commits_contents_and_config_on_main() {
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        std::fs::write(repo.path().join("notes.txt"), "ship me\n").unwrap();

        let project = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("plain-folder".to_string()),
                name: "Plain Folder".to_string(),
                key: "PLAIN".to_string(),
                repo_path: repo.path().to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();

        assert!(repo.path().join(".git").exists());
        assert_eq!(
            git_stdout(repo.path(), &["branch", "--show-current"]),
            "main"
        );
        let committed = git_stdout(repo.path(), &["ls-tree", "-r", "--name-only", "HEAD"]);
        assert!(committed.lines().any(|path| path == "notes.txt"));
        assert!(committed.lines().any(|path| path == ".cairn/config.yaml"));
        assert_eq!(project.default_branch.as_deref(), Some("main"));
        assert_eq!(
            get_db(&db, "plain-folder")
                .await
                .unwrap()
                .unwrap()
                .default_branch
                .as_deref(),
            Some("main")
        );
    }

    #[tokio::test]
    async fn create_healthy_repository_preserves_head_and_branch() {
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "trunk"], repo.path()).unwrap();
        crate::config::project_settings::create_default_project_config(repo.path()).unwrap();
        std::fs::write(repo.path().join("file.txt"), "existing\n").unwrap();
        run_git(&["add", "-A"], repo.path()).unwrap();
        run_git(
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@local.invalid",
                "commit",
                "-q",
                "-m",
                "existing",
            ],
            repo.path(),
        )
        .unwrap();
        let head_before = git_stdout(repo.path(), &["rev-parse", "HEAD"]);

        let project = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("healthy".to_string()),
                name: "Healthy".to_string(),
                key: "HEALTHY".to_string(),
                repo_path: repo.path().to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();

        assert_eq!(git_stdout(repo.path(), &["rev-parse", "HEAD"]), head_before);
        assert_eq!(project.default_branch.as_deref(), Some("trunk"));
    }

    /// A repository that declares its default is mirrored into the row by the
    /// create itself, not left to the startup reconcile.
    #[tokio::test]
    async fn create_mirrors_a_declared_default_over_the_detected_branch() {
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "trunk"], repo.path()).unwrap();
        std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
        std::fs::write(
            repo.path().join(".cairn/config.yaml"),
            "defaultBranch: develop\n",
        )
        .unwrap();
        run_git(&["add", "-A"], repo.path()).unwrap();
        run_git(
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@local.invalid",
                "commit",
                "-q",
                "-m",
                "declare",
            ],
            repo.path(),
        )
        .unwrap();

        let project = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("declared".to_string()),
                name: "Declared".to_string(),
                key: "DECLARED".to_string(),
                repo_path: repo.path().to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();

        assert_eq!(project.default_branch.as_deref(), Some("develop"));
        assert_eq!(
            get_db(&db, "declared")
                .await
                .unwrap()
                .unwrap()
                .default_branch
                .as_deref(),
            Some("develop")
        );
    }

    #[tokio::test]
    async fn create_nested_folder_initializes_repository_at_selected_root() {
        let db = migrated_db().await;
        let parent = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "parent"], parent.path()).unwrap();
        let nested = parent.path().join("selected");
        std::fs::create_dir(&nested).unwrap();
        std::fs::write(nested.join("nested.txt"), "nested\n").unwrap();

        create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("nested".to_string()),
                name: "Nested".to_string(),
                key: "NESTED".to_string(),
                repo_path: nested.to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();

        assert!(nested.join(".git").exists());
        assert_eq!(git_stdout(&nested, &["branch", "--show-current"]), "main");
        assert!(
            git_stdout(&nested, &["ls-tree", "-r", "--name-only", "HEAD"])
                .lines()
                .any(|path| path == "nested.txt")
        );
    }

    #[tokio::test]
    async fn create_rejects_a_nonexistent_explicit_repository_path() {
        let db = migrated_db().await;
        let root = tempdir().unwrap();
        let missing = root.path().join("missing");

        create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("missing-repo".to_string()),
                name: "Missing Repo".to_string(),
                key: "MISSING".to_string(),
                repo_path: missing.to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap_err();

        assert!(get_db(&db, "missing-repo").await.unwrap().is_none());
        assert!(!missing.exists());
    }

    #[tokio::test]
    async fn create_repository_failure_does_not_insert_project_row() {
        let db = migrated_db().await;
        let root = tempdir().unwrap();
        let not_a_directory = root.path().join("file");
        std::fs::write(&not_a_directory, "not a directory").unwrap();

        let result = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("broken".to_string()),
                name: "Broken".to_string(),
                key: "BROKEN".to_string(),
                repo_path: not_a_directory.to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await;

        assert!(result.is_err());
        assert!(get_db(&db, "broken").await.unwrap().is_none());
    }

    async fn insert_duplicate_project(db: &LocalDb, id: &str) {
        create_db(
            db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some(id.to_string()),
                name: "Existing".to_string(),
                key: format!("{id}-existing"),
                repo_path: String::new(),
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn rejected_create_does_not_mutate_plain_folder() {
        let db = migrated_db().await;
        insert_duplicate_project(&db, "duplicate-plain").await;
        let folder = tempdir().unwrap();
        std::fs::write(folder.path().join("notes.txt"), "unchanged\n").unwrap();

        let result = create(
            &db,
            &FixedClock,
            CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("duplicate-plain".to_string()),
                name: "Duplicate".to_string(),
                key: "DUPLICATE".to_string(),
                repo_path: folder.path().to_string_lossy().to_string(),
            },
            None,
            None,
            "test-device",
        )
        .await;

        assert!(result.is_err());
        assert!(!folder.path().join(".git").exists());
        assert!(!folder.path().join(".cairn").exists());
        assert_eq!(
            std::fs::read_to_string(folder.path().join("notes.txt")).unwrap(),
            "unchanged\n"
        );
    }

    #[tokio::test]
    async fn reconcile_project_repositories_repairs_existing_plain_folder() {
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        std::fs::write(repo.path().join("legacy.txt"), "legacy\n").unwrap();
        create_db(
            &db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("legacy".to_string()),
                name: "Legacy".to_string(),
                key: "LEGACY".to_string(),
                repo_path: repo.path().to_string_lossy().to_string(),
            },
        )
        .await
        .unwrap();

        reconcile_project_repositories(&db).await;
        let head = git_stdout(repo.path(), &["rev-parse", "HEAD"]);
        reconcile_project_repositories(&db).await;

        assert!(repo.path().join(".git").exists());
        assert_eq!(git_stdout(repo.path(), &["rev-parse", "HEAD"]), head);
        assert!(
            git_stdout(repo.path(), &["ls-tree", "-r", "--name-only", "HEAD"])
                .lines()
                .any(|path| path == "legacy.txt")
        );
    }

    #[tokio::test]
    async fn reconcile_project_repositories_skips_workspace_project() {
        let db = migrated_db().await;
        let workspace = tempdir().unwrap();
        seed_workspace_project_db(&db, &FixedClock, workspace.path())
            .await
            .unwrap();

        reconcile_project_repositories(&db).await;

        assert!(!workspace.path().join(".git").exists());
    }

    /// Production seeds the workspace project from the resolved Cairn home, so
    /// any test that seeds it the same way must get a repository inside the
    /// test seal, never the operator's live home.
    #[tokio::test]
    async fn the_workspace_project_seeded_from_the_resolved_home_lies_inside_the_seal() {
        let db = migrated_db().await;
        let home = crate::config::get_config_dir().unwrap();
        seed_workspace_project_db(&db, &FixedClock, &home)
            .await
            .unwrap();
        let workspace = get_db(&db, "workspace")
            .await
            .unwrap()
            .expect("workspace row");
        let seal = std::env::var_os(cairn_common::test_seal::SEALED_ENV)
            .map(std::path::PathBuf::from)
            .expect("the test process is sealed before main");
        assert!(
            cairn_common::test_seal::is_within(&seal, Path::new(&workspace.repo_path)),
            "the workspace repo_path {} escapes the seal {}",
            workspace.repo_path,
            seal.display()
        );
    }

    #[tokio::test]
    async fn seed_workspace_project_is_visible_and_idempotent() {
        let db = migrated_db().await;
        seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/cairn-home"))
            .await
            .unwrap();
        seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/other"))
            .await
            .unwrap();

        let (count, repo_path, hidden, is_workspace, default_branch) = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT COUNT(*), repo_path, hidden, is_workspace, default_branch FROM projects WHERE id = 'workspace'",
                            (),
                        )
                        .await?;
                    let row = rows.next().await?.expect("workspace row");
                    Ok((row.i64(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?, row.text(4)?))
                })
            })
            .await
            .unwrap();

        assert_eq!(count, 1);
        assert_eq!(repo_path, "/tmp/cairn-home");
        assert_eq!(hidden, 0);
        assert_eq!(is_workspace, 1);
        assert_eq!(default_branch, "main");
    }

    #[tokio::test]
    async fn unhide_workspace_project_backfills_existing_hidden_rows() {
        let db = migrated_db().await;
        seed_workspace_project_db(&db, &FixedClock, Path::new("/tmp/cairn-home"))
            .await
            .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("UPDATE projects SET hidden = 1 WHERE id = 'workspace'", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        unhide_workspace_project_db(&db).await.unwrap();
        unhide_workspace_project_db(&db).await.unwrap();

        let hidden = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT hidden FROM projects WHERE id = 'workspace'", ())
                        .await?;
                    let row = rows.next().await?.expect("workspace row");
                    row.i64(0)
                })
            })
            .await
            .unwrap();

        assert_eq!(hidden, 0);
    }

    #[test]
    fn parse_ls_remote_symref_extracts_branch_and_ignores_sha_line() {
        // A detached remote HEAD (no symref line) yields nothing.
        let detached = "abc123def456\tHEAD\n";
        assert_eq!(parse_ls_remote_symref(detached), None);

        // A branch name with slashes survives.
        let slashed = "ref: refs/heads/release/2.0\tHEAD\n";
        assert_eq!(
            parse_ls_remote_symref(slashed).as_deref(),
            Some("release/2.0")
        );
    }

    /// Build a "remote" repo whose trunk is `branch`, plus a local repo with an
    /// `origin` pointing at it but `refs/remotes/origin/HEAD` deliberately unset.
    fn remote_and_local_repos(branch: &str) -> (tempfile::TempDir, tempfile::TempDir) {
        let remote = tempdir().unwrap();
        run_git(&["init", "-q", "-b", branch], remote.path()).unwrap();
        run_git(&["config", "user.email", "t@e.com"], remote.path()).unwrap();
        run_git(&["config", "user.name", "T"], remote.path()).unwrap();
        std::fs::write(remote.path().join("f.txt"), "x\n").unwrap();
        run_git(&["add", "-A"], remote.path()).unwrap();
        run_git(&["commit", "-q", "-m", "init"], remote.path()).unwrap();

        let local = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "main"], local.path()).unwrap();
        let remote_url = remote.path().to_string_lossy().to_string();
        run_git(
            &["remote", "add", "origin", remote_url.as_str()],
            local.path(),
        )
        .unwrap();
        // Deliberately do NOT set refs/remotes/origin/HEAD: ls-remote --symref
        // must still resolve the remote's real default.
        (remote, local)
    }

    #[tokio::test]
    async fn reconcile_default_branches_corrects_stale_main_and_is_idempotent() {
        let db = migrated_db().await;
        let (_remote, local) = remote_and_local_repos("staging");
        let local_path = local.path().to_string_lossy().to_string();

        // `create_db` hardcodes the schema default 'main' (no detection), so this
        // reproduces a project left on the wrong stored default.
        let project = create_db(
            &db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("p".to_string()),
                name: "p".to_string(),
                key: "p".to_string(),
                repo_path: local_path,
            },
        )
        .await
        .unwrap();
        assert_eq!(project.default_branch.as_deref(), Some("main"));
        let orch = orchestrator_over(db);

        reconcile_default_branches(&orch).await;
        let corrected = get_db(&orch.db.local, "p").await.unwrap().unwrap();
        assert_eq!(corrected.default_branch.as_deref(), Some("staging"));

        // Idempotent: a second run leaves the corrected value in place.
        reconcile_default_branches(&orch).await;
        let again = get_db(&orch.db.local, "p").await.unwrap().unwrap();
        assert_eq!(again.default_branch.as_deref(), Some("staging"));
    }

    /// A checkout whose config declares `defaultBranch` has that as its
    /// effective default, so the backfill mirrors the declaration into the
    /// column rather than the remote's detected head.
    #[tokio::test]
    async fn reconcile_default_branches_mirrors_a_declared_default() {
        let db = migrated_db().await;
        let (_remote, local) = remote_and_local_repos("staging");
        std::fs::create_dir_all(local.path().join(".cairn")).unwrap();
        std::fs::write(
            local.path().join(".cairn/config.yaml"),
            "defaultBranch: develop\n",
        )
        .unwrap();
        create_db(
            &db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("p3".to_string()),
                name: "p3".to_string(),
                key: "p3".to_string(),
                repo_path: local.path().to_string_lossy().to_string(),
            },
        )
        .await
        .unwrap();
        let orch = orchestrator_over(db);

        reconcile_default_branches(&orch).await;
        let after = get_db(&orch.db.local, "p3").await.unwrap().unwrap();
        assert_eq!(after.default_branch.as_deref(), Some("develop"));
    }

    /// The backfill must NOT persist the checked-out-branch fallback: when the
    /// remote default is unreachable/unset and the user's checkout is on a feature
    /// branch, the stored default stays put rather than being overwritten with the
    /// transient branch. (The detection's last-resort fallback is authoritative
    /// only at create time, not for startup backfill.)
    #[tokio::test]
    async fn reconcile_default_branches_ignores_checked_out_branch_fallback() {
        let db = migrated_db().await;
        // A local repo on `feature` with NO origin remote: ls-remote and
        // origin/HEAD both fail, so detection falls back to the checked-out
        // branch.
        let repo = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "feature"], repo.path()).unwrap();
        run_git(&["config", "user.email", "t@e.com"], repo.path()).unwrap();
        run_git(&["config", "user.name", "T"], repo.path()).unwrap();
        std::fs::write(repo.path().join("f.txt"), "x\n").unwrap();
        run_git(&["add", "-A"], repo.path()).unwrap();
        run_git(&["commit", "-q", "-m", "init"], repo.path()).unwrap();
        let repo_path = repo.path().to_string_lossy().to_string();

        // Sanity: detection returns `feature`, tagged as the non-authoritative
        // checked-out fallback.
        assert_eq!(
            detect_default_branch_with_source(repo.path()),
            Some(("feature".to_string(), DefaultBranchSource::CheckedOut))
        );

        create_db(
            &db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("p2".to_string()),
                name: "P2".to_string(),
                key: "P2".to_string(),
                repo_path,
            },
        )
        .await
        .unwrap();

        let orch = orchestrator_over(db);
        reconcile_default_branches(&orch).await;
        let after = get_db(&orch.db.local, "p2").await.unwrap().unwrap();
        assert_eq!(
            after.default_branch.as_deref(),
            Some("main"),
            "the transient checkout branch must not be persisted as the default"
        );
    }
}
