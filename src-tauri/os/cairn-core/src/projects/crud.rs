use crate::db_records::DbProject;
use crate::error::CairnError;
use crate::models::CreateProject;
use cairn_config::project_source::ConfigSourceKind;
use cairn_core_base::projects::crud::{
    get_db, insert_project_conn, list_db, seed_default_branch_db, seed_workspace_project_conn,
};
use cairn_core_base::services::Clock;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::path::Path;

#[derive(Clone, Copy)]
pub struct StoreInit<'a> {
    pub jj_binary_path: &'a str,
    pub config_dir: &'a Path,
}

async fn insert_with_root(
    db: &LocalDb,
    clock: &dyn Clock,
    input: &CreateProject,
    default_branch: &str,
    config_source: ConfigSourceKind,
) -> Result<DbProject, CairnError> {
    let id = input
        .id
        .clone()
        .unwrap_or_else(cairn_common::ids::mint_local);
    let now = clock.now();
    db.write(|conn| {
        let (id, input, default_branch) = (id.clone(), input.clone(), default_branch.to_string());
        Box::pin(async move {
            insert_project_conn(conn, &id, &input, &default_branch, config_source, now).await?;
            crate::threads::root::birth_conn(conn, &id, now).await?;
            Ok(())
        })
    })
    .await?;
    get_db(db, &id).await?.ok_or_else(|| CairnError::NotFound {
        entity: "project",
        id,
    })
}

pub async fn seed_workspace_project_db(
    db: &LocalDb,
    clock: &dyn Clock,
    repo_path: &Path,
) -> Result<(), CairnError> {
    let now = clock.now();
    let repo_path = repo_path.to_string_lossy().to_string();
    db.write(|conn| {
        let repo_path = repo_path.clone();
        Box::pin(async move {
            if seed_workspace_project_conn(conn, &repo_path, now).await? {
                crate::threads::root::birth_conn(
                    conn,
                    crate::threads::onboarding::WORKSPACE_PROJECT_ID,
                    now,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await?;
    Ok(())
}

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

pub fn in_tree_creation_default(checkout: &Path, fallback: Option<&str>) -> String {
    crate::config::project_settings::effective_default_branch(
        Some(&crate::config::project_source::ProjectConfigSource::InTree { checkout }),
        fallback,
    )
}

#[derive(Clone, Copy)]
enum NewConfigSource<'a> {
    InTree,
    Workspace {
        home: &'a Path,
        creator: &'a cairn_common::identity::PrincipalRef,
    },
}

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

    let initial_default = if source_kind == ConfigSourceKind::InTree && !input.repo_path.is_empty()
    {
        in_tree_creation_default(Path::new(&input.repo_path), detected_branch.as_deref())
    } else {
        crate::config::project_settings::effective_default_branch(None, detected_branch.as_deref())
    };
    let db_project = insert_with_root(db, clock, &input, &initial_default, source_kind).await?;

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
            let default_branch = initial_default.clone();
            let store_result = tokio::task::spawn_blocking(move || {
                let jj = cairn_core_base::jj::environment_with_binary(jj_binary_path, &config_dir);
                cairn_core_base::jj::coordinate_repository_with_default(
                    &jj,
                    &config_dir,
                    &project_repo,
                    Some(&default_branch),
                )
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

    if let NewConfigSource::Workspace { home, creator } = source {
        let home = home.to_path_buf();
        let creator = creator.clone();
        let project_id = db_project.id.clone();
        let initialized = tokio::task::spawn_blocking(move || {
            use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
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
        if let Err(error) = initialized {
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

    Ok(db_project)
}

fn discarded_note(created: cairn_core_base::project_config_store::CreatedStore) -> String {
    match created.discard() {
        Ok(()) => "; the workspace config store it began was removed".to_string(),
        Err(error) => format!("; the workspace config store it began was retained: {error}"),
    }
}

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

fn detect_default_branch(repo_path: &Path) -> Option<String> {
    detect_default_branch_with_source(repo_path).map(|(branch, _)| branch)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DefaultBranchSource {
    Authoritative,
    CheckedOut,
}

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

    if let Some(stdout) = git_output(repo_path, &["ls-remote", "--symref", "origin", "HEAD"]) {
        if let Some(branch) = parse_ls_remote_symref(&stdout) {
            return Some((branch, DefaultBranchSource::Authoritative));
        }
    }

    if let Some(head) = git_line(&["symbolic-ref", "--short", "refs/remotes/origin/HEAD"]) {
        if let Some(branch) = head.strip_prefix("origin/") {
            if !branch.is_empty() {
                return Some((branch.to_string(), DefaultBranchSource::Authoritative));
            }
        }
    }

    git_line(&["rev-parse", "--abbrev-ref", "HEAD"])
        .filter(|branch| branch != "HEAD")
        .map(|branch| (branch, DefaultBranchSource::CheckedOut))
}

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

#[doc(hidden)]
pub fn parse_ls_remote_symref(stdout: &str) -> Option<String> {
    stdout.lines().find_map(|line| {
        let rest = line.strip_prefix("ref: refs/heads/")?;
        let branch = rest.split_whitespace().next()?.trim();
        (!branch.is_empty()).then(|| branch.to_string())
    })
}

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

pub async fn set_default_branch_db(
    db: &LocalDb,
    store: &crate::orchestrator::JjStoreGuard,
    id: &str,
    branch: &str,
) -> Result<(), CairnError> {
    seed_default_branch_db(db, id, branch).await?;
    let _ = cairn_core_base::jj::declare_origin_authority(store.store_path(), branch);
    Ok(())
}

pub(crate) async fn open_workspace_branches(
    db: &LocalDb,
) -> Result<Vec<(String, Option<String>)>, String> {
    db.query_all(
        format!(
            "SELECT source_branch, head_sha FROM merge_requests
             WHERE project_id = 'workspace' AND status NOT IN ('merged', 'closed')
             UNION SELECT DISTINCT j.branch, NULL FROM jobs j
             WHERE j.project_id = 'workspace' AND TRIM(COALESCE(j.branch, '')) <> ''
               AND {}",
            cairn_db::db_records::LIVE_JOB_PREDICATE
        ),
        (),
        |row| Ok((row.text(0)?, row.opt_text(1)?)),
    )
    .await
    .map_err(|error| format!("read durable workspace heads: {error}"))
}

pub async fn bootstrap_local_workspace(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<(), String> {
    let db = &orch.db.local;
    let project = get_db(db, "workspace")
        .await
        .map_err(|error| format!("read the local Workspace (WS) project: {error}"))?
        .ok_or("the local Workspace (WS) project row is missing")?;
    let backing = Path::new(&project.repo_path);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, backing);
    let action = "Initialize the local workspace coordinate store";
    let result = async {
        let default = project
            .default_branch
            .as_deref()
            .filter(|branch| !branch.is_empty())
            .ok_or("the persisted default branch is missing")?;
        if project.repo_path.is_empty() {
            return Err("the persisted repository path is missing".to_string());
        }
        let _guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                action,
            )
            .await;
        if cairn_vcs::jj::workspace_store_loads(&store) {
            return Ok(());
        }
        let protected = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
            orch,
            &store,
            &[],
            action,
        )
        .await?;
        if !protected.is_empty() {
            return Err(format!(
                "workspace branches require recovery: {}",
                protected.join(", ")
            ));
        }
        let jj = cairn_core_base::jj::environment_with_binary(
            orch.jj_binary_path.clone(),
            &orch.config_dir,
        );
        let durable_heads = open_workspace_branches(db).await?;
        cairn_vcs::jj::bootstrap_workspace_store(&jj, &store, backing, default, &durable_heads)
            .await
    }
    .await;
    result.map_err(|error| {
        format!(
            "{action} for {} ({}) at {}: {error}. Check permissions or restore the workspace store from backup, then restart Cairn.",
            project.name,
            project.key,
            store.display()
        )
    })
}

pub(crate) async fn reconcile_default_branches(orch: &crate::orchestrator::Orchestrator) {
    for db in orch.db.all_dbs().await {
        let projects = match list_db(&db).await {
            Ok(projects) => projects,
            Err(error) => {
                log::warn!("default-branch reconciliation: cannot list projects: {error}");
                continue;
            }
        };
        for project in projects {
            if project.repo_path.is_empty() || !Path::new(&project.repo_path).exists() {
                continue;
            }
            if let Err(error) = reconcile_startup_default_branch(orch, &db, &project.id).await {
                log::warn!("default-branch reconciliation for {}: {error}", project.id);
            }
        }
    }
}

async fn reconcile_startup_default_branch(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<(), String> {
    use crate::orchestrator::{BatchAdmission, StoreLockClass, STORE_LOCK_TIMEOUT};
    use cairn_core_base::project_source_context::ProjectSourceContext;

    let context = ProjectSourceContext::load_in(db, &orch.config_dir, project_id).await?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &context.checkout);
    if context.has_origin(&orch.config_dir)? {
        let branch = context.stored_default_branch();
        let reservation = orch
            .reserve_branches(
                &store,
                &[&branch],
                "startup default-branch reconciliation",
                STORE_LOCK_TIMEOUT,
            )
            .await?;
        let guard = orch
            .acquire_jj_store_lock(
                &store,
                StoreLockClass::Background,
                "startup default-branch reconciliation",
            )
            .await;
        orch.refuse_foreign_reservations(&guard, Some(&reservation))?;
        let _permit = guard
            .branch_write_permit(db, &reservation, project_id, &branch, BatchAdmission::None)
            .await?;
        reconcile_recorded_default_branch(orch, db, project_id, &branch, &guard).await;
    } else {
        let guard = orch
            .acquire_jj_store_lock(
                &store,
                StoreLockClass::Background,
                "startup default-branch reconciliation",
            )
            .await;
        let current = ProjectSourceContext::load_in(db, &orch.config_dir, project_id).await?;
        if current.checkout == context.checkout && !current.has_origin(&orch.config_dir)? {
            let target = current.effective_live_default_branch(&orch.config_dir)?;
            if compare_and_set_default_branch(orch, db, &current, &guard, &target).await? {
                emit_project_settings_changed(orch, project_id);
            }
        }
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct RecordedSettingsVersion {
    branch: String,
    commit: Option<String>,
}

pub(crate) fn emit_project_settings_changed(
    orch: &crate::orchestrator::Orchestrator,
    project_id: &str,
) {
    let _ = orch.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": "project_settings", "project_id": project_id}),
    );
}

pub(crate) async fn announce_recorded_settings(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    project_id: &str,
    guard: &crate::orchestrator::JjStoreGuard,
) {
    let context = match cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        project_id,
    )
    .await
    {
        Ok(context) => context,
        Err(error) => {
            log::debug!("recorded Settings of project {project_id} were not compared: {error}");
            return;
        }
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &context.checkout);
    if store != guard.store_path() || !context.has_origin(&orch.config_dir).unwrap_or(false) {
        return;
    }
    let branch = context.stored_default_branch();
    let commit = cairn_core_base::jj::recorded_default_base(&store, &branch)
        .ok()
        .map(|base| base.commit);
    let version = RecordedSettingsVersion { branch, commit };
    let previous = orch
        .announced_settings
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(project_id.to_string(), version.clone());
    if previous.as_ref() != Some(&version) {
        emit_project_settings_changed(orch, project_id);
    }
}

pub fn validate_recorded_default_target(
    context: &cairn_core_base::project_source_context::ProjectSourceContext,
    home: &Path,
    target: &str,
) -> Result<(), String> {
    if !super::inspection::valid_branch(target) {
        return Err(format!("invalid default branch name `{target}`"));
    }
    let destination = context.recorded_origin_config(home, target)?.settings()?;
    if let Some(other) = destination
        .default_branch
        .as_deref()
        .filter(|other| *other != target)
    {
        return Err(format!("`{target}@origin` declares `{other}` as its default branch; a destination must declare itself or no branch"));
    }
    Ok(())
}

pub fn recorded_default_branch_refusal(
    context: &cairn_core_base::project_source_context::ProjectSourceContext,
    home: &Path,
    settings: &crate::config::project_settings::ProjectSettingsFile,
) -> Option<String> {
    let target = settings.default_branch.as_deref()?;
    match context.has_origin(home) {
        Ok(false) => None,
        Err(error) => Some(error),
        Ok(true) => recorded_default_branch_target(context, home, target).err(),
    }
}

fn recorded_default_branch_target(
    context: &cairn_core_base::project_source_context::ProjectSourceContext,
    home: &Path,
    target: &str,
) -> Result<Option<String>, String> {
    let current = context.stored_default_branch();
    if target == current {
        return Ok(None);
    }
    validate_recorded_default_target(context, home, target)
        .map_err(|error| format!("`{current}@origin` declares `{target}`: {error}"))?;
    Ok(Some(target.to_string()))
}

#[doc(hidden)]
pub async fn reconcile_recorded_default_branch(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    project_id: &str,
    recorded_branch: &str,
    guard: &crate::orchestrator::JjStoreGuard,
) {
    let result = async {
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            db,
            &orch.config_dir,
            project_id,
        )
        .await?;
        if !context.has_origin(&orch.config_dir)?
            || cairn_core_base::jj::project_store_dir(&orch.config_dir, &context.checkout)
                != guard.store_path()
        {
            return Ok::<_, String>(());
        }
        let branch = context.stored_default_branch();
        cairn_core_base::jj::declare_origin_authority(guard.store_path(), &branch)?;
        if branch != recorded_branch {
            return Ok(());
        }
        let current = context.live_config(&orch.config_dir)?.settings()?;
        if let Some(declared) = current.default_branch.as_deref() {
            if let Some(target) =
                recorded_default_branch_target(&context, &orch.config_dir, declared)?
            {
                compare_and_set_default_branch(orch, db, &context, guard, &target).await?;
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        log::warn!("default-branch reconciliation refused for project {project_id} on `{recorded_branch}@origin`: {error}");
    }
    announce_recorded_settings(orch, db, project_id, guard).await;
}

async fn compare_and_set_default_branch(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    context: &cairn_core_base::project_source_context::ProjectSourceContext,
    guard: &crate::orchestrator::JjStoreGuard,
    target: &str,
) -> Result<bool, String> {
    let stored = context.stored_default_branch.as_deref();
    if stored == Some(target) {
        return Ok(false);
    }
    let change = db
        .execute(
            "UPDATE projects SET default_branch = ?1
         WHERE id = ?2 AND default_branch IS ?3 AND repo_path = ?4 AND config_source = ?5",
            cairn_db::turso::params![
                target,
                context.project_id.as_str(),
                stored,
                context.checkout.to_string_lossy().as_ref(),
                context.kind().as_str(),
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
    if change == 0 {
        return Err("the project row changed during default-branch reconciliation".to_string());
    }
    orch.context_lists.forget_project_sources();
    cairn_core_base::jj::declare_origin_authority(guard.store_path(), target)?;
    log::info!(
        "default-branch reconciliation changed project {} from {stored:?} to `{target}`",
        context.project_id
    );
    Ok(true)
}

pub async fn delete_db(db: &LocalDb, id: &str, device_id: &str) -> Result<bool, CairnError> {
    cairn_core_base::projects::migrate::sweep_project_by_id(db, id, device_id)
        .await?
        .ok_or_else(|| CairnError::NotFound {
            entity: "project",
            id: id.to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    use cairn_core_base::projects::crud::create_db;
    use cairn_core_base::services::Clock;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;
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
        orchestrator_emitting(db, Arc::default())
    }

    fn orchestrator_emitting(
        db: LocalDb,
        emitter: Arc<cairn_core_base::services::testing::CapturingEmitter>,
    ) -> crate::orchestrator::Orchestrator {
        let root = tempdir().unwrap().keep();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
            Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new()
                    .with_emitter(emitter)
                    .build(),
            ),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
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

    #[tokio::test]
    async fn reconcile_default_branches_reads_recorded_origin_and_refuses_unsafe_switches() {
        use cairn_core_base::jj;

        let Some(binary) = jj::testing::jj_bin() else {
            return;
        };
        let root = tempdir().unwrap();
        let publisher = root.path().join("publisher");
        let origin = root.path().join("origin");
        let checkout = root.path().join("checkout");
        std::fs::create_dir(&publisher).unwrap();
        git_stdout(&publisher, &["init", "-q", "-b", "main"]);
        git_stdout(&publisher, &["config", "user.name", "Test"]);
        git_stdout(
            &publisher,
            &["config", "user.email", "test@example.invalid"],
        );
        std::fs::write(publisher.join("initial"), "initial\n").unwrap();
        git_stdout(&publisher, &["add", "initial"]);
        git_stdout(&publisher, &["commit", "-qm", "initial"]);
        git_stdout(
            &publisher,
            &["clone", "-q", "--bare", ".", origin.to_str().unwrap()],
        );
        git_stdout(
            &publisher,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        git_stdout(
            root.path(),
            &[
                "clone",
                "-q",
                origin.to_str().unwrap(),
                checkout.to_str().unwrap(),
            ],
        );
        git_stdout(&checkout, &["switch", "-qc", "feature"]);
        std::fs::create_dir(checkout.join(".cairn")).unwrap();
        let planted = checkout.join(".cairn/config.yaml");
        std::fs::write(&planted, "defaultBranch: planted\n").unwrap();
        let before_head = git_stdout(&checkout, &["rev-parse", "HEAD"]);
        let before_index = git_stdout(&checkout, &["ls-files", "--stage"]);
        let db = migrated_db().await;
        create_db(
            &db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some("p".to_string()),
                name: "p".to_string(),
                key: "p".to_string(),
                repo_path: checkout.to_string_lossy().into_owned(),
            },
        )
        .await
        .unwrap();
        let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
        let orch = orchestrator_emitting(db, emitter.clone());
        let announced = || {
            let events = emitter.events_named("config-changed");
            assert!(events.iter().all(|event| *event
                == serde_json::json!({"entity_type": "project_settings", "project_id": "p"})));
            events.len()
        };
        let db = &orch.db.local;
        let jj = jj::environment_with_binary(binary, &orch.config_dir);
        let store = jj::project_store_dir(&orch.config_dir, &checkout);
        jj::ensure_project_store_with_default(&jj, &store, &checkout, Some("main")).unwrap();
        let read_branch = || get_db(db, "p");
        let record = |branch| {
            let tip = jj::fetch_origin_observation(&store, branch)
                .unwrap()
                .unwrap();
            jj::record_default_origin_observation(&jj, &store, branch, &tip).unwrap();
        };
        let publish = |branch, bytes| {
            std::fs::create_dir_all(publisher.join(".cairn")).unwrap();
            std::fs::write(publisher.join(".cairn/config.yaml"), bytes).unwrap();
            git_stdout(&publisher, &["add", ".cairn"]);
            git_stdout(&publisher, &["commit", "-qm", "config"]);
            git_stdout(&publisher, &["push", "-q", "origin", branch]);
        };
        let assert_branch = |branch: &str, row: DbProject| {
            assert_eq!(row.default_branch.as_deref(), Some(branch));
        };

        record("main");
        reconcile_default_branches(&orch).await;
        assert_branch("main", read_branch().await.unwrap().unwrap());
        publish("main", "defaultBranch: release\n");
        record("main");
        reconcile_default_branches(&orch).await;
        assert_branch("main", read_branch().await.unwrap().unwrap());

        git_stdout(&publisher, &["switch", "-qc", "release"]);
        publish("release", "defaultBranch: main\n");
        record("release");
        reconcile_default_branches(&orch).await;
        assert_branch("main", read_branch().await.unwrap().unwrap());

        publish("release", "defaultBranch: [broken]\n");
        record("release");
        reconcile_default_branches(&orch).await;
        assert_branch("main", read_branch().await.unwrap().unwrap());

        publish("release", "defaultBranch: release\n");
        record("release");
        reconcile_default_branches(&orch).await;
        assert_branch("release", read_branch().await.unwrap().unwrap());

        git_stdout(&publisher, &["switch", "-qc", "next"]);
        publish("next", "# no default declaration\n");
        record("next");
        git_stdout(&publisher, &["switch", "-q", "release"]);
        publish("release", "defaultBranch: next\n");
        let stale = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            db,
            &orch.config_dir,
            "p",
        )
        .await
        .unwrap();
        let guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Background,
                "record test origin",
            )
            .await;
        let before = announced();
        reconcile_recorded_default_branch(&orch, db, "p", "release", &guard).await;
        assert_branch("release", read_branch().await.unwrap().unwrap());
        assert_eq!(announced(), before, "nothing was recorded");
        record("release");
        reconcile_recorded_default_branch(&orch, db, "p", "release", &guard).await;
        assert_branch("next", read_branch().await.unwrap().unwrap());
        assert_eq!(announced(), before + 1, "commit and row change once");
        record("release");
        reconcile_recorded_default_branch(&orch, db, "p", "release", &guard).await;
        assert_eq!(announced(), before + 1, "another branch is not in force");

        git_stdout(&publisher, &["switch", "-q", "next"]);
        publish("next", "setupCommands: [");
        git_stdout(&checkout, &["fetch", "-q", "origin"]);
        let import = || {
            let (jj, store) = (jj.clone(), store.clone());
            move || jj::import_git(&jj, &store)
        };
        let (guard, ()) = orch
            .bracket_store_mutation(guard, None, db.clone(), "p", import())
            .await
            .unwrap();
        assert_eq!(
            jj::recorded_default_base(&store, "next").unwrap().commit,
            git_stdout(&publisher, &["rev-parse", "HEAD"])
        );
        assert_eq!(announced(), before + 2, "a plain import moved the record");
        let (guard, ()) = orch
            .bracket_store_mutation(guard, None, db.clone(), "p", import())
            .await
            .unwrap();
        reconcile_recorded_default_branch(&orch, db, "p", "next", &guard).await;
        assert_eq!(announced(), before + 2, "the record did not move again");
        assert!(
            compare_and_set_default_branch(&orch, db, &stale, &guard, "main")
                .await
                .is_err()
        );
        assert_branch("next", read_branch().await.unwrap().unwrap());
        assert_eq!(git_stdout(&checkout, &["rev-parse", "HEAD"]), before_head);
        assert_eq!(
            git_stdout(&checkout, &["ls-files", "--stage"]),
            before_index
        );
        assert_eq!(
            std::fs::read_to_string(planted).unwrap(),
            "defaultBranch: planted\n"
        );
    }

    #[tokio::test]
    async fn reconcile_default_branches_mirrors_a_declared_default() {
        let db = migrated_db().await;
        let local = tempdir().unwrap();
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
        let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
        let orch = orchestrator_emitting(db, emitter.clone());

        reconcile_default_branches(&orch).await;
        let after = get_db(&orch.db.local, "p3").await.unwrap().unwrap();
        assert_eq!(after.default_branch.as_deref(), Some("develop"));
        reconcile_default_branches(&orch).await;
        assert_eq!(
            emitter.events_named("config-changed"),
            [serde_json::json!({"entity_type": "project_settings", "project_id": "p3"})]
        );
    }

    #[tokio::test]
    async fn reconcile_default_branches_ignores_checked_out_branch_fallback() {
        let db = migrated_db().await;
        let repo = tempdir().unwrap();
        run_git(&["init", "-q", "-b", "feature"], repo.path()).unwrap();
        run_git(&["config", "user.email", "t@e.com"], repo.path()).unwrap();
        run_git(&["config", "user.name", "T"], repo.path()).unwrap();
        std::fs::write(repo.path().join("f.txt"), "x\n").unwrap();
        run_git(&["add", "-A"], repo.path()).unwrap();
        run_git(&["commit", "-q", "-m", "init"], repo.path()).unwrap();
        let repo_path = repo.path().to_string_lossy().to_string();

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
