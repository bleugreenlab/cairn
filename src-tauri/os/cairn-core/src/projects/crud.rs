use crate::db_records::DbProject;
use crate::error::CairnError;
use crate::models::CreateProject;
use cairn_config::project_source::ConfigSourceKind;
use cairn_core_base::projects::crud::{
    create_db_with_default_branch, get_db, list_db, seed_default_branch_db,
};
use cairn_core_base::services::Clock;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::path::Path;

#[derive(Clone, Copy)]
pub struct StoreInit<'a> {
    pub jj_binary_path: &'a str,
    pub config_dir: &'a Path,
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
        let durable_heads = db
            .query_all(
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
            .map_err(|error| format!("read durable workspace heads: {error}"))?;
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
        let effective = crate::config::project_settings::effective_default_branch(
            Some(&context.source()),
            (!stored.is_empty()).then_some(stored.as_str()),
        );
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
        let declared =
            crate::config::project_settings::load_project_settings_read_only(&context.source())
                .default_branch;
        let target = match declared {
            Some(declared) => declared,
            None => {
                let Some((detected, source)) = detect_default_branch_with_source(repo_path) else {
                    let _ = cairn_core_base::jj::declare_origin_authority(&store, &effective);
                    continue;
                };
                // WHY: Startup may find the checkout on a feature branch; only remote-default evidence may replace the stored default.
                if source != DefaultBranchSource::Authoritative {
                    let _ = cairn_core_base::jj::declare_origin_authority(&store, &effective);
                    continue;
                }
                detected
            }
        };
        if target == stored {
            let _ = cairn_core_base::jj::declare_origin_authority(&store, &target);
            continue;
        }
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

    use cairn_core_base::projects::crud::{create_db, seed_workspace_project_db};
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
        let root = tempdir().unwrap().keep();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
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
        (remote, local)
    }

    #[tokio::test]
    async fn reconcile_default_branches_corrects_stale_main_and_is_idempotent() {
        let db = migrated_db().await;
        let (_remote, local) = remote_and_local_repos("staging");
        let local_path = local.path().to_string_lossy().to_string();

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

        reconcile_default_branches(&orch).await;
        let again = get_db(&orch.db.local, "p").await.unwrap().unwrap();
        assert_eq!(again.default_branch.as_deref(), Some("staging"));
    }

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
