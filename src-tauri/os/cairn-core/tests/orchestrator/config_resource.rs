use cairn_core::internal::orchestrator::config_resource::project_paths_from_db;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;
use tempfile::tempdir;

#[tokio::test]
async fn project_paths_from_db_excludes_workspace_project() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("cairn.db"))
        .await
        .unwrap();
    db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES ('workspace', 'default', 'Workspace', 'CANON', '/tmp/cairn', 1, 1, 1)",
                    (),
                ).await?;
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES ('project', 'default', 'Project', 'proj', '/tmp/project', 1, 1, 0)",
                    (),
                ).await?;
                Ok(())
            })
        }).await.unwrap();

    let paths: Vec<(String, std::path::PathBuf)> = project_paths_from_db(Arc::new(db))
        .await
        .unwrap()
        .into_iter()
        .map(|(id, _name, path)| (id, path))
        .collect();
    assert_eq!(
        paths,
        vec![(
            "project".to_string(),
            std::path::PathBuf::from("/tmp/project")
        )]
    );
}

#[tokio::test]
async fn workspace_agent_lifecycle_commits_only_touched_file() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core::models::{CreateAgentConfig, UpdateAgentConfig};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::path::Path;
    use std::sync::Arc;

    fn git(args: &[&str], dir: &Path) -> std::process::Output {
        cairn_core::internal::env::git()
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap()
    }
    fn porcelain(dir: &Path) -> String {
        String::from_utf8_lossy(&git(&["status", "--porcelain"], dir).stdout)
            .trim()
            .to_string()
    }

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    assert!(git(&["init", "-b", "main", "-q"], &config_dir)
        .status
        .success());
    std::fs::write(config_dir.join("settings.yaml"), "tiers: [sm]\n").unwrap();

    let db = LocalDb::open_migrated_for_test(root.join("test.db"))
        .await
        .unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    orch.create_agent_config(
        CreateAgentConfig {
            id: "planner".to_string(),
            read_only: false,
            name: "Planner".to_string(),
            description: "Plans things".to_string(),
            prompt: "Plan.".to_string(),
            models: Vec::new(),
            workspace_id: Some("default".to_string()),
            project_id: None,
            skills: None,
            fence: None,
            network: None,
            allowed_mcp_servers: None,
            sandbox: None,
            on_escape: None,
            icon: None,
        },
        None,
    )
    .unwrap();
    let status = porcelain(&config_dir);
    assert!(
        status.contains("settings.yaml"),
        "unrelated settings.yaml must stay dirty: {status:?}"
    );
    assert!(
        !status.contains("planner.md"),
        "the new agent file must be committed: {status:?}"
    );

    orch.update_agent_config(
        "planner",
        UpdateAgentConfig {
            description: Some("Plans better".to_string()),
            ..Default::default()
        },
        None,
        None,
        None,
    )
    .unwrap();
    assert!(porcelain(&config_dir).contains("settings.yaml"));

    orch.delete_agent_config("planner", None, None, None)
        .unwrap();
    let status = porcelain(&config_dir);
    assert!(
        status.contains("settings.yaml") && !status.contains("planner.md"),
        "delete should commit only the agent file: {status:?}"
    );
}

#[tokio::test]
async fn workspace_to_project_move_refuses_without_changing_either_side() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core::models::{CreateAgentConfig, UpdateAgentConfig};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::path::Path;
    use std::sync::Arc;

    fn git(args: &[&str], dir: &Path) -> std::process::Output {
        cairn_core::internal::env::git()
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap()
    }
    fn rev(dir: &Path, r: &str) -> String {
        String::from_utf8_lossy(&git(&["rev-parse", r], dir).stdout)
            .trim()
            .to_string()
    }
    fn origin_ref(origin: &Path, branch: &str) -> Option<String> {
        let out = git(
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("refs/heads/{branch}"),
            ],
            origin,
        );
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
    }
    fn init_repo(dir: &Path) {
        assert!(git(&["init", "-b", "main", "-q"], dir).status.success());
    }
    fn init_bare(dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        assert!(git(&["init", "-b", "main", "--bare", "-q"], dir)
            .status
            .success());
    }
    fn set_origin(repo: &Path, origin: &Path) {
        assert!(
            git(&["remote", "add", "origin", origin.to_str().unwrap()], repo)
                .status
                .success()
        );
    }

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    init_repo(&config_dir);
    let ws_origin = root.join("ws-origin.git");
    init_bare(&ws_origin);
    set_origin(&config_dir, &ws_origin);

    let project_repo = root.join("project");
    std::fs::create_dir_all(&project_repo).unwrap();
    init_repo(&project_repo);
    let proj_origin = root.join("proj-origin.git");
    init_bare(&proj_origin);
    set_origin(&project_repo, &proj_origin);

    let db = LocalDb::open_migrated_for_test(root.join("test.db"))
        .await
        .unwrap();
    let repo_path = project_repo.to_str().unwrap().to_string();
    db.write(move |conn| {
            let repo_path = repo_path.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES ('project', 'default', 'Project', 'proj', ?1, 1, 1, 0)",
                    (repo_path.as_str(),),
                ).await?;
                Ok(())
            })
        }).await.unwrap();

    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    orch.create_agent_config(
        CreateAgentConfig {
            id: "planner".to_string(),
            read_only: false,
            name: "Planner".to_string(),
            description: "Plans things".to_string(),
            prompt: "Plan.".to_string(),
            models: Vec::new(),
            workspace_id: Some("default".to_string()),
            project_id: None,
            skills: None,
            fence: None,
            network: None,
            allowed_mcp_servers: None,
            sandbox: None,
            on_escape: None,
            icon: None,
        },
        None,
    )
    .unwrap();

    let source = config_dir.join("agents/planner.md");
    let original = std::fs::read(&source).unwrap();
    let ws_head = rev(&config_dir, "HEAD");
    for _ in 0..120 {
        if origin_ref(&ws_origin, "main").as_deref() == Some(ws_head.as_str()) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert_eq!(
        origin_ref(&ws_origin, "main").as_deref(),
        Some(ws_head.as_str())
    );
    let ws_origin_before = origin_ref(&ws_origin, "main");
    let error = orch
        .update_agent_config(
            "planner",
            UpdateAgentConfig {
                project_id: Some(Some("project".to_string())),
                ..Default::default()
            },
            Some("project"),
            None,
            None,
        )
        .unwrap_err();
    assert!(error.to_string().contains("reviewed branch"), "{error}");
    assert_eq!(std::fs::read(&source).unwrap(), original);
    assert!(!project_repo.join(".cairn/agents/planner.md").exists());
    assert_eq!(rev(&config_dir, "HEAD"), ws_head);
    assert!(!git(&["rev-parse", "--verify", "HEAD"], &project_repo)
        .status
        .success());
    assert_eq!(origin_ref(&ws_origin, "main"), ws_origin_before);
    assert!(origin_ref(&proj_origin, "main").is_none());
}

mod context_lists {
    use cairn_core::config::library::{test_support, trust, LibraryKind, ProjectTrust};
    use cairn_core::internal::orchestrator::config_resource::{forget_warned, warn_invalid_once};
    use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core::models::CreateAgentConfig;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    const AGENT: &str = "---\nname: Planner\ndescription: plans\ntools: Read\n---\n\nprompt";

    struct Fixture {
        _temp: tempfile::TempDir,
        config_dir: PathBuf,
        project: PathBuf,
        orch: Orchestrator,
    }

    impl Fixture {
        async fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let config_dir = temp.path().join("config");
            let project = temp.path().join("project");
            test_support::write_item(&config_dir, LibraryKind::Agent, "planner", AGENT);
            test_support::write_item(
                &config_dir,
                LibraryKind::Skill,
                "writer",
                "---\nname: writer\ndescription: Writes\n---\n\nWrite.",
            );
            test_support::write_item(
                &test_support::project_root(&project),
                LibraryKind::Agent,
                "local",
                &AGENT.replace("Planner", "Local"),
            );

            let db = LocalDb::open_migrated_for_test(temp.path().join("test.db"))
                .await
                .unwrap();
            let repo_path = project.to_string_lossy().into_owned();
            db.write(move |conn| {
                    let repo_path = repo_path.clone();
                    Box::pin(async move {
                        conn.execute(
                            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                             VALUES ('p1', 'default', 'Proj', 'proj', ?1, 1, 1, 0)",
                            (repo_path.as_str(),),
                        )
                        .await?;
                        Ok(())
                    })
                })
                .await
                .unwrap();
            cairn_core::config::trust_for_test(&project, "proj");

            let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
            let db = Arc::new(DbState::new(Arc::new(db), search));
            let services = Arc::new(TestServicesBuilder::new().build());
            let orch = OrchestratorBuilder::new(
                db,
                services,
                config_dir.clone(),
                cairn_core::surface_testing::surface_ports(),
            )
            .build();
            Self {
                _temp: temp,
                config_dir,
                project,
                orch,
            }
        }

        fn settle(&self) {
            let old = filetime::FileTime::from_system_time(
                std::time::SystemTime::now() - std::time::Duration::from_secs(3600),
            );
            for root in [&self.config_dir, &self.project] {
                for path in walk(root) {
                    filetime::set_file_mtime(&path, old).unwrap();
                }
            }
        }

        fn agent_ids(&self) -> Vec<String> {
            self.orch
                .list_agents_for_context("p1")
                .unwrap()
                .into_iter()
                .map(|agent| agent.id)
                .collect()
        }

        fn fills(&self) -> u64 {
            self.orch.context_lists.lists.fills()
        }

        fn warm(&self) {
            self.settle();
            self.agent_ids();
            let filled = self.fills();
            self.agent_ids();
            assert_eq!(self.fills(), filled, "a settled listing is kept");
        }
    }

    fn walk(root: &Path) -> Vec<PathBuf> {
        let mut paths = vec![root.to_path_buf()];
        if root.is_dir() {
            for entry in std::fs::read_dir(root).unwrap().flatten() {
                paths.extend(walk(&entry.path()));
            }
        }
        paths
    }

    #[tokio::test]
    async fn repeat_listings_do_no_work_until_a_projects_row_changes() {
        let f = Fixture::new().await;
        f.settle();
        for _ in 0..3 {
            assert_eq!(f.agent_ids(), ["local", "planner"]);
            assert_eq!(f.orch.list_skills_for_context("p1").unwrap().len(), 1);
        }
        let cache = &f.orch.context_lists;
        assert_eq!(f.fills(), 2, "one walk per kind");
        assert_eq!(cache.source_lookups.load(Ordering::Relaxed), 1);
        assert_eq!(cache.migrations.load(Ordering::Relaxed), 1);

        f.orch
            .services
            .emitter
            .emit(
                "db-change",
                serde_json::json!({"table": "projects", "action": "update"}),
            )
            .unwrap();
        assert_eq!(f.agent_ids(), ["local", "planner"]);
        assert_eq!(cache.source_lookups.load(Ordering::Relaxed), 2);
        assert_eq!(f.fills(), 2);
        assert_eq!(cache.migrations.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn every_change_to_a_listing_input_reaches_the_next_listing() {
        let f = Fixture::new().await;

        f.warm();
        f.orch
            .create_agent_config(
                CreateAgentConfig {
                    id: "helper".to_string(),
                    read_only: false,
                    name: "Helper".to_string(),
                    description: "Helps".to_string(),
                    prompt: "Help.".to_string(),
                    models: Vec::new(),
                    workspace_id: Some("default".to_string()),
                    project_id: None,
                    skills: None,
                    fence: None,
                    network: None,
                    allowed_mcp_servers: None,
                    sandbox: None,
                    on_escape: None,
                    icon: None,
                },
                None,
            )
            .unwrap();
        assert!(f.agent_ids().contains(&"helper".to_string()), "created");

        let stale = f.orch.delete_agent_config("helper", Some("p1"), None, None);
        assert!(stale.unwrap_err().contains("not found in project proj"));
        assert!(f.agent_ids().contains(&"helper".to_string()), "kept");

        f.warm();
        f.orch
            .delete_agent_config("helper", None, Some("default"), None)
            .unwrap();
        assert!(!f.agent_ids().contains(&"helper".to_string()), "deleted");

        f.warm();
        std::fs::write(
            cairn_config::agent_pins::pins_path(&f.config_dir),
            "agents:\n  planner:\n    icon: rocket\n",
        )
        .unwrap();
        let planner = f
            .orch
            .list_agents_for_context("p1")
            .unwrap()
            .into_iter()
            .find(|agent| agent.id == "planner")
            .unwrap();
        assert_eq!(planner.icon.as_deref(), Some("rocket"), "pinned");

        f.warm();
        let source = cairn_core::config::project_source::ProjectConfigSource::InTree {
            checkout: &f.project,
        };
        let mut settings =
            cairn_core::config::project_settings::load_project_settings_read_only(&source);
        settings
            .contextual_packages
            .get_or_insert_default()
            .disable(
                cairn_core::config::contextual_packages::ContextualPackageRef {
                    kind: cairn_core::config::contextual_packages::ContextualPackageKind::Agent,
                    id: "planner".to_string(),
                },
            );
        cairn_core::config::project_settings::save_project_settings(&source, &settings).unwrap();
        assert_eq!(f.agent_ids(), ["local"], "disabled by the project");

        f.warm();
        test_support::install_pack_lock(&f.config_dir, "extras", &[]);
        test_support::write_item(
            &test_support::pack_root(&f.config_dir, "extras"),
            LibraryKind::Agent,
            "packer",
            &AGENT.replace("Planner", "Packer"),
        );
        assert_eq!(f.agent_ids(), ["local", "packer"], "installed by a pack");

        f.warm();
        trust::set(&f.project, "proj", ProjectTrust::Untrusted);
        assert_eq!(f.agent_ids(), ["packer"], "trust revoked");
        trust::set(&f.project, "proj", ProjectTrust::Trusted);
        assert_eq!(f.agent_ids(), ["local", "packer"], "trust granted");

        f.warm();
        test_support::write_item(
            &test_support::project_root(&f.project),
            LibraryKind::Agent,
            "local",
            &AGENT.replace("Planner", "Zeta"),
        );
        let names: Vec<String> = f
            .orch
            .list_agents_for_context("p1")
            .unwrap()
            .into_iter()
            .map(|agent| agent.name)
            .collect();
        assert_eq!(names, ["Packer", "Zeta"], "edited by hand");
    }

    #[test]
    fn an_invalid_config_is_warned_about_once_per_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agents").join("broken.md");
        assert!(warn_invalid_once("agent", &path, "bad frontmatter"));
        assert!(!warn_invalid_once("agent", &path, "bad frontmatter"));
        assert!(
            warn_invalid_once("agent", &path, "another error"),
            "a new error is news"
        );
        forget_warned(std::slice::from_ref(&path));
        assert!(
            warn_invalid_once("agent", &path, "another error"),
            "breaking a file that loaded cleanly is news again"
        );
    }

    #[tokio::test]
    async fn a_broken_agent_is_reported_every_time_and_warned_once() {
        let f = Fixture::new().await;
        let broken = test_support::write_item(
            &f.config_dir,
            LibraryKind::Agent,
            "broken",
            "---\nname: [unclosed\n---\n",
        );
        let mut errors = Vec::new();
        for _ in 0..3 {
            assert_eq!(f.agent_ids(), ["local", "planner"]);
            let invalid = f
                .orch
                .list_invalid_configs(None, Some("p1"), Some("agent"))
                .unwrap();
            let invalid = f
                .orch
                .list_invalid_configs(Some("default"), None, Some("agent"))
                .unwrap()
                .into_iter()
                .chain(invalid)
                .find(|config| Path::new(&config.path) == broken)
                .expect("the broken agent is reported");
            errors.push(invalid.error);
        }
        errors.dedup();
        assert_eq!(errors.len(), 1, "one error for one unchanged file");
        assert!(
            !warn_invalid_once("agent", &broken, &errors[0]),
            "the listings already warned about it"
        );
    }
}
