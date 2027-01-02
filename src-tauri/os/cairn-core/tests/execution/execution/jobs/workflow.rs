use cairn_core::execution::jobs::workflow::{
    current_run_status, delete_workflow_run_row, load_all_workflow_run_rows,
    persist_workflow_run_row, prepare_workflow_run, redispatch_crashed_workflows,
    redispatch_package, reset_run_for_redispatch, workflow_run_record_exists,
    CreateWorkflowRunInput, WorkflowRunRow,
};
use cairn_core::execution::jobs::CallBranchPolicy;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

mod retention_tests;

mod redispatch_tests {
    use super::*;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    async fn migrated_db() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("wf-redispatch.db"))
            .await
            .unwrap();
        db
    }

    fn sample_row() -> WorkflowRunRow {
        WorkflowRunRow {
            run_id: "wf-run".to_string(),
            job_id: "j-wf".to_string(),
            session_id: Some("sess".to_string()),
            workflow_id: "deep-research".to_string(),
            project_id: "p".to_string(),
            execution_id: Some("e".to_string()),
            anchor_branch: Some("agent/prj-9-parent".to_string()),
            branch_mode: "inherit".to_string(),
            package_path: "/wf".to_string(),
            script_path: "/wf/main.ts".to_string(),
            args_json: "{\"q\":1}".to_string(),
            output_name: "return".to_string(),
            node_path: Some("/repo/node_modules".to_string()),
        }
    }

    async fn turn_state(db: &LocalDb, turn_id: &str) -> Option<String> {
        let turn_id = turn_id.to_string();
        db.read(|conn| {
            let turn_id = turn_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT state FROM turns WHERE id = ?1", (turn_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn seed_crashed_run(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',4,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-wf','e','i','p','running','flow','Flow','workflow',1,1)",
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-wf',1,1)",
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) \
             VALUES ('wf-run','j-wf','i','crashed',1,1)",
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, \
             start_reason, created_at, updated_at) \
             VALUES ('t-run','sess','wf-run','j-wf',1,'running','initial',1,1)",
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, \
             start_reason, created_at, updated_at) \
             VALUES ('t-pend','sess',NULL,'j-wf',2,'pending','dependency_unblock',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("sweep.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = crate::execution::armed(
            OrchestratorBuilder::new(
                db,
                Arc::new(
                    TestServicesBuilder::new()
                        .with_git(cairn_core_base::services::RealGitClient)
                        .build(),
                ),
                tempfile::tempdir().unwrap().keep(),
                cairn_core::surface_testing::surface_ports(),
            )
            .build(),
        );
        (orch, local)
    }

    async fn seed_chain(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',9,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn seed_terminal_run(
        db: &LocalDb,
        tag: &str,
        status: &str,
        exit_reason: Option<&str>,
        with_run: bool,
    ) {
        let job = format!("job-{tag}");
        if with_run {
            db.execute(
                format!(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('{job}','e','i','p','running','{tag}','{tag}','workflow',1,1)"
                ),
                (),
            )
            .await
            .unwrap();
            db.execute(
                format!("INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess-{tag}','{job}',1,1)"),
                (),
            )
            .await
            .unwrap();
            let er = exit_reason.map_or("NULL".to_string(), |r| format!("'{r}'"));
            db.execute(
                format!("INSERT INTO runs (id, job_id, issue_id, status, exit_reason, created_at, updated_at) VALUES ('{tag}','{job}','i','{status}',{er},1,1)"),
                (),
            )
            .await
            .unwrap();
        }
        let row = WorkflowRunRow {
            run_id: tag.to_string(),
            job_id: job,
            session_id: Some(format!("sess-{tag}")),
            workflow_id: "deep-research".to_string(),
            project_id: "p".to_string(),
            execution_id: Some("e".to_string()),
            anchor_branch: Some("main".to_string()),
            branch_mode: "none".to_string(),
            package_path: "/wf".to_string(),
            script_path: "/wf/main.ts".to_string(),
            args_json: "{}".to_string(),
            output_name: "return".to_string(),
            node_path: None,
        };
        persist_workflow_run_row(db, &row).await.unwrap();
    }

    #[tokio::test]
    async fn startup_sweep_preserves_restartable_terminal_records_and_prunes_the_rest() {
        let (orch, db) = orch_with_db().await;
        seed_chain(&db).await;
        seed_terminal_run(&db, "wf-stop", "exited", Some("user_stop"), true).await;
        seed_terminal_run(&db, "wf-fail", "failed", None, true).await;
        seed_terminal_run(&db, "wf-done", "exited", None, true).await;
        seed_terminal_run(&db, "wf-missing", "exited", None, false).await;

        redispatch_crashed_workflows(&orch).await;

        let rows = load_all_workflow_run_rows(&db).await.unwrap();
        let ids: std::collections::HashSet<&str> = rows.iter().map(|r| r.run_id.as_str()).collect();
        assert!(
            ids.contains("wf-stop"),
            "a stopped workflow's record must survive the sweep for Restart"
        );
        assert!(
            ids.contains("wf-fail"),
            "a failed workflow's record must survive the sweep for Restart"
        );
        assert!(
            !ids.contains("wf-done"),
            "a cleanly-completed leftover is dropped"
        );
        assert!(
            !ids.contains("wf-missing"),
            "a stale missing-run record is dropped"
        );
        assert_eq!(
            current_run_status(&db, "wf-stop").await.unwrap().as_deref(),
            Some("exited")
        );
    }

    #[tokio::test]
    async fn workflow_run_row_roundtrips_and_deletes() {
        let db = migrated_db().await;
        persist_workflow_run_row(&db, &sample_row()).await.unwrap();
        let rows = load_all_workflow_run_rows(&db).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, "wf-run");
        assert_eq!(rows[0].script_path, "/wf/main.ts");
        assert_eq!(rows[0].project_id, "p");
        assert_eq!(rows[0].execution_id.as_deref(), Some("e"));
        assert_eq!(rows[0].anchor_branch.as_deref(), Some("agent/prj-9-parent"));
        assert_eq!(rows[0].branch_mode, "inherit");
        assert_eq!(rows[0].package_path, "/wf");
        assert_eq!(rows[0].args_json, "{\"q\":1}");
        assert_eq!(rows[0].node_path.as_deref(), Some("/repo/node_modules"));
        delete_workflow_run_row(&db, "wf-run").await.unwrap();
        assert!(load_all_workflow_run_rows(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn workflow_run_record_exists_tracks_the_row_by_job() {
        let db = migrated_db().await;
        persist_workflow_run_row(&db, &sample_row()).await.unwrap();
        assert!(workflow_run_record_exists(&db, "j-wf").await.unwrap());
        assert!(!workflow_run_record_exists(&db, "j-other").await.unwrap());
        delete_workflow_run_row(&db, "wf-run").await.unwrap();
        assert!(!workflow_run_record_exists(&db, "j-wf").await.unwrap());
    }

    #[tokio::test]
    async fn reset_terminalizes_turns_and_resets_run() {
        let db = migrated_db().await;
        seed_crashed_run(&db).await;
        reset_run_for_redispatch(&db, "wf-run", "j-wf", "sess", "t-next")
            .await
            .unwrap();
        assert_eq!(turn_state(&db, "t-next").await.as_deref(), Some("pending"));
        assert_eq!(
            current_run_status(&db, "wf-run").await.unwrap().as_deref(),
            Some("starting")
        );
        assert_eq!(
            turn_state(&db, "t-run").await.as_deref(),
            Some("interrupted")
        );
        assert_eq!(turn_state(&db, "t-pend").await.as_deref(), Some("failed"));
    }

    async fn job_status(db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        db.read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn exec_status(db: &LocalDb, exec_id: &str) -> Option<String> {
        let exec_id = exec_id.to_string();
        db.read(move |conn| {
            let exec_id = exec_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status FROM executions WHERE id = ?1",
                        (exec_id.as_str(),),
                    )
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn seed_standalone_workflow(db: &LocalDb, turn: &str, with_artifact: bool) {
        let contract = serde_json::to_string(
            &cairn_core::execution::delegation::resolve_delegated_output_contract(None).unwrap(),
        )
        .unwrap();
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i','p',3,'T','active','none',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','workflow-fan-out','i','p','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        db.execute(
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, output_contract, created_at, updated_at) VALUES ('j-wf','e','i','p','running','fan-out','fan-out','workflow',?1,1,1)",
            (contract.as_str(),),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s','j-wf',1,1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            format!("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('t','s','j-wf',1,'{turn}','initial',1,1)"),
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs(id, job_id, project_id, issue_id, session_id, status, created_at, updated_at)
             VALUES('r-wf', 'j-wf', 'p', 'i', 's', ?1, 1, 1)",
            (if turn == "running" { "live" } else { "exited" },),
        )
        .await
        .unwrap();
        if with_artifact {
            db.execute(
                "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at) VALUES ('a','j-wf','return','{}',1,'return',1,1)",
                (),
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn standalone_prepare_mints_top_level_nodeless_workflow_job() {
        let (orch, db) = orch_with_db().await;
        seed_chain(&db).await;
        let repo = tempfile::tempdir().unwrap();
        assert!(cairn_core::internal::env::git()
            .args(["init", "-q", "-b", "main"])
            .current_dir(repo.path())
            .status()
            .unwrap()
            .success());
        std::fs::write(repo.path().join("README.md"), "base\n").unwrap();
        for args in [
            &["config", "user.email", "test@example.com"][..],
            &["config", "user.name", "Test"],
            &["add", "README.md"],
            &["commit", "-q", "-m", "base"],
        ] {
            assert!(cairn_core::internal::env::git()
                .args(args)
                .current_dir(repo.path())
                .status()
                .unwrap()
                .success());
        }
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            (repo.path().to_string_lossy().as_ref(),),
        )
        .await
        .unwrap();

        let contract =
            cairn_core::execution::delegation::resolve_delegated_output_contract(None).unwrap();
        let recorded = orch
            .config_dir
            .join("project-library-views/tree-empty/workflows/fan-out");
        let script = recorded.join("main.ts");
        std::fs::create_dir_all(&recorded).unwrap();
        std::fs::write(&script, "export {};").unwrap();
        let prepared = prepare_workflow_run(
            &orch,
            CreateWorkflowRunInput {
                parent_job_id: None,
                project_id: Some("p".to_string()),
                issue_id: Some("i".to_string()),
                base_branch: Some("main".to_string()),
                execution_id: Some("e".to_string()),
                workflow_id: "fan-out".to_string(),
                script_path: script.clone(),
                description: "Workflow: fan-out".to_string(),
                args_json: "{}".to_string(),
                output_contract: contract,
                branch_policy: CallBranchPolicy::None,
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
            },
        )
        .unwrap();

        #[allow(clippy::type_complexity)]
        let (parent, recipe_node, agent_cfg, exec_id, issue_id, has_contract, segment): (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            bool,
            Option<String>,
        ) = db
            .read({
                let job_id = prepared.job_id.clone();
                move |conn| {
                    let job_id = job_id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT parent_job_id, recipe_node_id, agent_config_id, \
                                 execution_id, issue_id, output_contract, uri_segment \
                                 FROM jobs WHERE id = ?1",
                                (job_id.as_str(),),
                            )
                            .await?;
                        let row = rows.next().await?.unwrap();
                        Ok((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                            row.opt_text(2)?,
                            row.opt_text(3)?,
                            row.opt_text(4)?,
                            row.opt_text(5)?.is_some(),
                            row.opt_text(6)?,
                        ))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(parent, None, "standalone workflow job has no parent");
        assert_eq!(recipe_node, None, "workflow job is node-less");
        assert_eq!(agent_cfg.as_deref(), Some("workflow"));
        assert_eq!(exec_id.as_deref(), Some("e"));
        assert_eq!(issue_id.as_deref(), Some("i"));
        assert!(has_contract, "carries its own output contract");
        assert!(segment.is_some(), "addressable node segment allocated");

        let row = load_all_workflow_run_rows(&db)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.run_id == prepared.run_id)
            .expect("recorded dispatch must have durable package paths");
        assert_eq!(std::path::Path::new(&row.package_path), recorded);
        assert_eq!(std::path::Path::new(&row.script_path), script);
    }

    #[tokio::test]
    async fn standalone_workflow_reduces_complete_with_artifact() {
        let (orch, db) = orch_with_db().await;
        seed_standalone_workflow(&db, "complete", true).await;
        let derived =
            cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j-wf").unwrap();
        assert_eq!(derived, Some(cairn_core::models::JobStatus::Complete));
        assert_eq!(job_status(&db, "j-wf").await.as_deref(), Some("complete"));
        assert_eq!(exec_status(&db, "e").await.as_deref(), Some("complete"));
    }

    #[tokio::test]
    async fn standalone_workflow_reduces_failed_on_failure() {
        let (orch, db) = orch_with_db().await;
        seed_standalone_workflow(&db, "failed", false).await;
        let derived =
            cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j-wf").unwrap();
        assert_eq!(derived, Some(cairn_core::models::JobStatus::Failed));
        assert_eq!(job_status(&db, "j-wf").await.as_deref(), Some("failed"));
        assert_eq!(exec_status(&db, "e").await.as_deref(), Some("failed"));
    }

    #[tokio::test]
    async fn standalone_workflow_reduce_is_a_noop_while_running() {
        let (orch, db) = orch_with_db().await;
        seed_standalone_workflow(&db, "running", false).await;
        let derived =
            cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j-wf").unwrap();
        assert_eq!(derived, None);
        assert_eq!(job_status(&db, "j-wf").await.as_deref(), Some("running"));
        assert_eq!(exec_status(&db, "e").await.as_deref(), Some("running"));
    }

    #[test]
    fn a_restarted_workspace_workflow_runs_its_recorded_commit() {
        use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
        let home = tempfile::tempdir().unwrap();
        let principal = cairn_common::identity::PrincipalRef::Machine {
            device_id: "restart-test".into(),
        };
        let store = ProjectConfigStore::initialize(home.path(), "p", &principal).unwrap();
        let entry = |body: &str| StoreEffect::Write {
            path: "workflows/flow/main.ts".into(),
            bytes: body.as_bytes().to_vec(),
        };
        let recorded = store
            .transaction(
                store.snapshot().unwrap().sha(),
                &principal,
                "v1",
                &[entry("v1")],
            )
            .unwrap();
        let root = recorded.definitions_root().to_path_buf();
        let (package, script) = (
            root.join("workflows/flow"),
            root.join("workflows/flow/main.ts"),
        );
        store
            .transaction(recorded.sha(), &principal, "v2", &[entry("v2")])
            .unwrap();
        drop(recorded);
        std::fs::remove_dir_all(&root).unwrap();

        let (view, package_path, script_path) =
            redispatch_package(home.path(), &package, &script).unwrap();
        assert!(view.is_some());
        assert_eq!(
            (package_path, script_path.clone()),
            (package.clone(), script.clone())
        );
        assert_eq!(std::fs::read(&script_path).unwrap(), b"v1");
        std::fs::write(&script_path, b"v9").unwrap();
        assert!(redispatch_package(home.path(), &package, &script).is_err());
        let in_tree = home.path().join("repo/.cairn/workflows/flow");
        let (view, package_path, _) =
            redispatch_package(home.path(), &in_tree, &in_tree.join("main.ts")).unwrap();
        assert!(view.is_none());
        assert_eq!(package_path, in_tree);
    }
}
