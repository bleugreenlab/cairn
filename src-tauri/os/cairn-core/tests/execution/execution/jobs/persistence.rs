use cairn_core::execution::jobs::persistence::{
    insert_child_job_session_run, insert_child_with_agent_snapshot, insert_run_conn, load_job,
    load_last_event_time_for_session, load_last_provider_request_for_session, load_run,
    load_session_optional, prepare_session, update_job_coordinate, ChildInsert,
    LastProviderRequest, RunInsert,
};
use cairn_core::execution::jobs::snapshots::{ensure_host_agent_snapshot, SnapshotFreshness};
use cairn_core::execution::jobs::{CallBranchPolicy, CreateCallRunInput, CreateChildTaskInput};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ExecutionSnapshot, Model, OutputSchema, RunStatus};
use cairn_core_base::storage::{DbError, LocalDb, RowExt as _};
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::Arc;

mod prepare_session_tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test(flavor = "current_thread")]
    async fn prepare_session_backfills_current_session_id_for_sessionless_job() {
        let db = Arc::new(migrated_test_db("prepare-session-backfill.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss', 'proj', 1, 'Issue', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, model, created_at, updated_at)
             VALUES ('job', 'proj', 'iss', 'running', 'gemini-4-neon', 1, 1);
            ",
        )
        .await
        .unwrap();

        let job = load_job(db.clone(), "job".to_string(), "load job")
            .await
            .unwrap();

        let selection = cairn_core::models::ModelSelection::new("agy", Model::new("gemini-4-neon"));
        let (session_id, session_start, run_start_mode) =
            prepare_session(db.clone(), "job".to_string(), job, Some(selection), 2)
                .await
                .unwrap();

        assert_eq!(run_start_mode, "fresh");
        assert!(matches!(
            session_start,
            cairn_core::internal::backends::SessionStart::New { session_id: ref id } if id == &session_id
        ));

        let reloaded = load_job(db.clone(), "job".to_string(), "reload job")
            .await
            .unwrap();
        assert_eq!(
            reloaded.current_session_id.as_deref(),
            Some(session_id.as_str())
        );

        let stored_session = load_session_optional(db, session_id.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored_session.backend, "agy");
        assert_eq!(stored_session.job_id.as_deref(), Some("job"));
        assert_eq!(stored_session.id, session_id);
    }
}

mod pack_anchor_tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    const ROOT_SHA: &str = "1111111111111111111111111111111111111111";
    const P2_SHA: &str = "2222222222222222222222222222222222222222";
    const CHILD_SHA: &str = "3333333333333333333333333333333333333333";
    const DEFAULT_SHA: &str = "4444444444444444444444444444444444444444";

    async fn job_anchors(db: &LocalDb, job_id: &str) -> (Option<String>, Option<String>) {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT base_commit, pack_anchor FROM jobs WHERE id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row(format!("job not found: {job_id}")))?;
                Ok((row.opt_text(0)?, row.opt_text(1)?))
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn default_branch_job_anchors_on_its_own_base_commit() {
        let db = Arc::new(migrated_test_db("pack-anchor-default.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss', 'proj', 1, 'Top-level', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job', 'proj', 'iss', 'pending', 'main', 1, 1);
            ",
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job".to_string(),
            Some("agent/job".to_string()),
            Some(DEFAULT_SHA.to_string()),
            2,
        )
        .await
        .unwrap();

        let (base_commit, pack_anchor) = job_anchors(&db, "job").await;
        assert_eq!(base_commit.as_deref(), Some(DEFAULT_SHA));
        assert_eq!(pack_anchor.as_deref(), Some(DEFAULT_SHA));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn child_issue_job_inherits_parent_pack_anchor() {
        let db = Arc::new(migrated_test_db("pack-anchor-child.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('parent', 'proj', 1, 'Parent', 'active', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at)
             VALUES ('child', 'proj', 2, 'Child', 'active', 'parent', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
             VALUES ('job-parent', 'proj', 'parent', 'running', 'agent/parent-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job-child', 'proj', 'child', 'pending', 'agent/parent-int', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = ?1, pack_anchor = ?1 WHERE id = 'job-parent'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job-child".to_string(),
            Some("agent/child-int".to_string()),
            Some(CHILD_SHA.to_string()),
            2,
        )
        .await
        .unwrap();

        let (base_commit, pack_anchor) = job_anchors(&db, "job-child").await;
        assert_eq!(base_commit.as_deref(), Some(CHILD_SHA));
        assert_eq!(pack_anchor.as_deref(), Some(ROOT_SHA));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn thread_child_job_anchors_on_its_own_base_commit() {
        let db = Arc::new(migrated_test_db("pack-anchor-thread-child.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('thread', 'proj', 'thread', 'active', 'none', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
             VALUES ('child', 'proj', 2, 'Child', 'active', 'thread', 1, 1);
            INSERT INTO jobs (id, project_id, thread_id, status, branch, created_at, updated_at)
             VALUES ('job-thread', 'proj', 'thread', 'running', 'agent/thread-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job-child', 'proj', 'child', 'pending', 'main', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = ?1, pack_anchor = ?1 WHERE id = 'job-thread'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job-child".to_string(),
            Some("agent/child-int".to_string()),
            Some(CHILD_SHA.to_string()),
            2,
        )
        .await
        .unwrap();

        let (base_commit, pack_anchor) = job_anchors(&db, "job-child").await;
        assert_eq!(base_commit.as_deref(), Some(CHILD_SHA));
        assert_eq!(
            pack_anchor.as_deref(),
            Some(CHILD_SHA),
            "a thread's child must not borrow the thread's anchor"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_child_task_spawns_when_its_parent_recorded_no_base_commit() {
        let db = Arc::new(migrated_test_db("child-insert-null-base.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss', 'proj', 1, 'Issue', 'active', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec', 'recipe', 'iss', 'proj', 'running', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, execution_id, status, branch, created_at, updated_at)
             VALUES ('job-parent', 'proj', 'iss', 'exec', 'running', 'agent/parent', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = NULL, pack_anchor = ?1 WHERE id = 'job-parent'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        insert_child_job_session_run(
            db.clone(),
            ChildInsert {
                job_id: "job-child".to_string(),
                run_id: "run-child".to_string(),
                session_id: "session-child".to_string(),
                parent_job_id: Some("job-parent".to_string()),
                branch: Some("agent/parent".to_string()),
                agent_config_id: "explore".to_string(),
                project_id: "proj".to_string(),
                issue_id: Some("iss".to_string()),
                execution_id: Some("exec".to_string()),
                description: "map the parser".to_string(),
                model: None,
                selection: None,
                base_commit: None,
                output_contract: None,
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
                now: 2,
            },
        )
        .await
        .expect("an unrecorded parent base is not a reason to refuse a task spawn");

        let (base_commit, pack_anchor) = job_anchors(&db, "job-child").await;
        assert_eq!(base_commit, None, "the child records what the parent had");
        assert_eq!(
            pack_anchor.as_deref(),
            Some(ROOT_SHA),
            "the archival lineage comes from the parent's anchor, not its base"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn child_of_a_child_inherits_durable_root_anchor() {
        let db = Arc::new(migrated_test_db("pack-anchor-nested.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'Project', 'prj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('gp', 'proj', 1, 'Grandparent', 'active', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at)
             VALUES ('p2', 'proj', 2, 'Parent', 'active', 'gp', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at)
             VALUES ('c', 'proj', 3, 'Child', 'active', 'p2', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
             VALUES ('job-gp', 'proj', 'gp', 'running', 'agent/gp-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, base_branch, created_at, updated_at)
             VALUES ('job-p2', 'proj', 'p2', 'running', 'agent/p2-int', 'agent/gp-int', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, base_branch, created_at, updated_at)
             VALUES ('job-c', 'proj', 'c', 'pending', 'agent/p2-int', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET base_commit = ?1, pack_anchor = ?1 WHERE id = 'job-gp'",
            params![ROOT_SHA],
        )
        .await
        .unwrap();

        update_job_coordinate(
            db.clone(),
            "job-p2".to_string(),
            Some("agent/p2-int".to_string()),
            Some(P2_SHA.to_string()),
            2,
        )
        .await
        .unwrap();
        let (_, p2_anchor) = job_anchors(&db, "job-p2").await;
        assert_eq!(p2_anchor.as_deref(), Some(ROOT_SHA));

        update_job_coordinate(
            db.clone(),
            "job-c".to_string(),
            Some("agent/c-int".to_string()),
            Some(CHILD_SHA.to_string()),
            3,
        )
        .await
        .unwrap();
        let (base_commit, c_anchor) = job_anchors(&db, "job-c").await;
        assert_eq!(base_commit.as_deref(), Some(CHILD_SHA));
        assert_eq!(c_anchor.as_deref(), Some(ROOT_SHA));
    }
}

mod load_run_tests {
    use super::*;
    use cairn_core::models::RunStartMode;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test(flavor = "current_thread")]
    async fn load_run_parses_against_post_0081_schema() {
        let db = Arc::new(migrated_test_db("load-run-post-0081.db").await);
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1', 'default', 'Project', 'prj', '/repo', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('iss-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('job-1', 'proj-1', 'iss-1', 'running', 1, 1);
            INSERT INTO runs (
                id, issue_id, project_id, job_id, status, session_id,
                error_message, started_at, exited_at, created_at, updated_at,
                chat_id, exit_reason, start_mode
            )
            VALUES (
                'run-1', 'iss-1', 'proj-1', 'job-1', 'live', 'sess-1',
                NULL, 10, NULL, 1, 2,
                'chat-1', 'completed', 'resume'
            );
            ",
        )
        .await
        .unwrap();

        let run = load_run(db, "run-1".to_string(), "load run")
            .await
            .expect("load_run must parse the post-0081 runs projection");

        assert_eq!(run.id, "run-1");
        assert_eq!(run.issue_id.as_deref(), Some("iss-1"));
        assert_eq!(run.project_id.as_deref(), Some("proj-1"));
        assert_eq!(run.job_id.as_deref(), Some("job-1"));
        assert_eq!(run.status, RunStatus::Live);
        assert_eq!(run.session_id.as_deref(), Some("sess-1"));
        assert_eq!(run.started_at, Some(10));
        assert_eq!(run.created_at, 1);
        assert_eq!(run.updated_at, 2);
        assert_eq!(run.chat_id.as_deref(), Some("chat-1"));
        assert_eq!(run.exit_reason.as_deref(), Some("completed"));
        assert_eq!(run.start_mode, Some(RunStartMode::Resume));
    }
}

mod child_agent_snapshot_tests {
    use super::*;
    use cairn_core::authorization::fence::{fence_policy_for_run, run_reach};
    use cairn_core::models::{Fence, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};

    const BRANCH: &str = "agent/p-1-builder-0";

    fn agent(name: &str, fence: &str) -> String {
        format!(
            "---\nname: {name}\ndescription: test agent\ntools: mcp__cairn__read, mcp__cairn__run\nmodels: [lg]\nfence: {fence}\n---\n\nDo the work.\n"
        )
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        db: Arc<LocalDb>,
        orch: Orchestrator,
    }

    async fn fixture(name: &str) -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let agents_dir = config_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        for (id, name, fence) in [
            ("build", "Build", "ask"),
            ("thread", "Thread", "allow"),
            ("rescuer", "Rescuer", "allow"),
            ("auditor", "Auditor", "deny"),
        ] {
            std::fs::write(agents_dir.join(format!("{id}.md")), agent(name, fence)).unwrap();
        }

        let db = Arc::new(migrated_test_db(name).await);
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .provider_test_keys()
        .build();
        for sql in [
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1)",
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('t', 'p', 'general', 'active', 1, 1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        Fixture {
            _temp: temp,
            db,
            orch,
        }
    }

    async fn seed_builder(fx: &Fixture) {
        let snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "r".into(),
                name: "R".into(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
        .to_json()
        .unwrap();
        fx.db
            .execute(
                "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('i', 'p', 1, 'T', 'active', 1, 1)",
                (),
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                 VALUES ('e', 'r', 'i', 'p', 'running', 1, 1, ?1)",
                params![snapshot.as_str()],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO jobs (id, execution_id, agent_config_id, issue_id, project_id, node_name,
                    status, uri_segment, branch, base_commit, created_at, updated_at)
                 VALUES ('b', 'e', 'build', 'i', 'p', 'builder', 'running', 'builder', ?1, 'base', 1, 1)",
                params![BRANCH],
            )
            .await
            .unwrap();
        fx.db
            .execute(
                "INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
                 VALUES ('b-run', 'p', 'i', 'b', 'live', 1, 1, 'resume')",
                (),
            )
            .await
            .unwrap();
        let builder = load_job(fx.db.clone(), "b".into(), "builder")
            .await
            .unwrap();
        ensure_host_agent_snapshot(&fx.orch, &builder, SnapshotFreshness::Frozen)
            .await
            .unwrap();
    }

    async fn seed_thread(fx: &Fixture) -> String {
        for sql in [
            "INSERT INTO jobs (id, thread_id, project_id, status, agent_config_id, current_session_id,
                node_name, uri_segment, created_at, updated_at)
             VALUES ('ts', 't', 'p', 'idle', 'thread', 'ts-session', 'thread', 'thread', 1, 1)",
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('ts-session', 'ts', 'claude', 'open', 1, 1, 1)",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at, start_mode)
             VALUES ('ts-run', 'p', 'ts', 'live', 1, 1, 'resume')",
        ] {
            fx.db.execute(sql, ()).await.unwrap();
        }
        let thread = load_job(fx.db.clone(), "ts".into(), "thread")
            .await
            .unwrap();
        ensure_host_agent_snapshot(&fx.orch, &thread, SnapshotFreshness::for_job(&thread))
            .await
            .unwrap()
            .expect("a thread host")
    }

    fn child(
        job_id: &str,
        parent: &str,
        execution_id: Option<&str>,
        issue_id: Option<&str>,
        branch: Option<&str>,
        agent: &str,
    ) -> ChildInsert {
        ChildInsert {
            job_id: job_id.into(),
            run_id: format!("{job_id}-run"),
            session_id: format!("{job_id}-session"),
            parent_job_id: Some(parent.into()),
            branch: branch.map(Into::into),
            agent_config_id: agent.into(),
            project_id: "p".into(),
            issue_id: issue_id.map(Into::into),
            execution_id: execution_id.map(Into::into),
            description: format!("{agent} task"),
            model: None,
            selection: None,
            base_commit: Some("base".into()),
            output_contract: None,
            label: None,
            phase: None,
            parent_tool_use_id: None,
            task_index: None,
            now: 1,
        }
    }

    async fn assert_child_task_and_call_sessions_keep_the_selected_backend(fx: &Fixture) {
        std::fs::write(
            fx.orch.config_dir.join("settings.yaml"),
            "enabledProviders: [codex]\nprivateDedicatedProcessCapacity: 1\n",
        )
        .unwrap();
        fx.db.execute_script(
            "INSERT INTO runtime_admission_requests(
                request_id,workspace_key,resource_lane,launch_key,claim_json,priority,
                enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at
             ) VALUES(
                'blocker','private-runtime','lane','ordinary:blocker',
                '{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,
                1,'active','ordinary-session-promoter',1,9999999999,1,1
             );",
        ).await.unwrap();
        for id in ["agent", "review"] {
            std::fs::write(
                fx.orch.config_dir.join("agents").join(format!("{id}.md")),
                format!(
                    "---\nname: {id}\ndescription: A test role\n---\nUse the supplied prompt.\n"
                ),
            )
            .unwrap();
        }
        let allotment =
            || Some(cairn_config::allotment::parse_allotment(&["codex/gpt-5.6-sol"]).unwrap());
        let task = cairn_core::execution::jobs::create_child_task(
            &fx.orch,
            CreateChildTaskInput {
                parent_job_id: "b".into(),
                description: "Selected backend task".into(),
                prompt: "Inspect the parser".into(),
                subagent_type: "Lead Builder".into(),
                models: allotment(),
            },
        )
        .expect("the task is created and queued without launching a provider");
        assert_eq!(
            task.launch_adjustment.as_deref(),
            Some("Adjusted: agent 'Lead Builder' now runs as 'agent'.")
        );
        let (call, adjustment) = cairn_core::execution::jobs::calls::prepare_call_run(
            &fx.orch,
            CreateCallRunInput {
                parent_job_id: "b".into(),
                execution_id: Some("e".into()),
                subagent_type: "PR Review".into(),
                description: "Selected backend call".into(),
                prompt: "Inspect the parser".into(),
                models: allotment(),
                output_contract: cairn_core::models::DelegatedOutputContract {
                    schema_type: OutputSchema::Preset("return".into()),
                    tool_name: None,
                    description: None,
                },
                branch_policy: CallBranchPolicy::None,
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
                workflow_journal_link: None,
            },
        )
        .expect("the call is prepared without launching a provider");
        assert_eq!(
            adjustment.as_deref(),
            Some("Adjusted: agent 'PR Review' now runs as 'review'.")
        );
        assert_eq!(
            call.agent_config.selection.as_ref(),
            Some(&cairn_core::models::ModelSelection::new(
                "codex",
                Model::new("gpt-5.6-sol")
            ))
        );
        for (job_id, agent) in [(task.job_id, "agent"), (call.job_id, "review")] {
            let job = load_job(fx.db.clone(), job_id, "created child")
                .await
                .unwrap();
            assert_eq!(job.agent_config_id.as_deref(), Some(agent));
            assert_eq!(job.model.as_deref(), Some("gpt-5.6-sol"));
            let session = load_session_optional(
                fx.db.clone(),
                job.current_session_id.expect("creation binds a session"),
            )
            .await
            .unwrap()
            .expect("the session exists");
            assert_eq!(session.backend, "codex");
            let spawning_backend = cairn_core::internal::backends::effective_backend_name(
                Some(&cairn_core::models::ModelSelection::new(
                    "codex",
                    Model::new("gpt-5.6-sol"),
                )),
                job.model.as_deref(),
            )
            .unwrap();
            assert!(session.backend.eq_ignore_ascii_case(&spawning_backend));
        }

        for (backend, model) in [
            ("claude", "sonnet"),
            ("codex", "gpt-5"),
            ("openrouter", "gpt-5"),
            ("agy", "gemini-4-neon"),
        ] {
            let job_id = format!("selected-{backend}");
            let mut input = child(&job_id, "b", Some("e"), Some("i"), Some(BRANCH), "rescuer");
            input.model = Some(model.into());
            input.selection = Some(cairn_core::models::ModelSelection::new(
                backend,
                Model::new(model),
            ));
            let spawning_backend = cairn_core::internal::backends::effective_backend_name(
                input.selection.as_ref(),
                Some(model),
            )
            .unwrap();
            insert_child_job_session_run(fx.db.clone(), input)
                .await
                .unwrap();
            let session = load_session_optional(fx.db.clone(), format!("{job_id}-session"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(session.backend, backend);
            assert!(session.backend.eq_ignore_ascii_case(&spawning_backend));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_under_a_builder_resolves_its_own_agents_fence() {
        let fx = fixture("child-snapshot-builder.db").await;
        seed_builder(&fx).await;

        insert_child_job_session_run(
            fx.db.clone(),
            child("bare", "b", Some("e"), Some("i"), Some(BRANCH), "rescuer"),
        )
        .await
        .unwrap();
        fence_policy_for_run(&fx.orch, "bare-run")
            .await
            .expect_err("no snapshot names the bare child's agent");

        let settled = insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "b", Some("e"), Some("i"), Some(BRANCH), "rescuer"),
        )
        .await
        .unwrap();

        assert_eq!(
            settled.as_deref(),
            Some("e"),
            "the child shares its builder's execution"
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "c-run").await,
            Ok(Fence::Allow)
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "b-run").await,
            Ok(Fence::Ask),
            "adding the child's agent must not disturb the builder's own entry"
        );
        assert_child_task_and_call_sessions_keep_the_selected_backend(&fx).await;
    }

    #[tokio::test]
    async fn a_child_under_a_thread_keeps_a_fence_narrower_than_the_threads() {
        let fx = fixture("child-snapshot-thread.db").await;
        let host = seed_thread(&fx).await;

        let settled = insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "ts", Some(&host), None, None, "auditor"),
        )
        .await
        .unwrap();

        assert_eq!(
            settled.as_deref(),
            Some(host.as_str()),
            "the child shares its thread's host"
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "c-run").await,
            Ok(Fence::Deny),
            "a child whose own agent is narrower than its thread's stays narrowed"
        );
        assert_eq!(
            fence_policy_for_run(&fx.orch, "ts-run").await,
            Ok(Fence::Allow)
        );
    }

    #[tokio::test]
    async fn a_relay_only_thread_binds_its_tasks_and_services_but_no_issue() {
        use cairn_core::models::{AgentNetwork, AgentReach, McpReach};
        let fx = fixture("relay-only-inheritance.db").await;
        std::fs::write(
            fx.orch.config_dir.join("agents/thread.md"),
            agent(
                "Thread",
                "allow\nnetwork: relayOnly\nallowedMcpServers: [bugs, wiki]",
            ),
        )
        .unwrap();
        std::fs::write(
            fx.orch.config_dir.join("agents/rescuer.md"),
            agent("Rescuer", "allow\nallowedMcpServers: [wiki, other]"),
        )
        .unwrap();
        let host = seed_thread(&fx).await;
        insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "ts", Some(&host), None, None, "rescuer"),
        )
        .await
        .unwrap();
        insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("g", "c", Some(&host), None, None, "auditor"),
        )
        .await
        .unwrap();
        seed_builder(&fx).await;
        for sql in [
            "INSERT INTO jobs (id, project_id, agent_config_id, uri_segment, node_name, status,
                service_thread_id, created_at, updated_at)
             VALUES ('s', 'p', 'service', 'bugs', 'bugs', 'service', 't', 1, 1)",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
             VALUES ('s-run', 'p', 's', 'live', 1, 1)",
        ] {
            fx.db.execute(sql, ()).await.unwrap();
        }

        let only = |names: &[&str]| McpReach::Only(names.iter().map(ToString::to_string).collect());
        let relay = AgentNetwork::RelayOnly;
        for (run, fence, network, mcp_servers) in [
            ("ts-run", Fence::Allow, relay, only(&["bugs", "wiki"])),
            ("c-run", Fence::Allow, relay, only(&["wiki"])),
            ("g-run", Fence::Deny, relay, only(&["wiki"])),
            ("s-run", Fence::Deny, relay, only(&["bugs", "wiki"])),
            ("b-run", Fence::Ask, AgentNetwork::Ambient, McpReach::Every),
        ] {
            assert_eq!(
                run_reach(&fx.orch, run).await,
                Ok(AgentReach {
                    fence,
                    network,
                    mcp_servers
                }),
                "{run}"
            );
        }
        let refused = cairn_core::standing_grants::cite(&fx.orch, "c-run", &["gh".into()])
            .await
            .unwrap_err();
        assert!(refused.contains("relay-only"), "{refused}");
    }

    #[tokio::test]
    async fn a_workflow_takes_the_fence_of_the_agent_that_called_it() {
        let fx = fixture("workflow-caller-fence.db").await;
        seed_builder(&fx).await;
        let host = seed_thread(&fx).await;
        insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("denied", "ts", Some(&host), None, None, "auditor"),
        )
        .await
        .unwrap();
        for (workflow, caller) in [
            ("under-ask", "b"),
            ("under-allow", "ts"),
            ("under-deny", "denied"),
            ("nested", "under-deny"),
        ] {
            insert_child_job_session_run(
                fx.db.clone(),
                child(workflow, caller, None, None, None, "workflow"),
            )
            .await
            .unwrap();
        }
        let mut alone = child("alone", "b", None, None, None, "workflow");
        alone.parent_job_id = None;
        alone.issue_id = Some("i".into());
        alone.execution_id = Some("e".into());
        insert_child_job_session_run(fx.db.clone(), alone)
            .await
            .unwrap();

        for (run, fence) in [
            ("under-ask-run", Fence::Ask),
            ("under-allow-run", Fence::Allow),
            ("under-deny-run", Fence::Deny),
            ("nested-run", Fence::Deny),
            ("alone-run", Fence::Ask),
        ] {
            assert_eq!(
                fence_policy_for_run(&fx.orch, run).await,
                Ok(fence),
                "{run}"
            );
        }
    }

    #[tokio::test]
    async fn a_child_whose_agent_cannot_be_snapshotted_is_never_created() {
        let fx = fixture("child-snapshot-unresolvable.db").await;
        seed_builder(&fx).await;

        insert_child_with_agent_snapshot(
            &fx.orch,
            fx.db.clone(),
            child("c", "b", Some("e"), Some("i"), Some(BRANCH), "ghost"),
        )
        .await
        .expect_err("an agent with no definition has nothing to snapshot");

        for (sql, id) in [
            ("SELECT status FROM jobs WHERE id = ?1", "c"),
            ("SELECT status FROM runs WHERE id = ?1", "c-run"),
        ] {
            assert_eq!(
                fx.db.query_opt_text(sql, params![id]).await.unwrap(),
                None,
                "a refused child leaves no row behind"
            );
        }
    }
}

mod archived_clock_tests {
    use super::*;
    use cairn_core_base::storage::history_pack::testing::{
        archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
    };
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test]
    async fn an_archived_session_keeps_its_clocks() {
        let db = Arc::new(migrated_test_db("archived-session-clocks").await);
        seed_fixture_execution(&db, "archived-session-clocks").await;
        resolve_fixture_issue(&db, 1).await;
        db.execute(
            "UPDATE runs SET account_id = 'acct-a' WHERE id = 'run-1'",
            (),
        )
        .await
        .unwrap();
        publish_for_test(&db, "exec-1").await;
        let clocks = || async {
            let mut out = Vec::new();
            for session in ["sess-1", "sess-2"] {
                out.push((
                    load_last_event_time_for_session(db.clone(), session.into())
                        .await
                        .unwrap(),
                    load_last_provider_request_for_session(db.clone(), session.into())
                        .await
                        .unwrap(),
                ));
            }
            out
        };

        let hot = clocks().await;
        assert_eq!(hot[0].0, Some(13));
        assert_eq!(hot[1].0, Some(20));
        let request = LastProviderRequest {
            at: 10,
            account_id: Some("acct-a".into()),
        };
        assert_eq!(hot[0].1, Some(request.clone()), "the restored row's tokens");
        assert_eq!(hot[1].1, None, "run-2 never reported usage");

        archive_for_test(&db).await;
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM events", ())
                .await
                .unwrap(),
            Some(0),
            "the real evictor drained both sessions"
        );
        let archived = clocks().await;
        assert_eq!(archived[0].0, hot[0].0);
        assert_eq!(archived[1].0, hot[1].0);
        let stood_in = archived[0].1.clone().expect("an archived request is kept");
        assert_eq!(stood_in.account_id, request.account_id);
        assert!(
            stood_in.at >= request.at,
            "the catalog's newest event bounds the request from above"
        );
        assert!(
            archived[1].1.is_some(),
            "the archived run's newest event stands in for its request"
        );
    }
}

mod run_acquisition_tests {
    use super::*;

    #[tokio::test]
    async fn a_run_and_its_resolved_owner_note_share_the_transaction() {
        let db = cairn_core_base::storage::migrated_test_db("run-acquisition-transaction").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','merged',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
               VALUES('j','p','i','complete',1,1);
             CREATE TRIGGER refuse_acquisition_note BEFORE INSERT ON resolution_cleanups
               BEGIN SELECT RAISE(ABORT, 'acquisition note refused'); END;",
        )
        .await
        .unwrap();
        let insert = || RunInsert {
            run_id: "r".into(),
            issue_id: Some("i".into()),
            project_id: Some("p".into()),
            job_id: Some("j".into()),
            status: RunStatus::Starting.to_string(),
            session_id: None,
            started_at: None,
            created_at: 1,
            updated_at: 1,
            start_mode: None,
            warn_existing_active: false,
        };
        let failed = db
            .write(|conn| {
                let input = insert();
                Box::pin(async move { insert_run_conn(conn, &input).await })
            })
            .await;
        assert!(failed.is_err(), "the acquisition note is required");
        assert_eq!(
            db.query_opt("SELECT id FROM runs WHERE id='r'", (), |row| row.text(0))
                .await
                .unwrap(),
            None,
            "a failed note rolls back the run"
        );
        db.execute_script("DROP TRIGGER refuse_acquisition_note;")
            .await
            .unwrap();
        db.write(|conn| {
            let input = insert();
            Box::pin(async move { insert_run_conn(conn, &input).await })
        })
        .await
        .unwrap();
        assert_eq!(
            db.query_opt(
                "SELECT r.id FROM runs r JOIN resolution_cleanups c
                   ON c.kind='issue' AND c.subject_id=r.issue_id WHERE r.id='r'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("r")
        );
    }
}
