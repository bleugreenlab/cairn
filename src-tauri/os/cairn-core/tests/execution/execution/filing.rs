use cairn_common::protocol::CallbackRequest;
use cairn_core::execution::filing::*;
use cairn_core::models::{AgentSnapshot, ExecutionSnapshot};
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

mod snapshot_edit_guard_tests {
    use super::*;
    use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core::models::{
        Fence, Model, ModelSelection, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::collections::HashMap;
    use std::sync::Arc;

    async fn exec(db: &LocalDb, sql: &'static str) {
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn seeded_orch() -> Orchestrator {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        crate::execution::armed(
            OrchestratorBuilder::new(
                db,
                Arc::new(TestServicesBuilder::new().build()),
                tempfile::tempdir().unwrap().keep(),
                cairn_core::surface_testing::surface_ports(),
            )
            .build(),
        )
    }

    fn agent(id: &str, prompt: &str, fence: Fence) -> serde_json::Value {
        serde_json::to_value(agent_struct(id, prompt, fence)).unwrap()
    }

    fn agent_struct(id: &str, prompt: &str, fence: Fence) -> AgentSnapshot {
        AgentSnapshot {
            read_only: None,
            edited_keys: Default::default(),
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
            prompt: prompt.to_string(),
            models: Vec::new(),
            selection: Some(ModelSelection {
                backend: "claude".to_string(),
                model: Model::new(Model::SONNET),
            }),
            provider_account: None,
            skills: None,
            fence: Some(fence),
            network: None,
            allowed_mcp_servers: None,
            sandbox: None,
            on_escape: None,
            model: None,
            resolved_backend: None,
            extras: None,
            seed_budget_tokens: None,
            seed_eras: None,
        }
    }

    fn snapshot_json() -> String {
        let recipe = RecipeSnapshot {
            id: "r".to_string(),
            name: "R".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        };
        let mut agents = HashMap::new();
        agents.insert(
            "builder".to_string(),
            agent_struct("builder", "prompt for builder", Fence::Ask),
        );
        agents.insert(
            "planner".to_string(),
            agent_struct("planner", "prompt for planner", Fence::Ask),
        );
        let snap = ExecutionSnapshot::new(
            recipe,
            agents,
            HashMap::new(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snap.to_json().unwrap()
    }

    async fn set_snapshot(db: &LocalDb, exec_id: &str, json: &str) {
        let exec_id = exec_id.to_string();
        let json = json.to_string();
        db.write(|conn| {
            let exec_id = exec_id.clone();
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
                    params![json.as_str(), exec_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn seed(orch: &Orchestrator) {
        let db = &orch.db.local;
        exec(
            db,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1','default','Cairn','cairn','/tmp/repo',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1','proj-1',1,'T','active',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1','r','issue-1','proj-1','running',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
             VALUES ('exec-2','r','issue-1','proj-1','running',1,2,'parallel')",
        )
        .await;
        exec(
            db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, agent_config_id, status, started_at, created_at, updated_at, uri_segment, branch)
             VALUES ('job-builder','exec-1','issue-1','proj-1','Builder','builder','running',1,1,1,'builder','agent/builder')",
        )
        .await;
        exec(
            db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, agent_config_id, status, started_at, created_at, updated_at, uri_segment, branch)
             VALUES ('job-planner','exec-1','issue-1','proj-1','Planner','planner','running',1,1,1,'planner','agent/planner')",
        )
        .await;
        exec(
            db,
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, agent_config_id, status, started_at, created_at, updated_at, uri_segment, branch)
             VALUES ('job-other','exec-2','issue-1','proj-1','Builder','builder','running',1,1,1,'builder','agent/other')",
        )
        .await;
        exec(
            db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-builder','job-builder','issue-1',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-planner','job-planner','issue-1',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO runs(id, job_id, issue_id, created_at, updated_at)
             VALUES ('run-other','job-other','issue-1',1,1)",
        )
        .await;
        let json = snapshot_json();
        set_snapshot(db, "exec-1", &json).await;
        set_snapshot(db, "exec-2", &json).await;
    }

    fn request(run_id: Option<&str>) -> CallbackRequest {
        CallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/no-such-worktree".to_string(),
            run_id: run_id.map(str::to_string),
            tool: "change".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    async fn load_snapshot(db: &LocalDb, exec_id: &str) -> ExecutionSnapshot {
        let json = db
            .query_opt_text(
                "SELECT snapshot FROM executions WHERE id = ?1",
                params![exec_id],
            )
            .await
            .unwrap()
            .unwrap();
        cairn_core::config::snapshot_migrate::load(&json).unwrap()
    }

    async fn current_session_id(db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT current_session_id FROM jobs WHERE id = ?1",
                        params![job_id.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.unwrap();
                row.opt_text(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn self_edit_is_rejected() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "prompt for builder", Fence::Ask),
            false,
        )
        .await
        .unwrap_err();
    }

    #[tokio::test]
    async fn own_exec_sibling_fence_change_is_rejected() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "planner",
            agent("planner", "prompt for planner", Fence::Allow),
            false,
        )
        .await
        .unwrap_err();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["planner"].fence, Some(Fence::Ask));
    }

    #[tokio::test]
    async fn own_exec_sibling_prompt_edit_lands_without_replacing_a_session() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        let before = current_session_id(&orch.db.local, "job-planner").await;
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "planner",
            agent("planner", "new planner prompt", Fence::Ask),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["planner"].prompt, "new planner prompt");
        assert_eq!(
            current_session_id(&orch.db.local, "job-planner").await,
            before
        );
    }

    #[tokio::test]
    async fn cross_execution_edit_is_allowed() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        edit_execution_agent(
            &orch,
            &request(Some("run-other")),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "prompt for builder", Fence::Deny),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["builder"].fence, Some(Fence::Deny));
    }

    #[tokio::test]
    async fn user_caller_without_run_is_allowed() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        edit_execution_agent(
            &orch,
            &request(None),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "prompt for builder", Fence::Deny),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["builder"].fence, Some(Fence::Deny));
    }

    #[tokio::test]
    async fn dry_run_does_not_mutate() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        edit_execution_agent(
            &orch,
            &request(None),
            "cairn",
            1,
            1,
            "builder",
            agent("builder", "changed", Fence::Deny),
            true,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        assert_eq!(snap.agents["builder"].prompt, "prompt for builder");
        assert_eq!(snap.agents["builder"].fence, Some(Fence::Ask));
    }

    #[tokio::test]
    async fn partial_sibling_prompt_edit_merges_and_preserves_fields() {
        let orch = seeded_orch().await;
        seed(&orch).await;
        let before = current_session_id(&orch.db.local, "job-planner").await;
        edit_execution_agent(
            &orch,
            &request(Some("run-builder")),
            "cairn",
            1,
            1,
            "planner",
            serde_json::json!({"prompt": "merged prompt"}),
            false,
        )
        .await
        .unwrap();
        let snap = load_snapshot(&orch.db.local, "exec-1").await;
        let planner = &snap.agents["planner"];
        assert_eq!(planner.prompt, "merged prompt");
        assert_eq!(planner.fence, Some(Fence::Ask));
        let selection = planner.selection.as_ref().unwrap();
        assert_eq!(selection.backend, "claude");
        assert_eq!(selection.model.as_str(), "sonnet");
        assert_eq!(
            current_session_id(&orch.db.local, "job-planner").await,
            before
        );
    }
}
