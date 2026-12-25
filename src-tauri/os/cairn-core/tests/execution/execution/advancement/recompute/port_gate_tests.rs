use cairn_core::models::{
    AgentNodeConfig, ArtifactNodeConfig, ConfirmPolicy, ExecutionSnapshot, JobStatus, NodePosition,
    RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeSnapshot, RecipeTrigger,
    TriggerContext, TriggerType,
};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_workflow::advancement::recompute::recompute_job_status_conn;
use std::collections::HashMap;

async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("port_gate.db"))
        .await
        .unwrap();
    std::mem::forget(temp);
    db
}

fn agent(id: &str) -> RecipeNode {
    RecipeNode {
        id: id.to_string(),
        node_type: RecipeNodeType::Agent,
        name: id.to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: Some(AgentNodeConfig {
            rounds: None,
            models: None,
            constraints: Default::default(),
            agent_config_id: Some(id.to_string()),
            output_schema: None,
            git_config: None,
        }),
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    }
}

fn artifact_node(id: &str, name: &str, policy: ConfirmPolicy) -> RecipeNode {
    RecipeNode {
        id: id.to_string(),
        node_type: RecipeNodeType::Artifact,
        name: id.to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: None,
        action_config: None,
        checkpoint_config: None,
        artifact_config: Some(ArtifactNodeConfig {
            name: name.to_string(),
            schema: Some(serde_json::json!({"type": "object"})),
            confirm_policy: policy,
            content: None,
        }),
        condition_config: None,
        decision_config: None,
        context_config: None,
    }
}

fn ctx_edge(id: &str, from: &str, from_handle: &str, to: &str) -> RecipeEdge {
    RecipeEdge {
        id: id.to_string(),
        edge_type: RecipeEdgeType::Context,
        source_node_id: from.to_string(),
        source_handle: from_handle.to_string(),
        target_node_id: to.to_string(),
        target_handle: "context-in".to_string(),
    }
}

fn snapshot_json() -> String {
    let snap = ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        continuity: Default::default(),
        branch_target: Default::default(),
        recipe: RecipeSnapshot {
            id: "recipe-1".to_string(),
            name: "Recipe".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![
                agent("planner"),
                artifact_node("plan-node", "plan", ConfirmPolicy::User),
                agent("builder"),
                artifact_node("notes-node", "notes", ConfirmPolicy::Auto),
            ],
            edges: vec![
                ctx_edge("e1", "planner", "context-out", "plan-node"),
                ctx_edge("e2", "plan-node", "context-out", "builder"),
                ctx_edge("e3", "planner", "context-self", "notes-node"),
            ],
        },
        agents: HashMap::new(),
        skills: HashMap::new(),
        trigger_context: TriggerContext {
            issue_id: Some("i-1".to_string()),
            project_id: "p-1".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    };
    snap.to_json().unwrap()
}

async fn seed(db: &LocalDb) {
    let snapshot = snapshot_json();
    db.write(move |conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-planner','e-1','planner','i-1','p-1','running','planner','planner',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-1','j-planner','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-1','s-1','j-planner',1,'complete','initial',1,2,2)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
}

async fn add_artifact(db: &LocalDb, id: &str, name: &str, confirmed: i64, version: i64) {
    let id = id.to_string();
    let name = name.to_string();
    db.write(move |conn| {
            let id = id.clone();
            let name = name.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES (?1,'j-planner',?2,?3,'{}',?4,?2,1,1)",
                    (id.as_str(), name.as_str(), confirmed, version),
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
}

async fn planner_status(db: &LocalDb) -> JobStatus {
    db.read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-planner").await }))
        .await
        .unwrap()
}

#[tokio::test]
async fn user_gate_blocks_until_terminal_artifact_confirmed() {
    let db = test_db().await;
    seed(&db).await;
    assert_eq!(planner_status(&db).await, JobStatus::Blocked);

    add_artifact(&db, "a-plan", "plan", 0, 1).await;
    assert_eq!(planner_status(&db).await, JobStatus::Blocked);
}

#[tokio::test]
async fn user_gate_completes_when_terminal_artifact_confirmed() {
    let db = test_db().await;
    seed(&db).await;
    add_artifact(&db, "a-plan", "plan", 1, 1).await;
    assert_eq!(planner_status(&db).await, JobStatus::Complete);
}

#[tokio::test]
async fn ctx_self_confirmation_does_not_resolve_terminal_gate() {
    let db = test_db().await;
    seed(&db).await;
    add_artifact(&db, "a-plan", "plan", 0, 1).await;
    add_artifact(&db, "a-notes", "notes", 1, 2).await;
    assert_eq!(planner_status(&db).await, JobStatus::Blocked);
}

#[tokio::test]
async fn approve_confirms_terminal_not_higher_versioned_ctx_self() {
    let db = test_db().await;
    seed(&db).await;
    add_artifact(&db, "a-plan", "plan", 0, 1).await;
    add_artifact(&db, "a-notes-1", "notes", 1, 2).await;
    add_artifact(&db, "a-notes-2", "notes", 1, 3).await;

    let confirmed = db
        .write(|conn| {
            Box::pin(async move {
                cairn_workflow::checkpoints::confirm_latest_artifact_conn(conn, "j-planner", None)
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(confirmed.output_name.as_deref(), Some("plan"));
    assert_eq!(planner_status(&db).await, JobStatus::Complete);
}

async fn seed_call_child(db: &LocalDb, run_status: &str, has_artifact: bool) {
    let contract =
        cairn_core::execution::delegation::resolve_delegated_output_contract(None).unwrap();
    let artifact_name = contract.artifact_name();
    let snap = ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        continuity: Default::default(),
        branch_target: Default::default(),
        recipe: RecipeSnapshot {
            id: "recipe-1".to_string(),
            name: "R".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        },
        agents: HashMap::new(),
        skills: HashMap::new(),
        trigger_context: TriggerContext {
            issue_id: Some("i-1".to_string()),
            project_id: "p-1".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    };
    let packet = cairn_core::execution::delegation::create_call_packet(
        cairn_core::execution::delegation::CreateCallPacketInput {
            parent_job_id: "j-wf",
            parent_turn_id: None,
            parent_tool_use_id: None,
            title: "call",
            problem_statement: "do it",
            agent_config_id: "Explore",
            read_only: None,
            cwd: "/tmp",
            output_contract: contract,
            result_artifact_job_id: "j-call",
            task_index: Some(0),
            models: None,
            background: false,
        },
    );
    let snapshot = snap.to_json().unwrap();
    let run_status = run_status.to_string();
    db.write(move |conn| {
            let snapshot = snapshot.clone();
            let run_status = run_status.clone();
            let artifact_name = artifact_name.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-wf','e-1','i-1','p-1','running','flow','Flow',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-call','e-1','j-wf','i-1','p-1','running','c1','Call','Explore',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-call','j-call','i-1',?1,1,1)", (run_status.as_str(),)).await?;
                if has_artifact {
                    conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a1','j-call',?1,1,'{}',1,?1,1,1)", (artifact_name.as_str(),)).await?;
                }
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
    cairn_workflow::delegated_packets::insert_db(db, "e-1", &packet)
        .await
        .unwrap();
}

async fn reduce_call(db: &LocalDb) -> Option<JobStatus> {
    db.write(|conn| {
        Box::pin(async move {
            cairn_workflow::advancement::recompute::reduce_delegated_child_job_conn(conn, "j-call")
                .await
        })
    })
    .await
    .unwrap()
}

async fn call_job_status(db: &LocalDb) -> Option<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT status FROM jobs WHERE id = 'j-call'", ())
                .await?;
            Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn turnless_call_with_artifact_completes_even_when_run_crashed() {
    let db = test_db().await;
    seed_call_child(&db, "crashed", true).await;
    assert_eq!(reduce_call(&db).await, Some(JobStatus::Complete));
    assert_eq!(call_job_status(&db).await.as_deref(), Some("complete"));
}

#[tokio::test]
async fn turnless_call_terminal_without_artifact_fails() {
    let db = test_db().await;
    seed_call_child(&db, "exited", false).await;
    assert_eq!(reduce_call(&db).await, Some(JobStatus::Failed));
}

#[tokio::test]
async fn turnless_call_with_live_run_stays_running() {
    let db = test_db().await;
    seed_call_child(&db, "live", false).await;
    assert_eq!(reduce_call(&db).await, None);
    assert_eq!(call_job_status(&db).await.as_deref(), Some("running"));
}
