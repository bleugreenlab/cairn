use cairn_core::execution::advancement::recompute_job;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::models::{
    AgentNodeConfig, ConfirmPolicy, ExecutionSnapshot, JobStatus, NodePosition, RecipeFile,
    RecipeNode, RecipeNodeType, RecipeSnapshot, RecipeTrigger, SchemaConfig, TriggerContext,
    TriggerType,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, SearchIndex};
use cairn_workflow::advancement::recompute::{
    artifact_fact_for_test as artifact_fact, recompute_execution_jobs_conn,
    recompute_job_status_conn,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("recompute.db"))
        .await
        .unwrap();
    db
}

async fn seed_job_with_stray_artifact(db: &LocalDb) {
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e-1','default','i-1','p-1','running',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-1','e-1','i-1','p-1','running','builder','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at) VALUES ('a-chk','j-1','checkpoint','{}',1,'checkpoint',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
}

fn review_snapshot_json() -> String {
    let node = RecipeNode {
        id: "builder".to_string(),
        node_type: RecipeNodeType::Agent,
        name: "Builder".to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: Some(AgentNodeConfig {
            rounds: None,
            models: None,
            constraints: Default::default(),
            agent_config_id: Some("builder".to_string()),
            output_schema: Some(SchemaConfig {
                name: "create-pr".to_string(),
                schema: None,
                confirm_policy: ConfirmPolicy::Auto,
                tool_name: None,
                description: None,
            }),
            git_config: None,
        }),
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    };
    let pr = RecipeNode {
        id: "pr".to_string(),
        node_type: RecipeNodeType::Pr,
        name: "PR".to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: None,
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    };
    serde_json::to_string(&ExecutionSnapshot {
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
            id: "recipe".to_string(),
            name: "Recipe".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![node, pr],
            edges: vec![],
        },
        agents: HashMap::new(),
        skills: HashMap::new(),
        trigger_context: TriggerContext {
            issue_id: Some("i-review".to_string()),
            project_id: "p-review".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    })
    .unwrap()
}

pub(super) fn long_running_snapshot_json() -> String {
    let node = RecipeNode {
        id: "coordinator".to_string(),
        node_type: RecipeNodeType::Agent,
        name: "Coordinator".to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: Some(AgentNodeConfig {
            rounds: None,
            models: None,
            constraints: Default::default(),
            agent_config_id: Some("coordinator".to_string()),
            output_schema: None,
            git_config: None,
        }),
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    };
    serde_json::to_string(&ExecutionSnapshot {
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
            id: "recipe".to_string(),
            name: "Recipe".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![node],
            edges: vec![],
        },
        agents: HashMap::new(),
        skills: HashMap::new(),
        trigger_context: TriggerContext {
            issue_id: Some("i-review".to_string()),
            project_id: "p-review".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    })
    .unwrap()
}

fn snapshot_from_yaml(yaml: &str) -> ExecutionSnapshot {
    let recipe = RecipeFile::from_yaml(yaml)
        .expect("legacy recipe fixture parses")
        .into_recipe(Some("default".to_string()), None);
    ExecutionSnapshot {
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
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        agents: HashMap::new(),
        skills: HashMap::new(),
        trigger_context: TriggerContext {
            issue_id: None,
            project_id: "p".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    }
}

async fn assert_recipe_derivation(
    db: &LocalDb,
    name: &str,
    snapshot: ExecutionSnapshot,
    long_running_agent: Option<&str>,
) {
    let name = name.to_string();
    let long_running_agent = long_running_agent.map(str::to_string);
    db.read(move |conn| {
            Box::pin(async move {
                for node in &snapshot.recipe.nodes {
                    let requires_output =
                        cairn_workflow::inputs::find_downstream_artifact_schema_with_snapshot_conn(
                            conn, &snapshot, &node.id,
                        )
                        .await?
                        .is_some();
                    let derived = cairn_workflow::inputs::is_long_running_node(
                        &snapshot,
                        &node.id,
                        requires_output,
                    );
                    let agent_config_id = node
                        .agent_config
                        .as_ref()
                        .and_then(|c| c.agent_config_id.as_deref());
                    let expected =
                        long_running_agent.is_some() && agent_config_id == long_running_agent.as_deref();
                    assert_eq!(
                        derived, expected,
                        "{name}: node `{}` (agent {agent_config_id:?}) long-running derivation (requires_output={requires_output})",
                        node.id
                    );
                }
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn long_running_derives_from_recipe_topology() {
    let db = test_db().await;

    let legacy_graphs: &[(&str, &str)] = &[
        (
            "build",
            include_str!("../../../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"),
        ),
        (
            "chore",
            include_str!("../../../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"),
        ),
        (
            "coordinator",
            include_str!(
                "../../../../../../cairn-domain/tests/fixtures/legacy-recipes/coordinator.yaml"
            ),
        ),
        (
            "task-list",
            include_str!(
                "../../../../../../cairn-domain/tests/fixtures/legacy-recipes/task-list.yaml"
            ),
        ),
        (
            "setup",
            include_str!("../../../../../../cairn-domain/tests/fixtures/legacy-recipes/setup.yaml"),
        ),
        (
            "report",
            include_str!(
                "../../../../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml"
            ),
        ),
    ];
    for (name, yaml) in legacy_graphs {
        assert_recipe_derivation(&db, name, snapshot_from_yaml(yaml), None).await;
    }

    let mut standing = snapshot_from_yaml(include_str!(
        "../../../../../../cairn-domain/tests/fixtures/legacy-recipes/coordinator.yaml"
    ));
    cairn_workflow::branch_target::apply_branch_target(
        &mut standing,
        Some(cairn_core::models::BranchTarget::Base),
        &[
            cairn_core::models::BranchTarget::New,
            cairn_core::models::BranchTarget::Base,
        ],
    )
    .unwrap();
    assert_recipe_derivation(&db, "coordinator (base)", standing, Some("coordinator")).await;
}

#[tokio::test]
async fn long_running_node_settles_idle_without_advancing() {
    let temp = tempfile::tempdir().unwrap();
    let db = test_db().await;
    let snapshot = long_running_snapshot_json();
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-review','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-review','w-review','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES ('i-review','p-review',2,'T','active','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-review','recipe','i-review','p-review','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-review','e-review','coordinator','i-review','p-review','running','coordinator','coordinator',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-review','j-review','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-review','s-review','j-review',1,'complete','initial',1,2,2)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let (effect_tx, _effect_rx) = tokio::sync::mpsc::unbounded_channel();
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        temp.path().join("config"),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .effect_tx(Some(effect_tx))
    .build();

    recompute_job(&orch, "j-review").unwrap();

    let job_status = orch
        .db
        .local
        .query_one("SELECT status FROM jobs WHERE id = 'j-review'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert_eq!(job_status, "idle");

    let exec_status = orch
        .db
        .local
        .query_one(
            "SELECT status FROM executions WHERE id = 'e-review'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(exec_status, "running");

    let (issue_status, issue_attention) = orch
        .db
        .local
        .query_one(
            "SELECT status, attention FROM issues WHERE id = 'i-review'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(issue_status, "waiting");
    assert_eq!(issue_attention, "idle");

    let advance_count = orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM effect_outbox WHERE kind = 'advance_dag' AND dedupe_key = 'e-review'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
    assert_eq!(advance_count, 0, "an idle node must not advance the DAG");
}

#[tokio::test]
async fn interrupt_and_cancel_turns_stay_resumable_for_execution_attached_job() {
    let db = test_db().await;
    let snapshot = review_snapshot_json();
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-review','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-review','w-review','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-review','p-review',2,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-review','recipe','i-review','p-review','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-int','e-review','builder','i-review','p-review','running','builder','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-cancel','e-review','builder','i-review','p-review','running','builder-2','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-retry','e-review','builder','i-review','p-review','failed','builder-3','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-int','j-int','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-cancel','j-cancel','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-retry','j-retry','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-int','s-int','j-int',1,'interrupted','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-cancel','s-cancel','j-cancel',1,'cancelled','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('t-retry','s-retry','j-retry',1,'pending','retry',3,3)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

    let interrupted = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-int").await }))
        .await
        .unwrap();
    assert_eq!(
        interrupted,
        JobStatus::Pending,
        "an interrupted work turn must rest resumable (Pending), not Failed"
    );

    let cancelled = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-cancel").await }))
        .await
        .unwrap();
    assert_eq!(
        cancelled,
        JobStatus::Pending,
        "a turn-cancelled work turn must rest resumable (Pending), not Failed"
    );

    let retrying = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-retry").await }))
        .await
        .unwrap();
    assert_eq!(
        retrying,
        JobStatus::Running,
        "a failed recipe job with a pending retry turn must derive live again"
    );
}

#[tokio::test]
async fn sweep_only_preserves_running_to_pending_for_a_claimed_launch() {
    let db = test_db().await;
    let snapshot = review_snapshot_json();
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-claim','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-claim','w-claim','P','claim','/tmp/claim',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-claim','p-claim',3,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-claim','recipe','i-claim','p-claim','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-unclaimed','e-claim','builder','i-claim','p-claim','running','builder','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-claimed','e-claim','builder','i-claim','p-claim','running','builder-2','builder',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-unclaimed','j-unclaimed','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-claimed','j-claimed','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-unclaimed','s-unclaimed','j-unclaimed',1,'cancelled','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-claimed','s-claimed','j-claimed',1,'cancelled','initial',1,2,2)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

    db.write(|conn| {
        Box::pin(async move {
            recompute_execution_jobs_conn(
                conn,
                "e-claim",
                &HashSet::from(["j-claimed".to_string()]),
            )
            .await?;
            Ok::<_, DbError>(())
        })
    })
    .await
    .unwrap();

    let statuses = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, status FROM jobs WHERE execution_id = 'e-claim' ORDER BY id",
                        (),
                    )
                    .await?;
                let mut statuses = Vec::new();
                while let Some(row) = rows.next().await? {
                    statuses.push((row.text(0)?, row.text(1)?));
                }
                Ok::<_, DbError>(statuses)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        statuses,
        vec![
            ("j-claimed".to_string(), "running".to_string()),
            ("j-unclaimed".to_string(), "pending".to_string()),
        ]
    );
}

#[tokio::test]
async fn stray_artifact_does_not_satisfy_missing_required_output() {
    let db = test_db().await;
    seed_job_with_stray_artifact(&db).await;

    let any = db
        .read(|conn| Box::pin(async move { artifact_fact(conn, "j-1", None).await }))
        .await
        .unwrap();
    assert_eq!(
        any,
        Some(false),
        "unnamed contract falls back to any-artifact presence, unconfirmed"
    );
}

#[tokio::test]
async fn named_required_artifact_satisfies_gate() {
    let db = test_db().await;
    seed_job_with_stray_artifact(&db).await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at) VALUES ('a-pr','j-1','pull_request','{}',2,'create-pr',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

    let present = db
        .read(|conn| Box::pin(async move { artifact_fact(conn, "j-1", Some("create-pr")).await }))
        .await
        .unwrap();
    assert_eq!(
        present,
        Some(false),
        "the required create-pr artifact is present and unconfirmed"
    );
}

#[tokio::test]
async fn standalone_job_derives_from_live_turn_and_run_facts() {
    let db = test_db().await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-standalone','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-standalone','w-standalone','P','standalone','/tmp/standalone',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, project_id, status, node_name, created_at, updated_at) VALUES ('j-idle','p-standalone','running','thread',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-idle','j-idle','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-idle','s-idle','j-idle',1,'cancelled','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO jobs (id, project_id, status, node_name, created_at, updated_at) VALUES ('j-live','p-standalone','idle','thread',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-live','j-live','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('t-live','s-live','j-live',1,'pending','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at) VALUES ('r-live','j-live','p-standalone','live',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();

    let idle = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-idle").await }))
        .await
        .unwrap();
    let running = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-live").await }))
        .await
        .unwrap();
    assert_eq!(idle, JobStatus::Idle);
    assert_eq!(running, JobStatus::Running);
}

#[tokio::test]
async fn standalone_recompute_preserves_delegated_child_terminal_outcomes() {
    let db = test_db().await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-child','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-child','w-child','P','child','/tmp/child',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, project_id, status, node_name, created_at, updated_at) VALUES ('j-parent','p-child','running','parent',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, project_id, parent_job_id, status, node_name, created_at, updated_at) VALUES ('j-complete','p-child','j-parent','complete','child',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, project_id, parent_job_id, status, node_name, created_at, updated_at) VALUES ('j-failed','p-child','j-parent','failed','child',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();

    let complete = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-complete").await }))
        .await
        .unwrap();
    let failed = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "j-failed").await }))
        .await
        .unwrap();

    assert_eq!(complete, JobStatus::Complete);
    assert_eq!(failed, JobStatus::Failed);
}
