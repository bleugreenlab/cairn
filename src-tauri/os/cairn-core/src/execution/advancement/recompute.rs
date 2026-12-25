use super::*;

pub fn recompute_job(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    cairn_workflow::advancement::recompute::recompute_job(
        &crate::workflow_host::runtime(orch),
        job_id,
    )
}

pub fn reduce_delegated_child_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<JobStatus>, String> {
    cairn_workflow::advancement::recompute::reduce_delegated_child_job(
        &crate::workflow_host::runtime(orch),
        job_id,
    )
}

pub async fn heal_stuck_delegated_children(orch: &Orchestrator) {
    super::sweep_turnless_calls(orch).await;
    let runtime = crate::workflow_host::runtime(orch);
    cairn_workflow::advancement::recompute::heal_stuck_delegated_children(&runtime).await;
    heal_parked_parents(orch).await;
}

pub async fn heal_parked_parents(orch: &Orchestrator) -> usize {
    cairn_workflow::advancement::heal_parked_parents(&crate::workflow_host::runtime(orch)).await
}

pub fn recompute_execution_jobs(orch: &Orchestrator, execution_id: &str) -> Result<(), String> {
    cairn_workflow::advancement::recompute::recompute_execution_jobs(
        &crate::workflow_host::runtime(orch),
        execution_id,
    )
}

pub fn settle_stranded_jobs(
    orch: &Orchestrator,
    execution_id: &str,
    settle_job_ids: &std::collections::HashSet<String>,
) -> Result<Vec<JobStatusChange>, String> {
    cairn_workflow::advancement::recompute::settle_stranded_jobs(
        &crate::workflow_host::runtime(orch),
        execution_id,
        settle_job_ids,
    )
}

#[cfg(any(test, feature = "test-utils"))]
pub mod warm_provider_run_testing {
    use crate::models::{
        ExecutionSnapshot, RecipeFile, RecipeNodeType, RecipeSnapshot, TriggerContext, TriggerType,
    };
    use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{DbError, LocalDb, SearchIndex};
    use cairn_db::turso::params;
    use std::collections::HashMap;
    use std::sync::Arc;

    const BUILD: &str =
        include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml");

    pub struct Fixture {
        pub snapshot: ExecutionSnapshot,
        pub planner_node: String,
        pub builder_node: String,
        pub pr_node: String,
    }

    pub fn fixture() -> Fixture {
        let recipe = RecipeFile::from_yaml(BUILD)
            .expect("legacy build recipe fixture parses")
            .into_recipe(Some("default".to_string()), None);
        let agent_node = |agent: &str| -> String {
            recipe
                .nodes
                .iter()
                .find(|node| {
                    node.agent_config
                        .as_ref()
                        .and_then(|cfg| cfg.agent_config_id.as_deref())
                        == Some(agent)
                })
                .unwrap_or_else(|| panic!("build carries an agent node for `{agent}`"))
                .id
                .clone()
        };
        let pr_node = recipe
            .nodes
            .iter()
            .find(|node| node.node_type == RecipeNodeType::Pr)
            .expect("build carries a pr node")
            .id
            .clone();
        Fixture {
            planner_node: agent_node("planner"),
            builder_node: agent_node("build"),
            pr_node,
            snapshot: ExecutionSnapshot {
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
                    issue_id: Some("i-1".to_string()),
                    project_id: "p-1".to_string(),
                    trigger_type: TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
                inline_delegated_packets: vec![],
                created_at: 1,
            },
        }
    }

    pub async fn test_db(dir: &std::path::Path) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(dir.join("warm_run.db"))
            .await
            .unwrap();
        db
    }

    pub async fn seed(db: &LocalDb, fx: &Fixture) {
        let snapshot = fx.snapshot.to_json().unwrap();
        let planner_node = fx.planner_node.clone();
        let builder_node = fx.builder_node.clone();
        db.write(move |conn| {
            let snapshot = snapshot.clone();
            let planner_node = planner_node.clone();
            let builder_node = builder_node.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','build','i-1','p-1','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-planner','e-1',?1,'i-1','p-1','running','planner','Planner',1,1)", (planner_node.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-builder','e-1',?1,'i-1','p-1','pending','builder','Builder',2,2)", (builder_node.as_str(),)).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-planner','j-planner','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-builder','j-builder','codex','open',1,1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    pub async fn add_turn(
        db: &LocalDb,
        job: &str,
        id: &str,
        state: &str,
        end_reason: Option<&str>,
        created_at: i64,
    ) {
        insert_turn(db, job, id, state, "initial", end_reason, created_at).await;
    }

    async fn insert_turn(
        db: &LocalDb,
        job: &str,
        id: &str,
        state: &str,
        start_reason: &str,
        end_reason: Option<&str>,
        created_at: i64,
    ) {
        let (job, id) = (job.to_string(), id.to_string());
        let (state, start_reason) = (state.to_string(), start_reason.to_string());
        let end_reason = end_reason.map(str::to_string);
        db.write(move |conn| {
            let (job, id, state) = (job.clone(), id.clone(), state.clone());
            let (start_reason, end_reason) = (start_reason.clone(), end_reason.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, end_reason, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?4, ?4)",
                    params![
                        id.as_str(),
                        format!("s-{}", job.trim_start_matches("j-")).as_str(),
                        job.as_str(),
                        created_at,
                        state.as_str(),
                        start_reason.as_str(),
                        end_reason.as_deref()
                    ],
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    pub async fn add_run(db: &LocalDb, job: &str, id: &str, status: &str) {
        let (job, id, status) = (job.to_string(), id.to_string(), status.to_string());
        db.write(move |conn| {
            let (job, id, status) = (job.clone(), id.clone(), status.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO runs (id, job_id, issue_id, project_id, status, session_id, created_at, updated_at)
                     VALUES (?1, ?2, 'i-1', 'p-1', ?3, ?4, 1, 1)",
                    params![
                        id.as_str(),
                        job.as_str(),
                        status.as_str(),
                        format!("s-{}", job.trim_start_matches("j-")).as_str()
                    ],
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    pub async fn add_artifact(db: &LocalDb, job: &str, id: &str, name: &str, confirmed: i64) {
        let (job, id, name) = (job.to_string(), id.to_string(), name.to_string());
        db.write(move |conn| {
            let (job, id, name) = (job.clone(), id.clone(), name.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, '{}', 1, ?3, 1, 1)",
                    params![id.as_str(), job.as_str(), name.as_str(), confirmed],
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    pub async fn set_job_status(db: &LocalDb, job: &str, status: &str) {
        let (job, status) = (job.to_string(), status.to_string());
        db.write(move |conn| {
            let (job, status) = (job.clone(), status.clone());
            Box::pin(async move {
                conn.execute(
                    "UPDATE jobs SET status = ?1 WHERE id = ?2",
                    params![status.as_str(), job.as_str()],
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    pub type Harness = (
        Orchestrator,
        tokio::sync::mpsc::UnboundedReceiver<crate::effects::types::WorkflowEffect>,
    );

    pub fn orchestrator(db: LocalDb, dir: &std::path::Path) -> Harness {
        let search_index = Arc::new(SearchIndex::open_or_create(dir.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        let (effect_tx, effect_rx) = tokio::sync::mpsc::unbounded_channel();
        let orch = OrchestratorBuilder::new(
            db_state,
            services,
            dir.join("config"),
            crate::surface_testing::surface_ports(),
        )
        .effect_tx(Some(effect_tx))
        .build();
        (orch, effect_rx)
    }
}
