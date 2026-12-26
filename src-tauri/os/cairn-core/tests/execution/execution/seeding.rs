use cairn_core::execution::seeding::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ExecutionSnapshot, JobStatus};
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

mod tests {
    use super::*;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core::models::{RecipeFile, RecipeSnapshot, TriggerContext, TriggerType};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[derive(Default)]
    struct RecordingExecutor(std::sync::Mutex<Vec<String>>);

    impl cairn_core::internal::effects::executor::EffectExecutor for RecordingExecutor {
        fn execute<'a>(
            &'a self,
            _orch: &'a Orchestrator,
            workload: cairn_workflow::runtime::Workload,
        ) -> cairn_platform::stack::BoxFuture<
            'a,
            Result<Option<cairn_core::internal::effects::types::EffectResult>, String>,
        > {
            if let cairn_workflow::runtime::Workload::AgentJobs { jobs, .. } = workload {
                self.0
                    .lock()
                    .unwrap()
                    .extend(jobs.into_iter().map(|job| job.id));
            }
            Box::pin(std::future::ready(Ok(None)))
        }
    }

    const BUILD_YAML: &str =
        include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml");
    const WRITTEN: &str = "1caebad4b6e8f2ef02c8d03a9105b8b4a1db157f";

    fn build_snapshot() -> ExecutionSnapshot {
        let recipe = RecipeFile::from_yaml(BUILD_YAML)
            .expect("bundled recipe parses")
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
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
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
        }
    }

    fn node_id(snapshot: &ExecutionSnapshot, name: &str) -> String {
        snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == name)
            .unwrap_or_else(|| panic!("build has a {name} node"))
            .id
            .clone()
    }

    async fn home(snapshot: &ExecutionSnapshot) -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("seed.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(local.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::arm(&orch);
        let snapshot_json = snapshot.to_json().unwrap();
        local
            .write(|conn| {
                let snapshot_json = snapshot_json.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                    conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                    conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'Serialize jj subprocesses','active','none',1,1)", ()).await?;
                    conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','build','i-1','p-1','running',1,1,?1)", (snapshot_json.as_str(),)).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        (orch, local)
    }

    fn plan() -> serde_json::Value {
        serde_json::json!({"title": "Serialize jj subprocesses", "content": "Add a test-only lock."})
    }

    async fn job(db: &LocalDb, node_id: &str) -> cairn_core::db_records::DbJob {
        let node_id = node_id.to_string();
        db.read(|conn| {
            let node_id = node_id.clone();
            Box::pin(async move {
                cairn_core::db_records::load_live_job_by_execution_node_conn(conn, "e-1", &node_id)
                    .await
            })
        })
        .await
        .unwrap()
        .expect("the node has a job")
    }

    async fn builder_prompt(db: &Arc<LocalDb>, builder: &str) -> String {
        let (inputs, _) =
            cairn_workflow::inputs::resolve_inputs_and_schema(db.clone(), job(db, builder).await)
                .await
                .unwrap();
        cairn_workflow::advancement::format_resolved_inputs(&inputs)
    }

    async fn start_reasons(db: &LocalDb, job_id: &str) -> Vec<String> {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT start_reason FROM turns WHERE job_id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let mut reasons = Vec::new();
                while let Some(row) = rows.next().await? {
                    reasons.push(row.text(0)?);
                }
                Ok(reasons)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_seeded_planner_hands_the_builder_what_a_model_run_planner_would() {
        let snapshot = build_snapshot();
        let (planner, builder) = (node_id(&snapshot, "Planner"), node_id(&snapshot, "Builder"));

        let (orch, seeded_db) = home(&snapshot).await;
        create_jobs_for_execution_seeded(
            &orch,
            "e-1",
            &[SeededNode {
                node: "planner".to_string(),
                output: plan(),
                written_at_commit: Some(WRITTEN.to_string()),
            }],
        )
        .await
        .unwrap();

        let (ran_orch, ran_db) = home(&snapshot).await;
        cairn_core::execution::recipe::create_jobs_for_execution(&ran_orch, "e-1")
            .await
            .unwrap();
        let ran_planner = job(&ran_db, &planner).await;
        let data = serde_json::to_string(&plan()).unwrap();
        ran_db
            .write(|conn| {
                let (job_id, session) = (ran_planner.id.clone(), ran_planner.current_session_id.clone().unwrap());
                let data = data.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, started_at, ended_at, updated_at) VALUES ('t-ran', ?1, ?2, 1, 'complete', 'initial', 1, 1, 2, 2)",
                        params![session.as_str(), job_id.as_str()],
                    )
                    .await?;
                    cairn_core::artifacts::writes::insert_next_artifact_version(
                        conn, &job_id, "plan", "plan", &data, true, Some(WRITTEN), None,
                    )
                    .await?;
                    let derived =
                        cairn_workflow::advancement::recompute_job_status_conn(conn, &job_id)
                            .await?;
                    cairn_workflow::advancement::recompute::write_job_status(
                        conn,
                        &job_id,
                        &JobStatus::Pending,
                        &derived,
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let seeded_planner = job(&seeded_db, &planner).await;
        assert_eq!(seeded_planner.status, "complete");
        assert_eq!(seeded_planner.base_commit.as_deref(), Some(WRITTEN));
        assert_eq!(job(&ran_db, &planner).await.status, "complete");
        assert_eq!(
            start_reasons(&seeded_db, &seeded_planner.id).await,
            vec!["seeded"]
        );
        assert_eq!(
            start_reasons(&ran_db, &ran_planner.id).await,
            vec!["initial"]
        );

        let executor = Arc::new(RecordingExecutor::default());
        assert!(orch.set_executor(executor.clone()).is_ok());
        cairn_core::internal::effects::run::execute_effects(
            &orch,
            vec![
                cairn_core::internal::effects::types::WorkflowEffect::AdvanceDag {
                    execution_id: "e-1".to_string(),
                    outbox_entry_id: None,
                },
            ],
        )
        .await
        .unwrap();

        let builder_job = job(&seeded_db, &builder).await;
        assert_eq!(*executor.0.lock().unwrap(), [builder_job.id]);
        assert_eq!(job(&seeded_db, &planner).await.status, "complete");
        let seeded = builder_prompt(&seeded_db, &builder).await;
        assert_eq!(seeded, builder_prompt(&ran_db, &builder).await);
        assert!(
            seeded.contains("version 1 of `cairn://p/p/1/1/planner/plan`"),
            "{seeded}"
        );
        assert!(
            seeded.contains("**Serialize jj subprocesses**\n\nAdd a test-only lock."),
            "{seeded}"
        );
        assert!(
            !seeded.contains("seeded"),
            "provenance stays off the prompt: {seeded}"
        );
    }

    #[tokio::test]
    async fn a_seed_the_node_could_not_have_written_is_refused_and_files_nothing() {
        let snapshot = build_snapshot();
        let (orch, db) = home(&snapshot).await;
        let seed = |node: &str, output: serde_json::Value, commit: Option<&str>| SeededNode {
            node: node.to_string(),
            output,
            written_at_commit: commit.map(str::to_string),
        };
        for (seeds, refusal) in [
            (vec![seed("reviewer", plan(), None)], "not in the execution"),
            (
                vec![seed("planner", serde_json::json!({"title": "T"}), None)],
                "schema",
            ),
            (
                vec![seed("planner", plan(), Some("HEAD"))],
                "not a full lowercase commit id",
            ),
            (
                vec![seed("planner", plan(), None), seed("planner", plan(), None)],
                "seeded twice",
            ),
        ] {
            let error = create_jobs_for_execution_seeded(&orch, "e-1", &seeds)
                .await
                .expect_err(refusal);
            assert!(error.contains(refusal), "{error}");
        }
        let jobs = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT COUNT(*) FROM jobs WHERE execution_id = 'e-1'", ())
                        .await?;
                    Ok(rows
                        .next()
                        .await?
                        .map(|row| row.i64(0))
                        .transpose()?
                        .unwrap_or(0))
                })
            })
            .await
            .unwrap();
        assert_eq!(jobs, 0, "a refused seed creates no launchable node");
    }
}
