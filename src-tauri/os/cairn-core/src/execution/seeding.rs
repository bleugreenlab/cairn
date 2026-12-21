//! Launch-time seeded nodes: an agent node whose finished output the launch
//! supplies, so the node is recorded as complete without running.
//!
//! A seeded node carries exactly the facts a node that ran to completion leaves
//! behind, and nothing downstream can tell the two apart:
//!
//! - one work turn in `complete` state. Job status is never written by hand:
//!   the projection derives it from turns and artifacts, and the sweep would
//!   re-derive a hand-written `complete` back to a launchable `pending`. The
//!   seed is refused unless that same projection derives `Complete`.
//! - its terminal artifact, validated against the node's own output contract
//!   and stored confirmed through the ordinary version-chain insert, carrying
//!   the commit it was written against as its provenance.
//!
//! Consumers resolve that artifact through the same input path as any other
//! producer's, so the prompt a downstream node launches with is the one a
//! model-run producer would have handed it. The turn's `seeded` start reason
//! is the one difference, and it lives on the job's record (where an audit
//! reads it), never in anything a consumer's prompt renders.
//!
//! Seeds are applied in the transaction that creates the execution's jobs, so
//! there is no moment at which a seeded node is a pending, launchable job.

use cairn_common::ids;
use cairn_db::turso::params;
use serde::Deserialize;

use crate::models::{
    Artifact, ExecutionSnapshot, Job, JobStatus, RecipeNodeType, TurnStartReason, TurnState,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

/// A node a launch records as already complete, with the output it produced.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SeededNode {
    /// The node's URI segment (`planner` in `cairn://p/KEY/1/1/planner`). The
    /// recipe's own node ids are minted afresh for every snapshot, so the
    /// segment is the one name a caller can know before launching.
    pub node: String,
    /// The node's terminal artifact, as the node would have written it.
    pub output: serde_json::Value,
    /// The commit the output was written against: what a node that ran records
    /// from its branch head. Without it the artifact carries unknown
    /// provenance, as a branchless writer's does.
    #[serde(default)]
    pub written_at_commit: Option<String>,
}

/// A seed resolved against the snapshot it is applied to.
#[derive(Debug, Clone)]
struct CheckedSeed {
    segment: String,
    node_id: String,
    artifact_name: String,
    data: serde_json::Value,
    written_at_commit: Option<String>,
}

fn is_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

async fn check_seeds(
    orch: &Orchestrator,
    db: &LocalDb,
    snapshot: &ExecutionSnapshot,
    seeds: &[SeededNode],
) -> Result<Vec<CheckedSeed>, String> {
    let mut checked: Vec<CheckedSeed> = Vec::with_capacity(seeds.len());
    for seed in seeds {
        if checked.iter().any(|done| done.segment == seed.node) {
            return Err(format!("node `{}` is seeded twice", seed.node));
        }
        let matches: Vec<_> = snapshot
            .recipe
            .nodes
            .iter()
            .filter(|node| {
                cairn_workflow::node_segments::node_segment_base(
                    Some(node.name.as_str()),
                    None,
                    Some(node.id.as_str()),
                ) == seed.node
            })
            .collect();
        let node = match matches.as_slice() {
            [node] => *node,
            [] => return Err(format!("seeded node `{}` is not in the recipe", seed.node)),
            _ => {
                return Err(format!(
                    "seeded node `{}` names {} recipe nodes; a seed must name exactly one",
                    seed.node,
                    matches.len()
                ))
            }
        };
        if node.node_type != RecipeNodeType::Agent {
            return Err(format!("seeded node `{}` is not an agent node", seed.node));
        }
        if let Some(commit) = seed.written_at_commit.as_deref() {
            if !is_commit_id(commit) {
                return Err(format!(
                    "seeded node `{}`: writtenAtCommit `{commit}` is not a full lowercase commit id",
                    seed.node
                ));
            }
        }
        let node_id = node.id.clone();
        let contract = db
            .read(|conn| {
                let node_id = node_id.clone();
                let snapshot = snapshot.clone();
                Box::pin(async move {
                    cairn_workflow::inputs::find_downstream_artifact_schema_with_snapshot_conn(
                        conn, &snapshot, &node_id,
                    )
                    .await
                })
            })
            .await
            .map_err(|e| format!("seeded node `{}`: {e}", seed.node))?;
        let Some(contract) = contract else {
            return Err(format!(
                "seeded node `{}` declares no output: only a node with an output contract can be seeded",
                seed.node
            ));
        };
        let Some(artifact_name) = contract.artifact_name.clone() else {
            return Err(format!(
                "seeded node `{}`: its output contract names no artifact",
                seed.node
            ));
        };
        if !seed.output.is_object() {
            return Err(format!(
                "seeded node `{}`: output must be an object",
                seed.node
            ));
        }
        let mut data = seed.output.clone();
        crate::artifacts::writes::enforce_artifact_schema(
            orch,
            Some(&contract.schema),
            &seed.output,
            false,
            &mut data,
        )
        .map_err(|e| format!("seeded node `{}`: {e}", seed.node))?;
        checked.push(CheckedSeed {
            segment: seed.node.clone(),
            node_id,
            artifact_name,
            data,
            written_at_commit: seed.written_at_commit.clone(),
        });
    }
    Ok(checked)
}

/// Refuse seeds a launch of `recipe_id` could not apply, before anything is
/// filed, so a refused seed never leaves an execution behind.
pub async fn check_seeds_for_launch(
    orch: &Orchestrator,
    project_id: &str,
    recipe_id: &str,
    seeds: &[SeededNode],
) -> Result<(), String> {
    if seeds.is_empty() {
        return Ok(());
    }
    let snapshot =
        crate::execution::recipe::snapshot_for_launch(orch, project_id, recipe_id).await?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    check_seeds(orch, &db, &snapshot, seeds).await.map(|_| ())
}

/// Create an execution's jobs with `seeds` already complete.
///
/// The seeds are checked again against the stored snapshot (the one advancement
/// will read), and applied in the same transaction that creates the jobs.
pub async fn create_jobs_for_execution_seeded(
    orch: &Orchestrator,
    execution_id: &str,
    seeds: &[SeededNode],
) -> Result<Vec<Job>, String> {
    if seeds.is_empty() {
        return crate::execution::recipe::create_jobs_for_execution(orch, execution_id).await;
    }
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|e| e.to_string())?;
    let owned_execution_id = execution_id.to_string();
    let snapshot = db
        .read(|conn| {
            let execution_id = owned_execution_id.clone();
            Box::pin(async move {
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await
            })
        })
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("execution {execution_id} has no snapshot"))?;
    let checked = check_seeds(orch, &db, &snapshot, seeds).await?;
    let defaults = crate::execution::creation::project_default_branches(&orch.config_dir);
    let (jobs, artifacts) = db
        .write(|conn| {
            let checked = checked.clone();
            let defaults = defaults.clone();
            let execution_id = owned_execution_id.clone();
            Box::pin(async move {
                let jobs = crate::execution::advancement::create_jobs_for_execution_conn(
                    conn,
                    &*defaults,
                    &execution_id,
                )
                .await?;
                let mut artifacts = Vec::with_capacity(checked.len());
                for seed in &checked {
                    artifacts.push(apply_seed_conn(conn, &execution_id, seed).await?);
                }
                Ok((jobs, artifacts))
            })
        })
        .await
        .map_err(|e| format!("Failed to create seeded jobs: {e}"))?;
    for artifact in &artifacts {
        orch.notifier.artifact(&db, artifact).await;
    }
    Ok(jobs)
}

async fn apply_seed_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    seed: &CheckedSeed,
) -> DbResult<Artifact> {
    let mut rows = conn
        .query(
            "SELECT id, current_session_id FROM jobs
             WHERE execution_id = ?1 AND recipe_node_id = ?2
             ORDER BY created_at DESC, rowid DESC LIMIT 1",
            params![execution_id, seed.node_id.as_str()],
        )
        .await?;
    let (job_id, session_id) = match rows.next().await? {
        Some(row) => (row.text(0)?, row.opt_text(1)?),
        None => {
            return Err(DbError::internal(format!(
                "seeded node `{}` has no job in execution {execution_id}",
                seed.segment
            )))
        }
    };
    let session_id = session_id.ok_or_else(|| {
        DbError::internal(format!("seeded node `{}` has no session", seed.segment))
    })?;

    let now = chrono::Utc::now().timestamp();
    let turn_id = ids::mint_child(&job_id);
    conn.execute(
        "INSERT INTO turns (
            id, session_id, run_id, job_id, sequence, predecessor_id, state,
            yield_reason, start_reason, created_at, started_at, ended_at, updated_at
         ) VALUES (?1, ?2, NULL, ?3, 1, NULL, ?4, NULL, ?5, ?6, ?6, ?6, ?6)",
        params![
            turn_id.as_str(),
            session_id.as_str(),
            job_id.as_str(),
            TurnState::Complete.to_string(),
            TurnStartReason::Seeded.to_string(),
            now
        ],
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET base_commit = ?1, current_turn_id = ?2, started_at = ?3, updated_at = ?3
         WHERE id = ?4",
        params![
            seed.written_at_commit.as_deref(),
            turn_id.as_str(),
            now,
            job_id.as_str()
        ],
    )
    .await?;
    // The seeded turn is already complete and now heads the job, so nothing is running.
    let _ = cairn_db::stored_status::jobs::set_head_turn(
        conn,
        &job_id,
        cairn_db::stored_status::jobs::HeadTurn::Idle,
        now,
    )
    .await?;

    let data_json = serde_json::to_string(&seed.data)
        .map_err(|e| DbError::internal(format!("Failed to serialize seeded output: {e}")))?;
    let stored = crate::artifacts::writes::insert_next_artifact_version(
        conn,
        &job_id,
        &seed.artifact_name,
        &seed.artifact_name,
        &data_json,
        true,
        seed.written_at_commit.as_deref(),
        None,
    )
    .await?;

    let status = cairn_workflow::advancement::recompute_job_status_conn(conn, &job_id).await?;
    if status != JobStatus::Complete {
        return Err(DbError::internal(format!(
            "seeded node `{}` derives `{status}`, not `complete`; refusing the seed",
            seed.segment
        )));
    }
    // Derivation does not store its answer; the sweep does, through this same write. Storing it
    // here keeps the row's status the derived one from the moment the transaction commits.
    cairn_workflow::advancement::recompute::write_job_status(
        conn,
        &job_id,
        &JobStatus::Pending,
        &JobStatus::Complete,
    )
    .await?;

    Ok(Artifact {
        id: stored.artifact_id,
        job_id: Some(job_id),
        artifact_type: stored.artifact_type,
        schema_version: 1,
        data: seed.data.clone(),
        version: stored.version,
        parent_version_id: stored.parent_version_id,
        output_name: stored.output_name,
        created_at: stored.created_at as i64,
        updated_at: stored.updated_at as i64,
        seen_at: None,
        confirmed: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{RecipeFile, RecipeSnapshot, TriggerContext, TriggerType};
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[derive(Default)]
    struct RecordingExecutor(std::sync::Mutex<Vec<String>>);

    impl crate::effects::executor::EffectExecutor for RecordingExecutor {
        fn execute<'a>(
            &'a self,
            _orch: &'a Orchestrator,
            workload: cairn_workflow::runtime::Workload,
        ) -> cairn_platform::stack::BoxFuture<
            'a,
            Result<Option<crate::effects::types::EffectResult>, String>,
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
        include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml");
    const WRITTEN: &str = "1caebad4b6e8f2ef02c8d03a9105b8b4a1db157f";

    /// The bundled `build` recipe as one fixed snapshot, so two databases
    /// built from it share node ids and their prompts can be compared byte for
    /// byte.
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
            crate::surface_testing::surface_ports(),
        )
        .build();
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

    async fn job(db: &LocalDb, node_id: &str) -> crate::db_records::DbJob {
        let node_id = node_id.to_string();
        db.read(|conn| {
            let node_id = node_id.clone();
            Box::pin(async move {
                crate::db_records::load_live_job_by_execution_node_conn(conn, "e-1", &node_id).await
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

    /// The seeded Planner hands the Builder exactly what a Planner that ran and
    /// had its plan confirmed would: the same input resolution produces the
    /// same launch text, so a replay that seeds the plan is the production
    /// handoff and not a reconstruction of it. Only the turn's start reason
    /// tells the two apart.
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

        // A Planner that ran: its completed work turn and its plan, confirmed
        // by the operator, written at its branch head.
        let (ran_orch, ran_db) = home(&snapshot).await;
        crate::execution::recipe::create_jobs_for_execution(&ran_orch, "e-1")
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
                    crate::artifacts::writes::insert_next_artifact_version(
                        conn, &job_id, "plan", "plan", &data, true, Some(WRITTEN), None,
                    )
                    .await?;
                    // What the sweep does once that turn ends: derive, then store.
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
        crate::effects::run::execute_effects(
            &orch,
            vec![crate::effects::types::WorkflowEffect::AdvanceDag {
                execution_id: "e-1".to_string(),
                outbox_entry_id: None,
            }],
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
            (vec![seed("reviewer", plan(), None)], "not in the recipe"),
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
