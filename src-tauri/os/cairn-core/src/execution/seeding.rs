use cairn_common::ids;
use cairn_db::turso::params;
use serde::Deserialize;

use crate::models::{
    Artifact, ExecutionSnapshot, Job, JobStatus, RecipeNodeType, TurnStartReason, TurnState,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SeededNode {
    pub node: String,
    pub output: serde_json::Value,
    #[serde(default)]
    pub written_at_commit: Option<String>,
}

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
            [] => {
                return Err(format!(
                    "seeded node `{}` is not in the execution",
                    seed.node
                ))
            }
            _ => {
                return Err(format!(
                    "seeded node `{}` names {} nodes; a seed must name exactly one",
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

pub async fn check_seeds_for_launch(
    orch: &Orchestrator,
    project_id: &str,
    request: &crate::models::ExecutionRequest,
    branch_target: Option<crate::models::BranchTarget>,
    seeds: &[SeededNode],
) -> Result<(), String> {
    if seeds.is_empty() {
        return Ok(());
    }
    let (_, snapshot) = crate::execution::recipe::prepare_issue_launch(
        orch,
        None,
        project_id,
        request,
        branch_target,
        None,
        None,
    )
    .await?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    check_seeds(orch, &db, &snapshot, seeds).await.map(|_| ())
}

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
    // WHY: derivation stores nothing; storing here makes the row's status the
    // derived one from the moment the transaction commits.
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
