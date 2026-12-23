use crate::orchestrator::Orchestrator;
pub use cairn_checks::cache::*;
use cairn_common::shell_words::normalize_command;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointCacheResult {
    command: String,
    exit_code: i32,
    commit_sha: String,
    is_valid: bool,
    ran_at: i32,
}

pub async fn resolve_job_logical_head(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<String, JobLogicalHeadError> {
    cairn_checks::cache::resolve_job_logical_head(
        &orch.db,
        &orch.jj_binary_path,
        &orch.config_dir,
        job_id,
    )
    .await
}

pub(crate) fn get_job_logical_head_sha(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<String, String> {
    let orch = orch.clone();
    let job_id = job_id.to_string();
    run_checkpoint_cache_db(async move {
        resolve_job_logical_head(&orch, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

pub fn get_checkpoint_cache_result_impl(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<CheckpointCacheResult>, String> {
    let db = run_checkpoint_cache_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let job_id = job_id.to_string();
    let job_id_for_head = job_id.clone();
    let row = run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT c.command, c.exit_code, c.commit_sha, c.is_dirty,
                               c.ran_at
                        FROM checkpoint_command_cache c
                        WHERE c.job_id = ?1
                        ORDER BY c.ran_at DESC
                        LIMIT 1
                        ",
                        (job_id.as_str(),),
                    )
                    .await?;

                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };

                Ok(Some((
                    row.text(0)?,
                    row.i64(1)? as i32,
                    row.text(2)?,
                    row.i64(3)?,
                    row.i64(4)? as i32,
                )))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;

    let Some((command, exit_code, commit_sha, is_dirty, ran_at)) = row else {
        return Ok(None);
    };

    let current_sha = get_job_logical_head_sha(orch, &job_id_for_head).unwrap_or_default();
    let is_valid = commit_sha == current_sha && is_dirty == 0;

    Ok(Some(CheckpointCacheResult {
        command,
        exit_code,
        commit_sha: commit_sha[..7.min(commit_sha.len())].to_string(),
        is_valid,
        ran_at,
    }))
}

pub(crate) async fn record_missed_cache_checkpoints(
    orch: &Orchestrator,
    job_id: &str,
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) {
    for (command, exit_code) in missed_cache_checkpoints(items) {
        log::info!(
            "recording cache checkpoint for job {job_id} from its batch result; its callback was not answered"
        );
        record_cache_checkpoint(orch, job_id, command, exit_code).await;
    }
}

pub async fn record_cache_checkpoint(
    orch: &Orchestrator,
    job_id: &str,
    command: &str,
    exit_code: Option<i32>,
) {
    let checkpoint_cmd = match get_job_checkpoint_command(&orch.db.local, job_id).await {
        Some(cmd) => cmd,
        None => return,
    };

    let normalized_checkpoint = normalize_command(&checkpoint_cmd);
    let normalized_executed = normalize_command(command);

    if normalized_checkpoint != normalized_executed {
        return;
    }

    let commit_sha = match resolve_job_logical_head(orch, job_id).await {
        Ok(sha) => sha,
        Err(_) => return,
    };
    let is_dirty = false;
    let now = chrono::Utc::now().timestamp() as i32;

    let cache_id = uuid::Uuid::new_v4().to_string();
    if let Err(e) = orch
        .db
        .local
        .write(|conn| {
            let cache_id = cache_id.clone();
            let job_id = job_id.to_string();
            let command = command.to_string();
            let normalized_executed = normalized_executed.clone();
            let commit_sha = commit_sha.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM checkpoint_command_cache WHERE job_id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
                conn.execute(
                    "
                    INSERT INTO checkpoint_command_cache (
                        id, job_id, command, normalized_command, exit_code,
                        commit_sha, is_dirty, ran_at, created_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                    ",
                    (
                        cache_id.as_str(),
                        job_id.as_str(),
                        command.as_str(),
                        normalized_executed.as_str(),
                        exit_code.unwrap_or(-1),
                        commit_sha.as_str(),
                        if is_dirty { 1 } else { 0 },
                        now,
                        now,
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await
    {
        log::warn!("Failed to cache checkpoint result: {}", e);
        return;
    }

    log::info!(
        "Cached checkpoint command result for job {}: exit={}, sha={}, dirty={}",
        &job_id[..8.min(job_id.len())],
        exit_code.unwrap_or(-1),
        &commit_sha[..7.min(commit_sha.len())],
        is_dirty
    );
}

async fn get_job_checkpoint_command(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT j.recipe_node_id, e.snapshot
                    FROM jobs j
                    LEFT JOIN executions e ON j.execution_id = e.id
                    WHERE j.id = ?1
                    LIMIT 1
                    ",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(agent_node_id) = row.opt_text(0)? else {
                return Ok(None);
            };
            let Some(snapshot_json) = row.opt_text(1)? else {
                return Ok(None);
            };
            let snapshot: crate::models::ExecutionSnapshot =
                serde_json::from_str(&snapshot_json)
                    .map_err(|e| cairn_core_base::storage::DbError::Row(e.to_string()))?;

            let checkpoint_node = snapshot.recipe.nodes.iter().find(|node| {
                node.parent_id.as_deref() == Some(agent_node_id.as_str())
                    && node.node_type.to_string() == "checkpoint"
            });
            Ok(checkpoint_node
                .and_then(|node| node.checkpoint_config.as_ref())
                .and_then(|config| config.command.clone()))
        })
    })
    .await
    .ok()
    .flatten()
}
