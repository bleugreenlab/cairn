use cairn_common::read::failed_run_items;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::detached::{self, DetachedState, INLINE_CAPTURE, SUCCEEDED_VERDICT};
use crate::orchestrator::Orchestrator;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CallBatchOutcome {
    Succeeded,
    Failed,
    Lost,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CallBatch {
    pub request_id: String,
    pub number: Option<i64>,
    pub call_number: Option<i64>,
    pub tool_use_id: String,
    pub state: String,
    pub outcome: Option<CallBatchOutcome>,
    pub failed_items: Option<Vec<usize>>,
    pub settled_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CallBatchResult {
    pub text: String,
    pub is_error: bool,
}

// WHY: a settled row with no notice was answered by its own call, so that call's tool result is the
// authority; an inline capture that owes a notice never reached its call. The output prefix covers
// the summary line alone, because one job can hold hundreds of megabytes of output.
const FOR_JOB: &str = "SELECT d.request_id, r.tool_use_id, d.state, d.verdict, d.settled_ms,
        CASE WHEN d.state='settled' AND d.verdict IS NOT ?3 THEN substr(d.output,1,512) END, r.number, r.call_number
     FROM run_batch_detached d JOIN run_batch_requests r ON r.request_id=d.request_id
     WHERE d.job_id=?1 AND r.tool_use_id IS NOT NULL
       AND (d.notified_ms IS NOT NULL OR (d.state IN ('parked','running') AND d.reason<>?2))
     ORDER BY d.created_ms, d.request_id";

pub async fn call_batches_for_job(db: &LocalDb, job_id: &str) -> Result<Vec<CallBatch>, String> {
    db.query_all(
        FOR_JOB,
        params![job_id.to_string(), INLINE_CAPTURE, SUCCEEDED_VERDICT],
        |row| {
            let state = row.text(2)?;
            let outcome = match state.as_str() {
                "lost" => Some(CallBatchOutcome::Lost),
                "settled" if row.opt_text(3)?.as_deref() == Some(SUCCEEDED_VERDICT) => {
                    Some(CallBatchOutcome::Succeeded)
                }
                "settled" => Some(CallBatchOutcome::Failed),
                _ => None,
            };
            Ok(CallBatch {
                request_id: row.text(0)?,
                number: row.opt_i64(6)?,
                call_number: row.opt_i64(7)?,
                tool_use_id: row.text(1)?,
                state,
                outcome,
                failed_items: row.opt_text(5)?.as_deref().and_then(failed_run_items),
                settled_ms: row.opt_i64(4)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn call_batch_result(
    db: &LocalDb,
    job_id: &str,
    request_id: &str,
) -> Result<Option<CallBatchResult>, String> {
    let batch = detached::load(db, request_id)
        .await?
        .filter(|batch| batch.job_id == job_id);
    Ok(batch.and_then(|batch| match batch.state {
        DetachedState::Parked | DetachedState::Running => None,
        DetachedState::Lost => Some(CallBatchResult {
            text: detached::lost_wait_text(&batch),
            is_error: true,
        }),
        DetachedState::Settled => Some(CallBatchResult {
            is_error: batch.verdict.as_deref() != Some(SUCCEEDED_VERDICT),
            text: batch.output.unwrap_or_default(),
        }),
    }))
}

pub fn announce(orch: &Orchestrator, job_id: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::run_batch_detached_db_change(job_id),
    );
}

pub(crate) async fn announce_for_run(orch: &Orchestrator, db: &LocalDb, run_id: &str) {
    match db
        .query_opt_text("SELECT job_id FROM runs WHERE id=?1", (run_id.to_string(),))
        .await
    {
        Ok(Some(job_id)) => announce(orch, &job_id),
        Ok(None) => {}
        Err(error) => log::warn!("could not announce the batches of run {run_id}: {error}"),
    }
}
