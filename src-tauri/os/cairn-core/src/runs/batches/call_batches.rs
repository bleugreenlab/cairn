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
        CASE WHEN d.state='settled' AND d.verdict IS NOT ?3 THEN substr(d.output,1,512) END, r.number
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

#[cfg(test)]
mod tests {
    use super::super::{detached::testing::*, ledger};
    use super::*;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    use std::sync::Arc;

    fn observed_orch(db: Arc<LocalDb>) -> (Orchestrator, Arc<CapturingEmitter>) {
        let emitter = Arc::new(CapturingEmitter::new());
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            Arc::new(cairn_core_base::db::DbState::new(db, search)),
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(emitter.clone())
                    .build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        (orch, emitter)
    }

    fn announced(emitter: &CapturingEmitter) -> usize {
        emitter
            .events_named("db-change")
            .iter()
            .filter(|frame| frame["table"] == "run_batch_detached" && frame["jobId"] == "job")
            .count()
    }

    async fn called(db: &LocalDb, id: &str, reason: &str, state: DetachedState) {
        ledger::testing::seed(db, id, &format!("tool-{id}"), "job", "run", "p", 1).await;
        detached::insert(
            db,
            &detached::DetachedBatch {
                reason: reason.into(),
                state,
                ..running(id)
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_job_lists_the_batches_whose_calls_do_not_carry_their_result() {
        let db = Arc::new(db_with_job().await);
        let (orch, emitter) = observed_orch(db.clone());
        let early = "its call was answered early";
        called(&db, "parked", early, DetachedState::Parked).await;
        for id in ["running", "ok", "partial", "cancelled", "lost", "carried"] {
            called(&db, id, early, DetachedState::Running).await;
        }
        for id in ["inline", "inline-owed", "handed-off"] {
            called(&db, id, INLINE_CAPTURE, DetachedState::Running).await;
        }
        detached::insert(&db, &running("no-call")).await.unwrap();

        let settle = |id: &'static str, verdict: &'static str, output: &'static str| {
            let (orch, db) = (orch.clone(), db.clone());
            async move { detached::settle_and_deliver(&orch, &db, id, verdict, output).await }
        };
        assert!(settle("ok", "succeeded", "fine").await);
        assert_eq!(announced(&emitter), 1);
        let partial = "1 of 3 items failed: item 2 exited 1.\n\nRan on x.";
        assert!(settle("partial", "1 of 3 items failed", partial).await);
        assert!(settle("cancelled", "it was cancelled", "Run cancelled").await);
        assert!(settle("inline-owed", "succeeded", "after a restart").await);
        detached::mark_lost(&orch, &db, "lost", "its machine is gone")
            .await
            .unwrap();
        assert_eq!(announced(&emitter), 5);
        detached::settle_answered_inline(&orch, &db, "carried", "failed", "in the call").await;
        assert_eq!(
            announced(&emitter),
            6,
            "an inline answer retires a listed row"
        );
        detached::detach_inline(&orch, &db, "handed-off", early)
            .await
            .unwrap();
        assert_eq!(announced(&emitter), 7);
        detached::detach_inline(&orch, &db, "handed-off", early)
            .await
            .unwrap();
        assert_eq!(announced(&emitter), 7, "a second detach changes nothing");

        db.execute(
            "UPDATE run_batch_requests SET number=42 WHERE request_id='parked'",
            (),
        )
        .await
        .unwrap();
        let listed = call_batches_for_job(&db, "job").await.unwrap();
        assert_eq!(
            listed
                .iter()
                .find(|b| b.request_id == "parked")
                .unwrap()
                .number,
            Some(42)
        );
        let mut seen: Vec<_> = listed
            .iter()
            .map(|batch| {
                assert_eq!(batch.tool_use_id, format!("tool-{}", batch.request_id));
                assert_eq!(batch.settled_ms.is_some(), batch.outcome.is_some());
                (
                    batch.request_id.as_str(),
                    batch.state.as_str(),
                    batch.outcome,
                    batch.failed_items.clone(),
                )
            })
            .collect();
        seen.sort_by_key(|row| row.0);
        use CallBatchOutcome::*;
        assert_eq!(
            seen,
            vec![
                ("cancelled", "settled", Some(Failed), None),
                ("handed-off", "running", None, None),
                ("inline-owed", "settled", Some(Succeeded), None),
                ("lost", "lost", Some(Lost), None),
                ("ok", "settled", Some(Succeeded), None),
                ("parked", "parked", None, None),
                ("partial", "settled", Some(Failed), Some(vec![1])),
                ("running", "running", None, None),
            ]
        );

        let result = |id: &'static str| {
            let db = db.clone();
            async move { call_batch_result(&db, "job", id).await.unwrap() }
        };
        assert_eq!(
            result("partial").await,
            Some(CallBatchResult {
                text: partial.into(),
                is_error: true
            })
        );
        let lost = result("lost").await.unwrap();
        assert!(lost.is_error && lost.text.contains("its machine is gone"));
        assert_eq!(result("running").await, None);
        assert_eq!(
            call_batch_result(&db, "another-job", "ok").await.unwrap(),
            None
        );
    }
}
