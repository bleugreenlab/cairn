use super::super::{detached::testing::*, ledger};
use super::*;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use std::sync::Arc;

fn observed_orch(db: Arc<LocalDb>) -> (Orchestrator, Arc<CapturingEmitter>) {
    let emitter = Arc::new(CapturingEmitter::new());
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
            .unwrap(),
    );
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        Arc::new(cairn_core_base::db::DbState::new(db, search)),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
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
