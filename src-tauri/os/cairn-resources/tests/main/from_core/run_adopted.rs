//! Moved from cairn-core `mcp/handlers/run/adopted.rs` (`parked_cancel_tests`).

use cairn_core::internal::mcp::handlers::durable_suspend;
use cairn_core::internal::mcp::handlers::durable_suspend::Condition;
use cairn_core::internal::mcp::handlers::run::adopted::parked_cancel_testing::*;
use cairn_core::internal::mcp::handlers::run::adopted::*;
use cairn_core::internal::mcp::handlers::run::detached;
use cairn_core::internal::mcp::handlers::run::PersistedSettlement;
use std::time::Duration;

#[tokio::test]
async fn a_parked_publication_cancel_is_sealed_with_its_adopted_report() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = fixture(root.path()).await;
    let condition = Condition::RunBatch {
        request_id: "parked-note".into(),
        commits: false,
        label: Some("parked publication".into()),
        host: false,
        identity: None,
        verdict_only: false,
        settlement: Some(Box::new(PersistedSettlement::for_test(None, None, None))),
        bound: None,
    };
    park_condition(&db, "wait-note", condition).await;
    assert!(detached::live_control("parked-note").is_none());
    orch.fleet
        .observe_result_upload("parked-note", "attempt-1", Some(12_000_000));
    let report = cairn_core::internal::mcp::handlers::run::cancel::cancel_batch(
        &orch,
        &db,
        "parked-note",
        "first",
        Duration::ZERO,
    )
    .await;
    assert_eq!(
        report,
        cairn_core::internal::mcp::handlers::run::cancel::CancelReport::AlreadySettling
    );
    // Another principal must not replace the original cause.
    detached::record_publication_cancel(&db, "parked-note", "second")
        .await
        .unwrap();
    let record = durable_suspend::pending_run_batch_wait(&db, "parked-note")
        .await
        .unwrap()
        .unwrap();
    let Condition::RunBatch {
        settlement: Some(settlement),
        ..
    } = record.condition
    else {
        panic!("the existing settlement must remain intact");
    };
    let note = settlement.late_cancel.unwrap();
    assert!(note.contains("by first,"), "{note}");
    assert!(!note.contains("second"), "{note}");
    assert!(detached::load(&db, "parked-note").await.unwrap().is_none());
    assert!(!orch.fleet.was_retired_for_test("parked-note"));
    let page = cairn_resources::testing::read_cairn_resource(
        &orch,
        &Default::default(),
        "cairn://p/prj/1/1/builder/batches/parked-note",
    )
    .await;
    assert!(page.contains(&format!("Cancel: {note}.")), "{page}");

    // The claim predates the cancel; sealing reads the durable note at the
    // write boundary, not a snapshot captured before publication awaited.
    db.execute(
        "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms,claimed_by_incarnation)
         VALUES('parked-note','attempt-1','job-1','executor','machine','{}','publishing',1,'incarnation')",
        (),
    ).await.unwrap();
    let row = AdoptedRow {
        request_id: "parked-note".into(),
        attempt_id: "attempt-1".into(),
        executor_id: "executor".into(),
        machine: "machine".into(),
        outcome_json: "{}".into(),
        state: "publishing".into(),
        report: None,
    };
    let sealed = record_settlement(&db, &row, "incarnation", "completed")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sealed, format!("completed\n\nNote: {note}."));
    assert!(record_settlement(&db, &row, "incarnation", "different")
        .await
        .unwrap()
        .is_none());
    // A cancel crossing the report's sealing boundary cannot create a
    // note the immutable report could no longer carry.
    db.execute("UPDATE agent_waits SET condition_json=json_remove(condition_json,'$.settlement.late_cancel') WHERE id='wait-note'", ()).await.unwrap();
    detached::record_publication_cancel(&db, "parked-note", "after-seal")
        .await
        .unwrap();
    let unchanged = db.query_opt_text(
        "SELECT json_extract(condition_json,'$.settlement.late_cancel') FROM agent_waits WHERE id='wait-note'", (),
    ).await.unwrap();
    assert_eq!(unchanged, None);
}
