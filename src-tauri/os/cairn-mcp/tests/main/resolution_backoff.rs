//! The resolved-resource reconcile pass backs off an owed cleanup it cannot
//! finish. The stuck resource is a resolved issue's running terminal, whose
//! stop is the callback host's.

use cairn_core::internal::execution::resolution_cleanups::testing::{
    schedule, stuck_orchestrator, NOW,
};
use cairn_core::internal::execution::resolution_cleanups::{
    note_acquisition, retry_delay_ms, RETRY_BASE_MS, RETRY_CAP_MS,
};
use cairn_core::internal::execution::teardown::reconcile_resolved_resources_at;

#[tokio::test]
async fn an_owed_cleanup_that_cannot_finish_is_not_retried_every_tick() {
    let root = tempfile::tempdir().unwrap();
    let orch = stuck_orchestrator("cleanups-backoff.db", root.path()).await;
    let db = &orch.db.local;
    let ((), first) = db
        .own_reads(reconcile_resolved_resources_at(&orch, NOW))
        .await;
    assert!(first.statements > 1, "the due entry is settled");
    let (attempts, retry_at, reason) = schedule(db, "issue", "done").await;
    assert_eq!((attempts, retry_at), (1, Some(NOW + RETRY_BASE_MS)));
    assert!(
        reason
            .as_deref()
            .is_some_and(|reason| reason.starts_with("cairn://p/p/2")),
        "the pending step is named: {reason:?}"
    );

    let ((), second) = db
        .own_reads(reconcile_resolved_resources_at(&orch, NOW + 1_000))
        .await;
    assert_eq!(second.statements, 1, "a deferred entry is not re-settled");
    assert_eq!(schedule(db, "issue", "done").await.0, 1);

    let due = NOW + RETRY_BASE_MS;
    reconcile_resolved_resources_at(&orch, due).await;
    let (attempts, retry_at, _) = schedule(db, "issue", "done").await;
    assert_eq!(
        (attempts, retry_at),
        (2, Some(due + 2 * RETRY_BASE_MS)),
        "once due it is settled again, and waits twice as long"
    );
    assert_eq!(retry_delay_ms(30), RETRY_CAP_MS);
}

#[tokio::test]
async fn an_acquisition_makes_a_deferred_cleanup_due_again() {
    let root = tempfile::tempdir().unwrap();
    let orch = stuck_orchestrator("cleanups-rearm.db", root.path()).await;
    let db = &orch.db.local;
    reconcile_resolved_resources_at(&orch, NOW).await;
    assert_eq!(schedule(db, "issue", "done").await.0, 1);
    assert_eq!(note_acquisition(db, "child").await.unwrap(), 1);
    assert_eq!(schedule(db, "issue", "done").await, (0, None, None));
    let ((), pass) = db
        .own_reads(reconcile_resolved_resources_at(&orch, NOW + 1_000))
        .await;
    assert!(pass.statements > 1, "the re-armed entry is settled at once");
    assert_eq!(
        schedule(db, "issue", "done").await.1,
        Some(NOW + 1_000 + RETRY_BASE_MS),
        "its backoff starts over"
    );
}
