use cairn_core::internal::orchestrator::lifecycle::handle_session_crash;
use cairn_core::internal::orchestrator::lifecycle::reseed_fallback_tests::{
    reseed_notices, seed_crashed_run, test_db, test_orchestrator,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_crashed_resume_is_only_logged() {
    let db = test_db().await;
    seed_crashed_run(&db, "run-ordinary", "sess-ordinary", "resume", None).await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();

    assert!(
        handle_session_crash(&orch, "run-ordinary").is_none(),
        "a resume that crashed for some other reason has no automatic recovery"
    );
    assert!(reseed_notices(&orch).await.is_empty());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fresh_run_never_plans_a_reseed() {
    let db = test_db().await;
    seed_crashed_run(
        &db,
        "run-fresh",
        "sess-fresh",
        "fresh",
        Some("session_unresolvable"),
    )
    .await;
    let orch = test_orchestrator(db);
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();

    assert!(
        handle_session_crash(&orch, "run-fresh").is_none(),
        "a fresh run passes no --resume flag, so it can never be the one to recover"
    );
    assert!(reseed_notices(&orch).await.is_empty());
}
