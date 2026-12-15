//! Moved from cairn-core `orchestrator/lifecycle/reseed_fallback_tests.rs`.

use cairn_core::internal::orchestrator::lifecycle::handle_session_crash;
use cairn_core::internal::orchestrator::lifecycle::reseed_fallback_tests::*;
use cairn_core::internal::orchestrator::lifecycle::run_digest_reseed_fallback;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolvable_resume_plans_a_reseed_and_records_the_notice() {
    let db = test_db().await;
    seed_crashed_run(
        &db,
        "run-unresolvable",
        "sess-unresolvable",
        "resume",
        Some("session_unresolvable"),
    )
    .await;
    let orch = test_orchestrator(db);

    let plan = handle_session_crash(&orch, "run-unresolvable")
        .expect("a crashed unresolvable resume must plan a digest reseed");
    assert_eq!(plan.job_id, "job-reseed");
    assert_eq!(plan.session_id, "sess-unresolvable");

    run_digest_reseed_fallback(&orch, &plan);

    let notices = reseed_notices(&orch).await;
    assert_eq!(
        notices.len(),
        1,
        "the user must see why a digest-seeded turn is about to appear"
    );
    assert_eq!(notices[0]["kind"], "digest_reseed");
    assert!(
        notices[0]["seedBytes"].as_u64().unwrap_or(0) > 0,
        "the rebuilt session is seeded from the job's own transcript"
    );
}

/// A fork whose source the CLI could not resolve crashed before its own
/// conversation was confirmed. The backstop rebuilds it from the job's
/// history, so the seed carries the parent session's conversation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unresolvable_fork_is_reseeded_from_its_parents_conversation() {
    const MARKER: &str = "MARKER-9394-forked-parent";
    let db = test_db().await;
    seed_crashed_fork(&db, MARKER).await;
    let orch = test_orchestrator(db);

    let plan = handle_session_crash(&orch, "run-fork")
        .expect("a crashed unresolvable fork must plan a digest reseed");
    assert_eq!(plan.session_id, "sess-fork");
    run_digest_reseed_fallback(&orch, &plan);

    let notices = reseed_notices(&orch).await;
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["kind"], "digest_reseed");
    let seeds = seed_contents(&orch).await;
    assert!(
        seeds.iter().any(|seed| seed.contains(MARKER)),
        "the seed carries the parent's conversation: {seeds:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_finalize_does_not_plan_a_second_reseed() {
    let db = test_db().await;
    seed_crashed_run(
        &db,
        "run-dupe",
        "sess-dupe",
        "resume",
        Some("session_unresolvable"),
    )
    .await;
    let orch = test_orchestrator(db);

    let plan = handle_session_crash(&orch, "run-dupe").expect("the first finalize plans");
    run_digest_reseed_fallback(&orch, &plan);
    assert!(
        handle_session_crash(&orch, "run-dupe").is_none(),
        "the per-session claim must hold across a duplicate finalize"
    );
    assert_eq!(
        reseed_notices(&orch).await.len(),
        1,
        "a declined fallback must not add a second notice"
    );
}
