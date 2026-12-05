//! Moved from cairn-core `orchestrator/inference_run.rs` (`tests`).

use cairn_core::internal::fleet::models;
use cairn_core::internal::fleet::models::requests::RequestState;
use cairn_core::internal::fleet::pools::PoolKey;
use cairn_core::internal::orchestrator::inference::now_ms;
use cairn_core::internal::orchestrator::inference_run::*;
use cairn_inference::DeploymentId;

#[tokio::test(flavor = "multi_thread")]
async fn cancel_ends_a_choosing_waiting_or_ready_run_cancelled() {
    let orch = cairn_resources::testing::test_orchestrator(
        cairn_core::internal::storage::migrated_test_db("inference-run-cancel").await,
    );
    let db = &orch.db.local;
    let request_for = |run: i64, pool: &'static str| async move {
        models::store::insert_request(
            db,
            &PoolKey::from(pool),
            &DeploymentId::from("d"),
            "org/Model",
            &requester(run),
            1,
        )
        .await
        .unwrap()
    };
    let state_of = |id: i64| async move {
        models::store::load_requests(db)
            .await
            .unwrap()
            .into_iter()
            .find(|request| request.id == id)
            .unwrap()
            .state
    };

    // Choosing: nothing bound yet.
    let (choosing, _) = claim(db, "org/Model", "box", None, "operator", now_ms(), None)
        .await
        .unwrap();
    cancel(&orch, choosing.id, "operator").await.unwrap();
    let ended = get_run(db, choosing.id).await.unwrap().unwrap();
    assert_eq!(ended.outcome.as_deref(), Some("cancelled"));
    assert_eq!(view(&orch, ended).await.unwrap().stage, RunStage::Cancelled);
    assert!(cancel(&orch, choosing.id, "operator")
        .await
        .unwrap_err()
        .contains("already ended"));

    // Waiting on placement: its request is cancelled with it.
    let (waiting, _) = claim(db, "org/Model", "halo", None, "operator", now_ms(), None)
        .await
        .unwrap();
    let request = request_for(waiting.id, "halo").await;
    cancel(&orch, waiting.id, "operator").await.unwrap();
    assert!(matches!(
        state_of(request).await,
        RequestState::Cancelled { .. }
    ));
    let ended = get_run(db, waiting.id).await.unwrap().unwrap();
    assert_eq!(view(&orch, ended).await.unwrap().stage, RunStage::Cancelled);

    // Ready: the answered request has nothing left to cancel.
    let (ready, _) = claim(db, "org/Model", "box", None, "operator", now_ms(), None)
        .await
        .unwrap();
    let request = request_for(ready.id, "box").await;
    models::store::settle(db, &[(request, RequestState::Ready { at: 2 })])
        .await
        .unwrap();
    cancel(&orch, ready.id, "operator").await.unwrap();
    assert!(matches!(
        state_of(request).await,
        RequestState::Ready { .. }
    ));
    let ended = get_run(db, ready.id).await.unwrap().unwrap();
    assert_eq!(ended.outcome.as_deref(), Some("cancelled"));
    assert_eq!(view(&orch, ended).await.unwrap().stage, RunStage::Cancelled);
}
