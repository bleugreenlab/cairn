//! Moved from cairn-core `mcp/handlers/run/detached.rs` (`tests`).

use cairn_core::internal::mcp::handlers::run::detached::testing::*;
use cairn_core::internal::mcp::handlers::run::detached::*;
use cairn_core::internal::orchestrator::Orchestrator;

async fn page(orch: &Orchestrator, request_id: &str) -> String {
    cairn_resources::testing::request_lifecycle::read_request(orch, "p", request_id, false)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_commitless_batch_says_it_cannot_have_committed() {
    let orch = orch_with_job().await;
    insert(&orch.db.local, &batch(DetachedState::Running, false, None))
        .await
        .unwrap();
    let running = page(&orch, "req-1").await;
    assert!(
        running.contains("it has no commit_msg, so it cannot commit"),
        "{running}"
    );
    let mut row = batch(DetachedState::Settled, true, Some("abcdef1234567"));
    row.request_id = "settled".into();
    insert(&orch.db.local, &row).await.unwrap();
    let settled = page(&orch, "settled").await;
    assert!(
        settled.contains("Commits: commit abcdef123456"),
        "{settled}"
    );
    assert!(settled.contains("## Output\n\nok"), "{settled}");
}
