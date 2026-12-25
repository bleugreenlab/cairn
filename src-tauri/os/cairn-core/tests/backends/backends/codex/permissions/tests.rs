use cairn_core::authorization::containment_grants::session_for_run;
use cairn_core::authorization::permission::testing::{
    desktop_approval, seed_allow_all_permission, seed_two_sessions, test_orchestrator,
};
use cairn_core::authorization::permission::{
    resolve_permission_request, PermissionAnswer, PermissionDecision, PermissionScope,
};
use cairn_core::internal::backends::codex::permissions::*;

#[tokio::test]
async fn a_tool_allowed_for_one_session_is_not_allowed_for_another() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    let tool = "mcp__deploy__ship";
    orch.db
        .local
        .execute(
            "UPDATE permission_requests SET tool_name = ?1 WHERE id = 'perm-request-1'",
            (tool.to_string(),),
        )
        .await
        .unwrap();

    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval())
            .with_containment_scope(PermissionScope::Session),
    )
    .await
    .expect("the operator allows the tool for session A");

    let session_a = session_for_run(&orch, "run-1").await;
    let session_b = session_for_run(&orch, "run-parent").await;
    assert!(
        codex_mcp_tool_is_allowed(&orch, session_a.as_deref(), tool),
        "session A reuses its own grant"
    );
    assert!(
        !codex_mcp_tool_is_allowed(&orch, session_b.as_deref(), tool),
        "session B must not be answered by session A's grant"
    );
    assert!(
        !codex_mcp_tool_is_allowed(&orch, None, tool),
        "a run with no session holds nothing"
    );
}
