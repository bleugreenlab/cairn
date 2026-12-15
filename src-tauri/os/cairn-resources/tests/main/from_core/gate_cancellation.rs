//! Moved from cairn-core `execution/gates/cancellation.rs` (`cancellation_api_tests`).

use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
use cairn_core::internal::execution::gates::sweep::testing::{count, env, execution};
use serde_json::json;

#[tokio::test]
async fn held_filing_preview_cancel_and_history_through_resource_api() {
    let env = env("cancel-resource-api.db").await;
    let caller = CallbackRequest {
        run_id: Some("run-coord".into()),
        ..Default::default()
    };
    let target = "cairn://p/prj/1/executions/1";
    let item = ChangeItem {
        target: "cairn://p/prj/1/executions".into(),
        mode: ChangeMode::Append,
        payload: Some(
            json!({"recipe":"chore","after":[{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]}),
        ),
    };
    cairn_resources::testing::mutations::dispatch_resource_change(
        &env.orch, &caller, 0, &item, false,
    )
    .await
    .unwrap();
    assert_eq!(count(&env, "SELECT COUNT(*) FROM executions WHERE filing_principal_kind = 'node' AND filing_principal_id = 'coord'").await, 1);
    let item = ChangeItem {
        target: target.into(),
        mode: ChangeMode::Patch,
        payload: Some(json!({"cancel":true})),
    };
    cairn_resources::testing::mutations::dispatch_resource_change(
        &env.orch, &caller, 0, &item, true,
    )
    .await
    .unwrap();
    assert_eq!(execution(&env, 1).await.1, "held");
    let forged = CallbackRequest {
        run_id: Some("absent".into()),
        ..Default::default()
    };
    assert!(
        cairn_resources::testing::mutations::dispatch_resource_change(
            &env.orch, &forged, 0, &item, false
        )
        .await
        .is_err()
    );
    let mixed = ChangeItem {
        payload: Some(json!({"cancel":true, "after":[]})),
        ..item.clone()
    };
    assert!(
        cairn_resources::testing::mutations::dispatch_resource_change(
            &env.orch, &caller, 0, &mixed, false
        )
        .await
        .is_err()
    );
    cairn_resources::testing::mutations::dispatch_resource_change(
        &env.orch, &caller, 0, &item, false,
    )
    .await
    .unwrap();
    let operator = CallbackRequest {
        origin: Some(DispatchOrigin::DesktopOperator),
        ..Default::default()
    };
    cairn_resources::testing::mutations::dispatch_resource_change(
        &env.orch, &operator, 0, &item, false,
    )
    .await
    .unwrap_err();
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM execution_supersessions WHERE reason = 'withdrawn'"
        )
        .await,
        1
    );
}
