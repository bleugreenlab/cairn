use super::*;
use cairn_common::executor_protocol::PolicyMode;
use cairn_common::requests::{FencedCommandAct, FencedCommandSandbox};

fn act(sandbox: Option<FencedCommandSandbox>) -> FencedCommandAct {
    FencedCommandAct {
        executor_id: "exec-1".into(),
        device_id: "device-1".into(),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "a".repeat(40),
        cwd: String::new(),
        command: "log show --last 5m".into(),
        timeout_ms: 90_000,
        node: "cairn://p/p/1/1/builder".into(),
        sandbox,
        declaration: None,
    }
}

#[test]
fn an_unsandboxed_act_is_placed_by_the_floor_but_carries_no_envelope() {
    let unsandboxed = OperatorAct::for_test(act(Some(FencedCommandSandbox::Unsandboxed)));
    let (request, batch) = operator_act_submission(&unsandboxed, "context".into());
    assert_eq!(batch.sandbox_mode, ProcessSandboxMode::OperatorUnsandboxed);
    assert_eq!(batch.containment, None);
    let selector = request.executor.as_ref().unwrap();
    assert_eq!(selector.containment, Some(credential_floor_envelope()));
    assert!(request.required_peer_features.is_empty());
    assert_eq!(
        batch.items[0].stop_grace_ms,
        Some(OPERATOR_ACT_STOP_GRACE_MS)
    );
    assert_eq!(batch.items[0].timeout_ms, 90_000);
    assert_eq!(request.timeout_ms, 90_000);
    assert_eq!(batch.items[0].sandbox_mode, None);
    assert_eq!(
        batch.items[0].effective_sandbox_mode(batch.sandbox_mode),
        Ok(ProcessSandboxMode::OperatorUnsandboxed)
    );
    assert!(selector
        .containment
        .as_ref()
        .unwrap()
        .matches_policy_mode(PolicyMode::of(batch.sandbox_mode))
        .is_ok());

    let floored = OperatorAct::for_test(act(None));
    let (request, batch) = operator_act_submission(&floored, "context".into());
    assert_eq!(batch.sandbox_mode, ProcessSandboxMode::CredentialFloor);
    assert_eq!(batch.containment, Some(credential_floor_envelope()));
    assert!(batch
        .containment
        .as_ref()
        .unwrap()
        .matches_policy_mode(PolicyMode::of(batch.sandbox_mode))
        .is_ok());
    assert!(request.required_peer_features.is_empty());
}
