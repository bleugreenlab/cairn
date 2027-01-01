use cairn_attention::wakes::provider_limits::ProviderLimitHold;
use cairn_core::execution::jobs::lifecycle::{ContinuationIntent, HeldContinuation};
use cairn_core::execution::jobs::{ResumeContext, WakeCause};
use cairn_core::internal::orchestrator::wakes::pooled_recovery_testing::delivers_queued;

#[test]
fn only_a_whole_continuation_delivers_queued_input() {
    let queued = ResumeContext {
        delivers_queued: true,
        ..Default::default()
    };
    let whole = serde_json::to_string(&HeldContinuation::capture(
        None,
        Some(&queued),
        &ContinuationIntent::Normal,
        WakeCause::System,
    ))
    .unwrap();
    for (payload, delivers) in [
        (whole.as_str(), true),
        (r#"{"delivers_queued":true}"#, false),
        (r#"{"delivers_queued":true"#, false),
    ] {
        let hold: ProviderLimitHold = serde_json::from_value(serde_json::json!({
            "id": "hold", "jobId": "job", "kind": "resume", "backend": "codex",
            "boundarySource": "recheck", "observedCount": 1, "launchAttempts": 0,
            "launchFailuresJson": "[]", "state": "active", "createdAt": 1, "updatedAt": 1,
            "resumeJson": payload
        }))
        .unwrap();
        assert_eq!(delivers_queued(&hold), delivers, "{payload}");
    }
}
