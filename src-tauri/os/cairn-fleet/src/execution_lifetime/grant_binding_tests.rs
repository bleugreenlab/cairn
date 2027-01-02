use super::*;
use crate::host::GrantBindingError;
use cairn_common::executor_protocol::{CellOutcome, CellUnavailableReason};

#[test]
fn grant_binding_failure_retries_only_transient_failures_without_a_grant() {
    for (error, expected_retry) in [
        (
            GrantBindingError::Retry("branch busy".into()),
            Some("branch busy"),
        ),
        (GrantBindingError::Permanent("branch gone".into()), None),
    ] {
        let executed = grant_binding_failure(error);
        assert_eq!(executed.grant_binding_retry.as_deref(), expected_retry);
        assert!(matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::Preparation,
                ..
            }
        ));
        assert!(executed.grant_without_result.is_none());
        assert!(executed.abandoned_grant.is_none());
        assert!(executed.account.placement.is_none());
        assert!(executed.account.left_running.is_none());
    }
}
