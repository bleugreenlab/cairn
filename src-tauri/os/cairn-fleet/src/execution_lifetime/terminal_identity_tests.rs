use super::*;
use cairn_common::executor_protocol::CellOutcome;

#[test]
fn mismatched_terminal_identity_is_rejected() {
    let outcome = CellOutcome::Cancelled {
        request_id: "r".into(),
        attempt_id: "old".into(),
    };
    assert!(!outcome_matches(&outcome, "r", "new"));
}
