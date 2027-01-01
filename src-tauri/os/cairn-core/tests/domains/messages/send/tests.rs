use cairn_core::messages::delivery::{NudgeOutcome, UnsteeredCall};
use cairn_core::messages::send::{recipient_outcome, RecipientWake};

#[test]
fn an_escalation_that_steers_nothing_names_the_call_its_reason_and_its_age() {
    let since_ms = chrono::Utc::now().timestamp_millis() - 50 * 60_000;
    let reply = recipient_outcome(RecipientWake::Settled(Ok(NudgeOutcome::Steered {
        calls: vec!["run".into()],
        detached: Vec::new(),
        kept: vec![UnsteeredCall {
            label: "slow review".into(),
            why: "its batch runs inside Cairn on the runner".into(),
            queued: false,
            since_ms,
        }],
        ended_waits: Vec::new(),
        set_aside_tasks: Vec::new(),
    })));
    assert!(
        reply.starts_with(
            "It is in a `run` call (`slow review`) whose batch has been running for 50m "
        ),
        "{reply}"
    );
    assert!(
        reply.contains(
            "which was not answered early because its batch runs inside Cairn on the runner. \
                 It reads your message when that call returns"
        ),
        "{reply}"
    );
    assert!(reply.contains("action:\"stop\""), "{reply}");
}
