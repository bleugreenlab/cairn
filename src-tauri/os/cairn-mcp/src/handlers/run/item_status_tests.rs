use cairn_common::read::{AnchoredText, RunBatchEnvelope, RunItemEnd};
use cairn_core::internal::runs::batches::settlement::{
    settled_envelope, BatchAnswer, RunFailure, SettledRunBatch,
};
use cairn_core::internal::runs::batches::types::ItemOutcome;

fn item(exit_code: i32) -> ItemOutcome {
    ItemOutcome {
        succeeded: exit_code == 0,
        exit_code: Some(exit_code),
        ..ItemOutcome::failed("cmd".to_string(), "out")
    }
}

const RAN_ON: &str = "Ran on **bbs** (linux). Took 1s.\n\nout\n\nExit code: 1";

fn settle(outcomes: Vec<ItemOutcome>, item_count: usize) -> RunBatchEnvelope {
    let settled = SettledRunBatch::settled(
        AnchoredText::new(RAN_ON.to_string(), Vec::new()),
        outcomes,
        item_count,
    );
    serde_json::from_str(&settled_envelope(settled)).unwrap()
}

#[test]
fn an_item_that_exits_one_fails_the_call_and_leads_the_text() {
    let envelope = settle(vec![item(1)], 1);
    assert!(envelope.is_error());
    assert_eq!(envelope.items[0].exit_code, Some(1));
    assert_eq!(envelope.items[0].ended, RunItemEnd::Exited);
    assert_eq!(
        envelope.text,
        format!("1 of 1 item failed: item 1 exited 1.\n\n{RAN_ON}")
    );
    let answer = BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap());
    assert!(answer.is_error);
    assert!(answer.resume_text.starts_with("1 of 1 item failed"));
}

#[test]
fn one_failure_in_a_batch_is_named_by_its_position() {
    let envelope = settle(vec![item(0), item(2)], 2);
    assert!(envelope.is_error());
    assert!(envelope
        .text
        .starts_with("1 of 2 items failed: item 2 exited 2.\n\nRan on"));
    assert!(envelope.items[0].succeeded);
    assert_eq!(envelope.items[1].exit_code, Some(2));
}

#[test]
fn an_all_success_batch_opens_as_it_always_did() {
    let envelope = settle(vec![item(0), item(0)], 2);
    assert!(!envelope.is_error());
    assert_eq!(envelope.text, RAN_ON);
    assert_eq!(envelope.items.len(), 2);
    assert!(!BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap()).is_error);
}

#[test]
fn items_a_stopped_sequential_batch_never_started_are_reported_as_not_run() {
    let envelope = settle(vec![item(1)], 3);
    assert_eq!(envelope.items.len(), 3);
    assert_eq!(envelope.items[2].ended, RunItemEnd::NotRun);
    assert!(envelope
        .text
        .starts_with("1 of 3 items failed: item 1 exited 1; item 2, item 3 did not run."));
}

#[test]
fn a_batch_that_ended_without_its_items_is_typed_by_its_failure() {
    let cancelled: RunBatchEnvelope =
        serde_json::from_str(&RunFailure::Cancelled(None).envelope()).unwrap();
    assert!(cancelled.is_error());
    assert!(cancelled.items.is_empty());
    assert_eq!(cancelled.batch.unwrap().ended, RunItemEnd::Cancelled);
    let lost: RunBatchEnvelope =
        serde_json::from_str(&RunFailure::LostToRestart { commits: false }.envelope()).unwrap();
    assert_eq!(lost.batch.unwrap().ended, RunItemEnd::Lost);
}
