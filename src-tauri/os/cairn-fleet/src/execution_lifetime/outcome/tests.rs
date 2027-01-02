use super::*;

#[test]
fn the_first_cancel_cause_stands_and_the_ledger_stays_bounded() {
    let mut causes = CancelCauses::default();
    let first = ("first".to_string(), "attempt".to_string());
    causes.record(first.clone(), CancelCause::Superseded);
    causes.record(first.clone(), CancelCause::JobStopped);
    assert_eq!(causes.take(&first), Some(CancelCause::Superseded));
    assert_eq!(causes.take(&first), None);

    for index in 0..=RECENT_CANCEL_CAUSES {
        causes.record((index.to_string(), "a".into()), CancelCause::JobStopped);
    }
    assert_eq!(causes.causes.len(), RECENT_CANCEL_CAUSES);
    assert_eq!(causes.take(&("0".to_string(), "a".to_string())), None);
}
