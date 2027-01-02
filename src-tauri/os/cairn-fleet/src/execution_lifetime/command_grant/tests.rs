use super::*;

#[test]
fn only_a_grant_refused_for_room_is_waited_out() {
    let waits = |invalid_launch, no_room| {
        crate::placement::classify_cell_outcome(
            &unsent_grant_outcome(crate::runtime::AdmissionSendError {
                invalid_launch,
                no_room,
                diagnostic: "refused".into(),
                blockers: Vec::new(),
                reason: cairn_common::executor_protocol::PlacementRejectionReason::Drained,
            }),
            crate::placement::LinkRestoration::NotRestoring,
        )
        .is_capacity()
    };
    assert!(waits(false, true));
    assert!(!waits(false, false));
    assert!(!waits(true, false));
}
