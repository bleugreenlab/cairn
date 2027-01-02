use cairn_box_setup::contract;
use cairn_box_setup_host::Status;
use cairn_db::storage::box_setups::{ClosedReason, SetupState};

fn state(stored: SetupState) -> contract::SetupState {
    use contract::SetupState as Sent;
    match stored {
        SetupState::Waiting => Sent::Waiting,
        SetupState::Paired => Sent::Paired,
        SetupState::Approved => Sent::Approved,
        SetupState::Proceeding => Sent::Proceeding,
        SetupState::Installed => Sent::Installed,
        SetupState::Ticketed => Sent::Ticketed,
        SetupState::Joined => Sent::Joined,
        SetupState::Closed => Sent::Closed,
    }
}

fn reason(stored: ClosedReason) -> contract::ClosedReason {
    use contract::ClosedReason as Sent;
    match stored {
        ClosedReason::Cancelled => Sent::Cancelled,
        ClosedReason::Expired => Sent::Expired,
        ClosedReason::Idle => Sent::Idle,
        ClosedReason::ClockWentBack => Sent::ClockWentBack,
        ClosedReason::HostRestarted => Sent::HostRestarted,
        ClosedReason::CustodyLost => Sent::CustodyLost,
        ClosedReason::RecordMismatch => Sent::RecordMismatch,
        ClosedReason::ApprovalMismatch => Sent::ApprovalMismatch,
        ClosedReason::RemovalMismatch => Sent::RemovalMismatch,
        ClosedReason::ChangeRefused => Sent::ChangeRefused,
    }
}

fn status(stored: Status) -> contract::SetupStatus {
    let Status {
        state: reached,
        closed_reason,
        closed_from,
        another_box_tried_the_stick,
        stick_removed_when_asked,
        approval_keys_changed,
        expires_at_ms,
    } = stored;
    contract::SetupStatus {
        setup_id: "setup".into(),
        installation_id: "installation".into(),
        state: state(reached),
        closed_reason: closed_reason.map(reason),
        closed_from: closed_from.map(state),
        another_box_tried_the_stick,
        approval_keys_changed,
        stick_removal_asked: stick_removed_when_asked,
        stick_removed_when_asked,
        expires_at_ms,
        box_pin: None,
        box_challenge: None,
        report: None,
        download: None,
        proposal: None,
        countdown_ms_left: None,
    }
}

#[test]
fn the_app_and_the_host_agree_on_what_a_restart_may_have_erased() {
    for (closed_from, erased) in [
        (SetupState::Waiting, false),
        (SetupState::Paired, false),
        (SetupState::Approved, false),
        (SetupState::Proceeding, true),
        (SetupState::Installed, true),
    ] {
        let stored = Status {
            state: SetupState::Closed,
            closed_reason: Some(ClosedReason::HostRestarted),
            closed_from: Some(closed_from),
            another_box_tried_the_stick: false,
            stick_removed_when_asked: false,
            approval_keys_changed: false,
            expires_at_ms: 1,
        };
        let said = stored.after_restart().unwrap();
        assert_eq!(!said.contains("Nothing was erased"), erased, "{said}");
        assert_eq!(status(stored).may_have_erased(), erased, "{said}");
    }
}

// WHY: the desktop cannot depend on cairn-db, so the app's words for these are its own. The matches above stop compiling when the record gains one.
#[test]
fn the_app_and_the_record_spell_every_state_and_reason_the_same() {
    for stored in [
        SetupState::Waiting,
        SetupState::Paired,
        SetupState::Approved,
        SetupState::Proceeding,
        SetupState::Installed,
        SetupState::Ticketed,
        SetupState::Joined,
        SetupState::Closed,
    ] {
        let sent = serde_json::to_value(state(stored)).unwrap();
        assert_eq!(sent, stored.as_str());
    }
    for stored in [
        ClosedReason::Cancelled,
        ClosedReason::Expired,
        ClosedReason::Idle,
        ClosedReason::ClockWentBack,
        ClosedReason::HostRestarted,
        ClosedReason::CustodyLost,
        ClosedReason::RecordMismatch,
        ClosedReason::ApprovalMismatch,
        ClosedReason::RemovalMismatch,
        ClosedReason::ChangeRefused,
    ] {
        let sent = serde_json::to_value(reason(stored)).unwrap();
        assert_eq!(sent, stored.as_str());
    }
}
