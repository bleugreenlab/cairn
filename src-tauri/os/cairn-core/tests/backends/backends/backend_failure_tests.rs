use cairn_core::internal::backends::BackendFailure;

#[test]
fn exit_reason_round_trips() {
    for (failure, token) in [
        (BackendFailure::SessionUnresolvable, "session_unresolvable"),
        (BackendFailure::SessionIdInUse, "session_id_in_use"),
        (BackendFailure::StartupRejected, "session_start_rejected"),
    ] {
        assert_eq!(failure.exit_reason(), token);
        assert_eq!(
            BackendFailure::from_exit_reason(failure.exit_reason()),
            Some(failure)
        );
    }
}

#[test]
fn existing_exit_reasons_are_not_backend_failures() {
    // WHY: The shared exit_reason column also holds non-backend reasons.
    for reason in ["capacity_retry", "", "session unresolvable"] {
        assert_eq!(
            BackendFailure::from_exit_reason(reason),
            None,
            "{reason:?} must not decode as a backend failure"
        );
    }
}
