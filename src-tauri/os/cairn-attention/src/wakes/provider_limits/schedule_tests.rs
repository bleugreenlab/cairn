use super::*;

fn hold() -> ProviderLimitHold {
    ProviderLimitHold {
        id: "stable-hold".into(),
        job_id: "j".into(),
        run_id: Some("r".into()),
        turn_id: Some("t".into()),
        kind: HoldKind::Yield,
        backend: "claude".into(),
        account_id: None,
        retry_not_before: Some(1000),
        boundary_source: "result_text".into(),
        observed_text: None,
        observed_count: 1,
        launch_attempts: 0,
        launch_failures_json: "[]".into(),
        state: "active".into(),
        created_at: 1,
        updated_at: 1,
        resolved_at: None,
        resume_gate: None,
        boundary_account_id: None,
        subject: None,
        resume_json: None,
        login_account_id: None,
    }
}

#[test]
fn a_launch_backoff_is_not_immediately_due() {
    for source in ["result_text", "account_switch", "recheck"] {
        let mut hold = hold();
        hold.boundary_source = source.into();
        hold.launch_attempts = 1;
        hold.launch_failures_json = r#"[{"at":1100,"retryable":true}]"#.into();
        if source == "recheck" {
            hold.retry_not_before = None;
            hold.updated_at = 1;
        }
        let backoff = hold.launch_backoff_until().unwrap();
        assert!(
            hold.next_due_at().unwrap() >= backoff,
            "the timer must not wake while resolve refuses launch backoff"
        );
        assert_eq!(hold.due_at(backoff - 1), None);
    }
}

#[test]
fn jitter_is_stable_bounded_and_a_gate_is_never_due() {
    let mut hold = hold();
    let due = hold.next_due_at().unwrap();
    assert!((1000..=1120).contains(&due));
    assert_eq!(hold.clone().next_due_at(), Some(due));
    assert_eq!(hold.due_at(due - 1), None);
    assert_eq!(hold.due_at(due), Some(due));
    hold.boundary_source = "account_switch".into();
    assert_eq!(
        hold.next_due_at(),
        Some(1000),
        "an account switch is not jittered"
    );
    hold.resume_gate = Some(RESUME_GATE_TOOL_IN_FLIGHT.into());
    assert_eq!(
        hold.due_at(i64::MAX),
        None,
        "a gated hold is never due, whatever its boundary"
    );
    assert!(!hold.releasable(), "nor released by a supply change");
    hold.resume_gate = Some(RESUME_GATE_LAUNCH_FAILED.into());
    assert_eq!(hold.due_at(i64::MAX), None);
}

#[test]
fn a_hold_with_no_reset_rechecks_on_a_bounded_clock() {
    for kind in [HoldKind::Yield, HoldKind::Launch, HoldKind::Resume] {
        let mut hold = hold();
        hold.kind = kind;
        hold.retry_not_before = None;
        hold.boundary_source = "recheck".into();
        hold.updated_at = 5_000;
        assert_eq!(hold.next_due_at(), Some(5_000 + SUPPLY_RECHECK_SECS));
        assert_eq!(hold.due_at(5_000 + SUPPLY_RECHECK_SECS - 1), None);
        assert!(hold.releasable());
        hold.state = "resolved".into();
        assert_eq!(hold.next_due_at(), None);
        assert!(!hold.releasable());
    }
}

#[test]
fn agy_holds_only_schedule_declared_resets() {
    for kind in [HoldKind::Yield, HoldKind::Launch, HoldKind::Resume] {
        let mut hold = hold();
        hold.backend = "agy".into();
        hold.kind = kind;
        hold.retry_not_before = None;
        assert_eq!(hold.next_due_at(), None);
        assert!(hold.releasable());
        hold.retry_not_before = Some(1000);
        assert!((1000..=1120).contains(&hold.next_due_at().unwrap()));
    }
}
