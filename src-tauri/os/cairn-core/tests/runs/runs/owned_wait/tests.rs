use super::settled_result;

#[test]
fn an_unheld_batch_with_no_record_is_lost_only_past_the_grace() {
    use super::{unheld_batch_lost, BATCH_UNHELD_GRACE_MS};
    let uri = "cairn://p/cairn/1/1/builder/batches/3";
    let why = "its call detached it but no detached record exists";
    let now = 10 * BATCH_UNHELD_GRACE_MS;
    let old = Some(now - BATCH_UNHELD_GRACE_MS);
    assert_eq!(unheld_batch_lost(uri, why, true, old, now), None);
    assert_eq!(unheld_batch_lost(uri, why, false, Some(now - 1), now), None);
    assert_eq!(unheld_batch_lost(uri, why, false, None, now), None);
    let lost = unheld_batch_lost(uri, why, false, old, now).unwrap();
    assert!(lost.starts_with(&format!("Batch {uri} lost")), "{lost}");
    assert!(lost.contains(why), "{lost}");
}

#[tokio::test]
async fn a_wait_on_vanished_check_requests_errors_rather_than_passing() {
    use cairn_core::runs::durable_suspend::{testing::durable_env, Condition, Record};
    let (orch, base, _) = durable_env().await;
    crate::unit_defaults(&orch);
    let record = Record {
        condition: Condition::CheckRequests {
            uri: "cairn://p/prj/1/1/builder/checks/requests".into(),
            project_id: "p".into(),
            ids: vec!["gone-1".into(), "gone-2".into()],
        },
        deadline: None,
        ..base
    };
    cairn_core::runs::durable_suspend::park_for_test(&orch.db.local, &record)
        .await
        .unwrap();
    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        super::trigger(orch.clone(), orch.db.local.clone(), record),
    )
    .await
    .expect("the first pass answers");
    let error = answer.expect_err("no request is not a pass");
    assert!(error.contains("gone-1, gone-2"), "{error}");
}

#[test]
fn an_unarmed_own_checks_wait_names_the_wake_and_the_next_turn() {
    let refusal = super::own_checks_unarmed(&["rust-tests".into(), "lint".into()]);
    assert!(
        refusal.contains("rust-tests, lint hold no verdict"),
        "{refusal}"
    );
    assert!(
        refusal.contains("payload:{subscribe:{kind:\"checks\"}}"),
        "{refusal}"
    );
    assert!(refusal.ends_with(super::OWN_CHECKS_NEXT_TURN), "{refusal}");
}

#[test]
fn a_settled_resume_carries_the_verdict_the_lanes_and_the_gaps() {
    use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
    use cairn_checks::status::settlement::HeadTurn;
    use cairn_checks::status::settlement::{classify, ChecksSnapshot};

    let lane = |name: &str, state: NodeCheckState| NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        pin_bump_suite: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: "review".to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        unverified_reason: None,
        progress: None,
        base_attribution: None,
        failures_account_for_red: false,
        evidence: None,
        plan_audit_note: None,
    };
    let statuses = vec![
        lane("rust-lint", NodeCheckState::Pending),
        lane("rust-tests", NodeCheckState::Passed),
    ];
    let snapshot = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: Some("issue merged before submission".to_string()),
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    let uri = "cairn://p/cairn/3427/1/builder/checks";
    let value: serde_json::Value =
        serde_json::from_str(&settled_result(uri, None, &snapshot, 1234)).unwrap();

    assert_eq!(value["outcome"], "settled");
    assert_eq!(value["checks"], uri);
    assert_eq!(value["verdict"], "incomplete");
    assert_eq!(value["elapsedMs"], 1234);
    assert_eq!(value["verdictless"][0], "rust-lint");
    let note = value["note"].as_str().unwrap();
    assert!(
        note.contains("No verdict for this tree: rust-lint."),
        "{note}"
    );
    assert!(!note.contains("stopped"), "{note}");
    assert_eq!(value["terminalReason"], "issue merged before submission");
    let lanes = value["lanes"].as_array().unwrap();
    assert_eq!(lanes.len(), 2);

    let statuses = vec![lane("rust-tests", NodeCheckState::Passed)];
    let clean = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    let value: serde_json::Value =
        serde_json::from_str(&settled_result(uri, Some("rust-tests"), &clean, 5)).unwrap();
    assert_eq!(value["verdict"], "passed");
    assert_eq!(value["suite"], "rust-tests");
    assert!(value.get("verdictless").is_none());
    assert!(value.get("note").is_none());

    let reason = "check preparation of `agent/x` conflicts with base `main`: Cargo.toml";
    let statuses: Vec<_> = ["api", "lint", "rust-tests"]
        .into_iter()
        .map(|name| NodeCheckStatus {
            notice: Some(format!(
                "Conflicts with base: {reason}. No current verdict."
            )),
            ..lane(name, NodeCheckState::Pending)
        })
        .collect();
    let conflicted = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: Some(reason.to_string()),
        wave_state: Some("conflicts_with_base".to_string()),
        retired: None,
        platform_gaps: Vec::new(),
    };
    let rendered = settled_result(uri, None, &conflicted, 5);
    assert_eq!(rendered.matches("Cargo.toml").count(), 2, "{rendered}");
    let value: serde_json::Value = serde_json::from_str(&rendered).unwrap();
    assert_eq!(
        value["lanes"],
        serde_json::json!(["- 3 lanes [no verdict recorded at this head]: api, lint, rust-tests"])
    );
    assert_eq!(
        value["verdictless"],
        serde_json::json!(["api", "lint", "rust-tests"])
    );
    assert!(
        value["note"]
            .as_str()
            .unwrap()
            .starts_with("No verdict for this tree for 3 lanes. Terminal reason: check"),
        "{value}"
    );
}

#[test]
fn an_ended_submission_lane_is_not_promised_to_a_coming_wave() {
    use cairn_checks::status::lane::{test_status, NodeCheckState};
    use cairn_checks::status::settlement::{classify, ChecksSnapshot, HeadTurn};

    let mut lost = test_status("heavy", "advisory", "handoff", NodeCheckState::Pending);
    lost.notice = Some("lost, no verdict: the machine went away".to_string());
    let statuses = vec![lost];
    let snapshot = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: Some("completed".to_string()),
        wave_state: Some("completed".to_string()),
        retired: None,
        platform_gaps: Vec::new(),
    };
    let uri = "cairn://p/cairn/1/1/builder/checks";
    let value: serde_json::Value =
        serde_json::from_str(&super::own_settled_result(uri, None, &snapshot, 5)).unwrap();
    assert_eq!(value["verdict"], "incomplete");
    assert_eq!(value["verdictless"], serde_json::json!(["heavy"]));
    assert!(value.get("terminalReason").is_none(), "{value}");
    let note = value["note"].as_str().unwrap();
    assert!(!note.contains("when this turn ends"), "{note}");
    assert!(value["lanes"][0]
        .as_str()
        .unwrap()
        .contains("the machine went away"));
}
