use cairn_core::execution::jobs::lifecycle::GoalReconciliation;
use cairn_core::execution::jobs::lifecycle::JobRunnable;
use cairn_core::execution::jobs::GoalIntent;
use cairn_core::execution::jobs::GoalReactivation;
use cairn_core::internal::agent_process::process::GoalPause;
use cairn_core::internal::agent_process::process::GoalPauseClaim;
use cairn_core::internal::agent_process::process::PauseIntent;
use cairn_core::internal::backends::codex::*;

fn scripted_stdin(
    responses: Vec<serde_json::Value>,
) -> (
    Box<dyn cairn_core::internal::agent_process::process::SessionControl>,
    std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
) {
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            responses.into_iter().map(Ok).collect(),
            requests.clone(),
        ),
    );
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        "thread-1".to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        std::sync::Arc::new(std::sync::Mutex::new(None)),
    );
    (Box::new(stdin), requests)
}

#[test]
fn goal_less_thread_delivers_queued_message_and_review_wakes() {
    for (wake, content) in [
        ("queued message", "please also add a regression test"),
        (
            "review attention",
            "A review is ready. Read cairn://p/proj/42/1/builder/create-pr",
        ),
    ] {
        let (mut stdin, requests) = scripted_stdin(vec![
            serde_json::json!({ "result": { "goal": null } }),
            serde_json::json!({ "result": { "turn": { "id": "provider-successor" } } }),
        ]);

        reconcile_app_server_goal(
            stdin.as_mut(),
            &mut GoalPauseClaim::default(),
            GoalReconciliation::Active,
            GoalIntent::On,
        )
        .unwrap_or_else(|error| panic!("{wake} status steer failed: {error}"));
        send_app_server_user_message(stdin.as_mut(), content)
            .unwrap_or_else(|error| panic!("{wake} did not reach turn/start: {error}"));

        let sent = requests.lock().expect("requests lock");
        assert_eq!(sent[0]["method"], "thread/goal/get", "{wake}");
        assert_eq!(sent[1]["method"], "turn/start", "{wake}");
        assert_eq!(sent[1]["params"]["input"][0]["text"], content, "{wake}");
    }
}

#[test]
fn refusal_on_a_thread_that_does_have_a_goal_is_reported() {
    let (mut stdin, _requests) = scripted_stdin(vec![
        serde_json::json!({ "error": { "code": -32600, "message": "goal is budget limited" } }),
        serde_json::json!({ "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": "budgetLimited",
                "tokenBudget": 10, "tokensUsed": 10, "timeUsedSeconds": 0,
                "createdAt": 1, "updatedAt": 2
            } } }),
    ]);
    let error = reconcile_app_server_goal(
        stdin.as_mut(),
        &mut GoalPauseClaim::default(),
        GoalReconciliation::Active,
        GoalIntent::On,
    )
    .expect_err("a goal that exists but refuses the write is a real failure");
    assert!(
        error.contains("budget limited"),
        "unexpected error: {error}"
    );
}

#[test]
fn delivery_lifts_a_paused_goal_only_after_its_turn_starts() {
    use cairn_core::internal::agent_process::process::GoalPauseOwner;
    let wait = GoalPauseOwner::DurableWait {
        wait_id: "wait-1".into(),
    };
    let resolved = GoalReactivation::OwnedConditionResolved(wait.clone());
    let owned = GoalPause::Owned(wait.clone());
    struct Case<'a> {
        name: &'static str,
        goal: Option<&'static str>,
        refusal: FakeRefusal,
        claim: Option<GoalPause>,
        trigger: Option<&'a GoalReactivation>,
        runnable: JobRunnable,
        intent: GoalIntent,
        methods: &'static [&'static str],
        result: Option<GoalReactivationResult>,
        claim_after: Option<GoalPause>,
    }
    let base = |name, goal| Case {
        name,
        goal,
        refusal: FakeRefusal::Nothing,
        claim: None,
        trigger: None,
        runnable: JobRunnable::Attested,
        intent: GoalIntent::On,
        methods: &["thread/goal/get", "turn/start"],
        result: Some(GoalReactivationResult::Active),
        claim_after: None,
    };
    let lifted = &["thread/goal/get", "turn/start", "thread/goal/set active"];
    for case in [
        Case {
            methods: lifted,
            result: Some(GoalReactivationResult::Lifted {
                kind: "job_runnable",
                id: None,
            }),
            ..base("runnable job lifts an unowned pause", Some("paused"))
        },
        Case {
            claim: Some(owned.clone()),
            trigger: Some(&resolved),
            runnable: JobRunnable::Unknown,
            methods: lifted,
            result: Some(GoalReactivationResult::Lifted {
                kind: "durable_wait",
                id: Some("wait-1".into()),
            }),
            ..base("resolved wait lifts its own pause", Some("paused"))
        },
        Case {
            intent: GoalIntent::Off,
            methods: &["thread/goal/get", "thread/goal/set paused", "turn/start"],
            result: Some(GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::OperatorOff,
            }),
            ..base("goal turned off pauses before the send", Some("active"))
        },
        Case {
            claim: Some(owned.clone()),
            result: Some(GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::Paused(owned.clone()),
            }),
            claim_after: Some(owned.clone()),
            ..base("owned pause without its trigger stays", Some("paused"))
        },
        Case {
            runnable: JobRunnable::Unknown,
            result: Some(GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::Unattributed,
            }),
            ..base("unattested job leaves the pause", Some("paused"))
        },
        Case {
            result: Some(GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::Complete,
            }),
            ..base("complete goal is left complete", Some("complete"))
        },
        base("active goal is left active", Some("active")),
        base("goal-less thread only delivers", None),
        Case {
            refusal: FakeRefusal::TurnStart,
            claim: Some(GoalPause::Interrupted),
            result: None,
            claim_after: Some(GoalPause::Interrupted),
            ..base("failed send activates nothing", Some("paused"))
        },
        Case {
            refusal: FakeRefusal::Activation,
            claim: Some(GoalPause::Interrupted),
            methods: &[
                "thread/goal/get",
                "turn/start",
                "thread/goal/set active",
                "thread/goal/get",
            ],
            result: Some(GoalReactivationResult::ActivationFailed),
            claim_after: Some(GoalPause::Interrupted),
            ..base("failed activation keeps the delivery", Some("paused"))
        },
    ] {
        let name = case.name;
        let (mut control, requests, _) =
            fake_goal_control_for_test(case.goal, case.refusal, "delivered", "provider-live");
        let mut claim = GoalPauseClaim::default();
        if let Some(cause) = case.claim {
            claim.stake(PauseIntent::Stake(cause));
        }
        let result = deliver_and_reactivate_app_server_goal(
            control.as_mut(),
            &mut claim,
            &cairn_models::interface::session::SessionInput {
                content: &cairn_core::internal::agent_process::stdin::MessageContent::text("next"),
                session_id: "session-1",
                parent_tool_use_id: None,
                author: cairn_models::interface::session::InputAuthor::Operator,
            },
            case.trigger,
            case.runnable,
            case.intent,
        );
        assert_eq!(result.ok(), case.result, "{name}");
        let methods: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| match request["params"]["status"].as_str() {
                Some(status) => format!("{} {status}", request["method"].as_str().unwrap()),
                None => request["method"].as_str().unwrap().to_string(),
            })
            .collect();
        assert_eq!(methods, case.methods, "{name}");
        assert_eq!(claim.inspect(), case.claim_after, "{name}");
    }
}

#[test]
fn admission_lifts_an_interrupted_goal_only_while_the_operator_has_it_on() {
    let goal = |status: &str, updated_at: i64| {
        serde_json::json!({ "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": status,
                "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
                "createdAt": 1, "updatedAt": updated_at
            } } })
    };
    for (status, intent, responses, expected_methods, reactivated) in [
        (
            "paused",
            GoalIntent::On,
            vec![goal("paused", 2), goal("active", 3)],
            vec!["thread/goal/get", "thread/goal/set"],
            true,
        ),
        (
            "complete",
            GoalIntent::On,
            vec![goal("complete", 2)],
            vec!["thread/goal/get"],
            false,
        ),
        (
            "paused",
            GoalIntent::Off,
            vec![goal("paused", 2)],
            vec!["thread/goal/get"],
            false,
        ),
    ] {
        let (mut stdin, requests) = scripted_stdin(responses);
        let mut claim = GoalPauseClaim::default();
        claim.stake(PauseIntent::Stake(GoalPause::Interrupted));
        let result = reactivate_app_server_goal(
            stdin.as_mut(),
            &mut claim,
            Some(&GoalReactivation::Operator {
                kind: "explicit_resume",
                id: None,
            }),
            JobRunnable::Attested,
            intent,
        )
        .unwrap();
        assert_eq!(
            matches!(result, GoalReactivationResult::Lifted { .. }),
            reactivated,
            "{status} {intent:?}: {result:?}"
        );
        if intent == GoalIntent::Off {
            assert_eq!(
                result,
                GoalReactivationResult::StillPaused {
                    cause: GoalPauseCause::OperatorOff
                }
            );
        }
        let methods: Vec<_> = requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| request["method"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(methods, expected_methods, "{status} {intent:?}");
    }
}

#[test]
fn operator_off_pauses_an_active_goal_and_spends_a_resolved_wait() {
    let goal = |status: &str| {
        serde_json::json!({ "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": status,
                "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
                "createdAt": 1, "updatedAt": 2
            } } })
    };
    let (mut stdin, requests) = scripted_stdin(vec![goal("active"), goal("paused")]);
    let owner = cairn_core::internal::agent_process::process::GoalPauseOwner::DurableWait {
        wait_id: "wait-1".into(),
    };
    let mut claim = GoalPauseClaim::default();
    claim.stake(PauseIntent::Stake(GoalPause::Owned(owner.clone())));

    let result = reactivate_app_server_goal(
        stdin.as_mut(),
        &mut claim,
        Some(&GoalReactivation::OwnedConditionResolved(owner)),
        JobRunnable::Attested,
        GoalIntent::Off,
    )
    .unwrap();

    assert_eq!(
        result,
        GoalReactivationResult::StillPaused {
            cause: GoalPauseCause::OperatorOff
        }
    );
    assert_eq!(claim.inspect(), None, "the resolved wait is spent");
    let sent = requests.lock().unwrap();
    assert_eq!(sent[1]["method"], "thread/goal/set");
    assert_eq!(sent[1]["params"]["status"], "paused");
}

#[test]
fn status_update_requires_the_provider_to_acknowledge_the_requested_status() {
    let active_goal = serde_json::json!({ "result": { "goal": {
            "threadId": "thread-1", "objective": "assigned work", "status": "active",
            "tokenBudget": null, "tokensUsed": 0, "timeUsedSeconds": 0,
            "createdAt": 1, "updatedAt": 2
        } } });
    let (mut stdin, requests) = scripted_stdin(vec![active_goal.clone(), active_goal]);

    reconcile_app_server_goal(
        stdin.as_mut(),
        &mut GoalPauseClaim::default(),
        GoalReconciliation::Paused(
            cairn_core::internal::agent_process::process::JobPauseState::Blocked,
        ),
        GoalIntent::On,
    )
    .expect_err("an unapplied pause must not expose a suspension marker");
    assert_eq!(requests.lock().unwrap().len(), 2);
}

#[test]
fn a_pause_is_satisfied_by_every_goal_codex_will_not_continue() {
    let staked = Some(GoalPause::Interrupted);
    for (goal, refusal, satisfied, claim_after) in [
        (Some("active"), FakeRefusal::Nothing, true, staked.clone()),
        (Some("active"), FakeRefusal::PauseReplyLost, true, staked),
        (
            Some("active"),
            FakeRefusal::PauseAnswered("complete"),
            true,
            None,
        ),
        (
            Some("active"),
            FakeRefusal::PauseAnswered("blocked"),
            true,
            None,
        ),
        (
            Some("active"),
            FakeRefusal::PauseAnswered("usageLimited"),
            true,
            None,
        ),
        (
            Some("budgetLimited"),
            FakeRefusal::PauseAnswered("budgetLimited"),
            true,
            None,
        ),
        (Some("budgetLimited"), FakeRefusal::Pause, true, None),
        (Some("complete"), FakeRefusal::Nothing, true, None),
        (None, FakeRefusal::Nothing, true, None),
        (
            Some("active"),
            FakeRefusal::PauseAnswered("active"),
            false,
            None,
        ),
        (Some("active"), FakeRefusal::Pause, false, None),
    ] {
        let case = format!("{goal:?} {refusal:?}");
        let (mut control, requests, _) =
            fake_goal_control_for_test(goal, refusal, "delivered", "turn-live");
        let mut claim = GoalPauseClaim::default();
        let result = pause_goal_and_interrupt_app_server_turn(
            control.as_mut(),
            &mut claim,
            PauseIntent::Stake(GoalPause::Interrupted),
            cairn_models::interface::session::InterruptCause::ArtifactHandoff,
        );
        assert_eq!(result.is_ok(), satisfied, "{case}: {result:?}");
        assert_eq!(claim.inspect(), claim_after, "{case}");
        let sent = requests.lock().unwrap();
        assert_eq!(
            sent.iter()
                .any(|request| request["method"] == "turn/interrupt"),
            satisfied,
            "{case}: only a satisfied pause may interrupt the turn"
        );
        assert!(
            sent.iter()
                .all(|request| request["params"]["status"] != "active"),
            "{case}"
        );
    }
}

#[test]
fn a_failed_durable_wait_returns_the_goal_and_the_claim_it_took() {
    use cairn_core::internal::agent_process::process::GoalPauseOwner;
    let owned = GoalPause::Owned(GoalPauseOwner::DurableWait {
        wait_id: "wait-1".into(),
    });
    for (goal, refusal, stopped_meanwhile, staked, reactivated) in [
        ("active", FakeRefusal::Nothing, None, true, true),
        ("active", FakeRefusal::PauseReplyLost, None, true, true),
        ("paused", FakeRefusal::Nothing, None, true, false),
        (
            "active",
            FakeRefusal::Nothing,
            Some("complete"),
            true,
            false,
        ),
        ("active", FakeRefusal::Nothing, Some("blocked"), true, false),
        (
            "active",
            FakeRefusal::PauseAnswered("blocked"),
            None,
            false,
            false,
        ),
        (
            "active",
            FakeRefusal::PauseAnswered("complete"),
            None,
            false,
            false,
        ),
    ] {
        let case = format!("{goal} {refusal:?} then {stopped_meanwhile:?}");
        let (mut control, requests, _) =
            fake_goal_control_for_test(Some(goal), refusal, "delivered", "turn-live");
        let before = GoalPause::JobState(
            cairn_core::internal::agent_process::process::JobPauseState::Blocked,
        );
        let mut claim = GoalPauseClaim::default();
        claim.stake(PauseIntent::Stake(before.clone()));
        let pause = pause_app_server_goal_for_durable_wait(
            control.as_mut(),
            &mut claim,
            PauseIntent::Stake(owned.clone()),
        )
        .unwrap();
        assert_eq!(claim.inspect() == Some(owned.clone()), staked, "{case}");
        if let Some(status) = stopped_meanwhile {
            control
                .as_any_mut()
                .downcast_mut::<cairn_models::session::codex::CodexControl>()
                .unwrap()
                .set_goal(
                    None,
                    Some(serde_json::from_value(status.into()).unwrap()),
                    None,
                )
                .unwrap();
        }
        restore_app_server_goal_after_failed_durable_wait(control.as_mut(), &mut claim, pause)
            .unwrap();
        assert_eq!(
            claim.inspect(),
            Some(before),
            "{case}: a wait that never happened leaves no claim"
        );
        assert_eq!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request["params"]["status"] == "active"),
            reactivated,
            "{case}"
        );
    }
}

#[test]
fn a_refused_durable_wait_rewrites_active_only_while_its_pause_may_still_land() {
    for (refusal, rewritten) in [
        (FakeRefusal::Pause, true),
        (FakeRefusal::PauseAnswered("active"), false),
    ] {
        let (mut control, requests, _) =
            fake_goal_control_for_test(Some("active"), refusal, "delivered", "turn-live");
        assert!(pause_app_server_goal_for_durable_wait(
            control.as_mut(),
            &mut GoalPauseClaim::default(),
            PauseIntent::Stake(GoalPause::Interrupted),
        )
        .is_err());
        assert_eq!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request["params"]["status"] == "active"),
            rewritten,
            "{refusal:?}"
        );
    }
}

#[test]
fn premature_goal_turn_is_paused_and_interrupted_by_notification_identity() {
    let paused_goal = serde_json::json!({ "result": { "goal": {
            "threadId": "thread-1", "objective": "assigned work", "status": "paused",
            "tokenBudget": null, "tokensUsed": 7, "timeUsedSeconds": 8,
            "createdAt": 1, "updatedAt": 2
        } } });
    let (mut stdin, requests) = scripted_stdin(vec![
        paused_goal.clone(),
        paused_goal,
        serde_json::Value::Null,
    ]);

    assert!(pause_goal_and_interrupt_provider_turn(
        stdin.as_mut(),
        &mut GoalPauseClaim::default(),
        "provider-premature",
        PauseIntent::Reassert
    )
    .unwrap());

    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1]["method"], "thread/goal/set");
    assert_eq!(sent[1]["params"]["status"], "paused");
    assert_eq!(sent[2]["method"], "turn/interrupt");
    assert_eq!(sent[2]["params"]["threadId"], "thread-1");
    assert_eq!(sent[2]["params"]["turnId"], "provider-premature");
    assert!(
        !sent.iter().any(|request| request["method"] == "turn/start"),
        "deferral never creates a replacement provider turn"
    );
}

#[test]
fn user_interrupt_pauses_goal_before_idle_and_admission_reactivates_same_thread() {
    let goal = |status: &str| {
        serde_json::json!({
            "result": { "goal": {
                "threadId": "thread-1", "objective": "assigned work", "status": status,
                "tokenBudget": null, "tokensUsed": 7, "timeUsedSeconds": 8,
                "createdAt": 1, "updatedAt": 2
            }}
        })
    };
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![
                Ok(goal("active")),
                Ok(goal("paused")),
                Ok(serde_json::Value::Null),
                Ok(goal("paused")),
                Ok(serde_json::json!({ "result": { "turn": { "id": "turn-resumed" } } })),
                Ok(goal("active")),
            ],
            requests.clone(),
        ),
    );
    let mut stdin: Box<dyn cairn_core::internal::agent_process::process::SessionControl> =
        Box::new(cairn_models::session::codex::CodexControl::new(
            client,
            "thread-1".to_string(),
            "/tmp/project".to_string(),
            None,
            None,
            None,
            std::sync::Arc::new(std::sync::Mutex::new(Some("turn-live".to_string()))),
        ));

    let mut claim = GoalPauseClaim::default();
    assert!(pause_goal_and_interrupt_app_server_turn(
        stdin.as_mut(),
        &mut claim,
        PauseIntent::Stake(GoalPause::Interrupted),
        cairn_models::interface::session::InterruptCause::OperatorStop,
    )
    .unwrap());
    {
        let sent = requests.lock().unwrap();
        assert_eq!(
            sent.len(),
            3,
            "provider idle must not receive a successor turn/start"
        );
        assert_eq!(sent[1]["method"], "thread/goal/set");
        assert_eq!(sent[1]["params"]["status"], "paused");
        assert!(
            sent[1]["params"].get("objective").is_none(),
            "interrupt preserves the unfinished objective"
        );
        assert_eq!(sent[2]["method"], "turn/interrupt");
        assert_eq!(sent[2]["params"]["threadId"], "thread-1");
        assert_eq!(sent[2]["params"]["turnId"], "turn-live");
    }

    assert!(matches!(
        deliver_and_reactivate_app_server_goal(
            stdin.as_mut(),
            &mut claim,
            &cairn_models::interface::session::SessionInput {
                content: &cairn_core::internal::agent_process::stdin::MessageContent::text(
                    "continue after my interrupt"
                ),
                session_id: "session-1",
                parent_tool_use_id: None,
                author: cairn_models::interface::session::InputAuthor::Operator,
            },
            None,
            JobRunnable::Attested,
            GoalIntent::On,
        )
        .unwrap(),
        GoalReactivationResult::Lifted { .. }
    ));

    let sent = requests.lock().unwrap();
    assert_eq!(sent[3]["method"], "thread/goal/get");
    assert_eq!(sent[4]["method"], "turn/start");
    assert_eq!(sent[4]["params"]["threadId"], "thread-1");
    assert_eq!(
        sent[4]["params"]["input"][0]["text"],
        "continue after my interrupt"
    );
    assert_eq!(sent[5]["method"], "thread/goal/set");
    assert_eq!(sent[5]["params"]["status"], "active");
}

fn send_app_server_user_message(
    control: &mut dyn cairn_core::internal::agent_process::process::SessionControl,
    content: &str,
) -> Result<(), String> {
    control
        .send(&cairn_models::interface::session::SessionInput {
            content: &cairn_core::internal::agent_process::stdin::MessageContent::text(content),
            session_id: "session-1",
            parent_tool_use_id: None,
            author: cairn_models::interface::session::InputAuthor::Operator,
        })
        .map_err(String::from)
}
