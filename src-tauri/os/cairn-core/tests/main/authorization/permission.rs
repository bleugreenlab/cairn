use cairn_common::authorization::AuthorityLifetimeKind;
use cairn_common::identity::{AppearanceTransport, PrincipalRef};
use cairn_core::authorization::handoff::{answerer_label, Handoff};
use cairn_core::authorization::permission::{testing::*, *};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{self, Orchestrator};
use cairn_core::models::{Fence, TurnState};
use cairn_core::runs::host_wait_successor::{
    ensure_host_wait_successor_conn, record_resume_error, start_inline_host_wait_successor,
    HostWaitKind, HostWaitSuccessor,
};
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

#[test]
fn operator_approval_rejects_actor_snapshot_mismatch() {
    let approval = desktop_approval();
    let other = PrincipalRef::Machine {
        device_id: "other-device".to_string(),
    };
    assert!(OperatorApproval::authenticated(other, approval.appearance().clone()).is_err());
}
async fn store_crossing(orch: &Orchestrator, crossing: cairn_core::authorization::fence::Crossing) {
    let tool_input = crossing.stored_tool_input_for_test().replace('\'', "''");
    orch.db
        .local
        .execute_script(format!(
            "UPDATE permission_requests SET tool_input = '{tool_input}' \
                 WHERE id = 'perm-request-1'"
        ))
        .await
        .unwrap();
}
async fn perm_status(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT status FROM permission_requests WHERE id = 'perm-request-1'",
            (),
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn an_allow_whose_holder_drifted_mints_nothing_and_asks_again() {
    use cairn_common::authorization::{AuthorityAudience, AuthorityPrincipal, AuthorityRequest};
    use cairn_common::bucket_place::{BucketAct, BucketPlace};
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    let facts = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                cairn_core::authorization::holder::holder_facts_conn(conn, "run-1").await
            })
        })
        .await
        .unwrap()
        .unwrap();
    assert!(facts.issue.as_ref().is_some_and(|issue| !issue.resolved));
    let place = BucketPlace::new("project-1", "t-owner", "b", vec!["runs".into()]).unwrap();
    let request =
        AuthorityRequest::bucket(&place, BucketAct::Read, facts, "read runs".into()).unwrap();
    let detail = cairn_core::authorization::authority_prompt::AuthorityPromptDetail::new(
        "read",
        &request,
        cairn_common::authorization::AuthorityReason::BucketAccess,
        AuthorityPrincipal {
            run_id: Some("run-1".into()),
            ..Default::default()
        },
        AuthorityAudience::workspace(cairn_core::authorization::WORKSPACE_ID),
        McpCallbackRequest::default(),
    );
    assert!(detail.minted.contains_key(&AuthorityLifetimeKind::Standing));
    orch.db
        .local
        .execute(
            "UPDATE permission_requests SET tool_input = ?1 WHERE id = 'perm-request-1'",
            [serde_json::to_string(&detail).unwrap()],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE issues SET status = 'closed', progress = 'closed', closed_at = 2, \
                 completed_at = 2 WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
    let mut responses = orch.permission_responses.subscribe();
    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval())
            .with_lifetime(Some(AuthorityLifetimeKind::Standing)),
    )
    .await
    .unwrap();
    let minted = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM authority_grants".to_string(),
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let fresh = cairn_core::authorization::holder::holder_facts_for_run(&orch, "run-1")
        .await
        .unwrap();
    assert!(
        fresh.issue.as_ref().is_some_and(|issue| issue.resolved),
        "the fixture must leave the issue resolved through the answer: {fresh:?}"
    );
    assert_eq!(minted, 0, "a drifted answer mints nothing");
    let (id, response) = responses.try_recv().expect("the answer is broadcast");
    assert_eq!(id, "perm-request-1");
    let response: serde_json::Value = serde_json::from_str(&response).unwrap();
    assert_eq!(
        response[HOLDER_DRIFT_KEY],
        cairn_core::authorization::authority_prompt::HOLDER_DRIFT_REFUSAL
    );
    assert!(
        response.get(GRANT_ERROR_KEY).is_none(),
        "drift is a re-ask, not a failed approval"
    );
}

async fn seed_drifted_bucket_card(orch: &Orchestrator) {
    use cairn_common::authorization::{AuthorityAudience, AuthorityPrincipal, AuthorityRequest};
    use cairn_common::bucket_place::{BucketAct, BucketPlace};
    seed_allow_all_permission(orch).await;
    let facts = cairn_core::authorization::holder::holder_facts_for_run(orch, "run-1")
        .await
        .unwrap();
    let place = BucketPlace::new("project-1", "t-owner", "b", vec!["runs".into()]).unwrap();
    let request =
        AuthorityRequest::bucket(&place, BucketAct::Read, facts, "read runs".into()).unwrap();
    let detail = cairn_core::authorization::authority_prompt::AuthorityPromptDetail::new(
        "read",
        &request,
        cairn_common::authorization::AuthorityReason::BucketAccess,
        AuthorityPrincipal::default(),
        AuthorityAudience::workspace(cairn_core::authorization::WORKSPACE_ID),
        McpCallbackRequest::default(),
    );
    assert!(detail.minted.contains_key(&AuthorityLifetimeKind::Standing));
    orch.db
        .local
        .execute(
            "UPDATE permission_requests SET tool_input = ?1 WHERE id = 'perm-request-1'",
            [serde_json::to_string(&detail).unwrap()],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE issues SET status = 'closed', progress = 'closed', closed_at = 2, \
                 completed_at = 2 WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
}

async fn minted_grants(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT COUNT(*) FROM authority_grants".to_string(),
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn a_suspended_card_whose_holder_drifted_is_replaced_by_a_fresh_card() {
    let orch = test_orchestrator().await;
    seed_drifted_bucket_card(&orch).await;
    let refused = match permission_verification_facts(
        &orch,
        "perm-request-1",
        false,
        AuthorityLifetimeKind::Standing,
    )
    .await
    {
        Ok(_) => panic!("a drifted card must not be verified"),
        Err(refused) => refused,
    };
    assert!(refused.contains("replaced by request"), "{refused}");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("withdrawn"));
    assert_eq!(minted_grants(&orch).await, 0);
    let (id, tool_use_id, tool_input) = orch
        .db
        .local
        .query_one(
            "SELECT id, tool_use_id, tool_input FROM permission_requests \
                 WHERE run_id = 'run-1' AND status = 'pending'"
                .to_string(),
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .expect("a fresh pending card");
    assert_ne!(id, "perm-request-1");
    assert_eq!(tool_use_id, "tool-1", "it answers the same suspended call");
    assert!(refused.contains(&id), "{refused}");
    let card =
        cairn_core::authorization::authority_prompt::parse_authority_detail(&tool_input).unwrap();
    assert!(!card.minted.contains_key(&AuthorityLifetimeKind::Standing));
    assert!(card.minted.contains_key(&AuthorityLifetimeKind::Turn));
    assert!(has_pending_permission_request(&orch.db.local, "run-1")
        .await
        .unwrap());
}

async fn live_wait_on_drifted_card(
    orch: &Orchestrator,
) -> (tokio::task::JoinHandle<&'static str>, String) {
    seed_drifted_bucket_card(orch).await;
    let card: serde_json::Value = serde_json::from_str(
        &get_permission_request_record(&orch.db.local, "perm-request-1")
            .await
            .unwrap()
            .tool_input,
    )
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE permission_requests SET status = 'denied' WHERE id = 'perm-request-1'",
            (),
        )
        .await
        .unwrap();
    let waiter = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            await_permission_for_test(&orch, "run-1", "tool-live", "read", &card).await
        })
    };
    let live = loop {
        let pending = orch
            .db
            .local
            .query_opt_text(
                "SELECT id FROM permission_requests WHERE tool_use_id = 'tool-live' \
                     AND status = 'pending'",
                (),
            )
            .await
            .unwrap();
        if let Some(id) = pending {
            break id;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    };
    (waiter, live)
}

async fn pending_for_live_call(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT id FROM permission_requests WHERE tool_use_id = 'tool-live' \
                 AND status = 'pending'"
                .to_string(),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

fn deny() -> PermissionAnswer {
    PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval())
}

#[tokio::test]
async fn an_inline_waiter_follows_a_drifted_card_to_its_replacement() {
    let orch = test_orchestrator().await;
    let (waiter, live) = live_wait_on_drifted_card(&orch).await;
    let refused =
        match permission_verification_facts(&orch, &live, false, AuthorityLifetimeKind::Standing)
            .await
        {
            Ok(_) => panic!("a drifted card must not be verified"),
            Err(refused) => refused,
        };
    assert!(refused.contains("replaced by request"), "{refused}");
    let pending = pending_for_live_call(&orch).await;
    assert_eq!(pending.len(), 1, "one card owns the call: {pending:?}");
    assert_ne!(pending[0], live);
    assert!(refused.contains(&pending[0]), "{refused}");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !waiter.is_finished(),
        "the waiter keeps waiting on the replacement"
    );
    resolve_permission_request(&orch, &pending[0], deny())
        .await
        .unwrap();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), waiter)
        .await
        .expect("the replacement's answer reaches the waiter")
        .unwrap();
    assert_eq!(outcome, "decided");
    assert_eq!(minted_grants(&orch).await, 0);
}

#[tokio::test]
async fn an_answer_to_the_replacement_reaches_the_waiter_without_any_notice() {
    let orch = test_orchestrator().await;
    seed_drifted_bucket_card(&orch).await;
    let card: serde_json::Value = serde_json::from_str(
        &get_permission_request_record(&orch.db.local, "perm-request-1")
            .await
            .unwrap()
            .tool_input,
    )
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE permission_requests SET status = 'denied' WHERE id = 'perm-request-1'",
            (),
        )
        .await
        .unwrap();
    let waiter = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            match await_permission_decision(
                &orch,
                "run-1",
                "tool-live",
                "read",
                &card,
                Handoff::Unwatched,
            )
            .await
            {
                PermissionWait::Decided(response) => Some(response),
                _ => None,
            }
        })
    };
    let live = loop {
        if let Some(id) = pending_for_live_call(&orch).await.into_iter().next() {
            break id;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    };
    let record = get_permission_request_record(&orch.db.local, &live)
        .await
        .unwrap();
    let replacement = supersede_drifted_card(&orch, &orch.db.local, &record)
        .await
        .unwrap()
        .expect("the card was pending");
    resolve_permission_request(&orch, &replacement, deny())
        .await
        .unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(10), waiter)
        .await
        .expect("the answer reaches the waiter without a notice")
        .unwrap()
        .expect("the waiter is decided");
    let stored = get_permission_request_record(&orch.db.local, &replacement)
        .await
        .unwrap();
    assert_eq!(stored.status, "denied");
    assert_eq!(Some(response), stored.response, "the denial as recorded");
    assert!(orch.permission_waiters.is_empty());
}

#[test]
fn delivery_and_relinquishing_hand_the_answer_to_exactly_one_owner() {
    let waiters = std::sync::Arc::new(PermissionWaiters::default());
    for _ in 0..500 {
        let key = call_waiter_key("run-1", "tool-1").unwrap();
        let mut wait = waiters.register(key.clone());
        let resolver = {
            let waiters = waiters.clone();
            std::thread::spawn(move || waiters.deliver(&key, String::from("answer").into()))
        };
        let taken = wait.relinquish().is_some();
        let delivered = resolver.join().unwrap();
        assert_eq!(delivered, taken, "delivered: {delivered}, taken: {taken}");
        drop(wait);
        assert!(waiters.is_empty());
    }
    assert_eq!(call_waiter_key("run-1", ""), None);
}

#[tokio::test]
async fn unknown_stored_channel_winner_fails_closed() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    cairn_core::authorization::ask_resolution::claim_ask_resolution(
        &orch.db.local,
        "perm-request-1",
        "unknown",
        AppearanceTransport::ChannelReply,
        Some("telegram"),
        Some("telegram:1"),
        Some("1"),
        "permission",
        "perm-request-1",
        10,
    )
    .await
    .unwrap();

    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
    )
    .await
    .expect_err("unknown historical answers must remain invalid");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
}
#[tokio::test]
async fn persisted_resource_permission_claim_is_executed_once_by_direct_retry() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    let crossing = || {
        cairn_core::authorization::fence::Crossing::shell_path(
            std::path::Path::new("/tmp/outside.txt"),
            "touch /tmp/outside.txt",
        )
    };
    let session_key = parse_crossing_detail(&crossing().stored_tool_input_for_test())
        .unwrap()
        .session_key()
        .unwrap()
        .to_string();
    store_crossing(&orch, crossing()).await;
    let winner_actor = serde_json::to_string(
        agent_resource_answer(PermissionDecision::Allow)
            .decision_attribution()
            .unwrap()
            .0,
    )
    .unwrap();
    cairn_core::authorization::ask_resolution::claim_ask_resolution(
        &orch.db.local,
        "perm-request-1",
        "allow_session",
        AppearanceTransport::ResourcePatch,
        None,
        None,
        Some(winner_actor.as_str()),
        "permission",
        "perm-request-1",
        10,
    )
    .await
    .unwrap();

    let retry = || {
        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval()),
        )
    };
    let (first, second) = tokio::join!(retry(), retry());
    let outcomes = [first.unwrap(), second.unwrap()];
    assert_eq!(
        outcomes.iter().filter(|outcome| !outcome.duplicate).count(),
        1,
        "only the action-lease winner may execute the permission effect"
    );
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.prior.as_ref().is_some_and(|prior| {
                prior.answer == "allow_session" && prior.answered_by == "cairn://p/prj/1/1/parent"
            })),
        "a retry whose own deny was not recorded is told the winner: {outcomes:?}"
    );
    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
    assert!(
        orch.containment_grants
            .session_holds_crossing("session-a", &session_key),
        "a retry that executes a persisted session winner must install its session grant"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT resolution_actor FROM permission_requests WHERE id = 'perm-request-1'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some(winner_actor.as_str()),
        "the persisted winner, not the retrying caller, owns provenance"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT CAST(attempt_count AS TEXT) FROM channel_ask_action WHERE action_ref = 'perm-request-1'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}
#[tokio::test]
async fn claimed_permission_recovery_waits_for_lease_expiry() {
    use cairn_core::authorization::ask_resolution as ledger;

    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    let db = &orch.db.local;
    let actor = serde_json::to_string(
        agent_resource_answer(PermissionDecision::Deny)
            .decision_attribution()
            .unwrap()
            .0,
    )
    .unwrap();
    let request_id = "perm-request-1";
    ledger::claim_ask_resolution(
        db,
        request_id,
        "deny",
        AppearanceTransport::ResourcePatch,
        None,
        None,
        Some(&actor),
        "permission",
        request_id,
        10,
    )
    .await
    .unwrap();
    ledger::try_lease_ask_action(
        db,
        request_id,
        chrono::Utc::now().timestamp_millis(),
        60_000,
    )
    .await
    .unwrap()
    .unwrap();
    ledger::recover_claimed_answers(&orch).await.unwrap();
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));

    db.execute("UPDATE channel_ask_action SET lease_until = 10", ())
        .await
        .unwrap();
    ledger::recover_claimed_answers(&orch).await.unwrap();
    let winner = ledger::resolution_for_action(db, request_id)
        .await
        .unwrap()
        .unwrap();
    assert!(winner.domain_resolved);
    assert_eq!(perm_status(&orch).await.as_deref(), Some("denied"));
    assert_eq!(
        db.query_one(
            "SELECT resolution_id, resolution_actor FROM permission_requests WHERE id = ?1",
            (request_id,),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap(),
        (winner.resolution_id, actor),
    );
}

#[tokio::test]
async fn persisted_authenticated_claim_accepts_only_matching_fresh_proof() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    let approval = desktop_approval();
    let winner_actor = serde_json::to_string(approval.actor()).unwrap();
    cairn_core::authorization::ask_resolution::claim_ask_resolution(
        &orch.db.local,
        "perm-request-1",
        "allow",
        AppearanceTransport::AuthenticatedDesktop,
        None,
        None,
        Some(&winner_actor),
        "permission",
        "perm-request-1",
        10,
    )
    .await
    .unwrap();

    for _ in 0..2 {
        cairn_core::authorization::ask_resolution::recover_claimed_answers(&orch)
            .await
            .unwrap();
    }
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
    let retry = || {
        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval()),
        )
    };
    let (first, second) = tokio::join!(retry(), retry());
    let outcomes = [first.unwrap(), second.unwrap()];
    assert_eq!(
        outcomes.iter().filter(|outcome| !outcome.duplicate).count(),
        1,
        "only one matching retry may execute the stored winner"
    );
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.prior.as_ref().is_some_and(|prior| {
                prior.answer == "allow" && prior.answered_by == "the operator"
            })),
        "a retry that asked to deny is told the stored allow won: {outcomes:?}"
    );
    assert_eq!(
        perm_status(&orch).await.as_deref(),
        Some("allowed"),
        "the persisted decision, not the retry's decision, must execute"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT CAST(attempt_count AS TEXT) FROM channel_ask_action WHERE action_ref = 'perm-request-1'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}
#[tokio::test]
async fn persisted_authenticated_claim_rejects_mismatched_actor_or_transport_before_lease() {
    for (winner_transport, winner_actor) in [
        (
            AppearanceTransport::AuthenticatedDesktop,
            serde_json::to_string(&PrincipalRef::Machine {
                device_id: "other-device".to_string(),
            })
            .unwrap(),
        ),
        (
            AppearanceTransport::AuthenticatedOperator,
            serde_json::to_string(desktop_approval().actor()).unwrap(),
        ),
    ] {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        cairn_core::authorization::ask_resolution::claim_ask_resolution(
            &orch.db.local,
            "perm-request-1",
            "allow",
            winner_transport,
            None,
            None,
            Some(&winner_actor),
            "permission",
            "perm-request-1",
            10,
        )
        .await
        .unwrap();

        let outcome = resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .expect("a mismatched proof is told what won");
        assert!(outcome.duplicate);
        assert_eq!(
            outcome.prior,
            Some(PriorAnswer {
                answer: "allow".to_string(),
                answered_by: "the operator".to_string(),
                applied: false,
            }),
            "mismatched fresh proof must not recover authenticated authority"
        );

        assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT CAST(attempt_count AS TEXT) FROM channel_ask_action WHERE action_ref = 'perm-request-1'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("0"),
            "a proof mismatch must fail before leasing or executing the effect"
        );
    }
}
fn agent_resource_answer(decision: PermissionDecision) -> PermissionAnswer {
    let (actor, appearance) = cairn_core_base::run_context::AuthenticatedAgent {
        home: "cairn://p/prj/1/1/parent".to_string(),
        run_id: "run-parent".to_string(),
        job_id: "job-parent".to_string(),
    }
    .appearance(1)
    .unwrap();
    PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch)
        .with_authenticated_appearance(actor, appearance)
        .unwrap()
}
#[tokio::test]
async fn an_agent_cannot_allow_a_stored_prompt_that_names_no_path() {
    for scope in [PermissionScope::Once, PermissionScope::Session] {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(
            &orch,
            cairn_core::authorization::fence::Crossing::shell_command(
                "command blocked by the executor sandbox".to_string(),
                "cat ~/.cairn/operator_auth_secret",
            ),
        )
        .await;

        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow).with_containment_scope(scope),
        )
        .await
        .expect_err("a prompt that names no path is an operator's to allow");

        assert_eq!(
            perm_status(&orch).await.as_deref(),
            Some("pending"),
            "a refused escape records nothing and stays answerable"
        );
        assert!(
            orch.containment_grants.is_empty(),
            "a refused escape must not leave a session grant behind"
        );
    }
}
#[tokio::test]
async fn an_operator_can_approve_after_a_channel_answer_was_refused() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    store_crossing(
        &orch,
        cairn_core::authorization::fence::Crossing::shell_command(
            "command blocked by the executor sandbox".to_string(),
            "cat ~/.cairn/operator_auth_secret",
        ),
    )
    .await;

    cairn_core::authorization::ask_resolution::claim_ask_resolution(
        &orch.db.local,
        "perm-request-1",
        "allow",
        AppearanceTransport::ChannelReply,
        Some("imessage"),
        Some("imessage:+15551234567"),
        Some("+15551234567"),
        "permission",
        "perm-request-1",
        10,
    )
    .await
    .unwrap();
    let winner = cairn_core::authorization::ask_resolution::resolution_for_action(
        &orch.db.local,
        "perm-request-1",
    )
    .await
    .unwrap()
    .unwrap();
    let lease = cairn_core::authorization::ask_resolution::try_lease_ask_action(
        &orch.db.local,
        "perm-request-1",
        11,
        100,
    )
    .await
    .unwrap()
    .unwrap();

    let refusal = resolve_permission_request_domain(
        &orch,
        "perm-request-1",
        recovered_permission_answer(PermissionDecision::Allow, &winner).unwrap(),
    )
    .await
    .expect_err("a channel reply cannot allow a prompt that names no path");
    assert!(
        cairn_core::authorization::ask_resolution::is_operator_pending_refusal(&refusal),
        "the refusal has to say it is waiting on a person: {refusal}"
    );
    assert_eq!(
        cairn_core::authorization::ask_resolution::record_ask_action_failure(
            &orch.db.local,
            &lease,
            &refusal,
            12
        )
        .await
        .unwrap(),
        cairn_core::authorization::ask_resolution::AskActionFailure::Parked,
        "the ledger recognizes this refusal without being told"
    );

    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
    )
    .await
    .expect("the operator the prompt was waiting for may answer it");

    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT winner_surface FROM channel_ask_resolution WHERE action_ref = 'perm-request-1'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("authenticated_desktop"),
        "the decision that executed is the one the gate records"
    );
}
#[tokio::test]
async fn an_ancestor_with_an_allow_fence_can_approve_a_path_scoped_crossing() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    store_crossing(
        &orch,
        cairn_core::authorization::fence::Crossing::shell_path(
            std::path::Path::new("/tmp/outside.txt"),
            "touch /tmp/outside.txt",
        ),
    )
    .await;

    resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Allow),
    )
    .await
    .expect("a parent may delegate a path crossing within its own fence");

    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
}
#[tokio::test]
async fn an_ancestor_path_allow_requires_its_own_fence_or_exact_session_grant() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot = replace(snapshot, ?1, ?2) WHERE id = 'execution-1'",
            params![r#""fence":"allow""#, r#""fence":"ask""#],
        )
        .await
        .unwrap();
    let crossing = cairn_core::authorization::fence::Crossing::shell_path(
        std::path::Path::new("/tmp/outside.txt"),
        "touch /tmp/outside.txt",
    );
    let detail = parse_crossing_detail(&crossing.stored_tool_input_for_test()).unwrap();
    store_crossing(&orch, crossing).await;

    resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Allow),
    )
    .await
    .expect_err("ancestry alone must not create an effective path grant");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
    assert!(orch.containment_grants.is_empty());

    orch.containment_grants
        .grant_crossing("session-parent", "unrelated-crossing");
    resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Allow),
    )
    .await
    .expect_err("a different session crossing does not confer this effect");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));

    orch.containment_grants
        .grant_crossing("session-parent", detail.session_key().unwrap());
    resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Allow),
    )
    .await
    .expect("an ancestor may delegate its existing exact crossing grant");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
}
async fn fence_answers_without_asking(
    orch: &Orchestrator,
    run_id: &str,
    tool_use_id: &str,
    crossing: cairn_core::authorization::fence::Crossing,
) -> bool {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/wt".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "write".to_string(),
        tool_use_id: Some(tool_use_id.to_string()),
        payload: serde_json::json!({}),
        origin: None,
        callback_id: None,
    };
    matches!(
        tokio::time::timeout(
            std::time::Duration::from_millis(500),
            cairn_core::authorization::fence::raise_fence(
                orch,
                run_id,
                Fence::Ask,
                &request,
                crossing
            ),
        )
        .await,
        Ok(cairn_core::authorization::fence::FenceDecision::Allow)
    )
}
#[tokio::test]
async fn a_session_crossing_grant_answers_only_its_own_session() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    let crossing = || {
        cairn_core::authorization::fence::Crossing::write_outside(std::path::Path::new(
            "/outside/a",
        ))
    };
    store_crossing(&orch, crossing()).await;

    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval())
            .with_containment_scope(PermissionScope::Session),
    )
    .await
    .expect("the operator allows the crossing for session A");

    assert!(
        fence_answers_without_asking(&orch, "run-1", "tool-2", crossing()).await,
        "session A reuses its own grant"
    );
    assert!(
        !fence_answers_without_asking(&orch, "run-parent", "tool-3", crossing()).await,
        "session B must not be answered by session A's grant"
    );
}
#[tokio::test]
async fn a_once_crossing_grant_answers_only_its_call_while_held() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    let crossing = || {
        cairn_core::authorization::fence::Crossing::write_outside(std::path::Path::new(
            "/outside/a",
        ))
    };
    let approved = McpCallbackRequest {
        run_id: Some("run-1".to_string()),
        tool_use_id: Some("tool-1".to_string()),
        ..Default::default()
    };

    let held = orch.containment_grants.admit_once(
        cairn_core::authorization::containment_grants::CallId::of(&approved).unwrap(),
        &crossing().descriptor,
    );
    assert!(
        fence_answers_without_asking(&orch, "run-1", "tool-1", crossing()).await,
        "the approved call is answered"
    );
    assert!(
        !fence_answers_without_asking(&orch, "run-1", "tool-2", crossing()).await,
        "another call of the same session is asked"
    );
    assert!(
        !fence_answers_without_asking(&orch, "run-parent", "tool-1", crossing()).await,
        "another session's call is asked, even under the same tool use id"
    );

    drop(held);
    assert!(
        !fence_answers_without_asking(&orch, "run-1", "tool-1", crossing()).await,
        "a released approval answers nothing"
    );
    assert!(orch.containment_grants.is_empty());
}
#[tokio::test]
async fn a_sessions_grants_are_gone_after_it_ends() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    let crossing = || {
        cairn_core::authorization::fence::Crossing::write_outside(std::path::Path::new(
            "/outside/a",
        ))
    };
    let grants = &orch.containment_grants;
    grants.grant_crossing("session-a", &crossing().descriptor);
    grants.grant_tool("session-a", "mcp__deploy__ship");
    grants.grant_crossing("session-parent", "/outside/b");

    cairn_core::authorization::containment_grants::prune_ended_sessions(&orch).await;
    assert!(
        fence_answers_without_asking(&orch, "run-1", "tool-2", crossing()).await,
        "an open session keeps its grants"
    );

    orch.db
        .local
        .execute(
            "UPDATE sessions SET status = 'closed' WHERE id = 'session-a'",
            (),
        )
        .await
        .unwrap();
    cairn_core::authorization::containment_grants::prune_ended_sessions(&orch).await;

    assert!(!grants.session_holds_crossing("session-a", &crossing().descriptor));
    assert!(!grants.session_holds_tool("session-a", "mcp__deploy__ship"));
    assert!(
        !fence_answers_without_asking(&orch, "run-1", "tool-3", crossing()).await,
        "an ended session's grant answers nothing"
    );
    assert!(
        grants.session_holds_crossing("session-parent", "/outside/b"),
        "another session's grants outlive it"
    );
}
#[tokio::test]
async fn nonoperator_answers_require_authenticated_strict_ancestor_provenance() {
    for decision in [PermissionDecision::Allow, PermissionDecision::Deny] {
        for case in [
            "unattributed",
            "raw-uri",
            "self",
            "unrelated",
            "forged-home",
        ] {
            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            let mut answer = PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch);
            match case {
                "unattributed" => {}
                "raw-uri" => {
                    answer = answer.with_actor("cairn://p/prj/1/1/parent");
                }
                "self" => {
                    let agent = cairn_core_base::run_context::authenticated_agent_for_run(
                        &orch.db, "run-1",
                    )
                    .await
                    .unwrap();
                    let (actor, appearance) = agent.appearance(1).unwrap();
                    answer = answer
                        .with_authenticated_appearance(actor, appearance)
                        .unwrap();
                }
                "unrelated" => {
                    orch.db
                        .local
                        .execute(
                            "UPDATE jobs SET parent_job_id = NULL WHERE id = 'job-1'",
                            (),
                        )
                        .await
                        .unwrap();
                    answer = agent_resource_answer(decision);
                }
                "forged-home" => {
                    let agent = cairn_core_base::run_context::AuthenticatedAgent {
                        home: "cairn://p/prj/1/1/other".to_string(),
                        run_id: "run-parent".to_string(),
                        job_id: "job-parent".to_string(),
                    };
                    let (actor, appearance) = agent.appearance(1).unwrap();
                    answer = answer
                        .with_authenticated_appearance(actor, appearance)
                        .unwrap();
                }
                _ => unreachable!(),
            }
            resolve_permission_request(&orch, "perm-request-1", answer)
                .await
                .expect_err("a nonoperator must prove strict persisted ancestry");
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("pending"),
                "{case}"
            );
            assert!(orch.containment_grants.is_empty(), "{case}");
            assert!(
                cairn_core::authorization::ask_resolution::resolution_for_action(
                    &orch.db.local,
                    "perm-request-1"
                )
                .await
                .unwrap()
                .is_none(),
                "{case}: refused provenance must not claim the first-answer gate"
            );
        }
    }
}
#[tokio::test]
async fn an_ancestor_cannot_allow_a_tool_prompt() {
    for backend in ["claude", "codex"] {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        orch.db
            .local
            .execute(
                "UPDATE sessions SET backend = ?1 WHERE id = 'session-parent'",
                params![backend],
            )
            .await
            .unwrap();
        orch.containment_grants
            .grant_tool("session-parent", "mcp__cairn__read");

        let refusal = resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow),
        )
        .await
        .expect_err("a tool prompt is the operator's to allow");
        assert!(
            refusal.contains("own effective grants"),
            "{backend}: {refusal}"
        );
        assert_eq!(
            perm_status(&orch).await.as_deref(),
            Some("pending"),
            "{backend}"
        );
        assert!(
            cairn_core::authorization::ask_resolution::resolution_for_action(
                &orch.db.local,
                "perm-request-1",
            )
            .await
            .unwrap()
            .is_none()
        );
    }
}
#[tokio::test]
async fn an_agent_cannot_allow_a_crossing_that_opens_the_sensitive_denylist() {
    use cairn_core::authorization::fence::Crossing;
    let key = cairn_core_base::services::sandbox::default_deny_read()
        .into_iter()
        .next()
        .expect("the built-in denylist has entries")
        .join("id_ed25519");
    type MakeCrossing = fn(&std::path::Path) -> Crossing;
    let cases: [(&str, MakeCrossing); 3] = [
        ("run read", |path| {
            Crossing::for_denied_item(
                Some(path),
                Some(&cairn_common::executor_protocol::CrossingRerun::Widened {
                    access: cairn_common::executor_protocol::CrossingAccess::Read,
                }),
                "cat",
                "cat key",
                None,
            )
        }),
        ("read verb", Crossing::read_denied),
        ("overlapping write", Crossing::write_outside),
    ];
    for (case, crossing) in cases {
        for scope in [PermissionScope::Once, PermissionScope::Session] {
            let orch = test_orchestrator().await;
            seed_allow_all_permission(&orch).await;
            store_crossing(&orch, crossing(&key)).await;

            resolve_permission_request(
                &orch,
                "perm-request-1",
                agent_resource_answer(PermissionDecision::Allow).with_containment_scope(scope),
            )
            .await
            .expect_err("the denylist is an operator's to open");
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("pending"),
                "{case}"
            );
            assert!(
                orch.containment_grants.is_empty(),
                "{case}: a refused answer leaves no grant"
            );

            resolve_permission_request(
                &orch,
                "perm-request-1",
                agent_resource_answer(PermissionDecision::Deny),
            )
            .await
            .unwrap_or_else(|error| panic!("{case}: an agent may deny: {error}"));
            assert_eq!(
                perm_status(&orch).await.as_deref(),
                Some("denied"),
                "{case}"
            );
        }
    }
}
#[tokio::test]
async fn only_an_operator_may_allow_a_crossing_into_cairns_own_state() {
    use cairn_core::authorization::fence::Crossing;
    let own_home = cairn_common::paths::cairn_home().join("agents/builder.yaml");
    let cases: [(&str, Crossing); 4] = [
        (
            "write verb, a file in a home",
            Crossing::write_outside(std::path::Path::new("/Users/dev/.cairn/agents/x.yaml")),
        ),
        (
            "write verb, this process's home",
            Crossing::write_outside(&own_home),
        ),
        (
            "write verb, a home itself",
            Crossing::write_outside(std::path::Path::new("/home/dev/.cairn-exec")),
        ),
        (
            "run, another job's cell",
            Crossing::shell_path(
                std::path::Path::new("/mnt/b/build-slots/cairn/slot-9/src/lib.rs"),
                "touch x",
            ),
        ),
    ];
    for (case, crossing) in cases {
        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(&orch, crossing.clone()).await;

        let reference = "cairn://p/prj/1/1/parent/task/agent/permissions/perm-1";
        let push = orchestrator::attention_push::Push {
            id: "permission-push".into(),
            recipient: "job-parent".into(),
            content_ref: reference.into(),
            wake: orchestrator::attention_push::Wake::Wake,
            boundary: orchestrator::attention_push::Boundary::Event,
            key: format!("permission:{reference}"),
            created_at: 1,
            delivered_event_id: None,
            generation: 1,
        };
        let notice = orchestrator::attention_delivery::render_push_resolved(&orch, &push).await;
        assert!(
            notice.contains("Only the operator can allow this request."),
            "{notice}"
        );
        assert!(
            notice.contains("deny it and include a reason or workaround"),
            "{notice}"
        );

        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Allow)
                .with_containment_scope(PermissionScope::Session),
        )
        .await
        .expect_err("Cairn's own state is an operator's to open");
        assert_eq!(
            perm_status(&orch).await.as_deref(),
            Some("pending"),
            "{case}"
        );
        assert!(
            orch.containment_grants.is_empty(),
            "{case}: a refused answer leaves no grant"
        );

        resolve_permission_request(
            &orch,
            "perm-request-1",
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .unwrap_or_else(|error| panic!("{case}: an operator may allow: {error}"));
        assert_eq!(
            perm_status(&orch).await.as_deref(),
            Some("allowed"),
            "{case}"
        );
        let notice = orchestrator::attention_delivery::render_push_resolved(&orch, &push).await;
        assert!(notice.contains(reference), "{notice}");
        assert!(
            !notice.contains("Only the operator can allow this request."),
            "{notice}"
        );

        let orch = test_orchestrator().await;
        seed_allow_all_permission(&orch).await;
        store_crossing(&orch, crossing).await;
        resolve_permission_request(
            &orch,
            "perm-request-1",
            agent_resource_answer(PermissionDecision::Deny),
        )
        .await
        .unwrap_or_else(|error| panic!("{case}: an agent may deny: {error}"));
        assert_eq!(
            perm_status(&orch).await.as_deref(),
            Some("denied"),
            "{case}"
        );
    }
}
#[tokio::test]
async fn a_legacy_crossing_tag_is_treated_as_an_escape() {
    // WHY: the descriptor deliberately begins with `/`: a shape heuristic would read it as a
    // path and fail open on precisely the dangerous case.
    let legacy = serde_json::json!({
        "kind": "shell_escape",
        "verb": "run",
        "descriptor": "/bin/cat /Users/x/.cairn/operator_auth_secret",
        "summary": "command blocked by the executor sandbox",
        "request": {
            "cwd": "/wt", "run_id": "run-1", "tool": "run",
            "tool_use_id": "tool-1", "payload": {}
        }
    })
    .to_string()
    .replace('\'', "''");

    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    orch.db
        .local
        .execute_script(format!(
            "UPDATE permission_requests SET tool_input = '{legacy}' \
                 WHERE id = 'perm-request-1'"
        ))
        .await
        .unwrap();

    resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Allow),
    )
    .await
    .expect_err("a legacy command crossing must not be self-approvable");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
}
fn stored_escape() -> cairn_core::authorization::fence::Crossing {
    cairn_core::authorization::fence::Crossing::shell_command(
        "command blocked by the executor sandbox".to_string(),
        "make check > /var/tmp/check.log",
    )
}
async fn perm_column(orch: &Orchestrator, column: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            format!("SELECT {column} FROM permission_requests WHERE id = 'perm-request-1'"),
            (),
        )
        .await
        .unwrap()
}
async fn tool_results(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn a_late_deny_after_the_operators_allow_is_told_what_won() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    store_crossing(&orch, stored_escape()).await;
    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
    )
    .await
    .expect("the operator allows first");
    let results_before = tool_results(&orch).await;

    let outcome = resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Deny).with_note("write it under $TMPDIR instead"),
    )
    .await
    .expect("a late deny is a duplicate, not an authority failure");

    assert!(outcome.duplicate);
    outcome.prior.expect("the late answerer learns what won");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
    assert_eq!(
        perm_column(&orch, "resolution_surface").await.as_deref(),
        Some("authenticated_desktop"),
        "the late answer is not recorded over the winner"
    );
    assert_eq!(
        tool_results(&orch).await,
        results_before,
        "the late answer resumes nothing"
    );
}
#[tokio::test]
async fn a_late_deny_while_the_operators_allow_is_unapplied_leaves_it_to_the_operator() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    store_crossing(&orch, stored_escape()).await;
    let operator = serde_json::to_string(desktop_approval().actor()).unwrap();
    cairn_core::authorization::ask_resolution::claim_ask_resolution(
        &orch.db.local,
        "perm-request-1",
        "allow",
        AppearanceTransport::AuthenticatedDesktop,
        None,
        None,
        Some(&operator),
        "permission",
        "perm-request-1",
        10,
    )
    .await
    .unwrap();

    let outcome = resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Deny),
    )
    .await
    .expect("a late deny is a duplicate, not an authority failure");

    assert!(outcome.duplicate);
    outcome
        .prior
        .expect("the winner is reported")
        .receipt("perm-1");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("pending"));
    let winner = cairn_core::authorization::ask_resolution::resolution_for_action(
        &orch.db.local,
        "perm-request-1",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            winner.answer.as_str(),
            winner.winner_surface.as_str(),
            winner.domain_resolved
        ),
        ("allow", "authenticated_desktop", false),
        "the agent's answer is not recorded and the operator's stays unapplied"
    );

    resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
    )
    .await
    .expect("the operator's own retry still applies it");
    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));
}
#[tokio::test]
async fn an_agents_deny_names_its_denier_and_carries_its_note() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    store_crossing(&orch, stored_escape()).await;
    let mut responses = orch.permission_responses.subscribe();

    resolve_permission_request(
        &orch,
        "perm-request-1",
        agent_resource_answer(PermissionDecision::Deny).with_note("write it under $TMPDIR instead"),
    )
    .await
    .expect("an agent may deny an escape");

    let (request_id, broadcast) = responses.try_recv().expect("the inline waiter is woken");
    assert_eq!(request_id, "perm-request-1");
    assert_eq!(
        denial_text("the blocked command", &broadcast),
        "Denied by cairn://p/prj/1/1/parent: the blocked command\nMessage from \
             cairn://p/prj/1/1/parent: write it under $TMPDIR instead"
    );
    let stored: serde_json::Value =
        serde_json::from_str(&perm_column(&orch, "response").await.unwrap()).unwrap();
    assert_eq!(
        stored,
        serde_json::json!({
            "behavior": "deny",
            "message": "write it under $TMPDIR instead",
            "deniedBy": "cairn://p/prj/1/1/parent",
        })
    );
    let actor = perm_column(&orch, "resolution_actor").await.unwrap();
    assert_eq!(
        serde_json::from_str::<PrincipalRef>(&actor).unwrap(),
        PrincipalRef::Agent {
            node: "cairn://p/prj/1/1/parent".to_string(),
            run_id: Some("run-parent".to_string()),
        }
    );
}
#[test]
fn a_denial_names_its_denier_and_reads_plainly_without_one() {
    assert_eq!(
        denial_text("s", r#"{"behavior":"deny","deniedBy":"the operator"}"#),
        "Denied by the operator: s"
    );
    assert_eq!(denial_text("s", r#"{"behavior":"deny"}"#), "Denied: s");
    assert_eq!(
        denial_text("s", r#"{"behavior":"deny","message":"use $TMPDIR"}"#),
        "Denied: s\nMessage: use $TMPDIR"
    );
    assert_eq!(
        answerer_label(
            AppearanceTransport::ChannelReply,
            Some("8771562567"),
            Some("telegram")
        ),
        "a reply on telegram"
    );
    assert_eq!(
        answerer_label(AppearanceTransport::AuthenticatedDesktop, None, None),
        "the operator"
    );
    assert_eq!(
        answerer_label(AppearanceTransport::LocalInvoke, None, None),
        "an unverified local caller"
    );
}
fn codex_mcp_request_input() -> String {
    serde_json::json!({
        "serverName": "cairn",
        "message": "Allow the cairn MCP server to run tool \"read\"?",
        "mode": "form",
        "requestedSchema": { "type": "object", "properties": {} },
        "_meta": {
            "codex_approval_kind": "mcp_tool_call",
            "persist": ["session", "always"],
            "tool_params": { "path": "/tmp/file.txt" }
        }
    })
    .to_string()
}
#[tokio::test]
async fn an_allow_all_answer_sets_requesting_agent_fence_to_allow() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;

    let outcome = resolve_permission_request(
        &orch,
        "perm-request-1",
        PermissionAnswer::allow_all(desktop_approval()),
    )
    .await
    .unwrap();
    assert!(outcome.withdrawn.is_none());
    assert_eq!(perm_status(&orch).await.as_deref(), Some("allowed"));

    let snapshot = orch
        .db
        .local
        .query_text(
            "SELECT snapshot FROM executions WHERE id = 'execution-1'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    let snapshot = cairn_core::config::snapshot_migrate::load(&snapshot).unwrap();
    assert_eq!(snapshot.agents["agent-1"].fence, Some(Fence::Allow));
}
#[test]
fn codex_command_execution_allow_uses_decision_shape() {
    let response = build_codex_permission_response("codex/command_execution", "{}", "allow");
    assert_eq!(response, serde_json::json!({ "decision": "accept" }));
}
#[test]
fn codex_permissions_allow_uses_permissions_shape() {
    let response = build_codex_permission_response(
        "codex/permissions",
        r#"{"permissions":{"network":{"enabled":true},"fileSystem":{"read":["/tmp"],"write":null}}}"#,
        "allow",
    );
    assert_eq!(
        response,
        serde_json::json!({
            "permissions": {
                "network": { "enabled": true },
                "fileSystem": { "read": ["/tmp"], "write": null }
            },
            "scope": "turn"
        })
    );
}
#[test]
fn codex_permissions_deny_grants_no_permissions() {
    let response = build_codex_permission_response(
        "codex/permissions",
        r#"{"permissions":{"network":{"enabled":true}}}"#,
        "deny",
    );
    assert_eq!(
        response,
        serde_json::json!({ "permissions": {}, "scope": "turn" })
    );
}
#[test]
fn codex_mcp_elicitation_allow_uses_action_shape() {
    let response = build_codex_mcp_elicitation_response(&codex_mcp_request_input(), "allow");
    assert_eq!(
        response,
        serde_json::json!({ "action": "accept", "content": null, "_meta": null })
    );
}
#[test]
fn codex_mcp_elicitation_deny_uses_decline_action_shape() {
    let response = build_codex_mcp_elicitation_response(&codex_mcp_request_input(), "deny");
    assert_eq!(
        response,
        serde_json::json!({ "action": "decline", "content": null, "_meta": null })
    );
}
async fn seed_successor_lineage(orch: &Orchestrator, predecessor_state: &str) {
    orch.db
        .local
        .execute_script(format!(
            "
                INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','Workspace',1,1);
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-1','ws','Project','prj','/tmp/project',1,1);
                INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('issue-1','project-1',1,'Issue','active',1,1);
                INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('execution-1','recipe-1','issue-1','project-1','running',1,1);
                INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
                 VALUES ('job-1','execution-1','issue-1','project-1','running','Agent','agent',1,1);
                INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('session-1','job-1','open',1,1);
                INSERT INTO runs(id, issue_id, project_id, job_id, session_id, status, created_at, updated_at)
                 VALUES ('run-1','issue-1','project-1','job-1','session-1','live',1,1);
                INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('turn-pred','session-1','run-1','job-1',1,'{predecessor_state}','user_message',1,1);
                UPDATE jobs SET current_session_id = 'session-1', current_turn_id = 'turn-pred' WHERE id = 'job-1';
                "
        ))
        .await
        .unwrap();
}
#[tokio::test]
async fn inline_host_wait_stale_owner_preserves_answer_and_unwinds_pending_head() {
    use cairn_core::internal::agent_process::process::RunHandle;
    for kind in [HostWaitKind::Question, HostWaitKind::Permission] {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "yielded").await;
        orch.db.local.execute_script(
            "UPDATE jobs SET execution_id = NULL WHERE id = 'job-1';
                 INSERT INTO prompts(id, run_id, job_id, turn_id, questions, response, created_at)
                   VALUES('question', 'run-1', 'job-1', 'turn-pred', '[]', 'kept answer', 1);
                 INSERT INTO permission_requests(id, run_id, job_id, turn_id, tool_use_id, tool_name, tool_input, status, response, created_at)
                   VALUES('permission', 'run-1', 'job-1', 'turn-pred', 'tu', 'Bash', '{}', 'allowed', 'kept permission answer', 1);"
        ).await.unwrap();
        let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
        handle.begin_turn("turn-pred");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".into(), handle);
        let owner = orch
            .process_state
            .capture_turn_owner("run-1", "turn-pred")
            .unwrap();
        let successor = orch
            .db
            .local
            .write(|conn| {
                Box::pin(async move {
                    ensure_host_wait_successor_conn(conn, "run-1", "turn-pred", kind).await
                })
            })
            .await
            .unwrap();
        let HostWaitSuccessor::Successor { turn_id, .. } = successor else {
            panic!("pending successor");
        };
        let mut replacement = RunHandle::test_handle(Some("session-1"), Some("job-1"));
        replacement.begin_turn("turn-pred");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".into(), replacement);
        let replacement = orch
            .process_state
            .capture_turn_owner("run-1", "turn-pred")
            .unwrap();
        let derived_before = orch
            .db
            .local
            .write(|conn| {
                Box::pin(async move {
                    cairn_core::execution::advancement::recompute_job_status_conn(conn, "job-1")
                        .await
                })
            })
            .await
            .unwrap();
        assert_eq!(
            derived_before.to_string(),
            "running",
            "the live run keeps this standalone job running"
        );
        orch.db
            .local
            .execute("UPDATE jobs SET status = 'idle' WHERE id = 'job-1'", ())
            .await
            .unwrap();
        let before = orch
            .db
            .local
            .query_one("SELECT status FROM jobs WHERE id = 'job-1'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(before, "idle");
        assert_ne!(before, derived_before.to_string());
        let error = start_inline_host_wait_successor(
            &orch,
            &orch.db.local,
            "run-1",
            "turn-pred",
            Some(&owner),
            kind,
        )
        .await
        .unwrap_err();
        let id = if kind == HostWaitKind::Question {
            "question"
        } else {
            "permission"
        };
        record_resume_error(&orch, &orch.db.local, kind, id, &error).await;
        assert!(orch.process_state.is_turn_owner_current(&replacement));
        assert_eq!(owner.resolve_provider_owner(), owner);
        let (state, reason, run) = orch
            .db
            .local
            .query_one(
                "SELECT state, end_reason, run_id FROM turns WHERE id = ?1",
                params![turn_id.as_str()],
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "cancelled");
        assert_eq!(
            reason.as_deref(),
            Some(kind.end_reason().to_string().as_str())
        );
        assert_eq!(run, None, "no successor was launched");
        assert_eq!(
            orch.db
                .local
                .query_one("SELECT COUNT(*) FROM runs", (), |row| row.i64(0),)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT response FROM prompts WHERE id = 'question'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap(),
            "kept answer"
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT response FROM permission_requests WHERE id = 'permission'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap(),
            "kept permission answer"
        );
        let table = if kind == HostWaitKind::Question {
            "prompts"
        } else {
            "permission_requests"
        };
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    format!("SELECT resume_error FROM {table} WHERE id = ?1"),
                    params![id],
                )
                .await
                .unwrap()
                .as_deref(),
            Some(error.as_str())
        );
        let expected = orch
            .db
            .local
            .write(|conn| {
                Box::pin(async move {
                    cairn_core::execution::advancement::recompute_job_status_conn(conn, "job-1")
                        .await
                })
            })
            .await
            .unwrap();
        assert_eq!(
            orch.db
                .local
                .query_one("SELECT status FROM jobs WHERE id = 'job-1'", (), |row| row
                    .text(0),)
                .await
                .unwrap(),
            expected.to_string(),
            "cleanup re-derived the cancelled head after unlocking"
        );
        assert_ne!(
            before,
            expected.to_string(),
            "projection was stale before cleanup"
        );
        assert!(orch.job_launch_lock("job-1").try_lock().is_ok());
    }
}
#[tokio::test]
async fn inline_host_wait_foreign_successor_delivers_without_rotation() {
    use cairn_core::internal::agent_process::process::RunHandle;
    for (answer, other) in [
        (HostWaitKind::Question, HostWaitKind::Permission),
        (HostWaitKind::Permission, HostWaitKind::Question),
    ] {
        let orch = test_orchestrator().await;
        seed_successor_lineage(&orch, "yielded").await;
        let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
        handle.begin_turn("turn-pred");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".into(), handle);
        let owner = orch
            .process_state
            .capture_turn_owner("run-1", "turn-pred")
            .unwrap();
        let successor = orch
            .db
            .local
            .write(|conn| {
                Box::pin(async move {
                    ensure_host_wait_successor_conn(conn, "run-1", "turn-pred", other).await
                })
            })
            .await
            .unwrap();
        let HostWaitSuccessor::Successor { turn_id, .. } = successor else {
            panic!("sibling successor");
        };
        start_inline_host_wait_successor(
            &orch,
            &orch.db.local,
            "run-1",
            "turn-pred",
            Some(&owner),
            answer,
        )
        .await
        .expect("a foreign successor must not swallow the inline answer");
        assert!(orch.process_state.is_turn_owner_current(&owner));
        assert_eq!(owner.resolve_provider_owner(), owner);
        let (state, run, reason) = orch
            .db
            .local
            .query_one(
                "SELECT state, run_id, start_reason FROM turns WHERE id = ?1",
                params![turn_id.as_str()],
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "pending");
        assert_eq!(run, None);
        assert_eq!(reason, other.start_reason().to_string());
        assert_eq!(
            orch.db
                .local
                .query_one("SELECT COUNT(*) FROM turns", (), |row| row.i64(0),)
                .await
                .unwrap(),
            2,
            "the foreign answer mints no second successor"
        );
    }
}
async fn successor_for(orch: &Orchestrator, run_id: &str) -> HostWaitSuccessor {
    let run_id = run_id.to_string();
    orch.db
        .local
        .write(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                ensure_host_wait_successor_conn(
                    conn,
                    &run_id,
                    "turn-pred",
                    HostWaitKind::Permission,
                )
                .await
            })
        })
        .await
        .unwrap()
}
#[tokio::test]
async fn a_yielded_predecessor_mints_a_pending_successor_without_starting_it() {
    let orch = test_orchestrator().await;
    seed_successor_lineage(&orch, "yielded").await;

    let HostWaitSuccessor::Successor {
        turn_id,
        inserted,
        state,
    } = successor_for(&orch, "run-1").await
    else {
        panic!("a yielded predecessor mints a successor");
    };
    assert!(inserted);
    assert_eq!(state, TurnState::Pending);
    let (stored_state, run_id, reason, current) = orch
        .db
        .local
        .query_one(
            "SELECT t.state, t.run_id, t.start_reason, j.current_turn_id \
                 FROM turns t JOIN jobs j ON j.id = t.job_id WHERE t.id = ?1",
            params![turn_id.as_str()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(stored_state, "pending", "minting never starts the turn");
    assert_eq!(
        run_id, None,
        "an unstarted successor is bound to no run yet"
    );
    assert_eq!(reason, "permission_response");
    assert_eq!(current.as_deref(), Some(turn_id.as_str()));
}
#[tokio::test]
async fn an_open_provider_turn_mints_nothing() {
    let orch = test_orchestrator().await;
    seed_successor_lineage(&orch, "running").await;

    assert_eq!(
        successor_for(&orch, "run-1").await,
        HostWaitSuccessor::ProviderTurnOpen
    );
    assert_eq!(
        orch.db
            .local
            .query_one("SELECT COUNT(*) FROM turns", (), |row| row.i64(0))
            .await
            .unwrap(),
        1
    );
}
#[tokio::test]
async fn a_sibling_answer_reuses_the_existing_successor() {
    let orch = test_orchestrator().await;
    seed_successor_lineage(&orch, "yielded").await;
    let HostWaitSuccessor::Successor { turn_id: first, .. } = successor_for(&orch, "run-1").await
    else {
        panic!("first answer mints");
    };
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'running', run_id = 'run-1' WHERE id = ?1",
            params![first.as_str()],
        )
        .await
        .unwrap();

    assert_eq!(
        successor_for(&orch, "run-1").await,
        HostWaitSuccessor::Successor {
            turn_id: first,
            inserted: false,
            state: TurnState::Running,
        },
        "a second answer for the same predecessor mints nothing"
    );
}
#[tokio::test]
async fn a_busy_job_and_a_foreign_successor_are_not_adopted() {
    let orch = test_orchestrator().await;
    seed_successor_lineage(&orch, "yielded").await;
    orch.db
        .local
        .execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) \
                 VALUES ('turn-other','session-1','run-1','job-1',2,'running','user_message',1,1)",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        successor_for(&orch, "run-1").await,
        HostWaitSuccessor::JobBusy {
            active_turn_id: "turn-other".to_string()
        }
    );

    orch.db
        .local
        .execute(
            "UPDATE turns SET predecessor_id = 'turn-pred', state = 'complete' WHERE id = 'turn-other'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        successor_for(&orch, "run-1").await,
        HostWaitSuccessor::ForeignSuccessor {
            turn_id: "turn-other".to_string()
        },
        "a steer that already continued the predecessor is not this answer's turn"
    );
}
#[tokio::test]
async fn a_run_without_a_job_is_unowned() {
    let orch = test_orchestrator().await;
    seed_successor_lineage(&orch, "yielded").await;
    orch.db
        .local
        .execute(
            "INSERT INTO runs(id, issue_id, project_id, status, created_at, updated_at) \
                 VALUES ('run-chat','issue-1','project-1','live',1,1)",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        successor_for(&orch, "run-chat").await,
        HostWaitSuccessor::Unowned
    );
    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityMutation, AuthorityPlace, AuthorityPrincipal,
        AuthorityReason, AuthorityRequest, AuthorityScope,
    };
    let mut detail = cairn_core::authorization::authority_prompt::AuthorityPromptDetail::new(
        "write",
        &AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExecutionQueue {
                    workspace_id: "default".into(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "move execution".into(),
        ),
        AuthorityReason::QueueReorderAcrossThreads,
        AuthorityPrincipal::default(),
        AuthorityAudience::workspace("default"),
        McpCallbackRequest::default(),
    );
    detail.queue_move_ask = true;
    orch.db.local.execute(
        "INSERT INTO permission_requests(id,run_id,tool_use_id,tool_name,tool_input,status,created_at)
             VALUES('independent','run-1','independent','write',?1,'pending',1)",
        [serde_json::to_string(&detail).unwrap()],
    ).await.unwrap();
    assert!(
        !has_pending_permission_request(&orch.db.local, "run-1")
            .await
            .unwrap(),
        "a queue ask cannot suppress a different wait's resumed result"
    );
    detail.queue_move_ask = false;
    orch.db
        .local
        .execute(
            "UPDATE permission_requests SET tool_input=?1 WHERE id='independent'",
            [serde_json::to_string(&detail).unwrap()],
        )
        .await
        .unwrap();
    assert!(
        has_pending_permission_request(&orch.db.local, "run-1")
            .await
            .unwrap(),
        "ordinary authority prompts still own their suspended continuation"
    );
}
#[test]
fn permission_response_does_not_cold_resume_when_inline_waiter_was_present() {
    let resume = PermissionResponseResume {
        run_id: "run-1".to_string(),
        session_id: Some("session-1".to_string()),
        issue_id: None,
        predecessor_turn_id: Some("turn-1".to_string()),
        successor: Some(HostWaitSuccessor::Successor {
            turn_id: "turn-2".to_string(),
            inserted: true,
            state: TurnState::Pending,
        }),
        job_id: Some("job-1".to_string()),
        duplicate: false,
        withdrawn_notice: None,
    };

    assert!(should_resume_permission_response(None, &resume, false));
    assert!(!should_resume_permission_response(None, &resume, true));
}
#[test]
fn a_fenced_run_crossing_carries_its_calls_notes_to_the_replay_reply() {
    let line = "Adjusted: `executor` \"linux\" \u{2192} {\"os\":\"linux\"} (r).".to_string();
    let crossing = cairn_core::authorization::fence::Crossing::for_denied_item(
        Some(std::path::Path::new("/outside")),
        Some(&cairn_common::executor_protocol::CrossingRerun::Widened {
            access: cairn_common::executor_protocol::CrossingAccess::Write,
        }),
        "sh -c",
        "touch /outside",
        None,
    )
    .with_call_notes(vec![line.clone()]);
    let detail = parse_crossing_detail(&crossing.stored_tool_input_for_test())
        .expect("a run crossing parses");
    assert_eq!(detail.call_notes, [line.as_str()]);
    let reply = cairn_common::adjustment::with_rendered("ran".into(), &detail.call_notes);
    assert_eq!(reply, format!("ran\n{line}"));

    let bare = cairn_core::authorization::fence::Crossing::read_denied(std::path::Path::new("/x"));
    let stored = bare.stored_tool_input_for_test();
    assert!(!stored.contains("call_notes"), "{stored}");
    assert!(parse_crossing_detail(&stored)
        .unwrap()
        .call_notes
        .is_empty());
}
#[tokio::test]
async fn a_denied_fenced_run_crossing_answers_with_its_calls_notes() {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    let line = "Adjusted: executor shorthand canary (r).".to_string();
    let tool_input = cairn_core::authorization::fence::Crossing::for_denied_item(
        Some(std::path::Path::new("/outside")),
        Some(&cairn_common::executor_protocol::CrossingRerun::Widened {
            access: cairn_common::executor_protocol::CrossingAccess::Write,
        }),
        "sh -c",
        "touch /outside",
        None,
    )
    .with_call_notes(vec![line.clone()])
    .stored_tool_input_for_test();
    let detail = parse_crossing_detail(&tool_input).expect("a run crossing parses");
    let record = PermissionRequestRecord {
        id: "perm-request-1".into(),
        run_id: "run-parent".into(),
        tool_use_id: "tool-1".into(),
        tool_name: "mcp__cairn__run".into(),
        tool_input,
        status: "denied".into(),
        response: None,
        created_at: 1,
    };
    let resume = PermissionResponseResume {
        run_id: "run-parent".to_string(),
        session_id: Some("session-parent".to_string()),
        issue_id: None,
        predecessor_turn_id: None,
        successor: None,
        job_id: Some("job-parent".to_string()),
        duplicate: false,
        withdrawn_notice: None,
    };
    let receipt = cairn_db::models::ResolutionReceipt {
        id: None,
        surface: "resource_patch".into(),
        provider: None,
        conversation: None,
        actor: None,
        resolved_at: 1,
    };
    let resumed = resume_suspended_permission(
        &orch,
        &orch.db.local,
        &record,
        &resume,
        r#"{"behavior":"deny"}"#,
        Some(&detail),
        None,
        None,
        PermissionDecision::Deny,
        PermissionScope::Once,
        &receipt,
    )
    .await;
    let data = orch
        .db
        .local
        .query_one(
            "SELECT data FROM events WHERE event_type = 'tool_result' ORDER BY rowid DESC LIMIT 1",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap_or_else(|error| panic!("no answer stored ({error:?}); resume said {resumed:?}"));
    let event: serde_json::Value = serde_json::from_str(&data).unwrap();
    let reply = event["toolResult"].as_str().unwrap_or_default();
    assert!(reply.contains("the sandbox refused a write"), "{data}");
    assert_eq!(reply.matches(&line).count(), 1, "{data}");
    assert_eq!(event["isError"], true, "{data}");
}
#[test]
fn terminal_origin_permission_response_never_resumes_agent_turn() {
    let detail = serde_json::json!({
        "kind": "shell_command_escape",
        "verb": "run",
        "descriptor": "ps aux",
        "summary": "command blocked by the worktree sandbox: ps aux",
        "origin": "terminal",
        "request": {
            "cwd": "/scratch/run-1",
            "run_id": "r1",
            "tool": "run",
            "payload": {"commands": [{"command": "ps aux"}]},
            "tool_use_id": "tu1"
        }
    })
    .to_string();
    let crossing = parse_crossing_detail(&detail).expect("terminal crossing should parse");
    let resume = PermissionResponseResume {
        run_id: "run-1".to_string(),
        session_id: Some("session-1".to_string()),
        issue_id: None,
        predecessor_turn_id: Some("turn-1".to_string()),
        successor: Some(HostWaitSuccessor::Successor {
            turn_id: "turn-2".to_string(),
            inserted: true,
            state: TurnState::Pending,
        }),
        job_id: Some("job-1".to_string()),
        duplicate: false,
        withdrawn_notice: None,
    };

    assert!(!should_resume_permission_response(
        Some(&crossing),
        &resume,
        false
    ));
}
#[test]
fn grant_error_rides_on_the_response_without_rewriting_the_answer() {
    let augmented = with_grant_error(r#"{"behavior":"allow"}"#, "disk full");
    let value: serde_json::Value = serde_json::from_str(&augmented).unwrap();
    assert_eq!(value["behavior"], "allow");
    assert_eq!(value[GRANT_ERROR_KEY], "disk full");
}
#[test]
fn grant_error_survives_a_response_that_is_not_json() {
    let augmented = with_grant_error("not json at all", "disk full");
    let value: serde_json::Value = serde_json::from_str(&augmented).unwrap();
    assert_eq!(value[GRANT_ERROR_KEY], "disk full");
}
#[tokio::test]
async fn a_lost_permission_answer_the_job_cannot_be_told_says_so() {
    let orch = test_orchestrator().await;
    seed_permission_lineage(&orch).await;
    orch.db
        .local
        .execute("DROP TABLE queued_messages", ())
        .await
        .unwrap();
    let reply = tell_job_of_unperformed_answer(&orch, "run-1", "request-1", "notice").await;
    assert!(
        reply.starts_with(
            "The act was not performed, and the job could not be told: queueing the notice failed:"
        ),
        "{reply}"
    );
    let reply = tell_job_of_unperformed_answer(&orch, "run-none", "request-2", "notice").await;
    assert_eq!(
        reply,
        "The act was not performed, and the job could not be told: run run-none has no owning job."
    );
}
#[tokio::test]
async fn a_lost_question_answer_the_job_cannot_be_told_carries_the_answer() {
    let orch = test_orchestrator().await;
    seed_permission_lineage(&orch).await;
    orch.db
        .local
        .execute("DROP TABLE queued_messages", ())
        .await
        .unwrap();
    let reply = cairn_core::authorization::prompts::queue_lost_answer(
        &orch,
        &orch.db.local,
        "run-1",
        "prompt-1",
        "Option A",
    )
    .await;
    assert!(
        reply.starts_with("The job could not be told: queueing the answer failed:"),
        "{reply}"
    );
    assert!(reply.ends_with("The answer was: Option A"), "{reply}");
}
#[test]
fn a_re_dispatched_write_renders_as_its_inline_reply() {
    let failed = r#"{"applied":[],"failures":[{"index":0,"target":"cairn://p/rs/queue","mode":"patch","kind":"resource","error":"refused"}]}"#;
    let (text, is_error) = re_dispatched_reply("write", failed.to_string());
    assert!(is_error);
    assert!(
        text.starts_with("1 of 1 changes failed: [0] cairn://p/rs/queue patch: refused"),
        "{text}"
    );
    let landed = r#"{"applied":[{"index":0,"target":"cairn://p/rs/queue","mode":"patch","kind":"resource","summary":"moved"}]}"#;
    assert_eq!(
        re_dispatched_reply("write", landed.to_string()),
        (landed.to_string(), false)
    );
    assert_eq!(
        re_dispatched_reply("run", failed.to_string()),
        (failed.to_string(), false)
    );
}
