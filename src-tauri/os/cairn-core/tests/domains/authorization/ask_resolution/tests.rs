use cairn_core::authorization::ask_resolution::testing::*;
use cairn_core::authorization::ask_resolution::*;
use cairn_core_base::storage::migrated_test_db;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[tokio::test]
async fn claimed_question_recovery_retries_and_settles_withdrawn_answers() {
    use cairn_common::identity::AppearanceTransport;

    let orch = cairn_core::authorization::permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    cairn_core::authorization::permission::testing::seed_permission_lineage(&orch).await;
    let db = &orch.db.local;
    for id in ["retry", "withdrawn"] {
        db.execute(
            "INSERT INTO prompts(id, run_id, job_id, questions, created_at, background)
                 VALUES (?1, 'run-1', 'job-1', ?2, 1, 1)",
            params![
                id,
                r#"[{"question":"Which path?","header":null,"options":[],"multiSelect":false}]"#
            ],
        )
        .await
        .unwrap();
        claim_ask_resolution(
            db,
            id,
            "Use the new path",
            AppearanceTransport::AuthenticatedDesktop,
            None,
            None,
            Some("operator"),
            "question",
            id,
            10,
        )
        .await
        .unwrap();
    }
    db.execute(
        "UPDATE prompts SET withdrawn_at = 11 WHERE id = 'withdrawn'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "CREATE TRIGGER fail_question_response BEFORE UPDATE OF response ON prompts
             WHEN NEW.id = 'retry' BEGIN SELECT RAISE(ABORT, 'injected failure'); END",
        (),
    )
    .await
    .unwrap();

    recover_claimed_answers(&orch).await.unwrap();
    assert!(db
            .query_opt_text(
                "SELECT last_error FROM channel_ask_action WHERE action_ref = 'retry' AND lease_until IS NULL",
                (),
            )
            .await
            .unwrap()
            .is_some_and(|error| error.contains("injected failure")));

    db.execute("DROP TRIGGER fail_question_response", ())
        .await
        .unwrap();
    recover_claimed_answers(&orch).await.unwrap();
    assert_eq!(
        db.query_all(
            "SELECT action_ref, attempt_count, domain_resolved_at IS NOT NULL
                 FROM channel_ask_action ORDER BY action_ref",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .unwrap(),
        vec![("retry".into(), 2, 1), ("withdrawn".into(), 1, 1)],
    );
    let winner = resolution_for_action(db, "retry").await.unwrap().unwrap();
    assert_eq!(
        db.query_one(
            "SELECT resolution_id, resolution_actor FROM prompts WHERE id = 'retry'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap(),
        (winner.resolution_id, winner.winner_actor),
    );
    assert!(db
        .query_opt_text("SELECT response FROM prompts WHERE id = 'withdrawn'", ())
        .await
        .unwrap()
        .is_none());
}

fn stored_winner(surface: &str, provider: &str, conversation: &str, actor: &str) -> AskResolution {
    AskResolution {
        resolution_id: "winner-resolution".to_string(),
        binding_ref: "prompt:0".to_string(),
        action_ref: "prompt".to_string(),
        kind: "question".to_string(),
        answer: "Winner".to_string(),
        winner_provider: provider.to_string(),
        winner_conversation: conversation.to_string(),
        winner_surface: surface.to_string(),
        winner_actor: actor.to_string(),
        domain_resolved: false,
    }
}

#[test]
fn an_answer_claimed_under_the_flat_spelling_belongs_to_the_same_thread() {
    let actor = |node: &str| format!(r#"{{"kind":"agent","node":"{node}","run_id":"r"}}"#);
    let winner = stored_winner("resource_patch", "", "", &actor("cairn://p/cairn/general"));
    assert!(winner.won_by(&actor("cairn://p/cairn/t/general")));
    assert!(!winner.won_by(&actor("cairn://p/cairn/t/general/latency")));
    assert!(!winner.won_by(""));
    let channel = stored_winner("channel_reply", "telegram", "chat", "sender:1");
    assert!(channel.won_by("sender:1") && !channel.won_by("sender:2"));
}

#[test]
fn direct_lease_winner_executes_with_stored_claim_winner_provenance() {
    let provenance = stored_winner(
        "channel_reply",
        "telegram",
        "chat:winning",
        "sender:winning",
    )
    .resolution_provenance()
    .unwrap();

    assert_eq!(provenance.id, "winner-resolution");
    assert_eq!(
        provenance.surface,
        cairn_common::identity::AppearanceTransport::ChannelReply
    );
    assert_eq!(provenance.provider.as_deref(), Some("telegram"));
    assert_eq!(provenance.conversation.as_deref(), Some("chat:winning"));
    assert_eq!(provenance.actor.as_deref(), Some("sender:winning"));
}

#[test]
fn recovery_lease_winner_preserves_stored_non_channel_provenance() {
    let provenance = stored_winner("resource_patch", "", "", "cairn://p/CAIRN/1/1/builder")
        .resolution_provenance()
        .unwrap();

    assert_eq!(
        provenance.surface,
        cairn_common::identity::AppearanceTransport::ResourcePatch
    );
    assert_eq!(provenance.provider, None);
    assert_eq!(provenance.conversation, None);
    assert_eq!(
        provenance.actor.as_deref(),
        Some("cairn://p/CAIRN/1/1/builder")
    );
}

#[tokio::test]
async fn first_answer_is_immutable_and_only_one_worker_holds_the_domain_lease() {
    let db = migrated_test_db("channel-ledger-domain-lease.db").await;
    let first = claim_ask_resolution(
        &db,
        "prompt:0",
        "First",
        cairn_common::identity::AppearanceTransport::ChannelReply,
        Some("imessage"),
        Some("phone"),
        Some("sender:first"),
        "question",
        "prompt",
        10,
    )
    .await
    .unwrap();
    assert!(matches!(first, AskClaim::Won(_)));
    let second = claim_ask_resolution(
        &db,
        "prompt:0",
        "Second",
        cairn_common::identity::AppearanceTransport::ChannelReply,
        Some("telegram"),
        Some("room"),
        Some("sender:second"),
        "question",
        "prompt",
        11,
    )
    .await
    .unwrap();
    assert!(
        matches!(second, AskClaim::Existing(AskResolution { answer, .. }) if answer == "First")
    );

    let (a, b) = tokio::join!(
        try_lease_ask_action(&db, "prompt", 12, 100),
        try_lease_ask_action(&db, "prompt", 12, 100),
    );
    let leases = [a.unwrap(), b.unwrap()];
    assert_eq!(leases.iter().filter(|lease| lease.is_some()).count(), 1);
}

#[test]
fn concurrent_transports_share_one_winner_and_one_domain_lease() {
    let runtime = cairn_core_base::storage::race_runtime();
    let db = runtime.block_on(migrated_test_db("all-surface-ask-race.db"));
    for round in 0..20 {
        let action = format!("prompt-{round}");
        let binding = format!("{action}:0");
        let (rt, db, action, binding) = (&runtime, &db, action.as_str(), binding.as_str());
        let claims = cairn_core_base::storage::race_on_threads(
            [
                (
                    "Desktop",
                    cairn_common::identity::AppearanceTransport::AuthenticatedDesktop,
                    None,
                ),
                (
                    "Resource",
                    cairn_common::identity::AppearanceTransport::ResourcePatch,
                    Some("cairn://p/CAIRN/1/1/builder"),
                ),
            ]
            .map(|(answer, transport, actor)| {
                move || {
                    rt.block_on(claim_ask_resolution(
                        db, binding, answer, transport, None, None, actor, "question", action, 10,
                    ))
                    .unwrap()
                }
            }),
        );
        assert_eq!(
            claims
                .iter()
                .filter(|claim| matches!(claim, AskClaim::Won(_)))
                .count(),
            1,
            "round {round}"
        );
        let answers = claims
            .iter()
            .map(|claim| match claim {
                AskClaim::Won(value) | AskClaim::Existing(value) => value.answer.as_str(),
            })
            .collect::<Vec<_>>();
        assert_eq!(answers[0], answers[1]);

        let leases = cairn_core_base::storage::race_on_threads((0..2).map(|_| {
            move || {
                rt.block_on(try_lease_ask_action(db, action, 11, 100))
                    .unwrap()
            }
        }));
        assert_eq!(leases.iter().flatten().count(), 1, "round {round}");
    }
}

#[tokio::test]
async fn concurrent_multi_question_submissions_share_one_complete_winner() {
    let db = migrated_test_db("multi-question-answer-race.db").await;
    let desktop_response = &stored_answers("Desktop A", "Desktop B");
    let resource_response = &stored_answers("Resource A", "Resource B");

    let (desktop, resource) = tokio::join!(
        claim_ask_resolution(
            &db,
            "prompt",
            desktop_response,
            cairn_common::identity::AppearanceTransport::AuthenticatedDesktop,
            None,
            None,
            None,
            "question",
            "prompt",
            10,
        ),
        claim_ask_resolution(
            &db,
            "prompt",
            resource_response,
            cairn_common::identity::AppearanceTransport::ResourcePatch,
            None,
            None,
            Some("cairn://p/CAIRN/1/1/builder"),
            "question",
            "prompt",
            10,
        ),
    );
    let claims = [desktop.unwrap(), resource.unwrap()];
    let winners = claims
        .iter()
        .map(|claim| match claim {
            AskClaim::Won(winner) | AskClaim::Existing(winner) => winner,
        })
        .collect::<Vec<_>>();

    assert_eq!(winners[0].answer, winners[1].answer);
    assert!(&winners[0].answer == desktop_response || &winners[0].answer == resource_response);
    assert_eq!(winners[0].resolution_id, winners[1].resolution_id);
    assert_eq!(winners[0].winner_surface, winners[1].winner_surface);
    assert!(matches!(
        winners[0].winner_surface.as_str(),
        "authenticated_desktop" | "resource_patch"
    ));
    assert_eq!(winners[0].winner_actor, winners[1].winner_actor);
}

#[tokio::test]
async fn desktop_and_channel_share_one_complete_prompt_winner() {
    let db = migrated_test_db("desktop-channel-prompt-race.db").await;
    let desktop = &stored_answers("Desktop A", "Desktop B");
    let channel = &stored_answers("Channel A", "Channel B");

    let (desktop_claim, channel_claim) = tokio::join!(
        claim_ask_resolution(
            &db,
            "prompt",
            desktop,
            cairn_common::identity::AppearanceTransport::AuthenticatedDesktop,
            None,
            None,
            None,
            "question",
            "prompt",
            10,
        ),
        claim_ask_resolution(
            &db,
            "prompt",
            channel,
            cairn_common::identity::AppearanceTransport::ChannelReply,
            Some("imessage"),
            Some("phone"),
            Some("sender:channel"),
            "question",
            "prompt",
            10,
        ),
    );
    let claims = [desktop_claim.unwrap(), channel_claim.unwrap()];
    let winners = claims.map(|claim| match claim {
        AskClaim::Won(winner) | AskClaim::Existing(winner) => winner,
    });

    assert_eq!(winners[0].resolution_id, winners[1].resolution_id);
    assert_eq!(winners[0].answer, winners[1].answer);
    assert!(&winners[0].answer == desktop || &winners[0].answer == channel);
}

fn stored_answers(first: &str, second: &str) -> String {
    cairn_core::models::question::PromptAnswers::new(
        2,
        [first, second]
            .into_iter()
            .enumerate()
            .map(
                |(index, answer)| cairn_core::models::question::QuestionAnswer {
                    index,
                    answer: answer.to_string(),
                    selections: Vec::new(),
                },
            )
            .collect(),
    )
    .unwrap()
    .to_stored()
}

#[tokio::test]
async fn two_channels_cannot_form_a_hybrid_multi_question_winner() {
    let db = migrated_test_db("two-channel-prompt-race.db").await;
    let imessage = &stored_answers("iMessage A", "iMessage B");
    let telegram = &stored_answers("Telegram A", "Telegram B");

    let (imessage_claim, telegram_claim) = tokio::join!(
        claim_ask_resolution(
            &db,
            "prompt",
            imessage,
            cairn_common::identity::AppearanceTransport::ChannelReply,
            Some("imessage"),
            Some("phone"),
            Some("sender:imessage"),
            "question",
            "prompt",
            10,
        ),
        claim_ask_resolution(
            &db,
            "prompt",
            telegram,
            cairn_common::identity::AppearanceTransport::ChannelReply,
            Some("telegram"),
            Some("room"),
            Some("sender:telegram"),
            "question",
            "prompt",
            10,
        ),
    );
    let claims = [imessage_claim.unwrap(), telegram_claim.unwrap()];
    let winners = claims.map(|claim| match claim {
        AskClaim::Won(winner) | AskClaim::Existing(winner) => winner,
    });

    assert_eq!(winners[0].resolution_id, winners[1].resolution_id);
    assert_eq!(winners[0].answer, winners[1].answer);
    assert!(&winners[0].answer == imessage || &winners[0].answer == telegram);
}

#[tokio::test]
async fn late_transport_returns_stored_winner_without_reopening_domain_action() {
    let db = migrated_test_db("all-surface-ask-late.db").await;
    claim_ask_resolution(
        &db,
        "permission",
        "allow",
        cairn_common::identity::AppearanceTransport::LocalInvoke,
        None,
        None,
        None,
        "permission",
        "permission",
        10,
    )
    .await
    .unwrap();
    finalize_ask_resolution(&db, "permission", 11)
        .await
        .unwrap();

    let late = claim_ask_resolution(
        &db,
        "permission",
        "deny",
        cairn_common::identity::AppearanceTransport::AuthenticatedOperator,
        None,
        None,
        Some("operator:late"),
        "permission",
        "permission",
        12,
    )
    .await
    .unwrap();
    assert!(
        matches!(late, AskClaim::Existing(AskResolution { answer, domain_resolved: true, .. }) if answer == "allow")
    );
    assert!(try_lease_ask_action(&db, "permission", 13, 100)
        .await
        .unwrap()
        .is_none());
}

fn operator_pending() -> String {
    format!("{OPERATOR_PENDING_REFUSAL} only an operator can approve that")
}

#[tokio::test]
async fn a_parked_domain_action_leaves_both_the_sweep_and_the_gate() {
    let db = migrated_test_db("channel-ledger-domain-park.db").await;
    claim_ask_resolution(
        &db,
        "permission",
        "allow",
        cairn_common::identity::AppearanceTransport::ChannelReply,
        Some("imessage"),
        Some("phone"),
        Some("sender:first"),
        "permission",
        "permission",
        10,
    )
    .await
    .unwrap();
    let lease = try_lease_ask_action(&db, "permission", 11, 100)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record_ask_action_failure(&db, &lease, &operator_pending(), 12)
            .await
            .unwrap(),
        AskActionFailure::Parked
    );

    assert!(
        pending_ask_actions(&db, i64::MAX).await.unwrap().is_empty(),
        "a cadence sweep never sees a parked action"
    );
    assert!(
        answers_for_action(&db, "permission")
            .await
            .unwrap()
            .is_empty(),
        "an answer the domain refused does not go on holding the gate"
    );

    let claim = claim_ask_resolution(
        &db,
        "permission",
        "deny",
        cairn_common::identity::AppearanceTransport::AuthenticatedOperator,
        None,
        None,
        Some("operator:desk"),
        "permission",
        "permission",
        13,
    )
    .await
    .unwrap();
    assert!(matches!(claim, AskClaim::Won(_)));
    assert!(try_lease_ask_action(&db, "permission", 14, 100)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        pending_ask_actions(&db, i64::MAX).await.unwrap(),
        vec![("permission".to_string(), "permission".to_string())]
    );
}

#[tokio::test]
async fn a_stale_sweep_cannot_resurrect_a_parked_domain_action() {
    let db = migrated_test_db("channel-ledger-domain-park-race.db").await;
    claim_ask_resolution(
        &db,
        "permission",
        "allow",
        cairn_common::identity::AppearanceTransport::ChannelReply,
        Some("imessage"),
        Some("phone"),
        Some("sender:first"),
        "permission",
        "permission",
        10,
    )
    .await
    .unwrap();

    let first = pending_ask_actions(&db, i64::MAX).await.unwrap();
    let second = pending_ask_actions(&db, i64::MAX).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first.len(), 1);

    let lease = try_lease_ask_action(&db, "permission", 11, 100)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record_ask_action_failure(&db, &lease, &operator_pending(), 12)
            .await
            .unwrap(),
        AskActionFailure::Parked
    );

    for now in [13, 200] {
        assert!(
            try_lease_ask_action(&db, "permission", now, 100)
                .await
                .unwrap()
                .is_none(),
            "a parked action is unleasable, however stale the caller's view"
        );
    }
    assert_eq!(
        db.query_one(
            "SELECT attempt_count FROM channel_ask_action WHERE action_ref = 'permission'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        1,
        "the refusal was attempted once and stayed attempted once"
    );
    assert_eq!(
        db.query_one(
            "SELECT parked_at IS NOT NULL FROM channel_ask_action WHERE action_ref = 'permission'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        1,
        "no sweep may clear a park it did not earn"
    );

    assert!(matches!(
        claim_ask_resolution(
            &db,
            "permission",
            "deny",
            cairn_common::identity::AppearanceTransport::AuthenticatedOperator,
            None,
            None,
            Some("operator:desk"),
            "permission",
            "permission",
            201,
        )
        .await
        .unwrap(),
        AskClaim::Won(_)
    ));
    assert!(try_lease_ask_action(&db, "permission", 202, 100)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn failed_or_abandoned_domain_lease_is_recoverable_after_restart() {
    let db = migrated_test_db("channel-ledger-domain-retry.db").await;
    claim_ask_resolution(
        &db,
        "permission",
        "Approve",
        cairn_common::identity::AppearanceTransport::ChannelReply,
        Some("imessage"),
        Some("phone"),
        Some("sender:first"),
        "permission",
        "permission",
        10,
    )
    .await
    .unwrap();
    let lease = try_lease_ask_action(&db, "permission", 11, 100)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record_ask_action_failure(&db, &lease, "tempdir: no storage space", 11)
            .await
            .unwrap(),
        AskActionFailure::Retryable,
        "a failure time can change stays in the retry loop"
    );
    assert!(try_lease_ask_action(&db, "permission", 12, 100)
        .await
        .unwrap()
        .is_some());

    let db = migrated_test_db("channel-ledger-domain-expiry.db").await;
    claim_ask_resolution(
        &db,
        "prompt:0",
        "Ship",
        cairn_common::identity::AppearanceTransport::ChannelReply,
        Some("telegram"),
        Some("room"),
        Some("sender:first"),
        "question",
        "prompt",
        10,
    )
    .await
    .unwrap();
    assert!(try_lease_ask_action(&db, "prompt", 11, 10)
        .await
        .unwrap()
        .is_some());
    assert!(try_lease_ask_action(&db, "prompt", 22, 10)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        pending_ask_actions(&db, i64::MAX).await.unwrap(),
        vec![("prompt".into(), "question".into())]
    );
}

async fn answers_for_action(
    db: &LocalDb,
    action_ref: &str,
) -> Result<Vec<(String, String)>, String> {
    db.query_all(
        "SELECT binding_ref, answer FROM channel_ask_resolution WHERE action_ref = ?1 ORDER BY binding_ref",
        (action_ref.to_string(),),
        |row| Ok((row.text(0)?, row.text(1)?)),
    ).await.map_err(|error| error.to_string())
}
