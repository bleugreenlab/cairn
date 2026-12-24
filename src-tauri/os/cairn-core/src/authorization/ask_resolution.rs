use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[doc(hidden)]
pub async fn resolution_for_action(
    db: &LocalDb,
    action_ref: &str,
) -> Result<Option<AskResolution>, String> {
    db.query_opt(
        "SELECT resolution_id, binding_ref, action_ref, kind, answer, winner_provider, winner_conversation, winner_surface, winner_actor, domain_resolved_at IS NOT NULL FROM channel_ask_resolution WHERE action_ref = ?1 ORDER BY binding_ref LIMIT 1",
        (action_ref.to_string(),),
        |row| Ok(AskResolution {
            resolution_id: row.text(0)?,
            binding_ref: row.text(1)?,
            action_ref: row.text(2)?,
            kind: row.text(3)?,
            answer: row.text(4)?,
            winner_provider: row.text(5)?,
            winner_conversation: row.text(6)?,
            winner_surface: row.text(7)?,
            winner_actor: row.text(8)?,
            domain_resolved: row.i64(9)? != 0,
        }),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn pending_ask_actions(db: &LocalDb, now: i64) -> Result<Vec<(String, String)>, String> {
    db.query_all(
        "SELECT action_ref, kind FROM channel_ask_action WHERE domain_resolved_at IS NULL AND parked_at IS NULL AND (lease_until IS NULL OR lease_until <= ?1) AND (kind <> 'question' OR (SELECT COUNT(*) FROM channel_ask_resolution AS winner WHERE winner.action_ref = channel_ask_action.action_ref) = 1) ORDER BY action_ref",
        (now,),
        |row| Ok((row.text(0)?, row.text(1)?)),
    ).await.map_err(|error| error.to_string())
}

impl Orchestrator {
    pub fn spawn_claimed_answer_recovery(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let mut timer = tokio::time::interval(std::time::Duration::from_secs(5));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    _ = timer.tick() => {
                        if let Err(error) = recover_claimed_answers(&orch).await {
                            log::warn!("Claimed answer recovery could not list pending actions: {error}");
                        }
                    }
                }
            }
        });
    }
}

#[doc(hidden)]
pub async fn recover_claimed_answers(orch: &Orchestrator) -> Result<(), String> {
    let db = &orch.db.local;
    for (action_ref, kind) in pending_ask_actions(db, chrono::Utc::now().timestamp_millis()).await?
    {
        if let Err(error) = recover_claimed_answer(orch, &action_ref, &kind).await {
            log::warn!("Could not recover claimed {kind} answer {action_ref}: {error}");
        }
    }
    Ok(())
}

async fn recover_claimed_answer(
    orch: &Orchestrator,
    action_ref: &str,
    kind: &str,
) -> Result<(), String> {
    let db = &orch.db.local;
    let Some(winner) = resolution_for_action(db, action_ref).await? else {
        return Ok(());
    };
    let apply = match kind {
        "question" => None,
        "permission" => {
            let Some(answer) = super::permission::recover_permission_winner(&winner)? else {
                return Ok(());
            };
            Some(answer)
        }
        _ => return Ok(()),
    };
    let Some(lease) = lease_ask_action(
        db,
        action_ref,
        chrono::Utc::now().timestamp_millis(),
        ACTION_LEASE_MS,
        Some(&winner.resolution_id),
    )
    .await?
    else {
        return Ok(());
    };

    let result = match apply {
        Some(answer) => {
            super::permission::resolve_permission_request_domain(orch, action_ref, answer)
                .await
                .map(|_| ())
        }
        None => super::prompts::recover_prompt_winner(orch, action_ref, &winner).await,
    };
    let now = chrono::Utc::now().timestamp_millis();
    match result {
        Ok(()) => finalize_ask_resolution(db, action_ref, now).await,
        Err(error) => match record_ask_action_failure(db, &lease, &error, now).await? {
            AskActionFailure::Retryable => Err(error),
            AskActionFailure::Parked => {
                log::warn!(
                    "Claimed {kind} answer {action_ref} is parked for the operator: {error}"
                );
                Ok(())
            }
            AskActionFailure::Stale => Ok(()),
        },
    }
}

#[cfg(test)]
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

const ACTION_LEASE_MS: i64 = 60_000;

#[doc(hidden)]
pub async fn try_lease_ask_action(
    db: &LocalDb,
    action_ref: &str,
    now: i64,
    lease_ms: i64,
) -> Result<Option<DomainActionLease>, String> {
    lease_ask_action(db, action_ref, now, lease_ms, None).await
}

async fn lease_ask_action(
    db: &LocalDb,
    action_ref: &str,
    now: i64,
    lease_ms: i64,
    expected_winner: Option<&str>,
) -> Result<Option<DomainActionLease>, String> {
    let token = uuid::Uuid::new_v4().to_string();
    let changed = db.execute(
        "UPDATE channel_ask_action SET lease_token = ?2, lease_until = ?3, attempt_count = attempt_count + 1, last_error = NULL WHERE action_ref = ?1 AND domain_resolved_at IS NULL AND parked_at IS NULL AND (lease_until IS NULL OR lease_until <= ?4) AND (?5 IS NULL OR EXISTS (SELECT 1 FROM channel_ask_resolution WHERE action_ref = ?1 AND resolution_id = ?5))",
        params![action_ref.to_string(), token.clone(), now + lease_ms, now, expected_winner],
    ).await.map_err(|error| error.to_string())?;
    if changed == 0 {
        return Ok(None);
    }

    db.query_opt(
        "SELECT action_ref, kind FROM channel_ask_action WHERE action_ref = ?1 AND lease_token = ?2",
        params![action_ref.to_string(), token.clone()],
        move |row| Ok(DomainActionLease { action_ref: row.text(0)?, kind: row.text(1)?, token: token.clone() }),
    ).await.map_err(|error| error.to_string())
}

pub(super) const OPERATOR_PENDING_REFUSAL: &str = "Refused (pending operator):";

// WHY: Resolvers wrap errors before returning them to the ledger.
#[doc(hidden)]
pub fn is_operator_pending_refusal(error: &str) -> bool {
    error.contains(OPERATOR_PENDING_REFUSAL)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum AskActionFailure {
    Parked,
    Retryable,
    Stale,
}

#[doc(hidden)]
pub async fn record_ask_action_failure(
    db: &LocalDb,
    lease: &DomainActionLease,
    error: &str,
    now: i64,
) -> Result<AskActionFailure, String> {
    if is_operator_pending_refusal(error) {
        return Ok(if park_ask_action(db, lease, error, now).await? {
            AskActionFailure::Parked
        } else {
            AskActionFailure::Stale
        });
    }
    Ok(if release_ask_action(db, lease, error).await? {
        AskActionFailure::Retryable
    } else {
        AskActionFailure::Stale
    })
}

async fn release_ask_action(
    db: &LocalDb,
    lease: &DomainActionLease,
    error: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE channel_ask_action SET lease_token = NULL, lease_until = NULL, last_error = ?3 WHERE action_ref = ?1 AND lease_token = ?2 AND domain_resolved_at IS NULL",
        params![lease.action_ref.clone(), lease.token.clone(), error.to_string()],
    ).await.map(|n| n == 1).map_err(|error| error.to_string())
}

async fn park_ask_action(
    db: &LocalDb,
    lease: &DomainActionLease,
    reason: &str,
    parked_at: i64,
) -> Result<bool, String> {
    let action_ref = lease.action_ref.clone();
    let token = lease.token.clone();
    let reason = reason.to_string();
    db.write(move |conn| {
        let action_ref = action_ref.clone();
        let token = token.clone();
        let reason = reason.clone();
        Box::pin(async move {
            let parked = conn.execute(
                "UPDATE channel_ask_action SET lease_token = NULL, lease_until = NULL, parked_at = ?3, parked_reason = ?4, last_error = ?4 WHERE action_ref = ?1 AND lease_token = ?2 AND domain_resolved_at IS NULL",
                params![action_ref.clone(), token, parked_at, reason],
            ).await?;
            if parked == 1 {
                conn.execute(
                    "DELETE FROM channel_ask_resolution WHERE action_ref = ?1 AND domain_resolved_at IS NULL",
                    params![action_ref],
                ).await?;
            }
            Ok(parked)
        })
    })
    .await
    .map(|parked| parked == 1)
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct DomainActionLease {
    pub action_ref: String,
    pub kind: String,
    pub token: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct AskResolution {
    pub resolution_id: String,
    pub binding_ref: String,
    pub action_ref: String,
    pub kind: String,
    pub answer: String,
    pub winner_provider: String,
    pub winner_conversation: String,
    pub winner_surface: String,
    pub winner_actor: String,
    pub domain_resolved: bool,
}

impl AskResolution {
    pub(super) fn resolution_provenance(
        &self,
    ) -> Result<crate::turns::queries::ResolutionProvenance, String> {
        let surface =
            serde_json::from_value(serde_json::Value::String(self.winner_surface.clone()))
                .map_err(|error| {
                    format!(
                        "invalid stored ask winner surface {:?}: {error}",
                        self.winner_surface
                    )
                })?;
        let present = |value: &str| (!value.is_empty()).then(|| value.to_string());
        Ok(crate::turns::queries::ResolutionProvenance {
            id: self.resolution_id.clone(),
            surface,
            provider: present(&self.winner_provider),
            conversation: present(&self.winner_conversation),
            actor: present(&self.winner_actor),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum AskClaim {
    Won(AskResolution),
    Existing(AskResolution),
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn claim_ask_resolution(
    db: &LocalDb,
    binding_ref: &str,
    answer: &str,
    transport: cairn_common::identity::AppearanceTransport,
    provider: Option<&str>,
    conversation: Option<&str>,
    actor: Option<&str>,
    kind: &str,
    action_ref: &str,
    resolved_at: i64,
) -> Result<AskClaim, String> {
    let surface = serde_json::to_string(&transport)
        .map_err(|error| error.to_string())?
        .trim_matches('"')
        .to_string();
    if matches!(
        transport,
        cairn_common::identity::AppearanceTransport::ChannelReply
            | cairn_common::identity::AppearanceTransport::ResourcePatch
    ) && actor.is_none_or(|actor| actor.trim().is_empty())
    {
        return Err(format!(
            "{surface} resolution requires an authenticated actor"
        ));
    }
    let binding_ref = cairn_uri::canonicalize_uri_identity(binding_ref);
    let action_ref = cairn_uri::canonicalize_uri_identity(action_ref);
    let binding_for_insert = binding_ref.clone();
    let inserted = db.write(move |conn| {
        let binding_ref = binding_for_insert.clone();
        let action_ref = action_ref.clone();
        let answer = answer.to_string();
        let provider = provider.unwrap_or_default().to_string();
        let conversation = conversation.unwrap_or_default().to_string();
        let actor = actor.unwrap_or_default().to_string();
        let surface = surface.clone();
        let resolution_id = uuid::Uuid::new_v4().to_string();
        let kind = kind.to_string();
        Box::pin(async move {
            conn.execute("INSERT OR IGNORE INTO channel_ask_action (action_ref, kind) VALUES (?1, ?2)", params![action_ref.clone(), kind.clone()]).await?;
            let inserted = conn.execute(
                "INSERT OR IGNORE INTO channel_ask_resolution (binding_ref, action_ref, kind, answer, winner_provider, winner_conversation, resolved_at, resolution_id, winner_surface, winner_actor) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![binding_ref, action_ref.clone(), kind, answer, provider, conversation, resolved_at, resolution_id, surface, actor],
            ).await?;
            if inserted == 1 {
                conn.execute(
                    "UPDATE channel_ask_action SET parked_at = NULL, parked_reason = NULL, last_error = NULL WHERE action_ref = ?1 AND domain_resolved_at IS NULL",
                    params![action_ref],
                ).await?;
            }
            Ok(inserted)
        })
    }).await.map_err(|error| error.to_string())? == 1;
    let resolution = db.query_opt(
        "SELECT resolution_id, binding_ref, action_ref, kind, answer, winner_provider, winner_conversation, winner_surface, winner_actor, domain_resolved_at IS NOT NULL FROM channel_ask_resolution WHERE binding_ref = ?1",
        (binding_ref,),
        |row| Ok(AskResolution {
            resolution_id: row.text(0)?,
            binding_ref: row.text(1)?,
            action_ref: row.text(2)?,
            kind: row.text(3)?,
            answer: row.text(4)?,
            winner_provider: row.text(5)?,
            winner_conversation: row.text(6)?,
            winner_surface: row.text(7)?,
            winner_actor: row.text(8)?,
            domain_resolved: row.i64(9)? != 0,
        }),
    ).await.map_err(|error| error.to_string())?
        .ok_or_else(|| "ask resolution claim disappeared".to_string())?;
    Ok(if inserted {
        AskClaim::Won(resolution)
    } else {
        AskClaim::Existing(resolution)
    })
}

pub(super) async fn finalize_ask_resolution(
    db: &LocalDb,
    action_ref: &str,
    resolved_at: i64,
) -> Result<(), String> {
    let action_ref = cairn_uri::canonicalize_uri_identity(action_ref);
    db.write(move |conn| {
        let action_ref = action_ref.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE channel_ask_action SET domain_resolved_at = COALESCE(domain_resolved_at, ?2), lease_token = NULL, lease_until = NULL, last_error = NULL, parked_at = NULL, parked_reason = NULL WHERE action_ref = ?1",
                params![action_ref.clone(), resolved_at],
            ).await?;
            conn.execute("UPDATE channel_ask_resolution SET domain_resolved_at = COALESCE(domain_resolved_at, ?2) WHERE action_ref = ?1", params![action_ref, resolved_at]).await?;
            Ok(())
        })
    }).await.map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test]
    async fn claimed_question_recovery_retries_and_settles_withdrawn_answers() {
        use cairn_common::identity::AppearanceTransport;

        let orch = super::super::permission::testing::test_orchestrator().await;
        super::super::permission::testing::seed_permission_lineage(&orch).await;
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

    fn stored_winner(
        surface: &str,
        provider: &str,
        conversation: &str,
        actor: &str,
    ) -> AskResolution {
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
                            db, binding, answer, transport, None, None, actor, "question", action,
                            10,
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
        crate::models::question::PromptAnswers::new(
            2,
            [first, second]
                .into_iter()
                .enumerate()
                .map(|(index, answer)| crate::models::question::QuestionAnswer {
                    index,
                    answer: answer.to_string(),
                    selections: Vec::new(),
                })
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
}
