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

#[doc(hidden)]
pub async fn pending_ask_actions(db: &LocalDb, now: i64) -> Result<Vec<(String, String)>, String> {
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

#[doc(hidden)]
pub const OPERATOR_PENDING_REFUSAL: &str = "Refused (pending operator):";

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
    pub fn won_by(&self, actor: &str) -> bool {
        let principal =
            |actor: &str| serde_json::from_str::<cairn_common::identity::PrincipalRef>(actor).ok();
        self.winner_actor == actor
            || principal(&self.winner_actor)
                .is_some_and(|winner| principal(actor).as_ref() == Some(&winner))
    }
}

impl AskResolution {
    #[doc(hidden)]
    pub fn resolution_provenance(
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn finalize_ask_resolution(
        db: &LocalDb,
        action_ref: &str,
        resolved_at: i64,
    ) -> Result<(), String> {
        super::finalize_ask_resolution(db, action_ref, resolved_at).await
    }
}
