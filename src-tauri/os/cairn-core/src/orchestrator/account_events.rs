use std::sync::Arc;

use cairn_common::identity::{AppearanceSnapshot, PrincipalPosition, PrincipalRef};
use cairn_common::security::sanitize::clean_failure_text;
use cairn_db::turso::params;
use cairn_models::accounts::RoutedProvider;
use cairn_models::subscription::{
    SignInError, SignInFailureKind, SignInOutcome, SignInRequest, SignInStart, SignInTarget,
};

use super::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInInitiator {
    attribution: Option<(PrincipalRef, AppearanceSnapshot)>,
    authorization_event_id: Option<String>,
}

impl SignInInitiator {
    pub(super) fn principal(&self) -> Option<&PrincipalRef> {
        self.attribution.as_ref().map(|(principal, _)| principal)
    }

    fn device(&self) -> Option<&str> {
        let (_, appearance) = self.attribution.as_ref()?;
        super::device_sign_ins::device_of(appearance)
    }

    pub fn attributed(
        principal: PrincipalRef,
        appearance: AppearanceSnapshot,
        authorization_event_id: Option<String>,
    ) -> Result<Self, String> {
        principal
            .validate_at(PrincipalPosition::DecisionActor)
            .map_err(|error| format!("invalid sign-in initiator: {error}"))?;
        appearance
            .validate()
            .map_err(|error| format!("invalid sign-in appearance: {error}"))?;
        if appearance.principal() != &principal {
            return Err("the sign-in initiator must be the appearance's principal".to_string());
        }
        Ok(Self {
            attribution: Some((principal, appearance)),
            authorization_event_id,
        })
    }

    pub fn unattributed() -> Self {
        Self {
            attribution: None,
            authorization_event_id: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialEventKind {
    Started,
    Completed,
    Failed,
    Cancelled,
}

impl CredentialEventKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Started => "sign_in_started",
            Self::Completed => "sign_in_completed",
            Self::Failed => "sign_in_failed",
            Self::Cancelled => "sign_in_cancelled",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "sign_in_started" => Self::Started,
            "sign_in_completed" => Self::Completed,
            "sign_in_failed" => Self::Failed,
            "sign_in_cancelled" => Self::Cancelled,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialEvent {
    pub kind: CredentialEventKind,
    pub provider: String,
    pub account_id: Option<String>,
    pub initiator: Option<PrincipalRef>,
    pub failure_kind: Option<SignInFailureKind>,
    pub failure_reason: Option<String>,
    pub email: Option<String>,
    pub plan: Option<String>,
    pub occurred_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedSignIn {
    pub provider: RoutedProvider,
    pub account_id: Option<String>,
    pub initiator: Option<PrincipalRef>,
    pub started_at: i64,
    pub failed_at: i64,
    pub kind: Option<SignInFailureKind>,
    pub reason: Option<String>,
}

const RECENT_FAILURE_SECS: i64 = 7 * 24 * 60 * 60;
const RECENT_FAILURES_PER_PROVIDER: i64 = 5;

fn encode(value: &impl serde::Serialize, what: &str) -> Result<String, String> {
    serde_json::to_string(value).map_err(|error| format!("{what} is not serializable: {error}"))
}

pub(crate) async fn append_started(
    db: &LocalDb,
    sign_in_ref: &str,
    provider: RoutedProvider,
    account_id: Option<&str>,
    initiator: &SignInInitiator,
    at: i64,
) -> Result<(), String> {
    let (initiator_json, appearance_json) = match &initiator.attribution {
        Some((principal, appearance)) => (
            Some(encode(principal, "initiator")?),
            Some(encode(appearance, "appearance")?),
        ),
        None => (None, None),
    };
    db.execute(
        "INSERT INTO account_credential_events \
         (id, sign_in_ref, provider, account_id, kind, initiator_json, appearance_json, \
          authorization_event_id, occurred_at) \
         VALUES (?1, ?2, ?3, ?4, 'sign_in_started', ?5, ?6, ?7, ?8)",
        params![
            uuid::Uuid::new_v4().to_string(),
            sign_in_ref,
            provider.backend(),
            account_id.map(ToString::to_string),
            initiator_json,
            appearance_json,
            initiator.authorization_event_id.clone(),
            at
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("could not record the sign-in's start: {error}"))
}

pub(crate) async fn append_settled(
    db: &LocalDb,
    sign_in_ref: &str,
    provider: RoutedProvider,
    outcome: &SignInOutcome,
    at: i64,
) -> Result<(), String> {
    let (kind, account_id, failure_kind, failure_reason, email, plan) = match outcome {
        SignInOutcome::Completed {
            account_id,
            email,
            plan,
        } => (
            CredentialEventKind::Completed,
            Some(account_id.clone()),
            None,
            None,
            email.clone(),
            plan.clone(),
        ),
        SignInOutcome::Failed {
            kind,
            account_id,
            reason,
        } => {
            let reason = clean_failure_text(reason.as_str());
            log::warn!(
                "{} sign-in failed ({}): {reason:?}",
                provider.backend(),
                kind.as_str()
            );
            (
                CredentialEventKind::Failed,
                account_id.clone(),
                Some(kind.as_str()),
                Some(reason),
                None,
                None,
            )
        }
        SignInOutcome::Cancelled { account_id } => (
            CredentialEventKind::Cancelled,
            account_id.clone(),
            None,
            None,
            None,
            None,
        ),
    };
    db.execute(
        "INSERT INTO account_credential_events \
         (id, sign_in_ref, provider, account_id, kind, failure_kind, email, plan, occurred_at, \
          failure_reason) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            uuid::Uuid::new_v4().to_string(),
            sign_in_ref,
            provider.backend(),
            account_id,
            kind.as_str(),
            failure_kind.map(ToString::to_string),
            email,
            plan,
            at,
            failure_reason
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("could not record the sign-in's end: {error}"))
}

pub(crate) async fn history_for_account(
    db: &LocalDb,
    account_id: &str,
) -> Result<Vec<CredentialEvent>, String> {
    db.query_all(
        "SELECT kind, provider, account_id, initiator_json, failure_kind, email, plan, occurred_at, \
                failure_reason \
         FROM account_credential_events \
         WHERE sign_in_ref IN (SELECT sign_in_ref FROM account_credential_events WHERE account_id = ?1) \
         ORDER BY occurred_at, rowid",
        (account_id.to_string(),),
        |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.opt_text(2)?,
                row.opt_text(3)?,
                row.opt_text(4)?,
                row.opt_text(5)?,
                row.opt_text(6)?,
                row.i64(7)?,
                row.opt_text(8)?,
            ))
        },
    )
    .await
    .map_err(|error| format!("could not read sign-in history: {error}"))?
    .into_iter()
    .map(
        |(
            kind,
            provider,
            account_id,
            initiator,
            failure_kind,
            email,
            plan,
            occurred_at,
            failure_reason,
        )| {
            Ok(CredentialEvent {
                kind: CredentialEventKind::parse(&kind)
                    .ok_or_else(|| format!("unknown sign-in event kind '{kind}'"))?,
                provider,
                account_id,
                initiator: decode_initiator(initiator)?,
                failure_kind: failure_kind.as_deref().and_then(SignInFailureKind::parse),
                failure_reason,
                email,
                plan,
                occurred_at,
            })
        },
    )
    .collect()
}

fn decode_initiator(json: Option<String>) -> Result<Option<PrincipalRef>, String> {
    json.map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(|error| format!("unreadable sign-in initiator: {error}"))
}

async fn recent_failures(
    db: &LocalDb,
    provider: RoutedProvider,
    now: i64,
) -> Result<Vec<FailedSignIn>, String> {
    db.query_all(
        "SELECT failed.account_id, started.initiator_json, started.occurred_at, \
                failed.occurred_at, failed.failure_kind, failed.failure_reason \
         FROM account_credential_events failed \
         JOIN account_credential_events started \
           ON started.sign_in_ref = failed.sign_in_ref AND started.kind = 'sign_in_started' \
         WHERE failed.kind = 'sign_in_failed' AND failed.provider = ?1 AND failed.occurred_at >= ?2 \
         ORDER BY failed.occurred_at DESC, failed.rowid DESC LIMIT ?3",
        (
            provider.backend().to_string(),
            now - RECENT_FAILURE_SECS,
            RECENT_FAILURES_PER_PROVIDER,
        ),
        |row| {
            Ok((
                row.opt_text(0)?,
                row.opt_text(1)?,
                row.i64(2)?,
                row.i64(3)?,
                row.opt_text(4)?,
                row.opt_text(5)?,
            ))
        },
    )
    .await
    .map_err(|error| format!("could not read failed sign-ins: {error}"))?
    .into_iter()
    .map(
        |(account_id, initiator, started_at, failed_at, kind, reason)| {
            Ok(FailedSignIn {
                provider,
                account_id,
                initiator: decode_initiator(initiator)?,
                started_at,
                failed_at,
                kind: kind.as_deref().and_then(SignInFailureKind::parse),
                reason,
            })
        },
    )
    .collect()
}

pub(crate) async fn request_sign_in_settlement(
    db: &LocalDb,
    sign_in_ref: &str,
    authorization_event_id: &str,
    provider: RoutedProvider,
) -> Result<Option<Result<String, String>>, String> {
    let events = db
        .query_all(
            "SELECT settled.kind, settled.account_id, settled.failure_reason
             FROM account_credential_events started
             JOIN account_credential_events settled ON settled.sign_in_ref = started.sign_in_ref
             WHERE started.sign_in_ref = ?1 AND started.authorization_event_id = ?2
               AND started.provider = ?3 AND settled.provider = ?3
               AND started.kind = 'sign_in_started' AND settled.kind <> 'sign_in_started'",
            (
                sign_in_ref.to_owned(),
                authorization_event_id.to_owned(),
                provider.backend().to_owned(),
            ),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|_| "Could not read the provider sign-in result")?;
    Ok(events.into_iter().next().map(|(kind, id, reason)| {
        match (CredentialEventKind::parse(&kind), id) {
            (Some(CredentialEventKind::Completed), Some(id)) => Ok(id),
            (Some(CredentialEventKind::Cancelled), _) => {
                Err("Provider sign-in was cancelled".into())
            }
            _ => Err(reason.unwrap_or_else(|| "Provider sign-in did not complete".into())),
        }
    }))
}

impl Orchestrator {
    pub async fn start_provider_sign_in(
        &self,
        provider: RoutedProvider,
        target: SignInTarget,
        project_id: Option<String>,
        device_code: bool,
        initiator: SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
        self.start_provider_sign_in_with_ref(
            uuid::Uuid::new_v4().to_string(),
            provider,
            target,
            project_id,
            device_code,
            initiator,
        )
        .await
    }

    pub(crate) async fn start_provider_sign_in_with_ref(
        &self,
        sign_in_ref: String,
        provider: RoutedProvider,
        target: SignInTarget,
        project_id: Option<String>,
        device_code: bool,
        initiator: SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
        let device = initiator.device().map(ToString::to_string);
        let started = self
            .begin_provider_sign_in(
                sign_in_ref,
                provider,
                target,
                project_id,
                device_code,
                initiator,
            )
            .await?;
        if let (Some(device), SignInStart::Pending { sign_in_ref, .. }) = (device, &started) {
            self.end_sign_in_when_device_leaves(sign_in_ref, &device);
        }
        Ok(started)
    }

    async fn begin_provider_sign_in(
        &self,
        sign_in_ref: String,
        provider: RoutedProvider,
        target: SignInTarget,
        project_id: Option<String>,
        device_code: bool,
        initiator: SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
        if device_code && provider != RoutedProvider::Codex {
            return Err(SignInError::BadRequest(
                "Only a Codex sign-in can use a device code.".into(),
            ));
        }
        if provider == RoutedProvider::Agy {
            return self
                .start_agy_sign_in(sign_in_ref, target, project_id, initiator)
                .await
                .inspect_err(|error| log_not_started(provider, error));
        }
        append_started(
            &self.db.local,
            &sign_in_ref,
            provider,
            target.account_id(),
            &initiator,
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|error| SignInError::Failed(format!("{error}. Nothing was started.")))
        .inspect_err(|error| log_not_started(provider, error))?;
        self.subscriptions
            .start_sign_in(
                Arc::new(self.clone()),
                SignInRequest {
                    sign_in_ref,
                    provider,
                    target,
                    project_id,
                    device_code,
                },
            )
            .await
    }

    pub(crate) fn record_sign_in_settled(
        &self,
        sign_in_ref: &str,
        provider: RoutedProvider,
        outcome: SignInOutcome,
    ) {
        let db = self.db.local.clone();
        let sign_in_ref = sign_in_ref.to_string();
        let recorded = cairn_core_base::storage::run_db_blocking(move || async move {
            append_settled(
                &db,
                &sign_in_ref,
                provider,
                &outcome,
                chrono::Utc::now().timestamp(),
            )
            .await
        });
        if let Err(error) = recorded {
            log::warn!("{error}");
        }
    }

    pub async fn account_sign_in_history(
        &self,
        account_id: &str,
    ) -> Result<Vec<CredentialEvent>, String> {
        history_for_account(&self.db.local, account_id).await
    }

    pub async fn recent_failed_sign_ins(&self) -> Result<Vec<FailedSignIn>, String> {
        let now = chrono::Utc::now().timestamp();
        let mut failures = Vec::new();
        for provider in [
            RoutedProvider::Claude,
            RoutedProvider::Codex,
            RoutedProvider::Agy,
        ] {
            failures.extend(recent_failures(&self.db.local, provider, now).await?);
        }
        Ok(failures)
    }
}

fn log_not_started(provider: RoutedProvider, error: &SignInError) {
    log::warn!(
        "{} sign-in was not started: {:?}",
        provider.backend(),
        clean_failure_text(error.recordable())
    );
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub const RECENT_FAILURE_SECS: i64 = super::RECENT_FAILURE_SECS;

    pub async fn append_started(
        db: &LocalDb,
        sign_in_ref: &str,
        provider: RoutedProvider,
        account_id: Option<&str>,
        initiator: &SignInInitiator,
        at: i64,
    ) -> Result<(), String> {
        super::append_started(db, sign_in_ref, provider, account_id, initiator, at).await
    }

    pub async fn append_settled(
        db: &LocalDb,
        sign_in_ref: &str,
        provider: RoutedProvider,
        outcome: &SignInOutcome,
        at: i64,
    ) -> Result<(), String> {
        super::append_settled(db, sign_in_ref, provider, outcome, at).await
    }

    pub async fn history_for_account(
        db: &LocalDb,
        account_id: &str,
    ) -> Result<Vec<CredentialEvent>, String> {
        super::history_for_account(db, account_id).await
    }

    pub async fn recent_failures(
        db: &LocalDb,
        provider: RoutedProvider,
        now: i64,
    ) -> Result<Vec<FailedSignIn>, String> {
        super::recent_failures(db, provider, now).await
    }

    pub async fn request_sign_in_settlement(
        db: &LocalDb,
        sign_in_ref: &str,
        authorization_event_id: &str,
        provider: RoutedProvider,
    ) -> Result<Option<Result<String, String>>, String> {
        super::request_sign_in_settlement(db, sign_in_ref, authorization_event_id, provider).await
    }
}
