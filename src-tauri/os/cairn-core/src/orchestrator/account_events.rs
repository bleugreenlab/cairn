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
        initiator: SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
        self.start_provider_sign_in_with_ref(
            uuid::Uuid::new_v4().to_string(),
            provider,
            target,
            project_id,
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
        initiator: SignInInitiator,
    ) -> Result<SignInStart, SignInError> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_models::subscription::SignInReason;

    fn agent() -> (PrincipalRef, AppearanceSnapshot) {
        cairn_core_base::run_context::AuthenticatedAgent {
            home: "cairn://p/cairn/1/1/builder".to_string(),
            run_id: "run-1".to_string(),
            job_id: "job-1".to_string(),
        }
        .appearance(1)
        .unwrap()
    }

    async fn count(db: &LocalDb) -> i64 {
        db.query_opt_i64("SELECT COUNT(*) FROM account_credential_events", ())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn the_journal_is_append_only() {
        let db = cairn_core_base::storage::migrated_test_db("account-events-immutable.db").await;
        let (principal, appearance) = agent();
        let initiator =
            SignInInitiator::attributed(principal, appearance, Some("authz-1".to_string()))
                .unwrap();
        append_started(&db, "ref-1", RoutedProvider::Claude, None, &initiator, 1)
            .await
            .unwrap();

        assert!(db
            .execute(
                "UPDATE account_credential_events SET account_id = 'acc_x'",
                ()
            )
            .await
            .is_err());
        assert!(db
            .execute("DELETE FROM account_credential_events", ())
            .await
            .is_err());
        assert_eq!(count(&db).await, 1);
        assert_eq!(
            request_sign_in_settlement(&db, "ref-1", "authz-1", RoutedProvider::Claude)
                .await
                .unwrap(),
            None,
        );
        let completed = SignInOutcome::Completed {
            account_id: "acc_1".into(),
            email: None,
            plan: None,
        };
        append_settled(&db, "ref-1", RoutedProvider::Claude, &completed, 2)
            .await
            .unwrap();
        assert_eq!(
            request_sign_in_settlement(&db, "ref-1", "authz-1", RoutedProvider::Claude)
                .await
                .unwrap(),
            Some(Ok("acc_1".into())),
        );
        for (reference, event, provider) in [
            ("ref-other", "authz-1", RoutedProvider::Claude),
            ("ref-1", "authz-other", RoutedProvider::Claude),
            ("ref-1", "authz-1", RoutedProvider::Codex),
        ] {
            assert_eq!(
                request_sign_in_settlement(&db, reference, event, provider)
                    .await
                    .unwrap(),
                None,
            );
        }
    }

    #[tokio::test]
    async fn a_failure_is_logged_once_and_kept_without_its_secrets() {
        crate::log_capture::capture_log("cairn_core::orchestrator::account_events");
        let db = cairn_core_base::storage::migrated_test_db("account-events-reason.db").await;
        let (principal, appearance) = agent();
        let initiator =
            SignInInitiator::attributed(principal.clone(), appearance, Some("authz-1".into()))
                .unwrap();
        append_started(&db, "ref-1", RoutedProvider::Codex, None, &initiator, 10)
            .await
            .unwrap();
        let failed = SignInOutcome::Failed {
            kind: SignInFailureKind::ProviderRejected,
            account_id: None,
            reason: SignInReason::cairn(
                "marker-kestrel denied owner@example.test at https://x.example/cb?code=q1",
            ),
        };
        append_settled(&db, "ref-1", RoutedProvider::Codex, &failed, 20)
            .await
            .unwrap();

        let kept = "marker-kestrel denied [email removed] at [link removed]";
        let mut logged =
            crate::log_capture::captured_log("cairn_core::orchestrator::account_events");
        logged.retain(|line| line.contains("marker-kestrel"));
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert!(
            logged[0].contains("codex sign-in failed (provider_rejected)")
                && logged[0].contains(kept),
            "{logged:?}"
        );
        assert_eq!(
            request_sign_in_settlement(&db, "ref-1", "authz-1", RoutedProvider::Codex)
                .await
                .unwrap(),
            Some(Err(kept.into())),
        );
        assert_eq!(
            recent_failures(&db, RoutedProvider::Codex, 30)
                .await
                .unwrap(),
            [FailedSignIn {
                provider: RoutedProvider::Codex,
                account_id: None,
                initiator: Some(principal),
                started_at: 10,
                failed_at: 20,
                kind: Some(SignInFailureKind::ProviderRejected),
                reason: Some(kept.into()),
            }]
        );
        assert!(recent_failures(&db, RoutedProvider::Claude, 30)
            .await
            .unwrap()
            .is_empty());
        assert!(
            recent_failures(&db, RoutedProvider::Codex, 21 + RECENT_FAILURE_SECS)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_code_a_provider_printed_reaches_neither_the_log_nor_the_journal() {
        crate::log_capture::capture_log("cairn_core::orchestrator::account_events");
        let db = cairn_core_base::storage::migrated_test_db("account-events-provider.db").await;
        let initiator = SignInInitiator::unattributed();
        append_started(&db, "ref-1", RoutedProvider::Claude, None, &initiator, 10)
            .await
            .unwrap();
        let failed = SignInOutcome::Failed {
            kind: SignInFailureKind::ProviderRejected,
            account_id: None,
            reason: SignInReason::from_provider(
                "Claude refused the marker-osprey sign-in",
                "Login failed: code: maplefern (status code 403)",
            ),
        };
        append_settled(&db, "ref-1", RoutedProvider::Claude, &failed, 20)
            .await
            .unwrap();
        let kept = "Claude refused the marker-osprey sign-in: HTTP 403.";
        let recorded = recent_failures(&db, RoutedProvider::Claude, 30)
            .await
            .unwrap();
        assert_eq!(recorded[0].reason.as_deref(), Some(kept));
        let logged = crate::log_capture::captured_log("cairn_core::orchestrator::account_events");
        assert!(logged.iter().any(|line| line.contains(kept)));
        assert!(!logged.iter().any(|line| line.contains("maplefern")));
    }

    #[tokio::test]
    async fn one_start_and_one_end_per_sign_in() {
        let db = cairn_core_base::storage::migrated_test_db("account-events-unique.db").await;
        let initiator = SignInInitiator::unattributed();
        append_started(&db, "ref-1", RoutedProvider::Codex, None, &initiator, 1)
            .await
            .unwrap();
        assert!(
            append_started(&db, "ref-1", RoutedProvider::Codex, None, &initiator, 2)
                .await
                .is_err()
        );
        let cancelled = SignInOutcome::Cancelled { account_id: None };
        append_settled(&db, "ref-1", RoutedProvider::Codex, &cancelled, 3)
            .await
            .unwrap();
        let completed = SignInOutcome::Completed {
            account_id: "acc_1".to_string(),
            email: None,
            plan: None,
        };
        assert!(
            append_settled(&db, "ref-1", RoutedProvider::Codex, &completed, 4)
                .await
                .is_err(),
            "a contradictory second end is refused"
        );
        assert_eq!(count(&db).await, 2);
    }

    #[tokio::test]
    async fn the_schema_holds_attribution_and_reason_rules() {
        let db = cairn_core_base::storage::migrated_test_db("account-events-checks.db").await;
        let insert = |kind: &str,
                      initiator: Option<&str>,
                      appearance: Option<&str>,
                      failure: Option<&str>| {
            let db = &db;
            let sql = "INSERT INTO account_credential_events \
                 (id, sign_in_ref, provider, kind, initiator_json, appearance_json, failure_kind, occurred_at) \
                 VALUES (?1, ?2, 'claude', ?3, ?4, ?5, ?6, 1)";
            let values = params![
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                kind.to_string(),
                initiator.map(ToString::to_string),
                appearance.map(ToString::to_string),
                failure.map(ToString::to_string)
            ];
            async move { db.execute(sql, values).await }
        };
        assert!(insert("sign_in_started", Some("{}"), None, None)
            .await
            .is_err());
        assert!(insert("sign_in_started", None, Some("{}"), None)
            .await
            .is_err());
        assert!(insert("sign_in_started", Some("{}"), Some("{}"), None)
            .await
            .is_ok());
        assert!(insert("sign_in_started", None, None, None).await.is_ok());
        assert!(insert("sign_in_cancelled", Some("{}"), Some("{}"), None)
            .await
            .is_err());
        assert!(insert("sign_in_failed", None, None, None).await.is_err());
        assert!(insert("sign_in_failed", None, None, Some("it broke"))
            .await
            .is_err());
        assert!(insert("sign_in_failed", None, None, Some("timeout"))
            .await
            .is_ok());
        assert!(insert("sign_in_cancelled", None, None, Some("timeout"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn history_follows_a_new_account_back_to_its_start() {
        let db = cairn_core_base::storage::migrated_test_db("account-events-history.db").await;
        let (principal, appearance) = agent();
        let initiator = SignInInitiator::attributed(principal.clone(), appearance, None).unwrap();
        append_started(&db, "ref-new", RoutedProvider::Claude, None, &initiator, 10)
            .await
            .unwrap();
        append_settled(
            &db,
            "ref-new",
            RoutedProvider::Claude,
            &SignInOutcome::Completed {
                account_id: "acc_1".to_string(),
                email: Some("op@example.com".to_string()),
                plan: Some("max".to_string()),
            },
            11,
        )
        .await
        .unwrap();
        append_started(
            &db,
            "ref-other",
            RoutedProvider::Claude,
            Some("acc_2"),
            &SignInInitiator::unattributed(),
            12,
        )
        .await
        .unwrap();

        let history = history_for_account(&db, "acc_1").await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].kind, CredentialEventKind::Started);
        assert_eq!(history[0].initiator.as_ref(), Some(&principal));
        assert_eq!(history[0].account_id, None, "the start is never backfilled");
        assert_eq!(history[1].kind, CredentialEventKind::Completed);
        assert_eq!(history[1].initiator, None, "an end names no principal");
        assert_eq!(history[1].email.as_deref(), Some("op@example.com"));
    }

    #[test]
    fn an_initiator_must_be_its_appearance_s_principal() {
        let (_, appearance) = agent();
        let other = PrincipalRef::Agent {
            node: "cairn://p/cairn/2/1/builder".to_string(),
            run_id: Some("run-2".to_string()),
        };
        assert!(SignInInitiator::attributed(other, appearance.clone(), None).is_err());
        let runless = PrincipalRef::Agent {
            node: "cairn://p/cairn/1/1/builder".to_string(),
            run_id: None,
        };
        assert!(SignInInitiator::attributed(runless, appearance, None).is_err());
    }
}
