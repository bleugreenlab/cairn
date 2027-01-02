use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde_json::Value;

use super::api::{self, ApiError, LinearUrls};
use super::custody::{self, TokenError};
use super::previews;
use super::store::{self, now, InstallationKey, OutboundRow, SignIn};
use cairn_core::internal::orchestrator::Orchestrator;

const POLL: Duration = Duration::from_secs(5);
pub(super) const MAX_ATTEMPTS: i64 = 12;
const RETRY_BASE_SECS: i64 = 5;
const RETRY_CAP_SECS: i64 = 300;

#[derive(Debug, Clone)]
struct Target {
    session_id: String,
    project_id: String,
    linear_issue_id: Option<String>,
    installation: InstallationKey,
}

async fn waiting(db: &LocalDb) -> Result<Vec<Target>, String> {
    db.query_all(
        "SELECT DISTINCT o.session_id, o.project_id, s.linear_issue_id, s.client_id, s.organization_id
           FROM linear_outbound o
           JOIN linear_sessions s ON s.id = o.session_id
           JOIN project_linear_connections c ON c.project_id = o.project_id
            AND c.client_id = s.client_id AND c.organization_id = s.organization_id
          WHERE o.state = 'pending' AND c.status = 'connected'",
        (),
        |row| {
            Ok(Target {
                session_id: row.text(0)?,
                project_id: row.text(1)?,
                linear_issue_id: row.opt_text(2)?,
                installation: InstallationKey {
                    client_id: row.text(3)?,
                    organization_id: row.text(4)?,
                },
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

// WHY: each session is sent from its own task. Linear gives a new session ten seconds to hear
// back, so one session's slow request must not hold up another's first reply.
pub async fn maintain(orch: Orchestrator, urls: LinearUrls) {
    let busy: Arc<Mutex<HashSet<String>>> = Arc::default();
    loop {
        match waiting(&orch.db.local).await {
            Ok(targets) => {
                for target in targets {
                    if !busy.lock().unwrap().insert(target.session_id.clone()) {
                        continue;
                    }
                    let (orch, urls, busy) = (orch.clone(), urls.clone(), busy.clone());
                    cairn_common::task::spawn(async move {
                        let sent = send_session(&orch, &urls, &target).await;
                        busy.lock().unwrap().remove(&target.session_id);
                        match sent {
                            Ok(true) => orch.linear.notify_outbound(),
                            Ok(false) => {}
                            Err(error) => log::warn!(
                                "Linear session {} could not be sent to: {error}",
                                target.session_id
                            ),
                        }
                    });
                }
            }
            Err(error) => log::warn!("Linear's outbound queue could not be read: {error}"),
        }
        let _ = tokio::time::timeout(POLL, orch.linear.outbound_notified()).await;
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn send_waiting(orch: &Orchestrator, urls: &LinearUrls) -> Result<(), String> {
    for target in waiting(&orch.db.local).await? {
        send_session(orch, urls, &target).await?;
    }
    Ok(())
}

async fn send_session(
    orch: &Orchestrator,
    urls: &LinearUrls,
    target: &Target,
) -> Result<bool, String> {
    let db = &orch.db.local;
    let mut sent = false;
    while let Some(row) = store::next_outbound(db, &target.session_id).await? {
        if row.next_attempt_at.is_some_and(|at| at > now()) {
            break;
        }
        if row.is_preview() && previews::too_soon(db, &target.session_id).await? {
            break;
        }
        let Some(connection) = store::connection(db, &target.project_id).await? else {
            break;
        };
        let sign_in = SignIn {
            installation: target.installation.clone(),
            connected_at: connection.connected_at,
        };
        match attempt(orch, urls, target, &sign_in, &row).await {
            Ok(()) => {
                mark_sent(db, target, &sign_in, &row).await?;
                sent = true;
            }
            Err(Failure::NoToken) => break,
            Err(Failure::Withdrawn | Failure::TokenReplaced) => {}
            Err(Failure::Later(error)) if row.attempts + 1 < MAX_ATTEMPTS => {
                postpone(db, &row, &error).await?;
                break;
            }
            Err(Failure::Later(error)) => {
                give_up(db, target, &sign_in, &row, &error, Outcome::Unknown).await?;
            }
            Err(Failure::Never(error)) => {
                give_up(db, target, &sign_in, &row, &error, Outcome::Rejected).await?;
            }
        }
    }
    Ok(sent)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Rejected,
    Unknown,
}

enum Failure {
    NoToken,
    Withdrawn,
    TokenReplaced,
    Later(String),
    Never(String),
}

impl From<TokenError> for Failure {
    fn from(error: TokenError) -> Self {
        match error {
            TokenError::NeedsSignIn(_) | TokenError::Replaced => Self::NoToken,
            TokenError::SignedInAgain => Self::TokenReplaced,
            TokenError::Unavailable(error) => Self::Later(error),
        }
    }
}

// WHY: getting a token can wait on the network, and a stop, a new installation or a new attachment
// may withdraw the row meanwhile. A preview can also outlast the work it describes while it waits,
// and only this row is withdrawn then, because a newer preview may already have replaced it.
async fn ensure_waiting(db: &LocalDb, target: &Target, row: &OutboundRow) -> Result<(), Failure> {
    if row.is_preview()
        && !previews::still_current(db, &target.session_id, &row.content_json)
            .await
            .map_err(Failure::Later)?
    {
        store::withdraw(db, &row.id).await.map_err(Failure::Later)?;
        return Err(Failure::Withdrawn);
    }
    match store::is_waiting(db, &row.id).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(Failure::Withdrawn),
        Err(error) => Err(Failure::Later(error)),
    }
}

// WHY: timed from Linear's answer, whatever it was: a slow request may have landed late, and a
// failed one may have landed at all.
async fn post_spaced(
    db: &LocalDb,
    urls: &LinearUrls,
    token: &str,
    target: &Target,
    row: &OutboundRow,
) -> Result<(), ApiError> {
    let outcome = post(urls, token, target, row).await;
    if row.is_preview() {
        if let Err(error) = store::note_preview_sent(db, &target.session_id).await {
            log::warn!("a Linear preview's send time was not kept: {error}");
        }
    }
    outcome
}

async fn attempt(
    orch: &Orchestrator,
    urls: &LinearUrls,
    target: &Target,
    sign_in: &SignIn,
    row: &OutboundRow,
) -> Result<(), Failure> {
    let project_id = &target.project_id;
    let db = &orch.db.local;
    let mut token = custody::access_token(orch, urls, project_id, sign_in, None).await?;
    ensure_waiting(db, target, row).await?;
    let mut outcome = post_spaced(db, urls, &token, target, row).await;
    if matches!(outcome, Err(ApiError::Unauthorized(_))) {
        token = custody::access_token(orch, urls, project_id, sign_in, Some(&token)).await?;
        ensure_waiting(db, target, row).await?;
        outcome = post_spaced(db, urls, &token, target, row).await;
    }
    match outcome {
        Ok(()) => Ok(()),
        Err(ApiError::Retryable(error) | ApiError::Unauthorized(error)) => {
            Err(Failure::Later(error))
        }
        Err(ApiError::InsufficientScope(error)) => {
            custody::scope_refused(orch, project_id, &sign_in.installation, &token, &error).await?;
            Err(Failure::TokenReplaced)
        }
        // WHY: an earlier attempt may have landed, and Linear then rejects the reused id. The
        // attempt count cannot rule that out: Cairn may have stopped before recording it.
        Err(ApiError::Rejected(error)) => {
            let landed = match row.kind.as_str() {
                "comment" => api::comment_exists(urls, &token, &row.id).await,
                _ => api::activity_exists(urls, &token, &row.id).await,
            };
            match landed {
                Ok(true) => Ok(()),
                Ok(false) => Err(Failure::Never(error)),
                Err(unknown) => Err(Failure::Later(unknown.to_string())),
            }
        }
    }
}

async fn post(
    urls: &LinearUrls,
    token: &str,
    target: &Target,
    row: &OutboundRow,
) -> Result<(), ApiError> {
    let content: Value = serde_json::from_str(&row.content_json).map_err(|error| {
        ApiError::Rejected(format!("the queued content is unreadable: {error}"))
    })?;
    if row.kind != "comment" {
        let session = &target.session_id;
        return api::create_activity(urls, token, session, &row.id, &content, row.ephemeral).await;
    }
    let Some(issue) = &target.linear_issue_id else {
        return Err(ApiError::Rejected(
            "the session has no Linear issue to comment on".into(),
        ));
    };
    let body = content["body"].as_str().unwrap_or_default();
    api::create_comment(urls, token, issue, &row.id, body).await
}

// WHY: a comment is sent only in place of a rejected activity, so its delivery does not show that
// activities are accepted again.
async fn mark_sent(
    db: &LocalDb,
    target: &Target,
    sign_in: &SignIn,
    row: &OutboundRow,
) -> Result<(), String> {
    db.write(|conn| {
        let (target, sign_in, row) = (target.clone(), sign_in.clone(), row.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE linear_outbound SET state = 'sent', attempts = attempts + 1,
                        last_error = NULL, next_attempt_at = NULL, sent_at = ?2 WHERE id = ?1",
                params![row.id.as_str(), now()],
            )
            .await?;
            if row.kind != "comment" {
                store::set_send_error_conn(conn, &target.project_id, &sign_in, None).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn postpone(db: &LocalDb, row: &OutboundRow, error: &str) -> Result<(), String> {
    let backoff = (RETRY_BASE_SECS << row.attempts.clamp(0, 10)).min(RETRY_CAP_SECS);
    db.execute(
        "UPDATE linear_outbound SET attempts = attempts + 1, last_error = ?2, next_attempt_at = ?3
          WHERE id = ?1",
        params![row.id.as_str(), error, now() + backoff],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

fn comment_body(content: &Value) -> String {
    let field = |name: &str| content[name].as_str().unwrap_or_default();
    match content["type"].as_str() {
        Some("action") => format!(
            "{}: {} {}",
            field("action"),
            field("parameter"),
            field("result")
        )
        .trim_end()
        .to_string(),
        _ => field("body").to_string(),
    }
}

// WHY: only a rejection falls back to a comment. Out of retries, the activity may still have
// landed, and a comment would then say the same thing twice.
async fn give_up(
    db: &LocalDb,
    target: &Target,
    sign_in: &SignIn,
    row: &OutboundRow,
    error: &str,
    outcome: Outcome,
) -> Result<(), String> {
    log::warn!("Linear {} {} was given up on: {error}", row.kind, row.id);
    let content: Value = serde_json::from_str(&row.content_json).unwrap_or(Value::Null);
    let fallback = (outcome == Outcome::Rejected
        && row.major
        && !row.ephemeral
        && row.kind == "activity"
        && target.linear_issue_id.is_some())
    .then(|| serde_json::json!({ "body": comment_body(&content) }).to_string());
    db.write(|conn| {
        let (target, sign_in, row) = (target.clone(), sign_in.clone(), row.clone());
        let (error, fallback) = (error.to_string(), fallback.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE linear_outbound SET state = 'failed', attempts = attempts + 1,
                        last_error = ?2, next_attempt_at = NULL WHERE id = ?1",
                params![row.id.as_str(), error.as_str()],
            )
            .await?;
            store::set_send_error_conn(conn, &target.project_id, &sign_in, Some(&error)).await?;
            let Some(body) = fallback else {
                return Ok(());
            };
            if store::admits_conn(conn, &target.session_id, row.progress).await? {
                conn.execute(
                    "INSERT INTO linear_outbound
                         (id, project_id, session_id, dedupe_key, kind, content_json, progress, created_at)
                     VALUES (?1, ?2, ?3, ?4, 'comment', ?5, ?6, ?7)
                     ON CONFLICT(session_id, dedupe_key) DO NOTHING",
                    params![
                        uuid::Uuid::new_v4().to_string(),
                        target.project_id.as_str(),
                        target.session_id.as_str(),
                        format!("comment:{}", row.id),
                        body.as_str(),
                        i64::from(row.progress),
                        now()
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}
