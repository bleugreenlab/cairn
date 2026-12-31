use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde_json::Value;

use super::api::{self, ApiError, LinearUrls};
use super::custody::{self, TokenError};
use super::store::{self, now, InstallationKey, OutboundRow};
use crate::orchestrator::Orchestrator;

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
        let _ = tokio::time::timeout(POLL, orch.linear.outbound.notified()).await;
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
        match attempt(orch, urls, target, &row).await {
            Ok(()) => {
                mark_sent(db, &row.id).await?;
                sent = true;
            }
            Err(Failure::NoToken) => break,
            Err(Failure::Withdrawn) => {}
            Err(Failure::Later(error)) if row.attempts + 1 < MAX_ATTEMPTS => {
                postpone(db, &row, &error).await?;
                break;
            }
            Err(Failure::Later(error)) => {
                give_up(db, target, &row, &error, Outcome::Unknown).await?;
            }
            Err(Failure::Never(error)) => {
                give_up(db, target, &row, &error, Outcome::Rejected).await?;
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
    Later(String),
    Never(String),
}

impl From<TokenError> for Failure {
    fn from(error: TokenError) -> Self {
        match error {
            TokenError::NeedsSignIn(_) | TokenError::Replaced => Self::NoToken,
            TokenError::Unavailable(error) => Self::Later(error),
        }
    }
}

// WHY: getting a token can wait on the network, and a stop or a new installation may withdraw the
// row meanwhile.
async fn ensure_waiting(db: &LocalDb, row: &OutboundRow) -> Result<(), Failure> {
    match store::is_waiting(db, &row.id).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(Failure::Withdrawn),
        Err(error) => Err(Failure::Later(error)),
    }
}

async fn attempt(
    orch: &Orchestrator,
    urls: &LinearUrls,
    target: &Target,
    row: &OutboundRow,
) -> Result<(), Failure> {
    let (project_id, installation) = (&target.project_id, &target.installation);
    let mut token = custody::access_token(orch, urls, project_id, installation, None).await?;
    ensure_waiting(&orch.db.local, row).await?;
    let mut outcome = post(urls, &token, target, row).await;
    if matches!(outcome, Err(ApiError::Unauthorized(_))) {
        token = custody::access_token(orch, urls, project_id, installation, Some(&token)).await?;
        ensure_waiting(&orch.db.local, row).await?;
        outcome = post(urls, &token, target, row).await;
    }
    match outcome {
        Ok(()) => Ok(()),
        Err(ApiError::Retryable(error) | ApiError::Unauthorized(error)) => {
            Err(Failure::Later(error))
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
        return api::create_activity(urls, token, &target.session_id, &row.id, &content).await;
    }
    let Some(issue) = &target.linear_issue_id else {
        return Err(ApiError::Rejected(
            "the session has no Linear issue to comment on".into(),
        ));
    };
    let body = content["body"].as_str().unwrap_or_default();
    api::create_comment(urls, token, issue, &row.id, body).await
}

async fn mark_sent(db: &LocalDb, id: &str) -> Result<(), String> {
    db.execute(
        "UPDATE linear_outbound SET state = 'sent', attempts = attempts + 1, last_error = NULL,
                next_attempt_at = NULL, sent_at = ?2 WHERE id = ?1",
        params![id, now()],
    )
    .await
    .map(|_| ())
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
    row: &OutboundRow,
    error: &str,
    outcome: Outcome,
) -> Result<(), String> {
    log::warn!("Linear {} {} was given up on: {error}", row.kind, row.id);
    let content: Value = serde_json::from_str(&row.content_json).unwrap_or(Value::Null);
    let fallback = (outcome == Outcome::Rejected
        && row.major
        && row.kind == "activity"
        && target.linear_issue_id.is_some())
    .then(|| serde_json::json!({ "body": comment_body(&content) }).to_string());
    db.write(|conn| {
        let (target, row) = (target.clone(), row.clone());
        let (error, fallback) = (error.to_string(), fallback.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE linear_outbound SET state = 'failed', attempts = attempts + 1,
                        last_error = ?2, next_attempt_at = NULL WHERE id = ?1",
                params![row.id.as_str(), error.as_str()],
            )
            .await?;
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
