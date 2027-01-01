use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum SideChannelOrigin {
    #[default]
    UserChild,
    IssueComment {
        source: String,
    },
    IssueMessage {
        source: String,
    },
    RunBatch {
        request_id: String,
    },
    InferenceVerification {
        verification: String,
    },
    DurableWait {
        wait_id: String,
    },
    WriteOutcome {
        write: String,
    },
    RefusedResult {
        wait_id: String,
    },
}

pub(crate) const OWED_RESULT_SOURCE_KINDS: [&str; 4] = [
    crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
    crate::orchestrator::wakes::SOURCE_KIND_INFERENCE_VERIFICATION,
    crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,
    crate::orchestrator::wakes::SOURCE_KIND_WRITE_OUTCOME,
];

// WHY: Use the settlement connection so a settled result cannot lose its queued notice.
pub async fn queue_owed_notice(
    c: &cairn_db::storage::TrackedConnection,
    notice_id: &str,
    job_id: &str,
    source_kind: &str,
    source_ref: &str,
    content: &str,
    now_secs: i64,
) -> cairn_core_base::storage::DbResult<()> {
    queue_owed_notice_with_result(
        c,
        notice_id,
        job_id,
        source_kind,
        source_ref,
        content,
        now_secs,
        None,
    )
    .await
}

pub async fn canonical_notice_uri(
    c: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    uri: Option<&str>,
) -> cairn_core_base::storage::DbResult<Option<String>> {
    let Some(uri) = uri.filter(|uri| !uri.is_empty()) else {
        return Ok(None);
    };
    let uri = if let Some(path) = uri.strip_prefix("cairn:~/") {
        let home = cairn_core_base::jobs::queries::home_uri_for_job_conn(c, job_id).await?;
        home.map(|home| format!("{}/{path}", home.trim_end_matches('/')))
    } else {
        Some(uri.to_owned())
    };
    Ok(uri.map(|uri| cairn_uri::canonicalize_uri_identity(&uri)))
}

#[allow(clippy::too_many_arguments)]
pub async fn queue_owed_notice_with_result(
    c: &cairn_db::storage::TrackedConnection,
    notice_id: &str,
    job_id: &str,
    source_kind: &str,
    source_ref: &str,
    content: &str,
    now_secs: i64,
    result: Option<&crate::orchestrator::wakes::LateToolResult>,
) -> cairn_core_base::storage::DbResult<()> {
    let metadata = result
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| cairn_db::storage::DbError::internal(error.to_string()))?;
    c.execute(
        "INSERT OR IGNORE INTO suppressed_wakes (id, subscription_id, job_id, source_kind, source_ref, fact_kind, occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at, late_tool_result_json) VALUES (?1, NULL, ?2, ?3, ?4, ?5, 1, ?8, ?6, ?7, ?7, NULL, ?9)",
        params![
            notice_id,
            job_id,
            source_kind,
            source_ref,
            crate::orchestrator::wakes::FACT_KIND_MESSAGE,
            content,
            now_secs,
            result.and_then(|result| result.detail_uri.as_deref()),
            metadata
        ],
    )
    .await?;
    Ok(())
}

impl SideChannelOrigin {
    pub(crate) fn is_owed_result(&self) -> bool {
        OWED_RESULT_SOURCE_KINDS.contains(&self.channel_type_of())
    }

    fn channel_type_of(&self) -> &'static str {
        match self {
            Self::UserChild => "child_side_channel",
            Self::IssueComment { .. } => "issue_comment",
            Self::IssueMessage { .. } => "issue_message",
            Self::RunBatch { .. } => crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
            Self::InferenceVerification { .. } => {
                crate::orchestrator::wakes::SOURCE_KIND_INFERENCE_VERIFICATION
            }
            Self::DurableWait { .. } => crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,
            Self::WriteOutcome { .. } => crate::orchestrator::wakes::SOURCE_KIND_WRITE_OUTCOME,
            Self::RefusedResult { .. } => crate::orchestrator::wakes::SOURCE_KIND_REFUSED_RESULT,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideChannelNotice {
    pub id: String,
    #[doc(hidden)]
    pub parent_job_id: String,
    #[doc(hidden)]
    pub child_uri: String,
    #[doc(hidden)]
    pub content: String,
    #[serde(default)]
    #[doc(hidden)]
    pub origin: SideChannelOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub late_tool_result: Option<crate::orchestrator::wakes::LateToolResult>,
    #[doc(hidden)]
    pub created_at: i64,
    #[doc(hidden)]
    pub delivered_at: Option<i64>,
    #[serde(skip)]
    #[doc(hidden)]
    pub replay_pending: bool,
}

impl SideChannelNotice {
    #[doc(hidden)]
    pub fn render(&self) -> String {
        match &self.origin {
            SideChannelOrigin::UserChild => format!(
                "[Side-channel] the user messaged your child {}:\n{}",
                self.child_uri, self.content
            ),
            SideChannelOrigin::IssueComment { source } => {
                let who = if source == "user" {
                    "the user"
                } else {
                    "an agent"
                };
                format!(
                    "[Side-channel] {who} commented on this issue {}:\n{}",
                    self.child_uri, self.content
                )
            }
            SideChannelOrigin::IssueMessage { source } => {
                let who = match source.as_str() {
                    crate::messages::render::UNVERIFIED_LOCAL_SENDER => {
                        "an unverified local process (not the operator or an agent)".to_string()
                    }
                    client if client.starts_with("cairn://models/clients/") => format!(
                        "the outside agent enrolled as {client} (not the operator or a Cairn agent)"
                    ),
                    "user" => "the user".to_string(),
                    _ => "an agent".to_string(),
                };
                format!(
                    "[Side-channel] {who} posted a message on this issue {}:\n{}",
                    self.child_uri, self.content
                )
            }
            SideChannelOrigin::RunBatch { .. }
            | SideChannelOrigin::InferenceVerification { .. }
            | SideChannelOrigin::DurableWait { .. }
            | SideChannelOrigin::WriteOutcome { .. }
            | SideChannelOrigin::RefusedResult { .. } => self.content.clone(),
        }
    }

    #[doc(hidden)]
    pub fn channel_type(&self) -> &'static str {
        self.origin.channel_type_of()
    }
}

pub async fn pending_owed_result_count(db: &LocalDb, job_id: &str) -> usize {
    peek_pending_side_channel_for_job_async(db, job_id)
        .await
        .map(|notices| {
            notices
                .iter()
                .filter(|notice| notice.origin.is_owed_result())
                .count()
        })
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IssueSideChannelKind {
    Comment,
    Message,
}

impl IssueSideChannelKind {
    fn origin(self, source: String) -> SideChannelOrigin {
        match self {
            Self::Comment => SideChannelOrigin::IssueComment { source },
            Self::Message => SideChannelOrigin::IssueMessage { source },
        }
    }

    async fn record(
        self,
        db: &LocalDb,
        job_id: &str,
        issue_uri: &str,
        rendered: &str,
        stable_id: Option<&str>,
    ) -> Result<(), String> {
        match self {
            Self::Comment => {
                crate::orchestrator::wakes::record_live_comment_side_channel_message_with_key(
                    db, job_id, issue_uri, rendered, stable_id,
                )
                .await?;
            }
            Self::Message => {
                crate::orchestrator::wakes::record_live_issue_message_side_channel_message(
                    db, job_id, issue_uri, rendered,
                )
                .await?;
            }
        }
        Ok(())
    }
}

fn parse_issue_notice_content(
    rendered: String,
    child_uri: &str,
    user_prefix: &str,
    agent_prefix: &str,
) -> (String, String) {
    let user_prefix = format!("[Side-channel] the user {user_prefix} {child_uri}:\n");
    let agent_prefix = format!("[Side-channel] an agent {agent_prefix} {child_uri}:\n");
    if let Some(content) = rendered.strip_prefix(&user_prefix) {
        ("user".to_string(), content.to_string())
    } else if let Some(content) = rendered.strip_prefix(&agent_prefix) {
        ("agent".to_string(), content.to_string())
    } else {
        ("agent".to_string(), rendered)
    }
}

#[doc(hidden)]
pub fn notice_from_wake(wake: crate::orchestrator::wakes::SuppressedWake) -> SideChannelNotice {
    let rendered = wake.content.unwrap_or_default();
    let source_ref = wake.source_ref.clone();
    let child_uri = wake
        .latest_detail_uri
        .or(wake.source_ref)
        .unwrap_or_else(|| "unknown child".to_string());
    let (origin, content) = if wake.source_kind == crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH
    {
        let request_id = source_ref.unwrap_or_default();
        (SideChannelOrigin::RunBatch { request_id }, rendered)
    } else if wake.source_kind == crate::orchestrator::wakes::SOURCE_KIND_INFERENCE_VERIFICATION {
        let verification = source_ref.unwrap_or_default();
        (
            SideChannelOrigin::InferenceVerification { verification },
            rendered,
        )
    } else if wake.source_kind == crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT {
        let wait_id = source_ref.unwrap_or_default();
        (SideChannelOrigin::DurableWait { wait_id }, rendered)
    } else if wake.source_kind == crate::orchestrator::wakes::SOURCE_KIND_WRITE_OUTCOME {
        let write = source_ref.unwrap_or_default();
        (SideChannelOrigin::WriteOutcome { write }, rendered)
    } else if wake.source_kind == crate::orchestrator::wakes::SOURCE_KIND_REFUSED_RESULT {
        let wait_id = source_ref.unwrap_or_default();
        (SideChannelOrigin::RefusedResult { wait_id }, rendered)
    } else if wake.source_kind == "issue_comment" {
        let (source, content) = parse_issue_notice_content(
            rendered,
            &child_uri,
            "commented on this issue",
            "commented on this issue",
        );
        (SideChannelOrigin::IssueComment { source }, content)
    } else if wake.source_kind == "issue_message" {
        let (source, content) = parse_issue_notice_content(
            rendered,
            &child_uri,
            "posted a message on this issue",
            "posted a message on this issue",
        );
        (SideChannelOrigin::IssueMessage { source }, content)
    } else {
        let prefix = format!("[Side-channel] the user messaged your child {child_uri}:\n");
        (
            SideChannelOrigin::UserChild,
            rendered
                .strip_prefix(&prefix)
                .unwrap_or(&rendered)
                .to_string(),
        )
    };
    SideChannelNotice {
        id: wake.id,
        parent_job_id: wake.job_id,
        child_uri,
        content,
        origin,
        late_tool_result: wake.late_tool_result,
        created_at: wake.created_at,
        delivered_at: wake.delivered_at,
        replay_pending: wake.replay_pending,
    }
}

pub async fn record_issue_comment_side_channel_async(
    orch: &Orchestrator,
    issue_id: &str,
    source: &str,
    content: &str,
    exclude_job_id: Option<&str>,
) -> Result<usize, String> {
    record_issue_comment_side_channel_for_intent_async(
        orch,
        issue_id,
        source,
        content,
        exclude_job_id,
        None,
    )
    .await
}

pub(crate) async fn record_issue_comment_side_channel_for_intent_async(
    orch: &Orchestrator,
    issue_id: &str,
    source: &str,
    content: &str,
    exclude_job_id: Option<&str>,
    intent_id: Option<&str>,
) -> Result<usize, String> {
    record_issue_side_channel_async(
        orch,
        issue_id,
        source,
        content,
        exclude_job_id.as_slice(),
        IssueSideChannelKind::Comment,
        intent_id,
    )
    .await
}

async fn record_issue_side_channel_async(
    orch: &Orchestrator,
    issue_id: &str,
    source: &str,
    content: &str,
    exclude_job_ids: &[&str],
    kind: IssueSideChannelKind,
    intent_id: Option<&str>,
) -> Result<usize, String> {
    // WHY: Both the recipient scan and the notice ledger belong to the issue's replica.
    let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
        .await
        .map_err(|error| error.to_string())?;

    let Some(issue_uri) = issue_uri_for_issue_id(&db, issue_id).await? else {
        return Ok(0);
    };

    let job_ids = cairn_core_base::jobs::queries::active_agent_job_ids_for_issue(&db, issue_id)
        .await
        .map_err(|error| error.to_string())?;

    let normalized_source = if source == "user" { "user" } else { "agent" };
    let mut delivered = 0usize;
    for job_id in job_ids {
        if exclude_job_ids.contains(&job_id.as_str()) {
            continue;
        }
        let notice = SideChannelNotice {
            id: String::new(),
            parent_job_id: job_id.clone(),
            child_uri: issue_uri.clone(),
            content: content.to_string(),
            origin: kind.origin(normalized_source.to_string()),
            late_tool_result: None,
            replay_pending: false,
            created_at: 0,
            delivered_at: None,
        };
        let stable_id = intent_id.map(|id| format!("remote-intent-wake:{id}:{job_id}"));
        kind.record(
            &db,
            &job_id,
            &issue_uri,
            &notice.render(),
            stable_id.as_deref(),
        )
        .await?;
        delivered += 1;
    }

    if delivered > 0 {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "suppressed_wakes", "action": "insert"}),
        );
    }
    Ok(delivered)
}

async fn record_issue_message_side_channel_async(
    orch: &Orchestrator,
    issue_id: &str,
    source: &str,
    content: &str,
    exclude_job_ids: &[&str],
) -> Result<usize, String> {
    record_issue_side_channel_async(
        orch,
        issue_id,
        source,
        content,
        exclude_job_ids,
        IssueSideChannelKind::Message,
        None,
    )
    .await
}

pub(crate) async fn record_issue_message_side_channel_by_issue_number(
    orch: &Orchestrator,
    project_key: &str,
    issue_number: i32,
    source: &str,
    content: &str,
    exclude_job_ids: &[&str],
) -> Result<usize, String> {
    let Some(issue_id) = issue_id_for_key_number(&orch.db.local, project_key, issue_number).await?
    else {
        return Ok(0);
    };
    record_issue_message_side_channel_async(orch, &issue_id, source, content, exclude_job_ids).await
}

pub async fn peek_pending_side_channel_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<SideChannelNotice>, String> {
    crate::orchestrator::wakes::peek_pending_live_side_channel_for_job(db, job_id)
        .await
        .map(|rows| rows.into_iter().map(notice_from_wake).collect())
}

pub(crate) fn claim_pending_side_channel_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<SideChannelNotice>, String> {
    let job_id = job_id.to_string();
    run_db_blocking(
        move || async move { claim_pending_side_channel_for_job_async(db, &job_id).await },
    )
}

pub async fn claim_pending_side_channel_for_job_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<SideChannelNotice>, String> {
    crate::orchestrator::wakes::claim_pending_live_side_channel_for_job_async(db, job_id)
        .await
        .map(|rows| rows.into_iter().map(notice_from_wake).collect())
}

pub(crate) async fn claim_pending_side_channel_by_id_async(
    db: &LocalDb,
    notice: &SideChannelNotice,
) -> Result<bool, String> {
    crate::orchestrator::wakes::claim_pending_live_side_channel_by_id_async(
        db,
        &notice.parent_job_id,
        &notice.id,
    )
    .await
}

pub(crate) async fn stamp_delivered_by_id_async(db: &LocalDb, id: &str) -> Result<(), String> {
    let id = id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE suppressed_wakes
                 SET delivered_at = ?1, updated_at = ?1
                 WHERE id = ?2 AND delivered_at IS NULL
                   AND subscription_id IS NULL AND content IS NOT NULL
                   AND fact_kind = 'message'",
                params![now, id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map(|_| ())
    .map_err(|error| format!("Failed to dismiss pending side-channel wake message: {error}"))
}

pub(crate) use cairn_core_base::jobs::queries::job_id_for_run;

async fn issue_uri_for_issue_id(db: &LocalDb, issue_id: &str) -> Result<Option<String>, String> {
    let issue_id = issue_id.to_string();
    let resolved: Option<(String, i32)> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT p.key, i.number
                         FROM issues i
                         JOIN projects p ON i.project_id = p.id
                         WHERE i.id = ?1
                         LIMIT 1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok((row.text(0)?, row.i64(1)? as i32)))
                    .transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(resolved.map(|(project_key, number)| cairn_uri::build_issue_uri(&project_key, number)))
}

async fn issue_id_for_key_number(
    db: &LocalDb,
    project_key: &str,
    issue_number: i32,
) -> Result<Option<String>, String> {
    let project_key = cairn_uri::canonical_project(project_key);
    db.read(|conn| {
        let project_key = project_key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT i.id
                     FROM issues i
                     JOIN projects p ON i.project_id = p.id
                     WHERE p.key = ?1 AND i.number = ?2
                     LIMIT 1",
                    params![project_key.as_str(), issue_number],
                )
                .await?;
            cairn_core_base::storage::next_text(&mut rows, 0).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn record_issue_message_side_channel_async(
        orch: &Orchestrator,
        issue_id: &str,
        source: &str,
        content: &str,
        exclude_job_ids: &[&str],
    ) -> Result<usize, String> {
        super::record_issue_message_side_channel_async(
            orch,
            issue_id,
            source,
            content,
            exclude_job_ids,
        )
        .await
    }

    pub async fn stamp_delivered_by_id_async(db: &LocalDb, id: &str) -> Result<(), String> {
        super::stamp_delivered_by_id_async(db, id).await
    }
}
