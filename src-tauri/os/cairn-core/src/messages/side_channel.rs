//! Durable, non-waking notices from user messages to child issue agents.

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
    /// Cairn reporting a `run` batch that outlived its call. The content is
    /// Cairn's own sentence, rendered as it stands: nobody sent it.
    RunBatch {
        request_id: String,
    },
    /// Cairn reporting how a verification of a profile generation's draft
    /// ended, to that generation's agent. Cairn's own account, rendered as it
    /// stands: nobody sent it.
    InferenceVerification {
        verification: String,
    },
    /// Cairn handing the job the result of a suspended call whose turn had
    /// already ended when it resolved. Cairn's own sentence, rendered as it
    /// stands: nobody sent it.
    DurableWait {
        wait_id: String,
    },
    /// Cairn reporting how a `write` that outlived its answer finished.
    /// Cairn's own account, rendered as it stands: nobody sent it.
    WriteOutcome {
        write: String,
    },
}

/// The `suppressed_wakes.source_kind`s whose notice is a result Cairn owes the
/// job. The one list both [`SideChannelOrigin::is_owed_result`] and the SQL
/// readers that ask the same question in a query are built from.
pub(crate) const OWED_RESULT_SOURCE_KINDS: [&str; 4] = [
    crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
    crate::orchestrator::wakes::SOURCE_KIND_INFERENCE_VERIFICATION,
    crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,
    crate::orchestrator::wakes::SOURCE_KIND_WRITE_OUTCOME,
];

/// Queue a result Cairn owes `job_id` as one notice row, on the connection
/// that settles it. `notice_id` is deterministic for the result, so queuing
/// it again (a repeated settlement, a drain, a restart) inserts nothing, and
/// the row's `delivered_at`, stamped with its carrying event, is the receipt
/// that makes delivery once-only at the sink.
pub async fn queue_owed_notice(
    c: &cairn_db::storage::TrackedConnection,
    notice_id: &str,
    job_id: &str,
    source_kind: &str,
    source_ref: &str,
    content: &str,
    now_secs: i64,
) -> cairn_core_base::storage::DbResult<()> {
    c.execute(
        "INSERT OR IGNORE INTO suppressed_wakes (id, subscription_id, job_id, source_kind, source_ref, fact_kind, occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at) VALUES (?1, NULL, ?2, ?3, ?4, ?5, 1, NULL, ?6, ?7, ?7, NULL)",
        params![
            notice_id,
            job_id,
            source_kind,
            source_ref,
            crate::orchestrator::wakes::FACT_KIND_MESSAGE,
            content,
            now_secs
        ],
    )
    .await?;
    Ok(())
}

impl SideChannelOrigin {
    /// A result Cairn owes the job, which is reason enough to resume an idle
    /// one: nothing else will carry it.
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
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SideChannelNotice {
    pub id: String,
    pub(crate) parent_job_id: String,
    pub(crate) child_uri: String,
    pub(crate) content: String,
    #[serde(default)]
    pub(crate) origin: SideChannelOrigin,
    pub(crate) created_at: i64,
    pub(crate) delivered_at: Option<i64>,
}

impl SideChannelNotice {
    pub(crate) fn render(&self) -> String {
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
            | SideChannelOrigin::WriteOutcome { .. } => self.content.clone(),
        }
    }

    pub(crate) fn channel_type(&self) -> &'static str {
        self.origin.channel_type_of()
    }
}

/// How many results Cairn owes the job are still waiting for it (a detached
/// run batch's, a draft verification's), which is reason enough to resume an
/// idle one.
pub(crate) async fn pending_owed_result_count(db: &LocalDb, job_id: &str) -> usize {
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

fn notice_from_wake(wake: crate::orchestrator::wakes::SuppressedWake) -> SideChannelNotice {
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
        created_at: wake.created_at,
        delivered_at: wake.delivered_at,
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
    // A team issue's rows — the issue/project URI lookup, the active-agent job
    // scan, and the suppressed-wake ledger this writes — live wholly in its
    // replica, so resolve the issue's owning database once and use it throughout.
    // For a local issue this is a strict no-op (the private DB); routing through
    // `db.local` here would silently return `Ok(0)` for a team issue and skip
    // notifying its live agents. Fail-closed: an unopened team replica errors
    // rather than mis-recording against private (the caller logs and continues).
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

/// Leave a notice of an issue message for each of the issue's running agents
/// but `exclude_job_ids` (its sender, and the agent it was delivered to
/// directly), and return how many were left.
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

/// Claim one notice a tool boundary peeked, if it is still pending. `false`
/// when another claim took it first.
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

pub(crate) async fn job_id_for_run(db: &LocalDb, run_id: &str) -> Option<String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                    params![run_id.as_str()],
                )
                .await?;
            cairn_core_base::storage::next_opt_text(&mut rows, 0).await
        })
    })
    .await
    .ok()
    .flatten()
}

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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use tempfile::tempdir;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("side-channel.db").await
    }

    fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let temp = tempdir().unwrap();
        let config_dir = temp.keep();
        let index_path = config_dir.join("search-index.db");
        let db_state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
        ));
        let services = Arc::new(TestServicesBuilder::new().build());
        Orchestrator::builder(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn seed_parent_job(db: &LocalDb, job_id: &str) {
        let job_id = job_id.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES(?1,'p','i','complete','s',1,1)", params![job_id.as_str()]).await?;
                Ok(())
            })
        }).await.unwrap();
    }

    async fn seed_issue_job_run(db: &LocalDb, job_id: &str, run_id: &str, run_status: &str) {
        let job_id = job_id.to_string();
        let run_id = run_id.to_string();
        let run_status = run_status.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            let run_status = run_status.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj-1', 'default', 'Project', 'proj', '/tmp/repo', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-1', 'proj-1', 42, 'Issue', 'active', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at) VALUES (?1, 'exec-1', 'builder', 'issue-1', 'proj-1', ?1, ?1, 'running', 1, 1)", params![job_id.as_str()]).await?;
                conn.execute("INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES (?1, 'proj-1', 'issue-1', ?2, ?3, 1, 1)", params![run_id.as_str(), job_id.as_str(), run_status.as_str()]).await?;
                Ok(())
            })
        }).await.unwrap();
    }

    // Seed a pending UserChild message-bearing side-channel row directly and
    // return the equivalent notice. The production user→child recorder moved to
    // the attention ledger (CAIRN-1647); this exercises the generic claim/peek
    // machinery, still used by the issue comment / issue-message side channels.
    async fn insert_notice_for_test(
        db: &LocalDb,
        parent_job_id: &str,
        child_uri: &str,
        content: &str,
    ) -> SideChannelNotice {
        insert_notice_at_for_test(
            db,
            parent_job_id,
            child_uri,
            content,
            chrono::Utc::now().timestamp(),
        )
        .await
    }

    async fn insert_notice_at_for_test(
        db: &LocalDb,
        parent_job_id: &str,
        child_uri: &str,
        content: &str,
        created_at: i64,
    ) -> SideChannelNotice {
        seed_parent_job(db, parent_job_id).await;
        let rendered =
            format!("[Side-channel] the user messaged your child {child_uri}:\n{content}");
        let id = uuid::Uuid::new_v4().to_string();
        {
            let id = id.clone();
            let parent = parent_job_id.to_string();
            let child = child_uri.to_string();
            let rendered = rendered.clone();
            db.write(move |conn| {
                let id = id.clone();
                let parent = parent.clone();
                let child = child.clone();
                let rendered = rendered.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO suppressed_wakes
                           (id, subscription_id, job_id, source_kind, source_ref, fact_kind,
                            occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at)
                         VALUES (?1, NULL, ?2, 'issue', ?3, 'message', 1, ?3, ?4, ?5, ?5, NULL)",
                        params![id.as_str(), parent.as_str(), child.as_str(), rendered.as_str(), created_at],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
        let wake = crate::orchestrator::wakes::SuppressedWake {
            id,
            subscription_id: None,
            job_id: parent_job_id.to_string(),
            source_kind: "issue".to_string(),
            source_ref: Some(child_uri.to_string()),
            fact_kind: Some("message".to_string()),
            occurrences: 1,
            latest_detail_uri: Some(child_uri.to_string()),
            content: Some(rendered),
            created_at,
            updated_at: created_at,
            delivered_at: None,
        };
        notice_from_wake(wake)
    }

    async fn delivered_at_for_test(db: &LocalDb, id: &str) -> Option<i64> {
        let id = id.to_string();
        db.read(|conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT delivered_at FROM suppressed_wakes WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                Ok(rows
                    .next()
                    .await?
                    .expect("seeded notice should exist")
                    .get::<Option<i64>>(0)?)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn active_agent_job_ids_for_issue_returns_live_and_starting_deduped() {
        let db = migrated_db().await;
        seed_issue_job_run(&db, "job-live", "run-live", "live").await;
        seed_issue_job_run(&db, "job-starting", "run-starting", "starting").await;
        seed_issue_job_run(&db, "job-complete", "run-complete", "complete").await;
        seed_issue_job_run(&db, "job-live", "run-live-2", "live").await;

        let job_ids =
            cairn_core_base::jobs::queries::active_agent_job_ids_for_issue(&db, "issue-1")
                .await
                .unwrap();
        assert_eq!(
            job_ids,
            vec!["job-live".to_string(), "job-starting".to_string()]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn record_issue_comment_side_channel_delivers_to_active_jobs() {
        let db = migrated_db().await;
        seed_issue_job_run(&db, "job-a", "run-a", "live").await;
        seed_issue_job_run(&db, "job-b", "run-b", "starting").await;
        let orch = test_orchestrator(db);

        let delivered = record_issue_comment_side_channel_async(
            &orch,
            "issue-1",
            "user",
            "please consider this",
            None,
        )
        .await
        .unwrap();
        assert_eq!(delivered, 2);

        for job_id in ["job-a", "job-b"] {
            let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, job_id)
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            assert_eq!(
                claimed[0].render(),
                "[Side-channel] the user commented on this issue cairn://p/proj/42:\nplease consider this"
            );
            assert_eq!(claimed[0].channel_type(), "issue_comment");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn record_issue_message_side_channel_delivers_and_excludes_author() {
        let db = migrated_db().await;
        seed_issue_job_run(&db, "job-a", "run-a", "live").await;
        seed_issue_job_run(&db, "job-b", "run-b", "live").await;
        let orch = test_orchestrator(db);

        let delivered = record_issue_message_side_channel_async(
            &orch,
            "issue-1",
            "agent",
            "message for siblings",
            &["job-a"],
        )
        .await
        .unwrap();
        assert_eq!(delivered, 1);

        assert!(
            claim_pending_side_channel_for_job_async(&orch.db.local, "job-a")
                .await
                .unwrap()
                .is_empty()
        );
        let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, "job-b")
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(
            claimed[0].render(),
            "[Side-channel] an agent posted a message on this issue cairn://p/proj/42:\nmessage for siblings"
        );
        assert_eq!(claimed[0].channel_type(), "issue_message");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn issue_message_notice_round_trips_origin_and_bare_content() {
        let db = migrated_db().await;
        seed_parent_job(&db, "job-a").await;
        let issue_uri = "cairn://p/proj/42";
        let rendered = "[Side-channel] the user posted a message on this issue cairn://p/proj/42:\nmessage body";
        let wake = crate::orchestrator::wakes::record_live_issue_message_side_channel_message(
            &db, "job-a", issue_uri, rendered,
        )
        .await
        .unwrap();

        let notice = notice_from_wake(wake);
        assert_eq!(
            notice.origin,
            SideChannelOrigin::IssueMessage {
                source: "user".to_string()
            }
        );
        assert_eq!(notice.content, "message body");
        assert_eq!(notice.render(), rendered);
        assert_eq!(notice.channel_type(), "issue_message");
    }

    /// A draft verification's result reaches its generation's agent as Cairn's
    /// own account, rendered verbatim and never as anyone's message; it is
    /// queued once however often settlement repeats, and it is a result the
    /// job is owed, which wakes it when idle.
    #[tokio::test(flavor = "current_thread")]
    async fn a_verification_result_is_queued_once_as_cairns_own_and_is_owed() {
        let db = migrated_db().await;
        seed_parent_job(&db, "job-a").await;
        let content =
            "Cairn: verification v1 of draft profile d on pool box failed: out of memory.";
        use crate::orchestrator::inference_generate::settlement::queue;
        assert!(queue(&db, "job-a", "v1", content).await.unwrap());
        assert!(
            queue(&db, "job-a", "v1", content).await.unwrap(),
            "a repeat finds it still owed"
        );
        assert_eq!(pending_owed_result_count(&db, "job-a").await, 1);
        let notice = peek_pending_side_channel_for_job_async(&db, "job-a")
            .await
            .unwrap()
            .remove(0);
        assert_eq!(
            notice.origin,
            SideChannelOrigin::InferenceVerification {
                verification: "v1".into()
            }
        );
        assert_eq!(notice.render(), content);
        assert_eq!(notice.channel_type(), "inference_verification");
        let claimed = claim_pending_side_channel_for_job_async(&db, "job-a")
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(
            !queue(&db, "job-a", "v1", content).await.unwrap(),
            "once delivered, a replay neither queues it again nor owes a wake"
        );
        assert_eq!(pending_owed_result_count(&db, "job-a").await, 0);
    }

    /// A detached batch's result reaches its job as Cairn's own sentence,
    /// rendered verbatim: no side-channel prefix and no author, because nobody
    /// sent it (cairn/6098, cairn/3162).
    #[tokio::test(flavor = "current_thread")]
    async fn run_batch_notice_round_trips_as_cairns_own_sentence() {
        let db = migrated_db().await;
        seed_parent_job(&db, "job-a").await;
        let sentence = "Your run batch 'cargo test' (cairn:~/batches/req-1) finished: succeeded, committed nothing.";
        let db_ref = &db;
        let queue = move || {
            db_ref.write(move |c| {
                Box::pin(async move {
                    crate::runs::batches::detached::queue_notice(
                        c,
                        "job-a",
                        "req-1",
                        sentence,
                        chrono::Utc::now().timestamp(),
                    )
                    .await
                })
            })
        };
        queue().await.unwrap();
        let notice = peek_pending_side_channel_for_job_async(&db, "job-a")
            .await
            .unwrap()
            .remove(0);
        assert_eq!(
            notice.origin,
            SideChannelOrigin::RunBatch {
                request_id: "req-1".into()
            }
        );
        assert_eq!(notice.render(), sentence);
        assert_eq!(notice.channel_type(), "run_batch");

        // Reported twice, queued once.
        queue().await.unwrap();
        assert_eq!(pending_owed_result_count(&db, "job-a").await, 1);
        let claimed = claim_pending_side_channel_for_job_async(&db, "job-a")
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].render(), sentence);
        assert_eq!(pending_owed_result_count(&db, "job-a").await, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn record_issue_comment_side_channel_no_active_jobs_is_noop() {
        let db = migrated_db().await;
        seed_issue_job_run(&db, "job-done", "run-done", "complete").await;
        let orch = test_orchestrator(db);

        let delivered = record_issue_comment_side_channel_async(
            &orch,
            "issue-1",
            "user",
            "no one is running",
            None,
        )
        .await
        .unwrap();
        assert_eq!(delivered, 0);
        let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, "job-done")
            .await
            .unwrap();
        assert!(claimed.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn record_issue_comment_side_channel_excludes_authoring_job() {
        let db = migrated_db().await;
        seed_issue_job_run(&db, "job-a", "run-a", "live").await;
        seed_issue_job_run(&db, "job-b", "run-b", "live").await;
        seed_issue_job_run(&db, "job-c", "run-c", "live").await;
        let orch = test_orchestrator(db);

        let delivered = record_issue_comment_side_channel_async(
            &orch,
            "issue-1",
            "agent",
            "sibling update",
            Some("job-b"),
        )
        .await
        .unwrap();
        assert_eq!(delivered, 2);

        assert_eq!(
            claim_pending_side_channel_for_job_async(&orch.db.local, "job-b")
                .await
                .unwrap()
                .len(),
            0
        );
        for job_id in ["job-a", "job-c"] {
            let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, job_id)
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            assert_eq!(
                claimed[0].render(),
                "[Side-channel] an agent commented on this issue cairn://p/proj/42:\nsibling update"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn issue_comment_notice_round_trips_origin_and_bare_content() {
        let db = migrated_db().await;
        seed_parent_job(&db, "job-a").await;
        let issue_uri = "cairn://p/proj/42";
        let rendered =
            "[Side-channel] the user commented on this issue cairn://p/proj/42:\ncomment body";
        let wake = crate::orchestrator::wakes::record_live_comment_side_channel_message(
            &db, "job-a", issue_uri, rendered,
        )
        .await
        .unwrap();

        let notice = notice_from_wake(wake);
        assert_eq!(
            notice.origin,
            SideChannelOrigin::IssueComment {
                source: "user".to_string()
            }
        );
        assert_eq!(notice.content, "comment body");
        assert_eq!(notice.render(), rendered);
        assert_eq!(notice.channel_type(), "issue_comment");

        let child =
            insert_notice_for_test(&db, "job-child", "cairn://p/proj/42/1/child", "child body")
                .await;
        assert_eq!(child.origin, SideChannelOrigin::UserChild);
        assert_eq!(child.content, "child body");
        assert_eq!(child.channel_type(), "child_side_channel");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn claim_pending_side_channel_marks_delivered_and_filters_by_parent_job() {
        let db = migrated_db().await;
        let first = insert_notice_for_test(&db, "parent-a", "cairn://p/p/1/1/child", "one").await;
        let second = insert_notice_for_test(&db, "parent-a", "cairn://p/p/2/1/child", "two").await;
        insert_notice_for_test(&db, "parent-b", "cairn://p/p/3/1/child", "three").await;

        let claimed = claim_pending_side_channel_for_job_async(&db, "parent-a")
            .await
            .unwrap();
        assert_eq!(claimed.len(), 2);
        assert!(claimed.iter().all(|notice| notice.delivered_at.is_some()));
        let ids: std::collections::HashSet<&str> =
            claimed.iter().map(|notice| notice.id.as_str()).collect();
        assert!(ids.contains(first.id.as_str()));
        assert!(ids.contains(second.id.as_str()));

        let again = claim_pending_side_channel_for_job_async(&db, "parent-a")
            .await
            .unwrap();
        assert!(again.is_empty());

        let other = claim_pending_side_channel_for_job_async(&db, "parent-b")
            .await
            .unwrap();
        assert_eq!(other.len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn peek_and_claim_agree_across_a_mixed_age_fixture() {
        let db = migrated_db().await;
        let now = chrono::Utc::now().timestamp();
        let stale = insert_notice_at_for_test(
            &db,
            "parent-a",
            "cairn://p/p/1/1/stale",
            "stale",
            now - 24 * 60 * 60 - 1,
        )
        .await;
        insert_notice_at_for_test(&db, "parent-a", "cairn://p/p/1/1/older", "older", now - 60)
            .await;
        insert_notice_at_for_test(&db, "parent-a", "cairn://p/p/1/1/newer", "newer", now - 30)
            .await;

        let peeked = peek_pending_side_channel_for_job_async(&db, "parent-a")
            .await
            .unwrap();
        let claimed = claim_pending_side_channel_for_job_async(&db, "parent-a")
            .await
            .unwrap();
        assert_eq!(
            peeked.iter().map(|notice| &notice.id).collect::<Vec<_>>(),
            claimed.iter().map(|notice| &notice.id).collect::<Vec<_>>()
        );
        assert_eq!(peeked.len(), 2);
        assert_eq!(delivered_at_for_test(&db, &stale.id).await, None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn manual_dismiss_still_stamps_one_row() {
        let db = migrated_db().await;
        let dismissed =
            insert_notice_for_test(&db, "parent-a", "cairn://p/p/1/1/first", "first").await;
        let sibling =
            insert_notice_for_test(&db, "parent-a", "cairn://p/p/1/1/second", "second").await;

        stamp_delivered_by_id_async(&db, &dismissed.id)
            .await
            .unwrap();

        assert!(delivered_at_for_test(&db, &dismissed.id).await.is_some());
        assert_eq!(delivered_at_for_test(&db, &sibling.id).await, None);
        let pending = peek_pending_side_channel_for_job_async(&db, "parent-a")
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, sibling.id);
    }
}
