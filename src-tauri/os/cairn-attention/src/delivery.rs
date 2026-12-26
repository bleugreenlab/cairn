use cairn_db::turso::params;

use super::push::{Boundary, Wake};
use crate::events::{AttentionEvent, AttentionFact};
use crate::runtime::{AttentionRuntime, ContentRequest};
use crate::storage::{run_db_blocking, LocalDb, RowExt};

pub fn create_resolved_push(
    runtime: &AttentionRuntime,
    event: &AttentionEvent,
) -> Result<usize, String> {
    if !matches!(event.fact, AttentionFact::Resolved { .. }) {
        return Ok(0);
    }
    let runtime = runtime.clone();
    let event = event.clone();
    run_db_blocking(move || async move { create_resolved_push_async(&runtime, &event).await })
        .inspect_err(|error| log::warn!("resolved push creation failed: {error}"))
}

pub(crate) async fn create_resolved_push_async(
    runtime: &AttentionRuntime,
    event: &AttentionEvent,
) -> Result<usize, String> {
    let final_status = match &event.fact {
        AttentionFact::Resolved { final_status, .. } => final_status.clone(),
        _ => return Ok(0),
    };
    let db = runtime.host.database_for_issue(&event.issue_id).await?;
    let Some(identity) =
        resolution_key(&db, &event.issue_id, &final_status, event.updated_at).await?
    else {
        return Ok(0);
    };
    let fingerprint = format!("status:{final_status}:{identity}");
    let key = format!("resolved:{}", event.issue_uri);
    let mut audience = crate::wakes::FactAudience::new("resolved", Wake::Wake, Wake::Wake);
    audience.source = Some(crate::wakes::SourceRef::issue(&event.issue_uri));
    audience.exclude.subject_issue_jobs = true;
    let push = AudiencePush {
        fact_key: format!("{key}#{fingerprint}"),
        content: PushContent::Fixed(event.issue_uri.clone()),
        boundary: Boundary::Event,
        key,
        fingerprint: Some(fingerprint.clone()),
        guard: PushGuard::Resolution {
            issue_id: event.issue_id.clone(),
            status: final_status.to_string(),
            fingerprint,
            fallback_instant: event.updated_at,
        },
    };
    let deliveries = push_to_audience(runtime.host.clone(), &db, &audience, &push).await?;
    let mut created = 0;
    for delivery in &deliveries {
        runtime
            .host
            .mark_thread_chapter(
                &db,
                &delivery.job_id,
                &event.issue_id,
                &event.issue_uri,
                &final_status.to_string(),
            )
            .await;
        if !delivery.fresh {
            continue;
        }
        created += 1;
        if delivery.wake.wakes_idle() {
            if let Err(error) = runtime
                .host
                .nudge(&delivery.job_id, cairn_domain::DeliveryUrgency::Steer)
            {
                log::warn!("resolved push wake for {} failed: {error}", delivery.job_id);
            }
        }
    }
    if created > 0 {
        runtime.host.emit_change("attention_pushes", None);
    }
    Ok(created)
}

#[derive(Clone, Debug)]
pub enum PushContent {
    Fixed(String),
    Catchup {
        child_uri: String,
        child_job_id: String,
        tail: i64,
    },
}

#[derive(Clone, Debug)]
pub enum PushGuard {
    None,
    UnresolvedIssue(String),
    Resolution {
        issue_id: String,
        status: String,
        fingerprint: String,
        fallback_instant: i64,
    },
}

#[derive(Clone, Debug)]
pub struct AudiencePush {
    pub fact_key: String,
    pub content: PushContent,
    pub boundary: Boundary,
    pub key: String,
    pub fingerprint: Option<String>,
    pub guard: PushGuard,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushDelivery {
    pub recipient: crate::wakes::StableRecipient,
    pub job_id: String,
    pub wake: Wake,
    pub fresh: bool,
}

pub async fn push_to_audience(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    audience: &crate::wakes::FactAudience,
    push: &AudiencePush,
) -> Result<Vec<PushDelivery>, String> {
    let key = push.key.clone();
    let audience = audience.clone();
    let push = push.clone();
    db.write(move |conn| {
        let host = host.clone();
        let audience = audience.clone();
        let push = push.clone();
        Box::pin(async move { push_to_audience_conn(host, conn, &audience, &push).await })
    })
    .await
    .map_err(|error| format!("Failed to push {key}: {error}"))
}

pub async fn push_to_audience_conn(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    conn: &cairn_db::storage::TrackedConnection,
    audience: &crate::wakes::FactAudience,
    push: &AudiencePush,
) -> crate::storage::DbResult<Vec<PushDelivery>> {
    use crate::wakes::{receipt_state, NewReceipt};
    if !push_guard_holds_conn(conn, &push.guard).await? {
        return Ok(Vec::new());
    }
    let candidates = crate::wakes::resolve_recipients_conn(host.clone(), conn, audience)
        .await?
        .into_candidates();
    let mut deliveries = Vec::new();
    for candidate in candidates {
        if let Some(existing) =
            crate::wakes::receipt_conn(conn, &push.fact_key, &candidate.recipient).await?
        {
            if existing.state != receipt_state::QUEUED {
                if let (true, Some(job_id)) = (
                    existing.state == receipt_state::DELIVERED,
                    existing.delivered_job_id,
                ) {
                    deliveries.push(PushDelivery {
                        recipient: candidate.recipient.clone(),
                        job_id,
                        wake: existing.level,
                        fresh: false,
                    });
                }
                continue;
            }
        }
        let new = NewReceipt {
            fact_key: &push.fact_key,
            candidate: &candidate,
            project_id: audience.project_id.as_deref(),
            fact_row_id: None,
            fact_json: None,
        };
        let write = crate::wakes::upsert_receipt_conn(conn, &new).await?;
        let receipt = write.receipt().clone();
        let job_id = match crate::wakes::deliverable_job_conn(
            host.clone(),
            conn,
            &candidate.recipient,
            true,
        )
        .await?
        {
            Ok(job_id) => job_id,
            Err(why) => {
                crate::wakes::close_receipts_conn(
                    conn,
                    &[receipt.id],
                    receipt_state::DROPPED,
                    why.describe(),
                )
                .await?;
                continue;
            }
        };
        let content_ref = push_content_ref_conn(conn, &push.content, &job_id).await?;
        let pushed = super::push::push_fingerprinted_conn(
            conn,
            &job_id,
            &content_ref,
            receipt.level,
            push.boundary,
            &push.key,
            push.fingerprint.as_deref(),
            push.fingerprint.is_some(),
        )
        .await?;
        crate::wakes::settle_receipts_conn(
            conn,
            std::slice::from_ref(&receipt.id),
            &job_id,
            None,
            pushed.as_ref().map(|(id, _)| id.as_str()),
        )
        .await?;
        deliveries.push(PushDelivery {
            recipient: candidate.recipient,
            job_id,
            wake: receipt.level,
            // WHY: a push without a receipt row still settles its fact by
            // fingerprint, so an identical one is not pushed again.
            fresh: pushed.is_some(),
        });
    }
    Ok(deliveries)
}

async fn push_guard_holds_conn(
    conn: &cairn_db::storage::TrackedConnection,
    guard: &PushGuard,
) -> crate::storage::DbResult<bool> {
    match guard {
        PushGuard::None => Ok(true),
        PushGuard::UnresolvedIssue(issue_id) => {
            Ok(super::push::review_issue_eligible_conn(conn, issue_id).await? > 0)
        }
        PushGuard::Resolution {
            issue_id,
            status,
            fingerprint,
            fallback_instant,
        } => {
            let mut rows = conn
                .query(
                    "SELECT status,
                        CASE status WHEN 'merged' THEN merged_at WHEN 'closed' THEN closed_at WHEN 'done' THEN done_at
                            ELSE completed_at END,
                        resolution_generation, quiet_failure_generation
                     FROM issues WHERE id=?1",
                    (issue_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(false);
            };
            let generation = row.i64(2)?;
            if row.text(0)? != *status
                || (status == "failed" && row.opt_i64(3)? == Some(generation))
            {
                return Ok(false);
            }
            let current = format!(
                "status:{status}:{}:{generation}",
                row.opt_i64(1)?.unwrap_or(*fallback_instant)
            );
            Ok(current == *fingerprint)
        }
    }
}

async fn push_content_ref_conn(
    conn: &cairn_db::storage::TrackedConnection,
    content: &PushContent,
    job_id: &str,
) -> crate::storage::DbResult<String> {
    match content {
        PushContent::Fixed(content_ref) => Ok(content_ref.clone()),
        PushContent::Catchup {
            child_uri,
            child_job_id,
            tail,
        } => {
            let mut rows = conn
                .query(
                    "SELECT position FROM attention_read_cursors
                     WHERE recipient=?1 AND source=?2 LIMIT 1",
                    params![job_id, child_job_id.as_str()],
                )
                .await?;
            let start = match rows.next().await? {
                Some(row) => row.i64(0)?,
                None => (tail - 1).max(0),
            };
            Ok(format!("{child_uri}/chat?offset={start}"))
        }
    }
}

pub async fn rearm_failed_resolutions(
    runtime: &AttentionRuntime,
    db: &LocalDb,
) -> Result<usize, String> {
    let candidates = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT i.id, p.key, i.number, COALESCE(i.completed_at,i.updated_at)
             FROM issues i JOIN projects p ON p.id=i.project_id
             WHERE i.status='failed'
               AND (i.quiet_failure_generation IS NULL
                    OR i.quiet_failure_generation != i.resolution_generation)
             ORDER BY i.id",
                        (),
                    )
                    .await?;
                let mut candidates = Vec::new();
                while let Some(row) = rows.next().await? {
                    candidates.push((
                        row.text(0)?,
                        cairn_uri::build_issue_uri(&row.text(1)?, row.i64(2)? as i32),
                        row.i64(3)?,
                    ));
                }
                Ok(candidates)
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    let mut created = 0;
    for (issue_id, issue_uri, updated_at) in candidates {
        let event = AttentionEvent {
            issue_id,
            issue_uri,
            updated_at,
            attention: crate::models::IssueAttention::None,
            status: crate::models::IssueStatus::Failed,
            route_provenance: None,
            fact: AttentionFact::Resolved {
                final_status: crate::models::IssueStatus::Failed,
                settlement: None,
            },
        };
        match create_resolved_push_async(runtime, &event).await {
            Ok(count) => created += count,
            Err(error) => log::warn!("failed resolution startup re-arm: {error}"),
        }
    }
    Ok(created)
}

async fn resolution_key(
    db: &LocalDb,
    issue_id: &str,
    final_status: &crate::models::IssueStatus,
    fallback_instant: i64,
) -> Result<Option<String>, String> {
    use crate::models::IssueStatus;
    let column = match final_status {
        IssueStatus::Merged => "merged_at",
        IssueStatus::Closed => "closed_at",
        IssueStatus::Done => "done_at",
        _ => "completed_at",
    };
    // WHY: one statement, because split reads can pair an old instant with a
    // new generation, a torn identity.
    db.query_opt(
        format!("SELECT {column}, resolution_generation FROM issues WHERE id = ?1"),
        params![issue_id.to_string()],
        |row| Ok((row.opt_i64(0)?, row.i64(1)?)),
    )
    .await
    .map(|identity| {
        identity.map(|(instant, generation)| {
            format!("{}:{generation}", instant.unwrap_or(fallback_instant))
        })
    })
    .map_err(|error| error.to_string())
}

#[expect(
    clippy::too_many_arguments,
    reason = "watcher routing and push delivery fields are independent parts of this boundary"
)]
pub async fn push_to_issue_watchers(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    issue_uri: &str,
    exclude_job: Option<&str>,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
) -> Result<Vec<String>, String> {
    let fact_kind = key.split_once(':').map_or(key, |(prefix, _)| prefix);
    let mut audience = crate::wakes::FactAudience::new(fact_kind, wake, wake);
    audience.source = Some(crate::wakes::SourceRef::issue(issue_uri));
    audience.exclude.jobs = exclude_job.map(str::to_owned).into_iter().collect();
    if let Some(asker) = exclude_job.filter(|_| fact_kind == "question") {
        let asker = asker.to_owned();
        let recipient_host = host.clone();
        let parent = db
            .read(move |conn| {
                let asker = asker.clone();
                let host = recipient_host.clone();
                Box::pin(async move {
                    use crate::wakes::{GateOwner, StableRecipient};
                    let Some(parent) =
                        cairn_db::lineage::question_parent_conn(conn, &asker).await?
                    else {
                        return Ok(None);
                    };
                    let owner = if let Some(thread) = parent.parent_thread_id {
                        GateOwner::Thread(thread)
                    } else if parent.parent_issue_id.is_some() {
                        let Some(issue) =
                            cairn_db::lineage::issue_for_job_conn(conn, &asker).await?
                        else {
                            return Ok(None);
                        };
                        crate::wakes::gate_owner_for_child_conn(host, conn, &issue).await?
                    } else {
                        parent
                            .parent_job_id
                            .map_or(GateOwner::Operator, GateOwner::Job)
                    };
                    Ok(match owner {
                        GateOwner::Thread(thread) => Some(StableRecipient::Thread(thread)),
                        GateOwner::Job(job) => {
                            Some(crate::wakes::stable_recipient_for_job_conn(conn, &job).await?)
                        }
                        GateOwner::Operator => None,
                    })
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        audience.exclude.recipients.extend(parent);
    }
    let push = AudiencePush {
        fact_key: key.to_string(),
        content: PushContent::Fixed(content_ref.to_string()),
        boundary,
        key: key.to_string(),
        fingerprint: None,
        guard: PushGuard::None,
    };
    Ok(push_to_audience(host, db, &audience, &push)
        .await?
        .into_iter()
        .filter(|delivery| delivery.fresh && delivery.wake.wakes_idle())
        .map(|delivery| delivery.job_id)
        .collect())
}

pub async fn create_catchup_push(
    db: &LocalDb,
    parent_job_id: &str,
    child_uri: &str,
) -> Result<(), String> {
    let Some(child_job_id) = job_id_for_child_uri(db, child_uri).await else {
        log::warn!("catch-up push: no job for {child_uri}");
        return Ok(());
    };
    let tail = count_job_chat_turns(db, &child_job_id).await;
    let start = match super::push::read_cursor(db, parent_job_id, &child_job_id)
        .await
        .map_err(|e| e.to_string())?
    {
        Some(cursor) => cursor,
        None => (tail - 1).max(0),
    };
    let content_ref = format!("{child_uri}/chat?offset={start}");
    let key = format!("catchup:{child_job_id}");
    super::push::push(
        db,
        parent_job_id,
        &content_ref,
        Wake::Passive,
        Boundary::Event,
        &key,
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn create_catchup_pushes_for_watchers(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    child_uri: &str,
    occurrence: &str,
) -> Result<usize, String> {
    let Some(parsed) = cairn_uri::parse_uri(child_uri) else {
        return Ok(0);
    };
    let (Some(project_key), Some(number)) = (
        parsed.project().map(cairn_uri::canonical_project),
        parsed.issue_number(),
    ) else {
        return Ok(0);
    };
    let Some(child_job_id) = job_id_for_child_uri(db, child_uri).await else {
        log::warn!("catch-up push: no job for {child_uri}");
        return Ok(0);
    };
    let issue_uri = cairn_uri::build_issue_uri(&project_key, number);
    let tail = count_job_chat_turns(db, &child_job_id).await;
    let key = format!("catchup:{child_job_id}");
    let mut audience = crate::wakes::FactAudience::new(
        crate::wakes::FACT_KIND_MESSAGE,
        Wake::Passive,
        Wake::Passive,
    );
    audience.source = Some(crate::wakes::SourceRef::issue(&issue_uri));
    audience.exclude.subject_issue_jobs = true;
    let push = AudiencePush {
        fact_key: format!("{key}#{occurrence}"),
        content: PushContent::Catchup {
            child_uri: child_uri.to_string(),
            child_job_id,
            tail,
        },
        boundary: Boundary::Event,
        key,
        fingerprint: None,
        guard: PushGuard::None,
    };
    Ok(push_to_audience(host, db, &audience, &push)
        .await?
        .into_iter()
        .filter(|delivery| delivery.fresh)
        .count())
}

pub async fn create_catchup_pushes_for_job(
    host: std::sync::Arc<dyn crate::runtime::RecipientHost>,
    db: &LocalDb,
    child_job_id: &str,
    occurrence: &str,
) -> Result<usize, String> {
    let Some(child_uri) = cairn_db::lineage::home_uri_for_job(db, child_job_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(0);
    };
    create_catchup_pushes_for_watchers(host, db, &child_uri, occurrence).await
}

async fn job_id_for_child_uri(db: &LocalDb, child_uri: &str) -> Option<String> {
    let (project, number, exec_seq, node_id, task_name) = match cairn_uri::parse_uri(child_uri)? {
        cairn_uri::CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => (project, number, exec_seq, node_id, None),
        cairn_uri::CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => (project, number, exec_seq, node_id, Some(task_name)),
        _ => return None,
    };
    db.read(|conn| {
        let project = project.clone();
        let node_id = node_id.clone();
        let task_name = task_name.clone();
        Box::pin(async move {
            job_id_for_node_coordinates(
                conn,
                &project,
                number,
                exec_seq,
                &node_id,
                task_name.as_deref(),
            )
            .await
        })
    })
    .await
    .ok()
    .flatten()
}

async fn job_id_for_node_coordinates(
    conn: &cairn_db::storage::TrackedConnection,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> crate::storage::DbResult<Option<String>> {
    let project = cairn_uri::canonical_project(project);
    let mut rows = conn
        .query(
            "SELECT j.id FROM jobs j
             JOIN executions e ON j.execution_id = e.id
             JOIN issues i ON j.issue_id = i.id
             JOIN projects p ON i.project_id = p.id
             WHERE p.key=?1 AND i.number=?2 AND e.seq=?3
               AND j.uri_segment=?4 AND j.parent_job_id IS NULL
             LIMIT 1",
            params![project.as_str(), number as i64, exec_seq as i64, node_id],
        )
        .await?;
    let node_job_id = match rows.next().await? {
        Some(row) => row.text(0)?,
        None => return Ok(None),
    };
    let Some(task_name) = task_name else {
        return Ok(Some(node_job_id));
    };
    let mut task_rows = conn
        .query(
            "SELECT id FROM jobs WHERE parent_job_id=?1 AND uri_segment=?2 LIMIT 1",
            params![node_job_id.as_str(), task_name],
        )
        .await?;
    match task_rows.next().await? {
        Some(row) => Ok(Some(row.text(0)?)),
        None => Ok(None),
    }
}

async fn count_job_chat_turns(db: &LocalDb, job_id: &str) -> i64 {
    let job_id = job_id.to_string();
    let archive = db.has_evicted_history();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { super::push::count_job_chat_turns(conn, &job_id, archive).await })
    })
    .await
    .unwrap_or(0)
}

pub const CATCHUP_DIGEST_MESSAGES: usize = 5;
pub const CATCHUP_DIGEST_CHARS: usize = 240;

pub async fn catchup_operator_digest(
    db: &LocalDb,
    recipient: &str,
    child_job_id: &str,
) -> Option<String> {
    let anchor = super::push::read_cursor_updated_at(db, recipient, child_job_id)
        .await
        .ok()
        .flatten()
        .unwrap_or(0);
    let messages = operator_messages_since(db, child_job_id, anchor).await?;
    if messages.is_empty() {
        return None;
    }
    Some(
        OperatorDigest {
            audience: digest_audience(db, recipient, child_job_id).await,
            messages,
        }
        .render(),
    )
}

const OPERATOR_MESSAGES_SINCE_SQL: &str = "SELECT created_at, content, delivered_at FROM (
         SELECT q.created_at, q.content, q.delivered_at FROM queued_messages q
          WHERE q.job_id = ?1 AND q.kind = 'operator'
            AND (q.delivered_at IS NULL OR q.created_at >= ?2)
            AND NOT EXISTS (
                SELECT 1 FROM message_replacements mr
                 WHERE mr.job_id = q.job_id AND mr.stage = 'installed'
                   AND mr.target_delivery_id = q.id)
         UNION ALL
         SELECT od.created_at, json_extract(od.source_payload, '$.text'), od.created_at
           FROM message_replacements mr
           JOIN operator_deliveries od
             ON od.job_id = mr.job_id AND od.event_id = mr.replacement_event_id
          WHERE mr.job_id = ?1 AND mr.stage = 'installed' AND od.created_at >= ?2
            AND NOT EXISTS (
                SELECT 1 FROM message_replacements later
                 WHERE later.job_id = mr.job_id AND later.stage = 'installed'
                   AND later.target_delivery_id = od.id))
      ORDER BY created_at DESC
      LIMIT ?3";

async fn operator_messages_since(
    db: &LocalDb,
    job_id: &str,
    anchor: i64,
) -> Option<Vec<OperatorMessage>> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut messages = Vec::new();
            let mut rows = conn
                .query(
                    OPERATOR_MESSAGES_SINCE_SQL,
                    params![job_id.as_str(), anchor, CATCHUP_DIGEST_MESSAGES as i64],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let content = row.opt_text(1)?.unwrap_or_default();
                if !content.trim().is_empty() {
                    messages.push(OperatorMessage {
                        timestamp: row.i64(0)?,
                        content,
                        read_by_node: row.opt_i64(2)?.is_some(),
                    });
                }
            }
            Ok(messages)
        })
    })
    .await
    .ok()
}

async fn digest_audience(db: &LocalDb, recipient: &str, message_job_id: &str) -> DigestAudience {
    if recipient == message_job_id {
        return DigestAudience::ThisNode;
    }
    DigestAudience::WatchedChild {
        uri: cairn_db::lineage::home_uri_for_job(db, message_job_id)
            .await
            .ok()
            .flatten(),
    }
}

enum DigestAudience {
    ThisNode,
    WatchedChild { uri: Option<String> },
}

struct OperatorDigest {
    audience: DigestAudience,
    messages: Vec<OperatorMessage>,
}

impl OperatorDigest {
    fn render(&self) -> String {
        let count = self.messages.len();
        let noun = if count == 1 { "message" } else { "messages" };
        let lines: Vec<String> = self
            .messages
            .iter()
            .rev()
            .map(|message| {
                let when = cairn_platform::clock::stamp(message.timestamp)
                    .unwrap_or_else(|| "unknown time".to_string());
                let state = if message.read_by_node {
                    String::new()
                } else {
                    " (queued, not yet read by the node)".to_string()
                };
                format!("  • {when}{state} — {}", one_line_excerpt(&message.content))
            })
            .collect();
        let header = match &self.audience {
            DigestAudience::ThisNode => format!(
                "The operator sent {count} {noun} directly to this node that you have not caught up on:"
            ),
            DigestAudience::WatchedChild { uri } => {
                let child = match uri {
                    Some(uri) => format!("{uri}, a child you watch"),
                    None => "a child you watch (its address leads this update)".to_string(),
                };
                format!(
                    "Passive child context — not addressed to you. The operator sent {count} \
                     {noun} to {child}; you have not caught up on them:"
                )
            }
        };
        format!("{header}\n{}", lines.join("\n"))
    }
}

struct OperatorMessage {
    timestamp: i64,
    content: String,
    read_by_node: bool,
}

pub fn one_line_excerpt(content: &str) -> String {
    let flattened = content.split_whitespace().collect::<Vec<_>>().join(" ");
    if flattened.chars().count() <= CATCHUP_DIGEST_CHARS {
        return flattened;
    }
    let one_past_bound: String = flattened.chars().take(CATCHUP_DIGEST_CHARS + 1).collect();
    let byte_at = |chars: usize| {
        one_past_bound
            .char_indices()
            .nth(chars)
            .map_or(one_past_bound.len(), |(index, _)| index)
    };
    let bound = byte_at(CATCHUP_DIGEST_CHARS);
    let floor = byte_at(CATCHUP_DIGEST_CHARS / 2);
    let sentence = [". ", "! ", "? "]
        .iter()
        .filter_map(|end| {
            one_past_bound
                .rmatch_indices(end)
                .map(|(index, _)| index + 1)
                .find(|cut| *cut <= bound)
        })
        .max()
        .filter(|cut| *cut >= floor);
    let word = || {
        one_past_bound
            .rmatch_indices(' ')
            .map(|(index, _)| index)
            .find(|cut| *cut <= bound)
            .filter(|cut| *cut >= floor)
    };
    let cut = sentence.or_else(word).unwrap_or(bound);
    format!("{}…", one_past_bound[..cut].trim_end())
}

const CATCHUP_SCAN_TURNS: i64 = 8;

const CATCHUP_TURN_CANDIDATES: i64 = 4;

pub(crate) fn window_turns_sql(archive: bool) -> String {
    format!(
        "SELECT id, run_id, created_at, {archived} FROM turns WHERE {window}
         ORDER BY rowid DESC LIMIT ?2",
        archived = super::push::archived_turn_sql(archive),
        window = super::push::job_chat_turns_where(archive),
    )
}

pub(crate) fn prose_candidates_sql(index: &str) -> String {
    use cairn_db::storage::events::columns::PROSE_SHAPE;
    format!(
        "SELECT e.id, e.created_at, e.rowid FROM events e INDEXED BY {index}
         WHERE e.run_id = ?1 AND e.event_type = 'assistant' AND e.created_at >= ?2
           AND e.turn_id = ?3 AND {PROSE_SHAPE}
         ORDER BY e.created_at DESC, e.id DESC LIMIT ?4"
    )
}

async fn catchup_chat_line(db: &LocalDb, content_ref: &str, child_job_id: &str) -> Option<String> {
    use cairn_uri::CairnResource;
    let (address, query) = content_ref.split_once('?')?;
    let offset: i64 = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("offset="))?
        .parse()
        .ok()?;
    let node = match cairn_uri::parse_uri(address)? {
        CairnResource::NodeChat { node_id, .. } => node_id,
        CairnResource::TaskChat {
            node_id, task_name, ..
        } => format!("{node_id}/task/{task_name}"),
        _ => return None,
    };
    let job_id = child_job_id.to_string();
    let archive = db.has_evicted_history();
    let (new_turns, candidates) = db
        .read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let new_turns =
                    super::push::count_job_chat_turns(conn, &job_id, archive).await? - offset;
                if new_turns <= 0 {
                    return Ok::<_, crate::storage::DbError>((new_turns, Vec::new()));
                }
                let scan = new_turns.min(CATCHUP_SCAN_TURNS);
                let candidates = newest_assistant_prose(conn, &job_id, scan, archive).await?;
                Ok((new_turns, candidates))
            })
        })
        .await
        .map_err(|error| log::debug!("catch-up chat line for {child_job_id}: {error}"))
        .ok()?;
    if new_turns <= 0 {
        return None;
    }
    let text = window_prose(db, candidates).await;
    let noun = if new_turns == 1 { "turn" } else { "turns" };
    Some(match text {
        Some(text) => format!(
            "{node} · {new_turns} new {noun} · \"{}\" Read {content_ref}",
            one_line_excerpt(&text)
        ),
        None => format!("{node} · {new_turns} new {noun}. Read {content_ref}"),
    })
}

enum ProseCandidate {
    Stored(Box<crate::models::Event>),
    Archived {
        turn_id: String,
        run_id: Option<String>,
        started: i64,
    },
}

async fn newest_assistant_prose(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    scan: i64,
    archive: bool,
) -> crate::storage::DbResult<Vec<ProseCandidate>> {
    let current_run_sql = format!(
        "SELECT 1 FROM runs r WHERE r.id = ?1 AND {}",
        cairn_db::storage::message_replacements::run_after_installed_replacements_sql(
            "r", "r.job_id"
        )
    );
    let mut turns = Vec::new();
    let mut rows = conn
        .query(&window_turns_sql(archive), params![job_id, scan])
        .await?;
    while let Some(row) = rows.next().await? {
        turns.push((
            row.text(0)?,
            row.opt_text(1)?,
            row.i64(2)?,
            row.i64(3)? != 0,
        ));
    }
    drop(rows);
    let candidates_sql = prose_candidates_sql(prose_walk_index(conn).await?);
    let mut found = Vec::new();
    let mut rows = conn
        .query(
            "SELECT 1 FROM message_replacements WHERE job_id = ?1 AND stage = 'installed' LIMIT 1",
            params![job_id],
        )
        .await?;
    let replaced = rows.next().await?.is_some();
    drop(rows);
    for (turn_id, run_id, started, archived) in turns {
        match run_id.as_deref() {
            Some(run_id) => {
                let mut current = conn.query(&current_run_sql, params![run_id]).await?;
                if current.next().await?.is_none() {
                    continue;
                }
            }
            None if replaced => continue,
            None => {}
        }
        let turn = WindowTurn {
            turn_id,
            run_id,
            started,
            archived,
        };
        if turn_prose_candidates(conn, turn, &candidates_sql, &mut found).await? {
            return Ok(found);
        }
    }
    Ok(found)
}

struct WindowTurn {
    turn_id: String,
    run_id: Option<String>,
    started: i64,
    archived: bool,
}

async fn turn_prose_candidates(
    conn: &cairn_db::storage::TrackedConnection,
    turn: WindowTurn,
    candidates_sql: &str,
    found: &mut Vec<ProseCandidate>,
) -> crate::storage::DbResult<bool> {
    use cairn_db::storage::events::columns::{event_from_row, EVENT_COLUMNS};
    let WindowTurn {
        turn_id,
        run_id,
        started,
        archived,
    } = turn;
    if archived {
        found.push(ProseCandidate::Archived {
            turn_id,
            run_id,
            started,
        });
        return Ok(false);
    }
    let Some(run_id) = run_id else {
        return Ok(false);
    };
    let mut keys = Vec::new();
    let mut rows = conn
        .query(
            candidates_sql,
            params![
                run_id.as_str(),
                started,
                turn_id.as_str(),
                CATCHUP_TURN_CANDIDATES
            ],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        keys.push((row.i64(1)?, row.i64(2)?, row.text(0)?));
    }
    drop(rows);
    // WHY: the prose SQL ties same-second rows by UUID event id while the chat
    // orders them by rowid, so the walk re-sorts.
    keys.sort_by_key(|(created_at, rowid, _)| std::cmp::Reverse((*created_at, *rowid)));
    let row_sql = format!("SELECT {EVENT_COLUMNS} FROM events WHERE id = ?1");
    for (_, _, id) in keys {
        let mut rows = conn.query(&row_sql, params![id.as_str()]).await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let event = event_from_row(&row)?;
        if event.parent_tool_use_id.is_some() {
            continue;
        }
        let plain = matches!(event.storage_mode.as_deref(), None | Some("full"));
        found.push(ProseCandidate::Stored(Box::new(event)));
        if plain {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn turn_closing_line(db: &LocalDb, turn_id: &str) -> Option<String> {
    let archive = db.has_evicted_history();
    let owned = turn_id.to_string();
    let candidates = db
        .read(|conn| {
            let turn_id = owned.clone();
            Box::pin(async move {
                let sql = format!(
                    "SELECT run_id, created_at, {} FROM turns WHERE id = ?1",
                    super::push::archived_turn_sql(archive)
                );
                let mut rows = conn.query(&sql, params![turn_id.as_str()]).await?;
                let Some(row) = rows.next().await? else {
                    return Ok::<_, crate::storage::DbError>(Vec::new());
                };
                let turn = WindowTurn {
                    turn_id: turn_id.clone(),
                    run_id: row.opt_text(0)?,
                    started: row.i64(1)?,
                    archived: row.i64(2)? != 0,
                };
                drop(rows);
                let candidates_sql = prose_candidates_sql(prose_walk_index(conn).await?);
                let mut found = Vec::new();
                turn_prose_candidates(conn, turn, &candidates_sql, &mut found).await?;
                Ok(found)
            })
        })
        .await
        .map_err(|error| log::debug!("closing line of turn {turn_id}: {error}"))
        .ok()?;
    window_prose(db, candidates)
        .await
        .map(|text| one_line_excerpt(&text))
}

async fn window_prose(db: &LocalDb, candidates: Vec<ProseCandidate>) -> Option<String> {
    use cairn_db::storage::events::history::{HistoryReader, HistoryRow};
    async fn stored(db: &LocalDb, events: Vec<crate::models::Event>) -> Option<String> {
        if events.is_empty() {
            return None;
        }
        cairn_db::storage::events::reconstruct_events(db, events)
            .await
            .into_iter()
            .find_map(|event| assistant_text(&event.data))
    }
    let mut reader = HistoryReader::new(db);
    let mut runs: std::collections::HashMap<String, Vec<HistoryRow>> =
        std::collections::HashMap::new();
    let mut pending = Vec::new();
    for candidate in candidates {
        let (turn_id, run_id, started) = match candidate {
            ProseCandidate::Stored(event) => {
                pending.push(*event);
                continue;
            }
            ProseCandidate::Archived {
                turn_id,
                run_id,
                started,
            } => (turn_id, run_id, started),
        };
        if let Some(text) = stored(db, std::mem::take(&mut pending)).await {
            return Some(text);
        }
        match archived_turn_prose(&mut reader, &mut runs, &turn_id, run_id, started).await {
            Ok(Some(text)) => return Some(text),
            Ok(None) => {}
            Err(error) => log::warn!("catch-up excerpt of archived turn {turn_id}: {error}"),
        }
    }
    stored(db, pending).await
}

async fn archived_turn_prose(
    reader: &mut cairn_db::storage::events::history::HistoryReader<'_>,
    runs: &mut std::collections::HashMap<
        String,
        Vec<cairn_db::storage::events::history::HistoryRow>,
    >,
    turn_id: &str,
    run_id: Option<String>,
    started: i64,
) -> Result<Option<String>, cairn_db::storage::events::history::HistoryError> {
    use cairn_db::storage::events::history::EventFilter;
    let turn_rows = match run_id {
        Some(run_id) => {
            if !runs.contains_key(&run_id) {
                let page = reader
                    .run_events(&run_id, EventFilter::types(&["assistant"]))
                    .await?;
                runs.insert(run_id.clone(), page.rows);
            }
            runs[&run_id]
                .iter()
                .filter(|row| row.event.turn_id.as_deref() == Some(turn_id))
                .cloned()
                .collect()
        }
        None => reader.turn_events(turn_id).await?.rows,
    };
    let mut rows: Vec<_> = turn_rows
        .into_iter()
        .filter(|row| {
            row.event.event_type == "assistant"
                && row.event.parent_tool_use_id.is_none()
                && row.event.created_at >= started
        })
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse((row.event.created_at, row.rowid)));
    Ok(rows.iter().find_map(|row| assistant_text(&row.event.data)))
}

// WHY: `idx_events_home_prose` exists only in the private lineage, and
// `INDEXED BY` a missing index is an error rather than a hint.
async fn prose_walk_index(
    conn: &cairn_db::storage::TrackedConnection,
) -> crate::storage::DbResult<&'static str> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'idx_events_home_prose'",
            (),
        )
        .await?;
    Ok(if rows.next().await?.is_some() {
        "idx_events_home_prose"
    } else {
        "idx_events_turn_id"
    })
}

fn assistant_text(data: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(data).ok()?;
    let content = value.get("content")?.as_str()?;
    (!content.trim().is_empty()).then(|| content.to_string())
}

async fn review_artifact_line(runtime: &AttentionRuntime, content_ref: &str) -> Option<String> {
    use cairn_common::references::ReferenceEntry;
    use cairn_uri::CairnResource;
    if !matches!(
        cairn_uri::parse_uri(content_ref)?,
        CairnResource::NodeArtifact { .. } | CairnResource::TaskArtifact { .. }
    ) {
        return None;
    }
    let ReferenceEntry::Preview {
        title,
        status,
        line,
        ..
    } = runtime.host.reference(content_ref).await?
    else {
        return None;
    };
    let status = status
        .map(|status| format!("{status}\n"))
        .unwrap_or_default();
    let summary = line.map(|line| format!("{line}\n")).unwrap_or_default();
    Some(format!(
        "Work product ready for review: {title}\n{status}{summary}Read {content_ref} for the current content."
    ))
}

async fn submitted_head_line(
    runtime: &AttentionRuntime,
    push: &crate::push::Push,
) -> Option<String> {
    let db = &runtime.private_db;
    let fingerprint = db
        .query_opt_text(
            "SELECT fingerprint FROM attention_pushes WHERE id = ?1",
            (push.id.clone(),),
        )
        .await
        .ok()
        .flatten()?;
    let id = fingerprint.strip_prefix("submission:")?.to_string();
    let submission = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move { cairn_db::storage::pr_submissions::get_conn(conn, &id).await })
        })
        .await
        .ok()
        .flatten()?;
    let head = &submission.head.head_oid;
    Some(format!(
        "Submitted `{}` (generation {}).",
        &head[..head.len().min(12)],
        submission.head.generation
    ))
}

async fn direct_message_body(
    runtime: &AttentionRuntime,
    msg: &cairn_domain::Message,
    reader_job_id: &str,
) -> (String, std::ops::Range<usize>) {
    let (mut body, range) =
        crate::message_render::render_direct_message_with_range(msg, reader_job_id);
    let cited = cairn_common::references::without_references_block(&msg.content);
    if let Some(block) = runtime.host.references_block(cited).await {
        body.push_str("\n\n");
        body.push_str(&block);
    }
    (body, range)
}

#[derive(Debug, Clone)]
pub struct FailureEvidence {
    pub job_id: Option<String>,
    pub node_uri: String,
    pub reason: String,
}

pub async fn job_failure_reason_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> crate::storage::DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT t.state, COALESCE(NULLIF(t.failure_reason,''), NULLIF(r.error_message,''), t.end_reason, r.exit_reason),
                r.status, r.exit_reason, j.status, j.return_abandoned_at
         FROM jobs j
         LEFT JOIN turns t ON t.id=(
             SELECT id FROM turns WHERE job_id=j.id
             ORDER BY created_at DESC, sequence DESC LIMIT 1)
         LEFT JOIN runs r ON r.id=COALESCE(t.run_id, (
             SELECT id FROM runs WHERE job_id=j.id ORDER BY created_at DESC, rowid DESC LIMIT 1))
         WHERE j.id=?1",
            (job_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let state = row.opt_text(0)?;
    // WHY: the workflow projection already applies the output contract; a
    // rederivation here would surface Blocked missing-output work it keeps silent.
    if state.as_deref() == Some("complete") && row.text(4)? == "failed" && row.opt_i64(5)?.is_some()
    {
        return Ok(Some(
            "Required output was not produced after the return was abandoned".into(),
        ));
    }
    let own_failure = state.as_deref() == Some("failed")
        || (state.is_none()
            && matches!(row.opt_text(2)?.as_deref(), Some("failed" | "crashed"))
            && row.opt_text(3)?.as_deref() != Some("user_stop"));
    if !own_failure {
        return Ok(None);
    }
    let reason = row
        .opt_text(1)?
        .unwrap_or_else(|| "No failure detail was recorded".into());
    Ok(Some(one_line_excerpt(&reason)))
}

pub async fn issue_failure_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> crate::storage::DbResult<Option<FailureEvidence>> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT j.id, p.key, i.number, e.seq, COALESCE(j.uri_segment,j.node_name),
                j.recipe_node_id, e.snapshot, j.parent_job_id
         FROM issues i JOIN projects p ON p.id=i.project_id
         JOIN executions e ON e.id=(
             SELECT id FROM executions WHERE issue_id=i.id AND lifecycle='canonical'
             ORDER BY seq DESC, started_at DESC LIMIT 1)
         JOIN jobs j ON j.execution_id=e.id
         WHERE i.id=?1 AND j.status='failed' AND NOT ",
                cairn_db::delegated_task_job_sql!(),
                "
           AND j.id=(SELECT latest.id FROM jobs latest
               WHERE latest.execution_id=j.execution_id
                 AND COALESCE(latest.recipe_node_id,latest.uri_segment,latest.node_name,latest.id)
                     =COALESCE(j.recipe_node_id,j.uri_segment,j.node_name,j.id)
               ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1)
         ORDER BY j.updated_at DESC, j.id"
            ),
            (issue_id,),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        // WHY: inherited branches also set parent_job_id, so producers are
        // identified by snapshot membership.
        let node_id = row.opt_text(5)?;
        let snapshot = row.opt_text(6)?;
        let in_recipe = node_id.is_some()
            && snapshot
                .as_deref()
                .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
                .and_then(|value| value.get("recipe")?.get("nodes")?.as_array().cloned())
                .is_some_and(|nodes| {
                    nodes
                        .iter()
                        .any(|node| node.get("id").and_then(|id| id.as_str()) == node_id.as_deref())
                });
        if !in_recipe && row.opt_text(7)?.is_some() {
            continue;
        }
        let job_id = row.text(0)?;
        let Some(reason) = job_failure_reason_conn(conn, &job_id).await? else {
            continue;
        };
        let Some(segment) = row.opt_text(4)? else {
            continue;
        };
        let node_uri = cairn_uri::build_node_uri(
            &row.text(1)?,
            row.i64(2)? as i32,
            row.i64(3)? as i32,
            &segment,
        );
        return Ok(Some(FailureEvidence {
            job_id: Some(job_id),
            node_uri,
            reason,
        }));
    }
    drop(rows);
    let mut actions = conn
        .query(
            "SELECT p.key, i.number, e.seq, a.uri_segment, a.error_message
         FROM issues i JOIN projects p ON p.id=i.project_id
         JOIN executions e ON e.id=(
             SELECT id FROM executions WHERE issue_id=i.id AND lifecycle='canonical'
             ORDER BY seq DESC, started_at DESC LIMIT 1)
         JOIN action_runs a ON a.execution_id=e.id
         WHERE i.id=?1 AND a.status='failed' AND a.uri_segment IS NOT NULL
           AND a.id=(SELECT latest.id FROM action_runs latest
               WHERE latest.execution_id=a.execution_id AND latest.recipe_node_id=a.recipe_node_id
               ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1)
         ORDER BY a.completed_at DESC, a.created_at DESC, a.id",
            (issue_id,),
        )
        .await?;
    if let Some(row) = actions.next().await? {
        return Ok(Some(FailureEvidence {
            job_id: None,
            node_uri: cairn_uri::build_node_uri(
                &row.text(0)?,
                row.i64(1)? as i32,
                row.i64(2)? as i32,
                &row.text(3)?,
            ),
            reason: one_line_excerpt(
                &row.opt_text(4)?
                    .unwrap_or_else(|| "No failure detail was recorded".into()),
            ),
        }));
    }
    Ok(None)
}

async fn resolved_issue_confirmation(
    runtime: &AttentionRuntime,
    issue_uri: &str,
) -> Option<String> {
    let project_key = cairn_uri::parse_uri(issue_uri)?.project_key()?.to_string();
    let db = runtime.host.database_for_project(&project_key).await;
    let issue_uri = issue_uri.to_string();
    db.read(|conn| {
        let issue_uri = issue_uri.clone();
        Box::pin(async move {
            let Some(issue) = cairn_db::relations::resolve_issue_uri(conn, &issue_uri).await?
            else {
                return Ok(None);
            };
            let message = match issue.status {
                crate::models::IssueStatus::Merged => "merged",
                crate::models::IssueStatus::Closed => "closed",
                crate::models::IssueStatus::Failed => {
                    let detail = match issue_failure_conn(conn, &issue.issue_id).await? {
                        Some(failure) => format!("{} — {}", failure.node_uri, failure.reason),
                        None => "No failure detail was recorded; inspect the child".into(),
                    };
                    return Ok(Some(format!(
                        "{}-{} \"{}\" failed: {detail}. Retry or delegate a fix.",
                        issue.project_key, issue.number, issue.title
                    )));
                }
                _ => return Ok(None),
            };
            let mut rows = conn
                .query(
                    "SELECT mr.github_pr_number, mr.status, a.action, a.actor_kind, a.actor_identity
                     FROM merge_requests mr
                     LEFT JOIN pr_resolution_attributions a ON a.id = (
                         SELECT a2.id FROM pr_resolution_attributions a2
                         WHERE a2.merge_request_id = mr.id
                         ORDER BY a2.created_at DESC LIMIT 1
                     )
                     WHERE mr.issue_id = ?1
                     ORDER BY mr.updated_at DESC LIMIT 1",
                    params![issue.issue_id.as_str()],
                )
                .await?;
            let pr = match rows.next().await? {
                Some(row) => {
                    let number = row.opt_i64(0)?;
                    let pr_status = row.text(1)?;
                    let action = row.opt_text(2)?;
                    let actor_kind = row.opt_text(3)?;
                    let actor_identity = row.opt_text(4)?;
                    let action_matches_state = matches!(
                        (message, pr_status.as_str(), action.as_deref()),
                        ("merged", "merged", Some("merge")) | ("closed", "closed", Some("close"))
                    );
                    number
                        .filter(|number| *number > 0 && action_matches_state)
                        .map(|number| {
                            let actor = match (actor_kind.as_deref(), actor_identity.as_deref()) {
                                (Some("operator-ui"), _) => "operator (UI)".to_string(),
                                (Some("operator-cli"), _) => "operator (CLI)".to_string(),
                                (_, Some(identity)) => identity.to_string(),
                                (Some(kind), _) => kind.to_string(),
                                _ => "unknown actor".to_string(),
                            };
                            format!(" PR #{number}, by {actor}")
                        })
                }
                None => None,
            }
            .unwrap_or_default();
            Ok(Some(format!(
                "{}-{} \"{}\" {message}.{pr}",
                issue.project_key, issue.number, issue.title
            )))
        })
    })
    .await
    .ok()
    .flatten()
}

pub async fn direct_push_message<F, Fut>(
    db: &LocalDb,
    push: &crate::push::Push,
    message: F,
) -> Option<cairn_domain::Message>
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Option<cairn_domain::Message>>,
{
    if let Some(message_id) = crate::push::direct_message_id_from_key(&push.key) {
        if let Some(msg) = message(message_id.to_string()).await {
            return Some(msg);
        }
    }
    let message_id = crate::push::latest_push_fingerprint(db, &push.recipient, &push.key)
        .await
        .ok()
        .flatten()
        .flatten()?;
    message(message_id)
        .await
        .filter(|msg| msg.channel_type == crate::models::ChannelType::Direct)
}

async fn pushed_direct_message(
    runtime: &AttentionRuntime,
    push: &crate::push::Push,
) -> Option<cairn_domain::Message> {
    let (message, _) = pushed_direct_message_with_source(runtime, push).await;
    message
}

async fn pushed_direct_message_with_source(
    runtime: &AttentionRuntime,
    push: &crate::push::Push,
) -> (Option<cairn_domain::Message>, Option<String>) {
    let routed_db = runtime.host.database_for_job(&push.recipient).await;
    let db = routed_db.as_ref().unwrap_or(&runtime.private_db).as_ref();
    let mut message =
        direct_push_message(
            db,
            push,
            |id| async move { runtime.host.message(db, &id).await },
        )
        .await;
    // WHY: a thread row names its thread, not a job; only the push says who reads it.
    if let Some(carrier) = message.as_mut().filter(|carrier| {
        carrier.channel_type == crate::models::ChannelType::Thread && carrier.recipients.is_empty()
    }) {
        carrier.recipients.push(cairn_domain::MessageRecipient {
            job_id: Some(push.recipient.clone()),
            address: Some(push.content_ref.clone()),
            run_id_at_send: None,
            wake: None,
        });
    }
    let operator_id = match message.as_ref() {
        Some(carrier) if routed_db.is_ok() => {
            exact_operator_message_id(runtime, db, push, carrier).await
        }
        _ => None,
    };
    (message, operator_id)
}

async fn exact_operator_message_id(
    runtime: &AttentionRuntime,
    db: &LocalDb,
    push: &crate::push::Push,
    carrier: &cairn_domain::Message,
) -> Option<String> {
    use crate::models::ChannelType;

    let id = crate::push::operator_message_id_from_key(&push.key)?;
    if crate::push::direct_message_id_from_key(&push.key)? != carrier.id
        || (carrier.channel_type != ChannelType::Direct && carrier.id != id)
        || !carrier
            .recipients
            .iter()
            .any(|recipient| recipient.job_id.as_deref() == Some(push.recipient.as_str()))
    {
        return None;
    }
    let original = runtime.host.message(db, id).await?;
    // WHY: the push key says a send used the operator's name; only the stored principal proves it.
    if !cairn_db::operator_deliveries::message_names_operator(db, id)
        .await
        .unwrap_or(false)
    {
        return None;
    }
    (original.id == id
        && original.channel_type == ChannelType::Thread
        && original.content == carrier.content)
        .then(|| id.to_owned())
}

#[derive(Clone, Debug)]
pub struct RenderedPush {
    content: String,
    operator: Option<(String, std::ops::Range<usize>)>,
}

impl RenderedPush {
    pub fn content(&self) -> &str {
        &self.content
    }

    pub fn into_content(self) -> String {
        self.content
    }

    pub fn operator_content(&self) -> Option<(&str, std::ops::Range<usize>)> {
        let (id, range) = self.operator.as_ref()?;
        Some((id, range.clone()))
    }
}

impl From<String> for RenderedPush {
    fn from(content: String) -> Self {
        Self {
            content,
            operator: None,
        }
    }
}

pub fn join_rendered_pushes(items: &[RenderedPush]) -> String {
    items
        .iter()
        .map(RenderedPush::content)
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub async fn render_push_resolved(runtime: &AttentionRuntime, push: &crate::push::Push) -> String {
    render_push_resolved_item(runtime, push)
        .await
        .into_content()
}

pub async fn render_push_resolved_item(
    runtime: &AttentionRuntime,
    push: &crate::push::Push,
) -> RenderedPush {
    if crate::push::queue_placement_summary(push).is_some() {
        return crate::push::render_push(push).into();
    }
    let header = format!(
        "Attention update ({}): {}",
        push.wake.as_str(),
        push.content_ref
    );
    if push.key.starts_with("permission:") {
        let pointer = pointer_update(&header, push);
        return match runtime
            .host
            .render_content(ContentRequest::PendingPermission(&push.content_ref))
            .await
        {
            Some(notice) => format!("{pointer}\n\n{notice}").into(),
            None => pointer.into(),
        };
    }
    if push.key.starts_with("schedule:") {
        if let Some(msg) = pushed_direct_message(runtime, push).await {
            let reason = msg.content.lines().find_map(|line| {
                let line = line.trim();
                (!line.is_empty()).then_some(line)
            });
            if let Some(reason) = reason {
                let mut chars = reason.chars();
                let label: String = chars.by_ref().take(120).collect();
                let label = if chars.next().is_some() {
                    format!("{label}…")
                } else {
                    label
                };
                let schedule_header = format!(
                    "Attention update ({}): scheduled wake — {}",
                    push.wake.as_str(),
                    label
                );
                let (body, _) = direct_message_body(runtime, &msg, &push.recipient).await;
                return format!("{schedule_header}\n\n{body}").into();
            }
        }
        return header.into();
    }
    if push.key.starts_with("resolved:") {
        return match resolved_issue_confirmation(runtime, &push.content_ref).await {
            Some(body) => format!("{header}\n\n{body}"),
            None => header,
        }
        .into();
    }

    if push.key.starts_with("turn-checks:") || push.key.starts_with("turn-checks-held:") {
        if let Some(body) = runtime
            .host
            .render_content(ContentRequest::Checks(&push.recipient))
            .await
        {
            return format!("{header}\n\n{body}").into();
        }
    }

    if push
        .key
        .starts_with(&format!("{}:", crate::push::CHILD_STALL_PUSH_PREFIX))
    {
        if let Some(body) = runtime
            .host
            .render_content(ContentRequest::ChildStall {
                recipient: &push.recipient,
                reference: &push.content_ref,
            })
            .await
        {
            return format!("{header}\n\n{body}").into();
        }
    }

    if push
        .key
        .starts_with(&format!("{}:", crate::push::CHILD_UNRESUMED_PUSH_PREFIX))
    {
        if let Some(body) = runtime
            .host
            .render_content(ContentRequest::ChildUnresumed {
                recipient: &push.recipient,
                reference: &push.content_ref,
            })
            .await
        {
            return format!("{header}\n\n{body}").into();
        }
    }

    if push
        .key
        .starts_with(&format!("{}:", crate::push::CHILD_UNOWNED_PUSH_PREFIX))
    {
        if let Some(body) = runtime
            .host
            .render_content(ContentRequest::ChildUnowned {
                recipient: &push.recipient,
                reference: &push.content_ref,
            })
            .await
        {
            return format!("{header}\n\n{body}").into();
        }
    }

    if push
        .key
        .starts_with(&format!("{}:", crate::push::CHILD_UNHANDED_PUSH_PREFIX))
    {
        if let Some(body) = runtime
            .host
            .render_content(ContentRequest::ChildUnhanded {
                recipient: &push.recipient,
                reference: &push.content_ref,
            })
            .await
        {
            return format!("{header}\n\n{body}").into();
        }
    }

    if push
        .key
        .starts_with(&format!("{}:", crate::push::CHILD_UNPLACED_PUSH_PREFIX))
    {
        if let Some(body) = runtime
            .host
            .render_content(ContentRequest::ChildUnplaced {
                recipient: &push.recipient,
                reference: &push.content_ref,
            })
            .await
        {
            return format!("{header}\n\n{body}").into();
        }
    }

    if push.key.starts_with("direct:") {
        let (message, operator_id) = pushed_direct_message_with_source(runtime, push).await;
        return match message {
            Some(msg) => {
                let (body, range) = direct_message_body(runtime, &msg, &push.recipient).await;
                let mut content = header;
                content.push_str("\n\n");
                let start = content.len();
                content.push_str(&body);
                RenderedPush {
                    content,
                    operator: operator_id.map(|id| (id, start + range.start..start + range.end)),
                }
            }
            None => header.into(),
        };
    }
    if let Some(child_job_id) = push.key.strip_prefix("catchup:") {
        let db = runtime
            .host
            .database_for_job(child_job_id)
            .await
            .unwrap_or_else(|_| runtime.private_db.clone());
        let digest = catchup_operator_digest(&db, &push.recipient, child_job_id).await;
        let line = catchup_chat_line(&db, &push.content_ref, child_job_id).await;
        let body = [digest, line]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n\n");
        if !body.is_empty() {
            return format!("{header}\n\n{body}").into();
        }
    }
    if push.key.starts_with("review:") {
        let submitted = submitted_head_line(runtime, push).await;
        return match (
            review_artifact_line(runtime, &push.content_ref).await,
            submitted,
        ) {
            (Some(body), Some(line)) => format!("{header}\n\n{line}\n{body}"),
            (Some(body), None) => format!("{header}\n\n{body}"),
            (None, Some(line)) => format!("{}\n{line}", pointer_update(&header, push)),
            (None, None) => pointer_update(&header, push),
        }
        .into();
    }
    if let Some(msg) = pushed_direct_message(runtime, push).await {
        let (body, _) = direct_message_body(runtime, &msg, &push.recipient).await;
        return format!("{header}\n\n{body}").into();
    }
    pointer_update(&header, push).into()
}

fn pointer_update(header: &str, push: &crate::push::Push) -> String {
    let headline = super::push::push_kind_headline(super::push::push_prefix(&push.key))
        .map_or("Attention update", |(_, headline)| headline);
    format!(
        "{header}\n\n{headline}. Read {} for the current content.",
        push.content_ref
    )
}

pub async fn render_pushes_resolved(
    runtime: &AttentionRuntime,
    pushes: &[crate::push::Push],
) -> Option<String> {
    let blocks = render_pushes_resolved_items(runtime, pushes).await;
    (!blocks.is_empty()).then(|| join_rendered_pushes(&blocks))
}

pub async fn render_pushes_resolved_items(
    runtime: &AttentionRuntime,
    pushes: &[crate::push::Push],
) -> Vec<RenderedPush> {
    use futures_util::{stream, StreamExt};
    let mut blocks = stream::iter(pushes.iter().enumerate())
        .map(|(index, push)| async move { (index, render_push_resolved_item(runtime, push).await) })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    blocks.sort_by_key(|(index, _)| *index);
    blocks.into_iter().map(|(_, block)| block).collect()
}
