use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use crate::models::{IssueAttention, IssueStatus};
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_domain::question::Question;
use cairn_domain::DeliveryUrgency;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AttentionFact {
    Question {
        detail_uri: String,
        content: QuestionContent,
    },
    Permission {
        detail_uri: String,
        content: PermissionContent,
    },
    ArtifactWritten {
        detail_uri: String,
        content: ArtifactSummary,
    },
    AgentIdleWithWork {
        detail_uri: String,
    },
    PrStateChange {
        detail_uri: String,
        content: PrStateContent,
    },
    ExternalMessageReply {
        detail_uri: String,
        message_id: String,
        content: ExternalMessageReplyContent,
    },
    Resolved {
        final_status: IssueStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settlement: Option<String>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExternalMessageReplyContent {
    pub sender: String,
    pub body: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QuestionContent {
    #[serde(deserialize_with = "cairn_domain::question::deserialize_stored_questions")]
    pub questions: Vec<Question>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PermissionContent {
    pub tool_name: String,
    pub tool_use_id: String,
    pub input: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArtifactSummary {
    pub output_name: String,
    pub version: i32,
    pub confirmed: bool,
    pub title: Option<String>,
    pub summary: Option<String>,
    pub artifact_type: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PrStateContent {
    number: i64,
    state: String,
    mergeable: Option<String>,
    additions: Option<i64>,
    deletions: Option<i64>,
    title: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AttentionEvent {
    pub issue_id: String,
    pub issue_uri: String,
    pub fact: AttentionFact,
    pub attention: IssueAttention,
    pub status: IssueStatus,
    pub updated_at: i64,
    #[serde(default)]
    pub route_provenance: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AttentionFactKey {
    pub kind: &'static str,
    pub detail_uri: Option<String>,
}

impl AttentionFact {
    pub fn urgency(&self) -> DeliveryUrgency {
        match self {
            AttentionFact::ExternalMessageReply { .. } => DeliveryUrgency::Steer,
            _ => DeliveryUrgency::Queue,
        }
    }

    pub fn summary(&self) -> String {
        match self {
            AttentionFact::Question { content, .. } => match content.questions.first() {
                Some(first) => format!("Asked: {}", first.question),
                None => "Asked a question".into(),
            },
            AttentionFact::Permission { content, .. } => {
                format!("Wants permission to run {}", content.tool_name)
            }
            AttentionFact::ArtifactWritten { content, .. } => {
                let what = content
                    .title
                    .as_deref()
                    .or(content.summary.as_deref())
                    .unwrap_or(&content.artifact_type);
                let verb = if content.version > 1 {
                    "Revised"
                } else {
                    "Wrote"
                };
                format!("{verb} {}: {what}", content.output_name)
            }
            AttentionFact::AgentIdleWithWork { .. } => "Went idle with work remaining".into(),
            AttentionFact::PrStateChange { content, .. } => match content.title.as_deref() {
                Some(title) => format!("PR #{} is {}: {title}", content.number, content.state),
                None => format!("PR #{} is {}", content.number, content.state),
            },
            AttentionFact::ExternalMessageReply { content, .. } => {
                format!("{} replied: {}", content.sender, content.body)
            }
            AttentionFact::Resolved {
                final_status,
                settlement,
            } => match settlement {
                Some(report) => format!("Resolved as {final_status}\n{report}"),
                None => format!("Resolved as {final_status}"),
            },
        }
    }

    pub fn key(&self) -> AttentionFactKey {
        match self {
            AttentionFact::Question { detail_uri, .. } => AttentionFactKey {
                kind: "question",
                detail_uri: Some(detail_uri.clone()),
            },
            AttentionFact::Permission { detail_uri, .. } => AttentionFactKey {
                kind: "permission",
                detail_uri: Some(detail_uri.clone()),
            },
            AttentionFact::ArtifactWritten { detail_uri, .. } => AttentionFactKey {
                kind: "artifact_written",
                detail_uri: Some(detail_uri.clone()),
            },
            AttentionFact::AgentIdleWithWork { detail_uri, .. } => AttentionFactKey {
                kind: "agent_idle_with_work",
                detail_uri: Some(detail_uri.clone()),
            },
            AttentionFact::PrStateChange { detail_uri, .. } => AttentionFactKey {
                kind: "pr_state_change",
                detail_uri: Some(detail_uri.clone()),
            },
            AttentionFact::ExternalMessageReply { detail_uri, .. } => AttentionFactKey {
                kind: "external_message_reply",
                detail_uri: Some(detail_uri.clone()),
            },
            AttentionFact::Resolved { .. } => AttentionFactKey {
                kind: "resolved",
                detail_uri: None,
            },
        }
    }
}

pub fn event_to_watch_json(event: &AttentionEvent) -> serde_json::Value {
    if let AttentionFact::Resolved { final_status, .. } = &event.fact {
        return serde_json::json!({
            "status": "resolved",
            "issue_status": final_status.to_string(),
            "updated_at": event.updated_at,
            "issue_uri": event.issue_uri,
            "fact": &event.fact,
        });
    }
    let detail_uri = match &event.fact {
        AttentionFact::Question { detail_uri, .. }
        | AttentionFact::Permission { detail_uri, .. }
        | AttentionFact::ArtifactWritten { detail_uri, .. }
        | AttentionFact::AgentIdleWithWork { detail_uri, .. }
        | AttentionFact::PrStateChange { detail_uri, .. }
        | AttentionFact::ExternalMessageReply { detail_uri, .. } => detail_uri.clone(),
        AttentionFact::Resolved { .. } => event.issue_uri.clone(),
    };
    serde_json::json!({
        "status": "actionable",
        "attention": event.attention.to_string(),
        "updated_at": event.updated_at,
        "issue_uri": event.issue_uri,
        "detail_uri": detail_uri,
        "fact": &event.fact,
    })
}

struct PendingQuestion {
    exec_seq: i64,
    node_segment: String,
    parent_segment: Option<String>,
    question_segment: String,
    agent_config_id: Option<String>,
}

async fn pending_question_uri(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
) -> Option<String> {
    let issue_id = issue_id.to_string();
    let resolved: Option<PendingQuestion> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT e.seq, j.uri_segment, parent.uri_segment, p.uri_segment, j.agent_config_id
                         FROM prompts p
                         JOIN runs r ON p.run_id = r.id
                         JOIN jobs j ON r.job_id = j.id
                         JOIN executions e ON j.execution_id = e.id
                         LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                         WHERE r.issue_id = ?1 AND p.response IS NULL AND p.withdrawn_at IS NULL
                         ORDER BY p.created_at DESC LIMIT 1",
                        (issue_id.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some(PendingQuestion {
                        exec_seq: row.i64(0)?,
                        node_segment: row.text(1)?,
                        parent_segment: row.opt_text(2)?,
                        question_segment: row.text(3)?,
                        agent_config_id: row.opt_text(4)?,
                    })),
                    None => Ok(None),
                }
            })
        })
        .await
        .ok()
        .flatten();

    resolved.map(|question| {
        let is_workflow = question.agent_config_id.as_deref() == Some("workflow");
        match question.parent_segment.filter(|_| !is_workflow) {
            Some(parent) => cairn_uri::build_task_question_uri(
                project_key,
                number,
                question.exec_seq as i32,
                &parent,
                &question.node_segment,
                &question.question_segment,
            ),
            None => cairn_uri::build_node_question_uri(
                project_key,
                number,
                question.exec_seq as i32,
                &question.node_segment,
                &question.question_segment,
            ),
        }
    })
}

async fn pending_permission_uri(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
) -> Option<String> {
    let issue_id = issue_id.to_string();
    let project_key = project_key.to_string();
    let resolved: Option<(i64, String, Option<String>, String)> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        concat!(
                            "SELECT e.seq, j.uri_segment, parent.uri_segment, pr.uri_segment
                         FROM permission_requests pr
                         JOIN runs r ON pr.run_id = r.id
                         JOIN jobs j ON COALESCE(pr.job_id, r.job_id) = j.id
                         JOIN executions e ON j.execution_id = e.id
                         LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                         WHERE j.issue_id = ?1 AND ",
                            cairn_db::pending_permission_card_sql!(),
                            " AND pr.uri_segment IS NOT NULL ORDER BY pr.created_at DESC LIMIT 1"
                        ),
                        (issue_id.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some((
                        row.i64(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.text(3)?,
                    ))),
                    None => Ok(None),
                }
            })
        })
        .await
        .ok()
        .flatten();

    resolved.map(
        |(seq, node, parent_segment, segment)| match parent_segment {
            Some(parent) => cairn_uri::build_task_permission_uri(
                &project_key,
                number,
                seq as i32,
                &parent,
                &node,
                &segment,
            ),
            None => cairn_uri::build_node_permission_uri(
                &project_key,
                number,
                seq as i32,
                &node,
                &segment,
            ),
        },
    )
}

// WHY: the `(executions.seq, uri_segment)` key is the one cairn-resources' node
// tree emits and its resolver accepts (`os/cairn-resources/src/common.rs`).
async fn blocked_node_artifact_uri(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
) -> Option<String> {
    enum BlockedOwner {
        Job {
            seq: i64,
            segment: String,
            output_name: Option<String>,
        },
        Action {
            seq: i64,
            segment: String,
        },
        Condition {
            seq: i64,
        },
    }

    let issue_id = issue_id.to_string();
    let project_key = project_key.to_string();
    let resolved: Option<BlockedOwner> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut job_rows = conn
                    .query(
                        concat!(
                            "SELECT e.seq, j.uri_segment, a.output_name, j.created_at
                             FROM jobs j
                             JOIN executions e ON j.execution_id = e.id
                             JOIN artifacts a ON ",
                            cairn_db::pending_approval_artifact_sql!(),
                            "
                             WHERE j.issue_id = ?1 AND j.uri_segment IS NOT NULL
                             ORDER BY j.created_at DESC, a.created_at DESC, a.version DESC LIMIT 1"
                        ),
                        (issue_id.as_str(),),
                    )
                    .await?;
                let job = match job_rows.next().await? {
                    Some(row) => Some((row.i64(0)?, row.text(1)?, row.opt_text(2)?, row.i64(3)?)),
                    None => None,
                };
                drop(job_rows);

                let mut action_rows = conn
                    .query(
                        "SELECT e.seq, ar.uri_segment, ar.created_at
                         FROM action_runs ar
                         JOIN executions e ON ar.execution_id = e.id
                         WHERE ar.issue_id = ?1 AND ar.status = 'blocked'
                           AND ar.uri_segment IS NOT NULL
                         ORDER BY ar.created_at DESC LIMIT 1",
                        (issue_id.as_str(),),
                    )
                    .await?;
                let action = match action_rows.next().await? {
                    Some(row) => Some((row.i64(0)?, row.text(1)?, row.i64(2)?)),
                    None => None,
                };
                drop(action_rows);

                let mut condition_rows = conn
                    .query(
                        concat!(
                            "SELECT e.seq, ce.evaluated_at
                             FROM condition_evaluations ce
                             JOIN executions e ON ce.execution_id = e.id
                             WHERE e.issue_id = ?1 AND ",
                            cairn_db::live_execution_sql!(),
                            " AND ",
                            cairn_db::still_blocked_condition_sql!(),
                            " ORDER BY ce.evaluated_at DESC, ce.rowid DESC LIMIT 1"
                        ),
                        (issue_id.as_str(),),
                    )
                    .await?;
                let condition = match condition_rows.next().await? {
                    Some(row) => Some((row.i64(0)?, row.i64(1)?)),
                    None => None,
                };
                drop(condition_rows);

                let mut best: Option<(i64, BlockedOwner)> = None;
                let mut consider = |created: i64, owner: BlockedOwner| {
                    if best.as_ref().is_none_or(|(at, _)| created >= *at) {
                        best = Some((created, owner));
                    }
                };
                if let Some((seq, segment, output_name, created)) = job {
                    consider(
                        created,
                        BlockedOwner::Job {
                            seq,
                            segment,
                            output_name,
                        },
                    );
                }
                if let Some((seq, segment, created)) = action {
                    consider(created, BlockedOwner::Action { seq, segment });
                }
                if let Some((seq, evaluated)) = condition {
                    consider(evaluated, BlockedOwner::Condition { seq });
                }
                Ok::<_, DbError>(best.map(|(_, owner)| owner))
            })
        })
        .await
        .ok()
        .flatten();
    resolved.map(|owner| match owner {
        BlockedOwner::Action { seq, segment } => {
            cairn_uri::build_node_uri(&project_key, number, seq as i32, &segment)
        }
        BlockedOwner::Condition { seq } => {
            cairn_uri::build_issue_execution_uri(&project_key, number, seq as i32)
        }
        BlockedOwner::Job {
            seq,
            segment,
            output_name,
        } => cairn_uri::build_node_artifact_uri_named(
            &project_key,
            number,
            seq as i32,
            &segment,
            output_name.as_deref(),
        ),
    })
}

#[derive(Debug, Clone)]
pub struct OpenPrWork {
    detail_uri: String,
    updated_at: i64,
}

async fn open_pr_work_for_issue(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
    job_hint: Option<&str>,
) -> Option<OpenPrWork> {
    let issue_id = issue_id.to_string();
    let job_hint = job_hint.unwrap_or("").to_string();
    #[allow(clippy::type_complexity)]
    let resolved: Option<(i64, String, Option<String>, Option<String>, i64)> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            let job_hint = job_hint.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT e.seq, j.uri_segment, parent.uri_segment, a.output_name, mr.updated_at
                         FROM merge_requests mr
                         JOIN jobs j ON mr.job_id = j.id
                         JOIN executions e ON j.execution_id = e.id
                         LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                         LEFT JOIN artifacts a ON a.job_id = j.id
                         WHERE mr.issue_id = ?1 AND mr.status = 'open'
                         ORDER BY CASE WHEN mr.job_id = ?2 THEN 0 ELSE 1 END,
                                  mr.updated_at DESC, a.version DESC
                         LIMIT 1",
                        params![issue_id.as_str(), job_hint.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some((
                        row.i64(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                        row.i64(4)?,
                    ))),
                    None => Ok(None),
                }
            })
        })
        .await
        .ok()
        .flatten();
    resolved.map(
        |(seq, node, parent_segment, output_name, updated_at)| OpenPrWork {
            detail_uri: match parent_segment {
                Some(parent) => cairn_uri::build_task_artifact_uri_named(
                    project_key,
                    number,
                    seq as i32,
                    &parent,
                    &node,
                    output_name.as_deref(),
                ),
                None => cairn_uri::build_node_artifact_uri_named(
                    project_key,
                    number,
                    seq as i32,
                    &node,
                    output_name.as_deref(),
                ),
            },
            updated_at,
        },
    )
}

#[derive(Debug, Clone)]
pub struct IdleFact {
    pub fact: AttentionFact,
    pub updated_at: i64,
}

pub async fn idle_fact_for_issue(
    db: &LocalDb,
    issue_id: &str,
    ctx: &IssueAttentionContext,
    job_hint: Option<&str>,
) -> Option<IdleFact> {
    if ctx.status.is_terminal() {
        return Some(IdleFact {
            fact: AttentionFact::Resolved {
                final_status: ctx.status.clone(),
                settlement: None,
            },
            updated_at: ctx.updated_at,
        });
    }
    let issue_uri = ctx.issue_uri();
    if ctx.attention != IssueAttention::None {
        let detail_uri = match ctx.attention {
            IssueAttention::NeedsInput => {
                pending_question_uri(db, &ctx.project_key, ctx.number, issue_id).await
            }
            IssueAttention::NeedsAuthorization => {
                pending_permission_uri(db, &ctx.project_key, ctx.number, issue_id).await
            }
            IssueAttention::NeedsApproval => {
                blocked_node_artifact_uri(db, &ctx.project_key, ctx.number, issue_id).await
            }
            _ => None,
        };
        let detail_uri = match detail_uri {
            Some(uri) => uri,
            None => open_pr_work_for_issue(db, &ctx.project_key, ctx.number, issue_id, job_hint)
                .await
                .map(|work| work.detail_uri)
                .unwrap_or_else(|| issue_uri.clone()),
        };
        return Some(IdleFact {
            fact: AttentionFact::AgentIdleWithWork { detail_uri },
            updated_at: ctx.updated_at,
        });
    }
    if let Some(work) =
        open_pr_work_for_issue(db, &ctx.project_key, ctx.number, issue_id, job_hint).await
    {
        return Some(IdleFact {
            fact: AttentionFact::AgentIdleWithWork {
                detail_uri: work.detail_uri,
            },
            updated_at: work.updated_at,
        });
    }
    None
}

pub async fn read_issue_for_attention(
    db: &LocalDb,
    issue_id: &str,
) -> Result<IssueAttentionContext, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT p.key, i.number, i.attention, i.status, i.updated_at
                     FROM issues i JOIN projects p ON i.project_id = p.id
                     WHERE i.id = ?1 LIMIT 1",
                    params![issue_id.as_str()],
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::internal("issue not found"))?;
            let project_key = row.text(0)?;
            let number = row.i64(1)? as i32;
            let attention = row
                .text(2)?
                .parse::<IssueAttention>()
                .unwrap_or(IssueAttention::None);
            let status = row
                .text(3)?
                .parse::<IssueStatus>()
                .unwrap_or(IssueStatus::Backlog);
            let updated_at = row.opt_i64(4)?.unwrap_or(0);
            Ok::<_, DbError>(IssueAttentionContext {
                project_key,
                number,
                attention,
                status,
                updated_at,
            })
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[derive(Debug, Clone)]
pub struct IssueAttentionContext {
    pub project_key: String,
    pub number: i32,
    pub attention: IssueAttention,
    pub status: IssueStatus,
    pub updated_at: i64,
}

impl IssueAttentionContext {
    pub fn issue_uri(&self) -> String {
        cairn_uri::build_issue_uri(&self.project_key, self.number)
    }
}

pub async fn lookup_issue_for_attention_by_key(
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<(String, IssueAttentionContext), String> {
    let project_key = cairn_uri::canonical_project(project_key);
    db.read(|conn| {
        let project_key = project_key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT i.id, p.key, i.number, i.attention, i.status, i.updated_at
                     FROM issues i JOIN projects p ON i.project_id = p.id
                     WHERE p.key = ?1 AND i.number = ?2 LIMIT 1",
                    params![project_key.as_str(), number],
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::internal("issue not found"))?;
            let issue_id = row.text(0)?;
            let project_key = row.text(1)?;
            let number = row.i64(2)? as i32;
            let attention = row
                .text(3)?
                .parse::<IssueAttention>()
                .unwrap_or(IssueAttention::None);
            let status = row
                .text(4)?
                .parse::<IssueStatus>()
                .unwrap_or(IssueStatus::Backlog);
            let updated_at = row.opt_i64(5)?.unwrap_or(0);
            Ok::<_, DbError>((
                issue_id,
                IssueAttentionContext {
                    project_key,
                    number,
                    attention,
                    status,
                    updated_at,
                },
            ))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attention_fact_kinds_declare_delivery_urgency() {
        assert_eq!(
            (AttentionFact::Question {
                detail_uri: "q".to_string(),
                content: QuestionContent { questions: vec![] },
            })
            .urgency(),
            DeliveryUrgency::Queue
        );
        assert_eq!(
            (AttentionFact::Permission {
                detail_uri: "p".to_string(),
                content: PermissionContent {
                    tool_name: "tool".to_string(),
                    tool_use_id: "tu".to_string(),
                    input: serde_json::json!({}),
                },
            })
            .urgency(),
            DeliveryUrgency::Queue
        );
        assert_eq!(
            (AttentionFact::ArtifactWritten {
                detail_uri: "a".to_string(),
                content: ArtifactSummary {
                    output_name: "pr".to_string(),
                    version: 1,
                    confirmed: false,
                    title: None,
                    summary: None,
                    artifact_type: "create-pr".to_string(),
                },
            })
            .urgency(),
            DeliveryUrgency::Queue
        );
        assert_eq!(
            (AttentionFact::AgentIdleWithWork {
                detail_uri: "idle".to_string(),
            })
            .urgency(),
            DeliveryUrgency::Queue
        );
        assert_eq!(
            (AttentionFact::PrStateChange {
                detail_uri: "pr".to_string(),
                content: PrStateContent {
                    number: 1,
                    state: "open".to_string(),
                    mergeable: None,
                    additions: None,
                    deletions: None,
                    title: None,
                },
            })
            .urgency(),
            DeliveryUrgency::Queue
        );
        assert_eq!(
            (AttentionFact::ExternalMessageReply {
                detail_uri: "messages".to_string(),
                message_id: "m".to_string(),
                content: ExternalMessageReplyContent {
                    sender: "builder".to_string(),
                    body: "done".to_string(),
                },
            })
            .urgency(),
            DeliveryUrgency::Steer
        );
        assert_eq!(
            (AttentionFact::Resolved {
                final_status: IssueStatus::Complete,
                settlement: None,
            })
            .urgency(),
            DeliveryUrgency::Queue
        );
    }

    async fn idle_detail_uri(db: &LocalDb) -> String {
        let ctx = IssueAttentionContext {
            project_key: "cairn".to_string(),
            number: 7,
            attention: IssueAttention::NeedsApproval,
            status: IssueStatus::Waiting,
            updated_at: 1,
        };
        match idle_fact_for_issue(db, "issue", &ctx, None).await {
            Some(IdleFact {
                fact: AttentionFact::AgentIdleWithWork { detail_uri },
                ..
            }) => detail_uri,
            other => panic!("expected an idle-with-work fact, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_blocked_condition_is_the_issues_blocked_owner() {
        let db = crate::storage::migrated_test_db("attention-blocked-condition.db").await;
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','cairn','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES ('issue','p',7,'Issue','waiting','active','needs_approval',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec','r','issue','p','running',1,2);
             INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at, uri_segment)
               VALUES ('ar','exec','pr','builtin:pr','issue','p','blocked',10,'pr');
             INSERT INTO condition_evaluations (id, execution_id, recipe_node_id, outcome, result_port, error_message, evaluated_at)
               VALUES ('ce-1','exec','check-risk','blocked','','response timed out',50);",
        )
        .await
        .unwrap();

        assert_eq!(
            idle_detail_uri(&db).await,
            "cairn://p/cairn/7/executions/2",
            "the newer blocked condition wins over the older blocked action run"
        );

        db.execute_script(
            "INSERT INTO condition_evaluations (id, execution_id, recipe_node_id, outcome, result_port, error_message, evaluated_at)
               VALUES ('ce-2','exec','check-risk','routed','yes',NULL,60);",
        )
        .await
        .unwrap();
        assert_eq!(
            idle_detail_uri(&db).await,
            "cairn://p/cairn/7/2/pr",
            "a re-evaluated condition no longer blocks; the action run is the owner again"
        );
    }

    #[tokio::test]
    async fn a_running_planners_waiting_plan_is_the_approval_detail() {
        let db = crate::storage::migrated_test_db("attention-running-plan.db").await;
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','cairn','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES ('issue','p',7,'Issue','waiting','active','needs_approval',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec','r','issue','p','running',1,1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j','exec','issue','p','running','planner','Planner',1,1);
             INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('a1','j','plan','{}',1,'plan',0,5,5);",
        )
        .await
        .unwrap();
        assert_eq!(
            idle_detail_uri(&db).await,
            "cairn://p/cairn/7/1/planner/plan"
        );

        db.execute_script(
            "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('a3','j','plan','{}',3,'plan',0,6,6);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j','claude','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j',1,'yielded','initial',1,1);
             INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
               VALUES ('g1','j','proposal','{}',1,'proposal',0,1,9,9);
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w','j','r','s','t','call','{\"output_name\":\"proposal\",\"version\":1}','pending',9,'artifact_gate');",
        )
        .await
        .unwrap();
        assert_eq!(
            idle_detail_uri(&db).await,
            "cairn://p/cairn/7/1/planner/proposal",
            "the newest write wins over a higher version"
        );
    }

    #[tokio::test]
    async fn a_complete_issue_with_no_pr_of_its_own_announces_nothing() {
        let db = crate::storage::migrated_test_db("attention-complete-steward.db").await;
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','cairn','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES ('issue','p',7,'Steward','complete','complete','none',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec','r','issue','p','complete',1,1);",
        )
        .await
        .unwrap();
        assert!(!IssueStatus::Complete.is_terminal());
        let ctx = IssueAttentionContext {
            project_key: "cairn".to_string(),
            number: 7,
            attention: IssueAttention::None,
            status: IssueStatus::Complete,
            updated_at: 1,
        };
        assert!(idle_fact_for_issue(&db, "issue", &ctx, None)
            .await
            .is_none());
    }

    #[test]
    fn fact_keys_distinguish_distinct_facts() {
        let q = AttentionFact::Question {
            detail_uri: "cairn://p/cairn/1/1/planner/questions/q-1".into(),
            content: QuestionContent { questions: vec![] },
        };
        let other = AttentionFact::Question {
            detail_uri: "cairn://p/cairn/1/1/planner/questions/q-2".into(),
            content: QuestionContent { questions: vec![] },
        };
        let idle = AttentionFact::AgentIdleWithWork {
            detail_uri: "cairn://p/cairn/1/1/planner/questions/q-1".into(),
        };
        assert_ne!(q.key(), other.key());
        assert_ne!(q.key(), idle.key());
    }

    #[test]
    fn event_renders_resolved_with_terminal_status() {
        let event = AttentionEvent {
            issue_id: "i-1".into(),
            issue_uri: "cairn://p/cairn/1".into(),
            fact: AttentionFact::Resolved {
                final_status: IssueStatus::Merged,
                settlement: None,
            },
            attention: IssueAttention::None,
            status: IssueStatus::Merged,
            updated_at: 42,
            route_provenance: None,
        };
        let json = event_to_watch_json(&event);
        assert_eq!(json["status"], "resolved");
        assert_eq!(json["issue_status"], "merged");
        assert_eq!(json["updated_at"], 42);
        assert_eq!(json["issue_uri"], "cairn://p/cairn/1");
        assert_eq!(json["fact"]["kind"], "resolved");
        let mut reported = event.clone();
        reported.fact = AttentionFact::Resolved {
            final_status: IssueStatus::Merged,
            settlement: Some("cleanup pending: cairn://p/cairn/1/1/builder/terminal/dev".into()),
        };
        let json = event_to_watch_json(&reported);
        assert_eq!(
            json["fact"]["settlement"],
            "cleanup pending: cairn://p/cairn/1/1/builder/terminal/dev"
        );
        assert!(reported.fact.summary().contains("cleanup pending"));
    }

    #[test]
    fn event_renders_actionable_with_detail_uri_and_fact_block() {
        let event = AttentionEvent {
            issue_id: "i-1".into(),
            issue_uri: "cairn://p/cairn/1".into(),
            fact: AttentionFact::Question {
                detail_uri: "cairn://p/cairn/1/1/planner/questions/q-1".into(),
                content: QuestionContent { questions: vec![] },
            },
            attention: IssueAttention::NeedsInput,
            status: IssueStatus::Active,
            updated_at: 5,
            route_provenance: None,
        };
        let json = event_to_watch_json(&event);
        assert_eq!(json["status"], "actionable");
        assert_eq!(json["attention"], "needs_input");
        assert_eq!(
            json["detail_uri"],
            "cairn://p/cairn/1/1/planner/questions/q-1"
        );
        assert_eq!(json["fact"]["kind"], "question");
    }

    #[test]
    fn external_message_reply_watch_json_includes_inline_body() {
        let event = AttentionEvent {
            issue_id: "issue-1".to_string(),
            issue_uri: "cairn://p/cairn/1209".to_string(),
            attention: IssueAttention::None,
            status: IssueStatus::Active,
            updated_at: 1700000001,
            fact: AttentionFact::ExternalMessageReply {
                detail_uri: "cairn://p/cairn/1209/messages".to_string(),
                message_id: "msg-1".to_string(),
                content: ExternalMessageReplyContent {
                    sender: "cairn://p/cairn/1209/1/builder".to_string(),
                    body: "done".to_string(),
                },
            },
            route_provenance: None,
        };

        let json = event_to_watch_json(&event);
        assert_eq!(json["status"], "actionable");
        assert_eq!(json["attention"], "none");
        assert_eq!(json["detail_uri"], "cairn://p/cairn/1209/messages");
        assert_eq!(json["fact"]["kind"], "external_message_reply");
        assert_eq!(json["fact"]["message_id"], "msg-1");
        assert_eq!(
            json["fact"]["content"]["sender"],
            "cairn://p/cairn/1209/1/builder"
        );
        assert_eq!(json["fact"]["content"]["body"], "done");
    }
}

#[cfg(test)]
#[test]
fn job_wait_readers_share_the_permission_predicate() {
    let source = include_str!("events.rs")
        .split("#[cfg(test)]\n#[test]\nfn job_wait_readers_share_the_permission_predicate")
        .next()
        .unwrap();
    let (_, query) = source.split_once("FROM permission_requests pr").unwrap();
    assert!(query
        .lines()
        .take(45)
        .any(|line| line.contains("pending_permission_card_sql!()")));
}
