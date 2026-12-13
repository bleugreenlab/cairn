//! Typed attention events emitted on actionable facts.
//!
//! `attention_changed` carries `AttentionEvent`s, not bare issue ids. Each emit
//! corresponds to a discrete actionable fact (a question lands, a permission is
//! requested, an artifact is written, an agent terminalizes with work
//! remaining, a PR state change, a terminal resolution) and carries the
//! content the long-poll subscriber needs in a single round-trip.
//!
//! Emit through [`Orchestrator::emit_attention_event`] (declared on
//! `Orchestrator`), which consults a short-window dedupe cache so artifact
//! bursts collapse into a single wake. The cache is keyed by issue + fact-kind
//! + detail-uri, so distinct facts always pass through (artifact-then-idle,
//!   for example, is two emits).

use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

use crate::models::{IssueAttention, IssueStatus};
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_domain::question::Question;
use cairn_domain::DeliveryUrgency;

/// Discrete actionable fact that drove this emit.
///
/// Variants carry per-fact inline content so the watch long-poll can return a
/// usable response without a follow-up `read`. The variant set is closed: the
/// CLI formatter and the watch handler match exhaustively.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AttentionFact {
    /// A question was stored for the user. Full questions payload is inline
    /// (always small enough for the wire).
    Question {
        detail_uri: String,
        content: QuestionContent,
    },
    /// A permission prompt was raised. Inline content carries the tool name,
    /// the tool_use_id, and the tool input the user has to authorize.
    Permission {
        detail_uri: String,
        content: PermissionContent,
    },
    /// An artifact was written or patched. Inline content carries enough to
    /// describe the change (title, summary, output_name, version, confirmed);
    /// the body is read from `detail_uri` if the caller wants it.
    ArtifactWritten {
        detail_uri: String,
        content: ArtifactSummary,
    },
    /// The agent's turn terminalized while the issue still needs the driver.
    /// This is a *generic envelope* over non-None [`IssueAttention`] states.
    /// deliberately does not split per-attention because the relevant
    /// content lives in the projection (`AttentionEvent::attention`), and
    /// the URI helpers (`pending_question_uri` / `pending_permission_uri` /
    /// `blocked_node_artifact_uri`) only resolve a useful `detail_uri` for
    /// NeedsInput / NeedsAuthorization / NeedsApproval. For other states,
    /// `detail_uri` is best-effort and may be the bare issue URI; consumers
    /// should always inspect `event.attention` to dispatch.
    AgentIdleWithWork { detail_uri: String },
    /// Webhook reported a PR state change. Inline content is the live state.
    PrStateChange {
        detail_uri: String,
        content: PrStateContent,
    },
    /// A node replied to an external driver. Inline content carries the reply
    /// body so `cairn watch` callers can consume it without a follow-up read.
    ExternalMessageReply {
        detail_uri: String,
        message_id: String,
        content: ExternalMessageReplyContent,
    },
    /// The issue reached a terminal status (merged, closed, or failed).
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

/// One attention event delivered to a watcher.
///
/// `issue_id` is the internal id used by `watch` to filter subscriptions;
/// `issue_uri` is the rendered `cairn://p/proj/N` form returned to callers.
/// `attention` and `status` are the projection at the time of the emit so the
/// long-poll response is self-contained (the watcher does not need to re-read).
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

/// Fact-key for short-window dedupe: same discriminant + same detail uri inside
/// the window collapses into a single wake. Distinct facts always pass through.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AttentionFactKey {
    pub kind: &'static str,
    pub detail_uri: Option<String>,
}

impl AttentionFact {
    /// Canonical delivery urgency for this fact kind. The external-reply fact
    /// steers an external `cairn watch` driver; every other fact is queue
    /// urgency.
    pub fn urgency(&self) -> DeliveryUrgency {
        match self {
            AttentionFact::ExternalMessageReply { .. } => DeliveryUrgency::Steer,
            _ => DeliveryUrgency::Queue,
        }
    }

    /// One human line naming what happened, for surfaces that show a fact to an
    /// operator instead of dispatching on it. The serialized envelope is the
    /// wire form and reads as JSON; this is the same fact in words.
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

/// Render `AttentionEvent` to the JSON shape `cairn watch` returns.
///
/// Compatible with the prior shape (`actionable`/`resolved`/`pending`) and
/// additively carries the typed `fact` block. Existing consumers that ignore
/// unknown fields keep working.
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

/// Best-effort: resolve the most recent unanswered question's URI for an issue.
///
/// Shared with `mcp::handlers::watch` so the watch handler can fall back to a
/// synthetic event when waking up from a `Lagged` recovery — the same shape it
/// uses in the catch-up path. Parent-aware the way a job's home is: a sub-agent
/// task's question nests under its parent node
/// (`.../{parent}/task/{task}/questions/{seg}`) so the URI resolves, while a
/// workflow, a child job addressed as a node, keeps the flat node form.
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

/// Best-effort: resolve the most-recent pending permission request's URI for an
/// issue, addressed by `(executions.seq, job uri_segment, permission
/// uri_segment)` — the same `permissions/{segment}` path the resource patch
/// accepts. Lets a `needs_authorization` idle / child-attention fact point at
/// the answerable permission segment (e.g. `.../builder/permissions/perm-5`)
/// instead of the bare issue URI, so a handler can go straight to the decision
/// patch with no enumeration read of the collection.
async fn pending_permission_uri(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
) -> Option<String> {
    // Parent-aware: a sub-agent task's pending permission nests under the parent
    // node (`.../{parent}/task/{task}/permissions/{seg}`) so the URI resolves; a
    // top-level node uses the flat node permission URI (issue #143).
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

/// Best-effort: resolve the blocked node's detail URI for an issue.
///
/// A blocked node is an agent **job** whose gated artifact waits on its
/// approver, by the census's rule (`cairn_db::pending_approval_artifact_sql!`,
/// so a planner still running a turn counts; resolve to that artifact's URI),
/// a blocked **action_run** — notably a `pr` node awaiting merge/close,
/// whose detail URI is the bare node `cairn://p/proj/N/EXEC/pr` (no artifact
/// name: the PR *is* the node's content) — or a **condition** that blocked and
/// routed nowhere. A condition has no node URI of its own, so it resolves to
/// its execution resource, whose `## conditions` section carries the reason and
/// the write that re-evaluates it. Picks the most-recently-created blocked
/// owner across all three, addressing jobs and action runs by
/// `(executions.seq, uri_segment)` — the same key the node-tree emits and the
/// read resolver accepts (CAIRN-1222).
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
                // Most-recent job whose gated artifact waits on its approver,
                // with the pending artifact's name. The rule is the one the
                // issue's NeedsApproval projection counts by, and it admits only
                // top-level jobs. Within a job, versions are chain-local, so
                // the pending chain is chosen as the census chooses it: newest
                // write first, then version.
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

                // Most-recent blocked action_run (e.g. a `pr` node).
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

                // Most-recent condition still routed nowhere, in a live
                // execution: the same predicates as the issue's NeedsApproval
                // projection and the execution status.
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

                // Pick the most-recently-created blocked owner across all three.
                // On a tie the action run wins over the job, then the condition
                // over both, matching the order the owners can arise in.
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
        // Bare node URI — the pr action node has no artifact name.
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

/// An open PR work product for an issue, resolved to the producing node's `/pr`
/// artifact URI plus the `merge_requests` row's `updated_at`.
///
/// `updated_at` lets cursor-gated callers (the `watch` catch-up read) decide
/// whether the PR work is newer than what the driver has already seen.
#[derive(Debug, Clone)]
pub struct OpenPrWork {
    detail_uri: String,
    updated_at: i64,
}

/// Best-effort: resolve the open PR work product for an issue.
///
/// An open `merge_requests` row *is* a PR the driver may need to act on, even
/// when the attention projection is still `None` (GitHub mergeability / check /
/// review state is unknown right after the PR is opened). Prefers the PR linked
/// to `job_hint` — the builder whose turn just ended — so the URI points at that
/// builder's `/pr`; otherwise takes the most-recently-updated open PR. Resolves
/// the producing node's `/pr` node-artifact URI from the producing job's latest
/// artifact, falling back to the generic `/artifact` alias when that job has no
/// artifact row yet.
async fn open_pr_work_for_issue(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
    job_hint: Option<&str>,
) -> Option<OpenPrWork> {
    let issue_id = issue_id.to_string();
    // Empty sentinel never matches a real job id, so a `None` hint simply leaves
    // ordering to `updated_at` (the CASE evaluates to 1 for every row).
    let job_hint = job_hint.unwrap_or("").to_string();
    #[allow(clippy::type_complexity)]
    let resolved: Option<(i64, String, Option<String>, Option<String>, i64)> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            let job_hint = job_hint.clone();
            Box::pin(async move {
                // No artifact_type filter: the stored type is the producing
                // node's schema *name* (e.g. "pr"), not a fixed string, so the
                // producing job's latest artifact (its `/pr`) is the right one.
                // Mirrors `blocked_node_artifact_uri`'s untyped join.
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

/// A typed idle fact plus the cursor (`updated_at`) to stamp on the event the
/// caller emits.
///
/// The cursor matters for the open-PR none-attention case: it is the
/// `merge_request`'s `updated_at` (PR-creation time), strictly fresher than any
/// pre-PR `issue.updated_at`. That keeps the live wake past a watcher's cursor
/// gate even when the post-create refresh + recompute was skipped or failed
/// (the refresh is deliberately non-fatal, and `gh`'s auth differs from Cairn's
/// GitHub App, so a successful `gh pr create` can be paired with a failing
/// refresh). It also matches the cursor the watch catch-up read uses for the
/// same fact, so the live and catch-up paths never disagree. For every other
/// case the cursor is the issue projection's `updated_at`.
#[derive(Debug, Clone)]
pub struct IdleFact {
    pub fact: AttentionFact,
    pub updated_at: i64,
}

/// Build the typed idle fact (and its cursor) for an issue whose agent just went
/// idle (a turn ended) or that hit a boundary wake. Returns `None` when there is
/// nothing for the driver to act on.
///
/// Ordering, highest priority first:
/// 1. terminal status -> `Resolved` (cursor: issue `updated_at`)
/// 2. non-`None` attention -> `AgentIdleWithWork` with the attention-specific
///    detail URI (question / pending permission / blocked artifact), falling
///    back to the issue URI when none resolves (cursor: issue `updated_at` — a
///    non-None attention always implies a recompute bumped it)
/// 3. otherwise -> `None` (idle, nothing pending)
///
/// `job_hint` biases the open-PR lookup toward a specific producing job (the
/// builder whose turn just terminalized) so the detail URI points at its `/pr`.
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
        // Attention-specific gate URI: a pending question or a blocked pre-PR
        // artifact. When neither resolves — e.g. the gate is a PR already
        // awaiting review, whose producing job is complete rather than blocked
        // — fall back to the open-PR work product so the detail URI points at
        // the producing `/pr` rather than the bare issue.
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
    // attention == None: not actionable by projection, but a freshly-opened PR
    // (its GitHub mergeability/check/review state still unknown, so the
    // projection deliberately stays None) is real work the driver must act on.
    // Carry the merge_request's updated_at — strictly fresher than a stale
    // issue.updated_at when the post-create recompute was skipped or failed.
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

/// Read an issue's `(project_key, number, attention, status, updated_at)` in
/// one query, used by emit sites that hold only an `issue_id`.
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

/// Snapshot of the bits of an issue's projection an emit site needs.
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

/// Resolve a `(issue_id, IssueAttentionContext)` from `(project_key, number)`.
/// Used by emit sites that hold URI coordinates but not the internal id.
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

    /// A blocked condition surfaces like any other blocked owner, addressed at
    /// the execution resource that names it and carries its re-evaluate write.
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

    /// A planner still running a turn while its plan waits is the issue's
    /// approval owner, addressed at the plan itself rather than the bare issue.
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

        // A resume gate parked after the terminal plan's third version: its
        // version number is lower, but it is the newer write, and the census
        // shows it, so the wake points at it too.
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
            "cairn://p/cairn/7/1/planner/proposal"
        );
    }

    /// An issue stewarding an upstream PR reads `complete` between rounds: its
    /// round finished and it has no `merge_requests` row, because the PR is
    /// upstream's, not one Cairn opened. `complete` is not terminal and carries
    /// no attention, so no fact (and no notice that could read as finished)
    /// reaches its filer or parent until upstream merges or closes the PR.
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
