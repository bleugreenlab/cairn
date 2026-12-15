//! Attention push-queue operations (CAIRN-1880, slice A of the attention/wake
//! rebuild — see `docs/attention-redesign.md`).
//!
//! One delivery queue per agent. Everything that reaches an agent from *outside
//! its own turn* is a **push**: a row in `attention_pushes` carrying a
//! `recipient` (the watcher job), a `content_ref` (the URI of the underlying
//! resolvable thing), a `wake` level (`passive`/`wake`/`interrupt`), a
//! `boundary` (`event`/`turn`), and a `key` for supersession.
//!
//! Supersession is by `(recipient, key)` among *undelivered* rows: a newer push
//! with the same key replaces an older undelivered one in place ([`push`]),
//! keeping its id and incrementing its `generation`. A push is **delivered**
//! the instant a durable event carries it, recorded by stamping
//! `delivered_event_id` ([`stamp_delivered_conn`], first-writer-wins under the
//! NULL guard, and only at the generation that was rendered: see
//! [`PushReceipt`]). A delivered row leaves the partial unique index, so a later
//! same-key push starts a fresh row.
//!
//! At drain a push is skipped if its referent already resolved
//! ([`lazy_resolve_live`]): the **key prefix** selects which referent table to
//! check (`review:`/`question:`/`permission:`), reusing the same resolution
//! columns the legacy delivery path checks. `catchup:`/`direct:`/`resolved:` and
//! any other prefix are informational and never skip.
//!
/// Push source for a child that has stopped making progress.
pub const CHILD_STALL_PUSH_PREFIX: &str = "child-stalled";
/// Push source for a child whose one automatic resume after a host restart did
/// not take. The key suffix is the child NODE uri, not its issue uri: each node
/// on an issue is its own episode, and two sharing a key would overwrite each
/// other's fingerprint and re-wake the parent on every sweep.
pub const CHILD_UNRESUMED_PUSH_PREFIX: &str = "child-unresumed";
/// Push source for a child node that is marked running while nothing owns its
/// next transition, and which Cairn could not continue on its own (cairn/6189).
/// Keyed by the child NODE uri, for the same reason as
/// [`CHILD_UNRESUMED_PUSH_PREFIX`].
pub const CHILD_UNOWNED_PUSH_PREFIX: &str = "child-unowned";
/// Push source for a child recipe node marked idle without handoff: a work
/// turn ended without its terminal artifact, Cairn steered it once, and the
/// next turn ended without it too (cairn/8038). Keyed by the child NODE uri,
/// for the same reason as [`CHILD_UNRESUMED_PUSH_PREFIX`].
pub const CHILD_UNHANDED_PUSH_PREFIX: &str = "child-unhanded";
/// Push source for a child node's run batch that no machine has taken long
/// after the child itself was told (tenet 1548 rung 3). Keyed by the batch's
/// address under the child node (`child-unplaced:{node}/batches/{n}`), which
/// reduces to the child's issue for mutes like every other child fact, and
/// fingerprinted on the batch's request id.
pub const CHILD_UNPLACED_PUSH_PREFIX: &str = "child-unplaced";

use std::collections::{HashMap, HashSet};

use cairn_db::sql::placeholders;
use cairn_db::turso::{params, Value};
use cairn_uri::{parse_uri, CairnResource};
use uuid::Uuid;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

pub use cairn_domain::Wake;

pub use cairn_db::push_keys::{
    direct_message_id_from_key, direct_push_key, input_message_id_from_key,
    operator_message_id_from_key, DirectTrigger,
};

/// Build the durable wake-card payload from the owning database. Question and
/// permission push keys carry their canonical ask URI, which remains precise
/// even though `content_ref` intentionally points at the issue-level context.
/// Looking up receipts here preserves an answer that races with delivery after
/// the push was selected but before its carrying event was rendered.
pub async fn push_event_content_json_with_resolutions(
    db: &LocalDb,
    pushes: &[Push],
    resolved: &str,
) -> DbResult<String> {
    let mut resolutions = std::collections::HashMap::new();
    for push in pushes {
        let Some((kind, ask_ref)) = push.key.split_once(':') else {
            continue;
        };
        if !matches!(kind, "question" | "permission") {
            continue;
        }
        if let Some(receipt) = resolution_receipt_for_ask(db, ask_ref).await? {
            resolutions.insert(ask_ref.to_string(), receipt);
        }
    }

    let mut value: serde_json::Value = serde_json::from_str(
        &pushes_to_briefing_json_with_resolutions(pushes, &resolutions),
    )
    .unwrap_or_else(|_| serde_json::json!({ "active": [], "catchup": [] }));
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "resolved".into(),
            serde_json::Value::String(resolved.into()),
        );
    }
    Ok(value.to_string())
}

async fn resolution_receipt_for_ask(
    db: &LocalDb,
    ask_ref: &str,
) -> DbResult<Option<cairn_db::models::ResolutionReceipt>> {
    let Some(resource) = parse_uri(ask_ref) else {
        return Ok(None);
    };
    let (table, project, number, exec_seq, node, task, segment) = match resource {
        CairnResource::NodeQuestion {
            project,
            number,
            exec_seq,
            node_id,
            segment,
        } => ("prompts", project, number, exec_seq, node_id, None, segment),
        CairnResource::TaskQuestion {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            segment,
        } => (
            "prompts",
            project,
            number,
            exec_seq,
            node_id,
            Some(task_name),
            segment,
        ),
        CairnResource::NodePermission {
            project,
            number,
            exec_seq,
            node_id,
            segment,
        } => (
            "permission_requests",
            project,
            number,
            exec_seq,
            node_id,
            None,
            segment,
        ),
        CairnResource::TaskPermission {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            segment,
        } => (
            "permission_requests",
            project,
            number,
            exec_seq,
            node_id,
            Some(task_name),
            segment,
        ),
        _ => return Ok(None),
    };
    db.read(|conn| {
        Box::pin(async move {
            let target_node = task.as_deref().unwrap_or(&node);
            let parent_node = task.as_ref().map(|_| node.as_str());
            let sql = format!(
                "SELECT a.resolution_id, a.resolution_surface, a.resolution_provider, \
                    a.resolution_conversation, a.resolution_actor, \
                    COALESCE(a.{resolved_column}, a.created_at) \
             FROM {table} a \
             JOIN runs r ON r.id=a.run_id \
             JOIN jobs j ON j.id=COALESCE(a.job_id, r.job_id) \
             JOIN executions e ON e.id=j.execution_id \
             JOIN issues i ON i.id=COALESCE(j.issue_id, r.issue_id) \
             JOIN projects p ON p.id=i.project_id \
             LEFT JOIN jobs parent ON parent.id=j.parent_job_id \
             WHERE p.key=?1 AND i.number=?2 AND e.seq=?3 \
               AND j.uri_segment=?4 AND a.uri_segment=?5 \
               AND (?6 IS NULL OR parent.uri_segment=?6) LIMIT 1",
                resolved_column = if table == "prompts" {
                    "answered_at"
                } else {
                    "responded_at"
                },
            );
            let mut rows = conn
                .query(
                    &sql,
                    params![
                        project,
                        number as i64,
                        exec_seq as i64,
                        target_node,
                        segment,
                        parent_node
                    ],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(surface) = row.opt_text(1)? else {
                return Ok(None);
            };
            Ok(Some(cairn_db::models::ResolutionReceipt {
                id: row.opt_text(0)?,
                surface,
                provider: row.opt_text(2)?,
                conversation: row.opt_text(3)?,
                actor: row.opt_text(4)?,
                resolved_at: row.i64(5)?,
            }))
        })
    })
    .await
}

/// Boundary: where a push lands on a *busy* agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    /// Next tool-call return.
    Event,
    /// Turn end.
    Turn,
}

impl Boundary {
    pub fn as_str(self) -> &'static str {
        match self {
            Boundary::Event => "event",
            Boundary::Turn => "turn",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "event" => Some(Boundary::Event),
            "turn" => Some(Boundary::Turn),
            _ => None,
        }
    }
}

/// One queued push.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Push {
    pub id: String,
    pub recipient: String,
    pub content_ref: String,
    pub wake: Wake,
    pub boundary: Boundary,
    pub key: String,
    pub created_at: i64,
    /// `None` = undelivered. When set, the durable event that sealed delivery.
    pub delivered_event_id: Option<String>,
    /// 1 on insert, incremented by every in-place supersession. The content a
    /// reader rendered is the content of this generation; see [`PushReceipt`].
    pub generation: i64,
}

/// What a delivery rendered: a push row, and the generation of it that was read.
///
/// A same-key push supersedes an undelivered row in place, keeping its id and
/// bumping `generation`, so an id alone cannot say whether the row still holds
/// what a drainer showed the agent. The delivery stamp is guarded on the pair:
/// a row that moved on after it was read is left pending, carrying the newer
/// content to the next drain, rather than sealed as delivered with text no
/// agent saw. The id stays stable because callers hold it and because it is
/// the coalescing identity; the generation answers the separate receipt
/// question.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushReceipt {
    pub id: String,
    pub generation: i64,
}

impl From<&Push> for PushReceipt {
    fn from(push: &Push) -> Self {
        Self {
            id: push.id.clone(),
            generation: push.generation,
        }
    }
}

pub fn now_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

fn push_from_row(row: &cairn_db::turso::Row) -> DbResult<Push> {
    push_from_row_offset(row, 0)
}

/// [`push_from_row`] for a query that selects the push's nine columns starting
/// at `base` rather than at zero — the retirement backfill selects `rowid`
/// first, because its keyset walk needs it.
pub fn push_from_row_offset(row: &cairn_db::turso::Row, base: usize) -> DbResult<Push> {
    let wake = row.text(base + 3)?;
    let boundary = row.text(base + 4)?;
    Ok(Push {
        id: row.text(base)?,
        recipient: row.text(base + 1)?,
        content_ref: row.text(base + 2)?,
        wake: Wake::from_db(&wake)
            .ok_or_else(|| DbError::Row(format!("invalid push wake: {wake}")))?,
        boundary: Boundary::from_db(&boundary)
            .ok_or_else(|| DbError::Row(format!("invalid push boundary: {boundary}")))?,
        key: row.text(base + 5)?,
        created_at: row.i64(base + 6)?,
        delivered_event_id: row.opt_text(base + 7)?,
        generation: row.i64(base + 8)?,
    })
}

/// Human-facing reminder line for a drained push. The CLI wraps it in a
/// `<system-reminder>` block at the transport edge. Until creators carry inline
/// content (slices B–D) the line references the push's `content_ref` and wake
/// level; that is enough for the agent to follow the ref to the live referent.
/// Immutable placement text travels with the push, so a receipt cannot
/// acknowledge a newer summary rendered from mutable queue state.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueuePlacementSummary {
    pub job_id: String,
    pub generation: i64,
    /// Non-placement notes; placement facts carry their own identities.
    pub text: String,
    #[serde(default)]
    pub placements: std::collections::BTreeMap<String, QueuePlacement>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QueuePlacement {
    pub reference: String,
    pub position: usize,
}

impl QueuePlacementSummary {
    pub fn render_text(&self) -> String {
        self.placements
            .values()
            .map(|entry| format!("{}: queued {}", entry.reference, entry.position))
            .chain((!self.text.is_empty()).then(|| self.text.clone()))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

pub const QUEUE_PLACEMENT_PREFIX: &str = "queue-placement:";

/// A push that is context for its agent alone: a queue-placement note is a
/// passive scheduling fact the agent reads with its next delivery, and nothing
/// the operator could act on, so no operator surface (wake card, pending card)
/// shows it.
pub fn push_is_agent_only(push: &Push) -> bool {
    push.key.starts_with(QUEUE_PLACEMENT_PREFIX)
}

/// The push key's kind prefix: everything before the first `:`.
pub fn push_prefix(key: &str) -> &str {
    key.split_once(':').map_or(key, |(prefix, _)| prefix)
}

/// The push's `content_ref` when it is an address a surface can link to (a
/// resolvable cairn:// URI or an http(s) URL); `None` when it is inline
/// content such as a serialized summary or prose.
pub fn push_address(push: &Push) -> Option<&str> {
    let reference = push.content_ref.as_str();
    let addressable = if reference.starts_with("cairn://") {
        parse_uri(reference).is_some()
    } else {
        url::Url::parse(reference)
            .is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.host_str().is_some())
    };
    addressable.then_some(reference)
}

pub fn queue_placement_summary(push: &Push) -> Option<QueuePlacementSummary> {
    push.key.starts_with(QUEUE_PLACEMENT_PREFIX).then_some(())?;
    serde_json::from_str(&push.content_ref).ok()
}

/// Seed projection without carrying-event acknowledgement. The shared live
/// drain can retire stale facts, but composing a seed never consumes live ones.
pub async fn pending_queue_placement_text(db: &LocalDb, recipient: &str) -> DbResult<String> {
    let pushes = list_pending_live(db, recipient).await?;
    Ok(pushes
        .iter()
        .filter_map(queue_placement_summary)
        .map(|summary| summary.render_text())
        .collect::<Vec<_>>()
        .join("\n"))
}

pub fn render_push(push: &Push) -> String {
    if let Some(summary) = queue_placement_summary(push) {
        return format!(
            "Queue placement update (passive): {}",
            summary.render_text()
        );
    }
    format!(
        "Attention update ({}): {}",
        push.wake.as_str(),
        push.content_ref
    )
}

/// Render drained pushes as the `attention:briefing` event payload the frontend
/// wake-card formatter consumes (CAIRN-1891): `{active, catchup}` arrays of
/// `{kind, headline, uri}` items, the same shape the legacy attention briefing
/// emits, so a delivered wake renders through the one wake-card path instead of a
/// raw text line. Rousing (`wake`/`interrupt`) pushes are `active`; passive
/// ride-along pushes are `catchup`. Agent-only placements are omitted.
/// `uri` is an address-valued `content_ref`, which the
/// card's resource link opens for the full resolved content. The agent's prompt
/// still receives the resolved markdown separately ([`render_pushes_resolved`] in
/// `attention_delivery`); this is the UI record.
///
/// A kind's headline is the human sentence an operator surface shows for it.
/// A kind with none (`None`) has nothing written for a person yet: the
/// operator's pending-delivery stack leaves it out, so a kind becomes
/// operator-visible by gaining a row here. Kinds deliberately absent are
/// agent bookkeeping: `queue-placement` notes, `call-recovery` job lists, and
/// the passive `main-cadence-bout` all-clear.
pub fn push_kind_headline(prefix: &str) -> Option<(&'static str, &'static str)> {
    Some(match prefix {
        "review" => ("review", "Work product ready for review"),
        "question" => ("question", "Question awaiting an answer"),
        "permission" => ("permission", "Permission awaiting a decision"),
        "catchup" => ("catch-up", "New chat to catch up on"),
        "direct" => ("message", "Direct message"),
        "schedule" => ("schedule", "Scheduled wake"),
        "automation" => ("automation", "Thread automation started failing"),
        "condition" => ("condition", "Wake condition fired"),
        "gate" => ("gate", "A gate was foreclosed"),
        "tenet-verdict" => ("tenet-verdict", "Tenet answered"),
        "tenet-contradiction" => ("tenet-contradiction", "Tenet contradicted by evidence"),
        "resolved" => ("resolved", "Issue resolved"),
        "tasks" => ("tasks", "Tasks need attention"),
        "turn-checks" => ("checks", "Turn-end check results"),
        "turn-checks-held" => ("checks", "Turn-end checks held by a main compile break"),
        "handoff-checks" => ("checks", "Handoff check result"),
        "turn-checks-infrastructure" => ("checks", "A child's check lanes failed to run"),
        CHILD_STALL_PUSH_PREFIX => ("child", "A child node has no viable session"),
        CHILD_UNRESUMED_PUSH_PREFIX => ("child", "A child's restart resume did not take"),
        CHILD_UNOWNED_PUSH_PREFIX => ("child", "A child is stuck with nothing running it"),
        CHILD_UNHANDED_PUSH_PREFIX => ("child", "A child stopped without handing off"),
        CHILD_UNPLACED_PUSH_PREFIX => ("child", "A child's run batch is not being placed"),
        "child-safety" => ("child", "A child node paused for safety"),
        "queue" => ("queue", "Held work started or moved by someone else"),
        "measure" => ("measure", "Measurement settled"),
        "ask-condition" => ("condition", "A deferred ask's condition settled"),
        "service-failed" => ("service", "A service stopped after failing"),
        "service-schedule" => ("service", "A scheduled service call keeps failing"),
        _ => return None,
    })
}

fn push_has_briefing_item(push: &Push) -> bool {
    !push_is_agent_only(push) && push_address(push).is_some()
}

/// Keep the carrying receipt durable even when no operator-facing item remains.
pub fn push_event_type(content: &str) -> &'static str {
    let visible = serde_json::from_str::<serde_json::Value>(content)
        .ok()
        .is_some_and(|value| {
            ["active", "catchup"].iter().any(|key| {
                value[*key]
                    .as_array()
                    .is_some_and(|items| !items.is_empty())
            })
        });
    if visible {
        "attention:briefing"
    } else {
        "attention:delivery"
    }
}

pub fn pushes_to_briefing_json(pushes: &[Push]) -> String {
    pushes_to_briefing_json_with_resolutions(pushes, &std::collections::HashMap::new())
}

/// Structured wake projection for completed asks. Pending pushes continue to
/// use the receipt-free shape; callers that have observed completion attach the
/// canonical persisted receipt by referent URI.
pub fn pushes_to_briefing_json_with_resolutions(
    pushes: &[Push],
    resolutions: &std::collections::HashMap<String, cairn_db::models::ResolutionReceipt>,
) -> String {
    let mut active = Vec::new();
    let mut catchup = Vec::new();
    for (ordinal, push) in pushes.iter().enumerate() {
        if !push_has_briefing_item(push) {
            continue;
        }
        let prefix = push_prefix(&push.key);
        let (kind, headline) = push_kind_headline(prefix).unwrap_or((prefix, "Attention update"));
        let mut item = serde_json::json!({
            "kind": kind,
            "headline": headline,
            "uri": push.content_ref,
            "ordinal": ordinal,
        });
        let ask_ref = push.key.split_once(':').map(|(_, value)| value);
        if let Some(resolution) = ask_ref.and_then(|reference| resolutions.get(reference)) {
            item["resolution"] = serde_json::to_value(resolution).unwrap_or_default();
        }
        if push.wake == Wake::Passive {
            catchup.push(item);
        } else {
            active.push(item);
        }
    }
    serde_json::json!({ "active": active, "catchup": catchup }).to_string()
}

/// Like [`pushes_to_briefing_json`] but also carries the `resolved` markdown the
/// agent received, so the transcript detail modal can show the full content
/// rather than only the resource refs (CAIRN-1891). The frontend wake card reads
/// `active`/`catchup` and ignores `resolved`; the detail modal reads `resolved`.
pub fn push_event_content_json(pushes: &[Push], resolved: &str) -> String {
    let mut value: serde_json::Value = serde_json::from_str(&pushes_to_briefing_json(pushes))
        .unwrap_or_else(|_| serde_json::json!({ "active": [], "catchup": [] }));
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            "resolved".to_string(),
            serde_json::Value::String(resolved.to_string()),
        );
    }
    value.to_string()
}

/// Join the rendered text of several pushes into one block, or `None` when the
/// slice is empty (so callers can fold it into an optional prompt section).
pub fn render_pushes(pushes: &[Push]) -> Option<String> {
    if pushes.is_empty() {
        return None;
    }
    Some(
        pushes
            .iter()
            .map(render_push)
            .collect::<Vec<_>>()
            .join("\n\n"),
    )
}

/// Insert a push, superseding any existing **undelivered** push with the same
/// `(recipient, key)` in place. Returns the id of the resulting undelivered row
/// (on supersession this is the pre-existing row's id, not the discarded
/// freshly-generated one) and the **effective** wake the row was created with —
/// which may be `Passive` even though `Wake` was requested, when the recipient
/// has muted the push's source (see [`push_with_fingerprint`]). Callers key
/// their nudge decision off the effective wake via [`Wake::wakes_idle`].
pub async fn has_push_identity(db: &LocalDb, recipient: &str, key: &str) -> DbResult<bool> {
    let recipient = recipient.to_string();
    let key = cairn_uri::canonicalize_uri_identity(key);
    db.read(|conn| {
        let recipient = recipient.clone();
        let key = key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM attention_pushes WHERE recipient=?1 AND key=?2 LIMIT 1",
                    params![recipient.as_str(), key.as_str()],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
}

pub async fn push(
    db: &LocalDb,
    recipient: &str,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
) -> DbResult<(String, Wake)> {
    push_with_fingerprint(db, recipient, content_ref, wake, boundary, key, None).await
}

/// Downgrade an issue- or checks-sourced push to `Passive` when the recipient
/// holds an active **mute** on that source.
/// This is the creation-time sibling of [`lazy_resolve_live`]'s drain-time issue
/// resolution: applying it centrally in [`push_with_fingerprint`] makes the
/// muted-source bug-class structural — no push creator on a recognized source
/// can forget to
/// consult mute. The subject issue URI is the push key's suffix
/// (`{prefix}:{issue_uri}`), which is exactly the `source_ref` an issue
/// subscription stores, so no DB lookup of the issue is needed. Non-`Wake`
/// levels (`Passive` already lowest, `Interrupt` never downgraded) and non-issue
/// prefixes (`catchup` / `direct`) short-circuit without a query. A
/// `turn-checks` suffix is already the canonical checks URI stored by a
/// `kind:"checks"` mute.
/// A direct's source is its sender (peer/user axis), not the subject URI, so the
/// direct creator applies the same [`crate::wakes::mute_downgrade`]
/// rule explicitly at its own site rather than here.
pub(crate) async fn source_mute_downgrade(
    db: &LocalDb,
    recipient: &str,
    key: &str,
    requested: Wake,
) -> DbResult<Wake> {
    if requested != Wake::Wake {
        return Ok(requested);
    }
    let Some((prefix, source_uri)) = key.split_once(':') else {
        return Ok(requested);
    };
    let (source_kind, fact_kind) = match prefix {
        "review" | "question" | "permission" | "resolved" => (SOURCE_KIND_ISSUE, prefix),
        "turn-checks" => ("condition", "checks_settled"),
        // A stalled child is an issue-sourced fact whose key suffix is the child
        // issue URI, so a parent that muted that child takes the same passive
        // ride-along it takes for every other fact from it (CAIRN-4609).
        crate::push::CHILD_STALL_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_STALLED)
        }
        crate::push::CHILD_UNRESUMED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNRESUMED)
        }
        crate::push::CHILD_UNOWNED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNOWNED)
        }
        crate::push::CHILD_UNHANDED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNHANDED)
        }
        crate::push::CHILD_UNPLACED_PUSH_PREFIX => {
            (SOURCE_KIND_ISSUE, crate::wakes::FACT_KIND_CHILD_UNPLACED)
        }
        _ => return Ok(requested),
    };
    // An issue-sourced key is matched against an issue subscription's own
    // `source_ref`, so the suffix has to be REDUCED to the issue URI rather than
    // used as it stands. This used to pass the suffix straight through, on the
    // belief that every issue-sourced key carried the issue URI. That holds for
    // `review:` / `resolved:` / `child-stalled:`. It does NOT hold for
    // `question:` / `permission:`, whose suffix is the ASK's own URI, several
    // segments deeper -- and no issue subscription's `source_ref` can ever equal
    // it, so the mute could not match and a parent that had muted a child was
    // still woken by every question and permission that child raised
    // (CAIRN-4732).
    let source_ref = if source_kind == SOURCE_KIND_ISSUE {
        // A key whose suffix names no issue is one this rule has no opinion
        // about; leaving the wake alone is the same fail-open every other arm of
        // the attention predicates takes.
        match issue_uri_of_push_key(key) {
            Some(issue_uri) => issue_uri,
            None => return Ok(requested),
        }
    } else {
        source_uri.to_string()
    };
    crate::wakes::mute_downgrade(
        db,
        recipient,
        source_kind,
        Some(source_ref.as_str()),
        fact_kind,
        requested,
    )
    .await
    .map_err(DbError::Row)
}

/// The wake-subscription source kind an issue-sourced push is matched against.
const SOURCE_KIND_ISSUE: &str = "issue";

/// The issue URI an issue-sourced push key is scoped to.
///
/// Both halves of "muted" read this. [`source_mute_downgrade`] asks it when
/// deciding whether a NEW push is a rousing wake or a ride-along;
/// [`asks_held_by_agent`] asks it when deciding whether an existing holder has
/// stood down. They have to reduce a key the same way, or the creator and the
/// router disagree about the same recipient and the same child -- one treating a
/// muted parent as a live watcher while the other treats the mute as a hand-off
/// to the operator, so the ask reaches neither.
///
/// `None` when the suffix names no issue. Every caller reads that as "no
/// opinion" rather than as a negative.
fn issue_uri_of_push_key(key: &str) -> Option<String> {
    let (_, suffix) = key.split_once(':')?;
    let parsed = parse_uri(suffix)?;
    let project = parsed.project().map(cairn_uri::canonical_project)?;
    Some(cairn_uri::build_issue_uri(&project, parsed.issue_number()?))
}

/// Like [`push`], but stamps a `fingerprint` — a lightweight content key of the
/// underlying state — on the row. Content-state creators compare it with
/// [`latest_push_fingerprint`] to skip unchanged state. Review creators use
/// [`push_review_with_fingerprint`] instead, which also guards issue status.
pub async fn push_with_fingerprint(
    db: &LocalDb,
    recipient: &str,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
    fingerprint: Option<&str>,
) -> DbResult<(String, Wake)> {
    // Consult mute centrally for recognized source prefixes; a muted source's `Wake`
    // becomes `Passive` so the row is created as a ride-along rather than a
    // rousing wake (CAIRN-1900). The effective wake is returned so the caller
    // skips nudging a downgraded recipient.
    let wake = source_mute_downgrade(db, recipient, key, wake).await?;
    let recipient = recipient.to_string();
    let content_ref = cairn_uri::canonicalize_uri_identity(content_ref);
    let key = cairn_uri::canonicalize_uri_identity(key);
    let fingerprint = fingerprint.map(|s| s.to_string());
    db.write(|conn| {
        let recipient = recipient.clone();
        let content_ref = content_ref.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            push_fingerprinted_conn(
                conn,
                &recipient,
                &content_ref,
                wake,
                boundary,
                &key,
                fingerprint.as_deref(),
                false,
            )
            .await?
            .ok_or_else(|| DbError::Row("push unexpectedly deduplicated".into()))
        })
    })
    .await
}

/// Mint a review only while its issue is unresolved. Every review-readiness
/// edge uses this write; a stale caller context cannot authorize the insert.
/// Returns None when the issue is missing, merged, or closed.
pub async fn push_review_with_fingerprint(
    db: &LocalDb,
    issue_id: &str,
    recipient: &str,
    content_ref: &str,
    key: &str,
    fingerprint: &str,
) -> DbResult<Option<(String, Wake)>> {
    let wake = source_mute_downgrade(db, recipient, key, Wake::Wake).await?;
    let issue_id = issue_id.to_string();
    let recipient = recipient.to_string();
    let content_ref = content_ref.to_string();
    let key = key.to_string();
    let fingerprint = fingerprint.to_string();
    db.write(|conn| {
        let issue_id = issue_id.clone();
        let recipient = recipient.clone();
        let content_ref = content_ref.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            let eligible = review_issue_eligible_conn(conn, &issue_id).await?;
            if eligible == 0 {
                return Ok(None);
            }
            push_fingerprinted_conn(
                conn,
                &recipient,
                &content_ref,
                wake,
                Boundary::Event,
                &key,
                Some(&fingerprint),
                false,
            )
            .await
        })
    })
    .await
}

pub(crate) async fn review_issue_eligible_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<u64> {
    // BEGIN CONCURRENT reads do not conflict with resolution. Touch the
    // same issue row resolution writes so one loses and retries: either
    // resolution retires our earlier push, or we see its terminal status.
    Ok(conn
        .execute(
            concat!(
                "UPDATE issues SET status = status
          WHERE id = ?1 AND status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            (issue_id,),
        )
        .await?)
}

/// Insert or supersede a push using the caller's transaction. With deduplication,
/// an identical fingerprint in pending OR delivered history is a no-op.
#[allow(clippy::too_many_arguments)]
pub async fn push_fingerprinted_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipient: &str,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
    fingerprint: Option<&str>,
    deduplicate: bool,
) -> DbResult<Option<(String, Wake)>> {
    let canonical_content_ref = cairn_uri::canonicalize_uri_identity(content_ref);
    let content_ref = canonical_content_ref.as_str();
    let canonical_key = cairn_uri::canonicalize_uri_identity(key);
    let key = canonical_key.as_str();
    let now = now_ts();
    let id = Uuid::new_v4().to_string();
    if deduplicate {
        let mut rows = conn
            .query(
                "SELECT 1 FROM attention_pushes
             WHERE recipient=?1 AND key=?2 AND fingerprint=?3 LIMIT 1",
                params![recipient, key, fingerprint],
            )
            .await?;
        if rows.next().await?.is_some() {
            return Ok(None);
        }
    }
    // Supersede in place: update the existing undelivered same-key row if
    // one exists, otherwise insert a fresh row. db.write serializes the
    // transaction so the update-then-insert is atomic; the partial unique
    // index on (recipient, key) WHERE delivered_event_id IS NULL guards
    // against a concurrent double-insert. (An ON CONFLICT upsert keyed on
    // that partial index isn't accepted by the Turso SQL parser.) The bumped
    // generation is what tells a drainer that rendered the old content not to
    // stamp this row (see `PushReceipt`).
    let updated = conn
        .execute(
            "UPDATE attention_pushes
                     SET content_ref=?1, wake=?2, boundary=?3, created_at=?4, fingerprint=?5,
                         generation=generation + 1
                     WHERE recipient=?6 AND key=?7
                       AND delivered_event_id IS NULL AND retired_at IS NULL",
            params![
                content_ref,
                wake.as_str(),
                boundary.as_str(),
                now,
                fingerprint,
                recipient,
                key
            ],
        )
        .await?;
    if updated == 0 {
        conn.execute(
            "INSERT INTO attention_pushes
                       (id, recipient, content_ref, wake, boundary, key, created_at, fingerprint)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                id.as_str(),
                recipient,
                content_ref,
                wake.as_str(),
                boundary.as_str(),
                key,
                now,
                fingerprint
            ],
        )
        .await?;
    }
    // The updated row keeps its original id; read back the canonical
    // undelivered row's id (the partial unique index guarantees one).
    let mut rows = conn
        .query(
            "SELECT id FROM attention_pushes
                     WHERE recipient=?1 AND key=?2
                       AND delivered_event_id IS NULL AND retired_at IS NULL
                     LIMIT 1",
            params![recipient, key],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("push row missing after upsert".into()))?;
    Ok(Some((row.text(0)?, wake)))
}

/// The `fingerprint` of the most recent push (delivered OR undelivered) for
/// `(recipient, key)`, newest by insertion order. `created_at` is only second
/// precision, so SQLite's monotonic rowid is the deterministic tie-breaker rather
/// than the random UUID primary key. Outer `None` = no such push exists;
/// `Some(None)` = a push with a NULL fingerprint. Content-state creators
/// use this to skip re-firing unchanged review and terminal-resolution pushes,
/// including after the prior row has already been delivered.
pub async fn latest_push_fingerprint(
    db: &LocalDb,
    recipient: &str,
    key: &str,
) -> DbResult<Option<Option<String>>> {
    let recipient = recipient.to_string();
    let key = key.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        let key = key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT fingerprint FROM attention_pushes
                     WHERE recipient=?1 AND key=?2
                     ORDER BY created_at DESC, rowid DESC
                     LIMIT 1",
                    params![recipient.as_str(), key.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.opt_text(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

/// The order pending pushes drain in: what interrupts, then a direct message
/// sent at `steer`, then everything else, each oldest first. A push row's wake
/// level folds `steer` and `queue` into one value, so a direct's own urgency is
/// read from its message. Without this a steer, which is the sender saying "read
/// this first", landed behind every older queued push at the next resume.
const PENDING_DRAIN_ORDER: &str = "ORDER BY CASE
                         WHEN p.wake = 'interrupt' THEN 0
                         WHEN p.key LIKE 'direct:%' AND (SELECT m.urgency FROM messages m
                              WHERE m.id = substr(p.key, 8)) = 'steer' THEN 1
                         ELSE 2 END,
                       p.created_at ASC, p.id ASC";

/// A recipient's (`?1`) active pending pushes, in [`PENDING_DRAIN_ORDER`],
/// and only those at boundary `?2` when `at_boundary`.
///
/// `delivered_event_id IS NULL AND retired_at IS NULL` is spelled term for
/// term as `idx_attention_pushes_supersede`, the partial index over active
/// pending rows, spells its predicate (migration 0196): Turso substitutes a partial index only when the query's
/// terms imply it, and without one the drain walks every push the recipient
/// ever received.
fn pending_drain_sql(at_boundary: bool) -> String {
    let boundary = if at_boundary { "AND p.boundary=?2" } else { "" };
    format!(
        "SELECT p.id, p.recipient, p.content_ref, p.wake, p.boundary, p.key, p.created_at, p.delivered_event_id, p.generation
           FROM attention_pushes p
          WHERE p.recipient=?1 AND p.delivered_event_id IS NULL AND p.retired_at IS NULL
            {boundary}
          {PENDING_DRAIN_ORDER}"
    )
}

/// All undelivered pushes for a recipient, in [`PENDING_DRAIN_ORDER`]. The
/// general drain primitive; wake/boundary filtering for specific drain sites is
/// a caller concern (see [`pending_at_boundary`] for the per-boundary view).
pub async fn list_pending(db: &LocalDb, recipient: &str) -> DbResult<Vec<Push>> {
    let recipient = recipient.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(pending_drain_sql(false), params![recipient.as_str()])
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(push_from_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
}

/// Undelivered pushes for a recipient at a given boundary, oldest first —
/// **every** wake level, including `passive`. A thin filtered view over
/// [`list_pending`] scoped to one boundary: wake level governs whether an *idle*
/// agent is roused, not whether a push lands at this boundary on an active one.
pub async fn pending_at_boundary(
    db: &LocalDb,
    recipient: &str,
    boundary: Boundary,
) -> DbResult<Vec<Push>> {
    let recipient = recipient.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    pending_drain_sql(true),
                    params![recipient.as_str(), boundary.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(push_from_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
}

/// Undelivered pushes for a recipient that are still **live** (their referent
/// has not resolved), oldest first. The resume-edge drain: both rousing and
/// `passive` ride-along pushes are returned, with [`lazy_resolve_live`] filtering
/// out any whose referent already resolved before the drain.
pub async fn list_pending_live(db: &LocalDb, recipient: &str) -> DbResult<Vec<Push>> {
    retain_live(db, list_pending(db, recipient).await?).await
}

/// Placement facts are checked again at composition, not just publication.
/// Persist the reduced immutable payload before returning its receipt: delivery
/// must acknowledge exactly the subset the agent was shown.
async fn retain_waiting_placements(db: &LocalDb, pushes: Vec<Push>) -> DbResult<Vec<Push>> {
    let ids: Vec<String> = pushes
        .iter()
        .filter_map(queue_placement_summary)
        .flat_map(|summary| summary.placements.into_keys())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty()
        && !pushes
            .iter()
            .filter_map(queue_placement_summary)
            .any(|summary| summary.render_text().is_empty())
    {
        return Ok(pushes);
    }
    let waiting = db
        .read(move |conn| {
            let ids = ids.clone();
            Box::pin(async move {
                let mut waiting = HashSet::new();
                for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                    let sql = format!(
                        concat!(
                            "SELECT e.id FROM executions e WHERE e.id IN ({}) ",
                            "AND e.queue_state='queued' AND ",
                            cairn_db::runnable_execution_status_sql!(),
                            " AND ",
                            cairn_db::live_execution_sql!()
                        ),
                        placeholders(chunk.len())
                    );
                    let mut rows = conn
                        .query(
                            &sql,
                            chunk.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        waiting.insert(row.text(0)?);
                    }
                }
                Ok(waiting)
            })
        })
        .await?;
    let mut out = Vec::new();
    for mut push in pushes {
        let Some(mut summary) = queue_placement_summary(&push) else {
            out.push(push);
            continue;
        };
        let previous = summary.placements.len();
        summary.placements.retain(|id, _| waiting.contains(id));
        let empty = summary.render_text().is_empty();
        if previous == summary.placements.len() && !empty {
            out.push(push);
            continue;
        }
        let content =
            serde_json::to_string(&summary).map_err(|error| DbError::Row(error.to_string()))?;
        let id = push.id.clone();
        let generation = push.generation;
        let updated = db
            .write(move |conn| {
                let id = id.clone();
                let content = content.clone();
                Box::pin(async move {
                    conn.execute(
                        "UPDATE attention_pushes SET content_ref=?1, generation=generation+1,
                     retired_at=CASE WHEN ?2 THEN ?3 ELSE NULL END,
                     retirement_reason=CASE WHEN ?2 THEN 'queue_placement_settled' ELSE NULL END
                     WHERE id=?4 AND generation=?5
                       AND delivered_event_id IS NULL AND retired_at IS NULL",
                        params![content, empty, now_ts(), id, generation],
                    )
                    .await
                    .map_err(DbError::from)
                })
            })
            .await?;
        // Supersession or delivery won the race. Its current payload will be
        // classified by the next drain rather than rendered under this receipt.
        if updated > 0 && !empty {
            push.content_ref =
                serde_json::to_string(&summary).map_err(|error| DbError::Row(error.to_string()))?;
            push.generation += 1;
            out.push(push);
        }
    }
    Ok(out)
}

/// Drop the pushes whose referent already resolved, preserving input order, and
/// retire the ones proved terminal. One batched [`resolve_verdicts`] for the
/// whole set (see its note on why a drain must not resolve row-at-a-time).
async fn retain_live(db: &LocalDb, pushes: Vec<Push>) -> DbResult<Vec<Push>> {
    // This drain is nested in small-stack launch and tool-return paths.
    let pushes = Box::pin(retain_waiting_placements(db, pushes)).await?;
    let verdicts = resolve_verdicts(db, &pushes).await?;
    // Write down what this drain just proved. Retiring here is what makes the
    // queue converge: the same resolution that filters a push out of THIS drain
    // stops it being resolved again in every future one. It costs a write only
    // while there is something to retire, so a settled recipient pays nothing.
    retire_terminal(db, &pushes, &verdicts).await?;
    Ok(pushes
        .into_iter()
        .zip(verdicts)
        .filter_map(|(push, verdict)| verdict.is_live().then_some(push))
        .collect())
}

/// Retire the pushes a drain just proved terminal, returning how many rows this
/// call actually changed. Zero means there was nothing to retire, or another
/// writer got there first — both are ordinary.
///
/// Retirement never sets `delivered_event_id`, never deletes, and never advances
/// a read cursor. It marks a row invisible to delivery and leaves it legible to
/// audit.
///
/// **Losing is correct.** Classification happens outside the write transaction,
/// so between deciding and writing, the row may have been delivered or
/// superseded in place by a fresh push carrying new content. Each update is
/// therefore guarded on the row still being pending AND still being the
/// generation that was classified, the same guard the delivery stamp uses
/// ([`PushReceipt`]). If it moved, this update matches nothing, the row stays
/// pending, and the next drain reclassifies whatever is there now. A delivery or
/// a supersession always wins over a retirement.
pub async fn retire_terminal(
    db: &LocalDb,
    pushes: &[Push],
    verdicts: &[Verdict],
) -> DbResult<usize> {
    retire_resolved(db, pushes, verdicts, RetirementScope::PendingOnly).await
}

/// Which rows a retirement pass is allowed to touch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementScope {
    /// Undelivered rows only — the drains' scope. A delivery racing the drain
    /// must win, because the drain's conclusion was reached before it.
    PendingOnly,
    /// Delivered rows too. For a reader whose population is the OBLIGATION
    /// rather than the queue: the channel router keeps carrying a review until
    /// it resolves, so a delivered row it has proven resolved is finished
    /// garbage rather than a delivery someone might still race. Without this the
    /// delivered set never shrinks — nothing else retires it — and the router's
    /// sweep would grow with the workspace's whole review history.
    IncludingDelivered,
}

pub async fn retire_resolved(
    db: &LocalDb,
    pushes: &[Push],
    verdicts: &[Verdict],
    scope: RetirementScope,
) -> DbResult<usize> {
    let delivered_guard = match scope {
        RetirementScope::PendingOnly => "AND delivered_event_id IS NULL",
        RetirementScope::IncludingDelivered => "",
    };
    let doomed: Vec<(String, i64, &'static str)> = pushes
        .iter()
        .zip(verdicts)
        .filter_map(|(push, verdict)| {
            verdict
                .retirement_reason()
                .map(|reason| (push.id.clone(), push.generation, reason.as_str()))
        })
        .collect();
    if doomed.is_empty() {
        return Ok(0);
    }
    let now = now_ts();
    db.write(move |conn| {
        let doomed = doomed.clone();
        let delivered_guard = delivered_guard;
        Box::pin(async move {
            let sql = format!(
                "UPDATE attention_pushes
                    SET retired_at=?1, retirement_reason=?2
                  WHERE id=?3 {delivered_guard} AND retired_at IS NULL
                    AND generation=?4"
            );
            let mut retired = 0usize;
            for (id, generation, reason) in &doomed {
                let affected = conn
                    .execute(&sql, params![now, *reason, id.as_str(), *generation])
                    .await?;
                retired += affected as usize;
            }
            Ok(retired)
        })
    })
    .await
}

/// Retire every unretired `review:` push naming `issue_uri`, inside the write
/// that resolves the issue, returning how many rows it retired.
///
/// A review push names an issue as awaiting review, and once the issue is merged
/// or closed nothing is. The resolution is the one write that knows the fact, so
/// it records it rather than leaving the rows to a later sweep.
///
/// Delivered rows retire too. Retirement is independent of delivery (0196): a
/// delivered review is still an obligation the channel router carries until it
/// resolves, and a delivered review on a resolved issue is exactly the history
/// that sweep must not keep re-reading. A delivery stamp only ever lands on an
/// unretired row, so this cannot race one into an inconsistent state.
///
/// A reopen does not undo this: a retired row has left the supersede index, so
/// the reopened issue's next review is a new row.
/// Only `review:` keys retire here. A `question:` or `permission:` push on a
/// resolved issue is deliberately `Suspended`, because reopening restores it.
///
/// The reason is `review_resolved`. Naming the resolution itself would widen
/// 0196's CHECK, which needs a rebuild of `attention_pushes`; the issue
/// row already records which resolution it was.
pub async fn retire_reviews_of_resolved_issue_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_uri: &str,
    now: i64,
) -> DbResult<usize> {
    let key = cairn_uri::canonicalize_uri_identity(&format!("review:{issue_uri}"));
    let retired = conn
        .execute(
            "UPDATE attention_pushes
                SET retired_at=?1, retirement_reason=?2
              WHERE \"key\"=?3 AND retired_at IS NULL",
            params![now, RetirementReason::ReviewResolved.as_str(), key.as_str()],
        )
        .await?;
    Ok(retired as usize)
}

/// Undelivered pushes for a recipient at a given boundary that are still
/// **live** — **every** wake level, including `passive`. The busy-agent boundary
/// drain: a thin [`lazy_resolve_live`] filter over [`pending_at_boundary`]. Wake
/// level governs idle-waking, not whether an active agent sees a push, so a
/// passive push rides along at its boundary on an agent that is already running.
pub async fn pending_deliverable_live(
    db: &LocalDb,
    recipient: &str,
    boundary: Boundary,
) -> DbResult<Vec<Push>> {
    retain_live(db, pending_at_boundary(db, recipient, boundary).await?).await
}

/// Whether the recipient has any undelivered *rousing* (`wake`/`interrupt`) push
/// that is still live, regardless of boundary. The idle-flush resume gate's
/// predicate: a rousing push is a reason to wake an idle agent. `passive` pushes
/// are excluded by construction, so they never wake — they only ride along on a
/// resume that happens for some other reason (drained by [`list_pending_live`]).
pub async fn has_pending_waking_live(db: &LocalDb, recipient: &str) -> DbResult<bool> {
    // A push queued before a thread was closed stays pending and auditable, but
    // it is not a reason to resume the session: closure is what suspends
    // delivery, and reopening is what restores it. Filtering at the resume gate
    // rather than deleting the rows is what makes the transition reversible.
    if cairn_db::lineage::is_dormant_thread_session(db, recipient).await {
        return Ok(false);
    }
    let rousing: Vec<Push> = list_pending(db, recipient)
        .await?
        .into_iter()
        .filter(|push| push.wake != Wake::Passive)
        .collect();
    let verdicts = resolve_verdicts(db, &rousing).await?;
    retire_terminal(db, &rousing, &verdicts).await?;
    Ok(verdicts.into_iter().any(Verdict::is_live))
}

/// The keys of a recipient's undelivered *rousing* (`wake`/`interrupt`) pushes,
/// ignoring liveness. Diagnostic only — [`has_pending_waking_live`] is the resume
/// gate; this names the pushes that were present so a decline (they all
/// lazy-resolve dead, or the recipient is self-suspended) can be logged instead
/// of failing silently (CAIRN-2410, the lost coordinator review wake).
pub async fn pending_waking_keys(db: &LocalDb, recipient: &str) -> DbResult<Vec<String>> {
    let pending = list_pending(db, recipient).await?;
    Ok(pending
        .into_iter()
        .filter(|push| push.wake != Wake::Passive)
        .map(|push| push.key)
        .collect())
}

/// Delete an undelivered push by id. Dismissal only applies while the push is
/// still pending; a concurrent delivery that stamps `delivered_event_id` first
/// makes this a no-op.
pub async fn delete_pending_by_id(db: &LocalDb, id: &str) -> DbResult<()> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM attention_pushes
                 WHERE id = ?1 AND delivered_event_id IS NULL AND retired_at IS NULL",
                params![id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

/// Stamp each push's **current** generation delivered by `event_id`,
/// first-writer-wins. Returns the number of rows newly stamped.
///
/// This is the standalone form for a caller that rendered nothing it must hold
/// the row to, so there is no read generation to guard on. A delivery site that
/// rendered a push calls [`stamp_delivered_conn`] with the [`PushReceipt`] it
/// rendered, inside the carrying event's own transaction.
pub async fn stamp_delivered(db: &LocalDb, push_ids: &[String], event_id: &str) -> DbResult<usize> {
    if push_ids.is_empty() {
        return Ok(0);
    }
    let push_ids: Vec<String> = push_ids.to_vec();
    let event_id = event_id.to_string();
    db.write(|conn| {
        let push_ids = push_ids.clone();
        let event_id = event_id.clone();
        Box::pin(async move {
            let receipts = current_receipts_conn(conn, &push_ids).await?;
            stamp_delivered_conn(conn, &receipts, &event_id).await
        })
    })
    .await
}

/// The receipt for each push's current generation, skipping ids with no row.
/// For a caller that holds only ids and renders nothing from them.
pub async fn current_receipts_conn(
    conn: &cairn_db::storage::TrackedConnection,
    push_ids: &[String],
) -> DbResult<Vec<PushReceipt>> {
    let mut receipts = Vec::with_capacity(push_ids.len());
    for id in push_ids {
        let mut rows = conn
            .query(
                "SELECT generation FROM attention_pushes WHERE id=?1",
                params![id.as_str()],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            receipts.push(PushReceipt {
                id: id.clone(),
                generation: row.i64(0)?,
            });
        }
    }
    Ok(receipts)
}

/// Stamp pushes delivered **inside an existing transaction** — the load-bearing
/// atomic delivery seam (`docs/attention-redesign.md` Delivery section). Callers
/// run this in the same `db.write` as the carrying event's `INSERT`, so if the
/// transaction rolls back both the event and the stamp are lost together and the
/// push redelivers. First-writer-wins under the `delivered_event_id IS NULL`
/// guard makes a duplicate stamp a no-op. Returns the number of rows newly
/// stamped.
///
/// Each stamp is also guarded on the generation the caller rendered. A row
/// superseded since it was read is not stamped: the agent received the older
/// text, and the newer generation stays pending to ride the next drain. Sealing
/// it would spend a fact no agent saw, the silent never-wakes failure
/// (CAIRN-2410) arriving through supersession.
pub async fn stamp_delivered_conn(
    conn: &cairn_db::storage::TrackedConnection,
    receipts: &[PushReceipt],
    event_id: &str,
) -> DbResult<usize> {
    let mut stamped = 0usize;
    for receipt in receipts {
        let affected = conn
            .execute(
                "UPDATE attention_pushes SET delivered_event_id=?1
                 WHERE id=?2 AND generation=?3
                   AND delivered_event_id IS NULL AND retired_at IS NULL",
                params![event_id, receipt.id.as_str(), receipt.generation],
            )
            .await?;
        stamped += affected as usize;
    }
    Ok(stamped)
}

/// Undo a delivery whole — the carrying event and every stamp pointing at it —
/// after the turn that was to carry it never started.
///
/// The stamp commits atomically with the carrying event, which on a resume is
/// necessarily *before* the backend process exists: the pushes have to ride in
/// the prompt that spawn carries. So every launch has a window where the rows say
/// "delivered" and no agent has read them, and a launch can still fail inside it
/// — no credential, no CLI binary, a refused or dormant session. Left alone the
/// stamp seals a delivery that never happened: the push is spent, the node it was
/// minted for is never woken for that fact again, and nothing reports it, because
/// a spent push looks exactly like a read one. That is the silent never-wakes
/// failure (CAIRN-2410) arriving from the delivery end rather than the routing
/// end.
///
/// The event is removed along with the stamps, and that pairing is the point.
/// Delivery is defined as "carried by a durable event", so a stamp and its event
/// are one fact and must be undone as one: clearing only the stamp would leave a
/// briefing in the transcript for a turn no agent ever ran, which the next
/// successful resume then duplicates when it redelivers the same push. Undoing
/// both restores exactly the state a rolled-back delivery transaction would have
/// left, which is the guarantee the atomic seam already promises for a crash
/// between injection and commit.
///
/// Keyed on the carrying event rather than on push ids, so it can only ever
/// revert the delivery this launch itself wrote. A launch that hands its turn to
/// durable admission no longer holds that event in memory, so it is reverted by
/// turn instead ([`revert_turn_deliveries`]).
pub async fn revert_delivery(db: &LocalDb, carrying_event_id: &str) -> DbResult<usize> {
    let event_id = carrying_event_id.to_string();
    db.write(|conn| {
        let event_id = event_id.clone();
        Box::pin(async move {
            let restored =
                return_to_pending_conn(conn, "delivered_event_id = ?1", event_id.as_str()).await?;
            let previous =
                cairn_db::storage::skyline_watermarks::snapshot_event(conn, &event_id).await?;
            let _ =
                cairn_db::stored_status::threads::thread_event_deleting(conn, &event_id).await?;
            // This admission path proves the carrying prompt was never sent.
            // Return its tentative identity with its receipt, so retrying the
            // same immutable source can acquire a new carrying event.
            conn.execute(
                "DELETE FROM operator_deliveries WHERE event_id = ?1 AND current_revision = 0",
                params![event_id.as_str()],
            )
            .await?;
            let removed = conn
                .execute("DELETE FROM events WHERE id=?1", params![event_id.as_str()])
                .await?;
            if removed > 0 {
                if let Some(previous) = previous {
                    cairn_db::storage::skyline_watermarks::record_event_delete(conn, &previous)
                        .await?;
                }
            }
            Ok(restored)
        })
    })
    .await
}

/// What the caller knows about whether a process received a turn's prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnDelivery {
    /// The caller saw this turn's handoff fail before any process held the
    /// prompt, such as a warm delivery whose send errored after the turn was
    /// already bound to that warm run. Nothing else proves otherwise, so the
    /// delivery is reverted unconditionally.
    NeverSent,
    /// The caller cannot rule out that an earlier generation of the same launch
    /// delivered it, so a turn whose run went live keeps its delivery.
    Unknown,
}

/// [`revert_delivery`] for a launch that queued: undo every attention delivery
/// carried by `turn_id`, provided that turn never reached a process.
///
/// A queued launch commits its briefing before admission decides whether a
/// process will ever carry it, and that decision lands later, on another thread,
/// after the launching resume has returned. So the in-memory guard that covers a
/// direct launch cannot cover it. Admission instead owns the delivery while the
/// launch is queued and returns it at every exit that ends the launch without a
/// process: a refused start, a cancelled lease, a withdrawal because the run
/// settled first. Keying on the turn needs nothing held in memory and survives a
/// restart, because the carrying event already records the turn.
///
/// With [`TurnDelivery::Unknown`] the revert is a no-op once the turn's run has
/// gone live. A run's `started_at` is written right after its process spawns,
/// carrying the prompt the briefing rode in, so for a cold launch it is the
/// durable proof that the delivery happened. A launch whose lease was requeued
/// after its process ran still points at that live run and keeps its delivery.
/// That guard is what makes it safe to call this from every non-start exit,
/// without each caller first proving that no earlier generation of the same
/// launch reached a process. It proves nothing for a turn bound to an
/// already-live warm run before the send: that caller knows the outcome and
/// says so with [`TurnDelivery::NeverSent`]. Returns the number of pushes put
/// back on the pending queue.
pub async fn revert_turn_deliveries_conn(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    delivery: TurnDelivery,
) -> DbResult<usize> {
    if delivery == TurnDelivery::Unknown && turn_run_went_live(conn, turn_id).await? {
        return Ok(0);
    }
    let restored = return_to_pending_conn(
        conn,
        "delivered_event_id IN (
           SELECT id FROM events WHERE turn_id = ?1 AND event_type IN ('attention:briefing', 'attention:delivery')
         )",
        turn_id,
    )
    .await?;
    let mut snapshots = Vec::new();
    {
        let mut rows = conn
            .query(
                "SELECT id FROM events WHERE turn_id = ?1 AND event_type IN ('attention:briefing', 'attention:delivery')",
                params![turn_id],
            )
            .await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.text(0)?);
        }
        drop(rows);
        for id in ids {
            conn.execute(
                "DELETE FROM operator_deliveries WHERE event_id = ?1 AND current_revision = 0",
                params![id.as_str()],
            )
            .await?;
            let _ = cairn_db::stored_status::threads::thread_event_deleting(conn, &id).await?;
            if let Some(snapshot) =
                cairn_db::storage::skyline_watermarks::snapshot_event(conn, &id).await?
            {
                snapshots.push(snapshot);
            }
        }
    }
    conn.execute(
        "DELETE FROM events WHERE turn_id = ?1 AND event_type IN ('attention:briefing', 'attention:delivery')",
        params![turn_id],
    )
    .await?;
    for snapshot in snapshots {
        cairn_db::storage::skyline_watermarks::record_event_delete(conn, &snapshot).await?;
    }
    Ok(restored)
}

/// Put back on the pending queue every push whose stamp `stamped_by` (a
/// predicate over `?1`) selects, inside the reverting write. Returns how many
/// went back to pending.
///
/// A delivered row has left the supersede index, so a newer push for the same
/// key may have started a fresh pending row since the stamp. Clearing this
/// row's stamp would then put two pending rows on one `(recipient, key)`, the
/// index would refuse it, and the whole revert would fail, leaving every other
/// push in the briefing stamped and unseen. Instead the reverted row is
/// deleted: the newer pending row already carries the current fact for that
/// key, which is the state an in-place supersession of the never-seen row
/// would have produced, content and fingerprint alike. It is not retired,
/// because retirement records a referent resolved for good, and this one is
/// not. Rows are taken newest first, so when one turn carried two briefings
/// for the same key, the newer row is the one that survives.
async fn return_to_pending_conn(
    conn: &cairn_db::storage::TrackedConnection,
    stamped_by: &str,
    bind: &str,
) -> DbResult<usize> {
    let mut stamped = Vec::new();
    {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT id, recipient, \"key\", retired_at IS NOT NULL FROM attention_pushes
                      WHERE {stamped_by} ORDER BY rowid DESC"
                ),
                params![bind],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            stamped.push((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)? != 0));
        }
    }
    let mut restored = 0usize;
    for (id, recipient, key, retired) in stamped {
        let superseded = !retired && {
            let mut pending = conn
                .query(
                    "SELECT 1 FROM attention_pushes
                      WHERE recipient = ?1 AND \"key\" = ?2
                        AND delivered_event_id IS NULL AND retired_at IS NULL
                      LIMIT 1",
                    params![recipient.as_str(), key.as_str()],
                )
                .await?;
            pending.next().await?.is_some()
        };
        if superseded {
            conn.execute(
                "DELETE FROM attention_pushes WHERE id = ?1",
                params![id.as_str()],
            )
            .await?;
        } else {
            restored += conn
                .execute(
                    "UPDATE attention_pushes SET delivered_event_id = NULL WHERE id = ?1",
                    params![id.as_str()],
                )
                .await? as usize;
        }
    }
    Ok(restored)
}

async fn turn_run_went_live(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<bool> {
    let mut reached_process = conn
        .query(
            "SELECT 1 FROM turns t JOIN runs r ON r.id = t.run_id
             WHERE t.id = ?1 AND r.started_at IS NOT NULL",
            params![turn_id],
        )
        .await?;
    Ok(reached_process.next().await?.is_some())
}

/// Return the delivery of a launch withdrawn inside the caller's write, the way
/// settling a run withdraws a launch that was still queued.
///
/// This never fails the enclosing write. The revert is owed, but losing it costs
/// one wake, while failing the write would leave the run unsettled.
pub async fn return_withdrawn_delivery_conn(
    conn: &cairn_db::storage::TrackedConnection,
    withdrawn: &cairn_db::storage::WithdrawnAdmission,
) {
    let Some(turn_id) = withdrawn.turn_id.as_deref() else {
        return;
    };
    match revert_turn_deliveries_conn(conn, turn_id, TurnDelivery::Unknown).await {
        Ok(0) => {}
        Ok(restored) => log::info!(
            "withdrawn launch {} returned {restored} push(es) from turn {turn_id} to the pending queue",
            withdrawn.request_id
        ),
        Err(error) => log::warn!(
            "withdrawn launch {} could not return turn {turn_id}'s attention delivery ({error}); that wake will not be redelivered",
            withdrawn.request_id
        ),
    }
}

/// [`revert_turn_deliveries_conn`] in its own write.
pub async fn revert_turn_deliveries(
    db: &LocalDb,
    turn_id: &str,
    delivery: TurnDelivery,
) -> DbResult<usize> {
    let turn_id = turn_id.to_string();
    db.write(|conn| {
        let turn_id = turn_id.clone();
        Box::pin(async move { revert_turn_deliveries_conn(conn, &turn_id, delivery).await })
    })
    .await
}

/// The parent's last-seen read position in the child chat `source` (the child
/// job id whose `{node}/chat` a catch-up push renders), or `None` if the parent
/// has never been shown catch-up for it. Catch-up resolves the start of its
/// delivered window against this single cursor (CAIRN-1894), so a second message
/// before delivery reuses the same start and the window still spans from the
/// first unseen message.
pub async fn read_cursor(db: &LocalDb, recipient: &str, source: &str) -> DbResult<Option<i64>> {
    let recipient = recipient.to_string();
    let source = source.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        let source = source.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT position FROM attention_read_cursors
                     WHERE recipient=?1 AND source=?2 LIMIT 1",
                    params![recipient.as_str(), source.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.i64(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

/// When the parent's read cursor for `source` last advanced — the moment its last
/// catch-up for that child job was delivered, stamped inside the same transaction
/// as the carrying event. The catch-up digest anchors "messages since you last
/// looked" on it (CAIRN-3342). `None` when the parent has never been shown
/// catch-up for that child.
pub async fn read_cursor_updated_at(
    db: &LocalDb,
    recipient: &str,
    source: &str,
) -> DbResult<Option<i64>> {
    let recipient = recipient.to_string();
    let source = source.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        let source = source.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT updated_at FROM attention_read_cursors
                     WHERE recipient=?1 AND source=?2 LIMIT 1",
                    params![recipient.as_str(), source.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.i64(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

/// Whether the `turns` row in scope reads from a history pack: its run's scope
/// was archived ([`cairn_db::storage::history_pack::evict`]), or, for a run-less
/// turn, its session's. The same resolution the read seam makes, and the same
/// predicate as `cairn_db::storage::events::history::archived_run_sql` and
/// `archived_session_sql`, spelled here because the cursor advance has only a
/// connection to decide with. Each arm is a primary-key seek on its mapping and
/// on `history_tier`.
const ARCHIVED_TURN_SQL: &str = "CASE WHEN turns.run_id IS NOT NULL
         THEN EXISTS (SELECT 1 FROM history_tier_runs archived_m
                 JOIN history_tier archived_h ON archived_h.scope_id = archived_m.scope_id
                 WHERE archived_m.run_id = turns.run_id AND archived_h.evicted_at IS NOT NULL)
         ELSE EXISTS (SELECT 1 FROM history_tier_sessions archived_m
                 JOIN history_tier archived_h ON archived_h.scope_id = archived_m.scope_id
                 WHERE archived_m.session_id = turns.session_id AND archived_h.evicted_at IS NOT NULL)
       END";

/// [`ARCHIVED_TURN_SQL`] where a history catalog exists (`archive`), else the
/// constant false a team replica, which has no catalog tables, must use.
pub(crate) fn archived_turn_sql(archive: bool) -> &'static str {
    if archive {
        ARCHIVED_TURN_SQL
    } else {
        "0"
    }
}

/// The `turns` predicate selecting job `?1`'s turns that the chat renders: those
/// with at least one event. An archived turn's events are in its pack and no
/// longer hot, so with `archive` it counts as the chat still renders it. That
/// arm is reached only for a turn with no hot event, and counts an archived turn
/// that never recorded an event (a crash before its first) as one: the skeleton
/// keeps no per-turn event fact, and the pack's list is a fetch away.
pub(crate) fn job_chat_turns_where(archive: bool) -> String {
    if !archive {
        return "job_id = ?1 AND EXISTS (SELECT 1 FROM events e WHERE e.turn_id = turns.id)"
            .to_string();
    }
    format!(
        "job_id = ?1 AND (EXISTS (SELECT 1 FROM events e WHERE e.turn_id = turns.id)
                          OR {ARCHIVED_TURN_SQL})"
    )
}

/// The job chat tail: how many of job `?1`'s turns have at least one event.
pub(crate) fn job_chat_turns_sql(archive: bool) -> String {
    format!(
        "SELECT COUNT(*) FROM turns WHERE {}",
        job_chat_turns_where(archive)
    )
}

/// Whether this database carries the history catalog, for a caller holding only
/// a connection. A team replica has none.
pub(crate) async fn has_history_catalog_conn(
    conn: &cairn_db::storage::TrackedConnection,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'history_tier_runs'",
            (),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// The job-scoped chat tail: the number of the job's turns that have at least
/// one event, which is exactly the blocks `{node}/chat` pages with `?offset=`
/// (blocks are built from events). A crashed turn that recorded no event renders
/// nothing and is not counted; a run-less turn holding only a session boundary
/// renders a block and is counted.
///
/// This equals counting the distinct `turn_id`s of the events on the job's runs
/// because an event's turn belongs to the job that owns the event's run. Keyed on
/// `turns.job_id`, it costs one `idx_turns_job_id` entry plus one covering
/// `idx_events_turn_id` probe per turn and never opens an event row.
///
/// Runs on a caller-supplied connection so the catch-up cursor advance can
/// compute the delivery-time tail inside the stamp transaction. `archive` counts
/// archived turns too ([`job_chat_turns_where`]); every caller that can see
/// archived history passes it, so the tail stays monotonic across eviction.
pub(crate) async fn count_job_chat_turns(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    archive: bool,
) -> DbResult<i64> {
    let mut rows = conn
        .query(&job_chat_turns_sql(archive), params![job_id])
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.i64(0)?),
        None => Ok(0),
    }
}

/// Advance the catch-up read cursor for each delivered `catchup:` push, INSIDE
/// the carrying event's stamp transaction (CAIRN-1894). For each push id, read
/// its `(recipient, key)`; when the key is `catchup:{child-job-id}`, count that
/// job's delivery-time chat tail and upsert
/// `attention_read_cursors(recipient, source=child-job-id)` to
/// `MAX(existing, tail)` so the cursor is monotonic — a duplicate or out-of-order
/// redelivery never rewinds it. Non-`catchup:` pushes leave cursors untouched.
///
/// The cursor is keyed by the child JOB id (not the issue), so it counts exactly
/// the transcript `{node}/chat` renders — one job's runs, not the whole issue's
/// sibling jobs and sub-task runs. The delivery-time tail equals the end of what
/// `render_push_resolved` just showed: both read the same job chat at the same
/// synchronous resume, with no new turn able to interleave between the render and
/// this advance. Because
/// it runs in the same transaction as [`stamp_delivered_conn`], a rolled-back
/// carrying event rolls back the advance too, and catch-up redelivers against the
/// old cursor.
pub async fn advance_read_cursors_conn(
    conn: &cairn_db::storage::TrackedConnection,
    push_ids: &[String],
) -> DbResult<()> {
    let now = now_ts();
    let mut archive = None;
    for id in push_ids {
        let mut rows = conn
            .query(
                "SELECT recipient, key FROM attention_pushes WHERE id=?1 LIMIT 1",
                params![id.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            continue;
        };
        let recipient = row.text(0)?;
        let key = row.text(1)?;
        let Some(child_job_id) = key.strip_prefix("catchup:") else {
            continue;
        };
        // The key carries the child job id whose `{node}/chat` the push renders.
        // Count exactly that job's turns so the cursor tracks the same transcript
        // (== the end of what the render just showed).
        let archive = match archive {
            Some(archive) => archive,
            None => *archive.insert(has_history_catalog_conn(conn).await?),
        };
        let tail = count_job_chat_turns(conn, child_job_id, archive).await?;
        let updated = conn
            .execute(
                "UPDATE attention_read_cursors
                 SET position=MAX(position, ?3), updated_at=?4
                 WHERE recipient=?1 AND source=?2",
                params![recipient.as_str(), child_job_id, tail, now],
            )
            .await?;
        if updated == 0 {
            conn.execute(
                "INSERT INTO attention_read_cursors(recipient, source, position, updated_at)
                 VALUES(?1,?2,?3,?4)",
                params![recipient.as_str(), child_job_id, tail, now],
            )
            .await?;
        }
    }
    Ok(())
}

/// Whether `push` should still deliver: `true` if its referent is still live,
/// `false` if it already resolved (skip, no wake). The key prefix selects the
/// referent table; the subject issue is resolved from `content_ref` (issue- or
/// node-level URIs both work via the shared URI accessors). Informational
/// prefixes (`catchup`/`direct`/unknown) are always live.
///
/// Resolution is coarse and issue-scoped. `review:` is live while an open
/// unmerged `merge_requests` row OR an unconfirmed output head
/// exists for the issue (mirroring the creation predicate in
/// `lifecycle::create_review_push_on_turn_end` — a plan-review push has no PR
/// row, so a PR-only check would wrongly drop it). `question:` / `permission:`
/// are live while an unanswered `prompts` / pending `permission_requests` row
/// exists AND the subject issue is not terminal — a blocker on a
/// closed/merged/failed issue is dead (nothing cancels those rows on
/// terminalization, so the terminal check is what retires the push).
/// `resolved:` is live while the issue it announces is still terminal: its
/// referent IS that resolution, so an issue reopened before the push drained
/// has nothing left for it to report.
pub async fn lazy_resolve_live(db: &LocalDb, push: &Push) -> DbResult<bool> {
    Ok(resolve_live(db, std::slice::from_ref(push)).await?[0])
}

/// Which resolution tables decide whether a push is still worth delivering,
/// selected by the push key's prefix. Every other prefix (`catchup:`,
/// `direct:`, ...) is informational: it names no referent, is unconditionally
/// live, and costs no query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Referent {
    Review,
    Question,
    Permission,
    /// A `resolved:` push, whose referent is the issue's own terminal status.
    /// It needs no table of its own — the issue status the batch already reads
    /// for every subject IS the referent — so it costs no additional query.
    Resolution,
}

/// The issue a push's liveness is decided against, together with the referent
/// class deciding it. Resolution is coarse and issue-scoped, so two pushes with
/// the same subject always resolve identically — which makes the subject, not
/// the push, the unit of batching.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Subject {
    referent: Referent,
    project_key: String,
    number: i32,
}

/// Classify a push's `(key, content_ref)` into the subject its liveness depends
/// on. Those two fields are the predicate's entire input, which is why the
/// batch entry point takes them rather than whole rows.
///
/// `None` means there is nothing to resolve — an informational prefix, an
/// unparseable `content_ref`, or a ref that names no issue. Each of those is
/// unconditionally live: the predicate fails OPEN, so a push is never silently
/// dropped for a reason the resolver could not understand.
fn subject_of(key: &str, content_ref: &str) -> Option<Subject> {
    let prefix = key.split_once(':').map(|(p, _)| p).unwrap_or(key);
    let referent = match prefix {
        "review" => Referent::Review,
        "question" => Referent::Question,
        "permission" => Referent::Permission,
        "resolved" => Referent::Resolution,
        _ => return None,
    };
    let parsed = parse_uri(content_ref)?;
    let project_key = parsed.project().map(cairn_uri::canonical_project)?;
    let number = parsed.issue_number()?;
    Some(Subject {
        referent,
        project_key,
        number,
    })
}

/// The issue, as `(canonical project key, number)`, a push's liveness is
/// decided against: the subject [`resolve_verdict_refs`] would batch it under.
/// `None` for an informational prefix or a ref that names no issue.
pub(crate) fn push_subject_issue(key: &str, content_ref: &str) -> Option<(String, i32)> {
    subject_of(key, content_ref).map(|subject| (subject.project_key, subject.number))
}

fn text_params(values: &[String]) -> Vec<Value> {
    values.iter().cloned().map(Value::Text).collect()
}

/// The statement mapping a batch of issue NUMBERS to their issue rows.
///
/// Split out, like every statement below, so the plan regression test can plan
/// exactly what production runs rather than a small stand-in.
///
/// The project key is deliberately absent from the SQL and matched in Rust
/// instead. This planner keeps no table statistics and picks among `issues`'
/// indexes by predicate shape alone: with a `p.key IN (...)` term present it
/// drives from the projects key index and reaches issues through
/// `idx_issues_project_id`, which loads EVERY issue of every named project.
/// Measured on a live 4.9k-issue workspace that flip appears once the number
/// list passes a few dozen entries -- so a small-batch plan assertion cannot
/// see it and a real backlog always hits it. With no key term there is nothing
/// else to drive from, and the numbers seek `idx_issues_number` (migration
/// 0195), which is what ties this statement to the backlog. Matching the key in
/// Rust also folds case through `canonical_project`, the way the channel router
/// already does, so a project key stored capitalized still resolves.
fn subject_issues_sql(numbers: usize) -> String {
    format!(
        "SELECT p.key, i.number, i.id, i.status
           FROM issues i JOIN projects p ON p.id = i.project_id
          WHERE i.number IN ({})",
        placeholders(numbers)
    )
}

/// A batch of issues' merge requests: whether each is open, when it opened, and
/// which job opened it.
///
/// `opened_at` and `job_id` ride along because the review generation test needs
/// the newest merge request per issue and the set of jobs that already have one.
/// Reading them here is what lets that test be a comparison in Rust instead of a
/// correlated subquery in SQL -- see [`review_artifact_facts_sql`] for why that
/// distinction is load-bearing.
fn review_merge_requests_sql(issues: usize) -> String {
    format!(
        "SELECT issue_id, status, opened_at, job_id FROM merge_requests WHERE issue_id IN ({})",
        placeholders(issues)
    )
}

/// Every artifact fact the `review:` arms need for a batch of issues, in one
/// statement.
///
/// It carries NO `artifact_type` predicate, and that absence is the whole point.
/// `artifacts` has two candidate indexes and this planner has no statistics to
/// choose between them, so any mention of `artifact_type` gives it a reason to
/// reach for `idx_artifacts_type` -- either directly, or, once the probe also
/// carries a correlated scalar subquery, as a `MULTI-INDEX AND` that
/// materializes every artifact of that type and intersects it with the job's,
/// once per job. Cost then follows artifact HISTORY rather than the backlog.
///
/// Measured on a live 16k-artifact workspace with a 443-push review backlog:
/// the four `EXISTS` statements this replaced cost 8.2 seconds, of which the
/// generation arm alone -- the only one carrying a correlated subquery -- was
/// 8.2 of them. This shape costs 70ms. Every enabled channel provider ran that
/// sweep independently every five seconds, so no sweep finished before the next
/// began (CAIRN-4207).
///
/// With no type predicate there is nothing for `idx_artifacts_type` to serve and
/// the only path left is the intended one, `jobs(issue_id)` into
/// `artifacts(job_id)`. The arms then fall out of one pass over these rows,
/// which is also why they can no longer drift apart: they read the same facts.
/// The version-chain probe seeks by output and job, so superseded unconfirmed
/// rows cannot keep a confirmed head live.
fn review_artifact_facts_sql(issues: usize) -> String {
    format!(
        "SELECT j.issue_id, a.artifact_type, a.confirmed, a.created_at, a.job_id,
                j.parent_job_id
           FROM jobs j JOIN artifacts a ON a.job_id = j.id
          WHERE j.issue_id IN ({})
            AND NOT EXISTS (
                SELECT 1 FROM artifacts newer INDEXED BY idx_artifacts_output_job_version
                 WHERE newer.job_id = a.job_id
                   AND newer.output_name IS a.output_name
                   AND newer.version > a.version
            )",
        placeholders(issues)
    )
}

/// Why a push was retired. Each value is a resolver outcome that PROVED the
/// referent had resolved -- never an absence of evidence, and never a property
/// of the recipient. The stored strings are constrained by 0196's CHECK, so this
/// enum and that vocabulary are one thing in two places.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementReason {
    QueuePlacementSettled,
    ReviewResolved,
    QuestionResolved,
    PermissionResolved,
}

impl RetirementReason {
    pub fn as_str(self) -> &'static str {
        match self {
            RetirementReason::QueuePlacementSettled => "queue_placement_settled",
            RetirementReason::ReviewResolved => "review_resolved",
            RetirementReason::QuestionResolved => "question_resolved",
            RetirementReason::PermissionResolved => "permission_resolved",
        }
    }
}

/// What the resolver concluded about one push.
///
/// The distinction that matters is between the two NON-live answers, because
/// today's boolean predicate collapses them and that collapse is why the queue
/// grows without bound (CAIRN-4182):
///
/// - [`Verdict::Terminal`] means the referent resolved and cannot un-resolve:
///   the merge request merged, the question was answered, the permission was
///   decided. Retiring is safe because there is no future in which this push
///   becomes deliverable again.
/// - [`Verdict::Suspended`] means not deliverable *now*, with no proof of
///   terminality: an unanswered question on a closed issue, a review push whose
///   issue carries no merge request or output artifact at all, a resolution notice
///   whose issue was reopened. Reopening the issue restores deliverability, so
///   retiring would destroy a live obligation.
///
/// Ambiguity resolves to [`Verdict::Live`], never to `Terminal`. A missing
/// issue, an unparseable ref, or an unrecognized prefix keeps the push
/// deliverable exactly as before -- the predicate fails OPEN, because a push
/// wrongly dropped produces no signal at all (CAIRN-2410).
///
/// [`Verdict::is_live`] is the boolean predicate retirement was layered onto,
/// with one deliberate change: a `review:` push on a merged or closed issue is
/// terminal whatever its rows say, so it is no longer live either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Live,
    Suspended,
    Terminal(RetirementReason),
}

impl Verdict {
    /// Whether this push is still worth delivering.
    pub fn is_live(self) -> bool {
        matches!(self, Verdict::Live)
    }

    /// The reason to record when retiring, or `None` when the push must be left
    /// pending.
    pub fn retirement_reason(self) -> Option<RetirementReason> {
        match self {
            Verdict::Terminal(reason) => Some(reason),
            Verdict::Live | Verdict::Suspended => None,
        }
    }
}

/// Whether each push's referent is still unresolved, for a whole batch at once.
/// Returns one flag per input push, in input order.
///
/// This is the canonical liveness predicate; [`lazy_resolve_live`] is the
/// single-push form over it, and every drain goes through it.
///
/// **Why batched.** A drain runs on every MCP tool call
/// (`dispatch::augment_with_queued_dms`), and a push whose referent resolved is
/// skipped but never retired — so a long-lived recipient's undelivered backlog
/// only grows, and the *dead* pushes are precisely the ones that fall past the
/// cheap first arm into the expensive ones. Resolving row-at-a-time cost one
/// read transaction per push — each a `BEGIN CONCURRENT` MVCC snapshot — and
/// re-ran every arm for every push against a query shape the planner could not
/// index. A coordinator holding 47 stale review pushes was paying roughly 358k
/// B-tree row visits per tool call (CAIRN-4181).
///
/// Batched, a drain is ONE read transaction and at most six index-driven
/// queries, whatever the size of the backlog. The arms below are the same arms,
/// combined the same way; only their shape changed, from one issue per
/// statement to a bound set per statement. That shape is load-bearing rather
/// than cosmetic: the planner drives the artifact arms from `jobs(issue_id)`
/// only in the set form (see the plan assertions in `storage::migrations`).
pub async fn resolve_live(db: &LocalDb, pushes: &[Push]) -> DbResult<Vec<bool>> {
    Ok(resolve_verdicts(db, pushes)
        .await?
        .into_iter()
        .map(Verdict::is_live)
        .collect())
}

/// [`resolve_live`] without collapsing the two non-live answers: one
/// [`Verdict`] per input push, in input order.
///
/// A drain calls this rather than [`resolve_live`] when it is in a position to
/// write the conclusion down. Deciding terminality costs nothing extra -- it is
/// read out of the same set queries that already decide liveness -- so the
/// choice is only about whether the caller can act on it.
pub async fn resolve_verdicts(db: &LocalDb, pushes: &[Push]) -> DbResult<Vec<Verdict>> {
    let refs: Vec<(&str, &str)> = pushes
        .iter()
        .map(|push| (push.key.as_str(), push.content_ref.as_str()))
        .collect();
    resolve_verdict_refs(db, &refs).await
}

/// [`resolve_live`] for `(key, content_ref)` pairs that are not `Push` rows in
/// hand — the channel router resolves its review backlog straight out of its
/// own snapshot query. Sharing this entry point is what keeps ONE liveness
/// predicate in the system: a second copy expressed as SQL somewhere else
/// drifts from this one silently, and the two disagreeing means a review is
/// either texted after it was merged or never texted at all.
pub async fn resolve_live_refs(db: &LocalDb, refs: &[(&str, &str)]) -> DbResult<Vec<bool>> {
    Ok(resolve_verdict_refs(db, refs)
        .await?
        .into_iter()
        .map(Verdict::is_live)
        .collect())
}

/// The statement behind [`asks_held_by_agent`], built for a given batch size.
/// Split out, like every statement in this module, so the plan regression test
/// can plan exactly what production runs.
///
/// Keyed by the ASK, which is the transposed question every other reader of this
/// table asks: the drains all lead with `recipient` ("what is queued for me"),
/// this one arrives holding keys and no recipient at all. `idx_attention_pushes_key`
/// is what makes that a seek proportional to the batch instead of a scan
/// proportional to the workspace's whole push history -- the channel router runs
/// this every five seconds per provider.
///
/// Delivered rows are deliberately IN scope. A push is stamped delivered the
/// moment the watcher's carrying event is written, which for a live parent is
/// seconds after the ask is raised; the row is the durable record that the
/// watcher WAS told, and being told is what makes it the holder. Retired rows
/// are out: retirement is the system concluding the obligation is over, so no
/// agent is on the hook and the ask belongs to the operator again.
fn pushes_for_keys_sql(keys: usize) -> String {
    format!(
        "SELECT ap.\"key\", ap.recipient, ap.wake, ap.created_at
           FROM attention_pushes ap
          WHERE ap.\"key\" IN ({}) AND ap.retired_at IS NULL",
        placeholders(keys)
    )
}

/// Which of these ask keys are held by a live, answerable agent watcher, and
/// since when.
///
/// The one place answerability is decided (CAIRN-4732). An attention surface --
/// the operator's pocket: iMessage, Telegram, a Discord `follow` binding --
/// carries an ask only when this returns nothing for it. The value is the
/// earliest moment any live holder was told, so a status surface can report how
/// long something has been sat on without a second query.
///
/// A copy of this predicate expressed as SQL somewhere else drifts from this one
/// silently, and the two disagreeing means the operator is either paged for
/// every child's ask or for none of them. It is the sibling of
/// [`resolve_live_refs`] next door: that one answers *is this ask still open*,
/// this one answers *does an agent already hold it*.
///
/// Three arms, each bounded by the batch rather than by the workspace:
///
/// 1. **Who was told.** The push rows for these keys. Not a re-derivation of
///    `watcher_jobs_for_issue`: that would return the ASKING node too, and the
///    creators exclude it -- so a thread asking its own question mints no push
///    at all, and re-deriving watchers would find the thread's own session job,
///    conclude "held", and silence exactly the ask that must page. The rows are
///    the record of who was actually told, with the self-exclusion already baked
///    in. A `passive` row is a muted recipient's ride-along (CAIRN-1900), which
///    is not a holder.
/// 2. **Is the holder still there.** A terminal job cannot answer, and neither
///    can a closed thread's session job -- which stays `idle` rather than
///    terminal, so [`cairn_db::lineage::is_dormant_thread_session`], the same
///    rule the resume gate uses, is what tells them apart. An ask whose watcher
///    went away falls through to the operator on the next sweep rather than
///    being silently stranded.
/// 3. **Has the holder stood down.** Read live rather than trusted off the
///    push's stored wake, because muting is an explicit hand-off gesture that
///    has to take effect on the asks already outstanding. Arm 1's `passive`
///    filter and this are complements, not duplicates: the stored wake carries
///    what was true when the push was raised, this carries what is true now.
pub async fn asks_held_by_agent(db: &LocalDb, keys: &[&str]) -> DbResult<HashMap<String, i64>> {
    // `push_with_fingerprint` canonicalizes `key` on insert, so a raw
    // router-built string would miss every row.
    let canonical: Vec<String> = keys
        .iter()
        .map(|key| cairn_uri::canonicalize_uri_identity(key))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if canonical.is_empty() {
        return Ok(HashMap::new());
    }

    let sql = pushes_for_keys_sql(canonical.len());
    let binds = text_params(&canonical);
    let rows: Vec<(String, String, String, i64)> = db
        .read(move |conn| {
            let sql = sql.clone();
            let binds = binds.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, binds).await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?));
                }
                Ok(out)
            })
        })
        .await?;

    let candidates: Vec<(String, String, i64)> = rows
        .into_iter()
        .filter(|(_, _, wake, _)| wake.as_str() != Wake::Passive.as_str())
        .map(|(key, recipient, _, created_at)| (key, recipient, created_at))
        .collect();
    if candidates.is_empty() {
        return Ok(HashMap::new());
    }

    let recipients: Vec<String> = candidates
        .iter()
        .map(|(_, recipient, _)| recipient.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let answerable = answerable_recipients(db, &recipients).await?;

    let mut held: HashMap<String, i64> = HashMap::new();
    let mut stood_down: HashMap<(String, String, String), bool> = HashMap::new();
    for (key, recipient, created_at) in candidates {
        if !answerable.contains(&recipient) {
            continue;
        }
        // A key naming no issue cannot be scoped to a mute, and a key we cannot
        // classify is one the operator should hear about -- fail open, which is
        // the behaviour that predates this rule.
        let (Some(issue_uri), Some((fact_kind, _))) =
            (issue_uri_of_push_key(&key), key.split_once(':'))
        else {
            continue;
        };
        let scope = (recipient.clone(), issue_uri.clone(), fact_kind.to_string());
        let stood = match stood_down.get(&scope) {
            Some(known) => *known,
            None => {
                let known =
                    crate::wakes::issue_watch_stood_down(db, &recipient, &issue_uri, fact_kind)
                        .await
                        .map_err(DbError::Row)?;
                stood_down.insert(scope, known);
                known
            }
        };
        if stood {
            continue;
        }
        // The EARLIEST holder, so the reported age is how long this ask has been
        // sat on rather than how recently it was re-raised to someone.
        held.entry(key)
            .and_modify(|held_since| *held_since = (*held_since).min(created_at))
            .or_insert(created_at);
    }
    Ok(held)
}

/// Which of these recipient jobs could still answer an ask.
///
/// A job the table no longer has is not answerable either: the push says it was
/// told, but there is nothing left to tell.
async fn answerable_recipients(db: &LocalDb, recipients: &[String]) -> DbResult<HashSet<String>> {
    let sql = format!(
        "SELECT id, status FROM jobs WHERE id IN ({})",
        placeholders(recipients.len())
    );
    let binds = text_params(recipients);
    let statuses: Vec<(String, String)> = db
        .read(move |conn| {
            let sql = sql.clone();
            let binds = binds.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, binds).await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?));
                }
                Ok(out)
            })
        })
        .await?;

    let mut answerable = HashSet::new();
    for (id, status) in statuses {
        if crate::wakes::job_is_terminal(&status) {
            continue;
        }
        // A closed thread's session job stays `idle` rather than going terminal,
        // so status alone would read it as a live holder forever and the ask
        // would never reach anyone.
        if cairn_db::lineage::is_dormant_thread_session(db, &id).await {
            continue;
        }
        answerable.insert(id);
    }
    Ok(answerable)
}

/// [`resolve_verdicts`] for `(key, content_ref)` pairs rather than `Push` rows.
/// The single place liveness AND terminality are decided, so the two can never
/// disagree about the same referent.
pub async fn resolve_verdict_refs(db: &LocalDb, refs: &[(&str, &str)]) -> DbResult<Vec<Verdict>> {
    let subjects: Vec<Option<Subject>> = refs
        .iter()
        .map(|(key, content_ref)| subject_of(key, content_ref))
        .collect();
    let distinct: Vec<Subject> = subjects
        .iter()
        .flatten()
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if distinct.is_empty() {
        return Ok(vec![Verdict::Live; refs.len()]);
    }
    let resolved = resolve_subjects(db, &distinct).await?;
    Ok(subjects
        .iter()
        .map(|subject| match subject {
            // An informational prefix or an unparseable ref names no referent,
            // so there is nothing that could have resolved.
            None => Verdict::Live,
            // A subject the batch could not resolve fails open too, matching the
            // "issue not found -> don't drop" rule below. Never `Terminal`:
            // absence of evidence must not retire a row.
            Some(subject) => resolved.get(subject).copied().unwrap_or(Verdict::Live),
        })
        .collect())
}

/// Resolve a set of distinct subjects in one read transaction.
///
/// Each arm of the predicate documented on [`lazy_resolve_live`] is answered
/// for the whole batch at once, and an arm's statement is issued only when some
/// subject in the batch needs it. Every statement is named above, and every one
/// of them is an index seek keyed by something the BACKLOG supplies: the
/// distinct issue numbers the batch names, then the distinct issue ids those
/// resolve to. Nothing here may be keyed by a type, a status, or any other
/// column whose cardinality is a property of the workspace rather than of the
/// batch -- that is the difference between a bounded sweep and one whose cost
/// grows with history (CAIRN-4207).
async fn resolve_subjects(
    db: &LocalDb,
    subjects: &[Subject],
) -> DbResult<HashMap<Subject, Verdict>> {
    let project_keys: HashSet<String> = subjects
        .iter()
        .map(|subject| subject.project_key.clone())
        .collect();
    let numbers: Vec<i64> = subjects
        .iter()
        .map(|subject| subject.number as i64)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let subjects = subjects.to_vec();

    db.read(move |conn| {
        let subjects = subjects.clone();
        let project_keys = project_keys.clone();
        let numbers = numbers.clone();
        Box::pin(async move {
            // 1. Subjects -> issues. The numbers seek `idx_issues_number`; the
            //    project key is matched here and again per subject below, so a
            //    number that exists in several projects cannot cross-resolve.
            let sql = subject_issues_sql(numbers.len());
            let binds: Vec<Value> = numbers.iter().copied().map(Value::Integer).collect();
            let mut issue_id_of: HashMap<(String, i32), String> = HashMap::new();
            let mut terminal: HashSet<String> = HashSet::new();
            // Merged or closed, without `failed`: a failed issue can be rerun,
            // so its review is not over, while a resolved one's is.
            let mut resolved: HashSet<String> = HashSet::new();
            let mut rows = conn.query(&sql, binds).await?;
            while let Some(row) = rows.next().await? {
                let project_key = cairn_uri::canonical_project(row.text(0)?);
                // Another project happening to use one of these numbers. The
                // statement cannot exclude it without costing the index, so the
                // project qualification is applied here instead.
                if !project_keys.contains(&project_key) {
                    continue;
                }
                let number = row.i64(1)? as i32;
                let issue_id = row.text(2)?;
                let status = row.opt_text(3)?;
                // Mirrors `crate::models::IssueStatus::is_terminal`.
                if matches!(
                    status.as_deref(),
                    Some("merged" | "closed" | "done" | "failed")
                ) {
                    terminal.insert(issue_id.clone());
                }
                if matches!(status.as_deref(), Some("merged" | "closed" | "done")) {
                    resolved.insert(issue_id.clone());
                }
                issue_id_of.insert((project_key, number), issue_id);
            }

            // Only probe the issues a given referent class actually asks about.
            let ids_for = |referent: Referent| -> Vec<String> {
                subjects
                    .iter()
                    .filter(|subject| subject.referent == referent)
                    .filter_map(|subject| {
                        issue_id_of.get(&(subject.project_key.clone(), subject.number))
                    })
                    .cloned()
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect()
            };

            // 2. `review:` arms, from two statements: the batch's merge
            //    requests, then every artifact its jobs carry. Order matters --
            //    the generation test reads the merge-request timestamps the
            //    first pass collects.
            let review_ids = ids_for(Referent::Review);
            let mut open_mr = HashSet::new();
            let mut any_mr = HashSet::new();
            let mut newest_mr_opened_at: HashMap<String, i64> = HashMap::new();
            // `merge_requests.job_id` is unique (`idx_mr_job`), so a job either
            // opened exactly one PR or none.
            let mut jobs_with_mr: HashSet<String> = HashSet::new();
            let mut unconfirmed_output = HashSet::new();
            let mut any_output = HashSet::new();
            let mut create_pr = HashSet::new();
            let mut create_pr_awaiting_mr = HashSet::new();
            if !review_ids.is_empty() {
                let sql = review_merge_requests_sql(review_ids.len());
                let mut rows = conn.query(&sql, text_params(&review_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    // `status NOT IN ('merged','closed')` in SQL: a NULL status
                    // satisfies neither side, so it is not an open PR.
                    if matches!(row.opt_text(1)?.as_deref(), Some(status)
                        if status != "merged" && status != "closed")
                    {
                        open_mr.insert(issue_id.clone());
                    }
                    // `MAX(opened_at)` per issue, skipping NULLs exactly as the
                    // aggregate does. An issue with no merge request keeps no
                    // entry at all, which the generation test below reads as the
                    // 0 its `COALESCE(..., 0)` used to supply.
                    if let Some(opened_at) = row.opt_i64(2)? {
                        newest_mr_opened_at
                            .entry(issue_id.clone())
                            .and_modify(|newest| *newest = (*newest).max(opened_at))
                            .or_insert(opened_at);
                    }
                    if let Some(job_id) = row.opt_text(3)? {
                        jobs_with_mr.insert(job_id);
                    }
                    any_mr.insert(issue_id);
                }

                let sql = review_artifact_facts_sql(review_ids.len());
                let mut rows = conn.query(&sql, text_params(&review_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    match row.text(1)?.as_str() {
                        "create-pr" => {
                            // Which review GENERATION the evidence belongs to.
                            //
                            // A generation is a job: `merge_requests.job_id` is
                            // unique, so each run opens at most one PR. A
                            // `create-pr` artifact is a review still waiting for
                            // its PR row only when it is newer than the newest
                            // merge request AND its job has none. Time alone is
                            // not enough: a builder revises `create-pr` after its
                            // PR opens (a review reply, a rebase), and those
                            // revisions are the same run as the PR they follow.
                            // Read by time alone, every such issue looked like a
                            // rerun forever and its review never retired.
                            //
                            // This is what keeps a rerun deliverable. An issue
                            // whose earlier run merged carries a merged
                            // `merge_requests` row forever, so "a merge request
                            // exists and none is open" is true during the next
                            // run's pre-open window too -- and retiring on that
                            // would permanently drop a review that was about to
                            // become live (CAIRN-2410's failure mode, made
                            // durable). Liveness is unchanged: this window still
                            // reads not-live, exactly as before. It is only
                            // barred from reading TERMINAL.
                            let newest_mr =
                                newest_mr_opened_at.get(&issue_id).copied().unwrap_or(0);
                            let newer_than_newest_mr = row
                                .opt_i64(3)?
                                .is_some_and(|created_at| created_at > newest_mr);
                            let job_has_mr = jobs_with_mr.contains(&row.text(4)?);
                            if newer_than_newest_mr && !job_has_mr {
                                create_pr_awaiting_mr.insert(issue_id.clone());
                            }
                            create_pr.insert(issue_id);
                        }
                        _ if row.opt_text(5)?.is_none() => {
                            // Only top-level output heads await confirmation.
                            // Old delegated returns may be stored unconfirmed.
                            // Only chain heads reach this pass. Confirmation of
                            // a head must not leave an older unconfirmed version
                            // holding the review open.
                            if row.opt_i64(2)? == Some(0) {
                                unconfirmed_output.insert(issue_id.clone());
                            }
                            // Positive evidence distinguishes a completed review
                            // from an issue that has not published anything yet.
                            any_output.insert(issue_id);
                        }
                        _ => {}
                    }
                }
            }

            // 3. `question:` and `permission:` arms. Each returns the referent
            //    rows themselves rather than a pre-filtered id set, so one
            //    statement yields both "is any still open" (liveness) and "did
            //    any ever exist" (the evidence terminality requires). An issue
            //    with no prompt row at all has no question to have been
            //    answered, and must not retire.
            let question_ids = ids_for(Referent::Question);
            let mut open_question = HashSet::new();
            let mut any_question = HashSet::new();
            if !question_ids.is_empty() {
                let sql = format!(
                    "SELECT r.issue_id, p.response IS NULL AND p.withdrawn_at IS NULL
                       FROM runs r JOIN prompts p ON p.run_id = r.id
                      WHERE r.issue_id IN ({})",
                    placeholders(question_ids.len())
                );
                let mut rows = conn.query(&sql, text_params(&question_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    // A withdrawn question is closed: nobody can answer it.
                    if row.i64(1)? != 0 {
                        open_question.insert(issue_id.clone());
                    }
                    any_question.insert(issue_id);
                }
            }
            let permission_ids = ids_for(Referent::Permission);
            let mut open_permission = HashSet::new();
            let mut any_permission = HashSet::new();
            if !permission_ids.is_empty() {
                let sql = format!(
                    "SELECT r.issue_id, pr.status FROM runs r
                       JOIN permission_requests pr ON pr.run_id = r.id
                      WHERE r.issue_id IN ({})",
                    placeholders(permission_ids.len())
                );
                let mut rows = conn.query(&sql, text_params(&permission_ids)).await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    if row.opt_text(1)?.as_deref() == Some("pending") {
                        open_permission.insert(issue_id.clone());
                    }
                    any_permission.insert(issue_id);
                }
            }

            let mut out = HashMap::with_capacity(subjects.len());
            for subject in &subjects {
                let Some(issue_id) =
                    issue_id_of.get(&(subject.project_key.clone(), subject.number))
                else {
                    // Issue not found -> don't drop, and never retire: the
                    // resolver cannot tell a deleted issue from one it simply
                    // failed to read.
                    out.insert(subject.clone(), Verdict::Live);
                    continue;
                };
                // Each arm answers liveness first, exactly as before, then asks
                // whether the NON-live case is backed by evidence of resolution.
                // Every `Suspended` below is a case that reopening the referent
                // makes deliverable again, which is why none of them may retire.
                let verdict = match subject.referent {
                    // A merged or closed issue has no review left to have,
                    // whatever its artifacts and merge-request rows say: a
                    // closed issue can leave a PR row `open`, and a merged one
                    // can leave a plan unconfirmed. The minting write already
                    // refuses a review on a resolved issue, and reopening
                    // mints a fresh row, so retiring here destroys nothing.
                    Referent::Review if resolved.contains(issue_id) => {
                        Verdict::Terminal(RetirementReason::ReviewResolved)
                    }
                    Referent::Review => {
                        if open_mr.contains(issue_id)
                            || unconfirmed_output.contains(issue_id)
                            || (create_pr.contains(issue_id) && !any_mr.contains(issue_id))
                        {
                            Verdict::Live
                        } else if create_pr_awaiting_mr.contains(issue_id) {
                            // A rerun has written its create-pr artifact and its
                            // PR row has not landed. The issue's older merged
                            // merge request is evidence about the PREVIOUS
                            // generation, not this push, so it proves nothing
                            // here. Not deliverable yet, not terminal either.
                            Verdict::Suspended
                        } else if any_mr.contains(issue_id) || any_output.contains(issue_id) {
                            // A merge request exists and is not open (merged or
                            // closed), or an output exists with nothing left
                            // unconfirmed, and no newer create-pr artifact is
                            // waiting on a PR row. The review this push names
                            // has been had.
                            Verdict::Terminal(RetirementReason::ReviewResolved)
                        } else {
                            // No merge request, no output: nothing durable to
                            // review yet. The create-pr pre-open window lands
                            // here once its PR row appears, and a push for an
                            // issue that never produced either stays pending
                            // rather than being retired on an assumption.
                            Verdict::Suspended
                        }
                    }
                    Referent::Question => {
                        if !terminal.contains(issue_id) && open_question.contains(issue_id) {
                            Verdict::Live
                        } else if any_question.contains(issue_id)
                            && !open_question.contains(issue_id)
                        {
                            // Answered. Terminal even on a terminal issue: an
                            // answer is durable and reopening cannot unmake it.
                            Verdict::Terminal(RetirementReason::QuestionResolved)
                        } else {
                            // Still unanswered, suppressed only because the issue
                            // is closed/merged/failed -- reopening restores it.
                            Verdict::Suspended
                        }
                    }
                    Referent::Permission => {
                        if !terminal.contains(issue_id) && open_permission.contains(issue_id) {
                            Verdict::Live
                        } else if any_permission.contains(issue_id)
                            && !open_permission.contains(issue_id)
                        {
                            Verdict::Terminal(RetirementReason::PermissionResolved)
                        } else {
                            Verdict::Suspended
                        }
                    }
                    // A resolved push says "this issue reached a terminal
                    // status". Its referent is that status, so it is live for
                    // exactly as long as the status holds. An issue reopened
                    // between the push's creation and its drain has un-made the
                    // fact, and delivering it would wake a coordinator to
                    // announce a merge that no longer exists.
                    //
                    // Suspended, never Terminal: re-resolving the issue restores
                    // deliverability, and the push renders from the issue at
                    // DELIVERY time, so the row that becomes live again reports
                    // the new resolution rather than the stale one. That is the
                    // same shape as every other `Suspended` here — not
                    // deliverable now, with no proof the referent is gone for
                    // good.
                    Referent::Resolution => {
                        if terminal.contains(issue_id) {
                            Verdict::Live
                        } else {
                            Verdict::Suspended
                        }
                    }
                };
                out.insert(subject.clone(), verdict);
            }
            Ok::<HashMap<Subject, Verdict>, DbError>(out)
        })
    })
    .await
}

/// Whether the issue currently has an open (not merged/closed) merge request.
/// Extracted from the `review` lazy-resolve predicate above so the turn-end
/// check runner can gate `when:review` checks on an actually-open PR (it uses
/// only the PR arm, not the unconfirmed-artifact arm the review push also treats
/// as reviewable).
pub async fn has_open_pr_for_issue(db: &LocalDb, issue_id: &str) -> DbResult<bool> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            exists(
                conn,
                "SELECT 1 FROM merge_requests
                 WHERE issue_id=?1 AND status NOT IN ('merged','closed') LIMIT 1",
                &issue_id,
            )
            .await
        })
    })
    .await
}

#[track_caller]
fn exists<'a, C: cairn_db::storage::QueryConn + ?Sized>(
    conn: &'a C,
    sql: &'a str,
    issue_id: &'a str,
) -> impl std::future::Future<Output = DbResult<bool>> + Send + 'a {
    let row = conn.query_first_row(sql, params![issue_id]);
    async move { Ok(row.await?.is_some()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn caller_sql_keeps_its_call_site_through_exists() {
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(dir.path().join("exists.db")).await.unwrap();
        let conn = db.connect().await.unwrap();
        const SQL: &str = "SELECT 1 WHERE ?1 = 'issue'";
        let line = line!() + 1;
        let found = exists(&conn, SQL, "issue");
        assert!(found.await.unwrap());
        let holders = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        assert_eq!(holders.len(), 1);
        assert_eq!(
            &*holders[0].statement,
            format!("{}:{line} SELECT 1 WHERE ?1 = 'issue'", file!())
        );
        assert!(!exists(&conn, "SELECT 1 WHERE ?1 = 'issue'", "other")
            .await
            .unwrap());
        assert!(exists(&conn, "SELECT missing_column", "issue")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn fixed_sql_names_the_chat_turn_count_helper() {
        use std::time::Duration;

        let db = migrated_db().await;
        let conn = db.connect().await.unwrap();
        assert_eq!(
            count_job_chat_turns(&conn, "absent", false).await.unwrap(),
            0
        );
        let holders = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        assert_eq!(holders.len(), 1);
        let statement = &holders[0].statement;
        assert!(statement.starts_with(concat!(file!(), ":")), "{statement}");
        assert!(
            statement.contains("SELECT COUNT(*) FROM turns WHERE job_id = ?1"),
            "{statement}"
        );
        assert!(!statement.contains("raw connection"), "{statement}");
    }

    #[test]
    fn operator_direct_key_preserves_delivery_and_reactivation_ids() {
        let key = direct_push_key(
            "delivery-message",
            Some(DirectTrigger::Operator("operator-message")),
        );
        assert_eq!(direct_message_id_from_key(&key), Some("delivery-message"));
        assert_eq!(operator_message_id_from_key(&key), Some("operator-message"));
        assert_eq!(
            operator_message_id_from_key(&direct_push_key("peer-message", None)),
            None
        );
    }

    #[test]
    fn briefing_placements_stay_in_agent_text_without_operator_items() {
        let summary = QueuePlacementSummary {
            job_id: "owner".into(),
            generation: 1,
            text: String::new(),
            placements: std::collections::BTreeMap::from([(
                "execution".into(),
                QueuePlacement {
                    reference: "proj/2".into(),
                    position: 4,
                },
            )]),
        };
        let placement = sample_push(
            "queue-placement:owner",
            &serde_json::to_string(&summary).unwrap(),
        );
        let direct = sample_push("direct:message", ISSUE_URI);
        let pushes = [placement.clone(), direct];
        let resolved = render_pushes(&pushes).unwrap();
        assert!(resolved.contains("proj/2: queued 4"));
        let payload = push_event_content_json(&pushes, &resolved);
        let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["active"].as_array().unwrap().len(), 1);
        assert_eq!(value["active"][0]["kind"], "message");
        assert!(value["catchup"].as_array().unwrap().is_empty());
        assert_eq!(push_event_type(&payload), "attention:briefing");

        let payload = push_event_content_json(&[placement], &resolved);
        let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert!(value["active"].as_array().unwrap().is_empty());
        assert!(value["catchup"].as_array().unwrap().is_empty());
        assert_eq!(push_event_type(&payload), "attention:delivery");
        assert!(value["resolved"]
            .as_str()
            .unwrap()
            .contains("proj/2: queued 4"));
    }

    #[test]
    fn briefing_every_minted_push_kind_requires_an_address() {
        let kinds = [
            "review",
            "question",
            "permission",
            "catchup",
            "direct",
            "schedule",
            "automation",
            "condition",
            "gate",
            "tenet-verdict",
            "tenet-contradiction",
            "resolved",
            "tasks",
            "turn-checks",
            CHILD_STALL_PUSH_PREFIX,
            CHILD_UNRESUMED_PUSH_PREFIX,
            CHILD_UNOWNED_PUSH_PREFIX,
            CHILD_UNHANDED_PUSH_PREFIX,
            CHILD_UNPLACED_PUSH_PREFIX,
            "child-safety",
            "queue",
            "queue-placement",
            "post",
            "post-comment",
            "post-mention",
            "build-change",
            "child-refused",
            "handoff-checks",
            "turn-checks-held",
            "turn-checks-infrastructure",
            "measure",
            "camp-passive",
            "origin-divergence",
            "origin-fast-forward",
            "explicit-replay-closed",
            "catch-up-review",
            "catch-up-refused",
            "service-failed",
            "service-schedule",
            "rebuild-wake",
            "future-kind",
        ];
        for kind in kinds {
            for reference in [
                ISSUE_URI,
                "https://example.com/path?q=1",
                "http://localhost:8080/",
                r#"{"job_id":"owner","text":"queued 4"}"#,
                "plain text",
                "cairn://",
                "cairn://not-a-resource",
                "file:///tmp/receipt",
                "javascript:alert(1)",
                "https://",
            ] {
                for wake in [Wake::Passive, Wake::Wake, Wake::Interrupt] {
                    let mut push = sample_push(&format!("{kind}:source"), reference);
                    push.wake = wake;
                    let value: serde_json::Value =
                        serde_json::from_str(&pushes_to_briefing_json(&[push])).unwrap();
                    let items: Vec<_> = ["active", "catchup"]
                        .iter()
                        .flat_map(|key| value[*key].as_array().unwrap())
                        .collect();
                    let valid = reference == ISSUE_URI
                        || reference.starts_with("https://example.com/")
                        || reference.starts_with("http://localhost:");
                    assert_eq!(
                        items.len(),
                        usize::from(valid && kind != "queue-placement"),
                        "{kind}: {reference}"
                    );
                    for item in items {
                        let uri = item["uri"].as_str().unwrap();
                        assert!(
                            parse_uri(uri).is_some()
                                || url::Url::parse(uri).is_ok_and(|url| matches!(
                                    url.scheme(),
                                    "http" | "https"
                                ) && url
                                    .host_str()
                                    .is_some())
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn briefing_internal_delivery_keeps_receipt_and_returns_unsent_launch() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
             VALUES('sess2','child-job','claude','open',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
             VALUES('hidden-turn','sess2','run-1','child-job',1,'pending','follow_up',1,1);",
        ).await.unwrap();
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Passive,
            Boundary::Event,
            "queue-placement:owner",
        )
        .await
        .unwrap();
        let content = push_event_content_json(
            &[sample_push("queue-placement:owner", ISSUE_URI)],
            "proj/2: queued 4",
        );
        assert_eq!(push_event_type(&content), "attention:delivery");
        db.execute(
            "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('hidden-carry','run-1','hidden-turn',1,1,?1,?2,1)",
            params![push_event_type(&content), content],
        )
        .await
        .unwrap();
        let receipt = PushReceipt {
            id: id.clone(),
            generation: 1,
        };
        db.write(move |conn| {
            let receipt = receipt.clone();
            Box::pin(async move {
                stamp_delivered_conn(conn, &[receipt], "hidden-carry").await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
        db.write(|conn| {
            Box::pin(async move {
                revert_turn_deliveries_conn(conn, "hidden-turn", TurnDelivery::NeverSent).await
            })
        })
        .await
        .unwrap();
        assert_eq!(list_pending(&db, "watcher").await.unwrap()[0].id, id);
    }

    #[test]
    fn completed_ask_briefing_keeps_canonical_receipt_provenance() {
        let push = sample_push(
            "question:cairn://p/proj/2/1/planner/questions/q-1",
            "cairn://p/proj/2",
        );
        let receipt = cairn_db::models::ResolutionReceipt {
            id: Some("receipt-1".into()),
            surface: "channel_reply".into(),
            provider: Some("telegram".into()),
            conversation: Some("telegram:chat-42".into()),
            actor: Some("telegram:chat-42:user-7".into()),
            resolved_at: 1_786_590_456,
        };
        let resolutions = std::collections::HashMap::from([(
            "cairn://p/proj/2/1/planner/questions/q-1".to_string(),
            receipt,
        )]);
        let mut passive = push.clone();
        passive.wake = Wake::Passive;
        passive.key = "catchup:other".into();
        let pushes = [passive, push];
        let briefing: serde_json::Value = serde_json::from_str(
            &pushes_to_briefing_json_with_resolutions(&pushes, &resolutions),
        )
        .unwrap();
        assert_eq!(briefing["catchup"][0]["ordinal"], 0);
        assert_eq!(briefing["active"][0]["ordinal"], 1);
        let plain: serde_json::Value =
            serde_json::from_str(&push_event_content_json(&pushes, "resolved")).unwrap();
        assert_eq!(plain["active"][0]["ordinal"], 1);
        let resolution = &briefing["active"][0]["resolution"];
        assert_eq!(resolution["provider"], "telegram");
        assert_eq!(resolution["conversation"], "telegram:chat-42");
        assert_eq!(resolution["actor"], "telegram:chat-42:user-7");
        assert_eq!(resolution["resolvedAt"], 1_786_590_456_i64);
    }
    use crate::storage::LocalDb;

    const ISSUE_URI: &str = "cairn://p/proj/2";

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("attention-push.db").await
    }

    /// Seed a project, an issue (`issue-1` / `cairn://p/proj/2`), a watcher job
    /// (the recipient), a child job, and a run for that issue so the FK and the
    /// referent-table resolution queries have rows to work against.
    async fn seed(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','w','Project','proj','/tmp/repo',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('issue-1','p',2,'Child','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('exec-1','default','issue-1','p','running',1,1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
              VALUES('watcher','p','issue-1','running','sess',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
              VALUES('child-job','p','issue-1','exec-1','planner','planner','running','sess2',1,1);
            INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
              VALUES('run-1','p','child-job','issue-1',1,1);
            ",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn placements_resolved_before_composition_are_retired_without_delivery() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute(
            "UPDATE executions SET queue_state='queued' WHERE id='exec-1'",
            (),
        )
        .await
        .unwrap();
        let summary = QueuePlacementSummary {
            job_id: "rescore:owner".into(),
            generation: 1,
            text: String::new(),
            placements: [(
                "exec-1".into(),
                QueuePlacement {
                    reference: "proj/2".into(),
                    position: 6,
                },
            )]
            .into(),
        };
        let content = serde_json::to_string(&summary).unwrap();
        push(
            &db,
            "watcher",
            &content,
            Wake::Passive,
            Boundary::Event,
            "queue-placement:owner",
        )
        .await
        .unwrap();
        let pending = list_pending_live(&db, "watcher").await.unwrap();
        assert_eq!(
            queue_placement_summary(&pending[0]).unwrap().render_text(),
            "proj/2: queued 6"
        );
        // Preserve unrelated notes while removing a placement that started
        // between publication and the busy-agent delivery boundary.
        let mut mixed = summary.clone();
        mixed.text = "proj/3: endorsed by storage".into();
        push(
            &db,
            "watcher",
            &serde_json::to_string(&mixed).unwrap(),
            Wake::Passive,
            Boundary::Event,
            "queue-placement:owner",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE executions SET queue_state=NULL WHERE id='exec-1'",
            (),
        )
        .await
        .unwrap();
        let partial = pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap();
        assert_eq!(
            queue_placement_summary(&partial[0]).unwrap().render_text(),
            mixed.text
        );
        assert!(queue_placement_summary(&partial[0])
            .unwrap()
            .placements
            .is_empty());
        assert_eq!(
            pending_queue_placement_text(&db, "watcher").await.unwrap(),
            mixed.text
        );

        push(
            &db,
            "watcher",
            &content,
            Wake::Passive,
            Boundary::Event,
            "queue-placement:owner",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE executions SET queue_state='queued' WHERE id='exec-1'",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE issues SET status='merged',completed_at=2,merged_at=2 WHERE id='issue-1'",
            (),
        )
        .await
        .unwrap();
        assert!(pending_queue_placement_text(&db, "watcher")
            .await
            .unwrap()
            .is_empty());
        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert_eq!(db.query_one(
            "SELECT count(*) FROM attention_pushes WHERE retired_at IS NOT NULL AND retirement_reason='queue_placement_settled' AND delivered_event_id IS NULL",
            (), |row| row.i64(0),
        ).await.unwrap(), 1);
        // A retired placement is not restored by a new session or reopening.
        db.execute(
            "UPDATE issues SET status='active',completed_at=NULL,merged_at=NULL WHERE id='issue-1'",
            (),
        )
        .await
        .unwrap();
        assert!(pending_queue_placement_text(&db, "watcher")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn review_eligibility_retries_a_snapshot_older_than_resolution() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        let db = Arc::new(migrated_db().await);
        seed(&db).await;
        let snapshot_ready = Arc::new(tokio::sync::Notify::new());
        let resolution_done = Arc::new(tokio::sync::Notify::new());
        let first = Arc::new(AtomicBool::new(true));
        let resolver = {
            let db = db.clone();
            let snapshot_ready = snapshot_ready.clone();
            let resolution_done = resolution_done.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let result = runtime.block_on(async {
                    snapshot_ready.notified().await;
                    db.write(|conn| {
                        Box::pin(async move {
                            conn.execute(
                                "UPDATE issues SET status = 'merged' WHERE id = 'issue-1'",
                                (),
                            )
                            .await?;
                            retire_reviews_of_resolved_issue_conn(conn, ISSUE_URI, 500).await?;
                            Ok(())
                        })
                    })
                    .await
                });
                resolution_done.notify_one();
                result.unwrap();
            })
        };
        let minted = db
            .write(|conn| {
                let first = first.clone();
                let snapshot_ready = snapshot_ready.clone();
                let resolution_done = resolution_done.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT status FROM issues WHERE id = 'issue-1'", ())
                        .await?;
                    let status = rows.next().await?.unwrap().text(0)?;
                    drop(rows);
                    if first.swap(false, Ordering::SeqCst) {
                        assert_eq!(status, "active");
                        snapshot_ready.notify_one();
                        resolution_done.notified().await;
                    }
                    if review_issue_eligible_conn(conn, "issue-1").await? == 0 {
                        return Ok(None);
                    }
                    push_fingerprinted_conn(
                        conn,
                        "watcher",
                        ISSUE_URI,
                        Wake::Wake,
                        Boundary::Event,
                        "review:cairn://p/proj/2",
                        Some("artifact:2:501"),
                        false,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        resolver.join().unwrap();
        assert!(
            minted.is_none(),
            "a stale eligible snapshot must retry into refusal"
        );
        assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
    }

    const ASK: &str = "question:cairn://p/proj/2/1/planner/questions/q-1";
    const ASK_URI: &str = "cairn://p/proj/2/1/planner/questions/q-1";

    /// Give `job` a subscription on the seeded issue in `state`.
    async fn subscribe(db: &LocalDb, job: &str, state: &str) {
        db.execute(
            "INSERT INTO wake_subscriptions
               (id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at)
             VALUES(?1, ?2, 'issue', 'cairn://p/proj/2', ?3, 'agent', 1, 1)",
            (
                format!("sub-{job}-{state}"),
                job.to_string(),
                state.to_string(),
            ),
        )
        .await
        .unwrap();
    }

    async fn tell(db: &LocalDb, recipient: &str) -> String {
        push(db, recipient, ASK_URI, Wake::Wake, Boundary::Event, ASK)
            .await
            .unwrap()
            .0
    }

    async fn holders_of_the_ask(db: &LocalDb) -> Vec<String> {
        asks_held_by_agent(db, &[ASK])
            .await
            .unwrap()
            .into_keys()
            .collect()
    }

    /// The matrix of reasons the record of who was TOLD does, or does not,
    /// amount to somebody still being answerable.
    ///
    /// The delivered case is the one that matters most in production: a live
    /// parent drains its push seconds after the ask is raised, so a predicate
    /// that only counted PENDING rows would have gone quiet almost immediately
    /// and texted the operator anyway.
    #[tokio::test]
    async fn an_ask_is_held_only_by_a_watcher_that_could_still_answer_it() {
        let db = migrated_db().await;
        seed(&db).await;

        assert!(
            holders_of_the_ask(&db).await.is_empty(),
            "nobody was told, so nobody holds it"
        );

        let id = tell(&db, "watcher").await;
        assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

        stamp_delivered(&db, std::slice::from_ref(&id), "ev-1")
            .await
            .unwrap();
        assert_eq!(
            holders_of_the_ask(&db).await,
            vec![ASK.to_string()],
            "delivered is not resolved -- being told is what makes a watcher the holder"
        );

        for status in ["complete", "failed", "cancelled"] {
            db.execute("UPDATE jobs SET status=?1 WHERE id='watcher'", (status,))
                .await
                .unwrap();
            assert!(
                holders_of_the_ask(&db).await.is_empty(),
                "a {status} watcher cannot answer, so the ask falls through to the operator"
            );
        }
        db.execute("UPDATE jobs SET status='running' WHERE id='watcher'", ())
            .await
            .unwrap();

        db.execute(
            "UPDATE attention_pushes
                SET retired_at=2, retirement_reason='question_resolved'
              WHERE id=?1",
            (id.clone(),),
        )
        .await
        .unwrap();
        assert!(
            holders_of_the_ask(&db).await.is_empty(),
            "retirement is the obligation ending, so no agent is on the hook"
        );
    }

    #[tokio::test]
    async fn a_ride_along_push_is_not_a_holder() {
        let db = migrated_db().await;
        seed(&db).await;
        push(&db, "watcher", ASK_URI, Wake::Passive, Boundary::Event, ASK)
            .await
            .unwrap();
        assert!(
            holders_of_the_ask(&db).await.is_empty(),
            "a passive ride-along was never a claim on the ask"
        );
    }

    /// Muting a child is the thread role's explicit hand-off -- "this one is in
    /// the user's hands" -- so it has to release the asks already outstanding,
    /// not just quieten the next one.
    #[tokio::test]
    async fn a_watcher_that_stood_down_stops_holding_what_it_was_already_told() {
        for state in ["muted", "unsubscribed"] {
            let db = migrated_db().await;
            seed(&db).await;
            tell(&db, "watcher").await;
            assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

            subscribe(&db, "watcher", state).await;
            assert!(
                holders_of_the_ask(&db).await.is_empty(),
                "{state} is read live, so it releases an ask raised before it"
            );
        }
    }

    #[tokio::test]
    async fn one_live_watcher_among_dead_ones_still_holds_the_ask() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES('gone','p','issue-1','complete',1,1)",
            (),
        )
        .await
        .unwrap();
        tell(&db, "watcher").await;
        tell(&db, "gone").await;
        assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

        db.execute("UPDATE jobs SET status='complete' WHERE id='watcher'", ())
            .await
            .unwrap();
        assert!(holders_of_the_ask(&db).await.is_empty());
    }

    /// A closed thread's session job stays `idle` rather than going terminal, so
    /// status alone would read it as a live holder forever and the ask would
    /// never reach anybody. This is the same dormancy rule the resume gate uses.
    #[tokio::test]
    async fn a_closed_threads_session_holds_nothing() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t','p','design','active','none',1,1);
             INSERT INTO jobs(id, thread_id, project_id, node_name, agent_config_id, status,
                              uri_segment, created_at, updated_at)
               VALUES('thread-session','t','p','Thread','thread','idle','thread',1,1);",
        )
        .await
        .unwrap();
        tell(&db, "thread-session").await;
        assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

        db.execute("UPDATE threads SET status='closed' WHERE id='t'", ())
            .await
            .unwrap();
        assert!(
            holders_of_the_ask(&db).await.is_empty(),
            "a closed thread will not answer, so its children's asks go to the operator"
        );
    }

    /// A key the predicate cannot classify names nobody, so it must fail OPEN --
    /// the operator hearing about an ask twice is recoverable, an ask nobody
    /// hears about is not.
    #[tokio::test]
    async fn an_unclassifiable_key_holds_nothing() {
        let db = migrated_db().await;
        seed(&db).await;
        push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "question:not-a-uri",
        )
        .await
        .unwrap();
        assert!(asks_held_by_agent(&db, &["question:not-a-uri"])
            .await
            .unwrap()
            .is_empty());
    }

    /// The age a channel's status surface reports: how long the ask has been sat
    /// on, which is the EARLIEST holder, not the most recent one told.
    #[tokio::test]
    async fn the_held_since_stamp_is_the_earliest_holders() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES('second','p','issue-1','running',1,1)",
            (),
        )
        .await
        .unwrap();
        tell(&db, "watcher").await;
        tell(&db, "second").await;
        db.execute(
            "UPDATE attention_pushes SET created_at = CASE recipient
                 WHEN 'watcher' THEN 500 ELSE 900 END",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            asks_held_by_agent(&db, &[ASK]).await.unwrap().get(ASK),
            Some(&500)
        );
    }

    /// The creator half of the same rule, and a regression: the central mute
    /// downgrade used to pass a `question:` key's suffix -- the ASK's URI --
    /// straight to the subscription matcher, where no issue subscription's
    /// `source_ref` could ever equal it. A parent that had muted a child was
    /// therefore still woken by every question and permission it raised.
    #[tokio::test]
    async fn a_muted_parent_takes_a_ride_along_for_its_childs_question() {
        for (prefix, content_ref) in [
            ("question", ASK_URI),
            (
                "permission",
                "cairn://p/proj/2/1/planner/permissions/perm-1",
            ),
            ("review", "cairn://p/proj/2"),
        ] {
            let db = migrated_db().await;
            seed(&db).await;
            subscribe(&db, "watcher", "muted").await;

            let (_, effective) = push(
                &db,
                "watcher",
                content_ref,
                Wake::Wake,
                Boundary::Event,
                &format!("{prefix}:{content_ref}"),
            )
            .await
            .unwrap();
            assert_eq!(
                effective,
                Wake::Passive,
                "a muted parent must ride along on a {prefix} from that child, not be roused"
            );
        }
    }

    /// Every channel provider asks this on a five-second sweep, so its cost has
    /// to follow the BATCH of asks in hand and not the table -- which carries
    /// every push the workspace has ever recorded, delivered ones included.
    #[tokio::test]
    async fn the_answerability_lookup_seeks_by_key() {
        let db = crate::storage::migrated_test_db("attention-push-held-plan.db").await;
        // One key, and the live review population's width (cairn/6512).
        for width in [1usize, 400] {
            let keys = (0..width)
                .map(|n| Value::Text(format!("review:cairn://p/proj/{n}")))
                .collect();
            let plan = query_plan(&db, &pushes_for_keys_sql(width), keys).await;
            assert!(
                plan.contains("idx_attention_pushes_key"),
                "the lookup is driven by the keys it was handed (migration 0233), \
                 at width {width}:\n{plan}"
            );
            assert!(
                !plan.contains("SCAN attention_pushes") && !plan.contains("SCAN ap"),
                "a scan here is the whole push history re-read every five seconds \
                 per provider, at width {width}:\n{plan}"
            );
        }
    }

    fn sample_push(key: &str, content_ref: &str) -> Push {
        Push {
            id: "placeholder".into(),
            recipient: "watcher".into(),
            content_ref: content_ref.into(),
            wake: Wake::Wake,
            boundary: Boundary::Event,
            key: key.into(),
            created_at: 1,
            delivered_event_id: None,
            generation: 1,
        }
    }

    /// The rendered plan for a statement, one node per line.
    async fn query_plan(db: &LocalDb, sql: &str, binds: Vec<Value>) -> String {
        let sql = format!("EXPLAIN QUERY PLAN {sql}");
        db.read(move |conn| {
            let sql = sql.clone();
            let binds = binds.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, binds).await?;
                let mut plan = String::new();
                while let Some(row) = rows.next().await? {
                    plan.push_str(&row.text(3)?);
                    plan.push('\n');
                }
                Ok(plan)
            })
        })
        .await
        .unwrap()
    }

    /// Subject resolution must cost the BACKLOG, never the workspace.
    ///
    /// The plan is the only seam where that difference is visible. The
    /// regression this pins returned the right rows, from the right number of
    /// statements, in one read transaction -- every cheaper assertion passed
    /// while a single sweep took 8.2 seconds and every enabled provider ran one
    /// every five seconds (CAIRN-4207). Only the plan said that resolving a
    /// 443-push backlog meant walking 16k artifacts.
    ///
    /// This planner keeps no table statistics and chooses among a table's
    /// indexes by predicate SHAPE alone, so both statements below regressed on a
    /// term that reads like a narrowing: `p.key IN (...)` on the issue
    /// statement, and `artifact_type = 'create-pr'` under a correlated subquery
    /// on the artifact statement. Each handed the planner a second candidate
    /// index keyed by something the WORKSPACE sizes, and it took it.
    ///
    /// Batch sizes here are deliberately larger than one. The issue statement's
    /// old plan flipped only once the number list passed a few dozen entries, so
    /// a single-value assertion watched the regression go by.
    #[tokio::test]
    async fn subject_resolution_statements_stay_on_the_backlog() {
        let db = migrated_db().await;
        // 400 is the live review population's width (cairn/6512): the channel
        // router resolves every unretired review push in one batch.
        for batch in [64, 400] {
            subject_resolution_plans_at(&db, batch).await;
        }
    }

    /// Both drains run on every MCP tool call, so their cost must follow the
    /// recipient's live backlog, never the push history retirement exists to
    /// leave behind. That holds only while they seek the partial index over
    /// active pending rows, `idx_attention_pushes_supersede` (migration 0196),
    /// which leads with the recipient and contains only those rows.
    /// The sort is expected: [`PENDING_DRAIN_ORDER`] leads with a steer
    /// priority no index can supply, so the drain sorts that small set.
    #[tokio::test]
    async fn pending_drains_seek_only_the_live_backlog() {
        let db = migrated_db().await;
        for (name, sql, binds) in [
            (
                "list_pending",
                pending_drain_sql(false),
                vec![Value::Text("r".into())],
            ),
            (
                "pending_at_boundary",
                pending_drain_sql(true),
                vec![Value::Text("r".into()), Value::Text("event".into())],
            ),
        ] {
            let plan = query_plan(&db, &sql, binds).await;
            assert!(
                plan.contains("SEARCH p USING INDEX idx_attention_pushes_supersede (recipient=?"),
                "{name} must seek a partial index over active pending rows:\n{plan}"
            );
            assert!(
                !plan.lines().any(|step| step.starts_with("SCAN ")),
                "{name} must never walk attention_pushes:\n{plan}"
            );
        }
    }

    async fn subject_resolution_plans_at(db: &LocalDb, batch: usize) {
        let issues = query_plan(
            db,
            &subject_issues_sql(batch),
            (0..batch as i64).map(Value::Integer).collect(),
        )
        .await;
        assert!(
            issues.contains("idx_issues_number"),
            "the batch's issue numbers must seek (migration 0195):\n{issues}"
        );
        assert!(
            !issues.contains("idx_issues_project_id"),
            "reaching issues through the project index loads every issue of \
             every project the backlog names, which is the workspace:\n{issues}"
        );

        let ids: Vec<Value> = (0..batch)
            .map(|n| Value::Text(format!("issue-{n}")))
            .collect();

        let facts = query_plan(db, &review_artifact_facts_sql(batch), ids.clone()).await;
        assert!(
            facts.contains("SEARCH j USING INDEX idx_jobs_issue_id")
                && facts.contains("SEARCH a USING INDEX idx_artifacts_job_id"),
            "the artifact facts must be reached from the batch's issues, \
             jobs(issue_id) into artifacts(job_id):\n{facts}"
        );
        assert!(
            !facts.contains("idx_artifacts_type"),
            "an artifact index keyed by TYPE is keyed by a property of the \
             workspace: every plan or create-pr artifact ever written matches \
             it, and intersecting that set per job is the 8.2-second sweep \
             coming back. Nothing in this statement may mention \
             artifact_type:\n{facts}"
        );

        assert!(
            facts.contains("SEARCH newer USING COVERING INDEX idx_artifacts_output_job_version"),
            "the head probe must seek the output\'s version chain:\n{facts}"
        );

        let merge_requests = query_plan(db, &review_merge_requests_sql(batch), ids).await;
        assert!(
            merge_requests.contains("SEARCH merge_requests USING INDEX idx_mr_issue"),
            "the merge-request arm seeks by issue (migration 0195):\n{merge_requests}"
        );
    }

    /// The batch resolves each push against its OWN subject. A single set query
    /// per arm makes it possible to smear one issue's verdict across the batch,
    /// so this pins live and dead pushes together in one drain.
    #[tokio::test]
    async fn a_mixed_batch_resolves_each_push_against_its_own_subject() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('issue-live','p',7,'Live','active','active','none',1,1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
               VALUES('job-live','p','issue-live','running',1,1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES('mr-live','job-live','p','issue-live','t','b','main','open',1,1);",
        )
        .await
        .unwrap();

        // `issue-1` (proj/2) has no PR, no artifact -> dead.
        // `issue-live` (proj/7) has an open PR -> live.
        // `direct:` has no referent -> always live.
        let batch = vec![
            sample_push("review:cairn://p/proj/2", ISSUE_URI),
            sample_push("review:cairn://p/proj/7", "cairn://p/proj/7"),
            sample_push("direct:whoever", "cairn://p/proj/2"),
            sample_push("review:cairn://p/proj/999", "cairn://p/proj/999"),
        ];
        assert_eq!(
            resolve_live(&db, &batch).await.unwrap(),
            // The last one names an issue that does not exist: fail OPEN, never
            // silently dropped.
            vec![false, true, true, true]
        );
    }

    /// Batching must not let one project's issue numbers resolve against
    /// another's. The set query binds numbers and project keys as independent
    /// lists, so their cross product reaches the row loop; only the exact
    /// (project, number) pairing may match.
    #[tokio::test]
    async fn subjects_do_not_cross_resolve_between_projects() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p2','w','Other','other','/tmp/other',1,1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('issue-other','p2',2,'Other','active','active','none',1,1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
               VALUES('job-other','p2','issue-other','running',1,1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES('mr-other','job-other','p2','issue-other','t','b','main','open',1,1);",
        )
        .await
        .unwrap();

        // Both are issue number 2. Only `other/2` has the open PR.
        let batch = vec![
            sample_push("review:cairn://p/proj/2", ISSUE_URI),
            sample_push("review:cairn://p/other/2", "cairn://p/other/2"),
        ];
        assert_eq!(
            resolve_live(&db, &batch).await.unwrap(),
            vec![false, true],
            "proj/2 must not inherit other/2's open PR"
        );
    }

    #[tokio::test]
    async fn production_payload_resolves_question_receipt_from_push_key() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute("INSERT INTO prompts(id, run_id, job_id, questions, response, uri_segment, created_at, answered_at, resolution_id, resolution_surface, resolution_provider, resolution_conversation, resolution_actor) VALUES('prompt-1','run-1','child-job','[]','yes','q-1',10,1786590456000,'receipt-q','channel_reply','telegram','telegram:chat-42','telegram:user-7')", ()).await.unwrap();
        let push = sample_push(
            "question:cairn://p/proj/2/1/planner/questions/q-1",
            ISSUE_URI,
        );
        let payload: serde_json::Value = serde_json::from_str(
            &push_event_content_json_with_resolutions(&db, &[push], "answer")
                .await
                .unwrap(),
        )
        .unwrap();
        let receipt = &payload["active"][0]["resolution"];
        assert_eq!(receipt["provider"], "telegram");
        assert_eq!(receipt["conversation"], "telegram:chat-42");
        assert_eq!(receipt["actor"], "telegram:user-7");
        assert_eq!(receipt["resolvedAt"], 1_786_590_456_000_i64);
    }

    #[tokio::test]
    async fn production_payload_resolves_permission_receipt_from_push_key() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute("INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, response, uri_segment, created_at, responded_at, resolution_id, resolution_surface, resolution_provider, resolution_conversation, resolution_actor) VALUES('permission-1','run-1','child-job','tool-1','Bash','{}','approved','once','perm-1',10,1786590456000,'receipt-p','channel_reply','discord','discord:guild/channel','discord:user-9')", ()).await.unwrap();
        let push = sample_push(
            "permission:cairn://p/proj/2/1/planner/permissions/perm-1",
            ISSUE_URI,
        );
        let payload: serde_json::Value = serde_json::from_str(
            &push_event_content_json_with_resolutions(&db, &[push], "approved")
                .await
                .unwrap(),
        )
        .unwrap();
        let receipt = &payload["active"][0]["resolution"];
        assert_eq!(receipt["surface"], "channel_reply");
        assert_eq!(receipt["provider"], "discord");
        assert_eq!(receipt["conversation"], "discord:guild/channel");
        assert_eq!(receipt["actor"], "discord:user-9");
        assert_eq!(receipt["resolvedAt"], 1_786_590_456_000_i64);
    }
    async fn delivered_event(db: &LocalDb, id: &str) -> Option<String> {
        let id = id.to_string();
        db.read(|conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT delivered_event_id FROM attention_pushes WHERE id=?1",
                        params![id.as_str()],
                    )
                    .await?;
                let out = match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                };
                Ok::<Option<String>, DbError>(out)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn muted_turn_checks_push_is_created_passively() {
        let db = migrated_db().await;
        seed(&db).await;
        let checks_uri = "cairn://p/proj/2/1/builder/checks";
        crate::wakes::mute(
            &db,
            "watcher",
            "condition",
            Some(checks_uri),
            None,
            None,
            None,
            "agent",
        )
        .await
        .unwrap();

        let (_, effective_wake) = push_with_fingerprint(
            &db,
            "watcher",
            checks_uri,
            Wake::Wake,
            Boundary::Event,
            &format!("turn-checks:{checks_uri}"),
            Some("state"),
        )
        .await
        .unwrap();

        assert_eq!(effective_wake, Wake::Passive);
        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].wake, Wake::Passive);
    }

    #[tokio::test]
    async fn push_inserts_a_pending_row() {
        let db = migrated_db().await;
        seed(&db).await;
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/builder",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();

        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);
        assert_eq!(pending[0].recipient, "watcher");
        assert_eq!(pending[0].wake, Wake::Wake);
        assert_eq!(pending[0].boundary, Boundary::Event);
        assert_eq!(pending[0].key, "review:cairn://p/proj/2");
        assert!(pending[0].delivered_event_id.is_none());
    }

    #[tokio::test]
    async fn push_supersedes_undelivered_same_key_in_place() {
        let db = migrated_db().await;
        seed(&db).await;
        let (first, _) = push(
            &db,
            "watcher",
            "ref-1",
            Wake::Passive,
            Boundary::Turn,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        let (second, _) = push(
            &db,
            "watcher",
            "ref-2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();

        // Same undelivered row replaced in place, content/wake/boundary updated.
        assert_eq!(first, second);
        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].content_ref, "ref-2");
        assert_eq!(pending[0].wake, Wake::Wake);
        assert_eq!(pending[0].boundary, Boundary::Event);
    }

    #[tokio::test]
    async fn two_directs_to_one_recipient_do_not_collapse() {
        let db = migrated_db().await;
        seed(&db).await;
        // Each direct is keyed by its own message id, so supersede-by-key never
        // merges two unread directs (CAIRN-1900): each is its own undelivered row.
        let (id1, w1) = push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/builder",
            Wake::Wake,
            Boundary::Event,
            "direct:msg-1",
        )
        .await
        .unwrap();
        let (id2, w2) = push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/builder",
            Wake::Wake,
            Boundary::Event,
            "direct:msg-2",
        )
        .await
        .unwrap();
        assert_ne!(id1, id2, "distinct direct keys must not supersede");
        // The `direct:` prefix is not issue-sourced, so the central mute downgrade
        // is a no-op and both stay rousing.
        assert_eq!(w1, Wake::Wake);
        assert_eq!(w2, Wake::Wake);
        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 2, "both unread directs remain queued");
    }

    /// A direct sent at `steer` drains ahead of older queued pushes, so the
    /// sender's "read this first" leads the next resume. The push row's wake
    /// level folds steer and queue together; the message keeps the difference.
    #[tokio::test]
    async fn a_steer_direct_drains_ahead_of_older_queued_pushes() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, urgency)
              VALUES('m-queue','direct','system','older, queued',100,'queue');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, urgency)
              VALUES('m-steer','direct','system','newer, steer',300,'steer');
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('queued','watcher','r','wake','event','direct:m-queue',100);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('issue','watcher','r','wake','event','k-issue',200);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('steered','watcher','r','wake','event','direct:m-steer',300);
            ",
        )
        .await
        .unwrap();

        let order = |pending: Vec<Push>| pending.into_iter().map(|p| p.id).collect::<Vec<_>>();
        assert_eq!(
            order(list_pending(&db, "watcher").await.unwrap()),
            vec!["steered", "queued", "issue"]
        );
        assert_eq!(
            order(
                pending_at_boundary(&db, "watcher", Boundary::Event)
                    .await
                    .unwrap()
            ),
            vec!["steered", "queued", "issue"]
        );
    }

    #[tokio::test]
    async fn delivered_push_is_not_superseded() {
        let db = migrated_db().await;
        seed(&db).await;
        let (first, _) = push(
            &db,
            "watcher",
            "ref-1",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        assert_eq!(
            stamp_delivered(&db, std::slice::from_ref(&first), "event-1")
                .await
                .unwrap(),
            1
        );

        // The delivered row has left the partial index, so the same key inserts a
        // fresh second row rather than superseding the delivered one.
        let (second, _) = push(
            &db,
            "watcher",
            "ref-2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        assert_ne!(first, second);

        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, second);
        assert_eq!(pending[0].content_ref, "ref-2");
    }

    #[tokio::test]
    async fn list_pending_excludes_delivered() {
        let db = migrated_db().await;
        seed(&db).await;
        let (a, _) = push(
            &db,
            "watcher",
            "ref-a",
            Wake::Wake,
            Boundary::Event,
            "review:a",
        )
        .await
        .unwrap();
        let (b, _) = push(
            &db,
            "watcher",
            "ref-b",
            Wake::Wake,
            Boundary::Event,
            "question:b",
        )
        .await
        .unwrap();
        assert_eq!(stamp_delivered(&db, &[a], "ev").await.unwrap(), 1);

        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, b);
    }

    #[tokio::test]
    async fn list_pending_orders_by_created_at() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('late','watcher','r','wake','event','k1',200);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('early','watcher','r','wake','event','k2',100);
            ",
        )
        .await
        .unwrap();

        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(
            pending.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
            vec!["early", "late"]
        );
    }

    /// Seed a pending turn bound to `run-1` and deliver one push on it through
    /// a briefing event, the way a queued launch does before admission decides.
    async fn deliver_on_queued_turn(db: &LocalDb) -> String {
        db.execute_script(
            "
            INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
              VALUES('sess2','child-job','claude','open',1,1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES('turn-q','sess2','run-1','child-job',1,'pending','follow_up',1,1);
            INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('brief-q','run-1','sess2','turn-q',1,1,'attention:briefing','{}',1);
            INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('prompt-q','run-1','sess2','turn-q',2,1,'user','{}',1);
            ",
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                for id in ["brief-q", "prompt-q"] {
                    cairn_db::storage::skyline_watermarks::record_event_insert(conn, id).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        let id = tell(db, "watcher").await;
        assert_eq!(
            stamp_delivered(db, std::slice::from_ref(&id), "brief-q")
                .await
                .unwrap(),
            1
        );
        id
    }

    async fn event_exists(db: &LocalDb, id: &str) -> bool {
        db.query_opt_text("SELECT id FROM events WHERE id=?1", (id.to_string(),))
            .await
            .unwrap()
            .is_some()
    }

    /// A launch that never reached a process returns its wake whole: the push
    /// is pending again and the briefing for a turn no agent ran is gone, while
    /// the turn's other events are untouched.
    #[tokio::test]
    async fn a_turn_that_never_reached_a_process_returns_its_delivery() {
        let db = migrated_db().await;
        seed(&db).await;
        let id = deliver_on_queued_turn(&db).await;

        assert_eq!(
            revert_turn_deliveries(&db, "turn-q", TurnDelivery::Unknown)
                .await
                .unwrap(),
            1
        );

        assert_eq!(delivered_event(&db, &id).await, None);
        assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);
        assert!(!event_exists(&db, "brief-q").await);
        assert!(
            event_exists(&db, "prompt-q").await,
            "only the briefing is a delivery; the turn's own events stay"
        );
    }

    /// Once the turn's run has gone live a process holds the prompt the push
    /// rode in, so the delivery happened and nothing is reverted, which is what
    /// lets every non-start exit call this without proving no earlier
    /// generation of the same launch ran.
    #[tokio::test]
    async fn a_turn_whose_run_went_live_keeps_its_delivery() {
        let db = migrated_db().await;
        seed(&db).await;
        let id = deliver_on_queued_turn(&db).await;
        db.execute("UPDATE runs SET started_at=5 WHERE id='run-1'", ())
            .await
            .unwrap();

        assert_eq!(
            revert_turn_deliveries(&db, "turn-q", TurnDelivery::Unknown)
                .await
                .unwrap(),
            0
        );

        assert_eq!(delivered_event(&db, &id).await.as_deref(), Some("brief-q"));
        assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
        assert!(event_exists(&db, "brief-q").await);
    }

    /// A live run proves nothing for a turn bound to it before a send that
    /// then failed. The caller that saw the failure says so, and the delivery
    /// is returned anyway.
    #[tokio::test]
    async fn a_known_failed_handoff_returns_its_delivery_even_on_a_live_run() {
        let db = migrated_db().await;
        seed(&db).await;
        let id = deliver_on_queued_turn(&db).await;
        db.execute("UPDATE runs SET started_at=5 WHERE id='run-1'", ())
            .await
            .unwrap();

        assert_eq!(
            revert_turn_deliveries(&db, "turn-q", TurnDelivery::NeverSent)
                .await
                .unwrap(),
            1
        );

        assert_eq!(delivered_event(&db, &id).await, None);
        assert!(!event_exists(&db, "brief-q").await);
    }

    /// A resume stamped P and Q; a newer push for P's key then started a fresh
    /// pending row P2; the launch failed. The revert must not collide with the
    /// supersede index: P gives way to P2, Q returns to pending, the briefing
    /// is removed, and nothing errors.
    #[tokio::test]
    async fn a_revert_gives_way_to_a_newer_pending_push_on_the_same_key() {
        let db = migrated_db().await;
        seed(&db).await;
        async fn push_on(db: &LocalDb, key: &str, content_ref: &str) -> String {
            push(db, "watcher", content_ref, Wake::Wake, Boundary::Event, key)
                .await
                .unwrap()
                .0
        }
        let p = push_on(&db, "resolved:cairn://p/proj/2", "old").await;
        let q = push_on(&db, "resolved:cairn://p/proj/3", "other").await;
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES('brief-x','run-1',1,1,'attention:briefing','{}',1)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            stamp_delivered(&db, &[p.clone(), q.clone()], "brief-x")
                .await
                .unwrap(),
            2
        );
        let p2 = push_on(&db, "resolved:cairn://p/proj/2", "new").await;
        assert_ne!(p2, p, "a delivered row is not superseded in place");

        assert_eq!(revert_delivery(&db, "brief-x").await.unwrap(), 1);

        let pending: Vec<(String, String)> = list_pending(&db, "watcher")
            .await
            .unwrap()
            .into_iter()
            .map(|push| (push.id, push.content_ref))
            .collect();
        assert_eq!(pending.len(), 2);
        assert!(pending.contains(&(q, "other".into())));
        assert!(pending.contains(&(p2, "new".into())));
        assert!(
            db.query_opt_text("SELECT id FROM attention_pushes WHERE id=?1", (p,))
                .await
                .unwrap()
                .is_none(),
            "the never-seen older row gives way to the newer one"
        );
        assert!(!event_exists(&db, "brief-x").await);
    }

    /// The turn-keyed revert shares the rule.
    #[tokio::test]
    async fn a_turn_revert_gives_way_to_a_newer_pending_push_on_the_same_key() {
        let db = migrated_db().await;
        seed(&db).await;
        let id = deliver_on_queued_turn(&db).await;
        let (content_ref, key) = db
            .query_one(
                "SELECT content_ref, key FROM attention_pushes WHERE id=?1",
                (id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        let (newer, _) = push(
            &db,
            "watcher",
            &content_ref,
            Wake::Wake,
            Boundary::Event,
            &key,
        )
        .await
        .unwrap();
        assert_ne!(newer, id);

        assert_eq!(
            revert_turn_deliveries(&db, "turn-q", TurnDelivery::NeverSent)
                .await
                .unwrap(),
            0
        );

        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, newer);
        assert!(!event_exists(&db, "brief-q").await);
    }

    #[tokio::test]
    async fn stamp_delivered_is_idempotent_under_null_guard() {
        let db = migrated_db().await;
        seed(&db).await;
        let (id, _) = push(
            &db,
            "watcher",
            "ref",
            Wake::Wake,
            Boundary::Event,
            "review:x",
        )
        .await
        .unwrap();

        assert_eq!(
            stamp_delivered(&db, std::slice::from_ref(&id), "ev-1")
                .await
                .unwrap(),
            1
        );
        // Second stamp is a no-op; the original event id stands.
        assert_eq!(
            stamp_delivered(&db, std::slice::from_ref(&id), "ev-2")
                .await
                .unwrap(),
            0
        );
        assert_eq!(delivered_event(&db, &id).await, Some("ev-1".to_string()));
        assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pending_at_boundary_keeps_passive_filters_boundary() {
        let db = migrated_db().await;
        seed(&db).await;
        push(
            &db,
            "watcher",
            "r1",
            Wake::Wake,
            Boundary::Event,
            "review:a",
        )
        .await
        .unwrap();
        push(
            &db,
            "watcher",
            "r2",
            Wake::Passive,
            Boundary::Event,
            "catchup:b",
        )
        .await
        .unwrap();
        push(&db, "watcher", "r3", Wake::Wake, Boundary::Turn, "review:c")
            .await
            .unwrap();

        // Boundary still filters (the Turn push is excluded), but the wake axis no
        // longer does: both Event-boundary pushes come back, passive included.
        let at_event = pending_at_boundary(&db, "watcher", Boundary::Event)
            .await
            .unwrap();
        let mut keys: Vec<&str> = at_event.iter().map(|p| p.key.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["catchup:b", "review:a"]);
    }

    #[tokio::test]
    async fn push_with_fingerprint_persists_and_latest_reads_it_back() {
        let db = migrated_db().await;
        seed(&db).await;

        // No prior push for the key -> outer None.
        assert!(latest_push_fingerprint(&db, "watcher", "review:k")
            .await
            .unwrap()
            .is_none());

        push_with_fingerprint(
            &db,
            "watcher",
            "ref-1",
            Wake::Wake,
            Boundary::Event,
            "review:k",
            Some("fp-A"),
        )
        .await
        .unwrap();
        assert_eq!(
            latest_push_fingerprint(&db, "watcher", "review:k")
                .await
                .unwrap(),
            Some(Some("fp-A".to_string()))
        );

        // Supersede in place updates the fingerprint on the same undelivered row.
        push_with_fingerprint(
            &db,
            "watcher",
            "ref-2",
            Wake::Wake,
            Boundary::Event,
            "review:k",
            Some("fp-B"),
        )
        .await
        .unwrap();
        assert_eq!(
            latest_push_fingerprint(&db, "watcher", "review:k")
                .await
                .unwrap(),
            Some(Some("fp-B".to_string()))
        );
        assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);

        // A plain push leaves the fingerprint NULL -> Some(None).
        push(
            &db,
            "watcher",
            "r",
            Wake::Passive,
            Boundary::Event,
            "resolved:k2",
        )
        .await
        .unwrap();
        assert_eq!(
            latest_push_fingerprint(&db, "watcher", "resolved:k2")
                .await
                .unwrap(),
            Some(None)
        );
    }

    #[tokio::test]
    async fn latest_fingerprint_uses_insertion_order_for_same_second_delivered_states() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "
            INSERT INTO attention_pushes
              (id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id, fingerprint)
            VALUES
              ('z-old-random-order', 'watcher', 'ref', 'wake', 'event', 'turn-checks:k', 42, 'event-a', 'red-a'),
              ('m-middle-random-order', 'watcher', 'ref', 'passive', 'event', 'turn-checks:k', 42, 'event-green', 'green'),
              ('a-new-random-order', 'watcher', 'ref', 'wake', 'event', 'turn-checks:k', 42, 'event-b', 'red-b');
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            latest_push_fingerprint(&db, "watcher", "turn-checks:k")
                .await
                .unwrap(),
            Some(Some("red-b".to_string()))
        );
    }

    #[tokio::test]
    async fn lazy_resolve_review_lives_with_open_pr_skips_when_merged() {
        let db = migrated_db().await;
        seed(&db).await;
        let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/builder");

        // No merge_request row -> nothing open -> resolved.
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','open',1,1);",
        )
        .await
        .unwrap();
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr';")
            .await
            .unwrap();
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_question_lives_until_answered() {
        let db = migrated_db().await;
        seed(&db).await;
        let p = sample_push(
            "question:cairn://p/proj/2/1/planner/questions/q-1",
            ISSUE_URI,
        );

        // No prompt -> resolved.
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script(
            "INSERT INTO prompts(id, run_id, questions, response, created_at)
             VALUES('q','run-1','[]',NULL,1);",
        )
        .await
        .unwrap();
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script("UPDATE prompts SET response='answered' WHERE id='q';")
            .await
            .unwrap();
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());

        // A withdrawn question resolves the push too: it has no answer and
        // never will.
        db.execute_script(
            "UPDATE prompts SET response=NULL, withdrawn_at=2, withdrawn_cause='operator_stop' WHERE id='q';",
        )
        .await
        .unwrap();
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_permission_lives_until_decided() {
        let db = migrated_db().await;
        seed(&db).await;
        let p = sample_push(
            "permission:cairn://p/proj/2/1/builder/permissions/perm-1",
            ISSUE_URI,
        );

        assert!(!lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script(
            "INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
             VALUES('perm','run-1','tu','bash','{}','pending',1);",
        )
        .await
        .unwrap();
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script("UPDATE permission_requests SET status='allowed' WHERE id='perm';")
            .await
            .unwrap();
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_question_dead_when_issue_terminal() {
        let db = migrated_db().await;
        seed(&db).await;
        let p = sample_push(
            "question:cairn://p/proj/2/1/planner/questions/q-1",
            ISSUE_URI,
        );
        db.execute_script(
            "INSERT INTO prompts(id, run_id, questions, response, created_at)
             VALUES('q','run-1','[]',NULL,1);",
        )
        .await
        .unwrap();
        // Pending prompt + active issue -> live.
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        // The issue terminalizes with the prompt still pending: the push is dead
        // even though nothing resolved the prompts row.
        db.execute_script("UPDATE issues SET status='merged' WHERE id='issue-1';")
            .await
            .unwrap();
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_review_lives_with_unconfirmed_plan_artifact_no_pr() {
        let db = migrated_db().await;
        seed(&db).await;
        // A plan-review push: content_ref is a /plan node URI, no merge_request.
        let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/planner/plan");
        // No PR and no artifact yet -> dead.
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-plan','child-job','plan',1,'{}',1,'plan',0,1,1);",
        )
        .await
        .unwrap();
        // Unconfirmed plan artifact, still no PR -> live (the plan-review fix).
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script("UPDATE artifacts SET confirmed=1 WHERE id='a-plan';")
            .await
            .unwrap();
        // Confirmed + no PR -> dead.
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_review_uses_confirmation_of_any_output_head() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,parent_job_id,status,created_at,updated_at)
               VALUES('legacy-task','p','issue-1','exec-1','child-job','complete',1,1);
             INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,confirmed,created_at,updated_at)
               VALUES('legacy-return','legacy-task','return','return','{}',1,0,1,1);",
        )
        .await
        .unwrap();
        assert_eq!(review_verdict(&db).await, Verdict::Suspended);
        for kind in ["report", "custom-review-output"] {
            let p = sample_push(
                "review:cairn://p/proj/2",
                &format!("cairn://p/proj/2/1/planner/{kind}"),
            );
            db.execute_script(format!(
                "INSERT INTO artifacts
                   (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES('{kind}-1','child-job','{kind}',1,'{{}}',1,'{kind}',0,1,1);"
            ))
            .await
            .unwrap();
            assert_eq!(review_verdict(&db).await, Verdict::Live);
            assert!(lazy_resolve_live(&db, &p).await.unwrap());

            // Confirmation affects only the new head, not its older version.
            db.execute_script(format!(
                "INSERT INTO artifacts
                   (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES('{kind}-2','child-job','{kind}',1,'{{}}',2,'{kind}',1,2,2);"
            ))
            .await
            .unwrap();
            assert_eq!(
                review_verdict(&db).await,
                Verdict::Terminal(RetirementReason::ReviewResolved)
            );
            assert!(!lazy_resolve_live(&db, &p).await.unwrap());
        }
    }

    #[tokio::test]
    async fn lazy_resolve_review_lives_with_confirmed_create_pr_no_mr() {
        let db = migrated_db().await;
        seed(&db).await;
        // The incident (CAIRN-2410): a builder wrote a `create-pr` artifact that
        // AUTO-confirmed on write (CAIRN-1219), and the PR has not opened yet
        // (no merge_requests row). Before the fix this window read DEAD, silently
        // dropping the idle coordinator's review wake. It must read LIVE.
        let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/builder");
        // No artifact and no PR -> dead.
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr','child-job','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
        // Confirmed create-pr artifact, no MR row yet -> LIVE (arm 3, the fix).
        assert!(lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_review_dead_when_mr_merged_despite_confirmed_create_pr() {
        let db = migrated_db().await;
        seed(&db).await;
        // Guards against over-widening arm 3: once a merge_requests row exists,
        // arm 1 is authoritative. A merged PR is a dead review even though the
        // confirmed create-pr artifact that opened it still exists.
        let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/builder");
        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr','child-job','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
        // Pre-open window: confirmed create-pr, no MR row -> live via arm 3.
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        // The PR opened and then merged. Arm 1's no-MR-row guard hands control to
        // the row: a merged row makes the review dead, arm 3 no longer applies.
        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','merged',1,1);",
        )
        .await
        .unwrap();
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }

    #[tokio::test]
    async fn lazy_resolve_informational_prefixes_are_always_live() {
        let db = migrated_db().await;
        seed(&db).await;
        for key in [
            "catchup:cairn://p/proj/2/1/child",
            "direct:cairn://p/proj/2",
            "weird",
        ] {
            let p = sample_push(key, ISSUE_URI);
            assert!(
                lazy_resolve_live(&db, &p).await.unwrap(),
                "{key} should be informational/live"
            );
        }
    }

    /// `resolved:` used to sit in the list above. It does not name a referent in
    /// a table of its own, which is why it read as informational — but it does
    /// name one: the issue's terminal status, which is the entire content of the
    /// notice. Tying the push to it is what stops a coordinator being woken to
    /// hear about a merge that was undone before it drained (CAIRN-4756).
    #[tokio::test]
    async fn a_resolution_notice_follows_the_issue_it_announces() {
        let db = migrated_db().await;
        seed(&db).await;
        let push = sample_push(&format!("resolved:{ISSUE_URI}"), ISSUE_URI);

        assert!(
            !lazy_resolve_live(&db, &push).await.unwrap(),
            "an active issue has no resolution to announce"
        );

        db.execute(
            "UPDATE issues SET status = 'merged' WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
        assert!(
            lazy_resolve_live(&db, &push).await.unwrap(),
            "the notice delivers while the resolution it names holds"
        );

        // Reopened before the watcher drained: suspended, never retired, so a
        // genuine re-resolution makes it deliverable again.
        db.execute(
            "UPDATE issues SET status = 'active' WHERE id = 'issue-1'",
            (),
        )
        .await
        .unwrap();
        assert!(!lazy_resolve_live(&db, &push).await.unwrap());
        assert_eq!(
            resolve_verdicts(&db, std::slice::from_ref(&push))
                .await
                .unwrap(),
            vec![Verdict::Suspended]
        );
    }

    /// Seed an open merge_request for the subject issue so a `review:` push's
    /// referent resolves as live.
    async fn open_mr(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-open','child-job','p','issue-1','t','b','main','open',1,1);",
        )
        .await
        .unwrap();
    }

    const REVIEW_KEY: &str = "review:cairn://p/proj/2";

    /// The recorded retirement reason for a push, or `None` while it is pending.
    /// 0196's CHECK makes reason and timestamp inseparable, so the reason alone
    /// witnesses both.
    async fn retirement_reason_of(db: &LocalDb, id: &str) -> Option<String> {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT retirement_reason FROM attention_pushes WHERE id=?1",
                        (id,),
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .unwrap()
    }

    async fn count_where(db: &LocalDb, predicate: &str) -> i64 {
        let sql = format!("SELECT COUNT(*) FROM attention_pushes WHERE {predicate}");
        db.read(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, ()).await?;
                rows.next().await?.expect("count row").i64(0)
            })
        })
        .await
        .unwrap()
    }

    async fn only_pending_id(db: &LocalDb) -> String {
        list_pending(db, "watcher").await.unwrap()[0].id.clone()
    }

    /// The central claim: a drain that proves a referent resolved writes that
    /// down ONCE, the row leaves every pending view, and it is still there to
    /// read afterwards. Retiring is not deleting and not delivering.
    #[tokio::test]
    async fn a_resolved_review_retires_once_and_survives_as_audit_history() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            REVIEW_KEY,
        )
        .await
        .unwrap();
        let id = only_pending_id(&db).await;

        // While the merge request is open the push is live and untouched.
        assert_eq!(list_pending_live(&db, "watcher").await.unwrap().len(), 1);
        assert_eq!(retirement_reason_of(&db, &id).await, None);

        db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-open';")
            .await
            .unwrap();

        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert_eq!(
            retirement_reason_of(&db, &id).await.as_deref(),
            Some("review_resolved"),
            "a merged merge request proves the review this push named has been had"
        );

        // Retained as audit history, never delivered, invisible to every
        // pending view including the idle-resume gate.
        assert_eq!(count_where(&db, "1=1").await, 1, "retiring must not delete");
        assert_eq!(count_where(&db, "delivered_event_id IS NOT NULL").await, 0);
        assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
        assert!(pending_at_boundary(&db, "watcher", Boundary::Event)
            .await
            .unwrap()
            .is_empty());
        assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());

        // A second pass has nothing left to do: the row is no longer a
        // candidate, which is the whole point of writing the conclusion down.
        let verdicts = resolve_verdicts(&db, &[]).await.unwrap();
        assert!(verdicts.is_empty());
        assert_eq!(
            retire_terminal(&db, &[], &[]).await.unwrap(),
            0,
            "a settled recipient must perform no retirement writes"
        );
    }

    /// Each resolvable prefix retires under its own reason, so the audit trail
    /// says which referent resolved rather than merely that something did.
    #[tokio::test]
    async fn answered_questions_and_decided_permissions_retire_with_their_own_reasons() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO prompts(id, run_id, questions, response, created_at)
               VALUES('q','run-1','[]','answered',1);
             INSERT INTO permission_requests
               (id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
               VALUES('perm','run-1','tu','bash','{}','allowed',1);",
        )
        .await
        .unwrap();
        push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            "question:cairn://p/proj/2/1/planner/questions/q-1",
        )
        .await
        .unwrap();
        push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            "permission:cairn://p/proj/2/1/builder/permissions/perm-1",
        )
        .await
        .unwrap();

        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert_eq!(
            count_where(&db, "retirement_reason='question_resolved'").await,
            1
        );
        assert_eq!(
            count_where(&db, "retirement_reason='permission_resolved'").await,
            1
        );
    }

    /// The distinction retirement exists to respect. None of these referents is
    /// deliverable, and none of them is terminal: an unanswered question is
    /// suppressed only by its issue's state, and a review push on an open issue
    /// that produced neither a merge request nor a plan has nothing to prove
    /// resolution with. Retiring either would destroy an obligation that
    /// reopening the issue, or the run producing its PR, restores.
    #[tokio::test]
    async fn a_suppressed_or_unevidenced_referent_is_never_retired() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO prompts(id, run_id, questions, response, created_at)
               VALUES('q','run-1','[]',NULL,1);
             UPDATE issues SET status='closed' WHERE id='issue-1';
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('issue-open','p',3,'Open','active','active','none',1,1);",
        )
        .await
        .unwrap();
        push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            "question:cairn://p/proj/2/1/planner/questions/q-1",
        )
        .await
        .unwrap();
        // A review push whose open issue carries no merge request and no plan.
        push(
            &db,
            "watcher",
            "cairn://p/proj/3",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/3",
        )
        .await
        .unwrap();

        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert_eq!(
            count_where(&db, "retired_at IS NOT NULL").await,
            0,
            "not deliverable is not the same as terminal"
        );
        assert_eq!(
            list_pending(&db, "watcher").await.unwrap().len(),
            2,
            "both must remain pending, so reopening the issue restores them"
        );
    }

    /// Fail-open cases must fail open in BOTH directions: still delivered, and
    /// never retired. Absence of understanding is not evidence of resolution.
    #[tokio::test]
    async fn informational_and_unresolvable_pushes_are_never_retired() {
        let db = migrated_db().await;
        seed(&db).await;
        for (key, content_ref) in [
            ("catchup:cairn://p/proj/2/1/planner", ISSUE_URI),
            ("direct:cairn://p/proj/2", ISSUE_URI),
            ("review:not-a-uri", "not-a-uri"),
            ("review:cairn://p/proj/9999", "cairn://p/proj/9999"),
        ] {
            push(
                &db,
                "watcher",
                content_ref,
                Wake::Wake,
                Boundary::Event,
                key,
            )
            .await
            .unwrap();
        }

        assert_eq!(
            list_pending_live(&db, "watcher").await.unwrap().len(),
            4,
            "informational, unparseable, and missing-issue pushes stay deliverable"
        );
        assert_eq!(count_where(&db, "retired_at IS NOT NULL").await, 0);
    }

    /// Delivery and retirement are mutually exclusive terminal writes, and the
    /// stamping guard is what keeps a retired row from being re-sealed as
    /// delivered by a drain that classified it before it was retired.
    #[tokio::test]
    async fn a_retired_row_cannot_be_stamped_delivered() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            REVIEW_KEY,
        )
        .await
        .unwrap();
        let id = only_pending_id(&db).await;
        db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-open';")
            .await
            .unwrap();
        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());

        let stamped = stamp_delivered(&db, std::slice::from_ref(&id), "event-late")
            .await
            .unwrap();
        assert_eq!(stamped, 0, "a retired row is not deliverable");
        assert_eq!(count_where(&db, "delivered_event_id IS NOT NULL").await, 0);
        assert_eq!(
            retirement_reason_of(&db, &id).await.as_deref(),
            Some("review_resolved"),
            "a refused stamp must leave the retirement intact"
        );
    }

    /// Supersession is scoped to ACTIVE pending rows, while the fingerprint
    /// history spans everything. Together those two facts mean an unchanged
    /// source state stays deduplicated against retired history, and a genuinely
    /// changed one opens a fresh row instead of reviving a retired one.
    #[tokio::test]
    async fn a_changed_source_state_inserts_a_fresh_row_beside_retired_history() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        push_with_fingerprint(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            REVIEW_KEY,
            Some("fp-A"),
        )
        .await
        .unwrap();
        let retired = only_pending_id(&db).await;
        db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-open';")
            .await
            .unwrap();
        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert!(retirement_reason_of(&db, &retired).await.is_some());

        // History is unbroken across retirement, so a creator that recomputes
        // the same fingerprint still knows not to re-fire.
        assert_eq!(
            latest_push_fingerprint(&db, "watcher", REVIEW_KEY)
                .await
                .unwrap(),
            Some(Some("fp-A".to_string())),
            "retirement must not erase the deduplication history"
        );

        // A new review on the same key -- the merge request is open again, so
        // there is something to look at once more. The retired row has left the
        // supersede index, so this inserts rather than reviving it in place.
        db.execute_script("UPDATE merge_requests SET status='open' WHERE id='mr-open';")
            .await
            .unwrap();
        push_with_fingerprint(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            REVIEW_KEY,
            Some("fp-B"),
        )
        .await
        .unwrap();

        assert_eq!(
            count_where(&db, "1=1").await,
            2,
            "a fresh row, not a revival"
        );
        assert_eq!(
            retirement_reason_of(&db, &retired).await.as_deref(),
            Some("review_resolved"),
            "the retired row must stay retired"
        );
        let pending = list_pending_live(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_ne!(pending[0].id, retired);
    }

    /// The rerun case, and the one retirement is most dangerous in.
    ///
    /// An issue whose earlier run merged keeps that merged `merge_requests` row
    /// forever. So when the NEXT run writes its `create-pr` artifact and its
    /// review push, the issue simultaneously has a create-pr artifact and a
    /// non-open merge request -- which reads exactly like "the review has been
    /// had" unless the evidence is tied to a generation.
    ///
    /// Getting this wrong is worse than the bug retirement fixes. Previously
    /// this window was merely filtered and went live the moment the new PR row
    /// landed; retiring it makes the drop permanent and silent, which is
    /// CAIRN-2410 made durable.
    ///
    /// The push must survive the window as a PENDING row and become live when
    /// its own merge request opens -- the same row, not a replacement.
    #[tokio::test]
    async fn a_rerun_awaiting_its_pr_row_is_suspended_not_retired() {
        let db = migrated_db().await;
        seed(&db).await;
        // The previous generation: a merge request that has already merged.
        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-old','child-job','p','issue-1','t','b1','main','merged',10,10);
             INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES('child-job-2','p','issue-1','exec-1','builder','builder','running','sess3',100,100);",
        )
        .await
        .unwrap();

        // The rerun writes its create-pr artifact (auto-confirmed on write,
        // CAIRN-1219) and the review push. The new PR row has not landed yet.
        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr-2','child-job-2','create-pr',1,'{}',1,'create-pr',1,100,100);",
        )
        .await
        .unwrap();
        push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            REVIEW_KEY,
        )
        .await
        .unwrap();
        let id = only_pending_id(&db).await;

        // Not deliverable during the window -- unchanged from before retirement
        // existed -- but emphatically not retired.
        assert!(
            list_pending_live(&db, "watcher").await.unwrap().is_empty(),
            "the pre-open window still reads not-live, exactly as before"
        );
        assert_eq!(
            retirement_reason_of(&db, &id).await,
            None,
            "the old generation's merged merge request is not evidence about \
             this push; retiring here would drop the rerun's review for good"
        );
        assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);

        // The rerun's own merge request opens.
        db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-new','child-job-2','p','issue-1','t','b2','main','open',200,200);",
        )
        .await
        .unwrap();

        let live = list_pending_live(&db, "watcher").await.unwrap();
        assert_eq!(live.len(), 1, "the review becomes deliverable");
        assert_eq!(
            live[0].id, id,
            "the SAME row goes live -- it was never retired and nothing was \
             recreated in its place"
        );

        // And once that merge request merges, it finally retires.
        db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-new';")
            .await
            .unwrap();
        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert_eq!(
            retirement_reason_of(&db, &id).await.as_deref(),
            Some("review_resolved"),
            "the generation guard defers retirement, it does not prevent it"
        );
    }

    /// One verdict for the seeded issue's review key.
    async fn review_verdict(db: &LocalDb) -> Verdict {
        resolve_verdict_refs(db, &[(REVIEW_KEY, ISSUE_URI)])
            .await
            .unwrap()[0]
    }

    /// A builder revises its `create-pr` artifact after its PR opened -- a
    /// review reply, a rebase. That revision is the same run as the PR, not a
    /// rerun waiting for one, so once that PR merges the review is over. Read by
    /// time alone this was `Suspended` forever, which is how almost every merged
    /// issue's review stayed in the channel router's sweep.
    #[tokio::test]
    async fn a_create_pr_revised_after_its_own_pr_opened_does_not_hold_the_review() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr-1','child-job','create-pr',1,'{}',1,'create-pr',1,40,40),
                   ('a-pr-2','child-job','create-pr',1,'{}',2,'create-pr',1,100,100);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','merged',50,50);",
        )
        .await
        .unwrap();
        assert_eq!(
            review_verdict(&db).await,
            Verdict::Terminal(RetirementReason::ReviewResolved),
            "a revision from the job that opened the merged PR is not a new generation"
        );
    }

    /// The rerun case read through the verdict directly: a newer `create-pr`
    /// from a DIFFERENT job, one with no merge request, still defers retirement.
    #[tokio::test]
    async fn a_create_pr_from_a_job_without_a_pr_is_still_a_rerun() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute_script(
            "INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES('child-job-2','p','issue-1','exec-1','builder','builder','running','sess3',100,100);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','merged',50,50);
             INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr-1','child-job','create-pr',1,'{}',1,'create-pr',1,40,40),
                   ('a-pr-2','child-job-2','create-pr',1,'{}',1,'create-pr',1,100,100);",
        )
        .await
        .unwrap();
        assert_eq!(review_verdict(&db).await, Verdict::Suspended);
    }

    /// A resolved issue ends its review whatever its rows say. Both of these
    /// read `Live` before, because the verdict never looked at issue status,
    /// and both are shapes the live workspace holds hundreds of.
    #[tokio::test]
    async fn a_resolved_issue_ends_its_review_whatever_its_rows_say() {
        let db = migrated_db().await;
        seed(&db).await;
        // Merged, with a plan nobody confirmed.
        db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-plan','child-job','plan',1,'{}',1,'plan',0,1,1);
             UPDATE issues SET status='merged' WHERE id='issue-1';",
        )
        .await
        .unwrap();
        assert_eq!(
            review_verdict(&db).await,
            Verdict::Terminal(RetirementReason::ReviewResolved)
        );

        // Closed, with a merge-request row that was never closed.
        db.execute_script(
            "DELETE FROM artifacts; UPDATE issues SET status='closed' WHERE id='issue-1';",
        )
        .await
        .unwrap();
        open_mr(&db).await;
        assert_eq!(
            review_verdict(&db).await,
            Verdict::Terminal(RetirementReason::ReviewResolved)
        );

        // `failed` is not resolved: a failed issue can be rerun, so an open PR
        // on one is still a review to have.
        db.execute_script("UPDATE issues SET status='failed' WHERE id='issue-1';")
            .await
            .unwrap();
        assert_eq!(review_verdict(&db).await, Verdict::Live);
    }

    /// Resolution retires the review rows it ends, delivered ones included.
    /// Nearly every review row is delivered within seconds of being raised, so
    /// a pending-only retirement retired almost nothing.
    #[tokio::test]
    async fn resolving_an_issue_retires_its_delivered_review() {
        let db = migrated_db().await;
        seed(&db).await;
        let (id, _) = push(
            &db,
            "watcher",
            ISSUE_URI,
            Wake::Wake,
            Boundary::Event,
            REVIEW_KEY,
        )
        .await
        .unwrap();
        assert_eq!(
            stamp_delivered(&db, std::slice::from_ref(&id), "ev-1")
                .await
                .unwrap(),
            1
        );

        let retired = db
            .write(|conn| {
                Box::pin(async move {
                    retire_reviews_of_resolved_issue_conn(conn, ISSUE_URI, 500).await
                })
            })
            .await
            .unwrap();
        assert_eq!(retired, 1);
        assert_eq!(
            retirement_reason_of(&db, &id).await.as_deref(),
            Some("review_resolved")
        );
        assert_eq!(
            delivered_event(&db, &id).await,
            Some("ev-1".to_string()),
            "retiring keeps the delivery record"
        );
    }

    #[tokio::test]
    async fn pending_deliverable_live_includes_passive_excludes_turn_and_resolved() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        // wake + event + live referent -> drained at the event boundary.
        push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        // passive + event -> NOW included: it rides along inline on the active
        // turn (wake level governs idle-waking, not the busy boundary drain).
        push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/child",
            Wake::Passive,
            Boundary::Event,
            "catchup:cairn://p/proj/2/1/child",
        )
        .await
        .unwrap();
        // wake but turn boundary -> excluded: not an event-boundary push.
        push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Turn,
            "review:turn",
        )
        .await
        .unwrap();
        // wake + event but referent resolved (no pending prompt for this question)
        // -> excluded: lazy_resolve drops a dead push.
        push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "question:cairn://p/proj/2",
        )
        .await
        .unwrap();

        let drained = pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap();
        let mut keys: Vec<&str> = drained.iter().map(|p| p.key.as_str()).collect();
        keys.sort_unstable();
        // Both live Event-boundary pushes, every wake level; Turn and resolved out.
        assert_eq!(
            keys,
            vec![
                "catchup:cairn://p/proj/2/1/child",
                "review:cairn://p/proj/2"
            ]
        );
        // Rendered into non-empty reminder lines for the agent.
        for p in &drained {
            assert!(!render_push(p).is_empty());
        }
    }

    #[tokio::test]
    async fn list_pending_live_includes_passive_excludes_resolved() {
        let db = migrated_db().await;
        seed(&db).await;
        // passive informational push: always live, rides along on resume.
        push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/child",
            Wake::Passive,
            Boundary::Event,
            "catchup:cairn://p/proj/2/1/child",
        )
        .await
        .unwrap();
        // review push with NO open MR -> referent resolved -> skipped at drain.
        push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();

        let live = list_pending_live(&db, "watcher").await.unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].wake, Wake::Passive);
        assert_eq!(live[0].key, "catchup:cairn://p/proj/2/1/child");
    }

    #[tokio::test]
    async fn has_pending_waking_live_true_for_wake_false_for_passive() {
        let db = migrated_db().await;
        seed(&db).await;
        // Passive-only queue: never a reason to resume an idle agent.
        push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/child",
            Wake::Passive,
            Boundary::Event,
            "catchup:cairn://p/proj/2/1/child",
        )
        .await
        .unwrap();
        assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());

        // A live wake push (any boundary) IS a reason to resume.
        open_mr(&db).await;
        push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Turn,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        assert!(has_pending_waking_live(&db, "watcher").await.unwrap());
    }

    /// The motivating CAIRN-2028 scenario: a passive `direct:` note (the clean
    /// auto-rebase notice) addressed to a busy recipient. It must drain at the
    /// recipient's next event boundary, yet never count as a reason to wake an
    /// idle agent. Both halves of the contract are locked here.
    #[tokio::test]
    async fn passive_direct_delivers_at_event_boundary_without_waking_idle() {
        let db = migrated_db().await;
        seed(&db).await;
        // Mirror insert_system_direct_push_conn: wake='passive', boundary='event',
        // key='direct:{id}'. A `direct:` referent is always live.
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Passive,
            Boundary::Event,
            "direct:msg-1",
        )
        .await
        .unwrap();

        // (a) A busy recipient drains it at the event boundary despite being passive.
        let drained = pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap();
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].key, "direct:msg-1");
        // (c) ...but it is never a reason to wake an idle agent.
        assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());

        // (b) Carrying event + stamp in one transaction marks it delivered.
        let pid = id.clone();
        db.write(|conn| {
            let pid = pid.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES('carry-direct','run-1',1,1,'system:message','{}',1)",
                    (),
                )
                .await?;
                let receipt = PushReceipt { id: pid, generation: 1 };
                let n = stamp_delivered_conn(conn, &[receipt], "carry-direct").await?;
                assert_eq!(n, 1);
                Ok::<(), DbError>(())
            })
        })
        .await
        .unwrap();

        assert_eq!(
            delivered_event(&db, &id).await,
            Some("carry-direct".to_string())
        );
        // Delivered row leaves the queue -> a second drain finds nothing.
        assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap()
            .is_empty());
        // (c) still holds after delivery: never woke an idle agent.
        assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());
    }

    #[tokio::test]
    async fn stamp_commits_atomically_with_carrying_event() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        // Unstamped until a carrying event exists.
        assert!(delivered_event(&db, &id).await.is_none());

        // Event INSERT + stamp in ONE transaction.
        let pid = id.clone();
        db.write(|conn| {
            let pid = pid.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES('carry-1','run-1',1,1,'system:message','{}',1)",
                    (),
                )
                .await?;
                let receipt = PushReceipt { id: pid, generation: 1 };
                let n = stamp_delivered_conn(conn, &[receipt], "carry-1").await?;
                assert_eq!(n, 1);
                Ok::<(), DbError>(())
            })
        })
        .await
        .unwrap();

        assert_eq!(delivered_event(&db, &id).await, Some("carry-1".to_string()));
        // Delivered row leaves the queue -> a second drain finds nothing.
        assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn rolled_back_carrying_event_leaves_push_pending() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();

        // Event INSERT + stamp, then force the transaction to roll back.
        let pid = id.clone();
        let res = db
            .write(|conn| {
                let pid = pid.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                         VALUES('carry-x','run-1',1,1,'system:message','{}',1)",
                        (),
                    )
                    .await?;
                    let receipt = PushReceipt { id: pid, generation: 1 };
                    stamp_delivered_conn(conn, &[receipt], "carry-x").await?;
                    Err::<(), DbError>(DbError::Row("forced rollback".into()))
                })
            })
            .await;
        assert!(res.is_err());

        // Event and stamp roll back together: the push stays pending and redelivers.
        assert!(delivered_event(&db, &id).await.is_none());
        assert_eq!(list_pending_live(&db, "watcher").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn second_drain_after_stamp_excludes_push() {
        let db = migrated_db().await;
        seed(&db).await;
        open_mr(&db).await;
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();

        let first = pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap();
        assert_eq!(first.len(), 1);

        assert_eq!(stamp_delivered(&db, &[id], "carry-1").await.unwrap(), 1);

        // A second drain finds nothing to re-render or re-stamp.
        assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap()
            .is_empty());
        assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
        assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());
    }

    // ---- Catch-up read cursors (CAIRN-1894) ----------------------------------

    /// Insert a `child-job` turn on its run with one chat event, so
    /// `count_job_chat_turns` sees one more turn.
    async fn add_chat_turn(db: &LocalDb, turn_id: &str, seq: i64) {
        let turn_id = turn_id.to_string();
        db.write(move |conn| {
            let turn_id = turn_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
                     VALUES(?1,'sess2','run-1','child-job',?2,'completed',1,1)",
                    params![turn_id.as_str(), seq],
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
                     VALUES(?1,'run-1',?2,?3,1,'assistant','{}',1)",
                    params![format!("ev-{turn_id}"), turn_id.as_str(), seq],
                )
                .await?;
                Ok::<(), DbError>(())
            })
        })
        .await
        .unwrap();
    }

    /// Insert a carrying event, stamp the pushes delivered, and advance their
    /// read cursors — all in one transaction, mirroring the real delivery seam.
    async fn deliver_advancing(db: &LocalDb, push_ids: &[String], event_id: &str, seq: i64) {
        let push_ids = push_ids.to_vec();
        let event_id = event_id.to_string();
        db.write(move |conn| {
            let push_ids = push_ids.clone();
            let event_id = event_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES(?1,'run-1',?2,1,'system:message','{}',1)",
                    params![event_id.as_str(), seq],
                )
                .await?;
                let receipts = current_receipts_conn(conn, &push_ids).await?;
                stamp_delivered_conn(conn, &receipts, &event_id).await?;
                advance_read_cursors_conn(conn, &push_ids).await?;
                Ok::<(), DbError>(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn read_cursor_none_then_value_after_delivery() {
        let db = migrated_db().await;
        seed(&db).await;
        assert_eq!(
            read_cursor(&db, "watcher", "child-job").await.unwrap(),
            None
        );

        add_chat_turn(&db, "t1", 1).await;
        add_chat_turn(&db, "t2", 2).await;
        let (id, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/child/chat?offset=0",
            Wake::Passive,
            Boundary::Event,
            "catchup:child-job",
        )
        .await
        .unwrap();
        deliver_advancing(&db, std::slice::from_ref(&id), "carry-1", 100).await;

        // Delivery advanced the cursor to the child's current tail (2 turns).
        assert_eq!(
            read_cursor(&db, "watcher", "child-job").await.unwrap(),
            Some(2)
        );
    }

    #[tokio::test]
    async fn advance_is_monotonic_and_ignores_non_catchup() {
        let db = migrated_db().await;
        seed(&db).await;
        add_chat_turn(&db, "t1", 1).await;
        add_chat_turn(&db, "t2", 2).await;
        add_chat_turn(&db, "t3", 3).await;

        let (cid, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/child/chat?offset=0",
            Wake::Passive,
            Boundary::Event,
            "catchup:child-job",
        )
        .await
        .unwrap();
        deliver_advancing(&db, std::slice::from_ref(&cid), "carry-1", 100).await;
        assert_eq!(
            read_cursor(&db, "watcher", "child-job").await.unwrap(),
            Some(3)
        );

        // A cursor already past the current tail must not rewind: MAX keeps it.
        db.execute_script(
            "UPDATE attention_read_cursors SET position=10 WHERE recipient='watcher';",
        )
        .await
        .unwrap();
        let (cid2, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2/1/child/chat?offset=3",
            Wake::Passive,
            Boundary::Event,
            "catchup:child-job",
        )
        .await
        .unwrap();
        deliver_advancing(&db, std::slice::from_ref(&cid2), "carry-2", 101).await;
        assert_eq!(
            read_cursor(&db, "watcher", "child-job").await.unwrap(),
            Some(10),
            "advance must never rewind the cursor below its current value"
        );

        // A non-catchup push leaves cursors untouched.
        open_mr(&db).await;
        let (rid, _) = push(
            &db,
            "watcher",
            "cairn://p/proj/2",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/2",
        )
        .await
        .unwrap();
        deliver_advancing(&db, std::slice::from_ref(&rid), "carry-3", 102).await;
        assert_eq!(
            read_cursor(&db, "watcher", "child-job").await.unwrap(),
            Some(10),
            "a non-catchup push must not touch the read cursor"
        );
    }

    /// The tail counts the turns the chat renders: a crashed turn with no event
    /// is left out, a run-less session-boundary turn is counted, and a sub-agent
    /// event sharing a turn adds nothing. It agrees with the distinct event turns
    /// on the job's runs, the definition it replaced.
    #[tokio::test]
    async fn job_chat_tail_counts_turns_that_have_events() {
        let db = migrated_db().await;
        seed(&db).await;
        add_chat_turn(&db, "t1", 1).await;
        add_chat_turn(&db, "t2", 2).await;
        db.execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('crashed','sess2','run-1','child-job',3,'failed',1,1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('boundary','sess3',NULL,'child-job',4,'completed',1,1);
             INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
               VALUES('ev-boundary','run-1','boundary',4,1,'system:session_boundary','{}',1);
             INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
               VALUES('ev-sub','run-1','t2',5,1,'assistant','{}','call-1',1);",
        )
        .await
        .unwrap();

        let (tail, distinct_event_turns) = db
            .read(|conn| {
                Box::pin(async move {
                    let tail = count_job_chat_turns(conn, "child-job", true).await?;
                    let mut rows = conn
                        .query(
                            "SELECT COUNT(DISTINCT e.turn_id) FROM events e
                             JOIN runs r ON e.run_id = r.id
                             WHERE r.job_id = ?1 AND e.turn_id IS NOT NULL",
                            params!["child-job"],
                        )
                        .await?;
                    let row = rows.next().await?.expect("a count row");
                    Ok::<_, DbError>((tail, row.i64(0)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(tail, 3);
        assert_eq!(tail, distinct_event_turns);
    }

    #[tokio::test]
    async fn mixed_case_uri_key_round_trips_through_store_and_match() {
        let db = migrated_db().await;
        seed(&db).await;
        let (first_id, _) = push_with_fingerprint(
            &db,
            "watcher",
            "cairn://p/CaIrN/42/1/Builder/artifact",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/CaIrN/42",
            Some("same-fact"),
        )
        .await
        .unwrap();
        assert_eq!(
            latest_push_fingerprint(&db, "watcher", "review:cairn://p/cairn/42")
                .await
                .unwrap(),
            Some(Some("same-fact".to_string()))
        );

        let (second_id, _) = push(
            &db,
            "watcher",
            "cairn://p/cairn/42/1/Builder/create-pr",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/cairn/42",
        )
        .await
        .unwrap();
        assert_eq!(first_id, second_id, "the canonical key supersedes in place");
        let pending = list_pending(&db, "watcher").await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].key, "review:cairn://p/cairn/42");
        assert_eq!(
            pending[0].content_ref,
            "cairn://p/cairn/42/1/Builder/create-pr"
        );
    }

    /// A drain's database cost must be a constant, not a function of how much
    /// backlog the recipient carries. This is the regression the batched
    /// resolver exists to prevent: `dispatch::augment_with_queued_dms` drains on
    /// EVERY MCP tool call, and because a push whose referent resolved is
    /// skipped but never retired, a long-lived recipient's backlog only grows.
    /// Resolving row-at-a-time made the per-tool-call cost scale with a number
    /// nothing bounds (CAIRN-4181).
    ///
    /// Asserting read TRANSACTIONS rather than wall time makes this
    /// deterministic: each one is a `BEGIN CONCURRENT` MVCC snapshot, and the
    /// old drain opened one per push on top of the arms it then ran.
    #[tokio::test]
    async fn drain_transaction_count_does_not_grow_with_the_backlog() {
        let db = migrated_db().await;
        seed(&db).await;
        // Distinct subjects, not one subject repeated: batching that only
        // deduplicated would pass a weaker version of this test.
        for number in 100..140 {
            db.execute(
                "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                 VALUES('issue-' || ?1, 'p', ?1, 'Extra', 'active', 'active', 'none', 1, 1)",
                params![number as i64],
            )
            .await
            .unwrap();
        }

        // One stale review push: the shape a healthy recipient carries.
        push(
            &db,
            "watcher",
            "cairn://p/proj/100",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/proj/100",
        )
        .await
        .unwrap();
        let before = db.read_transaction_count();
        assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap()
            .is_empty());
        let small = db.read_transaction_count() - before;

        // Thirty-nine more, spanning all three resolvable referent classes, so
        // every arm is exercised at once.
        for number in 101..140 {
            let prefix = match number % 3 {
                0 => "review",
                1 => "question",
                _ => "permission",
            };
            push(
                &db,
                "watcher",
                &format!("cairn://p/proj/{number}"),
                Wake::Wake,
                Boundary::Event,
                &format!("{prefix}:cairn://p/proj/{number}"),
            )
            .await
            .unwrap();
        }
        let before = db.read_transaction_count();
        assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
            .await
            .unwrap()
            .is_empty());
        let large = db.read_transaction_count() - before;

        assert_eq!(
            small, large,
            "a 40x larger backlog must cost the same number of read transactions; \
             {small} for one push vs {large} for forty means resolution is per-push \
             again"
        );
        assert!(
            large <= 3,
            "a drain is the pending-row read plus one batched resolution, got {large}"
        );
    }
}
