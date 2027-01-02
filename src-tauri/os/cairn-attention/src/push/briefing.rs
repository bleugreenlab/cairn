use cairn_db::turso::params;
use cairn_domain::Wake;
use cairn_uri::{parse_uri, CairnResource};

use crate::storage::{DbResult, LocalDb, RowExt};

use super::model::{
    Push, CHILD_STALL_PUSH_PREFIX, CHILD_UNHANDED_PUSH_PREFIX, CHILD_UNOWNED_PUSH_PREFIX,
    CHILD_UNPLACED_PUSH_PREFIX, CHILD_UNRESUMED_PUSH_PREFIX,
};
use super::pending::list_pending_live;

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

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueuePlacementSummary {
    pub job_id: String,
    pub generation: i64,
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

pub fn push_is_agent_only(push: &Push) -> bool {
    push.key.starts_with(QUEUE_PLACEMENT_PREFIX)
        || cairn_db::push_keys::reporter_uri_from_key(&push.key)
            == Some(cairn_domain::ONBOARDING_REPORTER_URI)
}

pub fn push_prefix(key: &str) -> &str {
    key.split_once(':').map_or(key, |(prefix, _)| prefix)
}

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
