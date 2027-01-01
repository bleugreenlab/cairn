use std::collections::BTreeMap;

use serde_json::Value;

use cairn_attention::message_render::{render_project_line, render_wake_lines};
use cairn_attention::wakes::rebuild::{render_rebuild_firing, REBUILD_WAKE_KEY_PREFIX};
use cairn_attention::wakes::{Reason, Receipt};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{FactRow, FactWake};

use super::rows::{fact_row_uri, project_key};

pub(super) struct WakeText {
    pub(super) message: String,
    pub(super) sender: Option<String>,
}

pub(super) async fn wake_message(
    orch: &Orchestrator,
    wake: &FactWake,
    receipts: &[Receipt],
) -> WakeText {
    use cairn_core::internal::orchestrator::wakes::{POST_COMMENTED, POST_CREATED};
    let mut groups: Vec<(Option<i64>, Vec<&Receipt>)> = Vec::new();
    for receipt in receipts {
        let joined = receipt
            .fact_row_id
            .and_then(|row| groups.iter().position(|(id, _)| *id == Some(row)));
        match joined {
            Some(at) => groups[at].1.push(receipt),
            None => groups.push((receipt.fact_row_id, vec![receipt])),
        }
    }
    let mut lines = Vec::with_capacity(groups.len());
    let mut authors = std::collections::BTreeSet::new();
    let mut all_notices = !groups.is_empty();
    let mut backfilled = false;
    let mut newest_post: Option<FactRow> = None;
    for (row_id, group) in &groups {
        backfilled |= group.iter().any(|receipt| {
            receipt
                .reasons
                .iter()
                .any(|reached| matches!(reached.reason, Reason::Backfilled { .. }))
        });
        let firing = group
            .iter()
            .find(|receipt| receipt.fact_key.starts_with(REBUILD_WAKE_KEY_PREFIX))
            .and_then(|receipt| receipt.fact_json.as_deref())
            .and_then(render_rebuild_firing);
        let row = match row_id {
            Some(id) => cairn_core_base::storage::get_fact(&orch.db.local, *id)
                .await
                .ok()
                .flatten(),
            None => None,
        };
        let Some(row) = row else {
            all_notices = false;
            lines.push(firing.unwrap_or_else(|| {
                format!("[Event] {} (no longer in the event log)", group[0].fact_key)
            }));
            continue;
        };
        let uri = fact_row_uri(project_key(orch, &row).await.as_deref(), row.id);
        let summary = row.summary.as_deref().unwrap_or(row.identity.as_str());
        let framed = firing.is_some() || project_reached(group);
        match row_notice(&row) {
            Some(notice) if framed => {
                lines.push(render_project_line(
                    &notice.project,
                    &notice.kind,
                    notice.author.as_deref(),
                    notice.text.as_deref().unwrap_or(summary),
                    &uri,
                ));
                authors.insert(notice.author);
            }
            _ => {
                all_notices = false;
                lines.push(
                    firing.unwrap_or_else(|| format!("[Event] {summary} ({}): {uri}", row.source)),
                );
            }
        }
        let post = matches!(row.source.as_str(), POST_CREATED | POST_COMMENTED);
        if post && newest_post.as_ref().is_none_or(|newest| newest.id < row.id) {
            newest_post = Some(row);
        }
    }
    let sender = (all_notices && authors.len() == 1)
        .then(|| authors.into_iter().next().flatten())
        .flatten()
        .filter(|author| author.starts_with("cairn://"));
    let more_link = events_range_uri(orch, wake).await;
    let hidden = if backfilled {
        usize::try_from(wake.count)
            .unwrap_or_default()
            .saturating_sub(groups.len())
    } else {
        0
    };
    let mut message = render_wake_lines(&lines, hidden, &more_link);
    if let Some(row) = newest_post {
        if let Some(body) = cairn_core::internal::orchestrator::wakes::render_post_wake(
            &orch.db.local,
            &row.record_ref,
        )
        .await
        {
            message = format!("{message}\n\n{body}");
        }
    }
    WakeText { message, sender }
}

fn project_reached(receipts: &[&Receipt]) -> bool {
    let reasons = || receipts.iter().flat_map(|receipt| receipt.reasons.iter());
    let Some(loudest) = reasons().map(|reached| reached.level).max() else {
        return false;
    };
    let mut project = false;
    for reached in reasons().filter(|reached| reached.level == loudest) {
        match &reached.reason {
            Reason::Addressed { .. } => return false,
            Reason::Project => project = true,
            _ => {}
        }
    }
    project
}

struct RowNotice {
    project: String,
    kind: String,
    author: Option<String>,
    text: Option<String>,
}

fn row_notice(row: &FactRow) -> Option<RowNotice> {
    if row.source != cairn_attention::message_render::PROJECT_NOTICE {
        return None;
    }
    let fields: BTreeMap<String, Value> = serde_json::from_str(&row.fields_json).ok()?;
    let text = |key: &str| fields.get(key).and_then(Value::as_str).map(str::to_owned);
    let kind = text("kind")?;
    Some(RowNotice {
        project: text("project")?,
        text: (kind == cairn_core::project_notice::CHECK_CONFIG_NOTICE_KIND)
            .then(|| text("text"))
            .flatten(),
        kind,
        author: text("author"),
    })
}

async fn events_range_uri(orch: &Orchestrator, wake: &FactWake) -> String {
    let project = match wake.project_id.clone() {
        Some(id) => orch
            .db
            .local
            .query_opt_text("SELECT key FROM projects WHERE id = ?1", (id,))
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let events = match project.as_deref() {
        Some(key) => cairn_uri::build_project_events_uri(key),
        None => cairn_uri::build_workspace_events_uri(),
    };
    format!(
        "{events}?source={}&from={}&to={}",
        wake.source, wake.first_row_id, wake.last_row_id
    )
}
