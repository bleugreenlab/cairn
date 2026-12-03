//! Parent attention for a child recipe node that is idle without handoff: a
//! work turn ended without its terminal artifact, Cairn steered it once, and
//! the next turn ended without it too (cairn/8038).
//!
//! The steer and the mark live in [`crate::execution::handoff_followup`], which
//! decides at the node's own turn end. This module is only how that decision
//! reaches the nodes watching the child: one `child-unhanded:{node}` push,
//! fingerprinted on the turn that ended without the artifact, so a replayed
//! turn end wakes nobody twice. It is observation, never authorization:
//! nothing here writes to the child, and the parent decides whether to message
//! it, replace it, or close it.

use cairn_attention::push::CHILD_UNHANDED_PUSH_PREFIX;
use cairn_uri::{parse_uri, CairnResource};

use crate::execution::handoff_followup::UnhandedNode;
use crate::orchestrator::Orchestrator;
use crate::storage::LocalDb;

use super::child_attention::{tell_child_watchers, wake_recipients, ChildFact};

/// The push key of one child node. Canonical, because the store canonicalizes
/// the keys it writes.
fn unhanded_push_key(node_uri: &str) -> String {
    cairn_uri::canonicalize_uri_identity(&format!("{CHILD_UNHANDED_PUSH_PREFIX}:{node_uri}"))
}

/// Tell the child's watchers that `node` is idle without handoff, and rouse
/// them. Best-effort: the node's own mark stands whether or not this lands.
pub(crate) fn tell_parent_unhanded(orch: &Orchestrator, job_id: &str, node: &UnhandedNode) {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    let owned = node.clone();
    let told = crate::storage::run_db_blocking(move || async move {
        let db = crate::execution::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        tell_child_watchers(
            &db,
            &ChildFact {
                issue_id: &owned.issue_id,
                issue_uri: &owned.issue_uri,
                node_uri: &owned.node_uri,
                key: unhanded_push_key(&owned.node_uri),
                fingerprint: owned.turn_id.clone(),
                wake: cairn_attention::push::Wake::Wake,
            },
        )
        .await
    });
    match told {
        Ok(recipients) => {
            log::info!(
                "child {} is idle without handoff, telling {} watcher(s)",
                node.node_uri,
                recipients.len()
            );
            wake_recipients(orch, &recipients, "unhanded-child");
        }
        Err(error) => log::warn!(
            "could not tell the watchers of {} that it is idle without handoff: {error}",
            node.node_uri
        ),
    }
}

/// The top-level job a node URI names, if any.
async fn job_for_node_uri(db: &LocalDb, node_uri: &str) -> Option<String> {
    let CairnResource::Node {
        project,
        number,
        exec_seq,
        node_id,
    } = parse_uri(node_uri)?
    else {
        return None;
    };
    db.query_opt_text(
        "SELECT j.id FROM jobs j
           JOIN executions e ON e.id = j.execution_id
           JOIN issues i ON i.id = j.issue_id
           JOIN projects p ON p.id = i.project_id
          WHERE p.key = ?1 COLLATE NOCASE AND i.number = ?2 AND e.seq = ?3
            AND j.uri_segment = ?4 AND j.parent_job_id IS NULL
          ORDER BY j.created_at DESC
          LIMIT 1",
        (project, i64::from(number), i64::from(exec_seq), node_id),
    )
    .await
    .ok()
    .flatten()
}

/// The body a `child-unhanded:` push renders at delivery, re-derived from the
/// live rows, so a child that has handed off since says so.
pub(crate) async fn render_unhanded_push_body(
    orch: &Orchestrator,
    recipient_job_id: &str,
    node_uri: &str,
) -> Option<String> {
    use crate::execution::approvals::ApprovalScope;
    let db = crate::execution::routing::owning_db_for_job(&orch.db, recipient_job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let standing = match job_for_node_uri(&db, node_uri).await {
        Some(job_id) => crate::execution::missing_output::blocked_on_output(
            &db,
            ApprovalScope::Jobs(vec![job_id]),
        )
        .await
        .ok()
        .and_then(|blocked| blocked.into_iter().next())
        .filter(|missing| missing.unhanded_since.is_some()),
        None => None,
    };
    Some(match standing {
        Some(missing) => format!(
            "Child `{node_uri}` is idle without handoff. A work turn ended without writing `{what}`, \
             Cairn asked it once to write it, and its next turn ended without it too. Nothing has \
             been handed off, whatever its last message says, and nothing will resume it \
             automatically. Send the node a message to finish and write `{what}`, or replace or \
             close the child.",
            what = missing.what()
        ),
        None => format!(
            "Child `{node_uri}` was reported idle without handoff. It is no longer in that state: \
             it has written its handoff, started another turn, or its issue has resolved. Nothing \
             is owed here unless you want to check what it did."
        ),
    })
}
