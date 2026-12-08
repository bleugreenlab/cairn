//! A served-API client's inbox, `cairn://models/clients/<id>/messages`.
//!
//! An enrolled outside agent has no session to wake, so a reply to it is a
//! direct message whose recipient row names the client and wakes nothing.
//! The client reads its inbox (`?since=`, `?limit=`) or watches it: `watch`
//! long-polls for a reply after `since`. `since` is the cursor the previous
//! read or watch returned (a message's place in write order, not a time), so
//! replies landing in the same second are each read exactly once. Replies announce themselves on
//! an in-process channel so a watch wakes without polling the database.
//!
//! Any reader in the workspace may read an inbox, another client included:
//! that is a known property of a shared workspace, not a privacy guarantee.

use std::sync::OnceLock;
use std::time::Duration;

use serde_json::json;
use tokio::sync::broadcast;

use crate::messages::db::{query_client_inbox, InboxSide};
use crate::models::Message;
use crate::orchestrator::served_api::clients;
use crate::orchestrator::Orchestrator;

/// Messages a model-facing read lists when it names no limit; a read from
/// code lists every message.
pub const DEFAULT_LIMIT: usize = 50;
/// The most a model-facing read, or one watch answer, lists.
pub const MAX_LIMIT: usize = 500;
/// How long a watch waits before answering `pending`, inside the HTTP and
/// CLI budgets every other watch keeps.
const WATCH_BUDGET: Duration = Duration::from_secs(290);

fn replies() -> &'static broadcast::Sender<String> {
    static REPLIES: OnceLock<broadcast::Sender<String>> = OnceLock::new();
    REPLIES.get_or_init(|| broadcast::channel(256).0)
}

/// Tell any watch on `client_id`'s inbox that a reply landed.
pub(crate) fn announce(client_id: &str) {
    let _ = replies().send(client_id.to_string());
}

fn when(epoch_seconds: i64) -> String {
    chrono::DateTime::from_timestamp(epoch_seconds, 0)
        .map(|at| at.to_rfc3339())
        .unwrap_or_else(|| epoch_seconds.to_string())
}

fn sender(message: &Message) -> String {
    match &message.sender_client {
        Some(client) => format!("{} (client {})", client.uri, client.label),
        None => message.sender_name.clone(),
    }
}

/// The inbox as markdown: each message oldest first, who sent it, and the
/// cursor to read past it.
pub async fn render(
    orch: &Orchestrator,
    client_id: &str,
    since: Option<i64>,
    limit: Option<i64>,
    limits: crate::resource_support::paging::ReadLimits,
) -> Result<String, String> {
    let client = match clients::find(&orch.db.local, client_id).await {
        Ok(Some(client)) => client,
        Ok(None) => {
            return Err(format!(
                "No served-API client {client_id}; clients are listed at cairn://models/clients"
            ))
        }
        Err(error) => return Err(error),
    };
    let requested = limit.map(|limit| usize::try_from(limit.max(1)).unwrap_or(usize::MAX));
    let limit = limits.limit(requested, DEFAULT_LIMIT, Some(MAX_LIMIT));
    let (messages, cursor) =
        match query_client_inbox(&orch.db.local, &client.id, InboxSide::Both, since, limit).await {
            Ok(page) => page,
            Err(error) => return Err(error),
        };
    let uri = cairn_attention::message_render::client_uri(&client.id);
    let mut out = format!("# Inbox of client {} ({uri})\n\n", client.name);
    if client.revoked_at.is_some() {
        out.push_str(
            "This client is revoked: its key no longer works, so nothing here reaches it.\n\n",
        );
    }
    if messages.is_empty() {
        out.push_str(match since {
            Some(_) => "No messages after `since`.\n",
            None => "No messages yet.\n",
        });
        return Ok(out);
    }
    for message in &messages {
        let direction = if message.sender_client.is_some() {
            "sent"
        } else {
            "reply"
        };
        out.push_str(&format!(
            "## {direction} · {} · from {}\n\n{}\n\n",
            when(message.created_at),
            sender(message),
            message.content.trim_end()
        ));
    }
    let last = cursor.unwrap_or(0);
    out.push_str(&format!(
        "Read newer with {uri}/messages?since={last}, or wait for a reply with watch on {uri}/messages.\n"
    ));
    if let Some(limit) = limit.filter(|limit| messages.len() == *limit) {
        out.push_str(&format!(
            "This page is full ({limit}); more may follow `since={last}`.\n"
        ));
    }
    Ok(out)
}

/// Wait for a reply to `client_id` newer than `since`, answering with the
/// replies as JSON, or `pending` with the cursor when none came in time.
pub(crate) async fn watch(orch: &Orchestrator, client_id: &str, since: Option<i64>) -> String {
    match clients::find(&orch.db.local, client_id).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return json!({"error": format!("No served-API client {client_id}")}).to_string()
        }
        Err(error) => return json!({ "error": error }).to_string(),
    }
    // Subscribe before the catch-up read, so a reply landing during it still
    // wakes the loop below.
    let mut rx = replies().subscribe();
    let read = || {
        query_client_inbox(
            &orch.db.local,
            client_id,
            InboxSide::Replies,
            since,
            Some(MAX_LIMIT),
        )
    };
    let answer = |(messages, cursor): (Vec<Message>, Option<i64>)| {
        json!({"status": "message", "messages": messages, "updated_at": cursor}).to_string()
    };
    match read().await {
        Ok(page) if !page.0.is_empty() => return answer(page),
        Ok(_) => {}
        Err(error) => return json!({ "error": error }).to_string(),
    }
    let waited = tokio::time::timeout(WATCH_BUDGET, async {
        loop {
            match rx.recv().await {
                Ok(id) if id != client_id => continue,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {
                    if let Ok(page) = read().await {
                        if !page.0.is_empty() {
                            return Some(answer(page));
                        }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
    .await;
    match waited {
        Ok(Some(json)) => json,
        Ok(None) | Err(_) => json!({"status": "pending", "updated_at": since}).to_string(),
    }
}
