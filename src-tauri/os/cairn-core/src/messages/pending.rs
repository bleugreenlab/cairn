use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::messages::side_channel;
use crate::orchestrator::{attention_push, session, Orchestrator};
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{DbError, LocalDb};
use cairn_db::{remote_lifecycle::RemoteActor, turso::params};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingDeliverySource {
    Push,
    SideChannel,
    Channel,
}

impl PendingDeliverySource {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "push" => Ok(Self::Push),
            "side_channel" => Ok(Self::SideChannel),
            "channel" => Ok(Self::Channel),
            other => Err(format!("invalid pending delivery source: {other}")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingDelivery {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub source: PendingDeliverySource,
    #[doc(hidden)]
    pub kind: String,
    #[doc(hidden)]
    pub headline: String,
    #[doc(hidden)]
    pub detail: Option<String>,
    #[doc(hidden)]
    pub uri: Option<String>,
    #[doc(hidden)]
    pub created_at: i64,
    #[serde(skip)]
    #[doc(hidden)]
    pub replay_pending: bool,
}

pub type PendingDeliveries = Arc<Vec<PendingDelivery>>;

impl PendingDelivery {
    fn expires_at(&self) -> Option<i64> {
        (self.source == PendingDeliverySource::SideChannel && !self.replay_pending)
            .then(|| self.created_at + crate::orchestrator::wakes::NOTICE_DELIVERY_HORIZON_SECS)
    }
}

#[doc(hidden)]
pub fn next_expiry(items: &[PendingDelivery]) -> Option<i64> {
    items.iter().filter_map(PendingDelivery::expires_at).min()
}

pub(crate) async fn rebuild_pending_deliveries(
    dbs: &DbState,
    job_id: &str,
) -> Result<Vec<PendingDelivery>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(dbs, job_id)
        .await
        .map_err(|error| error.to_string())?;
    list_pending_deliveries(&db, job_id).await
}

pub async fn pending_deliveries_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<PendingDeliveries, String> {
    orch.pending_deliveries_cache.get(job_id).await
}

pub async fn dismiss_pending_delivery_for_job(
    orch: &Orchestrator,
    job_id: &str,
    id: &str,
    source: PendingDeliverySource,
) -> Result<(), String> {
    dismiss_pending_delivery_for_job_with_actor(orch, job_id, id, source, None).await
}

pub async fn dismiss_pending_delivery_for_job_with_actor(
    orch: &Orchestrator,
    job_id: &str,
    id: &str,
    source: PendingDeliverySource,
    actor: Option<&RemoteActor>,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    if actor.is_some()
        && !list_pending_deliveries(&db, job_id)
            .await?
            .iter()
            .any(|item| item.id == id && item.source == source)
    {
        return Err("pending delivery does not belong to this job".into());
    }
    dismiss_pending_delivery_with_actor(&db, job_id, id, source, actor).await?;
    orch.pending_deliveries_cache
        .invalidate_now(job_id, "pending-delivery-dismissed");
    Ok(())
}

pub async fn list_pending_deliveries(
    db: &LocalDb,
    job_id: &str,
) -> Result<Vec<PendingDelivery>, String> {
    // WHY: Withhold rather than retire rows so reopening can make them visible again.
    if crate::messages::delivery::delivery_refusal(db, job_id)
        .await?
        .is_some()
    {
        return Ok(Vec::new());
    }

    let pushes = async {
        attention_push::list_pending_live(db, job_id)
            .await
            .map_err(|error| error.to_string())
    };
    let notices = side_channel::peek_pending_side_channel_for_job_async(db, job_id);
    let channel_messages = async {
        session::pending_channel_messages_for_job(db, job_id, 20)
            .await
            .map_err(|error| error.to_string())
    };
    let (pushes, notices, channel_messages) = tokio::try_join!(pushes, notices, channel_messages)?;

    let mut items = Vec::new();
    for push in pushes {
        if let Some(item) = push_delivery(db, push).await {
            items.push(item);
        }
    }

    items.extend(notices.into_iter().map(|notice| {
        let detail = notice.render();
        PendingDelivery {
            id: notice.id,
            source: PendingDeliverySource::SideChannel,
            kind: "side-channel".to_string(),
            headline: "Side-channel notice".to_string(),
            detail: Some(detail),
            uri: Some(notice.child_uri),
            created_at: notice.created_at,
            replay_pending: notice.replay_pending,
        }
    }));

    items.extend(channel_messages.into_iter().map(|message| PendingDelivery {
        id: message.rowid.to_string(),
        source: PendingDeliverySource::Channel,
        kind: "channel".to_string(),
        headline: "Channel message".to_string(),
        detail: Some(format!("{}: {}", message.sender_name, message.content)),
        uri: None,
        created_at: message.created_at,
        replay_pending: false,
    }));

    items.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    Ok(items)
}

async fn push_delivery(db: &LocalDb, push: attention_push::Push) -> Option<PendingDelivery> {
    if attention_push::push_is_agent_only(&push) {
        return None;
    }
    let prefix = attention_push::push_prefix(&push.key);
    let is_direct = prefix == "direct";
    let (kind, headline) = attention_push::push_kind_headline(prefix)?;
    let mut item = PendingDelivery {
        id: push.id.clone(),
        source: PendingDeliverySource::Push,
        kind: kind.to_string(),
        headline: headline.to_string(),
        detail: None,
        uri: attention_push::push_address(&push).map(str::to_string),
        created_at: push.created_at,
        replay_pending: false,
    };
    // WHY: A direct push can reference the recipient's home; the message row supplies the sender and preview.
    let message = cairn_attention::delivery::direct_push_message(db, &push, |id| async move {
        cairn_core_base::messages::get_message_by_id_async(db, &id)
            .await
            .ok()
            .flatten()
    })
    .await;
    let Some(message) = message else {
        return Some(item);
    };
    let sender = message.sender_name.trim();
    let sender = if cairn_attention::message_render::is_retired_address(sender) {
        cairn_attention::message_render::SYSTEM_SENDER
    } else {
        sender
    };
    if sender.starts_with("cairn://") {
        if is_direct {
            item.headline = "Message from".to_string();
        }
        item.uri = Some(sender.to_string());
    } else if !sender.is_empty() {
        if is_direct {
            item.headline = format!("Message from {sender}");
        }
        item.uri = None;
    }
    let preview = cairn_attention::delivery::one_line_excerpt(&message.content);
    item.detail = (!preview.is_empty()).then_some(preview);
    Some(item)
}

pub async fn dismiss_pending_delivery(
    db: &LocalDb,
    job_id: &str,
    id: &str,
    source: PendingDeliverySource,
) -> Result<(), String> {
    dismiss_pending_delivery_with_actor(db, job_id, id, source, None).await
}

async fn dismiss_pending_delivery_with_actor(
    db: &LocalDb,
    job_id: &str,
    id: &str,
    source: PendingDeliverySource,
    actor: Option<&RemoteActor>,
) -> Result<(), String> {
    let (job_id, id, actor) = (job_id.to_owned(), id.to_owned(), actor.cloned());
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let (job_id, id, actor) = (job_id.clone(), id.clone(), actor.clone());
        Box::pin(async move {
            let dismissed = match source {
                PendingDeliverySource::Push => conn.execute(
                    "DELETE FROM attention_pushes
                     WHERE id = ?1 AND recipient = ?2 AND delivered_event_id IS NULL AND retired_at IS NULL",
                    params![id.as_str(), job_id.as_str()],
                ).await? == 1,
                PendingDeliverySource::SideChannel => conn.execute(
                    "UPDATE suppressed_wakes SET delivered_at = ?3, updated_at = ?3
                     WHERE id = ?1 AND job_id = ?2 AND delivered_at IS NULL
                       AND subscription_id IS NULL AND content IS NOT NULL AND fact_kind = 'message'",
                    params![id.as_str(), job_id.as_str(), now],
                ).await? == 1,
                PendingDeliverySource::Channel => {
                    let rowid = id.parse::<i64>()
                        .map_err(|_| DbError::Row(format!("invalid channel message id: {id}")))?;
                    session::dismiss_channel_message_for_job_conn(conn, &job_id, rowid).await?
                }
            };
            if let Some(actor) = actor {
                if !dismissed {
                    return Err(DbError::Row("pending delivery does not belong to this job".into()));
                }
                actor.record_conn(conn, &job_id, "dismiss_pending_delivery").await?;
            }
            Ok(())
        })
    }).await.map_err(|error| error.to_string())
}
