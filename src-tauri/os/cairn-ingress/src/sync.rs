use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;

use std::sync::Arc;

use crate::consume::NoBody;
use crate::ws::Doorbell;
use cairn_core::ingress::channel::{self, RelayChannel};
use cairn_core::ingress::seal::{self, OpenError, RelayAad, SealingKeyset};
use cairn_core::internal::orchestrator::Orchestrator;

const POLL_INTERVAL: Duration = Duration::from_secs(15);
const DOORBELL_POLL_INTERVAL: Duration = Duration::from_secs(60);
const MAX_FAILURE_BACKOFF: Duration = Duration::from_secs(10 * 60);

fn poll_interval(doorbell_connected: bool) -> Duration {
    if doorbell_connected {
        DOORBELL_POLL_INTERVAL
    } else {
        POLL_INTERVAL
    }
}

#[derive(Debug, Deserialize)]
struct RelayResponse {
    events: Vec<RelayEvent>,
    #[serde(default)]
    has_more: bool,
    #[serde(default)]
    retention_horizon: Option<String>,
}

fn is_dead_epoch_event(event: &RelayEvent, rotated_at: Option<&str>) -> bool {
    rotated_at.is_some_and(|at| received_before(event, at))
}

fn received_before(event: &RelayEvent, at: &str) -> bool {
    let Ok(received_at) = chrono::DateTime::parse_from_rfc3339(&event.received_at) else {
        return false;
    };
    let Ok(at) = chrono::DateTime::parse_from_rfc3339(at) else {
        return false;
    };
    received_at < at
}

fn failure_backoff(consecutive_failures: u32) -> Duration {
    let multiplier = 1_u32
        .checked_shl(consecutive_failures.saturating_sub(1).min(31))
        .unwrap_or(u32::MAX);
    POLL_INTERVAL
        .checked_mul(multiplier)
        .unwrap_or(MAX_FAILURE_BACKOFF)
        .min(MAX_FAILURE_BACKOFF)
}

fn decode_cursor(cursor: &str) -> (&str, Option<i64>) {
    let Some((received_at, id)) = cursor.rsplit_once('|') else {
        return (cursor, None);
    };
    match id.parse() {
        Ok(id) => (received_at, Some(id)),
        Err(_) => (cursor, None),
    }
}

fn encode_cursor(received_at: &str, id: i64) -> String {
    format!("{received_at}|{id}")
}

fn is_after_request_cursor(event: &RelayEvent, cursor: Option<&str>) -> Result<bool, String> {
    match cursor {
        Some(cursor) => is_after_cursor(event, cursor),
        None => Ok(true),
    }
}

fn is_after_cursor(event: &RelayEvent, cursor: &str) -> Result<bool, String> {
    let (since, after_id) = decode_cursor(cursor);
    let since = chrono::DateTime::parse_from_rfc3339(since)
        .map_err(|error| format!("invalid relay cursor timestamp: {error}"))?;
    let received_at = chrono::DateTime::parse_from_rfc3339(&event.received_at)
        .map_err(|error| format!("invalid relay event timestamp: {error}"))?;
    Ok(received_at > since || (received_at == since && after_id.is_some_and(|id| event.id > id)))
}

fn event_cursor(event: &RelayEvent) -> String {
    encode_cursor(&event.received_at, event.id)
}

#[derive(Debug, Default, Deserialize)]
pub struct RelayEvent {
    pub id: i64,
    pub event_type: String,
    pub payload: Value,
    pub received_at: String,
    #[serde(default)]
    pub encrypted: bool,
    #[serde(default)]
    pub endpoint_id: Option<String>,
    #[serde(default)]
    pub delivery_id: Option<String>,
    #[serde(default)]
    pub verification: Option<String>,
    #[serde(default)]
    pub sender: Option<Value>,
    #[serde(default)]
    pub encryption: Option<String>,
}

#[derive(Debug, PartialEq)]
enum RelayPayloadError {
    KeyMismatch,
    Malformed(String),
    UnknownEncryption(String),
    Downgraded(String),
}

fn decrypt_event_payload(
    event: &RelayEvent,
    ctx: &PageContext<'_>,
) -> Result<Value, RelayPayloadError> {
    let encrypted = event.payload.as_str().ok_or_else(|| {
        RelayPayloadError::Malformed("encrypted relay payload was not a string".into())
    })?;
    let encryption = event.encryption.as_deref().unwrap_or("sealed-v1");
    let opened = match encryption {
        "sealed-v1" | "sealed-v2" => {
            if let Some(boundary) = ctx.downgrade_after {
                let downgraded = match boundary {
                    Some(boundary) => {
                        is_after_cursor(event, boundary).map_err(RelayPayloadError::Malformed)?
                    }
                    None => true,
                };
                if downgraded {
                    return Err(RelayPayloadError::Downgraded(encryption.to_string()));
                }
            }
            let private_key = ctx.private_key.ok_or_else(|| {
                RelayPayloadError::Malformed(
                    "this install retired its X25519 key, so a classical body no longer opens"
                        .into(),
                )
            })?;
            if encryption == "sealed-v1" {
                seal::open_sealed_v1(encrypted, private_key)
            } else {
                seal::open_sealed_v2(encrypted, private_key)
            }
        }
        "sealed-v3" => seal::open_sealed_v3(
            encrypted,
            ctx.sealing_keys,
            RelayAad {
                channel_id: ctx.channel_id,
                endpoint_id: event.endpoint_id.as_deref(),
                delivery_id: event.delivery_id.as_deref(),
                event_type: &event.event_type,
            },
        ),
        other => return Err(RelayPayloadError::UnknownEncryption(other.to_string())),
    };
    let plaintext = opened.map_err(|error| match error {
        OpenError::KeyMismatch => RelayPayloadError::KeyMismatch,
        OpenError::Malformed(error) => RelayPayloadError::Malformed(error),
    })?;
    serde_json::from_str(&plaintext).map_err(|error| {
        RelayPayloadError::Malformed(format!("invalid relay event payload: {error}"))
    })
}

fn record_key_mismatch(channel: &mut RelayChannel, event: &RelayEvent, now: &str) {
    record_pause(channel, event, now, "relay_key_mismatch");
}

fn record_pause(channel: &mut RelayChannel, event: &RelayEvent, now: &str, reason: &str) {
    let failures = channel.consecutive_failures.unwrap_or(0).saturating_add(1);
    channel.health_state = Some(
        if failures >= 2 {
            "key_mismatch"
        } else {
            "suspect"
        }
        .into(),
    );
    channel.health_reason = Some(reason.into());
    channel
        .first_failure_at
        .get_or_insert_with(|| now.to_owned());
    channel.last_failure_at = Some(now.to_owned());
    channel.consecutive_failures = Some(failures);
    channel.failing_event_id = Some(event.id.to_string());
    channel.failing_event_at = Some(event.received_at.clone());
}

fn record_skip(
    channel: &mut RelayChannel,
    event_id: i64,
    received_at: &str,
    reason: &str,
    now: &str,
) {
    channel.health_state = Some("skipping".into());
    channel.health_reason = Some(reason.into());
    channel
        .first_failure_at
        .get_or_insert_with(|| now.to_owned());
    channel.last_failure_at = Some(now.to_owned());
    channel.failing_event_id = Some(event_id.to_string());
    channel.failing_event_at = Some(received_at.to_owned());
    channel.undeliverable_since_healthy = channel.undeliverable_since_healthy.saturating_add(1);
}

fn record_retention_gap(channel: &mut RelayChannel, stale_cursor_at: &str, now: &str) {
    channel.health_state = Some("skipping".into());
    channel.health_reason = Some("relay_retention_gap".into());
    channel
        .first_failure_at
        .get_or_insert_with(|| now.to_owned());
    channel.last_failure_at = Some(now.to_owned());
    channel.failing_event_id = None;
    channel.failing_event_at = Some(stale_cursor_at.to_owned());
}

fn precedes_horizon(cursor: Option<&str>, horizon: &str) -> bool {
    let Ok(horizon) = chrono::DateTime::parse_from_rfc3339(horizon) else {
        return false;
    };
    let Some(cursor) = cursor else {
        return true;
    };
    chrono::DateTime::parse_from_rfc3339(decode_cursor(cursor).0)
        .is_ok_and(|received_at| received_at < horizon)
}

fn drained_since(drained_at: Option<&str>, horizon: &str) -> bool {
    let (Some(drained_at), Ok(horizon)) = (
        drained_at.and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok()),
        chrono::DateTime::parse_from_rfc3339(horizon),
    ) else {
        return false;
    };
    drained_at >= horizon
}

fn horizon_cursor(horizon: &str) -> Option<String> {
    let horizon = chrono::DateTime::parse_from_rfc3339(horizon).ok()?;
    Some(
        (horizon - chrono::Duration::milliseconds(1))
            .with_timezone(&chrono::Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    )
}

fn record_successful_delivery(channel: &mut RelayChannel, now: &str) {
    channel.undeliverable_since_healthy = 0;
    channel.health_state = Some("healthy".into());
    channel.health_reason = None;
    channel.first_failure_at = None;
    channel.last_failure_at = None;
    channel.consecutive_failures = Some(0);
    channel.failing_event_id = None;
    channel.failing_event_at = None;
    channel.last_successful_delivery_at = Some(now.to_owned());
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum EventOutcome {
    Delivered,
    PassedOver,
    Skipped {
        reason: &'static str,
        detail: String,
    },
}

fn reached(cursor: Option<&str>, boundary: &str) -> bool {
    let Some(cursor) = cursor else {
        return false;
    };
    let (at, id) = decode_cursor(boundary);
    let marker = RelayEvent {
        id: id.unwrap_or(i64::MAX),
        received_at: at.to_string(),
        ..Default::default()
    };
    is_after_cursor(&marker, cursor).is_ok_and(|after| !after)
}

struct PageContext<'a> {
    request_cursor: Option<&'a str>,
    channel_id: &'a str,
    private_key: Option<&'a str>,
    sealing_keys: &'a SealingKeyset,
    downgrade_after: Option<Option<&'a str>>,
    downgrades_passed_through: Option<&'a str>,
    key_rotated_at: Option<&'a str>,
    app_slug: Option<&'a str>,
}

async fn handle_event(
    orch: &Orchestrator,
    event: &RelayEvent,
    ctx: &PageContext<'_>,
) -> Result<EventOutcome, String> {
    let opened: Result<Option<Value>, NoBody> = if event.encrypted {
        match decrypt_event_payload(event, ctx) {
            Ok(payload) => Ok(Some(payload)),
            Err(RelayPayloadError::KeyMismatch) => {
                if is_dead_epoch_event(event, ctx.key_rotated_at) {
                    log::warn!(
                        "skipping dead-epoch relay event {} (pre-rotation)",
                        event.id
                    );
                    return Ok(EventOutcome::PassedOver);
                }
                let now = chrono::Utc::now().to_rfc3339();
                channel::update_relay_channel(&orch.db.local, |channel| {
                    record_key_mismatch(channel, event, &now);
                })
                .await?;
                return Err(format!(
                    "relay key mismatch at event {}; cursor remains paused",
                    event.id
                ));
            }
            Err(RelayPayloadError::Malformed(error)) => Err(NoBody::missing(format!(
                "the sealed body could not be opened: {error}"
            ))),
            Err(RelayPayloadError::UnknownEncryption(encryption)) => {
                Err(NoBody::unknown_encryption(&encryption))
            }
            Err(RelayPayloadError::Downgraded(encryption)) => {
                if ctx.downgrades_passed_through.is_some_and(|through| {
                    is_after_cursor(event, through).is_ok_and(|after| !after)
                }) {
                    Err(NoBody::downgraded_encryption(&encryption))
                } else {
                    let now = chrono::Utc::now().to_rfc3339();
                    channel::update_relay_channel(&orch.db.local, |channel| {
                        record_pause(channel, event, &now, channel::DOWNGRADED_ENCRYPTION);
                    })
                    .await?;
                    return Err(format!(
                        "relay event {} is `{encryption}` after the sealing boundary; cursor remains paused",
                        event.id
                    ));
                }
            }
        }
    } else {
        Ok(None)
    };

    let Some(endpoint_id) = &event.endpoint_id else {
        if let Err(why) = &opened {
            if why.reason == channel::DOWNGRADED_ENCRYPTION {
                log::warn!("Skipping relay event {}: {}", event.id, why.detail);
                return Ok(EventOutcome::Skipped {
                    reason: why.reason,
                    detail: why.detail.clone(),
                });
            }
        }
        let opened = opened.map_err(|why| why.detail);
        return Ok(
            crate::github::relay::handle_github_event(orch, event, opened, ctx.app_slug).await,
        );
    };
    let body = match opened {
        Ok(Some(payload)) => Ok(payload),
        Ok(None) => Err(NoBody::missing(format!(
            "the relay delivered no sealed body ({})",
            event.payload
        ))),
        Err(why) => Err(why),
    };
    let consumed = crate::consume::consume(
        orch,
        crate::consume::EndpointEvent {
            relay_event_id: event.id,
            endpoint_id: endpoint_id.clone(),
            delivery_id: event.delivery_id.clone(),
            event_type: event.event_type.clone(),
            verification: event.verification.clone(),
            sender: event.sender.clone(),
            received_at: event.received_at.clone(),
            body,
        },
        ctx.app_slug,
    )
    .await;
    Ok(match consumed {
        crate::consume::Consumed::Delivered { .. } => EventOutcome::Delivered,
        crate::consume::Consumed::Undeliverable { reason, detail } => {
            log::warn!(
                "Skipping relay event {} for ingress endpoint {endpoint_id}: {reason}: {detail}",
                event.id
            );
            EventOutcome::Skipped { reason, detail }
        }
        crate::consume::Consumed::Unrecorded { detail } => {
            return Err(format!(
                "relay event {} could not be written down, so the cursor stays before it: {detail}",
                event.id
            ));
        }
    })
}

async fn apply_page(
    orch: &Orchestrator,
    events: Vec<RelayEvent>,
    ctx: &PageContext<'_>,
) -> Result<Option<String>, String> {
    let mut cursor = None;
    for event in events {
        if !is_after_request_cursor(&event, ctx.request_cursor)? {
            continue;
        }
        let event_cursor = event_cursor(&event);
        let outcome = handle_event(orch, &event, ctx).await?;
        let now = chrono::Utc::now().to_rfc3339();
        channel::update_relay_channel(&orch.db.local, |channel| {
            channel.last_event_sync = Some(event_cursor.clone());
            match &outcome {
                EventOutcome::Delivered => record_successful_delivery(channel, &now),
                EventOutcome::PassedOver => {}
                EventOutcome::Skipped { reason, .. } => {
                    record_skip(channel, event.id, &event.received_at, reason, &now)
                }
            }
        })
        .await?;
        cursor = Some(event_cursor);
    }
    Ok(cursor)
}

#[derive(Debug, PartialEq)]
pub(crate) enum SyncError {
    Rejected,
    Unreadable(&'static str),
    Failed(String),
}

impl From<String> for SyncError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

const SYNC_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

async fn readable(
    orch: &Orchestrator,
    channel: &channel::RelayChannel,
) -> Result<Option<channel::OpenChannel>, SyncError> {
    let Some(open) = channel.open()? else {
        return Ok(None);
    };
    if let Some(unreadable) = open.unreadable() {
        channel::mark_unreadable(&orch.db.local, unreadable).await?;
        return Err(SyncError::Unreadable(unreadable.message()));
    }
    Ok(Some(open))
}

pub(crate) async fn sync_once(orch: &Orchestrator, relay_url: &str) -> Result<(), SyncError> {
    let _relay_operation = orch.relay.operation_lock().lock().await;
    let mut channel = channel::get_relay_channel(&orch.db.local).await?;
    if channel.channel_id.is_none()
        || (channel.public_key.is_none() && channel.sealing_public_key.is_none())
    {
        return Ok(());
    }
    let Some(mut open) = readable(orch, &channel).await? else {
        return Ok(());
    };
    if !channel.is_hybrid() && orch.relay.claim_sealing_registration() {
        match channel::register_sealing_key_locked(&orch.db.local, relay_url).await {
            Ok(true) => log::info!("Registered this install's hybrid relay sealing key"),
            Ok(false) => {}
            Err(error) => log::warn!("Could not register the relay sealing key: {error}"),
        }
        channel = channel::get_relay_channel(&orch.db.local).await?;
        let Some(registered) = readable(orch, &channel).await? else {
            return Ok(());
        };
        open = registered;
    }
    if matches!(
        channel.health_reason.as_deref(),
        Some(channel::SECRET_UNREADABLE | channel::KEY_UNREADABLE)
    ) {
        channel::clear_unreadable(&orch.db.local).await?;
        channel = channel::get_relay_channel(&orch.db.local).await?;
    }
    let channel_id = open.channel_id.as_str();
    let secret = open.secret().unwrap_or_default();
    let sealing_keys = open.sealing_keyset();
    let downgrade_after = channel
        .is_hybrid()
        .then_some(channel.sealing_boundary.as_deref());
    let app_slug = cairn_core::github::credentials::get_github_credentials(&orch.db.local)
        .await?
        .app_slug;
    let client = cairn_core::ingress::relay_client().await?;
    let events_url = format!("{}/events/{channel_id}", relay_url.trim_end_matches('/'));
    let mut cursor = channel.last_event_sync.clone();
    let mut horizon_checked = false;

    loop {
        let requested_at = chrono::Utc::now().to_rfc3339();
        let mut request = client
            .get(&events_url)
            .timeout(SYNC_REQUEST_TIMEOUT)
            .bearer_auth(secret);
        if let Some(cursor) = cursor.as_deref() {
            let (since, after_id) = decode_cursor(cursor);
            request = request.query(&[("since", since)]);
            if let Some(after_id) = after_id {
                request = request.query(&[("after_id", after_id)]);
            }
        }
        let response = request
            .send()
            .await
            .map_err(|error| format!("relay event sync failed: {error}"))?;
        if matches!(
            response.status(),
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::NOT_FOUND
        ) {
            channel::mark_rejected(&orch.db.local).await?;
            return Err(SyncError::Rejected);
        }
        if !response.status().is_success() {
            return Err(format!("relay event sync returned {}", response.status()).into());
        }
        let response: RelayResponse = response
            .json()
            .await
            .map_err(|error| format!("invalid relay response: {error}"))?;

        if !horizon_checked {
            horizon_checked = true;
            if channel.health_state.as_deref() == Some("unauthorized") {
                channel::clear_rejection(&orch.db.local).await?;
            }
            if let Some(clamped) = response
                .retention_horizon
                .as_deref()
                .filter(|horizon| {
                    precedes_horizon(cursor.as_deref(), horizon)
                        && !drained_since(channel.drained_at.as_deref(), horizon)
                })
                .and_then(horizon_cursor)
            {
                let stale = cursor
                    .as_deref()
                    .map(|cursor| decode_cursor(cursor).0.to_string());
                if let Some(stale) = &stale {
                    log::warn!("relay cursor {stale} is behind the retention horizon; syncing from {clamped}");
                }
                if let Some(stale) = stale {
                    let now = chrono::Utc::now().to_rfc3339();
                    channel::update_relay_channel(&orch.db.local, {
                        let clamped = clamped.clone();
                        move |channel| {
                            channel.last_event_sync = Some(clamped);
                            record_retention_gap(channel, &stale, &now);
                        }
                    })
                    .await?;
                }
                cursor = Some(clamped);
                continue;
            }
        }

        let ctx = PageContext {
            request_cursor: cursor.as_deref(),
            channel_id,
            private_key: open.private_key(),
            sealing_keys: &sealing_keys,
            downgrade_after,
            downgrades_passed_through: channel.downgrades_passed_through.as_deref(),
            key_rotated_at: channel.key_rotated_at.as_deref(),
            app_slug: app_slug.as_deref(),
        };
        if let Some(last) = apply_page(orch, response.events, &ctx).await? {
            cursor = Some(last);
        }

        if !response.has_more {
            channel::mark_drained(&orch.db.local, &requested_at).await?;
            let drained_past_boundary = channel
                .sealing_boundary
                .as_deref()
                .is_none_or(|boundary| reached(cursor.as_deref(), boundary));
            if channel.is_hybrid()
                && channel.classical_retired_at.is_none()
                && drained_past_boundary
            {
                match channel::retire_classical_locked(&orch.db.local, relay_url).await {
                    Ok(()) => {
                        log::info!("Retired the relay channel's classical rows and X25519 key")
                    }
                    Err(error) => log::warn!("Could not retire the classical relay path: {error}"),
                }
            }
            return Ok(());
        }
    }
}

fn delay_after(
    result: &Result<(), SyncError>,
    consecutive_failures: u32,
    doorbell_connected: bool,
) -> Duration {
    match result {
        Ok(()) => poll_interval(doorbell_connected),
        Err(SyncError::Rejected | SyncError::Unreadable(_)) => MAX_FAILURE_BACKOFF,
        Err(SyncError::Failed(_)) => failure_backoff(consecutive_failures),
    }
}

pub fn spawn(orch: Orchestrator, relay_url: String) {
    let doorbell = Arc::new(Doorbell::default());
    crate::ws::publish(doorbell.clone());
    cairn_common::task::spawn({
        let orch = orch.clone();
        async move { cairn_core::ingress::custody::restore(&orch.db.local).await }
    });
    cairn_common::task::spawn(cairn_core::ingress::relay_keys::maintain(
        orch.db.local.clone(),
    ));
    cairn_common::task::spawn(crate::github::webhook::maintain(
        orch.clone(),
        relay_url.clone(),
    ));
    cairn_common::task::spawn(crate::ws::maintain(
        orch.clone(),
        relay_url.clone(),
        doorbell.clone(),
    ));
    cairn_common::task::spawn(run(orch, relay_url, doorbell));
}

pub(crate) async fn run(orch: Orchestrator, relay_url: String, doorbell: Arc<Doorbell>) {
    let relay = orch.relay.clone();
    let mut consecutive_failures = 0;
    let mut repair_generation = relay.repair_generation();
    loop {
        let result = sync_once(&orch, &relay_url).await;
        match &result {
            Ok(()) => consecutive_failures = 0,
            Err(SyncError::Rejected) => {
                consecutive_failures = 0;
                log::warn!(
                    "The relay rejected this install's channel; retrying in {} seconds",
                    MAX_FAILURE_BACKOFF.as_secs()
                );
            }
            Err(SyncError::Unreadable(message)) => {
                consecutive_failures = 0;
                log::warn!("{message}");
            }
            Err(SyncError::Failed(error)) => {
                consecutive_failures += 1;
                log::warn!(
                    "Relay sync failed: {error}; retrying in {} seconds",
                    failure_backoff(consecutive_failures).as_secs()
                );
            }
        }
        let delay = delay_after(&result, consecutive_failures, doorbell.is_connected());
        if relay.repair_generation() != repair_generation {
            repair_generation = relay.repair_generation();
            consecutive_failures = 0;
            continue;
        }
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = doorbell.rung() => {}
            _ = relay.repair_notified() => {
                repair_generation = relay.repair_generation();
                consecutive_failures = 0;
            }
        }
    }
}

#[cfg(test)]
mod tests;
