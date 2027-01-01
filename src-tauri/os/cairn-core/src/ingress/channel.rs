use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cairn_db::turso::params;
use serde::Deserialize;
use tokio::sync::{Mutex, Notify};
use zeroize::Zeroizing;

use super::relay_keys::{self, KeyKind};
use super::seal::{self, SealingKeyset};
use cairn_core_base::ingress::EndpointRecord;
use cairn_core_base::storage::{LocalDb, RowExt};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

const SEALING_REGISTRATION_RETRY: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Default)]
pub struct RelaySignals {
    operation: Mutex<()>,
    repaired: Notify,
    repair_generation: AtomicU64,
    channel_changed: Notify,
    github_app_changed: Notify,
    github_app: Mutex<()>,
    sealing_attempted_at: std::sync::Mutex<Option<std::time::Instant>>,
}

impl RelaySignals {
    pub fn operation_lock(&self) -> &Mutex<()> {
        &self.operation
    }

    pub fn repair_generation(&self) -> u64 {
        self.repair_generation.load(Ordering::Acquire)
    }

    pub async fn repair_notified(&self) {
        self.repaired.notified().await;
    }

    pub fn notify_repaired(&self) {
        self.repair_generation.fetch_add(1, Ordering::AcqRel);
        // WHY: notify_one retains a permit if repair lands before the poller registers its next waiter.
        self.repaired.notify_one();
    }

    pub async fn channel_changed(&self) {
        self.channel_changed.notified().await;
    }

    pub fn notify_channel_changed(&self) {
        self.channel_changed.notify_one();
        self.github_app_changed.notify_one();
    }

    pub async fn github_app_changed(&self) {
        self.github_app_changed.notified().await;
    }

    pub fn notify_github_app_changed(&self) {
        self.github_app_changed.notify_one();
    }

    // WHY: Webhook ensure can mint an endpoint, which may acquire the relay operation lock.
    pub fn github_app_lock(&self) -> &Mutex<()> {
        &self.github_app
    }

    pub fn claim_sealing_registration(&self) -> bool {
        let mut attempted = self
            .sealing_attempted_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let due = attempted.is_none_or(|at| at.elapsed() >= SEALING_REGISTRATION_RETRY);
        if due {
            *attempted = Some(std::time::Instant::now());
        }
        due
    }
}

pub const DOWNGRADED_ENCRYPTION: &str = "ingress_downgraded_encryption";
pub const SECRET_UNREADABLE: &str = "relay_secret_unreadable";
pub const KEY_UNREADABLE: &str = "relay_key_unreadable";

// WHY: the row names its secrets (the channel id names the channel secret, each public key names
// its private half) and never holds one, so no write of the row can lose a value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayChannel {
    pub channel_id: Option<String>,
    pub public_key: Option<String>,
    pub key_rotated_at: Option<String>,
    pub pending_public_key: Option<String>,
    pub last_event_sync: Option<String>,
    pub drained_at: Option<String>,
    pub health_state: Option<String>,
    pub health_reason: Option<String>,
    pub first_failure_at: Option<String>,
    pub last_failure_at: Option<String>,
    pub consecutive_failures: Option<i64>,
    pub failing_event_id: Option<String>,
    pub failing_event_at: Option<String>,
    pub last_successful_delivery_at: Option<String>,
    pub undeliverable_since_healthy: i64,
    pub sealing_public_key: Option<String>,
    pub pending_sealing_public_key: Option<String>,
    pub sealing_registered_at: Option<String>,
    pub sealing_boundary: Option<String>,
    pub classical_retired_at: Option<String>,
    pub downgrades_passed_through: Option<String>,
}

impl RelayChannel {
    pub fn is_hybrid(&self) -> bool {
        self.sealing_registered_at.is_some()
    }

    fn classical_key(&self) -> Option<&str> {
        match self.classical_retired_at {
            Some(_) => None,
            None => self.public_key.as_deref(),
        }
    }

    pub(crate) fn named_keys(&self) -> Vec<(KeyKind, &str)> {
        [
            (KeyKind::X25519, self.classical_key()),
            (KeyKind::X25519, self.pending_public_key.as_deref()),
            (KeyKind::Sealing, self.sealing_public_key.as_deref()),
            (KeyKind::Sealing, self.pending_sealing_public_key.as_deref()),
        ]
        .into_iter()
        .filter_map(|(kind, public_key)| Some((kind, public_key?)))
        .collect()
    }

    // WHY: `Err` is a store that cannot answer yet, and the caller retries. Nothing may register,
    // rotate or report a loss from it.
    pub fn open(&self) -> Result<Option<OpenChannel>, String> {
        let Some(channel_id) = self.channel_id.clone() else {
            return Ok(None);
        };
        let key = |kind, public_key: Option<&str>| match public_key {
            Some(public_key) => {
                Ok::<_, String>(match relay_keys::read_key(&channel_id, kind, public_key)? {
                    Some(private) => Key::Held(private),
                    None => Key::Unreadable,
                })
            }
            None => Ok(Key::NotNamed),
        };
        Ok(Some(OpenChannel {
            secret: relay_keys::read_secret(&channel_id)?,
            x25519: key(KeyKind::X25519, self.classical_key())?,
            pending_x25519: key(KeyKind::X25519, self.pending_public_key.as_deref())?,
            sealing: key(KeyKind::Sealing, self.sealing_public_key.as_deref())?,
            pending_sealing: key(KeyKind::Sealing, self.pending_sealing_public_key.as_deref())?,
            channel_id,
        }))
    }
}

enum Key {
    NotNamed,
    Unreadable,
    Held(Zeroizing<String>),
}

impl Key {
    fn held(&self) -> Option<&str> {
        match self {
            Self::Held(private) => Some(private),
            Self::NotNamed | Self::Unreadable => None,
        }
    }
}

// WHY: no Debug: it holds plaintext.
pub struct OpenChannel {
    pub channel_id: String,
    secret: Option<Zeroizing<String>>,
    x25519: Key,
    pending_x25519: Key,
    sealing: Key,
    pending_sealing: Key,
}

impl OpenChannel {
    pub fn secret(&self) -> Option<&str> {
        self.secret.as_ref().map(|secret| secret.as_str())
    }

    pub fn private_key(&self) -> Option<&str> {
        self.x25519.held()
    }

    pub fn sealing_keyset(&self) -> SealingKeyset {
        SealingKeyset::from_seeds(
            [self.sealing.held(), self.pending_sealing.held()]
                .into_iter()
                .flatten(),
        )
    }

    fn has_no_keys(&self) -> bool {
        matches!(self.x25519, Key::NotNamed) && matches!(self.sealing, Key::NotNamed)
    }

    pub fn unreadable(&self) -> Option<Unreadable> {
        if self.secret.is_none() {
            Some(Unreadable::Secret)
        } else if matches!(self.x25519, Key::Unreadable) || matches!(self.sealing, Key::Unreadable)
        {
            Some(Unreadable::Key)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unreadable {
    Secret,
    Key,
}

impl Unreadable {
    pub fn message(self) -> &'static str {
        match self {
            Self::Secret => "This install's relay channel secret cannot be read, so it needs replacing: re-register the channel in Settings, Event endpoints",
            Self::Key => "This install's relay key cannot be read, so it needs replacing: repair the key in Settings, Event endpoints",
        }
    }

    // WHY: these are the states whose settings controls fix them: a rejected channel offers
    // re-registering, and a key mismatch offers repair.
    fn health(self) -> (&'static str, &'static str) {
        match self {
            Self::Secret => ("unauthorized", SECRET_UNREADABLE),
            Self::Key => ("key_mismatch", KEY_UNREADABLE),
        }
    }
}

pub async fn mark_unreadable(db: &LocalDb, what: Unreadable) -> Result<(), String> {
    let (state, reason) = what.health();
    let now = chrono::Utc::now().to_rfc3339();
    db.execute(
        "UPDATE relay_channel
            SET health_state = ?1, health_reason = ?2,
                first_failure_at = COALESCE(first_failure_at, ?3), last_failure_at = ?3
          WHERE id = 'default' AND health_reason IS NOT ?2",
        params![state, reason, now],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn clear_unreadable(db: &LocalDb) -> Result<(), String> {
    db.execute(
        "UPDATE relay_channel
            SET health_state = 'healthy', health_reason = NULL,
                first_failure_at = NULL, last_failure_at = NULL
          WHERE id = 'default' AND health_reason IN (?1, ?2)",
        params![SECRET_UNREADABLE, KEY_UNREADABLE],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

const COLUMNS: &str = "channel_id, public_key, key_rotated_at, pending_public_key,
     last_event_sync, health_state, health_reason, first_failure_at, last_failure_at,
     consecutive_failures, failing_event_id, failing_event_at, last_successful_delivery_at,
     undeliverable_since_healthy, drained_at, sealing_public_key, pending_sealing_public_key,
     sealing_registered_at, sealing_boundary, classical_retired_at, downgrades_passed_through";

pub async fn get_relay_channel(db: &LocalDb) -> Result<RelayChannel, String> {
    let channel = db
        .query_opt(
            format!("SELECT {COLUMNS} FROM relay_channel WHERE id = 'default'"),
            (),
            |row| {
                Ok(RelayChannel {
                    channel_id: row.opt_text(0)?,
                    public_key: row.opt_text(1)?,
                    key_rotated_at: row.opt_text(2)?,
                    pending_public_key: row.opt_text(3)?,
                    last_event_sync: row.opt_text(4)?,
                    health_state: row.opt_text(5)?,
                    health_reason: row.opt_text(6)?,
                    first_failure_at: row.opt_text(7)?,
                    last_failure_at: row.opt_text(8)?,
                    consecutive_failures: row.opt_i64(9)?,
                    failing_event_id: row.opt_text(10)?,
                    failing_event_at: row.opt_text(11)?,
                    last_successful_delivery_at: row.opt_text(12)?,
                    undeliverable_since_healthy: row.opt_i64(13)?.unwrap_or(0),
                    drained_at: row.opt_text(14)?,
                    sealing_public_key: row.opt_text(15)?,
                    pending_sealing_public_key: row.opt_text(16)?,
                    sealing_registered_at: row.opt_text(17)?,
                    sealing_boundary: row.opt_text(18)?,
                    classical_retired_at: row.opt_text(19)?,
                    downgrades_passed_through: row.opt_text(20)?,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(channel.unwrap_or_default())
}

pub async fn update_relay_channel<F>(db: &LocalDb, update_fn: F) -> Result<(), String>
where
    F: FnOnce(&mut RelayChannel),
{
    let mut channel = get_relay_channel(db).await?;
    update_fn(&mut channel);
    let now = chrono::Utc::now().timestamp();
    db.execute(
        format!(
            "INSERT INTO relay_channel (id, {COLUMNS}, created_at, updated_at)
             VALUES ('default', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                     ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?22)
             ON CONFLICT(id) DO UPDATE SET
                channel_id = excluded.channel_id,
                public_key = excluded.public_key,
                key_rotated_at = excluded.key_rotated_at,
                pending_public_key = excluded.pending_public_key,
                last_event_sync = excluded.last_event_sync,
                health_state = excluded.health_state,
                health_reason = excluded.health_reason,
                first_failure_at = excluded.first_failure_at,
                last_failure_at = excluded.last_failure_at,
                consecutive_failures = excluded.consecutive_failures,
                failing_event_id = excluded.failing_event_id,
                failing_event_at = excluded.failing_event_at,
                last_successful_delivery_at = excluded.last_successful_delivery_at,
                undeliverable_since_healthy = excluded.undeliverable_since_healthy,
                drained_at = excluded.drained_at,
                sealing_public_key = excluded.sealing_public_key,
                pending_sealing_public_key = excluded.pending_sealing_public_key,
                sealing_registered_at = excluded.sealing_registered_at,
                sealing_boundary = excluded.sealing_boundary,
                classical_retired_at = excluded.classical_retired_at,
                downgrades_passed_through = excluded.downgrades_passed_through,
                updated_at = excluded.updated_at"
        ),
        params![
            channel.channel_id,
            channel.public_key,
            channel.key_rotated_at,
            channel.pending_public_key,
            channel.last_event_sync,
            channel.health_state,
            channel.health_reason,
            channel.first_failure_at,
            channel.last_failure_at,
            channel.consecutive_failures,
            channel.failing_event_id,
            channel.failing_event_at,
            channel.last_successful_delivery_at,
            channel.undeliverable_since_healthy,
            channel.drained_at,
            channel.sealing_public_key,
            channel.pending_sealing_public_key,
            channel.sealing_registered_at,
            channel.sealing_boundary,
            channel.classical_retired_at,
            channel.downgrades_passed_through,
            now,
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

// WHY: The doorbell writes outside the relay operation lock; a whole-row update could overwrite sync progress.
pub async fn mark_rejected(db: &LocalDb) -> Result<(), String> {
    let now = chrono::Utc::now().to_rfc3339();
    db.execute(
        "UPDATE relay_channel
            SET health_state = 'unauthorized', health_reason = 'relay_channel_rejected',
                first_failure_at = COALESCE(first_failure_at, ?1), last_failure_at = ?1
          WHERE id = 'default'",
        params![now],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn mark_drained(db: &LocalDb, at: &str) -> Result<(), String> {
    db.execute(
        "UPDATE relay_channel SET drained_at = ?1 WHERE id = 'default'",
        params![at.to_string()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn clear_rejection(db: &LocalDb) -> Result<(), String> {
    db.execute(
        "UPDATE relay_channel
            SET health_state = 'healthy', health_reason = NULL,
                first_failure_at = NULL, last_failure_at = NULL
          WHERE id = 'default' AND health_state = 'unauthorized'",
        (),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn delete_relay_channel(db: &LocalDb, signals: &RelaySignals) -> Result<(), String> {
    db.execute("DELETE FROM relay_channel WHERE id = 'default'", ())
        .await
        .map_err(|error| error.to_string())?;
    signals.notify_channel_changed();
    relay_keys::forget_all().unwrap_or_else(|error| {
        log::warn!("the removed relay channel's stored keys could not be deleted: {error}")
    });
    Ok(())
}

pub fn relay_channel_status(channel: &RelayChannel) -> crate::models::EventDeliveryStatus {
    let channel = channel.clone();
    crate::models::EventDeliveryStatus {
        configured: channel.channel_id.is_some()
            && (channel.classical_key().is_some() || channel.sealing_public_key.is_some()),
        last_event_sync: channel.last_event_sync,
        health_state: channel
            .health_state
            .unwrap_or_else(|| "healthy".to_string()),
        health_reason: channel.health_reason,
        first_failure_at: channel.first_failure_at,
        last_failure_at: channel.last_failure_at,
        consecutive_failures: channel.consecutive_failures.unwrap_or(0),
        failing_event_id: channel.failing_event_id,
        failing_event_at: channel.failing_event_at,
        last_successful_delivery_at: channel.last_successful_delivery_at,
        undeliverable_since_healthy: channel.undeliverable_since_healthy,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Usable {
    Yes,
    NeverKeyed,
    NotRegistered,
}

// WHY: a channel whose secret or key cannot be read is an error, never a reason to register or
// rotate. Either would orphan endpoints or lose events, so the operator decides.
async fn usable(db: &LocalDb, channel: &RelayChannel) -> Result<Usable, String> {
    let Some(open) = channel.open()? else {
        return Ok(Usable::NotRegistered);
    };
    if let Some(unreadable) = open.unreadable() {
        mark_unreadable(db, unreadable).await?;
        return Err(unreadable.message().to_string());
    }
    Ok(if open.has_no_keys() {
        Usable::NeverKeyed
    } else {
        Usable::Yes
    })
}

pub async fn ensure(
    db: &LocalDb,
    signals: &RelaySignals,
    relay_url: &str,
) -> Result<RelayChannel, String> {
    let channel = get_relay_channel(db).await?;
    if usable(db, &channel).await? == Usable::Yes {
        return Ok(channel);
    }
    let _relay_operation = signals.operation_lock().lock().await;
    let channel = get_relay_channel(db).await?;
    match usable(db, &channel).await? {
        Usable::Yes => return Ok(channel),
        Usable::NeverKeyed => {
            repair_locked(db, signals, relay_url).await?;
            return get_relay_channel(db).await;
        }
        Usable::NotRegistered => {}
    }
    let fresh = register(relay_url).await?.into_channel()?;
    update_relay_channel(db, move |channel| *channel = fresh).await?;
    signals.notify_channel_changed();
    get_relay_channel(db).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReregisterError {
    NotRejected(String),
    Failed(String),
}

impl From<String> for ReregisterError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reregistered {
    pub channel_id: String,
    pub orphaned: Vec<EndpointRecord>,
}

pub async fn reregister(
    db: &LocalDb,
    signals: &RelaySignals,
    relay_url: &str,
) -> Result<Reregistered, ReregisterError> {
    let relay_operation = signals.operation_lock().lock().await;
    let channel = get_relay_channel(db).await?;
    if channel.channel_id.is_none() {
        return Err(ReregisterError::NotRejected(
            "This install has no relay channel to re-register; one is registered when the first endpoint is minted".to_string(),
        ));
    }
    if channel.health_state.as_deref() != Some("unauthorized") {
        return Err(ReregisterError::NotRejected(
            "The relay still accepts this install's channel. Re-registering it would orphan every endpoint on it, so only a channel the relay rejects is re-registered".to_string(),
        ));
    }
    let registered = register(relay_url).await?;
    let channel_id = registered.channel_id.clone();
    let fresh = registered.into_channel()?;
    update_relay_channel(db, move |channel| *channel = fresh).await?;
    let orphaned = super::retire_endpoints_off_channel(db, &channel_id).await?;
    drop(relay_operation);
    signals.notify_channel_changed();
    signals.notify_repaired();
    Ok(Reregistered {
        channel_id,
        orphaned,
    })
}

struct Registration {
    channel_id: String,
    secret: Zeroizing<String>,
    keys: KeyChoice,
    private_key: Zeroizing<String>,
    sealing_seed: Zeroizing<String>,
    sealing_confirmed: bool,
}

impl Registration {
    // WHY: every value is stored before the row that names it is written.
    fn into_channel(self) -> Result<RelayChannel, String> {
        relay_keys::store_secret(&self.channel_id, &self.secret)?;
        relay_keys::store_key(
            &self.channel_id,
            KeyKind::X25519,
            &self.keys.public_key,
            &self.private_key,
        )?;
        relay_keys::store_key(
            &self.channel_id,
            KeyKind::Sealing,
            &self.keys.sealing_public_key,
            &self.sealing_seed,
        )?;
        let now = chrono::Utc::now().to_rfc3339();
        let mut channel = RelayChannel {
            channel_id: Some(self.channel_id),
            public_key: Some(self.keys.public_key),
            key_rotated_at: Some(now.clone()),
            ..RelayChannel::default()
        };
        place_sealing_key(
            &mut channel,
            self.keys.sealing_public_key,
            self.sealing_confirmed,
            None,
            &now,
        );
        Ok(channel)
    }
}

fn place_sealing_key(
    channel: &mut RelayChannel,
    public_key: String,
    confirmed: bool,
    boundary: Option<String>,
    now: &str,
) {
    if confirmed {
        channel.sealing_public_key = Some(public_key);
        channel.pending_sealing_public_key = None;
        if channel.sealing_registered_at.is_none() {
            channel.sealing_registered_at = Some(now.to_string());
            channel.sealing_boundary = boundary;
        }
    } else {
        channel.pending_sealing_public_key = Some(public_key);
    }
}

fn confirms(echoed: Option<&str>, sealing_public_key: &str) -> bool {
    echoed.is_some_and(|echoed| {
        seal::sealing_key_id_hex(sealing_public_key).is_ok_and(|ours| ours == echoed)
    })
}

fn key_body(keys: &KeyChoice) -> serde_json::Value {
    serde_json::json!({
        "publicKey": keys.public_key,
        "sealingKey": { "kem": "x-wing", "publicKey": keys.sealing_public_key },
    })
}

async fn register(relay_url: &str) -> Result<Registration, String> {
    relay_keys::check_ready()?;
    let (public_key, private_key) = seal::generate_keypair();
    let sealing_seed = seal::generate_sealing_seed();
    let keys = KeyChoice {
        public_key,
        x25519_rotated: false,
        sealing_public_key: seal::sealing_public_key(&sealing_seed)?,
        sealing_rotated: false,
    };
    let response = super::relay_client()
        .await?
        .post(format!("{}/channels", relay_url.trim_end_matches('/')))
        .timeout(REQUEST_TIMEOUT)
        .json(&key_body(&keys))
        .send()
        .await
        .map_err(|error| format!("Failed to register relay channel: {error}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("Relay error: {status} - {body}"));
    }
    #[derive(Deserialize)]
    struct ChannelResponse {
        channel_id: String,
        secret: String,
        #[serde(default)]
        sealing_key_id: Option<String>,
    }
    let channel: ChannelResponse = response
        .json()
        .await
        .map_err(|error| format!("Failed to parse relay channel response: {error}"))?;
    let sealing_confirmed = confirms(channel.sealing_key_id.as_deref(), &keys.sealing_public_key);
    Ok(Registration {
        channel_id: channel.channel_id,
        secret: Zeroizing::new(channel.secret),
        keys,
        private_key,
        sealing_seed,
        sealing_confirmed,
    })
}

#[derive(Deserialize)]
struct KeyRotationResponse {
    rotation_cursor: Option<RotationCursor>,
    #[serde(default)]
    sealing_key_id: Option<String>,
}

#[derive(Deserialize)]
struct RotationCursor {
    received_at: String,
    id: i64,
}

struct KeyChoice {
    public_key: String,
    x25519_rotated: bool,
    sealing_public_key: String,
    sealing_rotated: bool,
}

async fn choose_keys(
    db: &LocalDb,
    channel: &RelayChannel,
    open: &OpenChannel,
) -> Result<KeyChoice, String> {
    let mut new_pending_x25519 = None;
    let (public_key, x25519_rotated) = match (&channel.public_key, &channel.pending_public_key) {
        (Some(public_key), _) if channel.classical_retired_at.is_some() => {
            (public_key.clone(), false)
        }
        (None, _) if channel.classical_retired_at.is_some() => (seal::generate_keypair().0, false),
        (Some(public_key), _) if open.x25519.held().is_some() => (public_key.clone(), false),
        (_, Some(pending)) if open.pending_x25519.held().is_some() => (pending.clone(), true),
        _ => {
            let (public_key, private_key) = seal::generate_keypair();
            relay_keys::store_key(&open.channel_id, KeyKind::X25519, &public_key, &private_key)?;
            new_pending_x25519 = Some(public_key.clone());
            (public_key, true)
        }
    };

    let mut new_pending_sealing = None;
    let (sealing_public_key, sealing_rotated) = match (
        &channel.sealing_public_key,
        &channel.pending_sealing_public_key,
    ) {
        (Some(public_key), _) if open.sealing.held().is_some() => (public_key.clone(), false),
        (_, Some(pending)) if open.pending_sealing.held().is_some() => {
            (pending.clone(), channel.is_hybrid())
        }
        _ => {
            let seed = seal::generate_sealing_seed();
            let public_key = seal::sealing_public_key(&seed)?;
            relay_keys::store_key(&open.channel_id, KeyKind::Sealing, &public_key, &seed)?;
            new_pending_sealing = Some(public_key.clone());
            (public_key, channel.is_hybrid())
        }
    };

    if new_pending_x25519.is_some() || new_pending_sealing.is_some() {
        update_relay_channel(db, move |channel| {
            if let Some(public_key) = new_pending_x25519 {
                channel.pending_public_key = Some(public_key);
            }
            if let Some(public_key) = new_pending_sealing {
                channel.pending_sealing_public_key = Some(public_key);
            }
        })
        .await?;
    }
    Ok(KeyChoice {
        public_key,
        x25519_rotated,
        sealing_public_key,
        sealing_rotated,
    })
}

async fn put_keys(
    relay_url: &str,
    channel_id: &str,
    secret: &str,
    keys: &KeyChoice,
) -> Result<(Option<String>, bool), String> {
    let response = super::relay_client()
        .await?
        .put(format!(
            "{}/channels/{channel_id}/public-key",
            relay_url.trim_end_matches('/')
        ))
        .timeout(REQUEST_TIMEOUT)
        .bearer_auth(secret)
        .json(&key_body(keys))
        .send()
        .await
        .map_err(|error| format!("Failed to rotate relay key: {error}"))?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("Relay error: {status} - {body}"));
    }
    let response: KeyRotationResponse = response
        .json()
        .await
        .map_err(|error| format!("Failed to parse relay key rotation response: {error}"))?;
    let cursor = response
        .rotation_cursor
        .map(|cursor| format!("{}|{}", cursor.received_at, cursor.id));
    let confirmed = confirms(response.sealing_key_id.as_deref(), &keys.sealing_public_key);
    Ok((cursor, confirmed))
}

fn record_keys(
    channel: &mut RelayChannel,
    keys: KeyChoice,
    cursor: Option<String>,
    confirmed: bool,
) {
    let now = chrono::Utc::now().to_rfc3339();
    channel.public_key = Some(keys.public_key);
    channel.pending_public_key = None;
    place_sealing_key(
        channel,
        keys.sealing_public_key,
        confirmed,
        cursor.clone(),
        &now,
    );
    if keys.x25519_rotated || (confirmed && keys.sealing_rotated) {
        channel.key_rotated_at = Some(now);
        channel.last_event_sync = cursor;
    }
}

pub async fn repair(db: &LocalDb, signals: &RelaySignals, relay_url: &str) -> Result<(), String> {
    let _relay_operation = signals.operation_lock().lock().await;
    repair_locked(db, signals, relay_url).await
}

fn configured(channel: &RelayChannel) -> Result<(OpenChannel, Zeroizing<String>), String> {
    let open = channel
        .open()?
        .ok_or_else(|| "The relay channel is not configured".to_string())?;
    let secret = open
        .secret
        .clone()
        .ok_or_else(|| Unreadable::Secret.message().to_string())?;
    Ok((open, secret))
}

async fn repair_locked(
    db: &LocalDb,
    signals: &RelaySignals,
    relay_url: &str,
) -> Result<(), String> {
    let channel = get_relay_channel(db).await?;
    let (open, secret) = configured(&channel)?;
    let keys = choose_keys(db, &channel, &open).await?;
    let (cursor, confirmed) = put_keys(relay_url, &open.channel_id, &secret, &keys).await?;
    update_relay_channel(db, move |channel| {
        if channel.health_reason.as_deref() == Some(DOWNGRADED_ENCRYPTION) {
            if let Some(through) = cursor.clone() {
                channel.downgrades_passed_through = Some(through);
            }
        }
        record_keys(channel, keys, cursor, confirmed);
        channel.health_state = Some("recovering".to_string());
        channel.health_reason = None;
        channel.first_failure_at = None;
        channel.last_failure_at = None;
        channel.consecutive_failures = Some(0);
        channel.failing_event_id = None;
        channel.failing_event_at = None;
    })
    .await?;
    signals.notify_repaired();
    Ok(())
}

pub async fn register_sealing_key_locked(db: &LocalDb, relay_url: &str) -> Result<bool, String> {
    let channel = get_relay_channel(db).await?;
    if channel.is_hybrid() {
        return Ok(true);
    }
    let Some(open) = channel.open()? else {
        return Ok(false);
    };
    let (Some(secret), Some(_)) = (open.secret(), open.private_key()) else {
        return Ok(false);
    };
    let keys = choose_keys(db, &channel, &open).await?;
    let (cursor, confirmed) = put_keys(relay_url, &open.channel_id, secret, &keys).await?;
    update_relay_channel(db, move |channel| {
        record_keys(channel, keys, cursor, confirmed)
    })
    .await?;
    Ok(confirmed)
}

pub async fn retire_classical_locked(db: &LocalDb, relay_url: &str) -> Result<(), String> {
    let channel = get_relay_channel(db).await?;
    if !channel.is_hybrid() || channel.classical_retired_at.is_some() {
        return Ok(());
    }
    let (open, secret) = configured(&channel)?;
    let channel_id = &open.channel_id;
    if let Some(boundary) = channel.sealing_boundary.as_deref() {
        let response = super::relay_client()
            .await?
            .delete(format!(
                "{}/channels/{channel_id}/classical-events",
                relay_url.trim_end_matches('/')
            ))
            .query(&[("through", boundary)])
            .timeout(REQUEST_TIMEOUT)
            .bearer_auth(secret.as_str())
            .send()
            .await
            .map_err(|error| format!("Failed to delete classical relay events: {error}"))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(format!("Relay error: {status} - {body}"));
        }
    }
    let now = chrono::Utc::now().to_rfc3339();
    update_relay_channel(db, move |channel| {
        channel.pending_public_key = None;
        channel.classical_retired_at = Some(now);
    })
    .await
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub use super::relay_keys::{store_key, store_secret, KeyKind};

    pub async fn connect(
        db: &LocalDb,
        channel_id: &str,
        secret: &str,
    ) -> (String, Zeroizing<String>) {
        crate::security::secret_store::open_for_test();
        let (public_key, private_key) = seal::generate_keypair();
        store_secret(channel_id, secret).unwrap();
        store_key(channel_id, KeyKind::X25519, &public_key, &private_key).unwrap();
        update_relay_channel(db, |channel| {
            channel.channel_id = Some(channel_id.into());
            channel.public_key = Some(public_key.clone());
        })
        .await
        .unwrap();
        (public_key, private_key)
    }

    pub fn forget_secret(channel_id: &str) {
        let at = relay_keys::secret_locator(channel_id).unwrap();
        crate::security::broker::store::delete(&at, &[]).unwrap();
    }

    pub fn forget_key(channel_id: &str, kind: KeyKind, public_key: &str) {
        let at = relay_keys::key_locator(channel_id, kind, public_key).unwrap();
        crate::security::broker::store::delete(&at, &[]).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test]
    async fn repair_notification_is_retained_for_a_late_poller_waiter() {
        let signals = RelaySignals::default();
        signals.notify_repaired();
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            signals.repair_notified(),
        )
        .await
        .expect("repair notification should retain a permit");
    }

    #[tokio::test]
    async fn removing_the_channel_forgets_its_secret_and_keys() {
        let db = migrated_test_db("relay-channel-secret.db").await;
        let (public_key, private_key) =
            testing::connect(&db, "ch-removed", "relay-shared-secret").await;
        let channel = get_relay_channel(&db).await.unwrap();
        let open = channel.open().unwrap().unwrap();
        assert_eq!(open.secret(), Some("relay-shared-secret"));
        assert_eq!(open.private_key(), Some(private_key.as_str()));
        assert_eq!(channel.public_key, Some(public_key));

        delete_relay_channel(&db, &RelaySignals::default())
            .await
            .unwrap();
        assert_eq!(
            get_relay_channel(&db).await.unwrap(),
            RelayChannel::default()
        );
        assert_eq!(
            channel.open().unwrap().unwrap().unreadable(),
            Some(Unreadable::Secret)
        );
    }

    async fn relay() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        crate::security::secret_store::open_for_test();
        use axum::{http::Method, http::Uri, Router};
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = seen.clone();
        let app = Router::new().fallback(move |method: Method, uri: Uri| {
            let record = record.clone();
            async move {
                record
                    .lock()
                    .unwrap()
                    .push(format!("{method} {}", uri.path()));
                if uri.path().ends_with("/public-key") {
                    axum::Json(serde_json::json!({ "rotation_cursor": null }))
                } else {
                    axum::Json(
                        serde_json::json!({ "channel_id": "ch-new", "secret": "new-secret" }),
                    )
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/relay", listener.local_addr().unwrap());
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, seen)
    }

    #[tokio::test]
    async fn ensure_registers_once_and_then_returns_the_same_channel() {
        let db = migrated_test_db("relay-channel-ensure.db").await;
        let (url, seen) = relay().await;
        let signals = RelaySignals::default();
        let first = ensure(&db, &signals, &url).await.unwrap();
        assert_eq!(first.channel_id.as_deref(), Some("ch-new"));
        let open = first.open().unwrap().unwrap();
        assert_eq!(open.secret(), Some("new-secret"));
        assert!(open.private_key().is_some());
        assert!(first.key_rotated_at.is_some());
        let second = ensure(&db, &signals, &url).await.unwrap();
        assert_eq!(second, first);
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["POST /relay/channels".to_string()]
        );
    }

    async fn echoing_relay() -> String {
        crate::security::secret_store::open_for_test();
        use axum::{routing::post, routing::put, Json, Router};
        let echo = |Json(body): Json<serde_json::Value>| async move {
            let id = seal::sealing_key_id_hex(body["sealingKey"]["publicKey"].as_str().unwrap())
                .unwrap();
            Json(serde_json::json!({
                "channel_id": "ch-new", "secret": "new-secret",
                "rotation_cursor": {"received_at": "2026-12-01T00:00:00.000Z", "id": 7},
                "sealing_key_id": id,
            }))
        };
        let app = Router::new()
            .route("/relay/channels", post(echo))
            .route("/relay/channels/{channel}/public-key", put(echo));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/relay", listener.local_addr().unwrap());
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    #[tokio::test]
    async fn a_new_channel_is_hybrid_when_the_api_confirms_its_sealing_key() {
        let db = migrated_test_db("relay-channel-ensure-hybrid.db").await;
        let channel = ensure(&db, &RelaySignals::default(), &echoing_relay().await)
            .await
            .unwrap();
        assert!(channel.is_hybrid());
        assert_eq!(channel.sealing_boundary, None);
        assert!(channel.pending_sealing_public_key.is_none());
        let open = channel.open().unwrap().unwrap();
        assert!(!open.sealing_keyset().is_empty());
        assert_eq!(open.unreadable(), None);
    }

    #[tokio::test]
    async fn an_unconfirmed_sealing_key_stays_pending_until_an_api_confirms_it() {
        let db = migrated_test_db("relay-channel-sealing-pending.db").await;
        let (url, _) = relay().await;
        let channel = ensure(&db, &RelaySignals::default(), &url).await.unwrap();
        assert!(!channel.is_hybrid());
        let pending = channel.pending_sealing_public_key.clone();
        assert!(pending.is_some());
        assert!(!channel.open().unwrap().unwrap().sealing_keyset().is_empty());
        update_relay_channel(&db, |channel| {
            channel.last_event_sync = Some("2026-11-30T00:00:00.000Z|3".into())
        })
        .await
        .unwrap();

        assert!(register_sealing_key_locked(&db, &echoing_relay().await)
            .await
            .unwrap());
        let channel = get_relay_channel(&db).await.unwrap();
        assert!(channel.is_hybrid());
        assert_eq!(channel.sealing_public_key, pending);
        assert_eq!(
            channel.sealing_boundary.as_deref(),
            Some("2026-12-01T00:00:00.000Z|7")
        );
        assert_eq!(
            channel.last_event_sync.as_deref(),
            Some("2026-11-30T00:00:00.000Z|3")
        );
        assert!(channel.open().unwrap().unwrap().private_key().is_some());
    }

    #[tokio::test]
    async fn repairing_a_downgrade_pause_passes_the_refused_rows_and_keeps_the_boundary() {
        let db = migrated_test_db("relay-channel-downgrade-repair.db").await;
        let url = echoing_relay().await;
        let signals = RelaySignals::default();
        ensure(&db, &signals, &url).await.unwrap();
        update_relay_channel(&db, |channel| {
            channel.sealing_boundary = Some("2026-11-30T00:00:00.000Z|3".into());
            channel.health_state = Some("key_mismatch".into());
            channel.health_reason = Some("relay_key_mismatch".into());
        })
        .await
        .unwrap();
        repair(&db, &signals, &url).await.unwrap();
        assert_eq!(
            get_relay_channel(&db)
                .await
                .unwrap()
                .downgrades_passed_through,
            None
        );

        update_relay_channel(&db, |channel| {
            channel.health_state = Some("key_mismatch".into());
            channel.health_reason = Some("ingress_downgraded_encryption".into());
        })
        .await
        .unwrap();
        repair(&db, &signals, &url).await.unwrap();
        let channel = get_relay_channel(&db).await.unwrap();
        assert_eq!(
            channel.downgrades_passed_through.as_deref(),
            Some("2026-12-01T00:00:00.000Z|7")
        );
        assert!(channel.is_hybrid());
        assert_eq!(
            channel.sealing_boundary.as_deref(),
            Some("2026-11-30T00:00:00.000Z|3")
        );
        assert_eq!(channel.health_state.as_deref(), Some("recovering"));
    }

    #[tokio::test]
    async fn ensure_keys_a_channel_that_never_had_one_instead_of_registering() {
        let db = migrated_test_db("relay-channel-ensure-repair.db").await;
        let (url, seen) = relay().await;
        testing::store_secret("ch-old", "old-secret").unwrap();
        update_relay_channel(&db, |channel| {
            channel.channel_id = Some("ch-old".into());
            channel.last_event_sync = Some("t|5".into());
        })
        .await
        .unwrap();
        let channel = ensure(&db, &RelaySignals::default(), &url).await.unwrap();
        assert_eq!(channel.channel_id.as_deref(), Some("ch-old"));
        let open = channel.open().unwrap().unwrap();
        assert_eq!(open.secret(), Some("old-secret"));
        assert!(open.private_key().is_some());
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["PUT /relay/channels/ch-old/public-key".to_string()]
        );
    }

    #[tokio::test]
    async fn ensure_never_registers_or_rotates_over_a_value_it_cannot_read() {
        let db = migrated_test_db("relay-channel-unreadable.db").await;
        let (url, seen) = relay().await;
        let signals = RelaySignals::default();
        let (public_key, _) = testing::connect(&db, "ch-kept", "kept-secret").await;
        testing::forget_key("ch-kept", KeyKind::X25519, &public_key);
        let error = ensure(&db, &signals, &url).await.unwrap_err();
        assert!(error.contains("repair the key"), "{error}");
        testing::forget_secret("ch-kept");
        let error = ensure(&db, &signals, &url).await.unwrap_err();
        assert!(error.contains("re-register"), "{error}");
        update_relay_channel(&db, |channel| channel.last_event_sync = Some("t|9".into()))
            .await
            .unwrap();
        assert!(seen.lock().unwrap().is_empty());
        let channel = get_relay_channel(&db).await.unwrap();
        assert_eq!(channel.channel_id.as_deref(), Some("ch-kept"));
        assert_eq!(channel.public_key, Some(public_key));
        assert_eq!(channel.pending_public_key, None);

        let replaced = reregister(&db, &signals, &url).await.unwrap();
        assert_eq!(replaced.channel_id, "ch-new");
        ensure(&db, &signals, &url).await.unwrap();
    }

    #[tokio::test]
    async fn reregister_refuses_a_channel_the_relay_still_accepts() {
        let db = migrated_test_db("relay-channel-reregister-healthy.db").await;
        let (url, seen) = relay().await;
        let signals = RelaySignals::default();
        let refused = reregister(&db, &signals, &url).await.unwrap_err();
        assert!(
            matches!(&refused, ReregisterError::NotRejected(reason) if reason.contains("no relay channel")),
            "{refused:?}"
        );

        update_relay_channel(&db, |channel| {
            channel.channel_id = Some("ch-old".into());
        })
        .await
        .unwrap();
        let refused = reregister(&db, &signals, &url).await.unwrap_err();
        assert!(
            matches!(&refused, ReregisterError::NotRejected(reason) if reason.contains("still accepts")),
            "{refused:?}"
        );
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(
            get_relay_channel(&db).await.unwrap().channel_id.as_deref(),
            Some("ch-old")
        );
    }

    #[tokio::test]
    async fn a_failed_reregistration_keeps_the_rejected_channel() {
        crate::security::secret_store::open_for_test();
        let db = migrated_test_db("relay-channel-reregister-failed.db").await;
        update_relay_channel(&db, |channel| {
            channel.channel_id = Some("ch-old".into());
        })
        .await
        .unwrap();
        mark_rejected(&db).await.unwrap();
        let failed = reregister(&db, &RelaySignals::default(), "http://127.0.0.1:9/relay")
            .await
            .unwrap_err();
        assert!(matches!(failed, ReregisterError::Failed(_)), "{failed:?}");
        let channel = get_relay_channel(&db).await.unwrap();
        assert_eq!(channel.channel_id.as_deref(), Some("ch-old"));
        assert_eq!(channel.health_state.as_deref(), Some("unauthorized"));
    }
}
