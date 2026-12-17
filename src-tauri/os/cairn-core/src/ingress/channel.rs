//! The install's relay channel: the one feed every ingress endpoint and the
//! GitHub App's webhooks arrive on.
//!
//! The channel belongs to the install, not to any integration. It is
//! registered on the api the first time something needs it ([`ensure`]), and it
//! carries the shared secret the install authenticates with, the keys events
//! are sealed to, the shared cursor, and the feed's health evidence.
//!
//! Two keys, through a migration with no flag day (`docs/ingress.md`,
//! "Sealing"): the X25519 keypair the classical `sealed-v1`/`sealed-v2` rows
//! are sealed to, and the hybrid X-Wing sealing key every row after
//! `sealing_boundary` is sealed to as `sealed-v3`. The sealing key is
//! registered through the rotation route; once the install has drained past
//! the boundary it has the api delete the classical rows and discards its
//! X25519 private key ([`retire_classical_locked`]).
//!
//! `secret` is encrypted at rest under the machine-derived key
//! ([`crypto::RELAY_SECRET_DOMAIN`]): [`get_relay_channel`] returns it
//! decrypted and [`update_relay_channel`] re-encrypts it on write. The private
//! key and the sealing seed are stored as relay key ciphertext
//! ([`crypto::encrypt_private_key`]) and handled as-is here.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cairn_db::turso::params;
use serde::Deserialize;
use tokio::sync::{Mutex, Notify};
use zeroize::Zeroizing;

use super::seal::{self, SealingKeyset};
use super::EndpointRecord;
use crate::github::crypto;
use cairn_core_base::storage::{LocalDb, RowExt};

/// Registration and key repair run under the relay operation lock, which
/// minting and every sync wait on, so neither request may hang.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How often the sync loop retries registering a sealing key the api has not
/// yet accepted: an api that predates `sealed-v3` ignores it until it is
/// deployed, and every attempt is a rotation request.
const SEALING_REGISTRATION_RETRY: Duration = Duration::from_secs(60 * 60);

/// How one install's relay work coordinates: the lock its polling,
/// registration and key rotation share, and the signals its one sync loop and
/// one doorbell wait on. The orchestrator holds the install's
/// ([`crate::orchestrator::Orchestrator::relay`]); everything that touches the
/// channel row is handed it.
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
    /// Serializes relay polling, channel registration, and key rotation.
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
        // There is one relay poller. `notify_one` retains a permit when repair
        // lands between its generation check and registration of the next waiter.
        self.repaired.notify_one();
    }

    /// Resolves when the channel's identity (its id or secret) may have
    /// changed: registered, repaired, or deleted. The doorbell is the one waiter.
    pub async fn channel_changed(&self) {
        self.channel_changed.notified().await;
    }

    pub fn notify_channel_changed(&self) {
        self.channel_changed.notify_one();
        // The App's endpoint lives on the channel, so its maintainer has to
        // hear of a change too. It has a signal of its own: `notify_one` wakes
        // one waiter, and the doorbell is this one's.
        self.github_app_changed.notify_one();
    }

    /// Resolves when the GitHub App's endpoint may need minting or
    /// repointing: the App was connected or disconnected, or the channel
    /// changed. [`crate::github::webhook::maintain`] is the one waiter.
    pub async fn github_app_changed(&self) {
        self.github_app_changed.notified().await;
    }

    pub fn notify_github_app_changed(&self) {
        self.github_app_changed.notify_one();
    }

    /// Serializes [`crate::github::webhook::ensure`]. Not the operation lock:
    /// minting can register the channel, which takes that one.
    pub fn github_app_lock(&self) -> &Mutex<()> {
        &self.github_app
    }

    /// Whether the sync loop should try registering the sealing key now: the
    /// first time this process asks, then hourly. Claims the attempt.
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

/// The install's relay channel row. Every field is `None` (and the count zero)
/// when no channel is registered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelayChannel {
    pub channel_id: Option<String>,
    pub secret: Option<String>,
    pub public_key: Option<String>,
    pub private_key_encrypted: Option<String>,
    pub key_rotated_at: Option<String>,
    pub pending_public_key: Option<String>,
    pub pending_private_key_encrypted: Option<String>,
    /// The shared cursor, `received_at|id`.
    pub last_event_sync: Option<String>,
    /// When a sync last drained the channel completely (RFC 3339).
    pub drained_at: Option<String>,
    pub health_state: Option<String>,
    pub health_reason: Option<String>,
    pub first_failure_at: Option<String>,
    pub last_failure_at: Option<String>,
    pub consecutive_failures: Option<i64>,
    pub failing_event_id: Option<String>,
    pub failing_event_at: Option<String>,
    pub last_successful_delivery_at: Option<String>,
    /// Events the consumer recorded and skipped since its last successful
    /// delivery. Non-zero means the feed is `skipping`.
    pub undeliverable_since_healthy: i64,
    /// The X-Wing sealing key (base64) and its seed as relay key ciphertext.
    pub sealing_public_key: Option<String>,
    pub sealing_seed_encrypted: Option<String>,
    /// A sealing key sent to the api but not yet recorded as registered.
    pub pending_sealing_public_key: Option<String>,
    pub pending_sealing_seed_encrypted: Option<String>,
    /// When the api first confirmed a sealing key. From then on every row
    /// after [`Self::sealing_boundary`] is `sealed-v3`, and a classical one
    /// there is a downgrade.
    pub sealing_registered_at: Option<String>,
    /// The rotation cursor (`received_at|id`) that registration returned;
    /// `None` with a registration means the channel then had no rows.
    pub sealing_boundary: Option<String>,
    /// When the classical rows were deleted and the X25519 private key
    /// discarded.
    pub classical_retired_at: Option<String>,
    /// Set by the operator's Repair of a downgrade pause to the rotation
    /// cursor (`received_at|id`) the api answered with, its newest row read
    /// under the channel lock. A refused classical row at or before it is
    /// recorded undeliverable and passed; one after it pauses the channel
    /// again. The bound is the api's ordering, not this install's clock, so a
    /// downgrade stored just after the Repair is never passed.
    pub downgrades_passed_through: Option<String>,
}

impl RelayChannel {
    /// The channel id and secret the install authenticates with.
    pub fn credentials(&self) -> Option<(&str, &str)> {
        Some((self.channel_id.as_deref()?, self.secret.as_deref()?))
    }

    /// The private key, when the stored keypair opens on this machine and its
    /// public half matches the stored public key. Every secret these accessors
    /// return is wiped from memory when dropped.
    pub fn intact_private_key(&self) -> Option<Zeroizing<String>> {
        open_keypair(
            self.public_key.as_deref()?,
            self.private_key_encrypted.as_deref()?,
        )
    }

    /// The sealing seed, when it opens on this machine and expands to the
    /// stored sealing public key.
    pub fn intact_sealing_seed(&self) -> Option<Zeroizing<String>> {
        open_sealing_key(
            self.sealing_public_key.as_deref()?,
            self.sealing_seed_encrypted.as_deref()?,
        )
    }

    fn intact_pending_sealing_seed(&self) -> Option<Zeroizing<String>> {
        open_sealing_key(
            self.pending_sealing_public_key.as_deref()?,
            self.pending_sealing_seed_encrypted.as_deref()?,
        )
    }

    /// The sealing keys a `sealed-v3` body may name: the registered key and a
    /// pending one, each only if intact.
    pub fn sealing_keyset(&self) -> SealingKeyset {
        let seeds = [
            self.intact_sealing_seed(),
            self.intact_pending_sealing_seed(),
        ];
        SealingKeyset::from_seeds(seeds.iter().flatten().map(|seed| seed.as_str()))
    }

    /// Whether the api has confirmed a sealing key for this channel.
    pub fn is_hybrid(&self) -> bool {
        self.sealing_registered_at.is_some()
    }

    /// Whether the keys the feed needs open: the X25519 key until it is
    /// retired, and the sealing key once one is registered.
    pub fn keys_intact(&self) -> bool {
        let classical = self.classical_retired_at.is_some() || self.intact_private_key().is_some();
        classical && (!self.is_hybrid() || self.intact_sealing_seed().is_some())
    }
}

fn open_keypair(public_key: &str, private_key_encrypted: &str) -> Option<Zeroizing<String>> {
    let private =
        crypto::decrypt_private_key(private_key_encrypted, &crypto::get_machine_id()).ok()?;
    (seal::public_key_for_private(&private).ok()? == public_key).then_some(private)
}

fn open_sealing_key(public_key: &str, seed_encrypted: &str) -> Option<Zeroizing<String>> {
    let seed = crypto::decrypt_private_key(seed_encrypted, &crypto::get_machine_id()).ok()?;
    (seal::sealing_public_key(&seed).ok()? == public_key).then_some(seed)
}

const COLUMNS: &str = "channel_id, secret, public_key, private_key_encrypted, key_rotated_at,
     pending_public_key, pending_private_key_encrypted, last_event_sync, health_state,
     health_reason, first_failure_at, last_failure_at, consecutive_failures,
     failing_event_id, failing_event_at, last_successful_delivery_at,
     undeliverable_since_healthy, drained_at, sealing_public_key, sealing_seed_encrypted,
     pending_sealing_public_key, pending_sealing_seed_encrypted, sealing_registered_at,
     sealing_boundary, classical_retired_at, downgrades_passed_through";

pub async fn get_relay_channel(db: &LocalDb) -> Result<RelayChannel, String> {
    let channel = db
        .query_opt(
            format!("SELECT {COLUMNS} FROM relay_channel WHERE id = 'default'"),
            (),
            |row| {
                Ok(RelayChannel {
                    channel_id: row.opt_text(0)?,
                    secret: row.opt_text(1)?,
                    public_key: row.opt_text(2)?,
                    private_key_encrypted: row.opt_text(3)?,
                    key_rotated_at: row.opt_text(4)?,
                    pending_public_key: row.opt_text(5)?,
                    pending_private_key_encrypted: row.opt_text(6)?,
                    last_event_sync: row.opt_text(7)?,
                    health_state: row.opt_text(8)?,
                    health_reason: row.opt_text(9)?,
                    first_failure_at: row.opt_text(10)?,
                    last_failure_at: row.opt_text(11)?,
                    consecutive_failures: row.opt_i64(12)?,
                    failing_event_id: row.opt_text(13)?,
                    failing_event_at: row.opt_text(14)?,
                    last_successful_delivery_at: row.opt_text(15)?,
                    undeliverable_since_healthy: row.opt_i64(16)?.unwrap_or(0),
                    drained_at: row.opt_text(17)?,
                    sealing_public_key: row.opt_text(18)?,
                    sealing_seed_encrypted: row.opt_text(19)?,
                    pending_sealing_public_key: row.opt_text(20)?,
                    pending_sealing_seed_encrypted: row.opt_text(21)?,
                    sealing_registered_at: row.opt_text(22)?,
                    sealing_boundary: row.opt_text(23)?,
                    classical_retired_at: row.opt_text(24)?,
                    downgrades_passed_through: row.opt_text(25)?,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut channel = channel.unwrap_or_default();
    // A secret in our ciphertext format that does not open here (another
    // machine, or tampering) is unusable: report it as absent rather than
    // handing out ciphertext.
    channel.secret = channel.secret.take().and_then(|value| {
        match crypto::decrypt_at_rest(
            &value,
            &crypto::get_machine_id(),
            crypto::RELAY_SECRET_DOMAIN,
        ) {
            Ok(plaintext) => Some(plaintext),
            Err(error) => {
                log::warn!("Failed to decrypt relay_channel.secret: {error}");
                None
            }
        }
    });
    Ok(channel)
}

/// Read-modify-write the channel row, re-encrypting `secret`.
pub async fn update_relay_channel<F>(db: &LocalDb, update_fn: F) -> Result<(), String>
where
    F: FnOnce(&mut RelayChannel),
{
    let mut channel = get_relay_channel(db).await?;
    update_fn(&mut channel);
    let secret = channel
        .secret
        .as_deref()
        .map(|secret| {
            crypto::encrypt_at_rest(
                secret,
                &crypto::get_machine_id(),
                crypto::RELAY_SECRET_DOMAIN,
            )
        })
        .transpose()?;
    let now = chrono::Utc::now().timestamp();
    db.execute(
        format!(
            "INSERT INTO relay_channel (id, {COLUMNS}, created_at, updated_at)
             VALUES ('default', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                     ?15, ?16, ?17, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?18, ?18)
             ON CONFLICT(id) DO UPDATE SET
                channel_id = excluded.channel_id,
                secret = excluded.secret,
                public_key = excluded.public_key,
                private_key_encrypted = excluded.private_key_encrypted,
                key_rotated_at = excluded.key_rotated_at,
                pending_public_key = excluded.pending_public_key,
                pending_private_key_encrypted = excluded.pending_private_key_encrypted,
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
                sealing_seed_encrypted = excluded.sealing_seed_encrypted,
                pending_sealing_public_key = excluded.pending_sealing_public_key,
                pending_sealing_seed_encrypted = excluded.pending_sealing_seed_encrypted,
                sealing_registered_at = excluded.sealing_registered_at,
                sealing_boundary = excluded.sealing_boundary,
                classical_retired_at = excluded.classical_retired_at,
                downgrades_passed_through = excluded.downgrades_passed_through,
                updated_at = excluded.updated_at"
        ),
        params![
            channel.channel_id,
            secret,
            channel.public_key,
            channel.private_key_encrypted,
            channel.key_rotated_at,
            channel.pending_public_key,
            channel.pending_private_key_encrypted,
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
            now,
            channel.drained_at,
            channel.sealing_public_key,
            channel.sealing_seed_encrypted,
            channel.pending_sealing_public_key,
            channel.pending_sealing_seed_encrypted,
            channel.sealing_registered_at,
            channel.sealing_boundary,
            channel.classical_retired_at,
            channel.downgrades_passed_through,
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// Record that the api refused the channel's secret (401) or no longer knows
/// the channel (404). Repair cannot fix either, and registering a new channel
/// would orphan every endpoint on this one, so the state stays until the api
/// accepts the channel again or the operator re-registers it ([`reregister`]).
///
/// One statement, so the doorbell can record it while the sync loop rewrites
/// the row without either losing the other's cursor.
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

/// Record that a sync drained the channel as of `at`. One statement, like
/// [`mark_rejected`].
pub async fn mark_drained(db: &LocalDb, at: &str) -> Result<(), String> {
    db.execute(
        "UPDATE relay_channel SET drained_at = ?1 WHERE id = 'default'",
        params![at.to_string()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// The api accepted the channel again: clear a rejection, and nothing else.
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

/// Forget the channel. Its endpoints on the api are not touched; callers
/// revoke what should stop first.
pub async fn delete_relay_channel(db: &LocalDb, signals: &RelaySignals) -> Result<(), String> {
    db.execute("DELETE FROM relay_channel WHERE id = 'default'", ())
        .await
        .map_err(|error| error.to_string())?;
    signals.notify_channel_changed();
    Ok(())
}

/// The channel's delivery health as the GitHub card and the Event endpoints
/// section show it.
pub fn relay_channel_status(channel: &RelayChannel) -> crate::models::EventDeliveryStatus {
    let channel = channel.clone();
    crate::models::EventDeliveryStatus {
        configured: channel.channel_id.is_some()
            && channel.public_key.is_some()
            && (channel.private_key_encrypted.is_some()
                || channel.sealing_seed_encrypted.is_some()),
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

/// The install's channel, registering one when there is none.
///
/// Idempotent. An intact row is returned as it is. A row with an id and secret
/// but a broken keypair is repaired in place, keeping the channel: a new
/// channel would orphan every endpoint minted on the old one. Only an install
/// with no usable channel registers.
pub async fn ensure(
    db: &LocalDb,
    signals: &RelaySignals,
    relay_url: &str,
) -> Result<RelayChannel, String> {
    // The common case reads and returns: the lock is the sync loop's for a
    // whole sync, and an intact channel needs nothing from it.
    let channel = get_relay_channel(db).await?;
    if channel.credentials().is_some() && channel.keys_intact() {
        return Ok(channel);
    }
    let _relay_operation = signals.operation_lock().lock().await;
    let channel = get_relay_channel(db).await?;
    if channel.credentials().is_some() {
        if channel.keys_intact() {
            return Ok(channel);
        }
        repair_locked(db, signals, relay_url).await?;
        return get_relay_channel(db).await;
    }
    let fresh = register(relay_url).await?.into_channel();
    update_relay_channel(db, move |channel| *channel = fresh).await?;
    signals.notify_channel_changed();
    get_relay_channel(db).await
}

/// Why [`reregister`] registered nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReregisterError {
    /// The api does not reject the install's channel (or there is none), so
    /// a new one would orphan every endpoint on it for nothing.
    NotRejected(String),
    Failed(String),
}

impl From<String> for ReregisterError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

/// What [`reregister`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reregistered {
    pub channel_id: String,
    /// The endpoints left on the old channel, whose senders must be
    /// reconfigured.
    pub orphaned: Vec<EndpointRecord>,
}

/// Give the install a new channel in place of one the api rejects.
///
/// The operator's recovery, never the runner's: every endpoint on the old
/// channel keeps a URL nothing reads any more, which only the operator may
/// decide to accept. The new channel is registered before the row is
/// touched, so a failed registration leaves the install as it was, and the
/// row is replaced under the operation lock, so the sync loop never finds the
/// install without a channel. The GitHub App's endpoint is revoked, and its
/// maintainer, told of the change, mints it on the new channel and repoints
/// the App; every other endpoint is marked orphaned.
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
    let fresh = registered.into_channel();
    update_relay_channel(db, move |channel| *channel = fresh).await?;
    let orphaned = super::retire_endpoints_off_channel(db, &channel_id).await?;
    drop(relay_operation);
    signals.notify_channel_changed();
    // The sync loop backs off at its maximum after a rejection; the new
    // channel should not wait that out.
    signals.notify_repaired();
    Ok(Reregistered {
        channel_id,
        orphaned,
    })
}

struct Registration {
    channel_id: String,
    secret: String,
    keys: KeyChoice,
    sealing_confirmed: bool,
}

impl Registration {
    /// The row a newly registered channel starts with: no cursor and no
    /// health evidence.
    fn into_channel(self) -> RelayChannel {
        let now = chrono::Utc::now().to_rfc3339();
        let mut channel = RelayChannel {
            channel_id: Some(self.channel_id),
            secret: Some(self.secret),
            public_key: Some(self.keys.public_key),
            private_key_encrypted: self.keys.private_key_encrypted,
            key_rotated_at: Some(now.clone()),
            ..RelayChannel::default()
        };
        // A new channel has no rows, so it has no boundary either.
        place_sealing_key(
            &mut channel,
            self.keys.sealing_public_key,
            self.keys.sealing_seed_encrypted,
            self.sealing_confirmed,
            None,
            &now,
        );
        channel
    }
}

/// Record a sealing key the install sent: registered when the api echoed its
/// id, pending when it did not (an api that predates `sealed-v3` ignores the
/// key, and goes on writing `sealed-v2`). The first confirmed key fixes the
/// boundary after which a classical row is a downgrade.
fn place_sealing_key(
    channel: &mut RelayChannel,
    public_key: String,
    seed_encrypted: String,
    confirmed: bool,
    boundary: Option<String>,
    now: &str,
) {
    if confirmed {
        channel.sealing_public_key = Some(public_key);
        channel.sealing_seed_encrypted = Some(seed_encrypted);
        channel.pending_sealing_public_key = None;
        channel.pending_sealing_seed_encrypted = None;
        if channel.sealing_registered_at.is_none() {
            channel.sealing_registered_at = Some(now.to_string());
            channel.sealing_boundary = boundary;
        }
    } else {
        channel.pending_sealing_public_key = Some(public_key);
        channel.pending_sealing_seed_encrypted = Some(seed_encrypted);
    }
}

/// A fresh sealing key: its base64 public key and its seed as relay key
/// ciphertext.
fn new_sealing_key() -> Result<(String, String), String> {
    let seed = seal::generate_sealing_seed();
    Ok((
        seal::sealing_public_key(&seed)?,
        crypto::encrypt_private_key(&seed, &crypto::get_machine_id())?,
    ))
}

/// Whether the api's echoed key id names this sealing key.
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
    let (public_key, private_key) = seal::generate_keypair();
    let private_key_encrypted =
        crypto::encrypt_private_key(&private_key, &crypto::get_machine_id())?;
    let (sealing_public_key, sealing_seed_encrypted) = new_sealing_key()?;
    let keys = KeyChoice {
        public_key,
        private_key_encrypted: Some(private_key_encrypted),
        x25519_rotated: false,
        sealing_public_key,
        sealing_seed_encrypted,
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
        secret: channel.secret,
        keys,
        sealing_confirmed,
    })
}

#[derive(Deserialize)]
struct KeyRotationResponse {
    rotation_cursor: Option<RotationCursor>,
    /// The id of the channel's sealing key after the request; absent from an
    /// api that predates `sealed-v3`.
    #[serde(default)]
    sealing_key_id: Option<String>,
}

#[derive(Deserialize)]
struct RotationCursor {
    received_at: String,
    id: i64,
}

/// The keys a rotation request sends.
struct KeyChoice {
    public_key: String,
    /// `None` once the classical key is retired: only its public half is
    /// kept, because the api requires one until the cutoff.
    private_key_encrypted: Option<String>,
    /// The X25519 key no longer opened, so this one replaces it.
    x25519_rotated: bool,
    sealing_public_key: String,
    sealing_seed_encrypted: String,
    /// The registered sealing key no longer opened, so this one replaces it.
    sealing_rotated: bool,
}

/// Choose the keys a rotation request sends. An intact key is kept; a broken
/// one is replaced by an intact pending key, or else by a new key persisted as
/// pending before the request, so a rotation the api accepts but this
/// install fails to record is recovered by the next attempt.
async fn choose_keys(db: &LocalDb, channel: &RelayChannel) -> Result<KeyChoice, String> {
    let mut new_pending_x25519 = None;
    let (public_key, private_key_encrypted, x25519_rotated) =
        if channel.classical_retired_at.is_some() {
            let public_key = match &channel.public_key {
                Some(public_key) => public_key.clone(),
                None => seal::generate_keypair().0,
            };
            (public_key, None, false)
        } else if let (Some(_), Some(public_key), Some(encrypted)) = (
            channel.intact_private_key(),
            &channel.public_key,
            &channel.private_key_encrypted,
        ) {
            (public_key.clone(), Some(encrypted.clone()), false)
        } else if let (Some(public_key), Some(encrypted)) = (
            &channel.pending_public_key,
            &channel.pending_private_key_encrypted,
        ) {
            if open_keypair(public_key, encrypted).is_some() {
                (public_key.clone(), Some(encrypted.clone()), true)
            } else {
                let (public_key, private_key) = seal::generate_keypair();
                let encrypted =
                    crypto::encrypt_private_key(&private_key, &crypto::get_machine_id())?;
                new_pending_x25519 = Some((public_key.clone(), encrypted.clone()));
                (public_key, Some(encrypted), true)
            }
        } else {
            let (public_key, private_key) = seal::generate_keypair();
            let encrypted = crypto::encrypt_private_key(&private_key, &crypto::get_machine_id())?;
            new_pending_x25519 = Some((public_key.clone(), encrypted.clone()));
            (public_key, Some(encrypted), true)
        };

    let mut new_pending_sealing = None;
    let (sealing_public_key, sealing_seed_encrypted, sealing_rotated) = match (
        channel.intact_sealing_seed(),
        &channel.sealing_public_key,
        &channel.sealing_seed_encrypted,
    ) {
        (Some(_), Some(public_key), Some(encrypted)) => {
            (public_key.clone(), encrypted.clone(), false)
        }
        _ => match (
            channel.intact_pending_sealing_seed(),
            &channel.pending_sealing_public_key,
            &channel.pending_sealing_seed_encrypted,
        ) {
            (Some(_), Some(public_key), Some(encrypted)) => {
                (public_key.clone(), encrypted.clone(), channel.is_hybrid())
            }
            _ => {
                let (public_key, encrypted) = new_sealing_key()?;
                new_pending_sealing = Some((public_key.clone(), encrypted.clone()));
                (public_key, encrypted, channel.is_hybrid())
            }
        },
    };

    if new_pending_x25519.is_some() || new_pending_sealing.is_some() {
        update_relay_channel(db, move |channel| {
            if let Some((public_key, encrypted)) = new_pending_x25519 {
                channel.pending_public_key = Some(public_key);
                channel.pending_private_key_encrypted = Some(encrypted);
            }
            if let Some((public_key, encrypted)) = new_pending_sealing {
                channel.pending_sealing_public_key = Some(public_key);
                channel.pending_sealing_seed_encrypted = Some(encrypted);
            }
        })
        .await?;
    }
    Ok(KeyChoice {
        public_key,
        private_key_encrypted,
        x25519_rotated,
        sealing_public_key,
        sealing_seed_encrypted,
        sealing_rotated,
    })
}

/// Send `keys` through the rotation route. Returns the rotation cursor and
/// whether the api confirmed the sealing key.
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

/// Record what a rotation request established. Only a replaced key moves the
/// cursor: the api answers with its newest event as `rotation_cursor` whether
/// or not a key changed, and the events before it are sealed to a key that is
/// gone only when one was replaced. A first sealing key replaces nothing; the
/// classical rows before its boundary still open.
fn record_keys(
    channel: &mut RelayChannel,
    keys: KeyChoice,
    cursor: Option<String>,
    confirmed: bool,
) {
    let now = chrono::Utc::now().to_rfc3339();
    channel.public_key = Some(keys.public_key);
    channel.private_key_encrypted = keys.private_key_encrypted;
    channel.pending_public_key = None;
    channel.pending_private_key_encrypted = None;
    place_sealing_key(
        channel,
        keys.sealing_public_key,
        keys.sealing_seed_encrypted,
        confirmed,
        cursor.clone(),
        &now,
    );
    if keys.x25519_rotated || (confirmed && keys.sealing_rotated) {
        channel.key_rotated_at = Some(now);
        channel.last_event_sync = cursor;
    }
}

/// Re-register the channel's keys with the api and clear the failure
/// evidence, keeping the channel.
///
/// Intact keys are kept and re-sent; a missing or broken one is replaced
/// ([`choose_keys`]), and only a replacement moves the cursor
/// ([`record_keys`]).
pub async fn repair(db: &LocalDb, signals: &RelaySignals, relay_url: &str) -> Result<(), String> {
    let _relay_operation = signals.operation_lock().lock().await;
    repair_locked(db, signals, relay_url).await
}

fn configured_credentials(channel: &RelayChannel) -> Result<(String, String), String> {
    let channel_id = channel
        .channel_id
        .clone()
        .ok_or_else(|| "The relay channel is not configured".to_string())?;
    let secret = channel
        .secret
        .clone()
        .ok_or_else(|| "The relay channel secret is not configured".to_string())?;
    Ok((channel_id, secret))
}

async fn repair_locked(
    db: &LocalDb,
    signals: &RelaySignals,
    relay_url: &str,
) -> Result<(), String> {
    let channel = get_relay_channel(db).await?;
    let (channel_id, secret) = configured_credentials(&channel)?;
    let keys = choose_keys(db, &channel).await?;
    let (cursor, confirmed) = put_keys(relay_url, &channel_id, &secret, &keys).await?;
    update_relay_channel(db, move |channel| {
        // Repairing a downgrade pause is the operator's decision to pass the
        // refused rows: those the api had stored when it answered are
        // recorded and skipped. A null cursor means the channel has no rows,
        // so there is nothing to pass. The boundary and the sealing key stay;
        // a later downgrade pauses again.
        if channel.health_reason.as_deref() == Some(super::consume::DOWNGRADED_ENCRYPTION) {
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

/// Register a sealing key on a channel the api has not confirmed one for,
/// keeping its X25519 key, its cursor and its health. The sync loop calls this
/// under the operation lock on its first sync, then hourly until the api
/// confirms ([`RelaySignals::claim_sealing_registration`]). Returns whether
/// the channel is now hybrid. A broken X25519 key is left to [`repair`].
pub(crate) async fn register_sealing_key_locked(
    db: &LocalDb,
    relay_url: &str,
) -> Result<bool, String> {
    let channel = get_relay_channel(db).await?;
    if channel.is_hybrid() {
        return Ok(true);
    }
    if channel.credentials().is_none() || channel.intact_private_key().is_none() {
        return Ok(false);
    }
    let (channel_id, secret) = configured_credentials(&channel)?;
    let keys = choose_keys(db, &channel).await?;
    let (cursor, confirmed) = put_keys(relay_url, &channel_id, &secret, &keys).await?;
    update_relay_channel(db, move |channel| {
        record_keys(channel, keys, cursor, confirmed)
    })
    .await?;
    Ok(confirmed)
}

/// Retire the classical path once the install has drained past its sealing
/// boundary: have the api delete the channel's `sealed-v1`/`sealed-v2` rows
/// through the boundary, then discard the X25519 private key. Nothing after
/// the boundary is classical, so the install no longer needs the key, and the
/// deleted rows stop waiting out retention as X25519-only ciphertext. Called
/// by the sync loop under the operation lock; a failure is retried on the
/// next drained sync.
pub(crate) async fn retire_classical_locked(db: &LocalDb, relay_url: &str) -> Result<(), String> {
    let channel = get_relay_channel(db).await?;
    if !channel.is_hybrid() || channel.classical_retired_at.is_some() {
        return Ok(());
    }
    let (channel_id, secret) = configured_credentials(&channel)?;
    if let Some(boundary) = channel.sealing_boundary.as_deref() {
        let response = super::relay_client()
            .await?
            .delete(format!(
                "{}/channels/{channel_id}/classical-events",
                relay_url.trim_end_matches('/')
            ))
            .query(&[("through", boundary)])
            .timeout(REQUEST_TIMEOUT)
            .bearer_auth(secret)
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
        channel.private_key_encrypted = None;
        channel.pending_public_key = None;
        channel.pending_private_key_encrypted = None;
        channel.classical_retired_at = Some(now);
    })
    .await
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
    async fn the_secret_is_ciphertext_at_rest_and_plaintext_on_read() {
        let db = migrated_test_db("relay-channel-secret.db").await;
        update_relay_channel(&db, |channel| {
            channel.channel_id = Some("ch-1".into());
            channel.secret = Some("relay-shared-secret".into());
        })
        .await
        .unwrap();
        let stored = db
            .query_opt_text("SELECT secret FROM relay_channel WHERE id = 'default'", ())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(stored, "relay-shared-secret");
        let channel = get_relay_channel(&db).await.unwrap();
        assert_eq!(channel.secret.as_deref(), Some("relay-shared-secret"));
        assert_eq!(channel.credentials(), Some(("ch-1", "relay-shared-secret")));

        delete_relay_channel(&db, &RelaySignals::default())
            .await
            .unwrap();
        assert_eq!(
            get_relay_channel(&db).await.unwrap(),
            RelayChannel::default()
        );
    }

    /// A stand-in api answering channel registration and key rotation.
    async fn relay() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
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
        assert_eq!(first.secret.as_deref(), Some("new-secret"));
        assert!(first.intact_private_key().is_some());
        assert!(first.key_rotated_at.is_some());
        let second = ensure(&db, &signals, &url).await.unwrap();
        assert_eq!(second, first);
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["POST /relay/channels".to_string()]
        );
    }

    /// A stand-in api that, like the current one, echoes the sealing key's id.
    async fn echoing_relay() -> String {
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

    /// A new channel is hybrid from the start once the api confirms its
    /// sealing key: there are no rows, so no boundary.
    #[tokio::test]
    async fn a_new_channel_is_hybrid_when_the_api_confirms_its_sealing_key() {
        let db = migrated_test_db("relay-channel-ensure-hybrid.db").await;
        let channel = ensure(&db, &RelaySignals::default(), &echoing_relay().await)
            .await
            .unwrap();
        assert!(channel.is_hybrid());
        assert_eq!(channel.sealing_boundary, None);
        assert!(channel.intact_sealing_seed().is_some());
        assert!(channel.pending_sealing_public_key.is_none());
        assert!(channel.keys_intact());
    }

    /// An api that predates sealed-v3 ignores the key and echoes nothing: the
    /// channel stays classical with the key pending, so the install never
    /// refuses the v2 rows that api still writes. A later registration against
    /// a current api reuses the pending key and fixes the boundary without
    /// moving the cursor.
    #[tokio::test]
    async fn an_unconfirmed_sealing_key_stays_pending_until_an_api_confirms_it() {
        let db = migrated_test_db("relay-channel-sealing-pending.db").await;
        let (url, _) = relay().await;
        let channel = ensure(&db, &RelaySignals::default(), &url).await.unwrap();
        assert!(!channel.is_hybrid());
        let pending = channel.pending_sealing_public_key.clone();
        assert!(pending.is_some());
        assert!(!channel.sealing_keyset().is_empty());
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
        assert!(channel.intact_private_key().is_some());
    }

    /// Repairing a downgrade pause records the api's rotation cursor as the
    /// pass-over bound and leaves the channel hybrid at its boundary; any
    /// other repair records nothing.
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
    async fn ensure_repairs_a_broken_keypair_in_place_instead_of_registering() {
        let db = migrated_test_db("relay-channel-ensure-repair.db").await;
        update_relay_channel(&db, |channel| {
            channel.channel_id = Some("ch-old".into());
            channel.secret = Some("old-secret".into());
            channel.public_key = Some("stale".into());
            channel.last_event_sync = Some("t|5".into());
        })
        .await
        .unwrap();
        let (url, seen) = relay().await;
        let channel = ensure(&db, &RelaySignals::default(), &url).await.unwrap();
        assert_eq!(channel.channel_id.as_deref(), Some("ch-old"));
        assert_eq!(channel.secret.as_deref(), Some("old-secret"));
        assert!(channel.intact_private_key().is_some());
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["PUT /relay/channels/ch-old/public-key".to_string()]
        );
    }

    /// Re-registering is for a channel the relay rejects only: a healthy one
    /// is refused with the reason, and the api is never called.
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
            channel.secret = Some("old-secret".into());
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

    /// A registration that fails leaves the rejected channel as it was, so
    /// the action can be retried and nothing is orphaned yet.
    #[tokio::test]
    async fn a_failed_reregistration_keeps_the_rejected_channel() {
        let db = migrated_test_db("relay-channel-reregister-failed.db").await;
        update_relay_channel(&db, |channel| {
            channel.channel_id = Some("ch-old".into());
            channel.secret = Some("old-secret".into());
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
