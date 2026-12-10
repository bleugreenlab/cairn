//! Channel admission, routing, and application state.
//!
//! Shared contracts and Telegram/Discord transport live in `cairn-channels`;
//! this module owns their runtime supervision and durable integration.

use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
};
use tokio::sync::mpsc;

static CHANNEL_RUNTIMES: OnceLock<Mutex<HashMap<&'static str, Arc<dyn ChannelProvider>>>> =
    OnceLock::new();
static ROUTER_BLOCKERS: OnceLock<Mutex<HashMap<&'static str, String>>> = OnceLock::new();
static HELD_ASKS: OnceLock<Mutex<HashMap<&'static str, HeldAsks>>> = OnceLock::new();
static ADMISSION_STATES: OnceLock<Mutex<HashMap<&'static str, (&'static str, String)>>> =
    OnceLock::new();
static IMESSAGE_ADMISSION_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();
static TELEGRAM_ADMISSION_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();
static DISCORD_ADMISSION_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();
static DISCORD_SURFACE_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();
static OPERATOR_PRESENCE_STATE: OnceLock<Mutex<OperatorPresenceState>> = OnceLock::new();
static DESKTOP_ACTIVITY_STATE: OnceLock<Mutex<DesktopActivityState>> = OnceLock::new();
static PRESENCE_EPOCH: AtomicU64 = AtomicU64::new(0);
static LEDGER_SIGNALS: OnceLock<Mutex<HashMap<u64, Arc<LedgerSignals>>>> = OnceLock::new();
static ROUTE_SUBMISSIONS: OnceLock<
    Mutex<HashMap<&'static str, mpsc::UnboundedSender<router::RouterSubmission>>>,
> = OnceLock::new();
const ADMISSION_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const ADMISSION_REPORT_INTERVAL: Duration = Duration::from_secs(60);
const DESKTOP_ACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
const SESSION_RESUME_WINDOW: Duration = Duration::from_secs(5 * 60);

fn channel_token_error(
    channel: &str,
    token: &Result<Option<crate::security::BrokeredSecret>, String>,
) -> Option<String> {
    match token {
        Err(error) => Some(error.clone()),
        Ok(None) => Some(format!(
            "{channel} channel token is missing from the keychain"
        )),
        Ok(Some(_)) => None,
    }
}

#[cfg(test)]
#[test]
fn channel_token_validation_preserves_unavailability() {
    for channel in ["Discord", "Telegram"] {
        let error = "Keychain unavailable: unlock the login keychain".to_string();
        assert_eq!(
            channel_token_error(channel, &Err(error.clone())),
            Some(error)
        );
    }
}

#[derive(Default)]
struct SessionContinuity {
    config: Option<Vec<u8>>,
    downtime_started: Option<Instant>,
    running_since: Option<Instant>,
}

/// How far back a pin failure still describes the bridge. Pinning is attempted
/// once per card, so an unrecovered failure has to age out on its own.
const PIN_FAILURE_WINDOW: i64 = 7 * 24 * 60 * 60;

fn discord_pin_degradation(failure: &state_card::PinFailure) -> String {
    let channel = failure
        .conversation
        .parse::<address::ConversationAddress>()
        .ok()
        .and_then(|address| match address.destination() {
            address::ConversationDestination::Discord { channel_id, .. } => Some(*channel_id),
            _ => None,
        })
        .map_or_else(|| failure.conversation.clone(), |id| id.to_string());
    let detail = failure
        .error
        .strip_prefix("could not pin Discord message: ")
        .unwrap_or(&failure.error);
    let target = &failure.target_uri;
    format!(
        "Cards are not being pinned: {detail} in Discord channel {channel} ({target}). Grant the bot MANAGE_MESSAGES on that channel and its parent category; cards keep updating unpinned meanwhile."
    )
}

fn add_degradation(
    state: &'static str,
    detail: Option<String>,
    degradation: Option<String>,
) -> (&'static str, Option<String>) {
    let Some(degradation) = degradation else {
        return (state, detail);
    };
    match state {
        "bridgeUp" => ("degraded", Some(degradation)),
        "degraded" => (
            "degraded",
            Some(match detail {
                Some(detail) => format!("{detail} {degradation}"),
                None => degradation,
            }),
        ),
        _ => (state, detail),
    }
}

impl SessionContinuity {
    fn boundary<T: Serialize>(&mut self, config: &T, now: Instant) -> router::SessionBoundary {
        let config = serde_json::to_vec(config).expect("channel config serializes");
        let boundary = match (&self.config, self.downtime_started) {
            (Some(previous), Some(started))
                if previous == &config && now.duration_since(started) <= SESSION_RESUME_WINDOW =>
            {
                router::SessionBoundary::Resumed
            }
            _ => router::SessionBoundary::Fresh,
        };
        if self.config.as_ref() != Some(&config) {
            self.config = Some(config);
            self.downtime_started = None;
        }
        self.running_since = Some(now);
        boundary
    }

    fn stopped(&mut self, now: Instant) {
        self.downtime_started.get_or_insert(now);
        self.running_since = None;
    }

    fn observe_running(&mut self, now: Instant) {
        if self
            .running_since
            .is_some_and(|started| now.duration_since(started) > SESSION_RESUME_WINDOW)
        {
            self.downtime_started = None;
        }
    }

    fn disabled(&mut self) {
        *self = Self::default();
    }
}

pub fn wake_discord_surfaces() {
    DISCORD_SURFACE_WAKE
        .get_or_init(tokio::sync::Notify::new)
        .notify_one();
}

// ── Router wakes ──
//
// A router sweeps when something it reads has moved or when something it owes
// falls due, and otherwise sleeps out a slow safety net. These are the
// "something moved" half for the channel ledger: each write a sweep must act on
// bumps an epoch and wakes the routers that read it, and a woken router
// compares epochs to learn which of its steps are dirty.
//
// Two rules make that safe. An announcement is made only after the write has
// committed, so the router it wakes reads the new row rather than consuming the
// wake on the old one. And a router records the epochs it is about to satisfy
// BEFORE it reads, so a write landing mid-sweep leaves the epoch ahead of what
// the router recorded and earns one more sweep.
//
// Everything here is in-process and keyed by the ledger database's handle
// instance, which is what both the writers and the routers hold. A writer in
// another process would reach the routers only through the gate-input frames
// and, failing those, the safety net.

/// One ledger database's announcement state.
#[derive(Default)]
struct LedgerSignals {
    binding: AtomicU64,
    ask_action: AtomicU64,
    /// Outbound work every channel owes, such as cleanup fanned out from one
    /// resolution; a router's outbound epoch is this plus its own channel's.
    outbound_all: AtomicU64,
    outbound: Mutex<HashMap<String, u64>>,
    routers: Mutex<HashMap<&'static str, Arc<tokio::sync::Notify>>>,
}

impl LedgerSignals {
    fn wake_all(&self) {
        for notify in self
            .routers
            .lock()
            .expect("router wake registry poisoned")
            .values()
        {
            notify.notify_one();
        }
    }

    fn wake(&self, provider: &str) {
        if let Some(notify) = self
            .routers
            .lock()
            .expect("router wake registry poisoned")
            .get(provider)
        {
            notify.notify_one();
        }
    }
}

fn ledger_signals(db: &crate::storage::LocalDb) -> Arc<LedgerSignals> {
    LEDGER_SIGNALS
        .get_or_init(Mutex::default)
        .lock()
        .expect("ledger signal registry poisoned")
        .entry(db.instance())
        .or_default()
        .clone()
}

/// A committed write to `channel_conversation_binding` on this ledger.
pub(crate) fn announce_binding_change(db: &crate::storage::LocalDb) {
    let signals = ledger_signals(db);
    signals.binding.fetch_add(1, Ordering::AcqRel);
    signals.wake_all();
}

/// Committed outbound work `channel`'s sweep owes: a pending message or route.
pub(crate) fn announce_outbound(db: &crate::storage::LocalDb, channel: &str) {
    let signals = ledger_signals(db);
    *signals
        .outbound
        .lock()
        .expect("outbound epoch poisoned")
        .entry(channel.to_string())
        .or_default() += 1;
    signals.wake(channel);
}

/// Committed outbound work any channel may owe.
pub(crate) fn announce_outbound_all(db: &crate::storage::LocalDb) {
    let signals = ledger_signals(db);
    signals.outbound_all.fetch_add(1, Ordering::AcqRel);
    signals.wake_all();
}

/// A committed claim on an ask's domain action. `channel_ask_action` is not
/// channel-scoped, so every router on the ledger may be the one to run it.
pub(crate) fn announce_ask_action(db: &crate::storage::LocalDb) {
    let signals = ledger_signals(db);
    signals.ask_action.fetch_add(1, Ordering::AcqRel);
    signals.wake_all();
}

/// Operator presence is process state, so its change reaches every router on
/// every ledger.
fn announce_presence_change() {
    PRESENCE_EPOCH.fetch_add(1, Ordering::AcqRel);
    let all = LEDGER_SIGNALS
        .get_or_init(Mutex::default)
        .lock()
        .expect("ledger signal registry poisoned")
        .values()
        .cloned()
        .collect::<Vec<_>>();
    for signals in all {
        signals.wake_all();
    }
}

/// The announcement epochs one router reads, as of one instant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct WakeEpochs {
    pub(super) presence: u64,
    pub(super) binding: u64,
    pub(super) outbound: u64,
    pub(super) ask_action: u64,
}

/// One router's registration: its own wake, which every announcement it reads
/// notifies, and the epochs that say which announcement it was.
///
/// The wake is the router's own `Notify`, with exactly one waiter, so
/// `notify_one`'s stored permit means an announcement made while the router is
/// mid-sweep is kept for its next wait rather than lost. A single process-wide
/// `Notify` cannot do this for several routers: `notify_one` wakes one of them.
pub(super) struct RouterWake {
    signals: Arc<LedgerSignals>,
    provider: &'static str,
    notify: Arc<tokio::sync::Notify>,
}

impl RouterWake {
    /// Registers `provider`'s router on `db`, replacing any earlier registration.
    pub(super) fn register(db: &crate::storage::LocalDb, provider: &'static str) -> Self {
        let signals = ledger_signals(db);
        let notify = Arc::new(tokio::sync::Notify::new());
        signals
            .routers
            .lock()
            .expect("router wake registry poisoned")
            .insert(provider, notify.clone());
        Self {
            signals,
            provider,
            notify,
        }
    }

    pub(super) fn epochs(&self) -> WakeEpochs {
        let own = self
            .signals
            .outbound
            .lock()
            .expect("outbound epoch poisoned")
            .get(self.provider)
            .copied()
            .unwrap_or_default();
        WakeEpochs {
            presence: PRESENCE_EPOCH.load(Ordering::Acquire),
            binding: self.signals.binding.load(Ordering::Acquire),
            outbound: own.wrapping_add(self.signals.outbound_all.load(Ordering::Acquire)),
            ask_action: self.signals.ask_action.load(Ordering::Acquire),
        }
    }

    pub(super) fn notify(&self) -> Arc<tokio::sync::Notify> {
        self.notify.clone()
    }

    /// Wakes this router alone: its own tasks changed what it owes.
    pub(super) fn signal(&self) {
        self.notify.notify_one();
    }
}

pub async fn ensure_discord_thread_surface(
    orch: &crate::orchestrator::Orchestrator,
    db: &crate::storage::LocalDb,
    project_id: &str,
    thread_name: &str,
) -> Result<(), String> {
    let config = crate::config::settings::load_settings(&orch.config_dir)
        .channels
        .discord;
    if !config.enabled {
        return Ok(());
    }
    let guild_id = config
        .guild_id
        .parse::<u64>()
        .map_err(|_| "Discord guild ID must be an unsigned integer".to_string())?;
    let project = crate::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project not found after thread creation: {project_id}"))?;
    let target =
        cairn_uri::build_thread_uri(&project.key, &cairn_uri::ThreadHome::top(thread_name));
    let now = chrono::Utc::now().timestamp();
    discord_surfaces::ensure_thread_surface(db, guild_id, &project.key, &target, now).await?;
    discord_surfaces::ensure_ambient_surface(db, guild_id, &project.key, now).await?;
    wake_discord_surfaces();
    Ok(())
}

/// The one provider a route submission is for: the destination's provider
/// for a directed sink. An undirected submission is for every provider.
fn route_submission_provider(submission: &crate::routes::ChannelSubmission) -> Option<&str> {
    submission
        .destination
        .as_ref()
        .map(|address| address.provider().id())
}

pub async fn configured_conversations_json(
    orch: &crate::orchestrator::Orchestrator,
) -> serde_json::Value {
    serde_json::to_value(orch.resources().configured_conversations(orch).await)
        .expect("conversation rows serialize")
}

/// The verified desktop operator reading a resource under `cairn://channels`.
/// Callers must already have checked the desktop operator credential: this is
/// the one door that reads the channels tree as the operator.
pub async fn read_as_operator(
    orch: &crate::orchestrator::Orchestrator,
    target: &str,
) -> Result<String, String> {
    orch.resources().operator_read(orch, target).await
}

/// The verified desktop operator writing under `cairn://channels` (the purpose
/// patch). Callers must already have checked the desktop operator credential.
pub async fn write_as_operator(
    orch: &crate::orchestrator::Orchestrator,
    target: &str,
    mode: &str,
    payload: Option<serde_json::Value>,
) -> Result<String, String> {
    let mode: crate::mcp::types::ChangeMode =
        serde_json::from_value(serde_json::Value::String(mode.to_string()))
            .map_err(|_| format!("'{mode}' is not a write mode"))?;
    orch.resources()
        .operator_write(orch, target, mode, payload)
        .await
}

/// The operator's `agent_text` toggle on one binding. Callers must already have
/// established operator authority; see `resources::channels::set_agent_text`.
pub async fn set_conversation_agent_text(
    orch: &crate::orchestrator::Orchestrator,
    conversation: &str,
    target: &str,
    granted: bool,
) -> Result<(), String> {
    crate::resource_support::channels::set_agent_text(&orch.db.local, conversation, target, granted)
        .await
}

async fn supervise_discord(orch: crate::orchestrator::Orchestrator) {
    let mut continuity = SessionContinuity::default();
    loop {
        let config = crate::config::settings::load_settings(&orch.config_dir)
            .channels
            .discord;
        if !config.enabled {
            continuity.disabled();
            clear_admission_state("discord");
            tokio::select! {
                () = DISCORD_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let error = if config.guild_id.trim().is_empty() {
            Some("Discord channel requires a guild ID".to_string())
        } else if config.guild_id.parse::<u64>().is_err() {
            Some("Discord guild ID must be an unsigned integer".to_string())
        } else if config.allow_from.is_empty() {
            Some("Discord channel requires at least one allowed user ID".to_string())
        } else {
            None
        };
        let allowed = config
            .allow_from
            .iter()
            .map(|id| id.parse::<u64>())
            .collect::<Result<Vec<_>, _>>();
        let token = crate::security::broker::web_provider_key(
            "channel/discord",
            "BOT_TOKEN",
            "connect the Discord channel",
        );
        let validation = error
            .or_else(|| {
                allowed
                    .as_ref()
                    .err()
                    .map(|_| "Discord allowlist entries must be numeric user IDs".to_string())
            })
            .or_else(|| channel_token_error("Discord", &token));
        if let Some(error) = validation {
            set_admission_state("discord", Some(("stopped", error)));
            tokio::select! {
                () = DISCORD_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        // The provider builds its client on the shared TLS config; wait for
        // the boot-time root load here rather than inside the constructor.
        cairn_tls::ready().await;
        let provider = discord::DiscordProvider::new(
            token.unwrap().unwrap().expose().to_string(),
            config
                .guild_id
                .parse::<u64>()
                .expect("validated Discord guild ID"),
            allowed.unwrap(),
        );
        runtime_slot()
            .lock()
            .expect("channel runtime lock poisoned")
            .insert("discord", provider.clone());
        clear_admission_state("discord");
        set_router_blocker("discord", None);
        let (mut gateway, gateway_shutdown) = match provider.start().await {
            Ok(gateway) => gateway,
            Err(error) => {
                set_admission_state("discord", Some(("stopped", error)));
                runtime_slot()
                    .lock()
                    .expect("channel runtime lock poisoned")
                    .remove("discord");
                tokio::time::sleep(ADMISSION_RETRY_INTERVAL).await;
                continue;
            }
        };
        let boundary = continuity.boundary(&config, Instant::now());
        let mut tasks = router::spawn(
            orch.clone(),
            provider.clone(),
            "discord",
            config.guild_id.clone(),
            config.route.clone(),
            config.inbound_capabilities,
            boundary,
        );
        let surface_orch = orch.clone();
        let surface_provider: Arc<dyn discord::DiscordApi> = provider.clone();
        let card_provider: Arc<dyn ChannelProvider> = provider.clone();
        tasks.push(cairn_common::task::spawn(async move {
            loop {
                let now = chrono::Utc::now().timestamp();
                for db in surface_orch.db.all_dbs().await {
                    if let Err(error) = discord_surfaces::ensure_ambient_homes(&db, now).await {
                        log::warn!("could not ensure Discord ambient channels: {error}");
                    }
                    let reconciler = discord_surfaces::DiscordSurfaceReconciler::with_binding_db(
                        db.clone(),
                        surface_orch.db.local.clone(),
                        surface_provider.clone(),
                    );
                    if let Err(error) = reconciler.reconcile_due(now).await {
                        log::warn!("Discord surface reconciliation failed: {error}");
                    }
                    let card_sweep = Instant::now();
                    if let Err(error) = state_card::reconcile_discord_cards(
                        &db,
                        &surface_orch.db.local,
                        card_provider.as_ref(),
                        now,
                    )
                    .await
                    {
                        log::warn!("Discord state-card reconciliation failed: {error}");
                    }
                    log::debug!(
                        "Discord state-card sweep took {:?}",
                        card_sweep.elapsed()
                    );
                }
                tokio::select! {
                    () = DISCORD_SURFACE_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                    () = tokio::time::sleep(Duration::from_secs(30)) => {},
                }
            }
        }));
        let mut gateway_finished = false;
        loop {
            tokio::select! {
                result = &mut gateway => {
                    gateway_finished = true;
                    if let Ok(Err(error)) = result {
                        set_admission_state("discord", Some(("stopped", error)));
                    }
                    break;
                }
                () = DISCORD_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => break,
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {
                    continuity.observe_running(Instant::now());
                    let current = crate::config::settings::load_settings(&orch.config_dir).channels.discord;
                    if current != config { break; }
                }
            }
        }
        if !gateway_finished {
            gateway_shutdown.shutdown().await;
            let _ = gateway.await;
        }
        for task in tasks.drain(..) {
            task.abort();
        }
        runtime_slot()
            .lock()
            .expect("channel runtime lock poisoned")
            .remove("discord");
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .remove("discord");
        set_router_blocker("discord", None);
        continuity.stopped(Instant::now());
    }
}

pub fn retry_discord_admission() {
    DISCORD_ADMISSION_WAKE
        .get_or_init(tokio::sync::Notify::new)
        .notify_waiters();
}

pub fn retry_telegram_admission() {
    TELEGRAM_ADMISSION_WAKE
        .get_or_init(tokio::sync::Notify::new)
        .notify_waiters();
}

fn route_submission_slot(
) -> &'static Mutex<HashMap<&'static str, mpsc::UnboundedSender<router::RouterSubmission>>> {
    ROUTE_SUBMISSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Hands an enqueued agent message to its provider's router for immediate
/// delivery. Soft by design: the `pending` row is the durable record, so with no
/// router running (or one that has just stopped) the next sweep delivers it.
pub fn submit_agent_message(provider_id: &str, intent_id: &str) {
    let sender = route_submission_slot()
        .lock()
        .expect("route submission slot poisoned")
        .get(provider_id)
        .cloned();
    let Some(sender) = sender else {
        return;
    };
    if sender
        .send(router::RouterSubmission::AgentMessage {
            intent_id: intent_id.to_string(),
        })
        .is_err()
    {
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .remove(provider_id);
    }
}

/// How the running provider would fit a notification: the characters its
/// renderer would cut from `body` under `context_header` (zero when it arrives
/// whole), and its declared message limit. `None` when the provider is not
/// running.
pub fn provider_notify_fit(
    provider_id: &str,
    context_header: &str,
    body: &str,
) -> Option<(usize, Option<usize>)> {
    let runtime = runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .get(provider_id)
        .cloned()?;
    Some((
        runtime.notify_overflow(context_header, body),
        runtime.capabilities().max_text_len,
    ))
}

/// Hands a channel route to the optional external-channel runtime. Non-channel
/// sinks are independent of channel admission, so absence here is deliberately soft.
pub fn submit_route(
    submission: crate::routes::ChannelSubmission,
) -> Result<(), Box<crate::routes::ChannelSubmission>> {
    let senders = route_submission_slot()
        .lock()
        .expect("route submission slot poisoned")
        .clone();
    if senders.is_empty() {
        return Err(Box::new(submission));
    }

    let directed_provider = route_submission_provider(&submission);
    let mut delivered = false;
    for (provider, sender) in senders {
        if directed_provider.is_some_and(|directed| directed != provider) {
            continue;
        }
        if sender
            .send(router::RouterSubmission::Route(Box::new(
                submission.clone(),
            )))
            .is_ok()
        {
            delivered = true;
            if provider == "discord" {
                wake_discord_surfaces();
            }
        } else {
            route_submission_slot()
                .lock()
                .expect("route submission slot poisoned")
                .remove(provider);
        }
    }
    delivered.then_some(()).ok_or(Box::new(submission))
}

/// Stands in for `provider`'s running router: while it lives, every route
/// submission [`submit_route`] directs at `provider` is held here instead of
/// reaching a transport. Captures of one provider are serialized process-wide,
/// because its submission slot is a global and a second capture would
/// silently take the first one's submissions.
#[cfg(any(test, feature = "test-utils"))]
pub struct RouteSubmissionCapture {
    provider: &'static str,
    receiver: mpsc::UnboundedReceiver<router::RouterSubmission>,
    _serial: tokio::sync::OwnedMutexGuard<()>,
}

#[cfg(any(test, feature = "test-utils"))]
impl RouteSubmissionCapture {
    pub(crate) async fn new(provider: &'static str) -> Self {
        type ProviderCaptureLocks = Mutex<HashMap<&'static str, Arc<tokio::sync::Mutex<()>>>>;
        static SERIAL: OnceLock<ProviderCaptureLocks> = OnceLock::new();
        let lock = SERIAL
            .get_or_init(Mutex::default)
            .lock()
            .expect("capture serial poisoned")
            .entry(provider)
            .or_default()
            .clone();
        let serial = lock.lock_owned().await;
        let (sender, receiver) = mpsc::unbounded_channel();
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .insert(provider, sender);
        Self {
            provider,
            receiver,
            _serial: serial,
        }
    }

    /// Every route submission received so far, in arrival order.
    pub(crate) fn take(&mut self) -> Vec<crate::routes::ChannelSubmission> {
        let mut submissions = Vec::new();
        while let Ok(submission) = self.receiver.try_recv() {
            if let router::RouterSubmission::Route(submission) = submission {
                submissions.push(*submission);
            }
        }
        submissions
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for RouteSubmissionCapture {
    fn drop(&mut self) {
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .remove(self.provider);
    }
}

fn resolve_presence_with_lock(
    state: &mut OperatorPresenceState,
    inferred: OperatorPresence,
    locked: bool,
    now: Instant,
) -> OperatorPresence {
    if locked && state.mode == OperatorPresenceMode::Active {
        state.mode = OperatorPresenceMode::Auto;
    }
    resolve_presence(state, inferred, now)
}

fn select_inferred_presence(
    desktop: Option<OperatorPresence>,
    channel_fallback: OperatorPresence,
) -> OperatorPresence {
    desktop.unwrap_or(channel_fallback)
}

#[derive(Debug, Default)]
struct DesktopActivityState {
    last_sample: Option<DesktopPresenceSample>,
}

/// The clock desktop presence ages on: tokio's, so the router's presence
/// deadline and the ageing it waits for agree, and both honour paused time.
type PresenceClock = tokio::time::Instant;

#[derive(Debug, Clone, Copy)]
struct DesktopPresenceSample {
    sampled_at: PresenceClock,
    idle_seconds: u64,
    locked: bool,
}

fn desktop_activity_state() -> &'static Mutex<DesktopActivityState> {
    DESKTOP_ACTIVITY_STATE.get_or_init(|| Mutex::new(DesktopActivityState::default()))
}

/// Records activity observed by the desktop app. The runner owns the timestamp
/// so callers cannot forge freshness with a client clock.
///
/// The wake is emitted for a CHANGE in inferred presence, not for the report.
/// The desktop beacon reports every five seconds for as long as the app is open,
/// and almost every one of those samples says exactly what the last one said;
/// waking every channel sweep on each of them made the sweep loops' presence arm
/// permanently ready, which doubles the sweep rate at idle and removes the sleep
/// entirely once a sweep runs longer than its own cadence (CAIRN-4208).
pub fn report_desktop_presence(idle_seconds: u64, locked: bool) {
    let now = PresenceClock::now();
    let changed = {
        let mut state = desktop_activity_state()
            .lock()
            .expect("desktop activity state lock poisoned");
        // Both sides are inferred at the same instant, so this compares the
        // sample rather than the ageing of the previous one.
        let before = desktop_inferred_presence(state.last_sample, now);
        state.last_sample = Some(DesktopPresenceSample {
            sampled_at: now,
            idle_seconds,
            locked,
        });
        before != desktop_inferred_presence(state.last_sample, now)
    };
    if changed {
        announce_presence_change();
    }
}

/// Forgets the desktop's last activity sample, which is process state a test
/// that reports one must not leave behind.
#[cfg(test)]
pub(crate) fn clear_desktop_presence() {
    desktop_activity_state()
        .lock()
        .expect("desktop activity state lock poisoned")
        .last_sample = None;
}

/// When resolved presence can next change with no event to announce it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PresenceTransition {
    /// Only an announced event changes it: a pinned mode, a locked screen, or
    /// desktop activity that has already aged to away.
    Announced,
    /// The last desktop sample ages from present to away after this long.
    After(Duration),
    /// Presence comes from the provider's own fallback, which announces
    /// nothing, so a caller that depends on it has to look again.
    Unannounced,
}

/// The time-driven half of presence. [`resolve_presence`] adds nothing to it:
/// a pinned mode holds until it is set again, which announces.
pub(super) fn presence_transition() -> PresenceTransition {
    let mode = presence_state()
        .lock()
        .expect("operator presence state lock poisoned")
        .mode;
    let sample = desktop_activity_state()
        .lock()
        .expect("desktop activity state lock poisoned")
        .last_sample;
    let Some(sample) = sample else {
        return match mode {
            OperatorPresenceMode::Auto => PresenceTransition::Unannounced,
            OperatorPresenceMode::Active | OperatorPresenceMode::Idle => {
                PresenceTransition::Announced
            }
        };
    };
    if mode != OperatorPresenceMode::Auto || sample.locked {
        return PresenceTransition::Announced;
    }
    let effective_idle = Duration::from_secs(sample.idle_seconds)
        .saturating_add(PresenceClock::now().saturating_duration_since(sample.sampled_at));
    match DESKTOP_ACTIVITY_TIMEOUT.checked_sub(effective_idle) {
        Some(remaining) if !remaining.is_zero() => PresenceTransition::After(remaining),
        _ => PresenceTransition::Announced,
    }
}

fn desktop_inferred_presence(
    sample: Option<DesktopPresenceSample>,
    now: PresenceClock,
) -> Option<(OperatorPresence, bool)> {
    sample.map(|sample| {
        let sample_age = now.saturating_duration_since(sample.sampled_at);
        let effective_idle = Duration::from_secs(sample.idle_seconds).saturating_add(sample_age);
        let presence = if !sample.locked && effective_idle < DESKTOP_ACTIVITY_TIMEOUT {
            OperatorPresence::Present
        } else {
            OperatorPresence::Away
        };
        (presence, sample.locked)
    })
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorPresenceStatus {
    pub mode: OperatorPresenceMode,
    pub presence: OperatorPresence,
}

/// Returns the runner's single resolved presence truth without requiring a
/// channel runtime. A missing provider fails closed to away unless the operator
/// has explicitly pinned active, so presence consumers always have a state.
pub async fn operator_presence_status() -> OperatorPresenceStatus {
    let runtime = runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .clone();
    let provider = runtime.get("imessage").or_else(|| runtime.values().next());
    let presence = operator_presence(provider.map(|provider| provider.as_ref())).await;
    let mode = presence_state()
        .lock()
        .expect("operator presence state lock poisoned")
        .mode;
    OperatorPresenceStatus { mode, presence }
}

fn admission_state_slot() -> &'static Mutex<HashMap<&'static str, (&'static str, String)>> {
    ADMISSION_STATES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn set_admission_state(provider: &'static str, state: Option<(&'static str, String)>) {
    let mut states = admission_state_slot()
        .lock()
        .expect("channel admission state lock poisoned");
    match state {
        Some(state) => {
            states.insert(provider, state);
        }
        None => {
            states.remove(provider);
        }
    }
}

fn clear_admission_state(provider: &'static str) {
    set_admission_state(provider, None);
}

pub fn retry_admission() {
    IMESSAGE_ADMISSION_WAKE
        .get_or_init(tokio::sync::Notify::new)
        .notify_waiters();
}

fn router_blocker_slot() -> &'static Mutex<HashMap<&'static str, String>> {
    ROUTER_BLOCKERS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// What one provider withheld from the operator on its last routing pass,
/// because a live agent watcher was already answerable for it (CAIRN-4732).
///
/// Recorded by the routing pass rather than recomputed for a status read: the
/// pass has already asked the answerability predicate, and asking it a second
/// time from the status surface would be a second copy of the one thing this
/// feature keeps in one place.
#[derive(Debug, Clone, Copy, Default)]
struct HeldAsks {
    count: i64,
    /// When the longest-held of them was raised to its holder.
    oldest_held_at: Option<i64>,
}

fn held_asks_slot() -> &'static Mutex<HashMap<&'static str, HeldAsks>> {
    HELD_ASKS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) fn set_held_asks(provider: &'static str, count: i64, oldest_held_at: Option<i64>) {
    held_asks_slot()
        .lock()
        .expect("channel held ask lock poisoned")
        .insert(
            provider,
            HeldAsks {
                count,
                oldest_held_at,
            },
        );
}

pub(super) fn set_router_blocker(provider: &'static str, error: Option<String>) {
    let mut blockers = router_blocker_slot()
        .lock()
        .expect("channel router blocker lock poisoned");
    match error {
        Some(error) => {
            blockers.insert(provider, error);
        }
        None => {
            blockers.remove(provider);
        }
    }
}

async fn supervise_admission<L, C, F, Fut, R, W, WFut>(
    mut load: L,
    mut run: F,
    mut report: R,
    mut wait_to_retry: W,
) where
    L: FnMut() -> Option<C>,
    F: FnMut(C) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
    R: FnMut(String),
    W: FnMut() -> WFut,
    WFut: std::future::Future<Output = ()>,
{
    let mut failures = crate::repeat_report::RepeatReporter::new(ADMISSION_REPORT_INTERVAL);
    loop {
        let Some(config) = load() else {
            return;
        };
        match run(config).await {
            Ok(()) => return,
            Err(error) => {
                if let Some(message) = failures.record(Instant::now(), &error, &error) {
                    report(message);
                }
                wait_to_retry().await;
            }
        }
    }
}

fn runtime_slot() -> &'static Mutex<HashMap<&'static str, Arc<dyn ChannelProvider>>> {
    CHANNEL_RUNTIMES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Whether a send on `provider_id` can reply natively now: the running
/// provider's own answer, or, with none running, whether the provider ever can
/// without a bridge to prove (Discord and Telegram always; iMessage only
/// through its IMCore bridge, which an absent runtime has not shown).
pub fn native_reply(provider_id: &str) -> bool {
    let runtime = runtime_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(provider_id)
        .cloned();
    match runtime {
        Some(runtime) => runtime.capabilities().native_reply,
        None => matches!(provider_id, "discord" | "telegram"),
    }
}

/// Registers `runtime` as `provider`'s running channel until the guard drops.
#[cfg(any(test, feature = "test-utils"))]
pub fn register_test_runtime(
    provider: &'static str,
    runtime: Arc<dyn ChannelProvider>,
) -> impl Drop {
    struct Registered(&'static str);
    impl Drop for Registered {
        fn drop(&mut self) {
            runtime_slot()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(self.0);
        }
    }
    runtime_slot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(provider, runtime);
    Registered(provider)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum OperatorPresenceMode {
    #[default]
    Auto,
    Active,
    Idle,
}

#[derive(Debug)]
struct OperatorPresenceState {
    mode: OperatorPresenceMode,
}

impl Default for OperatorPresenceState {
    fn default() -> Self {
        Self {
            mode: OperatorPresenceMode::Auto,
        }
    }
}

fn presence_state() -> &'static Mutex<OperatorPresenceState> {
    OPERATOR_PRESENCE_STATE.get_or_init(|| Mutex::new(OperatorPresenceState::default()))
}

fn resolve_presence(
    state: &mut OperatorPresenceState,
    inferred: OperatorPresence,
    _now: Instant,
) -> OperatorPresence {
    match state.mode {
        OperatorPresenceMode::Auto => inferred,
        OperatorPresenceMode::Active => OperatorPresence::Present,
        OperatorPresenceMode::Idle => OperatorPresence::Away,
    }
}

pub fn set_operator_presence_mode(mode: OperatorPresenceMode) {
    let mut state = presence_state()
        .lock()
        .expect("operator presence state lock poisoned");
    state.mode = mode;
    drop(state);
    announce_presence_change();
}

pub async fn operator_presence(provider: Option<&dyn ChannelProvider>) -> OperatorPresence {
    let mode = presence_state()
        .lock()
        .expect("operator presence state lock poisoned")
        .mode;
    let desktop_inferred = desktop_inferred_presence(
        desktop_activity_state()
            .lock()
            .expect("desktop activity state lock poisoned")
            .last_sample,
        PresenceClock::now(),
    );
    let channel_fallback = match desktop_inferred {
        Some(_) => OperatorPresence::Away,
        None => match provider {
            Some(provider) => provider.operator_presence().await,
            None if mode == OperatorPresenceMode::Active => OperatorPresence::Present,
            None => OperatorPresence::Away,
        },
    };
    let inferred = select_inferred_presence(
        desktop_inferred.map(|(presence, _)| presence),
        channel_fallback,
    );
    resolve_presence_with_lock(
        &mut presence_state()
            .lock()
            .expect("operator presence state lock poisoned"),
        inferred,
        desktop_inferred.is_some_and(|(_, locked)| locked),
        Instant::now(),
    )
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelRuntimeStatus {
    pub provider: &'static str,
    pub state: &'static str,
    pub detail: Option<String>,
    pub feed_state: &'static str,
    pub watch_started_at: Option<i64>,
    pub last_receipt_at: Option<i64>,
    pub last_receipt_rowid: Option<i64>,
    pub unsolicited_inbound: Vec<ChannelInboundSummary>,
    pub presence_mode: OperatorPresenceMode,
    pub operator_presence: OperatorPresence,
    pub last_send_error: Option<String>,
    pub pending_count: i64,
    pub failed_count: i64,
    /// Asks this provider is deliberately NOT carrying, because a live agent
    /// watcher already holds them (CAIRN-4732). What makes "the channel went
    /// quiet because the parents are handling it" legible as something other
    /// than "the channel is broken".
    pub held_by_agent_count: i64,
    /// How long the longest-held of those has been sat on, in seconds.
    ///
    /// The count alone cannot tell a parent that is busy from one that is
    /// wedged, and liveness-only routing has no answer for the second. This is
    /// the reading an escalation bound would eventually be chosen from, which is
    /// why it ships before any bound does.
    pub oldest_held_ask_age_seconds: Option<i64>,
    /// One entry per ambient conversation of this provider: whether any route
    /// acts on its unaddressed messages. An ambient channel whose messages
    /// nothing consumes is still logged, and this is what says so.
    pub ambient: Vec<AmbientConversationStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AmbientConversationStatus {
    pub project: String,
    pub conversation: String,
    /// The enabled routes whose triggers take this conversation's unaddressed
    /// messages, by id.
    pub consuming_routes: Vec<String>,
    pub detail: Option<String>,
}

/// The fields of a `channel_message` fact that the status row can know without
/// a message: what every unaddressed message in the conversation carries. A
/// clause key names its field directly or as `<field>Prefix`.
const AMBIENT_STATUS_FIELDS: &[&str] = &[
    "fact",
    "presence",
    "project",
    "provider",
    "conversation",
    "bindingKind",
    "addressed",
    "target",
];

/// The enabled routes in `project`'s scope whose triggers take an unaddressed
/// message in this ambient conversation, under either operator presence. A
/// clause's conditions on per-message fields (sender, text, ...) are assumed
/// satisfiable: such a route consumes some of the channel's messages.
pub(crate) async fn ambient_consuming_routes(
    orch: &crate::orchestrator::Orchestrator,
    provider_id: &str,
    conversation: &str,
    project: &str,
) -> Result<Vec<String>, String> {
    let project_id = orch
        .db
        .for_project(project)
        .await
        .query_opt_text(
            "SELECT id FROM projects WHERE lower(key) = ?1",
            (cairn_uri::canonical_project(project),),
        )
        .await
        .map_err(|error| error.to_string())?;
    let source = match project_id {
        Some(id) => Some(
            crate::config::project_source_context::ProjectSourceContext::load_in(
                &orch.db.local,
                &orch.config_dir,
                &id,
            )
            .await?,
        ),
        None => None,
    };
    let routes =
        orch.fact_log
            .index
            .routes(&orch.config_dir, source.as_ref(), orch.services.clock.now())?;
    let fields = std::collections::BTreeMap::from([
        (
            "project".to_string(),
            serde_json::json!(cairn_uri::canonical_project(project)),
        ),
        ("provider".to_string(), serde_json::json!(provider_id)),
        ("conversation".to_string(), serde_json::json!(conversation)),
        (
            "bindingKind".to_string(),
            serde_json::json!(bindings::BindingKind::Ambient.as_str()),
        ),
        ("addressed".to_string(), serde_json::json!(false)),
        (
            "target".to_string(),
            serde_json::json!(cairn_uri::build_project_uri(project)),
        ),
    ]);
    let mut consuming = Vec::new();
    for route in routes.routes_for("channel_message") {
        let knowable: Vec<crate::routes::TriggerClause> = route
            .definition
            .triggers()
            .map(|clause| {
                clause
                    .iter()
                    .filter(|(key, _)| {
                        let field = key.strip_suffix("Prefix").unwrap_or(key);
                        AMBIENT_STATUS_FIELDS.contains(&field)
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            })
            .collect();
        let consumes = [
            crate::routes::Presence::Active,
            crate::routes::Presence::Away,
        ]
        .into_iter()
        .any(|presence| {
            crate::routes::matches(
                &knowable,
                &crate::routes::Fact {
                    source: "channel_message",
                    fields: &fields,
                    presence,
                },
            )
        });
        if consumes {
            consuming.push(route.id.clone());
        }
    }
    Ok(consuming)
}

async fn ambient_status(
    orch: &crate::orchestrator::Orchestrator,
    provider_id: &str,
) -> Vec<AmbientConversationStatus> {
    let conversations = ledger::list_ambient_conversations(&orch.db.local, provider_id)
        .await
        .unwrap_or_default();
    let mut statuses = Vec::with_capacity(conversations.len());
    for (conversation, project) in conversations {
        let (consuming_routes, detail) =
            match ambient_consuming_routes(orch, provider_id, &conversation, &project).await {
                Ok(routes) if routes.is_empty() => (
                    routes,
                    Some(format!(
                        "No route consumes this channel; messages are logged to {}/events but not routed.",
                        cairn_uri::build_project_uri(&project)
                    )),
                ),
                Ok(routes) => (routes, None),
                Err(error) => (
                    Vec::new(),
                    Some(format!("Could not read this project's routes: {error}")),
                ),
            };
        statuses.push(AmbientConversationStatus {
            project,
            conversation,
            consuming_routes,
            detail,
        });
    }
    statuses
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelInboundSummary {
    pub id: String,
    pub sender: String,
    pub text: String,
    pub received_at: i64,
}

fn classify_runtime_health(
    health: Option<ChannelHealth>,
    router_blocker: Option<String>,
) -> (&'static str, Option<String>) {
    match router_blocker {
        Some(error) => (
            "dead",
            Some(format!("blocked: backlog seal failed: {error}")),
        ),
        None => match health {
            Some(ChannelHealth::Ready) => ("bridgeUp", None),
            Some(ChannelHealth::Degraded { reason }) => ("degraded", Some(reason)),
            Some(ChannelHealth::Unavailable { reason }) if reason.contains("offline") => {
                ("executorOffline", Some(reason))
            }
            Some(ChannelHealth::Unavailable { reason }) => ("dead", Some(reason)),
            None => ("dead", Some("channel is not running".into())),
        },
    }
}

/// A provider's outbound side of its status: its current send error and its
/// undelivered counts, both bounded by its latest successful send so a failure
/// it has since sent past reads as history rather than as status.
pub async fn outbound_status(
    db: &crate::storage::LocalDb,
    provider_id: &str,
) -> (Option<String>, ledger::UndeliveredCounts) {
    let last_send_error = ledger::latest_send_error(db, provider_id)
        .await
        .unwrap_or_default();
    let undelivered = ledger::undelivered_counts(db, provider_id)
        .await
        .unwrap_or_default();
    (last_send_error, undelivered)
}

pub async fn runtime_status(
    orch: &crate::orchestrator::Orchestrator,
    provider_id: &'static str,
) -> ChannelRuntimeStatus {
    let runtime = runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .get(provider_id)
        .cloned();
    let health = runtime.as_ref().map(|provider| provider.health());
    let liveness = runtime.as_ref().map(|provider| provider.liveness());
    let operator_presence = operator_presence(
        runtime
            .as_deref()
            .map(|provider| provider as &dyn ChannelProvider),
    )
    .await;
    let presence_mode = presence_state()
        .lock()
        .expect("operator presence state lock poisoned")
        .mode;
    let router_blocker = router_blocker_slot()
        .lock()
        .expect("channel router blocker lock poisoned")
        .get(provider_id)
        .cloned();
    let admission = admission_state_slot()
        .lock()
        .expect("channel admission state lock poisoned")
        .get(provider_id)
        .cloned();
    let (state, detail) = if runtime.is_none() {
        admission
            .map(|(state, detail)| (state, Some(detail)))
            .unwrap_or_else(|| classify_runtime_health(health, router_blocker))
    } else {
        classify_runtime_health(health, router_blocker)
    };
    let pin_degradation = if provider_id == "discord" {
        let since = chrono::Utc::now().timestamp() - PIN_FAILURE_WINDOW;
        state_card::latest_pin_failure(&orch.db.local, provider_id, since)
            .await
            .ok()
            .flatten()
            .map(|failure| discord_pin_degradation(&failure))
    } else {
        None
    };
    let (state, detail) = add_degradation(state, detail, pin_degradation);
    let unsolicited_inbound = ledger::list_inbound(&orch.db.local, provider_id, 50)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|record| ChannelInboundSummary {
            id: record.id,
            sender: record.sender,
            text: record.text,
            received_at: record.received_at,
        })
        .collect();
    let (last_send_error, undelivered) = outbound_status(&orch.db.local, provider_id).await;
    let held = held_asks_slot()
        .lock()
        .expect("channel held ask lock poisoned")
        .get(provider_id)
        .copied()
        .unwrap_or_default();
    let now = chrono::Utc::now().timestamp();
    let ambient = ambient_status(orch, provider_id).await;
    ChannelRuntimeStatus {
        provider: provider_id,
        state,
        detail,
        feed_state: feed_state(liveness, now),
        watch_started_at: liveness.and_then(|value| value.started_at),
        last_receipt_at: liveness.and_then(|value| value.last_receipt_at),
        last_receipt_rowid: liveness.and_then(|value| value.last_receipt_rowid),
        unsolicited_inbound,
        presence_mode,
        operator_presence,
        last_send_error,
        pending_count: undelivered.pending,
        failed_count: undelivered.failed,
        held_by_agent_count: held.count,
        oldest_held_ask_age_seconds: held
            .oldest_held_at
            .map(|raised| now.saturating_sub(raised).max(0)),
        ambient,
    }
}

const TELEGRAM_OWN_ID_GUIDANCE: &str =
    "This is the bot's own ID; use your Telegram user ID — message @userinfobot to get it";

fn telegram_bot_id(token: &str) -> Option<&str> {
    let (prefix, _) = token.trim().split_once(':')?;
    (!prefix.is_empty() && prefix.bytes().all(|byte| byte.is_ascii_digit())).then_some(prefix)
}

pub fn telegram_identity_error(
    chat_id: &str,
    allow_from: &[String],
    token: &str,
) -> Option<String> {
    let bot_id = telegram_bot_id(token)?;
    (chat_id.trim() == bot_id || allow_from.iter().any(|id| id.trim() == bot_id))
        .then(|| TELEGRAM_OWN_ID_GUIDANCE.to_string())
}

pub(crate) fn telegram_identity_error_for_brokered_token(
    chat_id: &str,
    allow_from: &[String],
    token: &crate::security::BrokeredSecret,
) -> Option<String> {
    telegram_identity_error(chat_id, allow_from, token.expose())
}

const RECEIPT_RECENCY_SECONDS: i64 = 5 * 60;

fn feed_state(liveness: Option<ChannelLiveness>, now: i64) -> &'static str {
    let Some(liveness) = liveness else {
        return "stopped";
    };
    if !liveness.active {
        return "stopped";
    }
    match (liveness.started_at, liveness.last_receipt_at) {
        (_, Some(receipt)) if now.saturating_sub(receipt) <= RECEIPT_RECENCY_SECONDS => "receiving",
        (Some(started), None) if now.saturating_sub(started) <= RECEIPT_RECENCY_SECONDS => {
            "connected"
        }
        _ => "silent",
    }
}

pub mod agent_message;
pub mod bindings;
pub mod default_project;
pub mod discord_surfaces;
pub mod imessage;
pub mod imessage_receipts;
pub mod label;
pub mod ledger;
pub mod operator_message;
pub mod router;
pub mod state_card;
pub mod titles;

pub use cairn_channels::{
    address, commands, conversation_capabilities, discord, render_text_floor, telegram, AskOption,
    ChannelCapabilities, ChannelHealth, ChannelLiveness, ChannelProvider, ConversationAddress,
    ConversationAddressError, ConversationCapabilities, ConversationDestination,
    ConversationProvider, InboundEvent, OperatorPresence, OutboundAsk, OutboundInitiator,
    OutboundMessage, PollSelectionChange, PostedCard, ResolvedQuestionMessage, SentIds,
    StateCardMessage,
};

/// Starts the configured external channel service on runner hosts.
pub fn spawn_configured(orch: crate::orchestrator::Orchestrator) {
    crate::routes::spawn_attention_minter(orch.clone());
    crate::routes::feedback::spawn(orch.clone());
    cairn_common::task::spawn(supervise_telegram(orch.clone()));
    cairn_common::task::spawn(supervise_discord(orch.clone()));
    cairn_common::task::spawn(async move {
        loop {
            let config = crate::config::settings::load_settings(&orch.config_dir)
                .channels
                .imessage;
            if config.enabled && !config.to.trim().is_empty() {
                if let Some(name) = config.executor.as_deref() {
                    if !orch.fleet.named_executor_is_connected(name) {
                        set_admission_state(
                            "imessage",
                            Some((
                                "waitingForExecutor",
                                format!("Waiting for executor `{name}` to attach"),
                            )),
                        );
                        tokio::select! {
                            () = orch.fleet.wait_for_named_executor(name) => {},
                            () = IMESSAGE_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                            () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                        }
                        continue;
                    }
                }
                supervise_admission(
                    || {
                        let config = crate::config::settings::load_settings(&orch.config_dir)
                            .channels
                            .imessage;
                        (config.enabled && !config.to.trim().is_empty()).then_some(config)
                    },
                    |config| spawn_imessage(orch.clone(), config),
                    |report| {
                        set_admission_state("imessage", Some(("stopped", report.clone())));
                        log::error!("{report}")
                    },
                    || {
                        let orch = orch.clone();
                        async move {
                            let executor = crate::config::settings::load_settings(&orch.config_dir)
                                .channels
                                .imessage
                                .executor;
                            if let Some(name) = executor.as_deref() {
                                if !orch.fleet.named_executor_is_connected(name) {
                                    tokio::select! {
                                        () = orch.fleet.wait_for_named_executor(name) => {},
                                        () = IMESSAGE_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                                        () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                                    }
                                    return;
                                }
                            }
                            tokio::select! {
                                () = IMESSAGE_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                            }
                        }
                    },
                )
                .await;
                clear_admission_state("imessage");
            } else {
                clear_admission_state("imessage");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    });
}

async fn spawn_imessage(
    orch: crate::orchestrator::Orchestrator,
    config: crate::models::IMessageChannelConfig,
) -> Result<(), String> {
    use cairn_common::executor_protocol::{OwnerDeathPolicy, ResidencyFootprint};

    let Some(name) = config.executor.as_deref() else {
        return Err(
            "iMessage channel requires a named executor so Messages account and TCC identity are explicit; channel remains stopped"
                .into(),
        );
    };
    let executor: Arc<dyn imessage::IMessageExecutor> =
        match crate::fleet::service_placement::acquire_service_lease(
            &orch,
            crate::fleet::service_placement::ServiceIdentity {
                id: "channel-imessage",
                label: "iMessage channel",
            },
            crate::fleet::service_placement::named_executor(name),
            ResidencyFootprint {
                memory_bytes: 64 * 1024 * 1024,
                disk_growth_bytes: 64 * 1024 * 1024,
            },
            OwnerDeathPolicy {
                heartbeat_timeout_ms: 5 * 60 * 1000,
                reclaim_grace_ms: 60 * 1000,
            },
            // Its `imsg` helpers run unconfined (`ResidentLaunch::command`):
            // they need the Messages account and its TCC grants.
            false,
        )
        .await
        {
            Ok(lease) => {
                let lease = Arc::new(lease);
                lease.spawn_renewal();
                Arc::new(imessage::PlacedProcessExecutor::new(lease))
            }
            Err(error) => {
                return Err(format!(
                    "iMessage channel executor `{name}` is unavailable; channel remains stopped: {error}"
                ));
            }
        };
    let provider = Arc::new(imessage::IMessageProvider::new(
        executor.clone(),
        config.allow_from.clone(),
    ));
    set_admission_state("imessage", None);
    set_router_blocker("imessage", None);
    runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .insert("imessage", provider.clone());
    let health_task = provider.spawn_health_monitor();
    let watch_provider = provider.clone();
    let cursor_db = orch.db.local.clone();
    let watch_task = cairn_common::task::spawn(async move {
        loop {
            let since = ledger::get_cursor(&cursor_db, "imessage")
                .await
                .ok()
                .flatten()
                .unwrap_or(0);
            let (cursor_tx, mut cursor_rx) = tokio::sync::mpsc::channel(128);
            let mut watch = watch_provider.spawn_watch(since, cursor_tx);
            let failure = loop {
                tokio::select! {
                    rowid = cursor_rx.recv() => match rowid {
                        Some(rowid) => {
                            if let Err(error) = ledger::advance_cursor(&cursor_db, "imessage", rowid).await {
                                log::warn!("failed to persist iMessage cursor: {error}");
                            }
                        }
                        None => break watch.await,
                    },
                    result = &mut watch => break result,
                }
            };
            while let Ok(rowid) = cursor_rx.try_recv() {
                if let Err(error) = ledger::advance_cursor(&cursor_db, "imessage", rowid).await {
                    log::warn!("failed to persist iMessage cursor: {error}");
                }
            }
            match failure {
                Ok(Ok(())) => log::warn!("iMessage watch ended; restarting from durable cursor"),
                Ok(Err(error)) => {
                    log::warn!("iMessage watch failed; restarting from durable cursor: {error}")
                }
                Err(error) => log::warn!(
                    "iMessage watch task failed; restarting from durable cursor: {error}"
                ),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    let mut tasks = vec![health_task, watch_task];
    tasks.extend(router::spawn(
        orch.clone(),
        provider.clone(),
        "imessage",
        config.to.clone(),
        config.route.clone(),
        config.inbound_capabilities,
        router::SessionBoundary::Fresh,
    ));

    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let current = crate::config::settings::load_settings(&orch.config_dir)
            .channels
            .imessage;
        if current != config {
            for task in tasks {
                task.abort();
            }
            executor.shutdown().await;
            runtime_slot()
                .lock()
                .expect("channel runtime lock poisoned")
                .remove("imessage");
            set_router_blocker("imessage", None);
            return Ok(());
        }
    }
}

async fn supervise_telegram(orch: crate::orchestrator::Orchestrator) {
    let mut continuity = SessionContinuity::default();
    loop {
        let config = crate::config::settings::load_settings(&orch.config_dir)
            .channels
            .telegram;
        if !config.enabled {
            continuity.disabled();
            clear_admission_state("telegram");
            tokio::select! {
                () = TELEGRAM_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let error = if config.chat_id.trim().is_empty() {
            Some("Telegram channel requires a chat ID".to_string())
        } else if config.chat_id.parse::<i64>().is_err() {
            Some("Telegram chat ID must be a signed integer".to_string())
        } else if config.allow_from.is_empty() {
            Some("Telegram channel requires at least one allowed user ID".to_string())
        } else {
            None
        };
        let allowed = config
            .allow_from
            .iter()
            .map(|id| id.parse::<u64>())
            .collect::<Result<Vec<_>, _>>();
        let token = crate::security::broker::web_provider_key(
            "channel/telegram",
            "BOT_TOKEN",
            "connect the Telegram channel",
        );
        let validation = error
            .or_else(|| {
                allowed
                    .as_ref()
                    .err()
                    .map(|_| "Telegram allowlist entries must be numeric user IDs".to_string())
            })
            .or_else(|| channel_token_error("Telegram", &token))
            .or_else(|| {
                telegram_identity_error(
                    &config.chat_id,
                    &config.allow_from,
                    token
                        .as_ref()
                        .expect("validated token lookup")
                        .as_ref()?
                        .expose(),
                )
            });
        if let Some(error) = validation {
            set_admission_state("telegram", Some(("stopped", error)));
            tokio::select! {
                () = TELEGRAM_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let chat_id = config
            .chat_id
            .parse::<i64>()
            .expect("validated Telegram chat ID");
        // The provider builds its client on the shared TLS config; wait for
        // the boot-time root load here rather than inside the constructor.
        cairn_tls::ready().await;
        let provider = telegram::TelegramProvider::new(
            token.unwrap().unwrap().expose().to_string(),
            chat_id,
            allowed.unwrap(),
        );
        runtime_slot()
            .lock()
            .expect("channel runtime lock poisoned")
            .insert("telegram", provider.clone());
        clear_admission_state("telegram");
        set_router_blocker("telegram", None);
        let mut tasks = router::spawn(
            orch.clone(),
            provider.clone(),
            "telegram",
            config.chat_id.clone(),
            config.route.clone(),
            config.inbound_capabilities,
            continuity.boundary(&config, Instant::now()),
        );
        let mut polling = provider.start();
        let mut polling_finished = false;
        loop {
            tokio::select! {
                result = &mut polling => {
                    polling_finished = true;
                    log::warn!("Telegram polling stopped: {result:?}");
                    break;
                }
                () = TELEGRAM_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new).notified() => {
                    break;
                }
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {
                    continuity.observe_running(Instant::now());
                    let current = crate::config::settings::load_settings(&orch.config_dir).channels.telegram;
                    if current != config { break; }
                }
            }
        }
        if !polling_finished {
            polling.abort();
            let _ = polling.await;
        }
        for task in tasks.drain(..) {
            task.abort();
        }
        runtime_slot()
            .lock()
            .expect("channel runtime lock poisoned")
            .remove("telegram");
        route_submission_slot()
            .lock()
            .expect("route submission slot poisoned")
            .remove("telegram");
        set_router_blocker("telegram", None);
        continuity.stopped(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pin_permission_failure_degrades_ready_discord_with_channel_guidance() {
        let detail = discord_pin_degradation(&state_card::PinFailure {
            conversation: "discord:1/42".into(),
            target_uri: "cairn://p/cairn/4704".into(),
            error: "could not pin Discord message: Missing Permissions".into(),
        });
        let (state, detail) = add_degradation("bridgeUp", None, Some(detail));

        assert_eq!(state, "degraded");
        assert_eq!(
            detail.as_deref(),
            Some("Cards are not being pinned: Missing Permissions in Discord channel 42 (cairn://p/cairn/4704). Grant the bot MANAGE_MESSAGES on that channel and its parent category; cards keep updating unpinned meanwhile.")
        );
    }

    #[test]
    fn session_continuity_resumes_only_an_identical_short_interruption() {
        let start = Instant::now();
        let mut continuity = SessionContinuity::default();
        let config = serde_json::json!({"enabled": true, "destination": "one"});

        assert_eq!(
            continuity.boundary(&config, start),
            router::SessionBoundary::Fresh
        );
        continuity.stopped(start + Duration::from_secs(10));
        assert_eq!(
            continuity.boundary(&config, start + Duration::from_secs(20)),
            router::SessionBoundary::Resumed
        );

        continuity.stopped(start + Duration::from_secs(30));
        assert_eq!(
            continuity.boundary(
                &config,
                start + SESSION_RESUME_WINDOW + Duration::from_secs(11)
            ),
            router::SessionBoundary::Fresh
        );
    }

    #[test]
    fn session_continuity_keeps_downtime_across_failed_starts() {
        let start = Instant::now();
        let mut continuity = SessionContinuity::default();
        let config = serde_json::json!({"enabled": true});
        continuity.boundary(&config, start);
        continuity.stopped(start + Duration::from_secs(1));

        assert_eq!(
            continuity.boundary(&config, start + Duration::from_secs(2)),
            router::SessionBoundary::Resumed
        );
        continuity.stopped(start + Duration::from_secs(3));
        assert_eq!(
            continuity.boundary(
                &config,
                start + SESSION_RESUME_WINDOW + Duration::from_secs(2)
            ),
            router::SessionBoundary::Fresh
        );
    }

    #[test]
    fn config_change_and_reenable_start_fresh_sessions() {
        let start = Instant::now();
        let mut continuity = SessionContinuity::default();
        continuity.boundary(&"one", start);
        continuity.stopped(start + Duration::from_secs(1));
        assert_eq!(
            continuity.boundary(&"two", start + Duration::from_secs(2)),
            router::SessionBoundary::Fresh
        );
        continuity.disabled();
        assert_eq!(
            continuity.boundary(&"two", start + Duration::from_secs(3)),
            router::SessionBoundary::Fresh
        );
    }

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn presence_change_is_retained_until_the_router_waits() {
        let db = crate::storage::migrated_test_db("channel-presence-wake-retained.db").await;
        let wake = RouterWake::register(&db, "imessage");
        set_operator_presence_mode(OperatorPresenceMode::Idle);
        tokio::time::timeout(Duration::from_millis(50), wake.notify().notified())
            .await
            .expect("a presence change emitted before the wait must retain a wake permit");
        set_operator_presence_mode(OperatorPresenceMode::Auto);
        wake.notify().notified().await;
    }

    /// A presence change wakes EVERY router. The wake used to be one
    /// process-wide `Notify` signalled with `notify_one`, which three provider
    /// loops all waited on, so a change woke one provider and left the others
    /// to their timers.
    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn a_presence_change_reaches_every_router() {
        let db = crate::storage::migrated_test_db("channel-presence-wake-fanout.db").await;
        let other = crate::storage::migrated_test_db("channel-presence-wake-fanout-2.db").await;
        let routers = [
            RouterWake::register(&db, "imessage"),
            RouterWake::register(&db, "discord"),
            RouterWake::register(&other, "telegram"),
        ];
        let before = routers[0].epochs().presence;
        set_operator_presence_mode(OperatorPresenceMode::Idle);
        for router in &routers {
            tokio::time::timeout(Duration::from_millis(50), router.notify().notified())
                .await
                .unwrap_or_else(|_| panic!("{} was not woken", router.provider));
            assert!(router.epochs().presence > before);
        }
        set_operator_presence_mode(OperatorPresenceMode::Auto);
    }

    /// A ledger announcement wakes only the routers that read it: the outbound
    /// epoch is per channel, and nothing crosses to another ledger. Serialized
    /// with the presence tests because a presence change wakes every router.
    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn ledger_announcements_wake_only_the_routers_that_read_them() {
        let db = crate::storage::migrated_test_db("channel-ledger-wake-scope.db").await;
        let other = crate::storage::migrated_test_db("channel-ledger-wake-scope-2.db").await;
        let imessage = RouterWake::register(&db, "imessage");
        let discord = RouterWake::register(&db, "discord");
        let elsewhere = RouterWake::register(&other, "imessage");
        let woken = |wake: &RouterWake| {
            let notify = wake.notify();
            async move {
                tokio::time::timeout(Duration::from_millis(20), notify.notified())
                    .await
                    .is_ok()
            }
        };

        let before = (imessage.epochs(), discord.epochs());
        announce_outbound(&db, "imessage");
        assert!(woken(&imessage).await);
        assert!(!woken(&discord).await);
        assert!(!woken(&elsewhere).await);
        assert_ne!(imessage.epochs().outbound, before.0.outbound);
        assert_eq!(discord.epochs().outbound, before.1.outbound);

        announce_binding_change(&db);
        assert!(woken(&imessage).await && woken(&discord).await);
        assert!(!woken(&elsewhere).await);
        assert_ne!(discord.epochs().binding, before.1.binding);

        announce_outbound_all(&db);
        assert!(woken(&imessage).await && woken(&discord).await);
        assert_ne!(discord.epochs().outbound, before.1.outbound);
    }

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn presence_status_remains_operable_without_a_channel_runtime() {
        assert!(runtime_slot().lock().unwrap().is_empty());

        set_operator_presence_mode(OperatorPresenceMode::Active);
        let active = operator_presence_status().await;
        assert_eq!(active.mode, OperatorPresenceMode::Active);
        assert_eq!(active.presence, OperatorPresence::Present);

        set_operator_presence_mode(OperatorPresenceMode::Idle);
        let idle = operator_presence_status().await;
        assert_eq!(idle.mode, OperatorPresenceMode::Idle);
        assert_eq!(idle.presence, OperatorPresence::Away);

        set_operator_presence_mode(OperatorPresenceMode::Auto);
    }

    #[test]
    fn desktop_inference_is_independent_of_remote_channel_residency() {
        assert_eq!(
            select_inferred_presence(Some(OperatorPresence::Present), OperatorPresence::Away,),
            OperatorPresence::Present
        );
        assert_eq!(
            select_inferred_presence(Some(OperatorPresence::Away), OperatorPresence::Present),
            OperatorPresence::Away
        );
    }

    #[test]
    fn directed_route_selects_only_its_addressed_provider() {
        use crate::routes::{ChannelSubmission, RouteFact};

        let submission = ChannelSubmission {
            route_id: "route-test".into(),
            scope_key: "workspace".into(),
            project_id: None,
            fact: RouteFact {
                source: "attention".into(),
                identity: "directed".into(),
                fields: Default::default(),
                origin: None,
                summary: None,
                route_provenance: None,
            },
            transforms_json: None,
            created_at: 1,
            binding_ref: "route:route-test:directed".into(),
            text: "notify".into(),
            context: "[Cairn]".into(),
            job_id: None,
            initiated_by: None,
            destination: Some("discord:1/2".parse().unwrap()),
            fact_log_id: None,
        };
        assert_eq!(route_submission_provider(&submission), Some("discord"));
        let providers = ["imessage", "telegram", "discord"];
        assert_eq!(
            providers
                .into_iter()
                .filter(|provider| route_submission_provider(&submission) == Some(*provider))
                .collect::<Vec<_>>(),
            ["discord"]
        );
    }

    #[test]
    fn desktop_activity_expires_after_the_presence_window() {
        let start = PresenceClock::now();
        assert_eq!(desktop_inferred_presence(None, start), None);
        let sample = DesktopPresenceSample {
            sampled_at: start,
            idle_seconds: 0,
            locked: false,
        };
        assert_eq!(
            desktop_inferred_presence(
                Some(sample),
                start + DESKTOP_ACTIVITY_TIMEOUT - Duration::from_millis(1),
            ),
            Some((OperatorPresence::Present, false))
        );
        assert_eq!(
            desktop_inferred_presence(Some(sample), start + DESKTOP_ACTIVITY_TIMEOUT),
            Some((OperatorPresence::Away, false))
        );
    }

    #[test]
    fn manual_presence_remains_pinned_despite_contrary_inference() {
        let start = Instant::now();
        let mut state = OperatorPresenceState {
            mode: OperatorPresenceMode::Idle,
        };

        assert_eq!(
            resolve_presence(&mut state, OperatorPresence::Present, start),
            OperatorPresence::Away
        );
        assert_eq!(
            resolve_presence(
                &mut state,
                OperatorPresence::Present,
                start + Duration::from_secs(3_600)
            ),
            OperatorPresence::Away
        );
        assert_eq!(state.mode, OperatorPresenceMode::Idle);
    }

    #[test]
    fn screen_lock_releases_a_manual_active_pin() {
        let mut state = OperatorPresenceState {
            mode: OperatorPresenceMode::Active,
        };
        assert_eq!(
            resolve_presence_with_lock(&mut state, OperatorPresence::Away, true, Instant::now()),
            OperatorPresence::Away
        );
        assert_eq!(state.mode, OperatorPresenceMode::Auto);
    }

    #[test]
    fn matching_inference_does_not_clear_a_manual_presence() {
        let start = Instant::now();
        let mut state = OperatorPresenceState {
            mode: OperatorPresenceMode::Active,
        };
        assert_eq!(
            resolve_presence(&mut state, OperatorPresence::Present, start),
            OperatorPresence::Present
        );
        assert_eq!(state.mode, OperatorPresenceMode::Active);
    }

    #[tokio::test]
    async fn admission_failures_are_paced_collapsed_and_recover_promptly() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let attempts = Arc::new(AtomicUsize::new(0));
        let reports = Arc::new(Mutex::new(Vec::new()));
        let configs = Arc::new(Mutex::new(["offline", "offline", "attached"].into_iter()));
        supervise_admission(
            {
                let configs = configs.clone();
                move || configs.lock().unwrap().next()
            },
            {
                let attempts = attempts.clone();
                move |config| {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if config == "offline" {
                            Err("executor disconnected".to_string())
                        } else {
                            assert_eq!(attempt, 2);
                            Ok(())
                        }
                    }
                }
            },
            {
                let reports = reports.clone();
                move |report| reports.lock().unwrap().push(report)
            },
            || tokio::time::sleep(Duration::from_millis(10)),
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn executor_attachment_retries_without_waiting_for_timer_fallback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let attempts = Arc::new(AtomicUsize::new(0));
        let attached = Arc::new(tokio::sync::Notify::new());
        let (attempted_tx, mut attempted_rx) = tokio::sync::mpsc::unbounded_channel();
        let task = cairn_common::task::spawn(supervise_admission(
            || Some(()),
            {
                let attempts = attempts.clone();
                move |()| {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    let attempted_tx = attempted_tx.clone();
                    async move {
                        attempted_tx.send(()).unwrap();
                        if attempt == 0 {
                            Err("executor disconnected".to_string())
                        } else {
                            Ok(())
                        }
                    }
                }
            },
            |_| {},
            {
                let attached = attached.clone();
                move || {
                    let attached = attached.clone();
                    async move {
                        tokio::select! {
                            () = attached.notified() => {},
                            () = tokio::time::sleep(Duration::from_secs(30)) => {
                                panic!("timer fallback expired before executor attachment")
                            },
                        }
                    }
                }
            },
        ));
        attempted_rx.recv().await.unwrap();
        attached.notify_waiters();
        tokio::time::timeout(Duration::from_millis(100), task)
            .await
            .expect("attachment should wake admission immediately")
            .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn disabling_channel_stops_retrying_stale_admission_config() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let attempts = Arc::new(AtomicUsize::new(0));
        let configs = Arc::new(Mutex::new([Some("offline"), None].into_iter()));
        supervise_admission(
            {
                let configs = configs.clone();
                move || configs.lock().unwrap().next().flatten()
            },
            {
                let attempts = attempts.clone();
                move |_config| {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    async { Err("executor disconnected".to_string()) }
                }
            },
            |_| {},
            || tokio::time::sleep(Duration::from_millis(1)),
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn not_runnable_transition_clears_waiting_or_stopped_admission_state() {
        for state in ["waitingForExecutor", "stopped"] {
            set_admission_state("imessage", Some((state, "not runnable".into())));
            clear_admission_state("imessage");
            assert!(admission_state_slot().lock().unwrap().is_empty());
        }
    }

    #[test]
    fn backlog_seal_failure_overrides_ready_bridge_health() {
        let (state, detail) = classify_runtime_health(
            Some(ChannelHealth::Ready),
            Some("database unavailable".into()),
        );

        assert_eq!(state, "dead");
        assert_eq!(
            detail.as_deref(),
            Some("blocked: backlog seal failed: database unavailable")
        );
    }

    #[test]
    fn feed_state_never_promotes_bridge_health_to_receipt_health() {
        let now = 1_000;
        assert_eq!(feed_state(None, now), "stopped");
        assert_eq!(
            feed_state(
                Some(ChannelLiveness {
                    active: true,
                    started_at: Some(now - 10),
                    last_receipt_at: None,
                    last_receipt_rowid: None,
                }),
                now,
            ),
            "connected"
        );
        assert_eq!(
            feed_state(
                Some(ChannelLiveness {
                    active: true,
                    started_at: Some(now - 600),
                    last_receipt_at: Some(now - 10),
                    last_receipt_rowid: Some(42),
                }),
                now,
            ),
            "receiving"
        );
        assert_eq!(
            feed_state(
                Some(ChannelLiveness {
                    active: true,
                    started_at: Some(now - 600),
                    last_receipt_at: Some(now - 301),
                    last_receipt_rowid: Some(42),
                }),
                now,
            ),
            "silent"
        );
    }

    #[test]
    fn rejects_the_telegram_bots_own_id_as_a_recipient_or_sender() {
        let token = "123456789:secret";
        assert_eq!(
            telegram_identity_error("123456789", &["42".into()], token).as_deref(),
            Some(TELEGRAM_OWN_ID_GUIDANCE)
        );
        assert_eq!(
            telegram_identity_error("42", &["123456789".into()], token).as_deref(),
            Some(TELEGRAM_OWN_ID_GUIDANCE)
        );
        assert_eq!(telegram_identity_error("42", &["7".into()], token), None);
    }
}
