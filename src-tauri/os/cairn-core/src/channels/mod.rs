use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
};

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
const ADMISSION_REPORT_INTERVAL: Duration = Duration::from_secs(60);
const DESKTOP_ACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);

pub fn wake_discord_surfaces() {
    discord_surface_wake().notify_one();
}

pub fn discord_surface_wake() -> &'static tokio::sync::Notify {
    DISCORD_SURFACE_WAKE.get_or_init(tokio::sync::Notify::new)
}

pub fn discord_admission_wake() -> &'static tokio::sync::Notify {
    DISCORD_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new)
}

pub fn telegram_admission_wake() -> &'static tokio::sync::Notify {
    TELEGRAM_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new)
}

pub fn imessage_admission_wake() -> &'static tokio::sync::Notify {
    IMESSAGE_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new)
}

#[derive(Default)]
struct LedgerSignals {
    binding: AtomicU64,
    ask_action: AtomicU64,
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

fn ledger_signals(db: &cairn_core_base::storage::LocalDb) -> Arc<LedgerSignals> {
    LEDGER_SIGNALS
        .get_or_init(Mutex::default)
        .lock()
        .expect("ledger signal registry poisoned")
        .entry(db.instance())
        .or_default()
        .clone()
}

pub(crate) fn announce_binding_change(db: &cairn_core_base::storage::LocalDb) {
    let signals = ledger_signals(db);
    signals.binding.fetch_add(1, Ordering::AcqRel);
    signals.wake_all();
}

pub(crate) fn announce_outbound(db: &cairn_core_base::storage::LocalDb, channel: &str) {
    let signals = ledger_signals(db);
    *signals
        .outbound
        .lock()
        .expect("outbound epoch poisoned")
        .entry(channel.to_string())
        .or_default() += 1;
    signals.wake(channel);
}

pub fn announce_outbound_all(db: &cairn_core_base::storage::LocalDb) {
    let signals = ledger_signals(db);
    signals.outbound_all.fetch_add(1, Ordering::AcqRel);
    signals.wake_all();
}

pub(crate) fn announce_ask_action(db: &cairn_core_base::storage::LocalDb) {
    let signals = ledger_signals(db);
    signals.ask_action.fetch_add(1, Ordering::AcqRel);
    signals.wake_all();
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WakeEpochs {
    pub presence: u64,
    pub binding: u64,
    pub outbound: u64,
    pub ask_action: u64,
}

// WHY: Each router needs its own stored wake permit so work arriving mid-sweep is not lost.
pub struct RouterWake {
    signals: Arc<LedgerSignals>,
    provider: &'static str,
    notify: Arc<tokio::sync::Notify>,
}

impl RouterWake {
    pub fn register(db: &cairn_core_base::storage::LocalDb, provider: &'static str) -> Self {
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

    pub fn epochs(&self) -> WakeEpochs {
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

    pub fn notify(&self) -> Arc<tokio::sync::Notify> {
        self.notify.clone()
    }

    pub fn signal(&self) {
        self.notify.notify_one();
    }
}

pub fn retry_discord_admission() {
    discord_admission_wake().notify_one();
}

pub fn retry_telegram_admission() {
    telegram_admission_wake().notify_one();
}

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

pub fn report_desktop_presence(idle_seconds: u64, locked: bool) {
    let now = PresenceClock::now();
    let changed = {
        let mut state = desktop_activity_state()
            .lock()
            .expect("desktop activity state lock poisoned");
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

#[cfg(any(test, feature = "test-utils"))]
pub fn clear_desktop_presence() {
    desktop_activity_state()
        .lock()
        .expect("desktop activity state lock poisoned")
        .last_sample = None;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceTransition {
    Announced,
    After(Duration),
    Unannounced,
}

pub fn presence_transition() -> PresenceTransition {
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

pub fn set_admission_state(provider: &'static str, state: Option<(&'static str, String)>) {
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

pub fn clear_admission_state(provider: &'static str) {
    set_admission_state(provider, None);
}

pub fn admission_state(provider: &str) -> Option<(&'static str, String)> {
    admission_state_slot()
        .lock()
        .expect("channel admission state lock poisoned")
        .get(provider)
        .cloned()
}

pub fn retry_admission() {
    imessage_admission_wake().notify_one();
}

fn router_blocker_slot() -> &'static Mutex<HashMap<&'static str, String>> {
    ROUTER_BLOCKERS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[derive(Debug, Clone, Copy, Default)]
pub struct HeldAsks {
    pub count: i64,
    pub oldest_held_at: Option<i64>,
}

fn held_asks_slot() -> &'static Mutex<HashMap<&'static str, HeldAsks>> {
    HELD_ASKS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn held_asks(provider: &str) -> HeldAsks {
    held_asks_slot()
        .lock()
        .expect("channel held ask lock poisoned")
        .get(provider)
        .copied()
        .unwrap_or_default()
}

pub fn set_held_asks(provider: &'static str, count: i64, oldest_held_at: Option<i64>) {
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

pub fn router_blocker(provider: &str) -> Option<String> {
    router_blocker_slot()
        .lock()
        .expect("channel router blocker lock poisoned")
        .get(provider)
        .cloned()
}

pub fn set_router_blocker(provider: &'static str, error: Option<String>) {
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

pub async fn supervise_admission<L, C, F, Fut, R, W, WFut>(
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
    let mut failures =
        cairn_core_base::repeat_report::RepeatReporter::new(ADMISSION_REPORT_INTERVAL);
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

pub fn install_runtime(provider: &'static str, runtime: Arc<dyn ChannelProvider>) {
    runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .insert(provider, runtime);
}

pub fn remove_runtime(provider: &str) {
    runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .remove(provider);
}

pub fn running_runtime(provider: &str) -> Option<Arc<dyn ChannelProvider>> {
    runtime_slot()
        .lock()
        .expect("channel runtime lock poisoned")
        .get(provider)
        .cloned()
}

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

pub fn operator_presence_mode() -> OperatorPresenceMode {
    presence_state()
        .lock()
        .expect("operator presence state lock poisoned")
        .mode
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

pub async fn ambient_consuming_routes(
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

pub mod agent_message;
pub mod bindings;
pub mod default_project;
pub mod discord_intent;
pub mod label;
pub mod ledger;
pub mod operator_message;
pub mod settings;
pub mod submission;
#[cfg(any(test, feature = "test-utils"))]
pub use submission::RouteSubmissionCapture;
pub use submission::{submit_agent_message, submit_route};
pub mod titles;

pub use cairn_channels::{
    address, commands, conversation_capabilities, discord, render_text_floor, telegram, AskOption,
    ChannelCapabilities, ChannelHealth, ChannelLiveness, ChannelProvider, ConversationAddress,
    ConversationAddressError, ConversationCapabilities, ConversationDestination,
    ConversationProvider, InboundEvent, OperatorPresence, OutboundAsk, OutboundInitiator,
    OutboundMessage, PollSelectionChange, PostedCard, ResolvedQuestionMessage, SentIds,
    StateCardMessage,
};

pub async fn ensure_discord_thread_surface(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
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
        .parse()
        .map_err(|_| "Discord guild ID must be an unsigned integer".to_string())?;
    orch.callbacks()
        .ensure_discord_thread_surface(db, guild_id, project_id, thread_name)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn presence_change_is_retained_until_the_router_waits() {
        let db =
            cairn_core_base::storage::migrated_test_db("channel-presence-wake-retained.db").await;
        let wake = RouterWake::register(&db, "imessage");
        set_operator_presence_mode(OperatorPresenceMode::Idle);
        tokio::time::timeout(Duration::from_millis(50), wake.notify().notified())
            .await
            .expect("a presence change emitted before the wait must retain a wake permit");
        set_operator_presence_mode(OperatorPresenceMode::Auto);
        wake.notify().notified().await;
    }

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn a_presence_change_reaches_every_router() {
        let db =
            cairn_core_base::storage::migrated_test_db("channel-presence-wake-fanout.db").await;
        let other =
            cairn_core_base::storage::migrated_test_db("channel-presence-wake-fanout-2.db").await;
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

    #[tokio::test]
    #[serial_test::serial(operator_presence)]
    async fn ledger_announcements_wake_only_the_routers_that_read_them() {
        let db = cairn_core_base::storage::migrated_test_db("channel-ledger-wake-scope.db").await;
        let other =
            cairn_core_base::storage::migrated_test_db("channel-ledger-wake-scope-2.db").await;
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
