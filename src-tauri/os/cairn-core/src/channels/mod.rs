use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

static CHANNEL_RUNTIMES: OnceLock<Mutex<HashMap<&'static str, Arc<dyn ChannelProvider>>>> =
    OnceLock::new();
static ADMISSION_STATES: OnceLock<Mutex<HashMap<&'static str, (&'static str, String)>>> =
    OnceLock::new();
static IMESSAGE_ADMISSION_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();
static TELEGRAM_ADMISSION_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();
static OPERATOR_PRESENCE_STATE: OnceLock<Mutex<OperatorPresenceState>> = OnceLock::new();
static DESKTOP_ACTIVITY_STATE: OnceLock<Mutex<DesktopActivityState>> = OnceLock::new();
const ADMISSION_REPORT_INTERVAL: Duration = Duration::from_secs(60);
const DESKTOP_ACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);

pub fn telegram_admission_wake() -> &'static tokio::sync::Notify {
    TELEGRAM_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new)
}

pub fn imessage_admission_wake() -> &'static tokio::sync::Notify {
    IMESSAGE_ADMISSION_WAKE.get_or_init(tokio::sync::Notify::new)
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
    desktop_activity_state()
        .lock()
        .expect("operator presence state lock poisoned")
        .last_sample = Some(DesktopPresenceSample {
        sampled_at: PresenceClock::now(),
        idle_seconds,
        locked,
    });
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
        None => provider_id == "telegram",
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
pub mod label;
pub mod ledger;
pub mod operator_message;
pub mod settings;
pub mod submission;
pub mod titles;

pub use cairn_channels::{
    address, conversation_capabilities, telegram, ChannelCapabilities, ChannelHealth,
    ChannelLiveness, ChannelProvider, ChannelSendError, ConversationAddress,
    ConversationAddressError, ConversationCapabilities, ConversationDestination,
    ConversationProvider, InboundEvent, OperatorPresence, OutboundMessage, SentIds,
};

#[cfg(test)]
mod tests {
    use super::*;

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
