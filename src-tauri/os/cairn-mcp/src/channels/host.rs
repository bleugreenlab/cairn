use super::{imessage, router};
use cairn_channels::{telegram, ChannelHealth, ChannelLiveness, ChannelProvider, OperatorPresence};
use cairn_core::channels::{
    admission_state, clear_admission_state, held_asks, imessage_admission_wake, install_runtime,
    ledger, operator_presence, operator_presence_mode, remove_runtime, router_blocker,
    running_runtime, set_admission_state, set_router_blocker, submission, supervise_admission,
    telegram_admission_wake, telegram_identity_error, OperatorPresenceMode,
};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

const ADMISSION_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const SESSION_RESUME_WINDOW: Duration = Duration::from_secs(5 * 60);

fn channel_token_error(
    channel: &str,
    token: &Result<Option<cairn_core::security::BrokeredSecret>, String>,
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
    let error = "Keychain unavailable: unlock the login keychain".to_string();
    assert_eq!(
        channel_token_error("Telegram", &Err(error.clone())),
        Some(error)
    );
}

#[derive(Default)]
struct SessionContinuity {
    config: Option<Vec<u8>>,
    downtime_started: Option<Instant>,
    running_since: Option<Instant>,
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

pub async fn configured_conversations_json(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
) -> serde_json::Value {
    serde_json::to_value(orch.resources().configured_conversations(orch).await)
        .expect("conversation rows serialize")
}

// WHY: callers have already verified the desktop operator credential.
pub async fn read_as_operator(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    target: &str,
) -> Result<String, String> {
    orch.resources().operator_read(orch, target).await
}

// WHY: callers have already verified the desktop operator credential.
pub async fn write_as_operator(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    target: &str,
    mode: &str,
    payload: Option<serde_json::Value>,
) -> Result<String, String> {
    let mode: cairn_core::internal::callback::types::ChangeMode =
        serde_json::from_value(serde_json::Value::String(mode.to_string()))
            .map_err(|_| format!("'{mode}' is not a write mode"))?;
    orch.resources()
        .operator_write(orch, target, mode, payload)
        .await
}

// WHY: callers have already established operator authority.
pub async fn set_conversation_agent_text(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    conversation: &str,
    target: &str,
    granted: bool,
) -> Result<(), String> {
    cairn_core::internal::resource_support::channels::set_agent_text(
        &orch.db.local,
        conversation,
        target,
        granted,
    )
    .await
}

pub fn stop_channels_for_teardown() {
    telegram_admission_wake().notify_waiters();
    imessage_admission_wake().notify_waiters();
}

async fn park_if_sealed(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    channel: &'static str,
) {
    if orch.quiesce.is_sealed() {
        set_admission_state(
            channel,
            Some(("stopped", cairn_core::teardown::QUIESCE_REFUSAL.to_string())),
        );
        std::future::pending::<()>().await;
    }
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
    pub held_by_agent_count: i64,
    pub oldest_held_ask_age_seconds: Option<i64>,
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

pub async fn runtime_status(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    provider_id: &'static str,
) -> ChannelRuntimeStatus {
    let runtime = running_runtime(provider_id);
    let health = runtime.as_ref().map(|provider| provider.health());
    let liveness = runtime.as_ref().map(|provider| provider.liveness());
    let operator_presence = operator_presence(
        runtime
            .as_deref()
            .map(|provider| provider as &dyn ChannelProvider),
    )
    .await;
    let presence_mode = operator_presence_mode();
    let router_blocker = router_blocker(provider_id);
    let admission = admission_state(provider_id);
    let (state, detail) = if runtime.is_none() {
        admission
            .map(|(state, detail)| (state, Some(detail)))
            .unwrap_or_else(|| classify_runtime_health(health, router_blocker))
    } else {
        classify_runtime_health(health, router_blocker)
    };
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
    let (last_send_error, undelivered) = ledger::outbound_status(&orch.db.local, provider_id).await;
    let held = held_asks(provider_id);
    let now = chrono::Utc::now().timestamp();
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
    }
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

pub fn spawn_configured(orch: cairn_core::internal::orchestrator::Orchestrator) {
    cairn_core::routes::spawn_attention_minter(orch.clone());
    cairn_core::routes::feedback::spawn(orch.clone());
    cairn_common::task::spawn(supervise_telegram(orch.clone()));
    cairn_common::task::spawn(async move {
        loop {
            park_if_sealed(&orch, "imessage").await;
            let config = cairn_core::config::settings::load_settings(&orch.config_dir)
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
                            () = imessage_admission_wake().notified() => {},
                            () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                        }
                        continue;
                    }
                }
                supervise_admission(
                    || {
                        let config = cairn_core::config::settings::load_settings(&orch.config_dir)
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
                            let executor =
                                cairn_core::config::settings::load_settings(&orch.config_dir)
                                    .channels
                                    .imessage
                                    .executor;
                            if let Some(name) = executor.as_deref() {
                                if !orch.fleet.named_executor_is_connected(name) {
                                    tokio::select! {
                                        () = orch.fleet.wait_for_named_executor(name) => {},
                                        () = imessage_admission_wake().notified() => {},
                                        () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
                                    }
                                    return;
                                }
                            }
                            tokio::select! {
                                () = imessage_admission_wake().notified() => {},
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
    orch: cairn_core::internal::orchestrator::Orchestrator,
    config: cairn_core::models::IMessageChannelConfig,
) -> Result<(), String> {
    use cairn_common::executor_protocol::{OwnerDeathPolicy, ResidencyFootprint};

    let Some(name) = config.executor.as_deref() else {
        return Err(
            "iMessage channel requires a named executor so Messages account and TCC identity are explicit; channel remains stopped"
                .into(),
        );
    };
    let executor: Arc<dyn imessage::IMessageExecutor> =
        match cairn_fleet::service_placement::acquire_service_lease(
            orch.residency_ports().clone(),
            cairn_fleet::service_placement::ServiceIdentity {
                id: "channel-imessage",
                label: "iMessage channel",
            },
            cairn_fleet::service_placement::named_executor(name),
            ResidencyFootprint {
                memory_bytes: 64 * 1024 * 1024,
                disk_growth_bytes: 64 * 1024 * 1024,
            },
            OwnerDeathPolicy {
                heartbeat_timeout_ms: 5 * 60 * 1000,
                reclaim_grace_ms: 60 * 1000,
            },
            // WHY: imsg needs the Messages account and its TCC grants, so its helpers run
            // unconfined.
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
    install_runtime("imessage", provider.clone());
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
        let restart = tokio::select! {
            () = imessage_admission_wake().notified() => true,
            () = tokio::time::sleep(Duration::from_secs(2)) => false,
        };
        let mut current = cairn_core::config::settings::load_settings(&orch.config_dir)
            .channels
            .imessage;
        current.purpose.clone_from(&config.purpose);
        if restart || current != config {
            for task in tasks {
                task.abort();
            }
            executor.shutdown().await;
            remove_runtime("imessage");
            set_router_blocker("imessage", None);
            return Ok(());
        }
    }
}

async fn supervise_telegram(orch: cairn_core::internal::orchestrator::Orchestrator) {
    let mut continuity = SessionContinuity::default();
    loop {
        park_if_sealed(&orch, "telegram").await;
        let config = cairn_core::config::settings::load_settings(&orch.config_dir)
            .channels
            .telegram;
        if !config.enabled {
            continuity.disabled();
            clear_admission_state("telegram");
            tokio::select! {
                () = telegram_admission_wake().notified() => {},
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
        let token = cairn_core::security::broker::web_provider_key(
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
                () = telegram_admission_wake().notified() => {},
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {},
            }
            continue;
        }
        let chat_id = config
            .chat_id
            .parse::<i64>()
            .expect("validated Telegram chat ID");
        // WHY: await the boot-time TLS root load before the provider builds its client.
        cairn_tls::ready().await;
        let provider = telegram::TelegramProvider::new(
            token.unwrap().unwrap().expose().to_string(),
            chat_id,
            allowed.unwrap(),
        );
        install_runtime("telegram", provider.clone());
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
                () = telegram_admission_wake().notified() => {
                    break;
                }
                () = tokio::time::sleep(ADMISSION_RETRY_INTERVAL) => {
                    continuity.observe_running(Instant::now());
                    let mut current = cairn_core::config::settings::load_settings(&orch.config_dir).channels.telegram;
                    current.purpose.clone_from(&config.purpose);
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
        remove_runtime("telegram");
        submission::unregister("telegram");
        set_router_blocker("telegram", None);
        continuity.stopped(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
