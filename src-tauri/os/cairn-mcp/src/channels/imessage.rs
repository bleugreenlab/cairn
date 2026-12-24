use std::io::BufRead;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use cairn_common::executor_protocol::{
    ResidentProcessEventKind, ResidentProcessStatus, ResidentProcessStream,
};
use cairn_core::channels::address::normalize_imessage_handle;
use cairn_core::channels::{
    ChannelCapabilities, ChannelHealth, ChannelProvider, ChannelSendError, InboundEvent,
    OperatorPresence, OutboundMessage, SentIds,
};
use cairn_core_base::services::{ProcessSpawner, SpawnConfig};
use cairn_fleet::service_placement::{ServiceLease, ServicePlacementError};

const HEALTH_INTERVAL: Duration = Duration::from_secs(60);
const PLACED_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
// WHY: imsg 0.13.4 gives IMCore rich sends 150s; killing the CLI does not cancel an accepted bridge request.
const PLACED_BRIDGE_SEND_TIMEOUT: Duration = Duration::from_secs(160);
const PLACED_WATCH_KEY: &str = "imsg-watch";
const PLACED_WATCH_ROLE: &str = "watch";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct TextFormat {
    start: usize,
    length: usize,
    styles: Vec<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RenderedText {
    text: String,
    formats: Vec<TextFormat>,
}

impl RenderedText {
    fn append(&mut self, other: Self) {
        let offset = self.text.encode_utf16().count();
        self.text.push_str(&other.text);
        self.formats
            .extend(other.formats.into_iter().map(|mut format| {
                format.start += offset;
                format
            }));
    }
}

fn render_channel_text(markdown: &str) -> RenderedText {
    let mut rendered = RenderedText {
        text: String::new(),
        formats: Vec::new(),
    };
    let mut open_styles: Vec<(&'static str, usize)> = Vec::new();
    let mut link: Option<String> = None;
    let mut list_ordinals: Vec<Option<u64>> = Vec::new();
    let options = Options::ENABLE_STRIKETHROUGH;

    for event in Parser::new_ext(markdown, options) {
        let position = rendered.text.encode_utf16().count();
        match event {
            Event::Start(Tag::Strong) => open_styles.push(("bold", position)),
            Event::Start(Tag::Emphasis) => open_styles.push(("italic", position)),
            Event::Start(Tag::Strikethrough) => open_styles.push(("strikethrough", position)),
            Event::Start(Tag::Heading { .. }) => open_styles.push(("bold", position)),
            Event::End(TagEnd::Strong) => close_style(&mut rendered, &mut open_styles, "bold"),
            Event::End(TagEnd::Emphasis) => close_style(&mut rendered, &mut open_styles, "italic"),
            Event::End(TagEnd::Strikethrough) => {
                close_style(&mut rendered, &mut open_styles, "strikethrough")
            }
            Event::End(TagEnd::Heading(_)) => {
                close_style(&mut rendered, &mut open_styles, "bold");
                ensure_newlines(&mut rendered.text, 2);
            }
            Event::Start(Tag::Link { dest_url, .. })
            | Event::Start(Tag::Image { dest_url, .. }) => {
                link = Some(dest_url.into_string());
            }
            Event::End(TagEnd::Link) | Event::End(TagEnd::Image) => {
                if let Some(destination) = link.take() {
                    rendered.text.push_str(&destination);
                }
            }
            Event::Start(Tag::List(first_ordinal)) => {
                if !rendered.text.is_empty() {
                    ensure_newlines(&mut rendered.text, 1);
                }
                list_ordinals.push(first_ordinal);
            }
            Event::Start(Tag::Item) => {
                let indent = "  ".repeat(list_ordinals.len().saturating_sub(1));
                rendered.text.push_str(&indent);
                match list_ordinals.last_mut() {
                    Some(Some(ordinal)) => {
                        rendered.text.push_str(&format!("{ordinal}. "));
                        *ordinal += 1;
                    }
                    _ => rendered.text.push_str("- "),
                }
            }
            Event::End(TagEnd::Item) => ensure_newlines(&mut rendered.text, 1),
            Event::End(TagEnd::List(_)) => {
                list_ordinals.pop();
                ensure_newlines(
                    &mut rendered.text,
                    if list_ordinals.is_empty() { 2 } else { 1 },
                );
            }
            Event::End(TagEnd::Paragraph) | Event::End(TagEnd::CodeBlock) => {
                ensure_newlines(&mut rendered.text, 2)
            }
            Event::Text(text) | Event::Code(text) if link.is_none() => {
                rendered.text.push_str(&text)
            }
            Event::SoftBreak | Event::HardBreak => ensure_newlines(&mut rendered.text, 1),
            Event::Rule => rendered.text.push_str("---\n"),
            _ => {}
        }
    }
    rendered.text = rendered.text.trim().to_string();
    rendered
        .formats
        .retain(|format| format.start + format.length <= rendered.text.encode_utf16().count());
    rendered
}

fn close_style(
    rendered: &mut RenderedText,
    open: &mut Vec<(&'static str, usize)>,
    style: &'static str,
) {
    if let Some(index) = open.iter().rposition(|(candidate, _)| *candidate == style) {
        let (_, start) = open.remove(index);
        rendered.formats.push(TextFormat {
            start,
            length: rendered.text.encode_utf16().count() - start,
            styles: vec![style],
        });
    }
}

fn ensure_newlines(text: &mut String, count: usize) {
    let present = text.chars().rev().take_while(|ch| *ch == '\n').count();
    for _ in present..count {
        text.push('\n');
    }
}

fn sender_mismatch_diagnostic(sender: &str, allow_from: &[String]) -> String {
    let sender = if sender.trim().is_empty() {
        "<missing>"
    } else {
        sender
    };
    let configured = if allow_from.is_empty() {
        "<empty>".to_string()
    } else {
        allow_from.join(", ")
    };
    format!(
        "iMessage inbound sender `{sender}` does not match configured operator handle(s) `{configured}`"
    )
}

fn log_sender_mismatch(sender: &str, allow_from: &[String]) {
    log::warn!("{}", sender_mismatch_diagnostic(sender, allow_from));
}

fn nonzero(value: i64) -> Option<i64> {
    (value != 0).then_some(value)
}

const ACTIVE_INPUT_IDLE_SECONDS: u64 = 60;
const OPERATOR_PRESENCE_SCRIPT: &str = r#"
idle=$(/usr/sbin/ioreg -c IOHIDSystem -d 4 | /usr/bin/awk '/HIDIdleTime/ { print int($NF / 1000000000); exit }')
locked=$(/usr/sbin/ioreg -n Root -d 1 | /usr/bin/awk '/"IOConsoleLocked"/ { print ($NF == "Yes") ? 1 : 0; exit }')
[ -n "$idle" ] && [ -n "$locked" ] || exit 1
/usr/bin/printf '%s %s\n' "$idle" "$locked"
"#;

async fn probe_operator_presence_local(
    process: Arc<dyn ProcessSpawner>,
) -> Result<OperatorPresence, String> {
    tokio::task::spawn_blocking(move || {
        let output =
            process.run(SpawnConfig::new("/bin/sh").args(["-c", OPERATOR_PRESENCE_SCRIPT]))?;
        if !output.success {
            return Err(output.stderr);
        }
        parse_operator_presence(&output.stdout)
    })
    .await
    .map_err(|error| format!("operator presence task failed: {error}"))?
}

fn parse_operator_presence(stdout: &str) -> Result<OperatorPresence, String> {
    let mut fields = stdout.split_whitespace();
    let idle_seconds = fields
        .next()
        .ok_or_else(|| "operator presence omitted input idle time".to_string())?
        .parse::<u64>()
        .map_err(|error| format!("invalid input idle time: {error}"))?;
    let locked = match fields.next() {
        Some("0") => false,
        Some("1") => true,
        _ => return Err("operator presence omitted screen lock state".into()),
    };
    Ok(if !locked && idle_seconds < ACTIVE_INPUT_IDLE_SECONDS {
        OperatorPresence::Present
    } else {
        OperatorPresence::Away
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandResult {
    pub stdout: String,
}

// WHY: implementations pass args as argv and yield watch output one JSON line at a time.
#[async_trait]
pub trait IMessageExecutor: Send + Sync {
    fn placement_health(&self) -> Option<ChannelHealth> {
        None
    }

    async fn shutdown(&self) {}

    async fn operator_presence(&self) -> Result<OperatorPresence, String> {
        Ok(OperatorPresence::Away)
    }

    async fn run(&self, args: Vec<String>) -> Result<CommandResult, ChannelSendError>;
    async fn watch(
        &self,
        args: Vec<String>,
        lines: mpsc::Sender<Result<String, String>>,
        started: oneshot::Sender<()>,
    ) -> Result<(), String>;
}

pub struct LocalProcessExecutor {
    process: Arc<dyn ProcessSpawner>,
}

impl LocalProcessExecutor {
    pub fn new(process: Arc<dyn ProcessSpawner>) -> Self {
        Self { process }
    }
}

#[async_trait]
impl IMessageExecutor for LocalProcessExecutor {
    async fn operator_presence(&self) -> Result<OperatorPresence, String> {
        probe_operator_presence_local(self.process.clone()).await
    }
    async fn run(&self, args: Vec<String>) -> Result<CommandResult, ChannelSendError> {
        let process = self.process.clone();
        tokio::task::spawn_blocking(move || {
            let output = process.run(SpawnConfig::new("imsg").args(&args))?;
            if !output.success {
                return Err(command_error(&output.stdout, &output.stderr).into());
            }
            Ok(CommandResult {
                stdout: output.stdout,
            })
        })
        .await
        .map_err(|error| format!("imsg task failed: {error}"))?
    }

    async fn watch(
        &self,
        args: Vec<String>,
        lines: mpsc::Sender<Result<String, String>>,
        started: oneshot::Sender<()>,
    ) -> Result<(), String> {
        let process = self.process.clone();
        tokio::task::spawn_blocking(move || {
            let mut child = process.spawn(SpawnConfig::new("imsg").args(&args))?;
            let stdout = child
                .take_stdout()
                .ok_or_else(|| "imsg watch did not expose stdout".to_string())?;
            let _ = started.send(());
            for line in std::io::BufReader::new(stdout).lines() {
                let line = line.map_err(|error| format!("reading imsg watch: {error}"));
                if lines.blocking_send(line).is_err() {
                    let _ = child.kill();
                    return Ok(());
                }
            }
            match child.try_wait() {
                Ok(Some(status)) if status.success() => Ok(()),
                Ok(Some(status)) => Err(format!("imsg watch exited with {status}")),
                Ok(None) => Err("imsg watch closed stdout before exiting".into()),
                Err(error) => Err(format!("waiting for imsg watch: {error}")),
            }
        })
        .await
        .map_err(|error| format!("imsg watch task failed: {error}"))?
    }
}

fn watch_args(since_rowid: i64) -> Vec<String> {
    vec![
        "watch".into(),
        "--json".into(),
        "--since-rowid".into(),
        since_rowid.to_string(),
    ]
}

fn command_error(stdout: &str, stderr: &str) -> String {
    let payload = serde_json::from_str::<Value>(stdout).ok();
    let detail = payload
        .as_ref()
        .and_then(|value| {
            ["error", "message"]
                .into_iter()
                .filter_map(|key| value.get(key)?.as_str())
                .map(str::trim)
                .find(|detail| !detail.is_empty())
        })
        .or_else(|| Some(stderr.trim()).filter(|detail| !detail.is_empty()))
        .unwrap_or_else(|| stdout.trim());
    if detail.is_empty() {
        "imsg exited unsuccessfully".into()
    } else {
        format!("imsg exited unsuccessfully: {detail}")
    }
}

pub struct PlacedProcessExecutor {
    lease: Arc<ServiceLease>,
}

impl PlacedProcessExecutor {
    pub(crate) fn new(lease: Arc<ServiceLease>) -> Self {
        Self { lease }
    }
}

fn is_send_command(command: &str) -> bool {
    matches!(command, "send" | "send-rich")
}

fn placed_command_error(
    command: &str,
    host: &str,
    error: ServicePlacementError,
) -> ChannelSendError {
    let uncertain = is_send_command(command)
        && matches!(
            error,
            ServicePlacementError::Timeout { .. }
                | ServicePlacementError::EventStreamClosed { .. }
                | ServicePlacementError::Unavailable(_)
                | ServicePlacementError::Unroutable(_)
                | ServicePlacementError::Operation(_)
        );
    let reason = match error {
        ServicePlacementError::Timeout { timeout, .. } => format!(
            "imsg {command} on {host} did not complete within {}s; check Messages.app and its automation or IMCore bridge on that host",
            timeout.as_secs()
        ),
        error => format!("imsg {command} on {host}: {error}"),
    };
    if uncertain {
        ChannelSendError::OutcomeUnknown(reason)
    } else {
        reason.into()
    }
}

fn placed_presence_fallback() -> OperatorPresence {
    OperatorPresence::Away
}

#[async_trait]
impl IMessageExecutor for PlacedProcessExecutor {
    async fn operator_presence(&self) -> Result<OperatorPresence, String> {
        Ok(placed_presence_fallback())
    }

    async fn shutdown(&self) {
        let _ = self.lease.stop_resident(PLACED_WATCH_KEY).await;
        let _ = self.lease.release().await;
    }

    fn placement_health(&self) -> Option<ChannelHealth> {
        use cairn_fleet::service_placement::ServicePlacementHealth;

        match self.lease.health() {
            ServicePlacementHealth::Ready => None,
            ServicePlacementHealth::ExecutorOffline => Some(ChannelHealth::Unavailable {
                reason: format!("executor {} offline", self.lease.executor_name()),
            }),
            ServicePlacementHealth::ResidencyGone => Some(ChannelHealth::Unavailable {
                reason: format!(
                    "its execution environment on {} is gone; the next start places it again",
                    self.lease.executor_name()
                ),
            }),
            ServicePlacementHealth::ProcessDown {
                process_key,
                exit_code,
            } => Some(ChannelHealth::Unavailable {
                reason: format!("service process `{process_key}` exited with status {exit_code:?}"),
            }),
        }
    }

    async fn run(&self, args: Vec<String>) -> Result<CommandResult, ChannelSendError> {
        let command = match args.first().map(String::as_str) {
            Some(command) => command,
            None => return Err("no imsg command specified".into()),
        }
        .to_owned();
        let timeout = if command == "send-rich" {
            PLACED_BRIDGE_SEND_TIMEOUT
        } else {
            PLACED_COMMAND_TIMEOUT
        };
        let output = self
            .lease
            .run_one_shot("imsg", args, timeout)
            .await
            .map_err(|error| placed_command_error(&command, &self.lease.executor_name(), error))?;
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        if output.exit_code != Some(0) {
            let reason = format!(
                "imsg {command} on {}: {}",
                self.lease.executor_name(),
                command_error(&stdout, &stderr)
            );
            return Err(if is_send_command(&command) {
                ChannelSendError::OutcomeUnknown(reason)
            } else {
                reason.into()
            });
        }
        Ok(CommandResult { stdout })
    }

    async fn watch(
        &self,
        args: Vec<String>,
        lines: mpsc::Sender<Result<String, String>>,
        started: oneshot::Sender<()>,
    ) -> Result<(), String> {
        // WHY: a resident watch can outlive a runner restart, so stop it before starting.
        let _ = self.lease.stop_resident(PLACED_WATCH_KEY).await;
        let mut subscription = self
            .lease
            .start_resident(
                PLACED_WATCH_KEY,
                PLACED_WATCH_ROLE,
                &cairn_fleet::service_placement::ResidentLaunch::command("imsg", args),
            )
            .await
            .map_err(|error| error.to_string())?;
        let _ = started.send(());
        let mut stdout = Vec::new();
        while let Some(event) = subscription.recv().await {
            match event.event {
                ResidentProcessEventKind::Output { stream, data, .. } => match stream {
                    ResidentProcessStream::Stdout | ResidentProcessStream::Pty => {
                        stdout.extend(data);
                        while let Some(newline) = stdout.iter().position(|byte| *byte == b'\n') {
                            let mut line = stdout.drain(..=newline).collect::<Vec<_>>();
                            line.pop();
                            if line.last() == Some(&b'\r') {
                                line.pop();
                            }
                            if lines
                                .send(Ok(String::from_utf8_lossy(&line).into_owned()))
                                .await
                                .is_err()
                            {
                                let _ = self.lease.stop_resident(PLACED_WATCH_KEY).await;
                                return Ok(());
                            }
                        }
                    }
                    ResidentProcessStream::Stderr => {
                        log::warn!(
                            "imsg watch on executor `{}`: {}",
                            self.lease.executor_name(),
                            String::from_utf8_lossy(&data).trim_end()
                        );
                    }
                },
                ResidentProcessEventKind::State {
                    status:
                        ResidentProcessStatus::Exited {
                            exit_code,
                            executor_lost,
                            ..
                        },
                } => {
                    if !executor_lost {
                        self.lease.mark_process_down(PLACED_WATCH_KEY, exit_code);
                    }
                    return Err(if executor_lost {
                        format!("executor {} offline", self.lease.executor_name())
                    } else {
                        format!("imsg watch exited with status {exit_code:?}")
                    });
                }
                ResidentProcessEventKind::StorageStopped { evidence } => {
                    return Err(evidence.describe());
                }
                ResidentProcessEventKind::State { .. }
                | ResidentProcessEventKind::OutputEnded { .. } => {}
            }
        }
        Err("imsg watch event stream closed".into())
    }
}

pub struct IMessageProvider {
    executor: Arc<dyn IMessageExecutor>,
    operator_handle: String,
    allow_from: Vec<String>,
    health: Arc<RwLock<ChannelHealth>>,
    send_failures: Mutex<(u32, String)>,
    inbound_rx: Mutex<Option<mpsc::Receiver<InboundEvent>>>,
    inbound_tx: mpsc::Sender<InboundEvent>,
    watch_active: AtomicBool,
    watch_started_at: AtomicI64,
    last_receipt_at: AtomicI64,
    last_receipt_rowid: AtomicI64,
    rich_text_ready: AtomicBool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchLiveness {
    pub active: bool,
    pub started_at: Option<i64>,
    pub last_receipt_at: Option<i64>,
    pub last_receipt_rowid: Option<i64>,
}

impl IMessageProvider {
    pub fn new(
        executor: Arc<dyn IMessageExecutor>,
        operator_handle: String,
        allow_from: Vec<String>,
    ) -> Self {
        let (inbound_tx, inbound_rx) = mpsc::channel(128);
        Self {
            executor,
            operator_handle,
            allow_from,
            health: Arc::new(RwLock::new(ChannelHealth::Unavailable {
                reason: "health check has not completed".into(),
            })),
            send_failures: Mutex::default(),
            inbound_rx: Mutex::new(Some(inbound_rx)),
            inbound_tx,
            watch_active: AtomicBool::new(false),
            watch_started_at: AtomicI64::new(0),
            last_receipt_at: AtomicI64::new(0),
            last_receipt_rowid: AtomicI64::new(0),
            rich_text_ready: AtomicBool::new(false),
        }
    }

    pub fn watch_liveness(&self) -> WatchLiveness {
        WatchLiveness {
            active: self.watch_active.load(Ordering::Acquire),
            started_at: nonzero(self.watch_started_at.load(Ordering::Acquire)),
            last_receipt_at: nonzero(self.last_receipt_at.load(Ordering::Acquire)),
            last_receipt_rowid: nonzero(self.last_receipt_rowid.load(Ordering::Acquire)),
        }
    }

    pub async fn refresh_health(&self) -> ChannelHealth {
        if let Some(health) = self.executor.placement_health() {
            self.rich_text_ready.store(false, Ordering::Release);
            *self.health.write().expect("iMessage health lock poisoned") = health.clone();
            return self.health();
        }
        let health = match self
            .executor
            .run(vec!["status".into(), "--json".into()])
            .await
        {
            Ok(output) => parse_status(&output.stdout),
            Err(error) => ChannelHealth::Unavailable {
                reason: error.to_string(),
            },
        };
        self.rich_text_ready
            .store(matches!(health, ChannelHealth::Ready), Ordering::Release);
        *self.health.write().expect("iMessage health lock poisoned") = health.clone();
        self.health()
    }

    pub fn spawn_health_monitor(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let provider = self.clone();
        cairn_common::task::spawn(async move {
            loop {
                provider.refresh_health().await;
                tokio::time::sleep(HEALTH_INTERVAL).await;
            }
        })
    }

    pub fn spawn_watch(
        self: &Arc<Self>,
        since_rowid: i64,
        cursors: mpsc::Sender<i64>,
    ) -> tokio::task::JoinHandle<Result<(), String>> {
        let provider = self.clone();
        cairn_common::task::spawn(async move {
            struct ActiveWatch<'a>(&'a AtomicBool);
            impl Drop for ActiveWatch<'_> {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _active_watch = ActiveWatch(&provider.watch_active);
            let (line_tx, mut line_rx) = mpsc::channel(128);
            let (started_tx, started_rx) = oneshot::channel();
            let executor = provider.executor.clone();
            let watch = cairn_common::task::spawn(async move {
                executor
                    .watch(watch_args(since_rowid), line_tx, started_tx)
                    .await
            });
            if started_rx.await.is_ok() {
                provider.watch_active.store(true, Ordering::Release);
                provider
                    .watch_started_at
                    .store(chrono::Utc::now().timestamp(), Ordering::Release);
            }
            while let Some(line) = line_rx.recv().await {
                let line = line?;
                let rowid = serde_json::from_str::<Value>(&line)
                    .ok()
                    .and_then(|value| i64_at(&value, &["rowid", "row_id", "id"]));
                provider
                    .last_receipt_at
                    .store(chrono::Utc::now().timestamp(), Ordering::Release);
                if let Some(rowid) = rowid {
                    provider.last_receipt_rowid.store(rowid, Ordering::Release);
                }
                match provider.ingest_watch_line(&line) {
                    Ok(Some((_rowid, event))) => {
                        if provider.inbound_tx.send(event).await.is_err() {
                            return Ok(());
                        }
                    }
                    Ok(None) => {}
                    Err(error) => log::warn!("ignoring malformed imsg watch event: {error}"),
                }
                if let Some(rowid) = rowid {
                    if cursors.send(rowid).await.is_err() {
                        return Ok(());
                    }
                }
            }
            watch
                .await
                .map_err(|error| format!("imsg watch join failed: {error}"))?
        })
    }

    pub fn ingest_watch_line(&self, line: &str) -> Result<Option<(i64, InboundEvent)>, String> {
        let value: Value = serde_json::from_str(line)
            .map_err(|error| format!("invalid imsg watch JSON: {error}"))?;
        if value.get("poll").is_some_and(|poll| !poll.is_null())
            || bool_at(&value, &["is_from_me", "isFromMe"]).unwrap_or(false)
        {
            return Ok(None);
        }
        let sender = string_at(&value, &["sender", "handle", "participant"]).unwrap_or_default();
        if !is_allowlisted(&sender, &self.allow_from) {
            log_sender_mismatch(&sender, &self.allow_from);
            return Ok(None);
        }
        let rowid = i64_at(&value, &["rowid", "row_id", "id"])
            .ok_or_else(|| "watch event missing rowid".to_string())?;

        let text = string_at(&value, &["text", "body"]).unwrap_or_default();
        if text.is_empty() {
            return Ok(None);
        }
        let bound_guid = string_at(
            &value,
            &[
                "thread_originator_guid",
                "threadOriginatorGuid",
                "reply_to_guid",
            ],
        );
        let message_guid = string_at(&value, &["guid"]);
        Ok(Some((
            rowid,
            match bound_guid {
                Some(bound_guid) => InboundEvent::Reply {
                    conversation: format!("imessage:{sender}"),
                    bound_guid,
                    sender,
                    text,
                    message_guid,
                },
                None => InboundEvent::Bare {
                    conversation: format!("imessage:{sender}"),
                    sender,
                    text,
                    message_guid,
                },
            },
        )))
    }

    async fn resolve_chat(&self, conversation: &str) -> Option<Chat> {
        let output = self
            .executor
            .run(vec![
                "chats".into(),
                "--json".into(),
                "--limit".into(),
                "50".into(),
            ])
            .await
            .ok()?;
        find_chat(&output.stdout, conversation)
    }

    async fn send_text(&self, conversation: &str, text: &str) -> Result<SentIds, ChannelSendError> {
        self.run_text_send(
            vec![
                "send".into(),
                "--json".into(),
                "--to".into(),
                conversation.into(),
                "--text".into(),
                text.into(),
            ],
            conversation,
            text,
            None,
        )
        .await
    }

    async fn send_rendered(
        &self,
        conversation: &str,
        rendered: &RenderedText,
        reply_to: Option<&str>,
    ) -> Result<SentIds, ChannelSendError> {
        if self.rich_text_ready.load(Ordering::Acquire) {
            if let Some(chat) = self.resolve_chat(conversation).await {
                let mut args = vec![
                    "send-rich".into(),
                    "--json".into(),
                    "--chat".into(),
                    chat.guid,
                    "--text".into(),
                    rendered.text.clone(),
                ];
                if !rendered.formats.is_empty() {
                    args.extend([
                        "--format".into(),
                        serde_json::to_string(&rendered.formats)
                            .map_err(|error| error.to_string())?,
                    ]);
                }
                if let Some(guid) = reply_to {
                    args.extend(["--reply-to".into(), guid.into()]);
                }
                return self
                    .run_text_send(args, conversation, &rendered.text, reply_to)
                    .await;
            }
        }
        self.send_text(conversation, &rendered.text).await
    }

    async fn run_text_send(
        &self,
        args: Vec<String>,
        conversation: &str,
        rendered: &str,
        reply_to: Option<&str>,
    ) -> Result<SentIds, ChannelSendError> {
        let started_ms = chrono::Utc::now().timestamp_millis();
        match self.executor.run(args).await {
            Ok(output) => {
                if let Some(ids) = parse_sent_ids(&output.stdout) {
                    return Ok(ids);
                }
                if let Some(history) = self.send_history(conversation).await {
                    if let Some(ids) = reconcile_history(&history, rendered) {
                        return Ok(ids);
                    }
                }
                Err(ChannelSendError::OutcomeUnknown(
                    "imsg send completed but its message guid was not found in history".into(),
                ))
            }
            Err(error @ ChannelSendError::OutcomeUnknown(_)) => self
                .send_history(conversation)
                .await
                .and_then(|history| match_recent_send(&history, rendered, reply_to, started_ms))
                .ok_or(error),
            Err(error) => Err(error),
        }
    }

    async fn send_history(&self, conversation: &str) -> Option<String> {
        let chat = self.resolve_chat(conversation).await?;
        self.executor
            .run(vec![
                "history".into(),
                "--json".into(),
                "--chat-id".into(),
                chat.id.to_string(),
                "--limit".into(),
                "20".into(),
            ])
            .await
            .ok()
            .map(|output| output.stdout)
    }
}

#[async_trait]
impl ChannelProvider for IMessageProvider {
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            max_text_len: None,
            native_reply: self.rich_text_ready.load(Ordering::Acquire),
        }
    }

    async fn send(&self, message: &OutboundMessage) -> Result<SentIds, ChannelSendError> {
        let body = render_channel_text(&message.text);
        let context_header = render_channel_text(&message.context_header);
        let mut rendered = if message.context_header.trim().is_empty() {
            body.clone()
        } else {
            context_header.clone()
        };
        if !message.context_header.trim().is_empty() {
            rendered.append(RenderedText {
                text: "\n\n".into(),
                formats: Vec::new(),
            });
            rendered.append(body);
        }
        let history_handle = message
            .conversation
            .strip_prefix("imessage:")
            .unwrap_or(&message.conversation);
        let configured_handle = self.operator_handle.trim();
        let recipient = if !configured_handle.is_empty()
            && normalize_imessage_handle(history_handle)
                == normalize_imessage_handle(configured_handle)
        {
            configured_handle
        } else {
            history_handle
        };
        let result = self
            .send_rendered(recipient, &rendered, message.reply_to.as_deref())
            .await;
        let mut failures = self
            .send_failures
            .lock()
            .expect("iMessage send health lock poisoned");
        match &result {
            Ok(_) => *failures = (0, String::new()),
            Err(error) => *failures = (failures.0.saturating_add(1), error.to_string()),
        }
        result
    }

    fn subscribe(&self) -> mpsc::Receiver<InboundEvent> {
        self.inbound_rx
            .lock()
            .expect("iMessage subscription lock poisoned")
            .take()
            .expect("iMessage provider supports one inbound subscriber")
    }

    fn liveness(&self) -> cairn_core::channels::ChannelLiveness {
        let value = self.watch_liveness();
        cairn_core::channels::ChannelLiveness {
            active: value.active,
            started_at: value.started_at,
            last_receipt_at: value.last_receipt_at,
            last_receipt_rowid: value.last_receipt_rowid,
        }
    }
    fn health(&self) -> ChannelHealth {
        let health = self
            .health
            .read()
            .expect("iMessage health lock poisoned")
            .clone();
        let failures = self
            .send_failures
            .lock()
            .expect("iMessage send health lock poisoned");
        if failures.0 >= 2 && !matches!(health, ChannelHealth::Unavailable { .. }) {
            return ChannelHealth::Degraded {
                reason: format!(
                    "{} consecutive iMessage sends failed: {}",
                    failures.0, failures.1
                ),
            };
        }
        health
    }

    async fn operator_presence(&self) -> OperatorPresence {
        match self.executor.operator_presence().await {
            Ok(presence) => presence,
            Err(error) => {
                log::warn!("could not read operator presence; delivering immediately: {error}");
                OperatorPresence::Away
            }
        }
    }
}

fn bridge_responded(status: &Value) -> bool {
    bool_at(status, &["v2_ready"]).unwrap_or(false)
        || (bool_at(status, &["advanced_features"]).unwrap_or(false)
            && i64_at(status, &["bridge_version"]).is_some_and(|version| version > 0))
}

fn parse_status(stdout: &str) -> ChannelHealth {
    let Ok(value) = serde_json::from_str::<Value>(stdout) else {
        return ChannelHealth::Unavailable {
            reason: "imsg status returned invalid JSON".into(),
        };
    };
    let advanced = bridge_responded(&value);
    let rich_send = value
        .get("rpc_methods")
        .and_then(Value::as_array)
        .is_some_and(|methods| {
            methods
                .iter()
                .any(|method| method.as_str() == Some("send.rich"))
        });
    if advanced && rich_send {
        return ChannelHealth::Ready;
    }
    let version = string_at(&value, &["version"]).unwrap_or_else(|| "unknown version".into());
    let sip = string_at(&value, &["sip"]).unwrap_or_else(|| "unknown".into());
    if !advanced && bool_at(&value, &["advanced_features"]).unwrap_or(false) {
        return ChannelHealth::Degraded {
            reason: format!("imsg {version} (SIP {sip}): the IMCore bridge did not answer its status probe; run `imsg launch` on the Messages host"),
        };
    }
    let mut reason =
        format!("imsg {version} (SIP {sip}): rich text and native replies are unavailable");
    if let Some(message) = string_at(&value, &["message"]) {
        reason.push_str(&format!(" - imsg reports: {message}"));
    }
    ChannelHealth::Degraded { reason }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chat {
    pub guid: String,
    pub id: i64,
}

fn find_chat(stdout: &str, conversation: &str) -> Option<Chat> {
    let wanted = normalize_imessage_handle(conversation);
    stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|chat| {
            if bool_at(chat, &["is_group", "isGroup"]).unwrap_or(false) {
                return false;
            }
            let identified = string_at(chat, &["identifier", "guid"])
                .is_some_and(|handle| normalize_imessage_handle(&handle) == wanted)
                || string_at(chat, &["guid"]).is_some_and(|guid| guid == conversation);
            let sole_participant = chat
                .get("participants")
                .and_then(Value::as_array)
                .is_some_and(|participants| {
                    participants.len() == 1
                        && participants
                            .iter()
                            .filter_map(Value::as_str)
                            .any(|handle| normalize_imessage_handle(handle) == wanted)
                });
            identified || sole_participant
        })
        .and_then(|chat| {
            Some(Chat {
                guid: string_at(&chat, &["guid"])?,
                id: i64_at(&chat, &["id", "chat_id", "rowid"])?,
            })
        })
}

fn parse_sent_ids(stdout: &str) -> Option<SentIds> {
    let value: Value = serde_json::from_str(stdout).ok()?;
    Some(SentIds {
        primary_guid: string_at(&value, &["guid", "message_guid", "messageGuid"])?,
    })
}

fn match_recent_send(
    stdout: &str,
    rendered: &str,
    reply_to: Option<&str>,
    started_ms: i64,
) -> Option<SentIds> {
    let mut matches = stdout.lines().filter_map(|line| {
        let row: Value = serde_json::from_str(line).ok()?;
        let created =
            chrono::DateTime::parse_from_rfc3339(row.get("created_at")?.as_str()?).ok()?;
        if created.timestamp_millis() < started_ms
            || row.get("is_from_me").and_then(Value::as_bool) != Some(true)
            || row.get("text").and_then(Value::as_str) != Some(rendered)
            || row.get("reply_to_guid").and_then(Value::as_str) != reply_to
        {
            return None;
        }
        string_at(&row, &["guid"]).filter(|guid| !guid.is_empty())
    });
    let primary_guid = matches.next()?;
    matches.next().is_none().then_some(SentIds { primary_guid })
}

fn reconcile_history(stdout: &str, rendered: &str) -> Option<SentIds> {
    stdout.lines().rev().find_map(|line| {
        let row: Value = serde_json::from_str(line).ok()?;
        if !bool_at(&row, &["is_from_me", "isFromMe"]).unwrap_or(false) {
            return None;
        }
        let text = string_at(&row, &["text", "body"])?;
        if text.is_empty()
            || !(text == rendered || rendered.ends_with(&text) || text.ends_with(rendered))
        {
            return None;
        }
        Some(SentIds {
            primary_guid: string_at(&row, &["guid", "message_guid", "messageGuid"])?,
        })
    })
}

fn string_at(value: &Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|key| value.get(*key)?.as_str().map(str::to_string))
}
fn bool_at(value: &Value, keys: &[&str]) -> Option<bool> {
    keys.iter().find_map(|key| value.get(*key)?.as_bool())
}
fn i64_at(value: &Value, keys: &[&str]) -> Option<i64> {
    keys.iter().find_map(|key| value.get(*key)?.as_i64())
}

pub fn is_allowlisted(sender: &str, allow_from: &[String]) -> bool {
    let sender = normalize_imessage_handle(sender);
    allow_from
        .iter()
        .any(|allowed| normalize_imessage_handle(allowed) == sender)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    const REAL_STATUS: &str = include_str!("../../tests/fixtures/imsg-status-0.13.4.json");

    const REAL_CHATS: &str = include_str!("../../tests/fixtures/imsg-chats-0.13.4.jsonl");
    const REAL_HISTORY: &str = include_str!("../../tests/fixtures/imsg-history-0.13.4.jsonl");
    const REAL_POLL_VOTE: &str =
        include_str!("../../tests/fixtures/imsg-watch-poll-vote-0.13.4.jsonl");

    fn status_with(mutate: impl FnOnce(&mut serde_json::Map<String, Value>)) -> String {
        let mut value: Value = serde_json::from_str(REAL_STATUS).expect("fixture is valid JSON");
        mutate(value.as_object_mut().expect("fixture is a JSON object"));
        value.to_string()
    }

    struct FakeExecutor {
        results: Mutex<VecDeque<Result<CommandResult, ChannelSendError>>>,
        calls: Mutex<Vec<Vec<String>>>,
        watch_lines: Vec<String>,
    }

    impl FakeExecutor {
        fn new(outputs: impl IntoIterator<Item = impl Into<String>>) -> Self {
            Self {
                results: Mutex::new(
                    outputs
                        .into_iter()
                        .map(|stdout| {
                            Ok(CommandResult {
                                stdout: stdout.into(),
                            })
                        })
                        .collect(),
                ),
                calls: Mutex::new(Vec::new()),
                watch_lines: Vec::new(),
            }
        }
    }

    #[async_trait]
    impl IMessageExecutor for FakeExecutor {
        async fn run(&self, args: Vec<String>) -> Result<CommandResult, ChannelSendError> {
            self.calls.lock().unwrap().push(args);
            self.results
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected command")
        }
        async fn watch(
            &self,
            args: Vec<String>,
            lines: mpsc::Sender<Result<String, String>>,
            started: oneshot::Sender<()>,
        ) -> Result<(), String> {
            self.calls.lock().unwrap().push(args);
            let _ = started.send(());
            for line in &self.watch_lines {
                lines.send(Ok(line.clone())).await.unwrap();
            }
            Ok(())
        }
    }

    struct FailingWatchExecutor;

    #[async_trait]
    impl IMessageExecutor for FailingWatchExecutor {
        async fn run(&self, _args: Vec<String>) -> Result<CommandResult, ChannelSendError> {
            unreachable!("failing watch test does not run commands")
        }

        async fn watch(
            &self,
            _args: Vec<String>,
            _lines: mpsc::Sender<Result<String, String>>,
            _started: oneshot::Sender<()>,
        ) -> Result<(), String> {
            Err("watch did not start".into())
        }
    }

    #[tokio::test]
    async fn failed_watch_retries_never_claim_an_active_connection() {
        let provider = Arc::new(test_provider(Arc::new(FailingWatchExecutor), vec![]));

        for _ in 0..2 {
            let (cursor_tx, _cursor_rx) = mpsc::channel(1);
            assert_eq!(
                provider.spawn_watch(41, cursor_tx).await.unwrap(),
                Err("watch did not start".into())
            );
            let liveness = provider.watch_liveness();
            assert!(!liveness.active);
            assert_eq!(liveness.started_at, None);
        }
    }

    #[test]
    fn presence_requires_recent_input_and_an_unlocked_screen() {
        assert_eq!(
            parse_operator_presence("0 0").unwrap(),
            OperatorPresence::Present
        );
        assert_eq!(
            parse_operator_presence("59 0").unwrap(),
            OperatorPresence::Present
        );
        assert_eq!(
            parse_operator_presence("60 0").unwrap(),
            OperatorPresence::Away
        );
        assert_eq!(
            parse_operator_presence("0 1").unwrap(),
            OperatorPresence::Away
        );
    }

    #[test]
    fn incomplete_presence_output_fails_closed_to_immediate_delivery() {
        assert!(parse_operator_presence("").is_err());
        assert!(parse_operator_presence("0").is_err());
        assert!(parse_operator_presence("0 maybe").is_err());
    }

    #[test]
    fn channel_text_removes_markdown_without_losing_deep_links() {
        let markdown = "# **cairn-3550** stream update\n\nUse `render_channel_text`:\n* first item\n* [Open in Cairn](cairn://p/cairn/3550)\n\n_Ready_.";
        assert_eq!(
            render_channel_text(markdown).text,
            "cairn-3550 stream update\n\nUse render_channel_text:\n\n- first item\n- cairn://p/cairn/3550\n\nReady."
        );
    }

    #[test]
    fn channel_text_keeps_ordered_list_numbering_and_nests_under_a_bullet_list() {
        assert_eq!(
            render_channel_text("Next steps\n\n1. Build\n2. Verify").text,
            "Next steps\n\n1. Build\n2. Verify"
        );
        assert_eq!(
            render_channel_text("- outer\n  1. first\n  2. second\n- after").text,
            "- outer\n  1. first\n  2. second\n- after"
        );
    }

    #[test]
    fn channel_text_preserves_fenced_code_and_literal_underscores() {
        assert_eq!(
            render_channel_text("```rust\nlet raw_value = **literal**;\n```\nfoo_bar_baz").text,
            "let raw_value = **literal**;\n\nfoo_bar_baz"
        );
    }

    #[test]
    fn channel_text_structurally_renders_nested_emphasis() {
        let rendered = render_channel_text("**bold and *italic***");
        assert_eq!(rendered.text, "bold and italic");
        assert_eq!(rendered.formats.len(), 2);
        assert!(rendered
            .formats
            .iter()
            .any(|format| format.styles == ["bold"]));
        assert!(rendered
            .formats
            .iter()
            .any(|format| format.styles == ["italic"]));
    }

    fn test_provider(
        executor: Arc<dyn IMessageExecutor>,
        allow_from: Vec<String>,
    ) -> IMessageProvider {
        IMessageProvider::new(executor, "+15551234567".into(), allow_from)
    }

    fn message() -> OutboundMessage {
        OutboundMessage {
            conversation: "imessage:5551234567".into(),
            text: "An intentional message".into(),
            context_header: "[cairn-3373 · builder]".into(),
            reply_to: None,
        }
    }

    #[tokio::test]
    async fn watch_starts_at_durable_cursor_and_reports_progress() {
        let fake = Arc::new(FakeExecutor {
            results: Mutex::new(VecDeque::new()),
            calls: Mutex::new(Vec::new()),
            watch_lines: vec![r#"{"rowid":42,"sender":"+14155550123","text":"hello"}"#.into()],
        });
        let provider = Arc::new(test_provider(fake.clone(), vec!["+14155550123".into()]));
        let (cursor_tx, mut cursor_rx) = mpsc::channel(1);

        provider.spawn_watch(41, cursor_tx).await.unwrap().unwrap();

        assert_eq!(cursor_rx.recv().await, Some(42));
        assert_eq!(fake.calls.lock().unwrap()[0], watch_args(41));
        let liveness = provider.watch_liveness();
        assert!(liveness.started_at.is_some());
        assert!(liveness.last_receipt_at.is_some());
        assert_eq!(liveness.last_receipt_rowid, Some(42));
    }

    #[tokio::test]
    async fn degraded_health_sends_text_and_reconciles_guid_from_history() {
        let bridgeless = status_with(|status| {
            status.insert("advanced_features".into(), Value::Bool(false));
            status.insert("v2_ready".into(), Value::Bool(false));
            status.insert("sip".into(), Value::String("enabled".into()));
        });
        let fake = Arc::new(FakeExecutor::new([
            bridgeless,
            "{}".into(),
            REAL_CHATS.into(),
            REAL_HISTORY.into(),
        ]));
        let provider = test_provider(fake.clone(), vec!["+15551234567".into()]);
        assert!(matches!(
            provider.refresh_health().await,
            ChannelHealth::Degraded { .. }
        ));
        assert_eq!(
            provider.send(&message()).await.unwrap().primary_guid,
            "63E47F81-B45E-49A5-B241-E94926FAEDEC"
        );
        let calls = fake.calls.lock().unwrap();
        assert_eq!(&calls[1][..4], &["send", "--json", "--to", "+15551234567"]);
        assert_eq!(calls[2][0], "chats");
        assert_eq!(&calls[3][..4], &["history", "--json", "--chat-id", "2"]);
    }

    #[tokio::test]
    async fn degraded_bridge_sends_clean_markdown_floor() {
        let bridgeless = status_with(|status| {
            status.insert("advanced_features".into(), Value::Bool(false));
            status.insert("v2_ready".into(), Value::Bool(false));
            if let Some(Value::Array(methods)) = status.get_mut("rpc_methods") {
                methods.retain(|method| method.as_str() != Some("send.rich"));
            }
        });
        let fake = Arc::new(FakeExecutor::new([
            bridgeless,
            r#"{"guid":"plain-guid"}"#.to_string(),
        ]));
        let provider = test_provider(fake.clone(), vec![]);
        provider.refresh_health().await;
        let mut message = message();
        message.context_header.clear();
        message.text = "**Bold** and `inline_code`\n- [Open](cairn://p/cairn/3550)".into();

        provider.send(&message).await.unwrap();

        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls[1][0], "send");
        assert!(calls[1]
            .windows(2)
            .any(|pair| { pair == ["--text", "Bold and inline_code\n\n- cairn://p/cairn/3550"] }));
    }

    #[tokio::test]
    async fn bridge_health_does_not_clear_failed_sends() {
        let fake = Arc::new(FakeExecutor::new([
            REAL_STATUS,
            REAL_CHATS,
            REAL_CHATS,
            "",
            REAL_CHATS,
            REAL_CHATS,
            "",
            REAL_STATUS,
            REAL_CHATS,
            r#"{"guid":"recovered"}"#,
        ]));
        let timeout = placed_command_error(
            "send",
            "messages-host",
            ServicePlacementError::Timeout {
                process_key: "service-one-shot".into(),
                timeout: PLACED_COMMAND_TIMEOUT,
            },
        );
        assert!(timeout
            .to_string()
            .contains("imsg send on messages-host did not complete within 30s"));
        assert!(timeout.to_string().contains("check Messages.app"));
        {
            let mut results = fake.results.lock().unwrap();
            results.insert(2, Err(timeout.clone()));
            results.insert(6, Err(timeout.clone()));
        }
        let provider = test_provider(fake, vec![]);
        assert!(matches!(
            provider.refresh_health().await,
            ChannelHealth::Ready
        ));
        let mut message = message();
        message.context_header.clear();
        message.text = "plain text".into();
        assert_eq!(provider.send(&message).await.unwrap_err(), timeout);
        assert_eq!(provider.send(&message).await.unwrap_err(), timeout);
        let ChannelHealth::Degraded { reason } = provider.refresh_health().await else {
            panic!("a successful status probe must not hide failed sends");
        };
        assert!(reason.contains("2 consecutive iMessage sends failed"));
        assert!(reason.contains(&timeout.to_string()));
        assert_eq!(
            provider.send(&message).await.unwrap().primary_guid,
            "recovered"
        );
        assert!(matches!(provider.health(), ChannelHealth::Ready));
    }

    #[tokio::test]
    async fn a_timed_out_text_found_in_history_is_not_sent_again() {
        let history = serde_json::json!({
            "created_at": (chrono::Utc::now() + chrono::Duration::seconds(2)).to_rfc3339(),
            "is_from_me": true,
            "text": "plain text",
            "guid": "late-delivery"
        })
        .to_string();
        let fake = Arc::new(FakeExecutor::new([REAL_CHATS, history.as_str()]));
        fake.results
            .lock()
            .unwrap()
            .push_front(Err(ChannelSendError::OutcomeUnknown(
                "imsg send timed out".into(),
            )));
        let provider = test_provider(fake.clone(), vec![]);
        let mut message = message();
        message.context_header.clear();
        message.text = "plain text".into();
        assert_eq!(
            provider.send(&message).await.unwrap().primary_guid,
            "late-delivery"
        );
        let calls = fake.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|args| args[0].as_str())
                .collect::<Vec<_>>(),
            ["send", "chats", "history"]
        );
    }

    #[tokio::test]
    async fn queued_reply_sends_plain_when_the_bridge_stops_responding() {
        let unanswered = status_with(|status| {
            status.insert("v2_ready".into(), Value::Bool(false));
            status.insert("bridge_version".into(), Value::from(0));
        });
        let fake = Arc::new(FakeExecutor::new([
            REAL_STATUS,
            unanswered.as_str(),
            r#"{"guid":"plain-guid"}"#,
        ]));
        let provider = test_provider(fake.clone(), vec![]);
        provider.refresh_health().await;
        assert!(provider.capabilities().native_reply);
        let mut message = message();
        message.reply_to = Some("ORIGINAL-GUID".into());
        provider.refresh_health().await;
        assert!(!provider.capabilities().native_reply);
        assert_eq!(
            provider.send(&message).await.unwrap().primary_guid,
            "plain-guid"
        );
        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[2][0], "send");
    }

    #[tokio::test]
    async fn plain_text_uses_the_bridge_for_an_existing_chat() {
        let fake = Arc::new(FakeExecutor::new([
            REAL_STATUS,
            REAL_CHATS,
            r#"{"guid":"plain-guid"}"#,
        ]));
        let provider = test_provider(fake.clone(), vec![]);
        assert_eq!(provider.refresh_health().await, ChannelHealth::Ready);
        let mut message = message();
        message.context_header.clear();
        message.text = "plain text".into();

        assert_eq!(
            provider.send(&message).await.unwrap().primary_guid,
            "plain-guid"
        );

        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[1], ["chats", "--json", "--limit", "50"]);
        assert_eq!(
            calls[2],
            [
                "send-rich",
                "--json",
                "--chat",
                "any;-;+15551234567",
                "--text",
                "plain text",
            ]
        );
    }

    #[tokio::test]
    async fn plain_text_falls_back_without_a_ready_bridge_or_existing_chat() {
        for ready in [false, true] {
            let mut outputs = vec![r#"{"guid":"plain-guid"}"#];
            if ready {
                outputs.splice(..0, [REAL_STATUS, ""]);
            }
            let fake = Arc::new(FakeExecutor::new(outputs));
            let provider = test_provider(fake.clone(), vec![]);
            if ready {
                assert_eq!(provider.refresh_health().await, ChannelHealth::Ready);
            }
            let mut message = message();
            message.context_header.clear();
            message.text = "plain text".into();

            assert_eq!(
                provider.send(&message).await.unwrap().primary_guid,
                "plain-guid"
            );

            let calls = fake.calls.lock().unwrap();
            if ready {
                assert_eq!(calls.len(), 3);
                assert_eq!(calls[1], ["chats", "--json", "--limit", "50"]);
            } else {
                assert_eq!(calls.len(), 1);
            }
            assert_eq!(
                calls.last().unwrap().as_slice(),
                [
                    "send",
                    "--json",
                    "--to",
                    "+15551234567",
                    "--text",
                    "plain text"
                ]
            );
        }
    }

    #[test]
    fn command_error_prefers_structured_stdout_then_stderr_then_plain_stdout() {
        for (stdout, stderr, expected) in [
            (
                r#"{"error":"bridge unavailable","success":false}"#,
                "",
                "imsg exited unsuccessfully: bridge unavailable",
            ),
            (
                r#"{"error":" ","message":"bridge not ready"}"#,
                "generic stderr",
                "imsg exited unsuccessfully: bridge not ready",
            ),
            (
                "  plain failure\n",
                "",
                "imsg exited unsuccessfully: plain failure",
            ),
            (
                "generic stdout",
                "  stderr failure\n",
                "imsg exited unsuccessfully: stderr failure",
            ),
            (" ", "\n", "imsg exited unsuccessfully"),
        ] {
            assert_eq!(command_error(stdout, stderr), expected);
        }
    }

    #[tokio::test]
    async fn a_reply_rides_send_rich_with_its_original_guid() {
        let fake = Arc::new(FakeExecutor::new([
            status_with(|_| {}).as_str(),
            REAL_CHATS,
            r#"{"guid":"reply-guid"}"#,
        ]));
        let provider = test_provider(fake.clone(), vec![]);
        assert!(!provider.capabilities().native_reply);
        provider.refresh_health().await;
        assert!(provider.capabilities().native_reply);
        let mut message = message();
        message.context_header.clear();
        message.text = "plain text".into();
        message.reply_to = Some("ORIGINAL-GUID".into());

        provider.send(&message).await.unwrap();

        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls[2][0], "send-rich");
        assert!(calls[2]
            .windows(2)
            .any(|pair| pair == ["--reply-to", "ORIGINAL-GUID"]));
        assert!(!calls[2].iter().any(|arg| arg == "--format"));
    }

    #[tokio::test]
    async fn an_inbound_message_carries_its_own_guid() {
        let provider = test_provider(
            Arc::new(FakeExecutor::new(Vec::<String>::new())),
            vec!["+15551234567".into()],
        );
        let (_, event) = provider
            .ingest_watch_line(
                r#"{"rowid":7,"guid":"IN-GUID","sender":"+15551234567","text":"hello"}"#,
            )
            .unwrap()
            .unwrap();
        assert!(
            matches!(&event, InboundEvent::Bare { message_guid: Some(guid), .. } if guid == "IN-GUID"),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn rich_send_does_not_depend_on_poll_support() {
        let rich_without_polls = status_with(|status| {
            if let Some(Value::Object(selectors)) = status.get_mut("selectors") {
                selectors.insert("pollPayloadMessage".into(), Value::Bool(false));
            }
            if let Some(Value::Array(methods)) = status.get_mut("rpc_methods") {
                methods.retain(|method| {
                    !matches!(method.as_str(), Some("poll.send" | "messages.poll.send"))
                });
            }
        });
        let fake = Arc::new(FakeExecutor::new([
            rich_without_polls.as_str(),
            REAL_CHATS,
            r#"{"guid":"rich-guid"}"#,
        ]));
        let provider = test_provider(fake.clone(), vec![]);
        assert_eq!(provider.refresh_health().await, ChannelHealth::Ready);
        let mut message = message();
        message.context_header.clear();
        message.text = "**Bold** and *italic*".into();

        provider.send(&message).await.unwrap();

        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls[2][0], "send-rich");
        assert!(calls[2]
            .windows(2)
            .any(|pair| pair == ["--text", "Bold and italic"]));
        let format = calls[2]
            .windows(2)
            .find(|pair| pair[0] == "--format")
            .map(|pair| pair[1].as_str())
            .unwrap();
        assert!(format.contains("\"styles\":[\"bold\"]"));
        assert!(format.contains("\"styles\":[\"italic\"]"));
    }

    #[test]
    fn chat_lookup_normalizes_handles_and_never_matches_a_group() {
        assert_eq!(
            find_chat(REAL_CHATS, " +1 (555) 123-4567 "),
            Some(Chat {
                guid: "any;-;+15551234567".into(),
                id: 2,
            })
        );
        assert_eq!(find_chat(REAL_CHATS, "+15557654321"), None);
    }

    #[test]
    fn an_unanswered_bridge_probe_cannot_be_overridden_by_the_cli_method_list() {
        let unanswered = status_with(|status| {
            status.insert("v2_ready".into(), Value::Bool(false));
            status.insert("bridge_version".into(), Value::from(0));
            status.insert("selectors".into(), serde_json::json!({}));
        });
        let ChannelHealth::Degraded { reason } = parse_status(&unanswered) else {
            panic!("a stale readiness file cannot prove the bridge is responding");
        };
        assert!(reason.contains("did not answer its status probe"));
        assert!(reason.contains("run `imsg launch` on the Messages host"));
        assert!(!reason.contains("Connected to Messages.app"));
    }

    #[test]
    fn missing_capability_degrades_with_a_reason_that_does_not_assert_availability() {
        let bridgeless = status_with(|status| {
            status.insert("advanced_features".into(), Value::Bool(false));
            status.insert("v2_ready".into(), Value::Bool(false));
            status.insert("sip".into(), Value::String("enabled".into()));
            status.remove("rpc_methods");
        });
        let ChannelHealth::Degraded { reason } = parse_status(&bridgeless) else {
            panic!("a bridge without rich text support is degraded");
        };
        assert!(reason.starts_with("imsg 0.13.4 (SIP enabled)"), "{reason}");
        assert!(
            reason.contains("rich text and native replies are unavailable"),
            "{reason}"
        );
        assert!(
            reason.contains("imsg reports: Connected to Messages.app"),
            "{reason}"
        );
    }

    #[test]
    fn parses_allowlisted_replies_and_ignores_poll_votes_and_echoes() {
        let provider = test_provider(
            Arc::new(FakeExecutor::new(Vec::<String>::new())),
            vec!["+14155550123".into(), "+15551234567".into()],
        );
        assert_eq!(
            provider.ingest_watch_line(REAL_POLL_VOTE.trim()).unwrap(),
            None
        );
        let reply =
            r#"{"rowid":13,"sender":"+14155550123","text":"2","thread_originator_guid":"poll"}"#;
        assert!(matches!(
            provider.ingest_watch_line(reply).unwrap(),
            Some((13, InboundEvent::Reply { .. }))
        ));
        let echo = r#"{"rowid":13,"sender":"+14155550123","text":"mine","is_from_me":true}"#;
        assert_eq!(provider.ingest_watch_line(echo).unwrap(), None);
    }

    #[test]
    fn normalizes_allowlisted_handles() {
        let allowlist = vec![" +1 (415) 555-0123 ".into(), "USER@Example.COM".into()];
        assert!(is_allowlisted("+14155550123", &allowlist));
        assert!(is_allowlisted("415-555-0123", &allowlist));
        assert!(is_allowlisted(" user@example.com ", &allowlist));
        assert!(!is_allowlisted("+14155559999", &allowlist));
    }
}
