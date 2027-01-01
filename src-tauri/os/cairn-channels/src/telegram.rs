use super::{
    ChannelCapabilities, ChannelHealth, ChannelProvider, ChannelSendError, InboundEvent,
    OutboundMessage, SentIds,
};
use async_trait::async_trait;
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use teloxide::{
    errors::AsResponseParameters,
    prelude::*,
    types::{
        ChatFullInfo, LinkPreviewOptions, Message, MessageId, ParseMode, ReplyParameters, Update,
        UpdateKind, UserId,
    },
};
use tokio::sync::mpsc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TelegramLiveness {
    pub active: bool,
    pub started_at: Option<i64>,
    pub last_update_at: Option<i64>,
}

const POLL_TIMEOUT_SECONDS: u32 = 10;
const POLL_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn is_supported_telegram_link(destination: &str) -> bool {
    destination.split_once(':').is_some_and(|(scheme, _)| {
        matches!(
            scheme.to_ascii_lowercase().as_str(),
            "http" | "https" | "tg" | "mailto"
        )
    })
}

fn start_span(
    open: &mut Vec<(String, &'static str, usize, usize)>,
    next_order: &mut usize,
    open_tag: &str,
    close_tag: &'static str,
    start: usize,
) {
    open.push((open_tag.into(), close_tag, start, take_order(next_order)));
}

fn take_order(next_order: &mut usize) -> usize {
    let order = *next_order;
    *next_order += 1;
    order
}

pub struct TelegramProvider {
    bot: Bot,
    poll_bot: Bot,
    chat_id: ChatId,
    allowed_users: HashSet<UserId>,
    tx: mpsc::Sender<InboundEvent>,
    rx: Mutex<Option<mpsc::Receiver<InboundEvent>>>,
    active: AtomicBool,
    started_at: AtomicI64,
    last_update_at: AtomicI64,
    last_error: Mutex<Option<String>>,
}

fn telegram_client() -> reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT
        .get_or_init(|| {
            teloxide::net::default_reqwest_settings()
                .use_preconfigured_tls(cairn_tls::http_config())
                .build()
                .expect("reqwest builds the Telegram client on the shared TLS config")
        })
        .clone()
}

fn telegram_failure(bot: &Bot, operation: &str, error: teloxide::RequestError) -> String {
    use teloxide::RequestError;

    let cause = match error {
        error @ (RequestError::Api(_)
        | RequestError::RetryAfter(_)
        | RequestError::MigrateToChatId(_)) => {
            let cause = error.to_string();
            if bot.token().is_empty() {
                cause
            } else {
                cause.replace(bot.token(), "[redacted]")
            }
        }
        RequestError::Network(error) if error.is_timeout() => "request timed out".into(),
        RequestError::Network(error) if error.is_connect() => "connection failed".into(),
        RequestError::Network(error) if error.is_decode() || error.is_body() => {
            "response body could not be read".into()
        }
        RequestError::Network(_) => "network request failed".into(),
        RequestError::InvalidJson { .. } => "invalid API response".into(),
        _ => "request failed".into(),
    };
    format!("{operation}: {cause}")
}

pub async fn identify_bot(token: &str) -> Result<String, String> {
    cairn_tls::ready().await;
    identify_bot_with(Bot::with_client(token, telegram_client())).await
}

async fn identify_bot_with(bot: Bot) -> Result<String, String> {
    let me = bot
        .get_me()
        .await
        .map_err(|error| telegram_failure(&bot, "Telegram could not identify the bot", error))?;
    Ok(format!("Telegram bot ID {}", me.user.id))
}

impl TelegramProvider {
    pub fn new(
        token: impl Into<String>,
        chat_id: i64,
        allowed_user_ids: impl IntoIterator<Item = u64>,
    ) -> Arc<Self> {
        let (tx, rx) = mpsc::channel(128);
        let token = token.into();
        let poll_client = teloxide::net::default_reqwest_settings()
            .use_preconfigured_tls(cairn_tls::http_config())
            .timeout(POLL_REQUEST_TIMEOUT)
            .build()
            .expect("reqwest builds the Telegram polling client on the shared TLS config");
        Arc::new(Self {
            poll_bot: Bot::with_client(token.clone(), poll_client),
            bot: Bot::with_client(token, telegram_client()),
            chat_id: ChatId(chat_id),
            allowed_users: allowed_user_ids.into_iter().map(UserId).collect(),
            tx,
            rx: Mutex::new(Some(rx)),
            active: AtomicBool::new(false),
            started_at: AtomicI64::new(0),
            last_update_at: AtomicI64::new(0),
            last_error: Mutex::new(None),
        })
    }

    pub fn start(self: &Arc<Self>) -> tokio::task::JoinHandle<Result<(), String>> {
        let bot = self.bot.clone();
        let _menu_cleanup = cairn_common::task::spawn(async move {
            match tokio::time::timeout(Duration::from_secs(5), bot.delete_my_commands()).await {
                Ok(Ok(_)) => (),
                Ok(Err(error)) => {
                    let failure =
                        telegram_failure(&bot, "Could not clear retired Telegram commands", error);
                    log::warn!("{failure}");
                }
                Err(_) => {
                    log::warn!("Could not clear retired Telegram commands: request timed out")
                }
            }
        });
        let provider = Arc::clone(self);
        cairn_common::task::spawn(async move { provider.poll().await })
    }

    async fn poll(self: Arc<Self>) -> Result<(), String> {
        self.started_at.store(now(), Ordering::Release);
        // WHY: Use the redacting error path for webhook calls too; Telegram embeds the token in request URLs.
        match self.bot.get_webhook_info().await {
            Ok(info) if info.url.is_some() => {
                if let Err(error) = self.bot.delete_webhook().await {
                    let failure = telegram_failure(
                        &self.bot,
                        "Could not remove the Telegram webhook before polling",
                        error,
                    );
                    log::warn!("{failure}");
                }
            }
            Ok(_) => (),
            Err(error) => {
                let failure = telegram_failure(
                    &self.bot,
                    "Could not check the Telegram webhook before polling",
                    error,
                );
                log::warn!("{failure}");
            }
        }
        let mut offset = 0;
        let mut failures = 0u32;
        let mut timeout = 0;
        loop {
            match self.poll_updates(offset, timeout).await {
                Ok(updates) => {
                    timeout = POLL_TIMEOUT_SECONDS;
                    failures = 0;
                    for update in updates {
                        self.last_update_at.store(now(), Ordering::Release);
                        if let Some(event) = map_update(&update, self.chat_id, &self.allowed_users)
                        {
                            if self.tx.send(event).await.is_err() {
                                self.active.store(false, Ordering::Release);
                                return Err("Telegram inbound subscriber was dropped".into());
                            }
                        }
                        offset = update.id.as_offset();
                    }
                }
                Err(delay) => {
                    let backoff = Duration::from_secs((1u64 << failures.min(6)).min(60));
                    failures = failures.saturating_add(1);
                    tokio::time::sleep(delay.unwrap_or(backoff)).await;
                }
            }
        }
    }

    async fn poll_updates(
        &self,
        offset: i32,
        timeout: u32,
    ) -> Result<Vec<Update>, Option<Duration>> {
        match self
            .poll_bot
            .get_updates()
            .offset(offset)
            .timeout(timeout)
            .await
        {
            Ok(updates) => {
                *self
                    .last_error
                    .lock()
                    .expect("Telegram health lock poisoned") = None;
                self.active.store(true, Ordering::Release);
                Ok(updates)
            }
            Err(error) => {
                let delay = error.retry_after().map(|seconds| seconds.duration());
                let failure =
                    telegram_failure(&self.poll_bot, "Telegram long polling failed", error);
                log::warn!("{failure}; retrying with backoff");
                *self
                    .last_error
                    .lock()
                    .expect("Telegram health lock poisoned") = Some(failure);
                self.active.store(false, Ordering::Release);
                Err(delay)
            }
        }
    }

    pub fn liveness(&self) -> TelegramLiveness {
        let started = self.started_at.load(Ordering::Acquire);
        let updated = self.last_update_at.load(Ordering::Acquire);
        TelegramLiveness {
            active: self.active.load(Ordering::Acquire),
            started_at: (started != 0).then_some(started),
            last_update_at: (updated != 0).then_some(updated),
        }
    }

    fn configured_chat(&self, conversation: &str) -> Result<ChatId, String> {
        let requested = if conversation.contains(':') {
            let address = conversation
                .parse::<super::address::ConversationAddress>()
                .map_err(|error| error.to_string())?;
            match address.destination() {
                super::address::ConversationDestination::Telegram { chat_id } => ChatId(*chat_id),
                _ => return Err("conversation is not a Telegram address".into()),
            }
        } else {
            parse_chat(conversation)?
        };
        (requested == self.chat_id)
            .then_some(requested)
            .ok_or_else(|| {
                format!(
                    "Telegram provider is configured for chat {}",
                    self.chat_id.0
                )
            })
    }
}

#[async_trait]
impl ChannelProvider for TelegramProvider {
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            max_text_len: Some(TELEGRAM_TEXT_LIMIT),
            native_reply: true,
        }
    }
    fn notify_overflow(&self, context_header: &str, body: &str) -> usize {
        notify_overflow(context_header, body)
    }
    async fn conversation_title(&self, conversation: &str) -> Result<Option<String>, String> {
        let chat = self.configured_chat(conversation)?;
        self.bot
            .get_chat(chat)
            .await
            .map(|info| chat_title(&info))
            .map_err(|error| telegram_failure(&self.bot, "Could not read the Telegram chat", error))
    }

    async fn send(&self, message: &OutboundMessage) -> Result<SentIds, ChannelSendError> {
        let overflow = notify_overflow(&message.context_header, &message.text);
        if overflow > 0 {
            return Err(format!("Telegram's {TELEGRAM_TEXT_LIMIT}-character message limit is exceeded by {overflow} characters").into());
        }
        let rendered = render_text(&message.context_header, &message.text);
        let chat = self.configured_chat(&message.conversation)?;
        let reply_to = message
            .reply_to
            .as_deref()
            .map(|guid| parse_message(guid, self.chat_id))
            .transpose()?;
        let sent = retry_on_entity_parse_error(|formatted| {
            let request = self
                .bot
                .send_message(
                    chat,
                    if formatted {
                        rendered.html.clone()
                    } else {
                        rendered.plain.clone()
                    },
                )
                .link_preview_options(LinkPreviewOptions {
                    is_disabled: true,
                    url: None,
                    prefer_small_media: false,
                    prefer_large_media: false,
                    show_above_text: false,
                });
            let request = match reply_to {
                Some(id) => {
                    request.reply_parameters(ReplyParameters::new(id).allow_sending_without_reply())
                }
                None => request,
            };
            async move {
                if formatted {
                    request.parse_mode(ParseMode::Html).await
                } else {
                    request.await
                }
            }
        })
        .await
        .map_err(|error| telegram_failure(&self.bot, "Could not send Telegram message", error))?;
        Ok(SentIds {
            primary_guid: scoped_message_id(self.chat_id, sent.id),
        })
    }
    fn subscribe(&self) -> mpsc::Receiver<InboundEvent> {
        self.rx
            .lock()
            .expect("Telegram subscription lock poisoned")
            .take()
            .expect("Telegram provider supports one inbound subscriber")
    }
    fn liveness(&self) -> super::ChannelLiveness {
        let value = self.liveness();
        super::ChannelLiveness {
            active: value.active,
            started_at: value.started_at,
            last_receipt_at: value.last_update_at,
            last_receipt_rowid: None,
        }
    }
    fn health(&self) -> ChannelHealth {
        if self.active.load(Ordering::Acquire) {
            ChannelHealth::Ready
        } else {
            ChannelHealth::Unavailable {
                reason: self
                    .last_error
                    .lock()
                    .expect("Telegram health lock poisoned")
                    .clone()
                    .unwrap_or_else(|| "Telegram long polling is not running".into()),
            }
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct TelegramText {
    html: String,
    plain: String,
}

#[derive(Debug)]
struct HtmlSpan {
    start: usize,
    end: usize,
    order: usize,
    open: String,
    close: &'static str,
}

fn render_telegram_text(markdown: &str, limit: usize) -> TelegramText {
    let mut plain = String::new();
    let mut visible = 0;
    let mut spans = Vec::new();
    let mut open: Vec<(String, &'static str, usize, usize)> = Vec::new();
    let mut next_order = 0;
    let mut lists: Vec<Option<u64>> = Vec::new();
    let mut link: Option<(String, usize, usize)> = None;

    for event in Parser::new_ext(markdown, Options::ENABLE_STRIKETHROUGH) {
        let position = visible;
        match event {
            Event::Start(Tag::Strong) => {
                start_span(&mut open, &mut next_order, "<b>", "</b>", position)
            }
            Event::Start(Tag::Emphasis) => {
                start_span(&mut open, &mut next_order, "<i>", "</i>", position)
            }
            Event::Start(Tag::Strikethrough) => {
                start_span(&mut open, &mut next_order, "<s>", "</s>", position)
            }
            Event::Start(Tag::Heading { .. }) => {
                start_span(&mut open, &mut next_order, "<b>", "</b>", position)
            }
            Event::Start(Tag::CodeBlock(_)) => {
                start_span(&mut open, &mut next_order, "<pre>", "</pre>", position)
            }
            Event::Start(Tag::Link { dest_url, .. })
            | Event::Start(Tag::Image { dest_url, .. }) => {
                link = Some((
                    dest_url.into_string(),
                    position,
                    take_order(&mut next_order),
                ));
            }
            Event::Start(Tag::List(first)) => {
                if !plain.is_empty() {
                    append_newlines(&mut plain, &mut visible, limit, 1);
                }
                lists.push(first);
            }
            Event::Start(Tag::Item) => {
                let prefix = match lists.last_mut() {
                    Some(Some(ordinal)) => {
                        let value = format!("{ordinal}. ");
                        *ordinal += 1;
                        value
                    }
                    _ => "- ".into(),
                };
                append_visible(
                    &mut plain,
                    &mut visible,
                    limit,
                    &"  ".repeat(lists.len().saturating_sub(1)),
                );
                append_visible(&mut plain, &mut visible, limit, &prefix);
            }
            Event::End(TagEnd::Strong) => close_span(&mut open, &mut spans, "</b>", position),
            Event::End(TagEnd::Emphasis) => close_span(&mut open, &mut spans, "</i>", position),
            Event::End(TagEnd::Strikethrough) => {
                close_span(&mut open, &mut spans, "</s>", position)
            }
            Event::End(TagEnd::Heading(_)) => {
                close_span(&mut open, &mut spans, "</b>", position);
                append_newlines(&mut plain, &mut visible, limit, 2);
            }
            Event::End(TagEnd::CodeBlock) => {
                close_span(&mut open, &mut spans, "</pre>", position);
                append_newlines(&mut plain, &mut visible, limit, 2);
            }
            Event::End(TagEnd::Link) | Event::End(TagEnd::Image) => {
                if let Some((destination, start, order)) = link.take() {
                    if is_supported_telegram_link(&destination) {
                        spans.push(HtmlSpan {
                            start,
                            end: position,
                            order,
                            open: format!("<a href=\"{}\">", escape_html(&destination)),
                            close: "</a>",
                        });
                    } else {
                        append_visible(
                            &mut plain,
                            &mut visible,
                            limit,
                            &format!(" ({destination})"),
                        );
                    }
                }
            }
            Event::End(TagEnd::Item) => append_newlines(&mut plain, &mut visible, limit, 1),
            Event::End(TagEnd::List(_)) => {
                lists.pop();
                append_newlines(
                    &mut plain,
                    &mut visible,
                    limit,
                    if lists.is_empty() { 2 } else { 1 },
                );
            }
            Event::End(TagEnd::Paragraph) => append_newlines(&mut plain, &mut visible, limit, 2),
            Event::Text(text) | Event::Html(text) | Event::InlineHtml(text) => {
                append_visible(&mut plain, &mut visible, limit, &text)
            }
            Event::Code(text) => {
                let start = visible;
                let order = take_order(&mut next_order);
                append_visible(&mut plain, &mut visible, limit, &text);
                spans.push(HtmlSpan {
                    start,
                    end: visible,
                    order,
                    open: "<code>".into(),
                    close: "</code>",
                });
            }
            Event::SoftBreak | Event::HardBreak => {
                append_newlines(&mut plain, &mut visible, limit, 1)
            }
            Event::Rule => append_visible(&mut plain, &mut visible, limit, "---\n"),
            _ => {}
        }
    }
    while let Some((open_tag, close_tag, start, order)) = open.pop() {
        spans.push(HtmlSpan {
            start,
            end: visible,
            order,
            open: open_tag,
            close: close_tag,
        });
    }
    let trimmed = plain.trim_end().chars().count();
    plain.truncate(
        plain
            .char_indices()
            .nth(trimmed)
            .map_or(plain.len(), |(i, _)| i),
    );
    spans.retain(|span| span.start < trimmed && span.end > span.start);
    for span in &mut spans {
        span.end = span.end.min(trimmed);
    }

    let mut html = String::new();
    for (position, ch) in plain.chars().enumerate() {
        let mut starts: Vec<_> = spans.iter().filter(|span| span.start == position).collect();
        starts.sort_by_key(|span| span.order);
        for span in starts {
            html.push_str(&span.open);
        }
        html.push_str(&escape_html(&ch.to_string()));
        let mut ends: Vec<_> = spans
            .iter()
            .filter(|span| span.end == position + 1)
            .collect();
        ends.sort_by_key(|span| std::cmp::Reverse(span.order));
        for span in ends {
            html.push_str(span.close);
        }
    }
    TelegramText { html, plain }
}

fn append_visible(output: &mut String, count: &mut usize, limit: usize, text: &str) {
    for ch in text.chars().take(limit.saturating_sub(*count)) {
        output.push(ch);
        *count += 1;
    }
}

fn append_newlines(output: &mut String, count: &mut usize, limit: usize, wanted: usize) {
    let present = output.chars().rev().take_while(|ch| *ch == '\n').count();
    append_visible(
        output,
        count,
        limit,
        &"\n".repeat(wanted.saturating_sub(present)),
    );
}

fn close_span(
    open: &mut Vec<(String, &'static str, usize, usize)>,
    spans: &mut Vec<HtmlSpan>,
    close: &'static str,
    end: usize,
) {
    if let Some(index) = open
        .iter()
        .rposition(|(_, candidate, _, _)| *candidate == close)
    {
        let (open, close, start, order) = open.remove(index);
        spans.push(HtmlSpan {
            start,
            end,
            order,
            open,
            close,
        });
    }
}

fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn is_entity_parse_error(error: &teloxide::RequestError) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    message.contains("parse entities")
        || message.contains("can't find end tag")
        || message.contains("unsupported start tag")
}

async fn retry_on_entity_parse_error<T, F, Fut>(mut request: F) -> Result<T, teloxide::RequestError>
where
    F: FnMut(bool) -> Fut,
    Fut: std::future::Future<Output = Result<T, teloxide::RequestError>>,
{
    match request(true).await {
        Err(error) if is_entity_parse_error(&error) => {
            log::warn!("Telegram rejected HTML entities; retrying as plain text");
            request(false).await
        }
        result => result,
    }
}

pub const TELEGRAM_TEXT_LIMIT: usize = 4096;

fn render_text(header: &str, body: &str) -> TelegramText {
    render_telegram_text(&compose_text(header, body), TELEGRAM_TEXT_LIMIT)
}

fn compose_text(header: &str, body: &str) -> String {
    if header.trim().is_empty() {
        body.to_owned()
    } else {
        format!("{header}\n\n{body}")
    }
}

pub fn notify_overflow(header: &str, body: &str) -> usize {
    render_telegram_text(&compose_text(header, body), usize::MAX)
        .plain
        .chars()
        .count()
        .saturating_sub(TELEGRAM_TEXT_LIMIT)
}

fn map_update(update: &Update, chat_id: ChatId, allowed: &HashSet<UserId>) -> Option<InboundEvent> {
    match &update.kind {
        UpdateKind::Message(m) => map_message(m, chat_id, allowed),
        _ => None,
    }
}
fn map_message(
    message: &Message,
    chat_id: ChatId,
    allowed: &HashSet<UserId>,
) -> Option<InboundEvent> {
    if message.chat.id != chat_id {
        return None;
    }
    let from = message.from.as_ref()?;
    if !allowed.contains(&from.id) {
        return None;
    }
    let sender = from.id.0.to_string();
    let text = message.text()?.to_owned();
    let message_guid = Some(scoped_message_id(chat_id, message.id));
    match message.reply_to_message() {
        Some(reply) => Some(InboundEvent::Reply {
            conversation: format!("telegram:{chat_id}"),
            bound_guid: scoped_message_id(chat_id, reply.id),
            sender,
            text,
            message_guid,
        }),
        None => Some(InboundEvent::Bare {
            conversation: format!("telegram:{chat_id}"),
            sender,
            text,
            message_guid,
        }),
    }
}
fn parse_chat(value: &str) -> Result<ChatId, String> {
    value
        .parse::<i64>()
        .map(ChatId)
        .map_err(|_| format!("invalid Telegram chat id: {value}"))
}
fn chat_title(info: &ChatFullInfo) -> Option<String> {
    if info.is_private() {
        let name = [info.first_name(), info.last_name()]
            .into_iter()
            .flatten()
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        (!name.is_empty()).then_some(name)
    } else {
        info.title().map(str::to_string)
    }
}

fn scoped_message_id(chat_id: ChatId, message_id: MessageId) -> String {
    format!("{}:{}", chat_id.0, message_id.0)
}
fn parse_message(value: &str, chat_id: ChatId) -> Result<MessageId, String> {
    let (bound_chat, message) = value
        .split_once(':')
        .ok_or_else(|| format!("invalid Telegram message id: {value}"))?;
    if parse_chat(bound_chat)? != chat_id {
        return Err(format!(
            "Telegram message belongs to another chat: {bound_chat}"
        ));
    }
    message
        .parse::<i32>()
        .map(MessageId)
        .map_err(|_| format!("invalid Telegram message id: {value}"))
}
fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn notify_overflow_is_what_the_renderer_cuts() {
        let header = "[cairn/general]";
        let spent = header.chars().count() + 2;
        let fits = "x".repeat(TELEGRAM_TEXT_LIMIT - spent);
        assert_eq!(notify_overflow(header, &fits), 0);
        let rendered = render_text(header, &fits).plain;
        assert!(rendered.ends_with(&fits), "a fitting body arrives whole");

        let over = "x".repeat(TELEGRAM_TEXT_LIMIT);
        assert_eq!(notify_overflow(header, &over), spent);
        let rendered = render_text(header, &over).plain;
        assert_eq!(rendered.chars().count(), TELEGRAM_TEXT_LIMIT);
        assert_eq!(
            rendered.chars().filter(|ch| *ch == 'x').count(),
            TELEGRAM_TEXT_LIMIT - spent,
            "the renderer drops exactly the reported overflow"
        );

        let emphasized = format!("**{}**", "y".repeat(TELEGRAM_TEXT_LIMIT - spent));
        assert_eq!(
            notify_overflow(header, &emphasized),
            0,
            "emphasis markers are not visible, so they spend nothing"
        );
        assert_eq!(notify_overflow("", &"z".repeat(TELEGRAM_TEXT_LIMIT)), 0);
    }

    #[test]
    fn plain_id_constructor_preserves_group_chat_and_sender_scope() {
        let provider = TelegramProvider::new("123:test", -100123, [7]);
        for conversation in ["-100123", "telegram:-100123"] {
            assert_eq!(
                provider.configured_chat(conversation).unwrap(),
                ChatId(-100123)
            );
        }
        for conversation in ["telegram:100123", "telegram:-100124", "discord:1/100123"] {
            assert!(provider.configured_chat(conversation).is_err());
        }
        let incoming = update(json!({"update_id": 1, "message": {
            "message_id": 1, "date": 1,
            "chat": {"id": -100123, "type": "supergroup", "title": "Operators"},
            "from": {"id": 7, "is_bot": false, "first_name": "Operator"},
            "text": "hello"
        }}));
        assert!(matches!(
            map_update(&incoming, provider.chat_id, &provider.allowed_users),
            Some(InboundEvent::Bare { sender, .. }) if sender == "7"
        ));
        let other = TelegramProvider::new("123:test", -100123, [8]);
        assert!(!matches!(
            map_update(&incoming, other.chat_id, &other.allowed_users),
            Some(InboundEvent::Bare { .. } | InboundEvent::Reply { .. })
        ));
    }
    async fn mock_bot_sequence(
        bodies: Vec<&'static str>,
    ) -> (Bot, tokio::sync::oneshot::Receiver<Vec<String>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (requests_tx, requests_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut requests = Vec::new();
            for body in bodies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0; 4096];
                loop {
                    let count = socket.read(&mut chunk).await.unwrap();
                    request.extend_from_slice(&chunk[..count]);
                    let complete = request
                        .windows(4)
                        .position(|window| window == b"\r\n\r\n")
                        .map(|header| {
                            let header = header + 4;
                            let length = String::from_utf8_lossy(&request[..header])
                                .lines()
                                .find_map(|line| {
                                    let (name, value) = line.split_once(':')?;
                                    name.eq_ignore_ascii_case("content-length")
                                        .then(|| value.trim().parse::<usize>().ok())
                                        .flatten()
                                })
                                .unwrap_or(0);
                            request.len() >= header + length
                        })
                        .unwrap_or(false);
                    if count == 0 || complete {
                        break;
                    }
                }
                requests.push(String::from_utf8_lossy(&request).into_owned());
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
            let _ = requests_tx.send(requests);
        });
        let url = reqwest::Url::parse(&format!("http://{address}/")).unwrap();
        (Bot::new("123:test").set_api_url(url), requests_rx)
    }

    fn provider_on(bot: Bot, chat: i64) -> TelegramProvider {
        let (tx, rx) = mpsc::channel(1);
        TelegramProvider {
            poll_bot: bot.clone(),
            bot,
            chat_id: ChatId(chat),
            allowed_users: HashSet::new(),
            tx,
            rx: Mutex::new(Some(rx)),
            active: AtomicBool::new(false),
            started_at: AtomicI64::new(0),
            last_update_at: AtomicI64::new(0),
            last_error: Mutex::new(None),
        }
    }

    #[tokio::test]
    async fn telegram_poll_health_recovers_on_an_empty_response() {
        let (bot, requests) = mock_bot_sequence(vec![
            "invalid JSON",
            r#"{"ok":true,"result":[]}"#,
            r#"{"ok":true,"result":[{"update_id":42,"message":{"message_id":8,"date":1,"chat":{"id":42,"type":"private"},"from":{"id":7,"is_bot":false,"first_name":"Operator"},"text":"hello"}}]}"#,
        ])
        .await;
        let (tx, rx) = mpsc::channel(1);
        let provider = TelegramProvider {
            poll_bot: bot.clone(),
            bot,
            chat_id: ChatId(42),
            allowed_users: HashSet::from([UserId(7)]),
            tx,
            rx: Mutex::new(Some(rx)),
            active: AtomicBool::new(false),
            started_at: AtomicI64::new(0),
            last_update_at: AtomicI64::new(0),
            last_error: Mutex::new(None),
        };
        assert!(provider
            .poll_updates(42, POLL_TIMEOUT_SECONDS)
            .await
            .is_err());
        assert!(matches!(
            provider.health(),
            ChannelHealth::Unavailable { .. }
        ));
        assert!(provider
            .poll_updates(42, POLL_TIMEOUT_SECONDS)
            .await
            .unwrap()
            .is_empty());
        assert!(matches!(provider.health(), ChannelHealth::Ready));
        assert_eq!(provider.liveness().last_update_at, None);
        let updates = provider
            .poll_updates(42, POLL_TIMEOUT_SECONDS)
            .await
            .unwrap();
        assert_eq!(updates[0].id.as_offset(), 43);
        assert!(map_update(&updates[0], provider.chat_id, &provider.allowed_users).is_some());
        for request in requests.await.unwrap() {
            let (headers, body) = request.split_once("\r\n\r\n").unwrap();
            assert!(headers
                .to_ascii_lowercase()
                .starts_with("post /bot123:test/getupdates "));
            let payload: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(payload["offset"], 42);
            assert_eq!(payload["timeout"], POLL_TIMEOUT_SECONDS);
        }
    }

    #[tokio::test]
    async fn telegram_poll_retries_without_rewinding_the_offset() {
        let (bot, requests) = mock_bot_sequence(vec![
            r#"{"ok":true,"result":{"url":"","has_custom_certificate":false,"pending_update_count":0}}"#,
            r#"{"ok":true,"result":[{"update_id":41,"message":{"message_id":8,"date":1,"chat":{"id":42,"type":"private"},"from":{"id":7,"is_bot":false,"first_name":"Operator"},"text":"before"}}]}"#,
            "broken",
            r#"{"ok":true,"result":[]}"#,
            r#"{"ok":true,"result":[{"update_id":42,"message":{"message_id":9,"date":1,"chat":{"id":42,"type":"private"},"from":{"id":7,"is_bot":false,"first_name":"Operator"},"text":"after"}}]}"#,
        ]).await;
        let mut provider = provider_on(bot, 42);
        provider.allowed_users.insert(UserId(7));
        let mut inbound = provider.subscribe();
        let poll = tokio::spawn(Arc::new(provider).poll());
        let offsets = tokio::time::timeout(Duration::from_secs(10), async {
            assert!(inbound.recv().await.is_some());
            assert!(inbound.recv().await.is_some());
            requests
                .await
                .unwrap()
                .into_iter()
                .skip(1)
                .map(|request| {
                    let (_, body) = request.split_once("\r\n\r\n").unwrap();
                    serde_json::from_str::<serde_json::Value>(body).unwrap()["offset"]
                        .as_i64()
                        .unwrap()
                })
                .collect::<Vec<_>>()
        })
        .await
        .unwrap();
        poll.abort();
        assert_eq!(offsets, [0, 42, 42, 42]);
    }

    #[tokio::test]
    async fn a_reply_sends_reply_parameters_for_its_original() {
        let sent = r#"{"ok":true,"result":{"message_id":16,"date":1,"chat":{"id":42,"type":"private"},"text":"hi"}}"#;
        let (bot, requests) = mock_bot_sequence(vec![sent]).await;
        let provider = provider_on(bot, 42);
        let message = |reply_to: &str| OutboundMessage {
            conversation: "telegram:42".into(),
            text: "hi".into(),
            context_header: String::new(),
            reply_to: Some(reply_to.into()),
        };
        let ids = provider.send(&message("42:15")).await.unwrap();
        assert_eq!(ids.primary_guid, "42:16");
        let requests = requests.await.unwrap();
        let body = requests[0].split("\r\n\r\n").nth(1).unwrap();
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["reply_parameters"]["message_id"], 15, "{body}");
        assert!(body.get("reply_markup").is_none(), "{body}");
        assert_eq!(
            body["reply_parameters"]["allow_sending_without_reply"], true,
            "{body}"
        );
        assert!(provider.send(&message("7:15")).await.is_err());
    }

    #[tokio::test]
    async fn html_and_plain_text_sends_disable_link_previews() {
        let (bot, requests) = mock_bot_sequence(vec![
            r#"{"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}"#,
            r#"{"ok":true,"result":{"message_id":16,"date":1,"chat":{"id":42,"type":"private"},"text":"hi"}}"#,
        ])
        .await;
        provider_on(bot, 42)
            .send(&OutboundMessage {
                conversation: "telegram:42".into(),
                text: "**see** https://example.com/page".into(),
                context_header: String::new(),
                reply_to: None,
            })
            .await
            .unwrap();
        let bodies: Vec<serde_json::Value> = requests
            .await
            .unwrap()
            .iter()
            .map(|request| {
                let (headers, body) = request.split_once("\r\n\r\n").unwrap();
                assert!(headers.to_ascii_lowercase().contains("/sendmessage "));
                serde_json::from_str(body).unwrap()
            })
            .collect();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["parse_mode"], "HTML");
        assert!(bodies[1].get("parse_mode").is_none(), "{}", bodies[1]);
        for body in &bodies {
            assert_eq!(body["link_preview_options"]["is_disabled"], true, "{body}");
        }
    }

    #[tokio::test]
    async fn a_chat_title_is_its_title_or_the_other_partys_name() {
        const GIFTS: &str = r#""accepted_gift_types":{"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false}"#;
        let group: &'static str = Box::leak(
            format!(r#"{{"ok":true,"result":{{"id":-100123,"type":"supergroup","title":"Ops","max_reaction_count":11,{GIFTS}}}}}"#)
                .into_boxed_str(),
        );
        let private: &'static str = Box::leak(
            format!(r#"{{"ok":true,"result":{{"id":42,"type":"private","first_name":"Ada","last_name":"Lovelace","username":"ada_l","max_reaction_count":11,{GIFTS}}}}}"#)
                .into_boxed_str(),
        );

        let (bot, requests) = mock_bot_sequence(vec![group]).await;
        let provider = provider_on(bot, -100123);
        assert_eq!(
            provider
                .conversation_title("telegram:-100123")
                .await
                .unwrap()
                .as_deref(),
            Some("Ops")
        );
        let requests = requests.await.unwrap();
        assert!(
            requests[0].to_ascii_lowercase().contains("/getchat"),
            "{}",
            requests[0]
        );
        assert!(provider.conversation_title("telegram:7").await.is_err());

        let (bot, _requests) = mock_bot_sequence(vec![private]).await;
        let provider = provider_on(bot, 42);
        assert_eq!(
            provider
                .conversation_title("telegram:42")
                .await
                .unwrap()
                .as_deref(),
            Some("Ada Lovelace")
        );
    }

    fn update(mut value: serde_json::Value) -> Update {
        let object = value.as_object_mut().unwrap();
        let id = object.remove("update_id").unwrap().as_u64().unwrap() as u32;
        let kind = if let Some(message) = object.remove("message") {
            UpdateKind::Message(serde_json::from_value(message).unwrap())
        } else if let Some(callback) = object.remove("callback_query") {
            UpdateKind::CallbackQuery(serde_json::from_value(callback).unwrap())
        } else {
            panic!("unsupported Telegram update fixture")
        };
        Update {
            id: teloxide::types::UpdateId(id),
            kind,
        }
    }

    #[test]
    fn maps_allowlisted_text_and_ignores_callbacks() {
        let allowed = HashSet::from([UserId(7)]);
        let bare = update(
            json!({"update_id":1,"message":{"message_id":10,"date":1,"chat":{"id":99,"type":"private"},"from":{"id":7,"is_bot":false,"first_name":"Op"},"text":"hello"}}),
        );
        assert_eq!(
            map_update(&bare, ChatId(99), &allowed),
            Some(InboundEvent::Bare {
                conversation: "telegram:99".into(),
                sender: "7".into(),
                text: "hello".into(),
                message_guid: Some("99:10".into()),
            })
        );
        let reply = update(
            json!({"update_id":5,"message":{"message_id":12,"date":1,"chat":{"id":99,"type":"private"},"from":{"id":7,"is_bot":false,"first_name":"Op"},"text":"re","reply_to_message":{"message_id":10,"date":1,"chat":{"id":99,"type":"private"},"text":"hello"}}}),
        );
        assert_eq!(
            map_update(&reply, ChatId(99), &allowed),
            Some(InboundEvent::Reply {
                conversation: "telegram:99".into(),
                bound_guid: "99:10".into(),
                sender: "7".into(),
                text: "re".into(),
                message_guid: Some("99:12".into()),
            })
        );
        let denied = update(
            json!({"update_id":2,"message":{"message_id":11,"date":1,"chat":{"id":99,"type":"private"},"from":{"id":8,"is_bot":false,"first_name":"No"},"text":"ignored"}}),
        );
        assert_eq!(map_update(&denied, ChatId(99), &allowed), None);
        let callback = update(
            json!({"update_id":3,"callback_query":{"id":"c","chat_instance":"i","from":{"id":7,"is_bot":false,"first_name":"Op"},"data":"p:approve","message":{"message_id":15,"date":1,"chat":{"id":99,"type":"private"}}}}),
        );
        assert_eq!(map_update(&callback, ChatId(99), &allowed), None);
        assert_eq!(map_update(&bare, ChatId(100), &allowed), None);
    }

    #[test]
    fn renders_markdown_as_balanced_escaped_telegram_html() {
        let rendered = render_telegram_text(
            "# **Status & safety**\n\n*Nested _emphasis_* and ~~gone~~.\n\nUse `a < b`:\n```rust\nlet x = a & b;\n```\n- [Open <Cairn>](cairn://p/cairn/3945)\n  1. child",
            4096,
        );
        assert_eq!(rendered.html, "<b><b>Status &amp; safety</b></b>\n\n<i>Nested <i>emphasis</i></i> and <s>gone</s>.\n\nUse <code>a &lt; b</code>:\n\n<pre>let x = a &amp; b;\n</pre>\n- Open &lt;Cairn&gt; (cairn://p/cairn/3945)\n  1. child");
        assert!(rendered
            .plain
            .contains("- Open <Cairn> (cairn://p/cairn/3945)\n  1. child"));
    }

    #[test]
    fn truncation_closes_tags_and_never_splits_html_entities() {
        let rendered = render_telegram_text("**1234 & 6789**", 8);
        assert_eq!(rendered.plain, "1234 & 6");
        assert_eq!(rendered.html, "<b>1234 &amp; 6</b>");
    }

    #[test]
    fn equal_boundary_spans_close_in_reverse_nesting_order() {
        assert_eq!(
            render_telegram_text("[**bold**](https://example.com)", 4096).html,
            "<a href=\"https://example.com\"><b>bold</b></a>"
        );
    }

    #[tokio::test]
    async fn entity_parse_errors_retry_once_without_formatting() {
        use teloxide::ApiError;
        let attempts = std::sync::Mutex::new(Vec::new());
        let result = retry_on_entity_parse_error(|formatted| {
            attempts.lock().unwrap().push(formatted);
            async move {
                if formatted {
                    Err(teloxide::RequestError::Api(ApiError::Unknown(
                        "Bad Request: can't parse entities".into(),
                    )))
                } else {
                    Ok("plain")
                }
            }
        })
        .await;
        assert_eq!(result.unwrap(), "plain");
        assert_eq!(*attempts.lock().unwrap(), vec![true, false]);
    }

    #[tokio::test]
    async fn telegram_bot_identification_preserves_authorization_rejection() {
        let (bot, _requests) = mock_bot_sequence(vec![
            r#"{"ok":false,"error_code":401,"description":"Unauthorized"}"#,
        ])
        .await;
        let report = identify_bot_with(bot).await.unwrap_err();
        assert!(report.contains("Invalid bot token"), "{report}");
    }
}
