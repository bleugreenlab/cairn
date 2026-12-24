use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

pub mod address;
pub mod telegram;

pub use address::{
    conversation_capabilities, ConversationAddress, ConversationAddressError,
    ConversationCapabilities, ConversationDestination, ConversationProvider,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum OperatorPresence {
    Present,
    Away,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelCapabilities {
    pub max_text_len: Option<usize>,
    #[serde(default)]
    pub native_reply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboundMessage {
    pub conversation: String,
    pub text: String,
    pub context_header: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SentIds {
    pub primary_guid: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum InboundEvent {
    Reply {
        conversation: String,
        bound_guid: String,
        sender: String,
        text: String,
        #[serde(default)]
        message_guid: Option<String>,
    },
    Bare {
        conversation: String,
        sender: String,
        text: String,
        #[serde(default)]
        message_guid: Option<String>,
    },
    Rejected {
        conversation: String,
        sender: String,
        text: String,
        #[serde(default)]
        message_guid: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChannelLiveness {
    pub active: bool,
    pub started_at: Option<i64>,
    pub last_receipt_at: Option<i64>,
    pub last_receipt_rowid: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ChannelHealth {
    Ready,
    Degraded { reason: String },
    Unavailable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelSendError {
    Retryable(String),
    OutcomeUnknown(String),
}

impl std::fmt::Display for ChannelSendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(reason) => f.write_str(reason),
            Self::OutcomeUnknown(reason) => write!(f, "delivery outcome unknown: {reason}"),
        }
    }
}

impl From<String> for ChannelSendError {
    fn from(reason: String) -> Self {
        Self::Retryable(reason)
    }
}

impl From<&str> for ChannelSendError {
    fn from(reason: &str) -> Self {
        reason.to_owned().into()
    }
}

#[async_trait]
pub trait ChannelProvider: Send + Sync {
    fn capabilities(&self) -> ChannelCapabilities;
    async fn send(&self, message: &OutboundMessage) -> Result<SentIds, ChannelSendError>;
    fn subscribe(&self) -> mpsc::Receiver<InboundEvent>;
    fn health(&self) -> ChannelHealth;
    fn liveness(&self) -> ChannelLiveness {
        ChannelLiveness::default()
    }
    fn notify_overflow(&self, _context_header: &str, body: &str) -> usize {
        self.capabilities()
            .max_text_len
            .map_or(0, |limit| body.chars().count().saturating_sub(limit))
    }
    async fn operator_presence(&self) -> OperatorPresence {
        OperatorPresence::Away
    }
    async fn conversation_title(&self, _conversation: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    async fn read_receipts(&self, _guids: &[String]) -> Result<Vec<(String, i64)>, String> {
        Ok(Vec::new())
    }
}
