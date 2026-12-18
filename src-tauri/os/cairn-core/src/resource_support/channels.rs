use crate::channels::{
    bindings::MESSAGE_CLASS_AGENT_TEXT, ledger, ConversationAddress, ConversationCapabilities,
};
use serde::Serialize;

pub const RUNTIME_UP: &str = "bridgeUp";
pub const RUNTIME_DEGRADED: &str = "degraded";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ConversationDeliverability {
    Ready,
    Degraded,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConversationRow {
    pub address: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    pub binding: String,
    pub provider: String,
    pub deliverability: ConversationDeliverability,
    pub target: String,
    pub classes: Vec<&'static str>,
    pub capabilities: ConversationCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub failed_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub ambient: bool,
    #[serde(skip)]
    pub message_classes: i64,
    #[serde(skip)]
    pub runtime_state: &'static str,
    #[serde(skip)]
    pub runtime_detail: Option<String>,
}

impl ConversationRow {
    pub fn grants_agent_text(&self) -> bool {
        self.message_classes & MESSAGE_CLASS_AGENT_TEXT != 0
    }

    pub fn runtime_running(&self) -> bool {
        matches!(self.runtime_state, RUNTIME_UP | RUNTIME_DEGRADED)
    }

    pub fn sendable(&self) -> bool {
        self.grants_agent_text() && self.runtime_running()
    }

    pub fn with_send_affordance(mut self) -> Self {
        self.send = if self.sendable() {
            self.uri.as_deref().map(send_example)
        } else {
            None
        };
        self
    }

    pub fn send_refusal(&self) -> Option<String> {
        if self.sendable() {
            return None;
        }
        if !self.grants_agent_text() {
            return Some(format!(
                "agent messages are not enabled for {} (classes: {}). Discord thread and issue channels carry them by default; only the operator can enable them for this conversation, under Settings > Channels.",
                self.label,
                if self.classes.is_empty() {
                    "none".to_string()
                } else {
                    self.classes.join(", ")
                }
            ));
        }
        Some(match self.runtime_detail.as_deref() {
            Some(detail) => format!(
                "{} is {}: {detail}; agent messages are admitted only while the provider is running",
                self.provider, self.runtime_state
            ),
            None => format!(
                "{} is {}; agent messages are admitted only while the provider is running",
                self.provider, self.runtime_state
            ),
        })
    }
}

pub fn send_example(uri: &str) -> String {
    format!("write({{changes:[{{target:\"{uri}\",mode:\"append\",payload:{{content:\"...\"}}}}]}})")
}

pub async fn set_agent_text(
    db: &cairn_core_base::storage::LocalDb,
    conversation: &str,
    target: &str,
    granted: bool,
) -> Result<(), String> {
    let address = conversation
        .parse::<ConversationAddress>()
        .map_err(|error| format!("'{conversation}' is not a conversation address: {error}"))?;
    let provider = address.provider().id();
    if !ledger::set_message_class(
        db,
        provider,
        conversation,
        target,
        MESSAGE_CLASS_AGENT_TEXT,
        granted,
    )
    .await?
    {
        return Err(format!("{conversation} is not bound to {target}"));
    }
    Ok(())
}
