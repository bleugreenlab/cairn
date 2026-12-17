//! The conversation rows a channel listing reports, and the operator grant of
//! `agent_text` on one binding.

use crate::channels::{
    bindings::MESSAGE_CLASS_AGENT_TEXT, ledger, ConversationAddress, ConversationCapabilities,
};
use serde::Serialize;

/// The provider runtime state that is fully up.
pub const RUNTIME_UP: &str = "bridgeUp";
/// Running, with a gap its detail names. The router still delivers through it
/// (Discord's card-pin permission gap is decoration: cards keep updating
/// unpinned), so it admits agent messages as `bridgeUp` does.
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
    /// The conversation's `cairn://channels/...` resource; absent on a Discord
    /// channel no binding names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// The binding kind: `structural` or `ambient`.
    pub binding: String,
    pub provider: String,
    pub deliverability: ConversationDeliverability,
    pub target: String,
    pub classes: Vec<&'static str>,
    pub capabilities: ConversationCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub failed_count: i64,
    /// A copy-paste write that sends an agent message here, present exactly when
    /// [`ConversationRow::sendable`] holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send: Option<String>,
    /// Set (and serialized) only on an ambient conversation: one bound to a
    /// whole project, whose classes are fixed at agent text, so the operator
    /// has no agent-text switch to flip there.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub ambient: bool,
    /// The binding's raw class bits; `classes` is their rendering.
    #[serde(skip)]
    pub message_classes: i64,
    /// The provider runtime's state and detail, from the same status read that
    /// computes `deliverability`.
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

    /// Whether an agent may send free text here: the operator granted
    /// `agent_text` and the provider runtime is running (up or degraded).
    /// Degradation never withholds a send:
    /// neither a provider-level gap the runtime keeps delivering through nor a
    /// prior outbound failure, which refusing on would let one failure silence
    /// the conversation. Only a stopped, dead, offline, or invalid runtime does.
    /// The one predicate drives both the `send` affordance and write admission.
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

    /// Why an agent may not send here, or `None` when it may: the same
    /// predicate as [`ConversationRow::sendable`], in words.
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

/// A copy-paste write that sends an agent message to `uri`.
pub fn send_example(uri: &str) -> String {
    format!("write({{changes:[{{target:\"{uri}\",mode:\"append\",payload:{{content:\"...\"}}}}]}})")
}

/// The operator's grant or revocation of `agent_text` on one binding.
///
/// This is the only writer of a binding's classes outside the reconciler and
/// migrations, and it is deliberately unreachable from any `cairn://` write: the
/// runner exposes it only as the `set_conversation_agent_text` invoke, which
/// refuses a caller without the desktop operator credential. An agent can
/// therefore never grant itself a conversation.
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
