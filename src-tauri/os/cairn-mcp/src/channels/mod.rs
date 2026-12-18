//! Channel runtime above the engine: provider supervision, the router, the
//! Discord surface reconciler, the iMessage provider, and state cards.
//!
//! The engine owns what these read and write in `cairn_core::channels`: the
//! ledger, bindings, submission queue, admission and presence state, and the
//! router wakes.

pub mod discord_surfaces;
mod host;
pub mod imessage;
pub mod imessage_receipts;
pub mod router;
pub mod state_card;

pub use host::{
    configured_conversations_json, ensure_discord_thread_surface, read_as_operator, runtime_status,
    set_conversation_agent_text, spawn_configured, write_as_operator, AmbientConversationStatus,
    ChannelInboundSummary, ChannelRuntimeStatus,
};
