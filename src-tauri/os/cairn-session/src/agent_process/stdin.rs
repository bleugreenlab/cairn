//! The provider-neutral user message a session sends.
//!
//! The stream-json and app-server serializations of this content, and the
//! stdin writers that carry it, are wire facts and live in
//! `cairn_models::wire::{claude_stream, codex_app_server}`.

pub use cairn_models::wire::MessageContent;
pub use cairn_models::wire::MessageImage;
