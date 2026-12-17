//! Cross-agent messaging layer.
//!
//! Provides DB operations for storing/querying messages and delivery routing
//! that pushes messages to per-process inboxes and (for direct messages)
//! stdin of warm processes.

pub mod client_inbox;
pub mod cut_turn;
pub mod db;
pub mod delivery;
pub mod pending;
pub mod queued;
pub mod render;
pub mod replacement;
pub mod replacement_effects;
#[cfg(any(test, feature = "test-utils"))]
pub mod replacement_lifecycle_tests;
pub mod reporters;
pub mod send;
pub mod side_channel;
pub mod system;
pub mod transcript;
