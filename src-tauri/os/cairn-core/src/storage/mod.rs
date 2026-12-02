//! Facade over the descended `cairn-db` storage layer.
//!
//! The storage engine, domain models, and table records descend into `cairn-db`
//! (its Turso + tantivy quarantine). This module globs cairn-db's `storage` so
//! every `crate::storage::…` path — including the `events`, `content_store`, and
//! `render` child modules — keeps resolving unchanged.
//!
//! `check_lane_adoptions` journals runner-owned remote check lifecycle state.
pub use cairn_db::storage::*;

pub(crate) mod check_lane_adoptions;
