//! MCP request handlers organized by domain.
//!
//! Framework-agnostic handler logic. Both Tauri and cairn-server dispatch to these.

pub mod comments_artifacts;
pub mod fetch_web;
pub mod issue_resources;
pub mod mcp_resources;
pub mod owned_wait;
pub mod pdf;
pub mod read;
pub mod resources;
pub mod run;
pub mod search;
pub(crate) mod search_translate;
pub mod skills_resources;
pub mod watch;
pub mod web;
pub mod workflows;
pub mod write;

use cairn_core::internal::callback::types::parse_payload;

pub(crate) use cairn_core::internal::git::unpublished_commit_message;
