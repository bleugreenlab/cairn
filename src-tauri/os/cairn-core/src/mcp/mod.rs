//! MCP callback server types, handlers, and helpers.
//!
//! This module contains authentication, target resolution, git helpers, shared
//! types, and framework-agnostic handler logic used by the MCP callback server.
//! Both Tauri and cairn-server dispatch to handlers in this module.

pub mod answer_timeline;
pub mod api_client;
pub mod auth;
pub mod diff;
pub mod file_targets;
pub mod gateway;
pub mod git;
pub mod handlers;
pub mod oauth;
pub mod run_bearer;
pub mod text_match;
pub mod text_replacement;
pub mod types;
pub mod untrusted;
pub mod vcs;
pub mod wildcard;

pub use auth::{McpAuthState, OperatorAuthState};
