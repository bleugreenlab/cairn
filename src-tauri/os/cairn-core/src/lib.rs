//! Cairn Core provides Cairn's publishable domain model plus a narrow set of
//! stable, data-oriented operations.
//!
//! The default public surface is intentionally small. Host/runtime wiring used by
//! the desktop app and server is available only through the `internal-api`
//! feature, via the unstable `internal` module, and is explicitly unstable.

// The layout of the deepest test futures (a notice fanned out through job
// writers that each refresh run-queue activity) exceeds the default 128.
#![recursion_limit = "256"]

// The unit tests are written against the `test-utils` surface, and the crate
// deliberately does not enable it on itself through a dev-dependency: that
// would make this test unit wait for a second compile of the library.
#[cfg(all(test, not(feature = "test-utils")))]
compile_error!(
    "cairn-core's tests need `--features test-utils`; `bun run test:rust -p cairn-core` adds it"
);

// ── Domain operations ──────────────────────────────────
pub mod action_configs;
pub mod action_runs;
pub mod address_read;
pub mod archival;
pub mod artifacts;
pub mod attachments;
pub mod authorization;
pub mod backup;
pub mod browser_network;
pub mod browsers;
pub mod buckets;
pub mod camps;
pub mod channels;
pub mod companion_projection;
pub mod config_disables;
pub mod db_browser;
pub mod issues;
pub mod jobs;
pub mod judgment;
pub mod labels;
pub mod merge_requests;
pub mod messages;
pub mod navigation;
pub mod notifications;
pub mod object_storage;
pub mod operator;
pub mod operator_requests;
pub mod pages;
pub mod posts;
pub mod pressure;
pub mod previews;
pub mod projects;
pub mod publications;
pub mod storage_settings;
// The detached rebuild consumer and its kernel trust checks are macOS-only;
// Unix builds keep the reader available for fixture tests, never dispatch it.
#[cfg(any(target_os = "macos", all(test, target_os = "linux")))]
pub mod rebuilds;
pub mod runs;
pub mod runtime;
pub mod scratch;
pub mod search;
pub mod sessions;
pub mod standing_grants;
pub use cairn_symbols::symbols;
pub mod execution_outputs;
pub mod tenets;
pub mod threads;
pub mod todos;
pub mod token_meters;
pub mod turns;
pub mod updates;
pub mod web_providers;
pub mod workflow_journal;
pub mod workflow_progress;

// ── Stable public operations ───────────────────────────
pub use backends::SessionStart;
pub use resource_support::paging::ReadLimits;

pub mod condition;
pub mod deadline;
pub mod security;
pub mod transitions;

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(any(test, feature = "test-utils"))]
pub mod log_capture;

#[cfg(any(test, feature = "test-utils"))]
mod stack_headroom;

// ── Stable data/config surface ─────────────────────────
pub mod error;
pub use error::CairnError;

pub mod account;
pub mod agents;
pub mod api;
pub mod approvals_client;
pub mod config;
pub mod credentials;
pub mod diff;
pub mod docs;
pub mod github;
pub mod identity;
pub mod ingress;
// `models` and `db_records` descend into cairn-db (with the storage engine);
// re-exported here at their original crate paths so `crate::models` and
// `crate::db_records` consumers compile unchanged. `storage` keeps a thin core
// facade (src/storage/mod.rs) that globs cairn-db's storage and hosts the
// core-only team-sync loop.
pub use cairn_db::models;
pub mod output_schemas;
pub mod references;
pub mod responses;
pub mod routes;
pub mod runtime_admission;
pub mod skills;
pub mod system_prompt;
mod text_edits;
pub(crate) mod text_template;
pub mod transcripts;
pub mod upstream_contributions;

// ── Internal implementation modules ────────────────────
mod agent_process;
mod backends;
mod build_center;
mod callback;
mod clock;
mod db;
mod dev_instances;
mod durable_content;
mod duration;
pub(crate) mod fleet;
mod gateway;
mod repeat_report;
mod row_writes;
pub use cairn_db::db_records;
mod effects;
mod embeddings;
mod env;
pub mod execution;
mod git;
mod jj;
mod library;
mod markdown_frontmatter;
mod node_scratch;
mod node_segments;
mod notify;
mod orchestrator;
mod project_services;
pub(crate) mod resource_notices;
mod resource_support;
mod resume_timing;
mod services;
mod storage;
mod surface_ports;
#[cfg(any(test, feature = "test-utils"))]
pub mod surface_testing;
mod vcs_maintenance;
mod voice;
mod workspace;

// Cross-engine parity tests comparing the fff worktree index (cairn-symbols)
// against this crate's canonical ripgrep walk. Only cairn-core sees both
// engines, so the comparison is anchored here rather than in cairn-symbols.

/// Unstable app-facing API used by Cairn host crates.
///
/// This surface exists so the desktop app and server can share runtime wiring
/// without making those implementation details part of the default semver
/// contract for published `cairn-core` releases.
#[cfg(feature = "internal-api")]
pub mod internal;

mod workflow_host;

mod attention_host;
