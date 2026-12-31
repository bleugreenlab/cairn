// WHY: the deepest test futures (a notice fanned out through job writers that
// each refresh run-queue activity) exceed the default limit of 128.
#![recursion_limit = "256"]

// WHY: the crate deliberately does not enable `test-utils` on itself through a
// dev-dependency; that would make this test unit wait for a second library compile.
#[cfg(all(test, not(feature = "test-utils")))]
compile_error!(
    "cairn-core's tests need `--features test-utils`; `bun run test:rust -p cairn-core` adds it"
);

pub mod action_configs;
pub mod action_runs;
pub mod address_read;
pub mod artifacts;
pub mod authorization;
pub mod backup;
mod bucket_host;
#[cfg(any(test, feature = "test-utils"))]
pub mod bucket_testing;
pub mod channels;
pub mod companion_projection;
pub mod ended_jobs;
pub mod issues;
pub mod jobs;
pub mod merge_requests;
pub mod messages;
pub mod notifications;
pub mod object_storage;
pub mod operator_requests;
pub mod posts;
pub mod pressure;
pub mod previews;
pub mod project_notice;
pub mod projects;
pub mod storage_settings;
// WHY: the detached rebuild consumer and its kernel trust checks are macOS-only;
// Linux keeps the reader only for fixture tests and never dispatches it.
#[cfg(any(target_os = "macos", all(feature = "test-utils", target_os = "linux")))]
pub mod rebuilds;
pub mod runs;
pub mod runtime;
pub mod scratch;
pub mod sessions;
pub mod standing_grants;
pub use cairn_symbols::symbols;
#[doc(hidden)]
#[doc(hidden)]
pub mod checks_host;
#[cfg(test)]
mod execution_output_tests;
pub mod teardown;
pub mod tenet_host;
pub mod threads;
pub mod todos;
pub mod token_meters;
pub mod tools;
pub mod turns;
pub mod updates;
pub mod web_providers;
pub mod workflow_journal;
pub mod workflow_progress;

pub use backends::SessionStart;
pub use resource_support::paging::ReadLimits;

pub mod condition;
pub mod deadline;
pub mod security;
pub mod transitions;

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(any(test, feature = "test-utils"))]
pub use cairn_common::log_capture;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod stack_headroom;

pub mod error;
pub use error::CairnError;

pub mod agents;
pub mod approvals_client;
pub mod config;
pub mod credentials;
pub mod docs;
pub mod github;
pub mod ingress;
pub mod installation_move;
pub mod linear;
pub use cairn_db::models;
pub mod output_schemas;
pub mod references;
pub mod responses;
pub mod roadmaps;
pub mod routes;
pub mod runtime_admission;
pub mod system_prompt;
pub mod transcripts;
pub mod upstream;

mod agent_process;
mod backends;
mod build_center;
mod callback;
mod clock;
mod dev_instances;
mod durable_content;
pub(crate) mod fleet;
mod gateway;
mod inference_port;
mod judgment_host;
pub mod startup;
pub use cairn_db::db_records;
mod effects;
mod env;
pub mod execution;
mod library;
mod markdown_frontmatter;
mod node_scratch;
mod node_segments;
mod notify;
mod orchestrator;
mod project_services;
mod publication_port;
#[doc(hidden)]
pub mod resource_notices;
mod resource_support;
mod resume_timing;
mod search_port;
mod surface_ports;
#[cfg(any(test, feature = "test-utils"))]
pub mod surface_testing;
mod vcs_maintenance;
mod workspace;

#[cfg(feature = "internal-api")]
pub mod internal;

mod workflow_host;

#[doc(hidden)]
pub mod attention_host;
