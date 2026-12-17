//! Unstable host-facing runtime surface for Cairn's first-party apps.
//!
//! This module is gated behind the non-default `internal-api` feature and is not
//! part of the intended semver contract for third-party consumers. The
//! resource, callback, and pull-request hosts and the transport composition
//! root use it to call engine-owned operations.
//!
//! Preserve the engine's module names here so ownership is visible at each
//! call site. Export only what host crates use. Keep values and state that
//! belong exclusively to a host in that host, and expose private engine
//! state through narrowly scoped operations rather than fields.
//!
//! Rust does not let a private module be re-exported by name. Each wrapper
//! exposes that module's public items without publishing the implementation
//! module itself as part of the default interface.

/// Build the real host adapter for integration tests of workflow reduction.
#[cfg(feature = "test-utils")]
pub fn workflow_runtime(
    orch: &crate::orchestrator::Orchestrator,
) -> cairn_workflow::runtime::WorkflowRuntime {
    crate::workflow_host::runtime(orch)
}

/// Settle a finished delegated child into its spawner, as the child's own
/// completion does, for integration tests of what that completion wakes.
#[cfg(feature = "test-utils")]
pub fn resume_parent_after_task_completion(
    orch: &crate::orchestrator::Orchestrator,
    child_job_id: &str,
) -> Result<(), String> {
    crate::execution::delegation::resume_suspended_parent_after_task_completion(orch, child_job_id)
}

/// The one stack budget every headroom guard runs its path within.
#[cfg(feature = "test-utils")]
pub mod stack_headroom {
    pub use crate::stack_headroom::*;
}

pub mod account {
    pub use crate::account::*;
}

pub mod node_scratch {
    pub use crate::node_scratch::*;
}

pub mod repeat_report {
    pub use crate::repeat_report::*;
}

pub mod transcripts {
    pub use crate::transcripts::*;
}

pub mod companion_projection {
    pub use crate::companion_projection::*;
}

pub mod authorization {
    pub use crate::authorization::*;
}

pub mod operator_requests {
    pub use crate::operator_requests::*;
}

pub mod build_center {
    pub use crate::build_center::*;
}

pub mod agent_process {
    pub use crate::agent_process::*;
}

pub mod api {
    pub use crate::api::*;
}

pub mod backends {
    pub use crate::backends::*;
}

pub mod security {
    pub use crate::security::*;
}

pub mod browser_network {
    pub use crate::browser_network::*;
}

pub mod fleet {
    pub use crate::fleet::*;
}

/// What the MCP gateway needs to launch a fleet machine service the way the
/// supervisor resolved it: the confinement to wrap it in, and the record of
/// the launch.
pub mod machine_service_launches {
    pub use crate::project_services::launches::{record_gateway_spawn, MachineServiceLaunch};
    pub use cairn_sandbox::Confinement;
}

pub mod browsers {
    pub use crate::browsers::*;
}

pub mod db {
    pub use crate::db::*;
}

pub mod db_records {
    pub use crate::db_records::*;
}

pub mod dev_instances {
    pub use crate::dev_instances::*;
}

pub mod effects {
    pub use crate::effects::*;
}

pub mod embeddings {
    pub use crate::embeddings::*;
}

pub mod env {
    pub use crate::env::*;
}

pub mod execution {
    pub use crate::execution::*;

    /// Rejudge a cached verdict for a reader with no head of its own.
    /// Non-lint lanes and observations no longer in the cache use the caller's compact verdict.
    pub async fn observed_lint_verdict_conn(
        conn: &crate::storage::TrackedConnection,
        project_id: &str,
        check_name: &str,
        input_hash: &str,
        observation: &str,
    ) -> crate::storage::DbResult<Option<checks_status::VerdictState>> {
        if !lint_baseline::subtracts_base_findings(check_name) {
            return Ok(None);
        }
        let Some(entry) = cache::check_result_for_observation_conn(
            conn,
            project_id,
            check_name,
            input_hash,
            observation,
        )
        .await?
        else {
            return Ok(None);
        };
        let workspace = matches!(
            entry.governing_revision,
            Some(cairn_config::project_source::ConfigRevision::WorkspaceCommit { .. })
        );
        let platforms = vec![check_identity::gating_platform().to_string()];
        Ok(checks_status::judged_row_verdict_conn(
            conn, project_id, check_name, &platforms, entry, None, workspace,
        )
        .await?
        .map(|(_, evidence)| evidence.state()))
    }
}

pub mod issues {
    pub use crate::issues::*;
}

pub mod text_edits {
    pub use crate::text_edits::*;
}

pub mod messages {
    pub use crate::messages::{client_inbox, send, side_channel, transcript};
}

pub mod git {
    pub use crate::git::*;
}

pub mod jj {
    pub use crate::jj::*;
}

pub mod identity {
    pub use crate::identity::*;
}

pub mod jobs {
    pub use crate::jobs::*;
}

pub mod callback {
    pub use crate::callback::*;
}

pub mod gateway {
    pub use crate::gateway::*;
}

pub mod node_segments {
    pub use crate::node_segments::*;
}

pub mod notify {
    pub use crate::notify::*;
}

pub mod orchestrator {
    pub use crate::orchestrator::*;
}

pub use crate::surface_ports::SurfacePorts;
#[cfg(any(test, feature = "test-utils"))]
pub use crate::surface_testing;

pub mod resource_support {
    pub use crate::resource_support::*;
}

pub mod clock {
    pub use crate::clock::*;
}

pub mod durable_content {
    pub use crate::durable_content::*;
}

pub mod duration {
    pub use crate::duration::*;
}

pub mod project_services {
    pub use crate::project_services::*;
}

pub mod resource_notices {
    pub use crate::resource_notices::*;
}

pub mod vcs_maintenance {
    pub use crate::vcs_maintenance::*;
}

pub mod workflow_host {
    pub use crate::workflow_host::*;
}

pub mod library {
    pub use crate::library::*;
}

pub mod runs {
    pub use crate::runs::*;
}

pub mod services {
    pub use crate::services::*;
}

pub mod storage {
    pub use crate::storage::*;
}

pub mod voice {
    pub use crate::voice::*;
}

pub mod workspace {
    pub use crate::workspace::*;
}
