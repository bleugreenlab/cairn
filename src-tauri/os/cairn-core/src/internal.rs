#[cfg(feature = "test-utils")]
pub fn workflow_runtime(
    orch: &crate::orchestrator::Orchestrator,
) -> cairn_workflow::runtime::WorkflowRuntime {
    crate::workflow_host::runtime(orch)
}

#[cfg(feature = "test-utils")]
pub fn resume_parent_after_task_completion(
    orch: &crate::orchestrator::Orchestrator,
    child_job_id: &str,
) -> Result<(), String> {
    crate::execution::delegation::resume_suspended_parent_after_task_completion(orch, child_job_id)
}

#[cfg(feature = "test-utils")]
pub mod execution_testing {
    use crate::execution::checkpoints::ConfirmError;
    use crate::execution::gates::sweep::{ConnRelease, ReleaseCause};
    use crate::execution::jobs::GoalIntent;
    use crate::orchestrator::Orchestrator;
    use cairn_core_base::storage::{DbResult, LocalDb, TrackedConnection};

    pub fn record_goal_intent(
        orch: &Orchestrator,
        job_id: &str,
        intent: GoalIntent,
    ) -> Result<(), String> {
        crate::execution::jobs::record_goal_intent_attributed(orch, job_id, intent, None)
    }

    pub fn apply_goal_intent_at_launch(
        orch: &Orchestrator,
        run_id: &str,
        native_goal: &cairn_models::interface::session::NativeGoal,
        control: &mut dyn crate::agent_process::process::SessionControl,
    ) -> Result<(), String> {
        crate::backends::codex::apply_goal_intent_at_launch(orch, run_id, native_goal, control)
    }

    pub async fn confirm_artifact(
        orch: &Orchestrator,
        db: &LocalDb,
        job_id: &str,
    ) -> Result<crate::models::Artifact, ConfirmError> {
        crate::execution::checkpoints::confirm_artifact(orch, db, job_id, None, None).await
    }

    pub async fn release_conn(
        conn: &TrackedConnection,
        defaults: &dyn cairn_workflow::advancement::ProjectDefaultBranches,
        execution_id: &str,
        now: i64,
        cause: &ReleaseCause,
    ) -> DbResult<bool> {
        crate::execution::gates::sweep::release_conn(conn, defaults, execution_id, now, cause)
            .await
            .map(|release| matches!(release, ConnRelease::Released(_)))
    }
}

#[cfg(feature = "test-utils")]
pub use crate::judgment_host::testing as judgment_host_testing;

#[cfg(feature = "test-utils")]
pub mod stack_headroom {
    pub use crate::stack_headroom::*;
}

pub mod node_scratch {
    pub use crate::node_scratch::*;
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

    pub async fn default_version_landed(
        orch: &crate::orchestrator::Orchestrator,
        project_id: &str,
    ) -> Result<(String, Option<i64>), String> {
        crate::operator_requests::fenced_command::declared::default_version_landed(orch, project_id)
            .await
    }
}

pub mod build_center {
    pub use crate::build_center::*;
}

pub mod agent_process {
    pub use crate::agent_process::*;
}

pub mod backends {
    pub use crate::backends::*;

    #[cfg(feature = "test-utils")]
    pub fn cairn_servers(
        server: &cairn_models::session::mcp::McpServer,
    ) -> cairn_models::session::mcp::McpServers {
        crate::backends::cairn_servers(server)
    }
}

pub mod security {
    pub use crate::security::*;
}

pub mod fleet {
    pub use crate::fleet::*;
}

pub mod machine_service_launches {
    pub use crate::project_services::launches::{record_gateway_spawn, MachineServiceLaunch};
    pub use cairn_sandbox::Confinement;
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

pub mod env {
    pub use crate::env::*;
}

pub mod execution {
    pub use crate::execution::*;

    pub async fn seal_workspace_command(
        orch: &crate::orchestrator::Orchestrator,
        db: &cairn_core_base::storage::LocalDb,
        project_id: &str,
        object_repository: &std::path::Path,
        commit: &str,
    ) -> Result<Option<cairn_common::executor_protocol::WorkspaceCheckConfig>, String> {
        crate::execution::checks::seal_workspace_command(
            orch,
            db,
            project_id,
            object_repository,
            commit,
        )
        .await
    }

    pub async fn observed_lint_verdict_conn(
        conn: &cairn_core_base::storage::TrackedConnection,
        project_id: &str,
        check_name: &str,
        input_hash: &str,
        observation: &str,
    ) -> cairn_core_base::storage::DbResult<Option<checks_status::VerdictState>> {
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

pub mod messages {
    pub use crate::messages::{client_inbox, delivery, send, side_channel, transcript};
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
    pub use crate::orchestrator::settings::sandbox_deny_read_paths;
    pub use crate::orchestrator::*;
}

pub mod inference_port {
    pub use crate::inference_port::*;
}

pub mod publication_port {
    pub use crate::publication_port::*;
}

pub mod search_port {
    pub use crate::search_port::*;
}

#[cfg(feature = "test-utils")]
pub mod filing_receipt_testing {
    pub use crate::issues::filing_receipt::{
        query_text, select, Gate, QueryForm, DEPTH, MAX_SHOWN,
    };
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

pub mod threads {
    pub async fn thread_id_for_coordinate_conn(
        conn: &cairn_core_base::storage::TrackedConnection,
        project_key: &str,
        home: &cairn_uri::ThreadHome,
    ) -> cairn_core_base::storage::DbResult<String> {
        crate::threads::thread_id_for_coordinate_conn(conn, project_key, home).await
    }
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

pub mod workspace {
    pub use crate::workspace::*;
}
