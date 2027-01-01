use cairn_common::protocol::CallbackRequest;
use cairn_domain::NarrowMemoryClass;
use futures_util::future::BoxFuture;

use super::callback_sink::CallbackSink;

pub type RecordCheckInterruptions = for<'a> fn(
    &'a cairn_core_base::storage::LocalDb,
    &'a cairn_core_base::storage::check_lane_adoptions::Claim,
    &'a [String],
) -> BoxFuture<'a, Result<(), String>>;

pub trait DeclaredCheckPolicy: Send + Sync {
    fn declares(&self, command: &str) -> bool;
    fn narrow_memory_class(&self) -> Option<NarrowMemoryClass>;
}

pub trait ResidencyHost: Send + Sync {
    fn validate_resident_start(
        &self,
        process: &cairn_common::executor_protocol::ResidentProcessSpec,
    ) -> Result<(), String>;

    fn issue_object_route(
        &self,
        request: &cairn_common::executor_protocol::CellRequest,
        executor_id: &str,
        generation: u64,
        routes: &mut Vec<cairn_common::executor_protocol::ObjectMirrorRoute>,
    ) -> Option<cairn_core_base::object_plane::PendingObjectRoute>;

    fn dispatch_config(&self) -> Result<cairn_config::fleet::FleetConfig, String>;
    fn local_database(&self) -> std::sync::Arc<cairn_db::storage::LocalDb>;
    fn object_plane(&self) -> std::sync::Arc<cairn_core_base::object_plane::ObjectPlaneState>;
    fn object_source_store(&self, path: &std::path::Path) -> std::path::PathBuf;
    fn build_service_client_env(&self) -> Vec<(String, String)>;

    fn project_checkout<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<(Option<String>, String), String>>;

    fn unsealed_project_policy<'a>(
        &'a self,
        project_id: &'a str,
        check_lane: bool,
    ) -> BoxFuture<'a, Result<cairn_config::project_settings::ExecutionProjectPolicy, String>>;
}

pub trait FleetHost: CallbackSink {
    fn fleet(&self) -> &crate::Fleet<()>;

    fn residency(&self) -> &dyn ResidencyHost;

    fn runner_callback_url(&self) -> String;

    fn runner_secret(&self) -> Option<String>;

    fn resident_repl_slugs(&self, job_id: &str) -> Vec<String>;

    fn retain_for_dispatch(&self) -> Box<dyn FleetHost>;

    fn prepare_scratch_grant<'a>(
        &'a self,
        grant: &'a mut cairn_common::executor_protocol::NodeScratchGrant,
        peer: cairn_common::executor_protocol::PeerProtocol,
        preserve_head: bool,
    ) -> BoxFuture<'a, Result<(), (cairn_common::executor_protocol::HeldScratchFailure, String)>>;
    fn record_operator_grant<'a>(
        &'a self,
        attempt: &'a str,
        claim: &'a str,
        at: i64,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn clear_unsent_operator_grant<'a>(
        &'a self,
        attempt: &'a str,
        claim: &'a str,
        at: i64,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn jj_environment(&self) -> cairn_core_base::jj::JjEnv;

    fn owning_project_db<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<std::sync::Arc<cairn_db::storage::LocalDb>, String>>;

    fn check_queue_registered<'a>(
        &'a self,
        _project: &'a str,
        _physical: &'a crate::RequestIdentity,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn mark_superseded_check_request<'a>(
        &'a self,
        project_id: &'a str,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn annotate_placement_refusal<'a>(
        &'a self,
        outcome: &'a mut cairn_common::executor_protocol::CellOutcome,
    ) -> BoxFuture<'a, ()>;

    fn output_access(&self) -> cairn_core_base::execution_outputs::OutputAccess<'_>;

    fn run_reach<'a>(
        &'a self,
        request: &'a CallbackRequest,
    ) -> BoxFuture<'a, Result<Option<cairn_domain::AgentReach>, String>>;

    fn declared_checks<'a>(
        &'a self,
        project_id: &'a str,
        cwd: &'a str,
    ) -> BoxFuture<'a, Box<dyn DeclaredCheckPolicy>>;
}

pub const GRANT_BINDING_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Debug)]
pub enum GrantBindingError {
    Retry(String),
    Permanent(String),
}

pub trait GrantBinding: Send + Sync {
    fn set_waiting(&self, reason: String) -> BoxFuture<'_, ()>;
    fn record_claim(&self, reservation: &cairn_common::executor_protocol::ResourceReservation);
    fn bind_at_grant<'a>(
        &'a self,
        request: &'a mut cairn_common::executor_protocol::CellRequest,
    ) -> BoxFuture<'a, Result<(), GrantBindingError>>;
    fn grant_binding_budget(&self) -> BoxFuture<'_, ()>;
    fn discard_ungranted(&self) -> BoxFuture<'_, Result<(), String>>;
    fn accept_grant(&self);
    fn record_release(&self, alone_waited_ms: Option<u64>);
}

#[derive(Clone, Copy)]
pub enum FleetFactsChange<'a> {
    Executor(&'a str),
    Drains,
}
