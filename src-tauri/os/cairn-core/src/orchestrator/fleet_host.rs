use cairn_common::protocol::CallbackRequest;
use cairn_domain::NarrowMemoryClass;
use cairn_fleet::handle::DispatchFleetInternal as _;
use cairn_fleet::handle::ResidencyRoutesFleetExt as _;
use cairn_fleet::handle::SelectionFleetInternal as _;
use futures_util::future::BoxFuture;

use crate::authorization::fence;
use crate::runs::batches::sandbox_policy::DeclaredChecks;
use cairn_fleet::host::{DeclaredCheckPolicy, FleetHost, ResidencyHost};

use super::Orchestrator;

impl DeclaredCheckPolicy for DeclaredChecks {
    fn declares(&self, command: &str) -> bool {
        DeclaredChecks::declares(self, command)
    }

    fn narrow_memory_class(&self) -> Option<NarrowMemoryClass> {
        DeclaredChecks::narrow_memory_class(self)
    }
}

impl FleetHost for Orchestrator {
    fn fleet(&self) -> &cairn_fleet::Fleet {
        &self.fleet
    }

    fn runner_callback_url(&self) -> String {
        crate::fleet::residency::runner_callback_url(self)
    }

    fn runner_secret(&self) -> Option<String> {
        self.mcp_auth.get_secret_for_mcp().ok()
    }

    fn resident_repl_slugs(&self, job_id: &str) -> Vec<String> {
        self.repl_state.resident_slugs(job_id)
    }

    fn residency(&self) -> &dyn ResidencyHost {
        self.residency_ports.as_ref()
    }

    fn retain_for_dispatch(&self) -> Box<dyn FleetHost> {
        Box::new(self.clone())
    }

    fn prepare_scratch_grant<'a>(
        &'a self,
        grant: &'a mut cairn_common::executor_protocol::NodeScratchGrant,
        peer: cairn_common::executor_protocol::PeerProtocol,
        preserve_head: bool,
    ) -> BoxFuture<'a, Result<(), (cairn_common::executor_protocol::HeldScratchFailure, String)>>
    {
        Box::pin(crate::node_scratch::prepare_grant(
            self,
            grant,
            peer,
            preserve_head,
        ))
    }

    fn record_operator_grant<'a>(
        &'a self,
        attempt: &'a str,
        claim: &'a str,
        at: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(crate::operator_requests::resolution::mark_granted(
            self, attempt, claim, at,
        ))
    }

    fn clear_unsent_operator_grant<'a>(
        &'a self,
        attempt: &'a str,
        claim: &'a str,
        at: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(crate::operator_requests::resolution::clear_unsent_mark(
            self, attempt, claim, at,
        ))
    }

    fn jj_environment(&self) -> cairn_core_base::jj::JjEnv {
        cairn_core_base::jj::environment(&self.jj_binary_path, &self.config_dir)
    }

    fn owning_project_db<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<std::sync::Arc<cairn_db::storage::LocalDb>, String>> {
        Box::pin(async move {
            cairn_core_base::routing::owning_db_for_project(&self.db, project_id)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn mark_superseded_check_request<'a>(
        &'a self,
        project_id: &'a str,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let db = self.owning_project_db(project_id).await?;
            crate::execution::checks::requests::mark_superseded_at_dispatch(self, &db, request_id)
                .await
        })
    }

    fn check_queue_registered<'a>(
        &'a self,
        project: &'a str,
        physical: &'a cairn_fleet::RequestIdentity,
    ) -> BoxFuture<'a, ()> {
        // WHY: The main observation sweep can miss a placement not yet registered. Reading
        // committed evidence after registration closes that window before a new queue offer.
        Box::pin(
            self.parked_review_lanes
                .reconcile(self, project, Some(physical)),
        )
    }

    fn annotate_placement_refusal<'a>(
        &'a self,
        outcome: &'a mut cairn_common::executor_protocol::CellOutcome,
    ) -> BoxFuture<'a, ()> {
        Box::pin(crate::resource_notices::annotate_refusal(self, outcome))
    }

    fn output_access(&self) -> cairn_core_base::execution_outputs::OutputAccess<'_> {
        Orchestrator::output_access(self)
    }

    fn run_reach<'a>(
        &'a self,
        request: &'a CallbackRequest,
    ) -> BoxFuture<'a, Result<Option<cairn_domain::AgentReach>, String>> {
        Box::pin(async move {
            Ok(fence::resolve_run_reach(self, request)
                .await?
                .map(|(_, reach)| reach))
        })
    }

    fn declared_checks<'a>(
        &'a self,
        project_id: &'a str,
        cwd: &'a str,
    ) -> BoxFuture<'a, Box<dyn DeclaredCheckPolicy>> {
        Box::pin(async move {
            Box::new(DeclaredChecks::load(self, project_id, cwd).await)
                as Box<dyn DeclaredCheckPolicy>
        })
    }
}

#[derive(Clone)]
pub struct ResidencyPorts {
    pub(crate) fleet: cairn_fleet::Fleet,
    pub(super) db: std::sync::Arc<cairn_core_base::db::DbState>,
    pub(super) config_dir: std::path::PathBuf,
    pub(super) mcp_auth: std::sync::Arc<crate::callback::auth::McpAuthState>,
    pub(super) object_plane: std::sync::Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    pub(super) object_grant_signer: std::sync::Arc<super::object_plane::grant_signer::GrantSigner>,
    pub(super) anon_device_manager: std::sync::Arc<cairn_core_base::account::AnonDeviceManager>,
    pub(super) build_service_runtime: std::sync::Arc<
        std::sync::Mutex<
            std::collections::HashMap<String, super::build_services::BuildServiceRuntimeDiagnostic>,
        >,
    >,
    pub(super) runtime: Option<tokio::runtime::Handle>,
}

impl ResidencyPorts {
    pub(crate) fn replicate_object_commit(
        &self,
        repository: &cairn_common::executor_protocol::RepositoryIdentity,
        commit: &str,
    ) {
        self.fleet.schedule_object_replication(
            &self.object_plane,
            self.runtime.as_ref(),
            repository,
            commit,
        );
    }
}

impl ResidencyHost for ResidencyPorts {
    fn validate_resident_start(
        &self,
        process: &cairn_common::executor_protocol::ResidentProcessSpec,
    ) -> Result<(), String> {
        cairn_fleet::residency::refuse_runner_secret_in_start(
            process,
            self.mcp_auth.get_secret_for_mcp().ok().as_deref(),
        )
    }

    fn issue_object_route(
        &self,
        request: &cairn_common::executor_protocol::CellRequest,
        executor_id: &str,
        generation: u64,
        routes: &mut Vec<cairn_common::executor_protocol::ObjectMirrorRoute>,
    ) -> Option<cairn_core_base::object_plane::PendingObjectRoute> {
        super::object_plane::mint_object_routes(
            super::object_plane::ObjectRouteIssuer {
                fleet: &self.fleet,
                plane: &self.object_plane,
                signer: &self.object_grant_signer,
                principal: &|| cairn_common::identity::PrincipalRef::Machine {
                    device_id: self.anon_device_manager.device_id(),
                },
                replicate: &|repository, commit| self.replicate_object_commit(repository, commit),
            },
            request,
            executor_id,
            generation,
            routes,
        )
    }

    fn dispatch_config(&self) -> Result<cairn_config::fleet::FleetConfig, String> {
        cairn_config::settings::read_fleet_strict(&self.config_dir)
    }

    fn local_database(&self) -> std::sync::Arc<cairn_db::storage::LocalDb> {
        self.db.local.clone()
    }

    fn object_plane(&self) -> std::sync::Arc<cairn_core_base::object_plane::ObjectPlaneState> {
        self.object_plane.clone()
    }

    fn object_source_store(&self, path: &std::path::Path) -> std::path::PathBuf {
        cairn_core_base::jj::project_store_dir(&self.config_dir, path)
    }

    fn build_service_client_env(&self) -> Vec<(String, String)> {
        let mut env: Vec<_> = super::build_services::cell_build_service_client_env(
            &self.config_dir,
            &self.build_service_runtime,
        )
        .into_iter()
        .collect();
        env.sort();
        env
    }

    fn project_checkout<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<(Option<String>, String), String>> {
        Box::pin(async move {
            cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&self.db, project_id)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn unsealed_project_policy<'a>(
        &'a self,
        project_id: &'a str,
        check_lane: bool,
    ) -> BoxFuture<'a, Result<cairn_config::project_settings::ExecutionProjectPolicy, String>> {
        Box::pin(async move {
            let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
                &self.db.local,
                &self.config_dir,
                project_id,
            )
            .await
            .map_err(|error| cairn_fleet::eligibility::project_config_refusal(&error))?;
            // WHY: A Workspace verdict uses the configuration sealed when it was planned,
            // never whatever the operator has at HEAD when the executor is ready.
            if context.is_workspace() && check_lane {
                return Err(cairn_fleet::Fleet::UNSEALED_WORKSPACE_CHECK.into());
            }
            context
                .live_config(&self.config_dir)
                .and_then(|live| live.execution_policy())
                .map_err(|error| cairn_fleet::eligibility::project_config_refusal(&error))
        })
    }
}

use cairn_common::executor_protocol::{
    ResidencyAcquireRequest, ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult,
};
use cairn_fleet::lease_residency::{LeaseResidency, ResidentSubscriber, ResidentSubscriptionGuard};
use cairn_fleet::placement::PlacementRefusal;
use cairn_fleet::residency;

impl LeaseResidency for ResidencyPorts {
    fn acquire(
        &self,
        request: ResidencyAcquireRequest,
        fenced_spawn: bool,
        log_failure: bool,
    ) -> BoxFuture<'_, Result<ResidencyFence, PlacementRefusal>> {
        Box::pin(residency::acquire_service_residency(
            &self.fleet,
            self,
            request,
            fenced_spawn,
            log_failure,
        ))
    }

    fn operate(&self, operation: ResidencyOperation) -> BoxFuture<'_, ResidencyResult> {
        Box::pin(self.fleet.operate_residency(self, operation))
    }

    fn renew<'a>(&'a self, fence: &'a ResidencyFence) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(residency::renew_with_ports(&self.fleet, self, fence))
    }

    fn release<'a>(&'a self, fence: &'a ResidencyFence) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(residency::release_with_ports(&self.fleet, self, fence))
    }

    fn stop<'a>(
        &'a self,
        fence: &'a ResidencyFence,
        process_key: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(residency::stop_with_ports(
            &self.fleet,
            self,
            fence,
            process_key,
        ))
    }

    fn service_holders(&self) -> Vec<ResidencyHolder> {
        self.fleet.service_holders()
    }

    fn live_processes(&self, holder: &ResidencyHolder) -> Option<(ResidencyFence, Vec<String>)> {
        self.fleet.live_processes_of(holder)
    }

    fn route_executor(&self, holder: &ResidencyHolder) -> Option<String> {
        self.fleet.residency_route_executor(holder)
    }

    fn executor_name(&self, executor_id: &str) -> String {
        self.fleet.executor_name_for_text(executor_id)
    }

    fn take_eviction(&self, holder: &ResidencyHolder) -> bool {
        self.fleet.take_environment_eviction(holder).is_some()
    }

    fn home_refusal(&self, holder: &ResidencyHolder, fenced_spawn: bool) -> Option<String> {
        self.fleet.home_refusing_resident(holder, fenced_spawn)
    }

    fn machine_lost(&self, machine: &str) -> bool {
        self.fleet.machine_lost_past_grace(machine)
    }

    fn wait_for_machine<'a>(&'a self, machine: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(self.fleet.wait_for_named_executor(machine))
    }

    fn subscribe(&self, subscriber: ResidentSubscriber) -> Box<dyn ResidentSubscriptionGuard> {
        Box::new(self.fleet.subscribe_resident_process_events(subscriber))
    }
}

impl cairn_fleet::project_services::runs::BatchStopHost for Orchestrator {
    fn claimed(&self, request_id: &str) -> bool {
        self.fleet.claimed_executor_of(request_id).is_some()
    }

    fn unplaced_wait(&self, request_id: &str) -> Option<String> {
        self.fleet.unplaced_wait(request_id)
    }

    fn cancel(&self, request_id: &str) {
        self.cancel_cell_request(request_id);
    }
}
