//! Machine services: a pack's native service, run as one cell of the services
//! supervisor on each machine the fleet row (`buildSlots.machineServices`)
//! selects it on.
//!
//! Everything that is a service's lifecycle stays the supervisor's: the cell,
//! its generations, the crash window, backoff and `failed`, the lease, the log.
//! What is particular to a machine service lives here:
//!
//! - its source, [`MachineSource`]: the pack's declaration plus what this one
//!   machine runs (the operator's override, or the pack artifact the executor
//!   installed), hashed together so a bump or a new override is a rolling
//!   replace;
//! - [`apply_machine_services`], which turns "the row, the installed packs, the
//!   attached machines or their installed artifacts may have changed" into
//!   starts, replacements and drains, as `apply_source` does for a project;
//! - the probe, which says whether the resident is ready, and why not;
//! - the facade, through which the MCP gateway reaches an `mcp-stdio`
//!   resident's stdio, and which the cell owns, so there is one per instance;
//! - the instance set, which every surface reads state from. State is derived
//!   here, live, and never stored.

use super::*;
use cairn_common::executor_protocol::RemotePlatform;
use cairn_config::fleet::MachineServicesConfig;
use cairn_fleet::project_services::machine::{facade_for, MachineSource, McpToolDef};

/// The machines attached to this runner now.
pub(crate) fn attached_machines(orch: &Orchestrator) -> Vec<MachineView> {
    orch.fleet
        .inspect_executors(cairn_fleet::unix_time_ms())
        .into_iter()
        .map(|executor| {
            let capabilities = &executor.health.advertisement.capabilities;
            MachineView {
                target: RemotePlatform::from_os_arch(&capabilities.os, &capabilities.arch)
                    .map(|platform| platform.target().to_string()),
                installed: capabilities.machine_services.clone(),
                floors_service_residents: capabilities.credential_floor_service_residents,
                name: executor.name,
            }
        })
        .collect()
}

/// The machines attached now, through the host every instance is derived from.
pub(crate) fn attached_now(orch: &Orchestrator) -> Vec<MachineView> {
    supervisor(orch).host().machines(orch)
}

/// Open the source a machine service cell reads: the pack's declaration as
/// this machine runs it.
pub(super) fn open_source(
    orch: &Orchestrator,
    packs: Vec<(String, Arc<dyn ServiceSource>)>,
    pack: &str,
    machine: &str,
) -> Result<Arc<dyn ServiceSource>, String> {
    let base = packs
        .into_iter()
        .find(|(id, _)| id == pack)
        .map(|(_, source)| source)
        .ok_or_else(|| format!("the pack {pack} is not installed"))?;
    Ok(Arc::new(MachineSource {
        pack: pack.to_string(),
        machine: machine.to_string(),
        row: crate::config::settings::load_fleet(&orch.config_dir).machine_services,
        view: supervisor(orch)
            .host()
            .machines(orch)
            .into_iter()
            .find(|view| view.name == machine),
        base,
    }))
}

pub(crate) async fn apply_machine_services(orch: &Orchestrator, reason: &str) {
    cairn_fleet::project_services::machine::apply(orch, reason).await;
}

#[async_trait]
impl cairn_fleet::project_services::machine::MachineServiceHost for Orchestrator {
    fn machine_service_supervisor(&self) -> &ServiceSupervisor {
        supervisor(self)
    }

    fn selected_machine_services(&self) -> MachineServicesConfig {
        crate::config::settings::load_fleet(&self.config_dir).machine_services
    }

    fn machine_selection_and_enrollment(&self) -> (MachineServicesConfig, Vec<String>) {
        let fleet = crate::config::settings::load_fleet(&self.config_dir);
        let names = fleet
            .remote_executors
            .keys()
            .map(|executor_id| crate::fleet::management::public_name(self, executor_id))
            .collect();
        (fleet.machine_services, names)
    }

    fn describe_machine_setter(&self, setter: Option<&cairn_config::fleet::SetBy>) -> String {
        crate::fleet::management::describe_setter(setter)
    }

    fn emit_machine_service_state_change(&self) {
        self.emit_machine_service_change();
    }

    async fn close_machine_service_stream(&self, key: &str) {
        if let Some(gateway) = self.mcp_gateway() {
            gateway.close_placed(key).await;
        }
    }

    async fn list_machine_service_tools(
        &self,
        cell: &Arc<Cell>,
    ) -> Option<Result<Vec<McpToolDef>, String>> {
        let gateway = self.mcp_gateway()?;
        let facade = facade_for(self, cell)?;
        Some(
            gateway
                .list_placed_tools(facade)
                .await
                .map(|catalog| catalog.tools)
                .map_err(|error| error.to_string()),
        )
    }
}

/// Run [`apply_machine_services`] on its own task, from code that is not
/// async or must not wait on placement.
pub(crate) fn spawn_apply(orch: &Orchestrator, reason: &'static str) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let orch = orch.clone();
    cairn_common::task::spawn(async move { apply_machine_services(&orch, reason).await });
}
