use super::*;
use cairn_common::executor_protocol::RemotePlatform;
use cairn_config::fleet::MachineServicesConfig;
use cairn_config::mcp_tools::McpToolDef;
use cairn_fleet::project_services::machine::{facade_for, MachineSource};

#[doc(hidden)]
pub fn attached_machines(orch: &Orchestrator) -> Vec<MachineView> {
    orch.fleet
        .attached_machines(cairn_fleet::unix_time_ms())
        .into_iter()
        .map(|machine| {
            let capabilities = &machine.advertisement.capabilities;
            MachineView {
                target: RemotePlatform::from_os_arch(&capabilities.os, &capabilities.arch)
                    .map(|platform| platform.target().to_string()),
                installed: capabilities.machine_services.clone(),
                floors_service_residents: capabilities.credential_floor_service_residents,
                name: machine.name,
            }
        })
        .collect()
}

pub(crate) fn attached_now(orch: &Orchestrator) -> Vec<MachineView> {
    supervisor(orch).host().machines(orch)
}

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

#[doc(hidden)]
pub async fn apply_machine_services(orch: &Orchestrator, reason: &str) {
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

pub(crate) fn spawn_apply(orch: &Orchestrator, reason: &'static str) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let orch = orch.clone();
    cairn_common::task::spawn(async move { apply_machine_services(&orch, reason).await });
}
