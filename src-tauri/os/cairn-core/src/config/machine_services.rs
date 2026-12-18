use std::collections::BTreeMap;
use std::path::Path;

use cairn_config::fleet::MachineServiceKey;

use super::mcp_servers::{MachineVerdict, McpServerConfig, NotReady};
use super::pack::{self, PackItemKind};
use crate::orchestrator::Orchestrator;
use crate::project_services::supervisor::machine::attached_now;
use cairn_fleet::project_services::declaration::{NativeLaunch, Placement, Transport};
use cairn_fleet::project_services::machine::{self, InstanceState};
use cairn_fleet::project_services::pack_source::declared_machine_service;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceView {
    pub machine: String,
    pub state: InstanceState,
    pub installed_version: Option<String>,
    pub override_command: Option<String>,
    pub set_by: Option<cairn_config::fleet::SetBy>,
    pub provenance: String,
    pub serves_mcp: bool,
    pub fleet: bool,
    pub launch: Option<NativeLaunch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineCandidate {
    pub name: String,
    pub target: Option<String>,
    pub attached: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MachineServiceSnapshot {
    pub instances: BTreeMap<MachineServiceKey, Vec<InstanceView>>,
    pub machines: Vec<MachineCandidate>,
}

impl MachineServiceSnapshot {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn capture(orch: &Orchestrator) -> Self {
        let fleet = super::settings::load_fleet(&orch.config_dir);
        let mut machines: BTreeMap<String, MachineCandidate> = attached_now(orch)
            .into_iter()
            .map(|view| {
                let candidate = MachineCandidate {
                    name: view.name.clone(),
                    target: view.target,
                    attached: true,
                };
                (view.name, candidate)
            })
            .collect();
        for (executor_id, config) in &fleet.remote_executors {
            let name = crate::fleet::management::public_name(orch, executor_id);
            let target = config.platform.target().to_string();
            let candidate = machines
                .entry(name.clone())
                .or_insert_with(|| MachineCandidate {
                    name,
                    target: None,
                    attached: false,
                });
            candidate.target.get_or_insert(target);
        }
        let mut instances = BTreeMap::new();
        for key in machine::selected_keys(orch) {
            let views: Vec<InstanceView> = machine::instances(orch, &key)
                .into_iter()
                .map(|instance| InstanceView {
                    machine: instance.machine,
                    state: instance.state,
                    installed_version: instance.installed_version,
                    override_command: instance.override_command,
                    set_by: instance.set_by,
                    provenance: instance.provenance,
                    serves_mcp: instance.serves_mcp,
                    fleet: instance.fleet,
                    launch: instance.launch,
                })
                .collect();
            for view in &views {
                machines
                    .entry(view.machine.clone())
                    .or_insert_with(|| MachineCandidate {
                        name: view.machine.clone(),
                        target: None,
                        attached: false,
                    });
            }
            instances.insert(key, views);
        }
        Self {
            instances,
            machines: machines.into_values().collect(),
        }
    }

    pub fn views(&self, key: &MachineServiceKey) -> &[InstanceView] {
        self.instances.get(key).map_or(&[], Vec::as_slice)
    }

    pub fn ready_on(&self, key: &MachineServiceKey) -> Vec<&str> {
        self.views(key)
            .iter()
            .filter(|view| view.state == InstanceState::Ready && view.serves_mcp)
            .map(|view| view.machine.as_str())
            .collect()
    }

    pub fn not_ready(&self, key: &MachineServiceKey) -> Option<NotReady> {
        if !self.ready_on(key).is_empty() {
            return None;
        }
        Some(NotReady::MachineService {
            service: key.service.clone(),
            machines: self
                .views(key)
                .iter()
                .filter(|view| !view.fleet || view.machine == machine::HOST_MACHINE)
                .map(|view| view.state.verdict(&view.machine))
                .collect::<Vec<MachineVerdict>>(),
        })
    }

    pub(crate) fn host_launch(
        &self,
        key: &MachineServiceKey,
    ) -> Option<(&InstanceView, &NativeLaunch)> {
        self.views(key)
            .iter()
            .filter(|view| view.state == InstanceState::Ready && view.serves_mcp)
            .find_map(|view| view.launch.as_ref().map(|launch| (view, launch)))
    }
}

pub(crate) fn machine_service_entry(
    config_dir: &Path,
    pack_id: &str,
    config: &McpServerConfig,
) -> Result<MachineServiceKey, String> {
    if let Some(error) = config.machine_service_shape_error() {
        return Err(error);
    }
    let service = config.service.as_deref().unwrap_or_default();
    if pack::lock::read_lock(config_dir, pack_id)
        .is_some_and(|lock| lock.source.kind != pack::PackSourceKind::Bundled)
    {
        return Err(pack::manifest::NON_BUNDLED_SERVICES_NOTE.to_string());
    }
    let key = MachineServiceKey::new(pack_id, service)?;
    let declared = declared_machine_service(config_dir, &key)
        .ok_or_else(|| format!("`service: {service}` names no service this pack ships"))?;
    let package = declared.package?;
    match package.declaration.transport {
        Transport::McpStdio => Ok(key),
        Transport::None => Err(format!(
            "`service: {service}` declares `transport: none`; a machine-service entry needs \
             `transport: mcp-stdio`"
        )),
        Transport::Ndjson => Err(format!(
            "`service: {service}` declares `transport: ndjson`; a machine-service entry needs \
             `transport: mcp-stdio`"
        )),
    }
}

pub(crate) fn is_fleet(config_dir: &Path, key: &MachineServiceKey) -> bool {
    declared_machine_service(config_dir, key)
        .and_then(|declared| declared.package.ok())
        .is_some_and(|package| package.declaration.placement == Placement::Fleet)
}

pub fn delete_pack_service(orch: &Orchestrator, pack_id: &str, id: &str) -> Result<(), String> {
    pack::lock::record_removal_from(
        &cairn_core_base::services::RealFileSystem,
        &orch.config_dir,
        pack_id,
        PackItemKind::Service,
        id,
    )?;
    clear_selections(orch, [MachineServiceKey::new(pack_id, id)?])
}

pub fn clear_selections(
    orch: &Orchestrator,
    keys: impl IntoIterator<Item = MachineServiceKey>,
) -> Result<(), String> {
    let row = super::settings::load_fleet(&orch.config_dir).machine_services;
    let selected: Vec<MachineServiceKey> = keys
        .into_iter()
        .filter(|key| row.0.contains_key(key))
        .collect();
    if selected.is_empty() {
        return Ok(());
    }
    crate::fleet::management::mutate_fleet(orch, |config| {
        for key in &selected {
            config.machine_services.0.remove(key);
        }
        Ok(())
    })
}

pub fn service_keys(lock: &pack::PackLock) -> Vec<MachineServiceKey> {
    lock.items
        .iter()
        .map(pack::PackLockItem::manifest_item)
        .chain(lock.removed.iter().cloned())
        .filter(|item| item.kind == PackItemKind::Service)
        .filter_map(|item| MachineServiceKey::new(&lock.id, &item.id).ok())
        .collect()
}
