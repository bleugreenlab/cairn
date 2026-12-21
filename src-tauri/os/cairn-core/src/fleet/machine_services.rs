use cairn_common::executor_protocol::MachineServiceArtifact;
use cairn_config::fleet::MachineServiceKey;

use crate::orchestrator::Orchestrator;
use cairn_fleet::project_services::declaration::{Placement, ServicePackage};

pub fn start(orch: &Orchestrator) {
    crate::project_services::supervisor::machine::spawn_apply(orch, "runner start");
}

pub fn reapply(orch: &Orchestrator, reason: &'static str) {
    crate::project_services::supervisor::machine::spawn_apply(orch, reason);
}

pub fn wanted_artifacts(
    orch: &Orchestrator,
    executor_name: &str,
    target: &str,
) -> Vec<MachineServiceArtifact> {
    let row = crate::config::settings::load_fleet(&orch.config_dir).machine_services;
    let mut wanted: Vec<MachineServiceArtifact> = row
        .selected_on(executor_name)
        .into_iter()
        .filter(|(_, selection)| selection.override_command().is_none())
        .filter_map(|(key, _)| {
            let declared = cairn_fleet::project_services::pack_source::declared_machine_service(
                &orch.config_dir,
                key,
            )?;
            if declared.refusal.is_some() {
                return None;
            }
            let package = declared.package.ok()?;
            if package.declaration.placement == Placement::Fleet {
                return None;
            }
            artifact_for(key, &package, target)
        })
        .collect();
    for service in cairn_fleet::project_services::machine::fleet_services(orch) {
        let overridden = row
            .selection(&service.key, executor_name)
            .is_some_and(|selection| selection.override_command().is_some());
        if service.refusal.is_some() || overridden {
            continue;
        }
        wanted.extend(artifact_for(&service.key, &service.package, target));
    }
    wanted
}

fn artifact_for(
    key: &MachineServiceKey,
    package: &ServicePackage,
    target: &str,
) -> Option<MachineServiceArtifact> {
    let native = package.declaration.native()?;
    let artifact = native.targets.get(target)?;
    Some(MachineServiceArtifact {
        pack: key.pack.clone(),
        service: key.service.clone(),
        target: target.to_string(),
        url: artifact.url.clone(),
        sha256: artifact.sha256.clone(),
        size: artifact.size,
        version: native.version.clone(),
        archive: artifact.archive,
        executable: artifact.executable.clone(),
        prove_args: native.prove.clone(),
    })
}
