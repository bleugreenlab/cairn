use crate::handle::*;
use crate::management::ManagementHost;
use cairn_config::fleet::FleetConfig;
use cairn_core_base::services::EventEmitter;

type Fleet = crate::Fleet<()>;

fn announce(emitter: &dyn EventEmitter) {
    let _ = emitter.emit(
        "db-change",
        serde_json::json!({
            "table": cairn_core_base::db::OPERATOR_HOLDS_TABLE,
        }),
    );
}

#[doc(hidden)]
pub fn load(
    config_dir: &std::path::Path,
    fleet: &Fleet,
    emitter: &dyn EventEmitter,
) -> Result<FleetConfig, String> {
    let result = cairn_config::settings::mutate_fleet_committed(
        config_dir,
        |config| {
            crate::self_update::recover_orphans(config, &fleet.self_update_runtime.boot_id)?;
            Ok(config.clone())
        },
        |config| {
            fleet.hydrate_host_memory_groups(config.host_memory_groups.clone());
            fleet.hydrate_machine_roles(config.role_executor_ids());
            fleet.hydrate_publish_kinds(config.publish_kind_executor_ids());
            fleet.hydrate_weight_roots(config.weight_root_executor_ids());
            fleet.hydrate_object_mirrors(config);
            fleet.hydrate_publisher_hosts(config);
            fleet.hydrate_inference_routes(config);
            fleet.publish_drain_projection(config);
        },
    );
    match result {
        Ok(committed) => {
            if let Some(warning) = committed.durability_warning {
                log::warn!("fleet settings committed with durability diagnostic: {warning}");
            }
            announce(emitter);
            Ok(committed.value)
        }
        Err(error) => {
            fleet.set_drain_initialization_error(error.clone());
            announce(emitter);
            Err(error)
        }
    }
}

pub fn load_authoritative(orch: &dyn ManagementHost) -> Result<FleetConfig, String> {
    load(
        orch.config_dir(),
        orch.fleet(),
        orch.services().emitter.as_ref(),
    )
}
