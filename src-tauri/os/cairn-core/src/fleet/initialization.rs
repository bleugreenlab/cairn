use crate::fleet::*;
use std::path::PathBuf;
use std::sync::{Arc, Weak};

use super::{Fleet, FleetConfig};
use crate::notifications::{ExpectedRelease, Hold, HoldSource};
use crate::orchestrator::Orchestrator;
use cairn_core_base::services::EventEmitter;

fn announce(emitter: &dyn EventEmitter) {
    let _ = emitter.emit(
        "db-change",
        serde_json::json!({
            "table": crate::notifications::HOLDS_TABLE,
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
            super::self_update::recover_orphans(config, fleet)?;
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

pub fn load_authoritative(orch: &Orchestrator) -> Result<FleetConfig, String> {
    load(
        &orch.config_dir,
        &orch.fleet,
        orch.services.emitter.as_ref(),
    )
}

pub fn start(orch: &Orchestrator) {
    super::leases::spawn(orch);
    if load_authoritative(orch).is_ok() {
        return;
    }
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(5),
        );
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if load_authoritative(&orch).is_ok() {
                return;
            }
        }
    });
}

#[doc(hidden)]
pub struct InitializationSource {
    pub fleet: Weak<cairn_fleet::runtime::FleetRuntime<()>>,
    pub config_dir: PathBuf,
    pub emitter: Arc<dyn EventEmitter>,
    pub opened_at: i64,
}

impl InitializationSource {
    #[doc(hidden)]
    pub fn hold_id(&self) -> String {
        format!("fleet-settings-initialization:{}", self.opened_at)
    }
}

impl HoldSource for InitializationSource {
    fn name(&self) -> &'static str {
        "fleet-settings"
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        let Some(fleet) = self.fleet.upgrade() else {
            return Vec::new();
        };
        let Some(error) = fleet.drain_initialization_error() else {
            return Vec::new();
        };
        vec![Hold {
            id: self.hold_id(),
            project_id: None,
            reason: format!("Fleet admission is closed because authoritative settings could not be loaded: {error}"),
            expected_release: Some(ExpectedRelease::Text("After fleet settings are readable and valid; automatic retries remain active".into())),
            override_label: Some("Retry fleet settings".into()),
            source_uri: Some("cairn://executors".into()),
            opened_at: self.opened_at,
            released_at: None,
        }]
    }

    fn override_hold(&self, hold_id: &str) -> Result<(), String> {
        if hold_id != self.hold_id() {
            return Err("unknown fleet initialization hold".into());
        }
        let fleet = self.fleet.upgrade().ok_or("fleet runner has stopped")?;
        load(&self.config_dir, &fleet, self.emitter.as_ref()).map(|_| ())
    }
}

pub(crate) fn register(orch: &Orchestrator) {
    orch.hold_sources.register(Arc::new(InitializationSource {
        fleet: Arc::downgrade(&orch.fleet),
        config_dir: orch.config_dir.clone(),
        emitter: orch.services.emitter.clone(),
        opened_at: orch.services.clock.now(),
    }));
}
