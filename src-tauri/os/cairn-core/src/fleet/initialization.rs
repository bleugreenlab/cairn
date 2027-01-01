use cairn_fleet::handle::*;
use std::path::PathBuf;
use std::sync::{Arc, Weak};

use crate::notifications::{ExpectedRelease, Hold, HoldSource};
use crate::orchestrator::Orchestrator;
use cairn_core_base::services::EventEmitter;
use cairn_fleet::initialization::{load, load_authoritative};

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
