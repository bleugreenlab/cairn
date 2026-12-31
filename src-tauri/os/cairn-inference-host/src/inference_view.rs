use std::collections::BTreeMap;

use cairn_core::internal::fleet::models::ModelsView;
use cairn_core::internal::orchestrator::inference::{load_inventory, now_ms, profile_capabilities};
use cairn_core::internal::orchestrator::inference_records::{load_verifications, VerificationRow};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_inference::{InferenceProfileId, Inventory};

use crate::inference_control::{load_control_view, ControlView};

#[derive(Debug, Clone)]
pub struct InferenceView {
    pub inventory: Inventory,
    pub profile_capabilities:
        BTreeMap<InferenceProfileId, cairn_inference::served::EffectiveCapabilities>,
    pub retired_link_setting: bool,
    pub executors: BTreeMap<String, bool>,
    pub network: cairn_inference::Network,
    pub deployment_control: ControlView,
    pub models: ModelsView,
    pub verifications: Vec<VerificationRow>,
    pub now_ms: i64,
}

pub async fn load_view(orch: &Orchestrator) -> Result<InferenceView, String> {
    let mut executors: BTreeMap<String, bool> = orch
        .fleet
        .unattached_enrolled_remotes()
        .into_iter()
        .map(|remote| (remote.name, false))
        .collect();
    for machine in orch.fleet.attached_machines(cairn_fleet::unix_time_ms()) {
        executors.insert(machine.name, true);
    }
    let inventory = load_inventory(&orch.db.local).await?;
    let settings = cairn_core::config::settings::load_inference(&orch.config_dir);
    let profile_capabilities = profile_capabilities(&inventory, &settings.profiles);
    Ok(InferenceView {
        inventory,
        profile_capabilities,
        retired_link_setting: settings.retired_bginf_link,
        executors,
        network: orch.fleet.network(),
        deployment_control: load_control_view(orch).await?,
        models: cairn_core::internal::fleet::models::view(orch).await?,
        verifications: load_verifications(&orch.db.local).await?,
        now_ms: now_ms(),
    })
}
