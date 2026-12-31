pub mod clients;
pub mod listener;
pub mod ownership;

pub use listener::{listener_status, served_api_address};

use cairn_models::interface::relay::RelayDoor;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::run_db_blocking;

pub fn served_names_blocking(orch: &Orchestrator) -> Vec<cairn_inference::served::ServedModel> {
    run_db_blocking(|| async {
        let inventory = crate::orchestrator::inference_route::served_inventory(orch).await?;
        Ok(cairn_inference::served::served_models(
            &inventory,
            &crate::orchestrator::inference_route::measures(),
        ))
    })
    .unwrap_or_else(|error| {
        log::warn!("served API: resolving without local deployments: {error}");
        Vec::new()
    })
}

pub const LOCAL_PROVIDER: &str = cairn_models::types::catalog::INFERENCE_BACKEND_KEY;

pub const REMOTE_PROVIDER: &str = crate::backends::openrouter::OPENROUTER_BACKEND_KEY;

pub fn relays_to(provider: &str) -> bool {
    provider == LOCAL_PROVIDER || provider == REMOTE_PROVIDER
}

pub fn door_relays_to(door: RelayDoor, provider: &str) -> bool {
    relays_to(provider) && (door != RelayDoor::SystemOne || provider == LOCAL_PROVIDER)
}
