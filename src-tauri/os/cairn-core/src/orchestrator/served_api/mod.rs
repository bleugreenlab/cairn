pub mod clients;
pub mod listener;
pub mod listing;
pub mod ownership;
pub mod requests;
pub mod resolve;
mod serve;

pub use listener::{listener_status, served_api_address};
pub use serve::{serve_blocking, ServedAnswer, ServedError, ServedEvent, ServedRequest};

use std::collections::BTreeSet;

use cairn_db::storage::served_api::ServedApiClient;
use cairn_models::interface::relay::RelayDoor;
use cairn_models::interface::{ModelScope, Models};

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::run_db_blocking;

pub fn listing_blocking(
    orch: &Orchestrator,
    client: &ServedApiClient,
) -> Result<serde_json::Value, String> {
    let served = run_db_blocking(|| crate::orchestrator::inference_route::served_now(orch))
        .unwrap_or_else(|error| {
            log::warn!("served API: listing without local deployments: {error}");
            Vec::new()
        });
    let used =
        run_db_blocking(|| crate::fleet::models::deployment_use(orch)).unwrap_or_else(|error| {
            log::warn!("served API: listing without placement's residency: {error}");
            Default::default()
        });
    let catalog = orch.catalog(&ModelScope::workspace())?;
    let db = orch.db.local.clone();
    let owned = client.clone();
    let granted: BTreeSet<String> =
        run_db_blocking(move || async move { clients::remote_grants(&db, &owned).await })?
            .into_iter()
            .filter_map(|grant| match grant.scope.place {
                cairn_common::authorization::AuthorityPlace::ExternalAccount {
                    provider, ..
                } => Some(provider),
                _ => None,
            })
            .collect();
    Ok(listing::compose(&served, &used, &catalog, |provider| {
        granted.contains(provider)
    }))
}

pub(crate) fn served_names_blocking(
    orch: &Orchestrator,
) -> Vec<cairn_inference::served::ServedModel> {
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
