pub mod listing;
pub mod requests;
pub mod resolve;
mod serve;

pub use serve::{serve_blocking, ServedAnswer, ServedError, ServedEvent, ServedRequest};

use std::collections::BTreeSet;

use cairn_core::internal::orchestrator::served_api::clients;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::run_db_blocking;
use cairn_db::storage::served_api::ServedApiClient;
use cairn_models::interface::{ModelScope, Models};

pub fn listing_blocking(
    orch: &Orchestrator,
    client: &ServedApiClient,
) -> Result<serde_json::Value, String> {
    let served =
        run_db_blocking(|| cairn_core::internal::orchestrator::inference_route::served_now(orch))
            .unwrap_or_else(|error| {
                log::warn!("served API: listing without local deployments: {error}");
                Vec::new()
            });
    let used = run_db_blocking(|| cairn_core::internal::fleet::models::deployment_use(orch))
        .unwrap_or_else(|error| {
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
