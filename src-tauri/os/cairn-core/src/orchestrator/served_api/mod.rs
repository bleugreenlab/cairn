//! Cairn's served OpenAI-compatible API, with TypeSafe's System One decision
//! route beside it: the facet's second door (tenet 963), for clients outside
//! Cairn on the local network.
//!
//! A client authenticates with its own key ([`clients`]) and names a model by
//! its real name (tenet 1336), never one of Cairn's tiers ([`resolve`]). A
//! model Cairn's own inference deployments serve is always served there,
//! loading on demand, and OpenRouter is used only when the model has no local
//! offer and the client holds a standing grant on the workspace's OpenRouter
//! account. The request
//! then passes the same verb gate every launch does and is relayed byte for
//! byte ([`cairn_models::interface::relay`]); each one leaves a usage row
//! naming the client ([`requests`]).
//!
//! The HTTP surface itself is `cairn-transport`'s `routes::served_api`, on a
//! listener of its own that never carries the loopback API.

pub mod clients;
pub mod listener;
pub mod listing;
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

/// The `/v1/models` body `client` sees. Blocking: it measures deployments,
/// reads placement's residents and requests, and reads the client's grants.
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

/// Every name Cairn's deployments serve, with the measures already taken.
/// Unlike the listing, it probes no engine, so a request pays nothing for it.
/// Blocking.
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

/// The provider key whose offers are local: Cairn's own inference
/// deployments, which any live key may use.
pub const LOCAL_PROVIDER: &str = cairn_models::types::catalog::INFERENCE_BACKEND_KEY;

/// The one remote provider outside clients may be granted.
pub const REMOTE_PROVIDER: &str = crate::backends::openrouter::OPENROUTER_BACKEND_KEY;

/// Whether requests for `provider`'s models are served to outside clients:
/// Cairn's own deployments, and OpenRouter, the remote provider a client can
/// be granted (`cairn://models/clients`). Another provider is added here only
/// together with a way to grant it.
pub fn relays_to(provider: &str) -> bool {
    provider == LOCAL_PROVIDER || provider == REMOTE_PROVIDER
}

/// Whether requests through `door` are relayed to `provider`. System One goes
/// only to Cairn's own deployments: OpenRouter answers decisions at a base of
/// its own rather than below its OpenAI API, and no grant covers a remote
/// decision provider.
pub fn door_relays_to(door: RelayDoor, provider: &str) -> bool {
    relays_to(provider) && (door != RelayDoor::SystemOne || provider == LOCAL_PROVIDER)
}
