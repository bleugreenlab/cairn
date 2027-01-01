use super::*;

use std::collections::BTreeSet;

use cairn_inference::DeploymentId;
use cairn_models_types::catalog::VerbKind;

use crate::models::inventory::load_inventory;
use crate::models::requests::{choose_deployment_around, describe_waiting, Request, RequestId};
use crate::models::requests::{RequestState, Wait};
use crate::models::rules::overlay_catalog_verbs;
use crate::models::settings::Ms;
use crate::pools::PoolKey;
use cairn_core_base::storage::LocalDb;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHandle {
    pub id: RequestId,
    pub pool: PoolKey,
    pub deployment: DeploymentId,
    pub model: String,
}

#[derive(Debug, Clone)]
pub struct RequestStatus {
    pub request: Request,
    pub wait: Option<Wait>,
    pub now: Ms,
}

impl RequestStatus {
    pub fn describe(&self) -> String {
        let request = &self.request;
        match (&request.state, &self.wait) {
            (RequestState::Waiting, Some(wait)) => describe_waiting(request, wait, self.now),
            (RequestState::Waiting, None) => format!(
                "{} (deployment {}) on pool {} is waiting for placement's next pass",
                request.model, request.deployment, request.pool
            ),
            (RequestState::Ready { .. }, _) => format!(
                "{} (deployment {}) on pool {} is healthy",
                request.model, request.deployment, request.pool
            ),
            (RequestState::Failed { reason, .. }, _) => format!("failed: {reason}"),
            (RequestState::Cancelled { .. }, _) => "cancelled".to_string(),
        }
    }
}

pub async fn request(
    orch: &dyn PlacementHost,
    model: &str,
    verb: Option<VerbKind>,
    requester: &str,
    pool: Option<&PoolKey>,
) -> Result<RequestHandle, String> {
    request_selection_with(
        orch.database(),
        orch.placement(),
        (model, None, verb),
        Some(orch.config_dir()),
        requester,
        pool,
        now_ms(),
    )
    .await
}

pub async fn request_profile(
    orch: &dyn PlacementHost,
    model: &str,
    profile: Option<&str>,
    requester: &str,
    pool: &PoolKey,
) -> Result<RequestHandle, String> {
    request_selection_with(
        orch.database(),
        orch.placement(),
        (model, profile, None),
        None,
        requester,
        Some(pool),
        now_ms(),
    )
    .await
}

#[cfg(feature = "test-utils")]
pub async fn request_with(
    db: &LocalDb,
    host: &dyn Host,
    model: &str,
    verb: Option<VerbKind>,
    requester: &str,
    pool: Option<&PoolKey>,
    now: Ms,
) -> Result<RequestHandle, String> {
    request_selection_with(db, host, (model, None, verb), None, requester, pool, now).await
}

pub async fn request_selection_with(
    db: &LocalDb,
    host: &dyn Host,
    selection: (&str, Option<&str>, Option<VerbKind>),
    config_dir: Option<&std::path::Path>,
    requester: &str,
    pool: Option<&PoolKey>,
    now: Ms,
) -> Result<RequestHandle, String> {
    let (model, profile, verb) = selection;
    let mut book = passed_book(db, host, now).await?;
    let inventory = load_inventory(db).await?;
    let (_, mut catalog) = catalog_now(db, &inventory, host).await?;
    if let Some(config_dir) = config_dir.filter(|_| verb.is_some()) {
        let settings = cairn_config::settings::load_inference(config_dir);
        overlay_catalog_verbs(&mut catalog, &inventory, &settings.profiles);
    }
    let mut catalog = open_to(catalog, requester);
    catalog.retain(|id, _| {
        inventory.deployments.get(id).is_some_and(|deployment| {
            profile.is_none_or(|profile| deployment.profile.as_str() == profile)
        })
    });
    let held: BTreeSet<String> = book.held.keys().cloned().collect();
    let deployment = choose_deployment_around(
        &catalog,
        &book.state.residents,
        &book.stalled,
        &held,
        model,
        verb,
        pool,
    )?;
    let chosen = &catalog[&deployment];
    let pool = book
        .state
        .residents
        .get(&deployment)
        .map(|resident| resident.pool.clone())
        .or_else(|| chosen.pool.clone())
        .ok_or_else(|| format!("{deployment} is in no pool"))?;
    let model = chosen.model.clone();
    let id = store::insert_request(db, &pool, &deployment, &model, requester, now).await?;
    pass_locked(db, host, &mut book, now).await?;
    Ok(RequestHandle {
        id,
        pool,
        deployment,
        model,
    })
}

pub async fn request_status(
    orch: &dyn PlacementHost,
    id: RequestId,
) -> Result<RequestStatus, String> {
    status_with(orch.database(), orch.placement(), id).await
}

pub async fn status_with(
    db: &LocalDb,
    host: &dyn Host,
    id: RequestId,
) -> Result<RequestStatus, String> {
    let request = store::load_request(db, id)
        .await?
        .ok_or_else(|| format!("there is no request #{id}"))?;
    let book = host.models().book.lock().await;
    Ok(RequestStatus {
        wait: book.waits.get(&id).cloned(),
        request,
        now: book.passed_at.max(now_ms()),
    })
}

impl RequestHandle {
    pub async fn status(&self, orch: &dyn PlacementHost) -> Result<RequestStatus, String> {
        request_status(orch, self.id).await
    }
}

pub async fn cancel(orch: &dyn PlacementHost, id: RequestId, by: &str) -> Result<String, String> {
    let said = store::cancel_request(orch.database(), id, by, now_ms()).await?;
    orch.placement().models().wake();
    Ok(said)
}
