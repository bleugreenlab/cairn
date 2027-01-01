use cairn_fleet::models::records::deployment_phases;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_config::inference::InferenceProfileDeclaration;
use cairn_fleet::models::rules::declare_profile;
use cairn_inference::control::Phase;
use cairn_inference::served::{
    self, deployments_serving, resolve_capabilities, EngineMeasure, ServedModel,
};
use cairn_inference::{
    unknown_address, Addresses, Deployment, DeploymentId, InferenceProfileId, Inventory, Network,
};
use cairn_models::types::catalog::VerbKind;
use cairn_models::wire::withdrawal::Withdrawal;

use super::inference_keys::{self, Keyed as _};
use super::Orchestrator;
use cairn_core_base::storage::run_db_blocking;
use cairn_fleet::models::inventory::load_inventory;
use cairn_fleet::models::requests::RequestState;
use cairn_fleet::models::settings::Ms;
use cairn_fleet::models::{self, RequestHandle};
use cairn_fleet::pools::PoolKey;

const MEASURE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Route {
    pub deployment: DeploymentId,
    pub pool: PoolKey,
    pub api_base: String,
    pub served_name: String,
    pub decide_wire: cairn_inference::profile::DecideWire,
    pub decide_measured_by: cairn_models::types::decision::MeasuredBy,
    pub segment_packers: Vec<String>,
    pub context_length: Option<u64>,
    pub api_key: Option<DeploymentApiKey>,
    pub withdrawal: Withdrawal,
}

impl Route {
    pub fn chat_url(&self) -> String {
        format!("{}/chat/completions", self.api_base)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct AdapterHost {
    pub executor: String,
    pub deployment: String,
    pub model_names: Vec<String>,
    pub engine: Option<cairn_inference::profile::Server>,
    pub native: bool,
    pub keyed: bool,
}

#[doc(hidden)]
pub fn route_carries_key(headers: &[(String, String)], key: Option<&DeploymentApiKey>) -> bool {
    key.is_some_and(|key| {
        let bearer = key.bearer();
        headers
            .iter()
            .any(|(name, value)| name.eq_ignore_ascii_case("authorization") && *value == bearer)
    })
}

pub(crate) async fn adapter_host(
    orch: &Orchestrator,
    endpoint: &cairn_models::wire::decisions::http::DecisionsEndpoint,
) -> Result<AdapterHost, String> {
    let not_ours = || "bucket adapters stage only onto Cairn inference deployments".to_string();
    let withdrawal = endpoint.withdrawal.as_ref().ok_or_else(not_ours)?;
    let id = withdrawals()
        .iter()
        .find(|(_, owned)| *owned == withdrawal)
        .map(|(id, _)| id.clone())
        .ok_or_else(not_ours)?;
    let inventory = served_inventory(orch).await?;
    let deployment = inventory
        .deployments
        .get(&id)
        .ok_or_else(|| format!("{id} left the inventory"))?;
    let profile = inventory.profiles.get(&deployment.profile).ok_or_else(|| {
        format!(
            "{}'s profile {} is not in the inventory",
            deployment.id, deployment.profile
        )
    })?;
    let mut model_names = vec![profile.model.name.clone()];
    for weight in &profile.model.weights {
        if !model_names.contains(&weight.repo) {
            model_names.push(weight.repo.clone());
        }
    }
    let (native, engine) = match &profile.engine {
        cairn_inference::profile::Engine::Native(native) => (true, Some(native.server)),
        cairn_inference::profile::Engine::Container(container) => (false, Some(container.server)),
        _ => (false, None),
    };
    let key = inference_keys::key(&id)?;
    Ok(AdapterHost {
        executor: deployment.head.as_str().to_string(),
        deployment: deployment.id.as_str().to_string(),
        model_names,
        engine,
        native,
        keyed: route_carries_key(&endpoint.headers, key.as_ref()),
    })
}

#[doc(hidden)]
pub enum Asked {
    Ready(Route),
    Waiting { handle: RequestHandle, said: String },
}

pub async fn served_inventory(orch: &Orchestrator) -> Result<Inventory, String> {
    let mut inventory = load_inventory(&orch.db.local).await?;
    declare(
        &mut inventory,
        &crate::config::settings::load_inference(&orch.config_dir).profiles,
    );
    Ok(inventory)
}

#[doc(hidden)]
pub fn declare(
    inventory: &mut Inventory,
    declarations: &BTreeMap<String, InferenceProfileDeclaration>,
) {
    for (id, declared) in declarations {
        let Some(profile) = inventory
            .profiles
            .get_mut(&InferenceProfileId::from(id.as_str()))
        else {
            continue;
        };
        declare_profile(profile, declared);
    }
}

async fn healthy_now(orch: &Orchestrator) -> Result<BTreeSet<DeploymentId>, String> {
    Ok(deployment_phases(&orch.db.local)
        .await?
        .into_iter()
        .filter(|(_, phase)| matches!(phase, Phase::Healthy { .. }))
        .map(|(id, _)| id)
        .collect())
}

pub async fn served_now(orch: &Orchestrator) -> Result<Vec<ServedModel>, String> {
    let mut inventory = served_inventory(orch).await?;
    let records = load_inventory(&orch.db.local).await?;
    let unpromoted = cairn_fleet::models::records::Gate::load(&orch.db.local)
        .await?
        .unpromoted_profiles(&records);
    inventory
        .deployments
        .retain(|_, deployment| !unpromoted.contains(deployment.profile.as_str()));
    let healthy = healthy_now(orch).await?;
    let network = orch.fleet.network();
    let addresses = Addresses::new(&inventory, &network);
    for deployment in inventory.deployments.values() {
        if !healthy.contains(&deployment.id) {
            forget(&deployment.id);
            continue;
        }
        let (Some(profile), Some(head)) = (
            inventory.profiles.get(&deployment.profile),
            addresses.from_orch(&deployment.head),
        ) else {
            continue;
        };
        let load = models::healthy_since(orch, &deployment.id).await;
        let key = match inference_keys::key(&deployment.id) {
            Ok(key) => key,
            Err(why) => {
                log::debug!("inference: could not measure {}: {why}", deployment.id);
                continue;
            }
        };
        measure(
            deployment,
            &head.address,
            key.as_ref(),
            &profile.served_name,
            load,
        )
        .await;
    }
    Ok(served::served_models(&inventory, &measures()))
}

pub fn resolve_model(inventory: &Inventory, name: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("name the model to load".to_string());
    }
    let models: std::collections::BTreeSet<&str> = deployments_serving(inventory, name)
        .iter()
        .filter_map(|id| inventory.deployments.get(id))
        .filter_map(|d| inventory.profiles.get(&d.profile))
        .map(|profile| profile.model.name.as_str())
        .collect();
    match models.into_iter().collect::<Vec<_>>().as_slice() {
        [] => Err(format!(
            "no deployment serves '{name}'; a model is named by its real name, and cairn://inference/profiles lists them"
        )),
        [one] => Ok((*one).to_string()),
        many => Err(format!(
            "'{name}' could mean {}; name the model",
            many.join(", ")
        )),
    }
}

fn deployment_serves(inventory: &Inventory, deployment: &DeploymentId, verb: VerbKind) -> bool {
    inventory
        .deployments
        .get(deployment)
        .and_then(|record| inventory.profiles.get(&record.profile))
        .is_some_and(|profile| {
            resolve_capabilities(profile, Some(inventory))
                .verbs
                .contains(&verb)
        })
}

pub(crate) async fn resident_completion_route(
    orch: &Orchestrator,
    model: &str,
    codec: Option<&str>,
    frame: &str,
) -> Result<Option<Route>, String> {
    let view = models::view(orch).await?;
    let Some((deployment, pool)) = resident_for(&view, model, VerbKind::Complete) else {
        return Ok(None);
    };
    let inventory = served_inventory(orch).await?;
    let Some(profile) = inventory
        .deployments
        .get(deployment)
        .and_then(|record| inventory.profiles.get(&record.profile))
    else {
        return Ok(None);
    };
    if !deployment_serves(&inventory, deployment, VerbKind::Complete)
        || profile.decide_supports_segments != Some(true)
        || codec.is_some_and(|codec| {
            !profile
                .decide_segment_codecs
                .iter()
                .any(|item| item == codec)
        })
        || !profile
            .decide_segment_frames
            .iter()
            .any(|item| item == frame)
    {
        return Ok(None);
    }
    route(&inventory, &orch.fleet.network(), deployment, pool, None)
        .await
        .map(Some)
}

fn resident_for<'a>(
    view: &'a models::ModelsView,
    model: &str,
    verb: VerbKind,
) -> Option<(&'a DeploymentId, &'a PoolKey)> {
    let deployment = view
        .routes
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(model))?
        .1
        .get(&verb)?;
    let pool = view.pools.iter().find(|pool| {
        pool.residents.iter().any(|resident| {
            &resident.deployment == deployment
                && matches!(resident.phase.as_ref(), Some(Phase::Healthy { .. }))
        })
    })?;
    Some((deployment, &pool.key))
}

pub(crate) async fn resident_segment_route(
    orch: &Orchestrator,
    model: &str,
    codec: &str,
    frame: &str,
) -> Result<Option<Route>, String> {
    let inventory = served_inventory(orch).await?;
    let view = models::view(orch).await?;
    let Some((deployment, pool)) = resident_for(&view, model, VerbKind::Decide) else {
        return Ok(None);
    };
    let Some(profile) = inventory
        .deployments
        .get(deployment)
        .and_then(|record| inventory.profiles.get(&record.profile))
    else {
        return Ok(None);
    };
    let capabilities = resolve_capabilities(profile, Some(&inventory));
    if !capabilities.verbs.contains(&VerbKind::Decide)
        || profile.decide_wire != Some(cairn_inference::profile::DecideWire::SystemOne)
        || profile.decide_supports_segments != Some(true)
        || !profile
            .decide_segment_codecs
            .iter()
            .any(|item| item == codec)
        || !profile
            .decide_segment_frames
            .iter()
            .any(|item| item == frame)
    {
        return Ok(None);
    }
    route(&inventory, &orch.fleet.network(), deployment, pool, None)
        .await
        .map(Some)
}

pub(crate) async fn ask(
    orch: &Orchestrator,
    model: &str,
    verb: VerbKind,
    requester: &str,
) -> Result<Asked, String> {
    let inventory = served_inventory(orch).await?;
    let real = resolve_model(&inventory, model)?;
    let queued = models::store::load_waiting(&orch.db.local)
        .await?
        .into_iter()
        .find(|request| {
            request.model.eq_ignore_ascii_case(&real)
                && request.requester == requester
                && deployment_serves(&inventory, &request.deployment, verb)
        });
    let handle = match queued {
        Some(request) => RequestHandle {
            id: request.id,
            pool: request.pool,
            deployment: request.deployment,
            model: request.model,
        },
        None => models::request(orch, &real, Some(verb), requester, None).await?,
    };
    answer(orch, &inventory, handle).await
}

async fn answer(
    orch: &Orchestrator,
    inventory: &Inventory,
    handle: RequestHandle,
) -> Result<Asked, String> {
    let status = handle.status(orch).await?;
    match &status.request.state {
        RequestState::Ready { .. } => {
            let load = models::healthy_since(orch, &handle.deployment).await;
            Ok(Asked::Ready(
                route(
                    inventory,
                    &orch.fleet.network(),
                    &handle.deployment,
                    &handle.pool,
                    load,
                )
                .await?,
            ))
        }
        RequestState::Waiting => {
            forget(&handle.deployment);
            let said = status.describe();
            Ok(Asked::Waiting { handle, said })
        }
        RequestState::Failed { reason, .. } => {
            Err(format!("{} did not load: {reason}", handle.deployment))
        }
        RequestState::Cancelled { .. } => Err(format!(
            "request #{} for {} was cancelled",
            handle.id, handle.deployment
        )),
    }
}

async fn route(
    inventory: &Inventory,
    network: &Network,
    deployment: &DeploymentId,
    pool: &PoolKey,
    load: Option<Ms>,
) -> Result<Route, String> {
    let record = inventory
        .deployments
        .get(deployment)
        .ok_or_else(|| format!("{deployment} left the inventory"))?;
    let profile = inventory.profiles.get(&record.profile).ok_or_else(|| {
        format!(
            "{deployment}'s profile {} is not in the inventory",
            record.profile
        )
    })?;
    let head = Addresses::new(inventory, network)
        .from_orch(&record.head)
        .ok_or_else(|| {
            format!(
                "{deployment}'s API cannot be reached because its head {}",
                unknown_address(&record.head)
            )
        })?;
    let api_key = inference_keys::key(deployment)?;
    let measure = measure(
        record,
        &head.address,
        api_key.as_ref(),
        &profile.served_name,
        load,
    )
    .await;
    Ok(Route {
        deployment: deployment.clone(),
        pool: pool.clone(),
        api_base: record.api_base(&head.address),
        served_name: profile.served_name.clone(),
        decide_wire: profile.decide_wire.unwrap_or_default(),
        decide_measured_by: profile.decision_measurement(),
        segment_packers: profile.segment_packer_origins(),
        context_length: measure.context_length(),
        api_key,
        withdrawal: withdrawal_of(deployment),
    })
}

static WITHDRAWALS: Mutex<BTreeMap<DeploymentId, Withdrawal>> = Mutex::new(BTreeMap::new());

fn withdrawals() -> MutexGuard<'static, BTreeMap<DeploymentId, Withdrawal>> {
    WITHDRAWALS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

fn withdrawal_of(deployment: &DeploymentId) -> Withdrawal {
    withdrawals().entry(deployment.clone()).or_default().clone()
}

pub fn withdraw(deployment: &DeploymentId) -> Withdrawal {
    let withdrawal = withdrawal_of(deployment);
    withdrawal.withdraw();
    withdrawal
}

pub fn renew(deployment: &DeploymentId) {
    let mut withdrawals = withdrawals();
    if withdrawals
        .get(deployment)
        .is_some_and(Withdrawal::is_withdrawn)
    {
        withdrawals.remove(deployment);
    }
}

#[doc(hidden)]
pub fn ready_blocking(
    orch: &Orchestrator,
    model: &str,
    verb: VerbKind,
    requester: &str,
    budget: Option<Duration>,
    cancelled: impl Fn() -> bool,
    waiting: impl FnMut(&str),
) -> Result<Route, String> {
    let first = run_db_blocking(|| ask(orch, model, verb, requester))?;
    wait_on(
        orch,
        first,
        requester,
        Patience {
            budget,
            model,
            cancelled,
            waiting,
        },
    )
}

pub fn ready_profile_blocking(
    orch: &Orchestrator,
    model: &str,
    profile: &str,
    pool: &PoolKey,
    requester: &str,
    cancelled: impl Fn() -> bool,
    waiting: impl FnMut(&str),
) -> Result<Route, String> {
    let first = run_db_blocking(|| async {
        let inventory = served_inventory(orch).await?;
        let handle = models::request_profile(orch, model, Some(profile), requester, pool).await?;
        answer(orch, &inventory, handle).await
    })?;
    wait_on(
        orch,
        first,
        requester,
        Patience {
            budget: None,
            model,
            cancelled,
            waiting,
        },
    )
}

fn wait_on<C: Fn() -> bool, W: FnMut(&str)>(
    orch: &Orchestrator,
    first: Asked,
    requester: &str,
    patience: Patience<'_, C, W>,
) -> Result<Route, String> {
    let model = patience.model;
    wait(
        first,
        &PACE,
        patience,
        |handle| {
            run_db_blocking(|| async {
                let inventory = served_inventory(orch).await?;
                answer(orch, &inventory, handle.clone()).await
            })
        },
        |handle| {
            if let Err(error) = run_db_blocking(|| models::cancel(orch, handle.id, requester)) {
                log::debug!(
                    "inference: request #{} for {model} was not cancelled: {error}",
                    handle.id
                );
            }
        },
    )
}

#[doc(hidden)]
pub struct Pace {
    pub poll_every: Duration,
    pub slice: Duration,
}

const PACE: Pace = Pace {
    poll_every: Duration::from_secs(2),
    slice: Duration::from_millis(250),
};

#[doc(hidden)]
pub struct Patience<'a, C, W> {
    pub budget: Option<Duration>,
    pub model: &'a str,
    pub cancelled: C,
    pub waiting: W,
}

#[doc(hidden)]
pub fn wait<C: Fn() -> bool, W: FnMut(&str)>(
    first: Asked,
    pace: &Pace,
    mut patience: Patience<'_, C, W>,
    mut poll: impl FnMut(&RequestHandle) -> Result<Asked, String>,
    cancel: impl FnOnce(&RequestHandle),
) -> Result<Route, String> {
    let model = patience.model;
    let (handle, mut said) = match first {
        Asked::Ready(route) => return Ok(route),
        Asked::Waiting { handle, said } => (handle, said),
    };
    (patience.waiting)(&said);
    let started = Instant::now();
    let mut polled = Instant::now();
    loop {
        if (patience.cancelled)() {
            cancel(&handle);
            return Err(format!(
                "stopped waiting for {model}, and cancelled its request #{}; it was waiting on: {said}",
                handle.id
            ));
        }
        if patience
            .budget
            .is_some_and(|budget| started.elapsed() >= budget)
        {
            return Err(format!(
                "{model} is not ready yet: {said}. Its request #{} stays queued, so the model still loads and a later call answers once it is healthy; cairn://inference/requests shows the queue",
                handle.id
            ));
        }
        std::thread::sleep(pace.slice);
        if polled.elapsed() < pace.poll_every {
            continue;
        }
        polled = Instant::now();
        match poll(&handle)? {
            Asked::Ready(route) => return Ok(route),
            Asked::Waiting { said: now, .. } => {
                if now != said {
                    said = now;
                    (patience.waiting)(&said);
                }
            }
        }
    }
}

struct Measured {
    load: Option<Ms>,
    api_base: String,
    measure: EngineMeasure,
}

static MEASURED: Mutex<BTreeMap<DeploymentId, Measured>> = Mutex::new(BTreeMap::new());

fn measured_table() -> MutexGuard<'static, BTreeMap<DeploymentId, Measured>> {
    MEASURED.lock().unwrap_or_else(|error| error.into_inner())
}

pub fn measures() -> BTreeMap<DeploymentId, EngineMeasure> {
    measured_table()
        .iter()
        .map(|(id, measured)| (id.clone(), measured.measure))
        .collect()
}

fn forget(deployment: &DeploymentId) {
    measured_table().remove(deployment);
}

async fn measure(
    deployment: &Deployment,
    address: &str,
    key: Option<&DeploymentApiKey>,
    served_name: &str,
    load: Option<Ms>,
) -> EngineMeasure {
    let api_base = deployment.api_base(address);
    let known = measured_table()
        .get(&deployment.id)
        .filter(|measured| measured.load == load && measured.api_base == api_base)
        .map(|measured| measured.measure);
    if let Some(known) = known {
        return known;
    }
    let (measure, answered) = probe(deployment, address, key, served_name).await;
    if answered {
        measured_table().insert(
            deployment.id.clone(),
            Measured {
                load,
                api_base,
                measure,
            },
        );
    }
    measure
}

async fn success_body(response: Option<reqwest::Response>) -> Option<String> {
    response
        .filter(|response| response.status().is_success())?
        .text()
        .await
        .ok()
}

async fn probe(
    deployment: &Deployment,
    address: &str,
    key: Option<&DeploymentApiKey>,
    served_name: &str,
) -> (EngineMeasure, bool) {
    let client = cairn_tls::client();
    let get = |url: String| async move {
        client
            .get(url)
            .keyed(key)
            .timeout(MEASURE_TIMEOUT)
            .send()
            .await
            .ok()
    };
    let models = get(format!("{}/models", deployment.api_base(address))).await;
    if let Some(status) = models
        .as_ref()
        .map(reqwest::Response::status)
        .filter(|status| matches!(status.as_u16(), 401 | 403))
    {
        log::warn!(
            "inference: {} refused its API key with HTTP {status}, so it is not measured",
            deployment.id
        );
        return (EngineMeasure::default(), false);
    }
    let metrics = get(deployment.metrics_url(address)).await;
    let answered = models.is_some() || metrics.is_some();
    let measure = EngineMeasure {
        max_model_len: success_body(models)
            .await
            .and_then(|body| served::max_model_len(&body, served_name)),
        kv_cache_tokens: success_body(metrics)
            .await
            .and_then(|body| cairn_inference::metrics::kv_cache_tokens(&body)),
    };
    if answered && measure.kv_cache_tokens.is_none() {
        log::info!(
            "inference: {} reports no KV cache size, so its context is advertised unclamped",
            deployment.id
        );
    }
    (measure, answered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::surface_testing::sparks_db;
    use cairn_fleet::models::records::testing::DSV4F;

    #[tokio::test]
    async fn an_engine_refusing_its_key_is_not_measured() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for (status, expected) in [
            ("401 Unauthorized", false),
            ("403 Forbidden", false),
            ("404 Not Found", true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let deployment = Deployment {
                id: "d".into(),
                source: Default::default(),
                profile: "p".into(),
                machines: vec!["box".into()],
                head: "box".into(),
                api_port: listener.local_addr().unwrap().port(),
                api_path: "/v1".into(),
                health_path: "/health".into(),
                standby: false,
            };
            let server = cairn_common::task::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = [0u8; 1024];
                    let read = socket.read(&mut request).await.unwrap();
                    let status = if request[..read].starts_with(b"GET /v1/models ") {
                        status
                    } else {
                        "200 OK"
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let (_, answered) = probe(&deployment, "127.0.0.1", None, "m").await;
            assert_eq!(answered, expected, "{status}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn a_route_is_refused_while_its_key_cannot_be_read() {
        let db = sparks_db("inference-route-unreadable-key").await;
        let inventory = load_inventory(&db).await.unwrap();
        let id = DeploymentId::from(DSV4F);
        inference_keys::ensure(&id).unwrap();
        let _broken = crate::security::secret_store::break_for_test();
        let refused = route(
            &inventory,
            &Network::default(),
            &id,
            &PoolKey::from("pool"),
            None,
        )
        .await
        .unwrap_err();
        assert!(refused.contains("API key could not be read"), "{refused}");
    }
}
