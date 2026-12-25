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
#[cfg(test)]
use cairn_inference::InferenceProfile;
use cairn_inference::{
    unknown_address, Addresses, Deployment, DeploymentId, InferenceProfileId, Inventory, Network,
};
use cairn_models::types::catalog::VerbKind;
use cairn_models::wire::withdrawal::Withdrawal;

use super::inference::load_inventory;
use super::inference_control::deployment_phases;
use super::inference_keys::{self, Keyed as _};
use super::Orchestrator;
use crate::fleet::models::requests::RequestState;
use crate::fleet::models::settings::Ms;
use crate::fleet::models::{self, RequestHandle};
use cairn_core_base::storage::run_db_blocking;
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
pub(crate) struct AdapterHost {
    pub executor: String,
    pub deployment: String,
    pub model_names: Vec<String>,
    pub engine: Option<cairn_inference::profile::Server>,
    pub native: bool,
    pub keyed: bool,
}

pub(crate) fn route_carries_key(
    headers: &[(String, String)],
    key: Option<&DeploymentApiKey>,
) -> bool {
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
    Ok(AdapterHost {
        executor: deployment.head.as_str().to_string(),
        deployment: deployment.id.as_str().to_string(),
        model_names,
        engine,
        native,
        keyed: route_carries_key(&endpoint.headers, inference_keys::key(&id).as_ref()),
    })
}

pub(crate) enum Asked {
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

pub(crate) fn declare(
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

pub(crate) async fn served_now(orch: &Orchestrator) -> Result<Vec<ServedModel>, String> {
    let mut inventory = served_inventory(orch).await?;
    let records = load_inventory(&orch.db.local).await?;
    let unpromoted = super::inference_generate::promotion::Gate::load(&orch.db.local)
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
        let key = inference_keys::key(&deployment.id);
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
    let api_key = inference_keys::key(deployment);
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

pub(crate) fn withdraw(deployment: &DeploymentId) -> Withdrawal {
    let withdrawal = withdrawal_of(deployment);
    withdrawal.withdraw();
    withdrawal
}

pub(crate) fn renew(deployment: &DeploymentId) {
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

pub(crate) fn ready_profile_blocking(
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

struct Pace {
    poll_every: Duration,
    slice: Duration,
}

const PACE: Pace = Pace {
    poll_every: Duration::from_secs(2),
    slice: Duration::from_millis(250),
};

struct Patience<'a, C, W> {
    budget: Option<Duration>,
    model: &'a str,
    cancelled: C,
    waiting: W,
}

fn wait<C: Fn() -> bool, W: FnMut(&str)>(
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

pub(crate) fn measures() -> BTreeMap<DeploymentId, EngineMeasure> {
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

async fn probe(
    deployment: &Deployment,
    address: &str,
    key: Option<&DeploymentApiKey>,
    served_name: &str,
) -> (EngineMeasure, bool) {
    let client = cairn_tls::client();
    let body = |url: String| async move {
        let response = client
            .get(url)
            .keyed(key)
            .timeout(MEASURE_TIMEOUT)
            .send()
            .await
            .map_err(|_| ())?;
        if !response.status().is_success() {
            return Ok(None);
        }
        Ok::<_, ()>(response.text().await.ok())
    };
    let models = body(format!("{}/models", deployment.api_base(address))).await;
    let metrics = body(deployment.metrics_url(address)).await;
    let answered = models.is_ok() || metrics.is_ok();
    let measure = EngineMeasure {
        max_model_len: models
            .ok()
            .flatten()
            .and_then(|body| served::max_model_len(&body, served_name)),
        kv_cache_tokens: metrics
            .ok()
            .flatten()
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
pub(crate) mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeSet;

    use cairn_models::types::catalog::{Modality, VerbKind};

    use super::*;

    const FAST: Pace = Pace {
        poll_every: Duration::from_millis(2),
        slice: Duration::from_millis(1),
    };

    fn handle() -> RequestHandle {
        RequestHandle {
            id: 7,
            pool: "bginf-sp1+bginf-sp2".into(),
            deployment: "dsv4f-tp2".into(),
            model: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
        }
    }

    fn ready() -> Route {
        Route {
            deployment: "dsv4f-tp2".into(),
            pool: "bginf-sp1+bginf-sp2".into(),
            api_base: "http://10.20.20.40:8888/v1".into(),
            served_name: "deepseek-v4-flash-vision-exp".into(),
            decide_wire: Default::default(),
            decide_measured_by: crate::models::decision::MeasuredBy::Logprobs,
            segment_packers: vec![],
            context_length: Some(1_048_576),
            api_key: None,
            withdrawal: Default::default(),
        }
    }

    fn waiting(said: &str) -> Asked {
        Asked::Waiting {
            handle: handle(),
            said: said.into(),
        }
    }

    fn patience<'a>(
        budget: Option<Duration>,
        cancelled: impl Fn() -> bool + 'a,
        heard: &'a RefCell<Vec<String>>,
    ) -> Patience<'a, impl Fn() -> bool + 'a, impl FnMut(&str) + 'a> {
        Patience {
            budget,
            model: "dsv4-flash",
            cancelled,
            waiting: move |said: &str| heard.borrow_mut().push(said.to_string()),
        }
    }

    pub(crate) fn waited_for(
        first: Asked,
        heard: &RefCell<Vec<String>>,
        polls: impl FnMut(&RequestHandle) -> Result<Asked, String>,
    ) -> Result<Route, String> {
        wait(first, &FAST, patience(None, || false, heard), polls, |_| {
            panic!("an uncancelled caller cancels nothing")
        })
    }

    #[test]
    fn a_loaded_model_answers_without_waiting() {
        let heard = RefCell::new(Vec::new());
        let expected = ready();
        let route = wait(
            Asked::Ready(expected.clone()),
            &FAST,
            patience(None, || false, &heard),
            |_| panic!("a ready request is not polled"),
            |_| panic!("a ready request is not cancelled"),
        )
        .unwrap();
        assert_eq!(route, expected);
        assert!(heard.borrow().is_empty());
    }

    #[test]
    fn an_unloaded_model_is_waited_on_visibly_until_it_is_ready() {
        let heard = RefCell::new(Vec::new());
        let polls = Cell::new(0);
        let route = wait(
            waiting("builds draining"),
            &FAST,
            patience(None, || false, &heard),
            |_| {
                polls.set(polls.get() + 1);
                Ok(match polls.get() {
                    1 => waiting("builds draining"),
                    2 | 3 => waiting("loading"),
                    _ => Asked::Ready(ready()),
                })
            },
            |_| panic!("an answered wait cancels nothing"),
        )
        .unwrap();
        assert_eq!(route.served_name, "deepseek-v4-flash-vision-exp");
        assert_eq!(*heard.borrow(), ["builds draining", "loading"]);
    }

    #[test]
    fn a_cancelled_caller_is_released_and_cancels_its_request() {
        let heard = RefCell::new(Vec::new());
        let cancelled = Cell::new(None);
        let error = wait(
            waiting("loading"),
            &FAST,
            patience(None, || true, &heard),
            |_| Ok(waiting("loading")),
            |handle| cancelled.set(Some(handle.id)),
        )
        .unwrap_err();
        assert_eq!(cancelled.get(), Some(7));
        assert!(error.contains("stopped waiting for dsv4-flash"), "{error}");
        assert!(error.contains("loading"), "{error}");
    }

    #[test]
    fn a_spent_budget_releases_the_caller_and_leaves_the_request_to_load() {
        let heard = RefCell::new(Vec::new());
        let error = wait(
            waiting("loading, given up at 12:40"),
            &FAST,
            patience(Some(Duration::ZERO), || false, &heard),
            |_| panic!("a spent budget does not poll"),
            |_| panic!("a spent budget leaves the request queued"),
        )
        .unwrap_err();
        assert!(error.contains("stays queued"), "{error}");
        assert!(error.contains("request #7"), "{error}");
        assert!(error.contains("loading, given up at 12:40"), "{error}");
    }

    #[test]
    fn a_failed_load_ends_the_wait_with_its_reason() {
        let heard = RefCell::new(Vec::new());
        let error = wait(
            waiting("loading"),
            &FAST,
            patience(None, || false, &heard),
            |_| Err("dsv4f-tp2 did not load: health timed out".to_string()),
            |_| panic!("a failed request is not cancelled"),
        )
        .unwrap_err();
        assert_eq!(error, "dsv4f-tp2 did not load: health timed out");
    }

    #[test]
    fn a_declaration_lies_over_the_record_and_one_for_no_profile_changes_nothing() {
        let mut inventory = Inventory::from_yaml(
            r#"
models:
  - {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
profiles:
  - id: dsv4f-tp2
    model: {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
    servedName: deepseek-v4-flash-vision-exp
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
deployments: []
machines: []
"#,
        )
        .unwrap();
        let declarations = BTreeMap::from([
            (
                "dsv4f-tp2".to_string(),
                InferenceProfileDeclaration {
                    verbs: Some(BTreeSet::from([VerbKind::Session, VerbKind::Decide])),
                    input_modalities: Some(vec![Modality::Text, Modality::Image]),
                    output_modalities: Some(vec![Modality::Text]),
                },
            ),
            (
                "gone".to_string(),
                InferenceProfileDeclaration {
                    verbs: Some(BTreeSet::from([VerbKind::Embed])),
                    ..Default::default()
                },
            ),
        ]);
        let before = inventory.clone();
        declare(&mut inventory, &declarations);
        let profile: &InferenceProfile =
            &inventory.profiles[&InferenceProfileId::from("dsv4f-tp2")];
        assert_eq!(
            profile.verbs,
            Some(BTreeSet::from([VerbKind::Session, VerbKind::Decide]))
        );
        assert_eq!(
            profile
                .modalities
                .as_ref()
                .map(ToString::to_string)
                .as_deref(),
            Some("text+image → text")
        );
        assert_eq!(inventory.profiles.len(), before.profiles.len());
    }
}
