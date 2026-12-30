#[doc(hidden)]
pub mod adapter;
pub(crate) use adapter::{packer_endpoints, segments_endpoint};
#[doc(hidden)]
pub mod playground;

pub(crate) use playground::try_trial;

use std::sync::Mutex;
use std::time::Duration;

use cairn_inference::{ServedDeployment, ServedModel};
use cairn_models::embed::{families, local_server_limits};
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::embed::{EmbedRoute, EMBED_TIMEOUT};
use cairn_models::interface::{SelectedOffer, Unable};
use cairn_models::types::catalog::{
    DiscoveredModel, SegmentCapabilities, ServedVerb, Verb, VerbKind, Wire,
};
use cairn_models::types::decision::DecideCapabilities;
use cairn_models::types::embedding::EmbeddingCapabilities;
use cairn_models::types::tokenizers::tokenizer_for;

#[doc(hidden)]
pub use cairn_models::types::catalog::INFERENCE_BACKEND_KEY;

use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::models::decision::DecisionFailure;
use crate::orchestrator::inference_route::{self, ready_blocking};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::run_db_blocking;
use cairn_models::discovery::{Deadline, DiscoveryFailure};

pub(crate) const INFERENCE_BACKEND_NAME: &str = "Cairn inference";

#[doc(hidden)]
pub fn provider_serves() -> Vec<ServedVerb> {
    let wire = Wire::OpenAiChatCompletions;
    let mut serves = ServedVerb::conversation(wire);
    serves.push(ServedVerb {
        verb: Verb::Decide(DecideCapabilities::measured(
            crate::models::decision::MeasuredBy::Logprobs,
        )),
        wire,
    });
    serves
}

fn family_embedding(model_id: &str, deployment: &ServedDeployment) -> EmbeddingCapabilities {
    let family_id = match &deployment.upstream_id {
        Some(upstream) if families::family(model_id).is_none() => upstream.as_str(),
        _ => model_id,
    };
    families::capabilities(family_id, None, false, local_server_limits(None))
}

#[doc(hidden)]
pub fn embedding_offer(served: &ServedModel) -> Option<Result<EmbeddingCapabilities, String>> {
    let embedders: Vec<&ServedDeployment> = served.serving(VerbKind::Embed).collect();
    let (first, others) = embedders.split_first()?;
    let mut capabilities = family_embedding(&served.id, first);
    for other in others {
        let theirs = family_embedding(&served.id, other);
        if (theirs.native_dims, &theirs.purpose)
            != (capabilities.native_dims, &capabilities.purpose)
        {
            return Some(Err(format!(
                "cannot embed: its deployments {} and {} embed differently ({} against {}), so their vectors cannot share one model id",
                first.deployment,
                other.deployment,
                capabilities.summary(),
                theirs.summary()
            )));
        }
        if !first.same_weights(other) {
            return Some(Err(format!(
                "cannot embed: its deployments {} and {} are not shown to load the same weights (the same pinned files and quantization), so their vectors cannot share one model id; pin the same weights on both, or declare embed on one",
                first.deployment, other.deployment
            )));
        }
    }
    let input_limit = served
        .embed_input_limit()
        .and_then(|tokens| u32::try_from(tokens).ok());
    capabilities.limits = local_server_limits(input_limit);
    Some(Ok(capabilities))
}

fn segment_capabilities<'a>(
    mut deployments: impl Iterator<Item = &'a ServedDeployment>,
) -> SegmentCapabilities {
    let Some(first) = deployments.next() else {
        return SegmentCapabilities::default();
    };
    let mut capabilities = SegmentCapabilities {
        supports_segments: first.decide_supports_segments,
        segment_codecs: first.decide_segment_codecs.clone(),
        segment_frames: first.decide_segment_frames.clone(),
    };
    for deployment in deployments {
        capabilities.supports_segments &= deployment.decide_supports_segments;
        capabilities
            .segment_codecs
            .retain(|codec| deployment.decide_segment_codecs.contains(codec));
        capabilities
            .segment_frames
            .retain(|frame| deployment.decide_segment_frames.contains(frame));
    }
    capabilities
}

#[doc(hidden)]
pub fn decision_offer(served: &ServedModel) -> Option<Result<ServedVerb, String>> {
    use cairn_inference::profile::DecideWire;

    let mut deployments = served.serving(VerbKind::Decide);
    let first = deployments.next()?;
    let segments = segment_capabilities(served.serving(VerbKind::Decide));
    let mut capabilities = DecideCapabilities {
        measured_by: first.decide_measured_by,
        supports_segments: segments.supports_segments,
        supports_images: first.decide_supports_images,
        supports_post_context_adapters: first.decide_supports_post_context_adapters,
        segment_codecs: segments.segment_codecs,
        segment_frames: segments.segment_frames,
    };
    for other in deployments {
        capabilities.supports_images &= other.decide_supports_images;
        capabilities.supports_post_context_adapters &= other.decide_supports_post_context_adapters;
        if (first.decide_wire, first.decide_measured_by)
            != (other.decide_wire, other.decide_measured_by)
        {
            return Some(Err(format!(
                "cannot decide: its deployments {} and {} answer over different wires or measurements ({} over {} against {} over {}); declare the same decideWire and decideMeasuredBy on both, or declare decide on one",
                first.deployment, other.deployment,
                first.decide_measured_by.as_str(), first.decide_wire.as_str(),
                other.decide_measured_by.as_str(), other.decide_wire.as_str()
            )));
        }
    }
    Some(Ok(ServedVerb {
        verb: Verb::Decide(capabilities),
        wire: match first.decide_wire {
            DecideWire::OpenAiChat => Wire::OpenAiChatCompletions,
            DecideWire::SystemOne => Wire::SystemOne,
        },
    }))
}

#[doc(hidden)]
pub fn serves_for(served: &ServedModel) -> Vec<ServedVerb> {
    let verbs = served.verbs();
    let mut serves: Vec<ServedVerb> = provider_serves()
        .into_iter()
        .filter(|carried| {
            carried.verb.kind() != VerbKind::Decide && verbs.contains(&carried.verb.kind())
        })
        .map(|mut carried| {
            if let Verb::Complete(capabilities) = &mut carried.verb {
                *capabilities = segment_capabilities(served.serving(VerbKind::Complete));
            }
            carried
        })
        .collect();
    if let Some(Ok(decide)) = decision_offer(served) {
        serves.push(decide);
    }
    if let Some(Ok(capabilities)) = embedding_offer(served) {
        serves.push(ServedVerb {
            verb: Verb::Embed(capabilities),
            wire: Wire::OpenAiEmbeddings,
        });
    }
    serves
}

#[doc(hidden)]
pub fn unable(served: &[ServedModel]) -> Vec<Unable> {
    served
        .iter()
        .flat_map(|model| {
            [
                (
                    VerbKind::Embed,
                    embedding_offer(model).map(|offer| offer.map(|_| ())),
                ),
                (
                    VerbKind::Decide,
                    decision_offer(model).map(|offer| offer.map(|_| ())),
                ),
            ]
            .into_iter()
            .filter_map(|(verb, offer)| match offer? {
                Ok(()) => None,
                Err(why) => Some(Unable {
                    model: model.id.clone(),
                    verb,
                    why,
                }),
            })
        })
        .collect()
}

static UNABLE: Mutex<Vec<Unable>> = Mutex::new(Vec::new());

pub(crate) fn unable_now() -> Vec<Unable> {
    UNABLE
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

pub(crate) fn embed_route(
    orch: &Orchestrator,
    model: &str,
) -> Result<(EmbedRoute, String), String> {
    let route = ready_blocking(
        orch,
        model,
        VerbKind::Embed,
        "an embedding",
        Some(EMBED_TIMEOUT),
        || false,
        |said| log::info!("inference: an embedding waits for {model}: {said}"),
    )?;
    Ok(embedding_target(route))
}

pub(crate) fn embed_route_now(
    orch: &Orchestrator,
    model: &str,
) -> Result<Option<(EmbedRoute, String)>, String> {
    match run_db_blocking(|| inference_route::ask(orch, model, VerbKind::Embed, "an embedding"))? {
        inference_route::Asked::Ready(route) => Ok(Some(embedding_target(route))),
        inference_route::Asked::Waiting { .. } => Ok(None),
    }
}

#[doc(hidden)]
pub fn embedding_target(route: inference_route::Route) -> (EmbedRoute, String) {
    (adapter::embed_route(&route), route.served_name)
}

pub fn discovered(served: &ServedModel) -> DiscoveredModel {
    DiscoveredModel {
        maker: None,
        id: served.id.clone(),
        model: served.id.clone(),
        display_name: served.id.clone(),
        description: None,
        hidden: false,
        is_default: false,
        default_reasoning_effort: None,
        supported_reasoning_efforts: vec![],
        context_window: served
            .context_length()
            .and_then(|tokens| i64::try_from(tokens).ok()),
        canonical_slug: served.upstream_id().map(str::to_string),
        serving_account_ids: vec![],
        pricing: None,
        supported_parameters: vec![],
        router: false,
        modalities: Some(served.modalities()),
        serves: Some(serves_for(served)),
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer: tokenizer_for(INFERENCE_BACKEND_KEY, &served.id, Some(&served.id)),
    }
}

pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
    deadline: Deadline,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    let served = run_db_blocking(|| async move {
        tokio::time::timeout(deadline.remaining(), inference_route::served_now(orch))
            .await
            .unwrap_or_else(|_| Err("reading the served models ran out of time".to_string()))
    });
    match served {
        Ok(served) => {
            *UNABLE.lock().unwrap_or_else(|error| error.into_inner()) = unable(&served);
            (served.iter().map(discovered).collect(), None)
        }
        Err(error) => (Vec::new(), Some(DiscoveryFailure::transient(error))),
    }
}

#[doc(hidden)]
pub fn live_catalog(
    orch: &Orchestrator,
    catalog: &mut cairn_models::types::catalog::ProviderModelCatalog,
) {
    match run_db_blocking(|| crate::fleet::models::view(orch)) {
        Ok(view) => attach_availability(&mut catalog.models, &view),
        Err(error) => {
            catalog.models.clear();
            catalog.error = Some(format!("Could not read live placement: {error}"));
        }
    }
}

pub(crate) type AvailabilitySnapshot = std::collections::BTreeMap<
    String,
    std::collections::BTreeMap<VerbKind, cairn_models::types::catalog::ModelAvailability>,
>;

pub(crate) async fn availability_snapshot(
    orch: &Orchestrator,
) -> Result<AvailabilitySnapshot, String> {
    let view = crate::fleet::models::view(orch).await?;
    let mut models = orch.raw_inference_models()?;
    attach_availability(&mut models, &view);
    Ok(models
        .into_iter()
        .map(|mut model| {
            for availability in model.availability_by_verb.values_mut() {
                if let cairn_models::types::catalog::ModelAvailability::Loading {
                    elapsed_ms, ..
                } = availability
                {
                    *elapsed_ms = 0;
                }
            }
            (model.id, model.availability_by_verb)
        })
        .collect())
}

#[doc(hidden)]
pub fn attach_availability(
    models: &mut Vec<DiscoveredModel>,
    view: &crate::fleet::models::ModelsView,
) {
    models.retain_mut(|model| {
        model.availability_by_verb = model
            .serves
            .iter()
            .flatten()
            .filter_map(|served| {
                availability(view, &model.model, served.verb.kind())
                    .map(|availability| (served.verb.kind(), availability))
            })
            .collect();
        if let Some(serves) = &mut model.serves {
            serves.retain(|served| model.availability_by_verb.contains_key(&served.verb.kind()));
        }
        model.availability = model
            .availability_by_verb
            .values()
            .max_by_key(|availability| {
                use cairn_models::types::catalog::ModelAvailability;
                match availability {
                    ModelAvailability::Loaded { .. } => (0, 0),
                    ModelAvailability::Loadable {
                        expected_load_ms, ..
                    }
                    | ModelAvailability::Loading {
                        expected_load_ms, ..
                    } => (1, expected_load_ms.unwrap_or(u64::MAX)),
                }
            })
            .cloned();
        model.availability.is_some()
    });
}

pub(crate) fn resident_segment_decision_route(
    orch: &Orchestrator,
    offer: &SelectedOffer,
    _admitted: &crate::backends::Admitted,
    codec: Option<&str>,
    frame: Option<&str>,
) -> Result<Option<(DecisionRoute, String)>, String> {
    let (Some(codec), Some(frame)) = (codec, frame) else {
        return Ok(None);
    };
    if offer.provider != cairn_models::types::catalog::INFERENCE_BACKEND_KEY {
        return Ok(None);
    }
    let route = run_db_blocking(|| {
        inference_route::resident_segment_route(orch, &offer.model, codec, frame)
    })?;
    Ok(route.map(|route| {
        (
            adapter::decision_route(&route, offer.served.verb.decide()),
            route.served_name,
        )
    }))
}

#[doc(hidden)]
pub fn availability(
    view: &crate::fleet::models::ModelsView,
    model: &str,
    verb: VerbKind,
) -> Option<cairn_models::types::catalog::ModelAvailability> {
    use crate::fleet::models::settings::SettingOrigin;
    use cairn_inference::control::Phase;
    use cairn_models::types::catalog::ModelAvailability;

    let deployment = view
        .routes
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(model))?
        .1
        .get(&verb)?;
    let placement = view.placement(deployment)?;
    if placement.refused.is_some() {
        return None;
    }
    let pool = view
        .pools
        .iter()
        .find(|pool| Some(&pool.key) == placement.pool.as_ref())?;
    let pool_name = pool.key.to_string();
    let expected_load_ms = match pool.settings.load_bound.origin {
        SettingOrigin::Measured(load) => Some(load.secs.saturating_mul(1_000)),
        _ => None,
    };
    if let Some(resident) = pool.residents.iter().find(|r| &r.deployment == deployment) {
        let since = match resident.phase.as_ref() {
            Some(Phase::Healthy { .. }) => {
                return Some(ModelAvailability::Loaded { pool: pool_name })
            }
            Some(Phase::Starting { requested_ms, .. }) => Some(*requested_ms),
            Some(Phase::Reserving { since_ms, .. }) => Some(*since_ms),
            None => Some(resident.loading_since.unwrap_or(resident.chosen_at)),
            _ => None,
        };
        if let Some(since) = since {
            return Some(ModelAvailability::Loading {
                pool: pool_name,
                expected_load_ms,
                elapsed_ms: u64::try_from(view.now.saturating_sub(since)).unwrap_or(0),
            });
        }
    }
    Some(ModelAvailability::Loadable {
        pool: pool_name,
        expected_load_ms,
    })
}

fn completion_requester(project_id: Option<&str>) -> String {
    match project_id {
        Some(project) => format!("a completion in project {project}"),
        None => "a completion".to_string(),
    }
}

fn decision_requester(project_id: Option<&str>) -> String {
    match project_id {
        Some(project) => format!("a decision in project {project}"),
        None => "a decision".to_string(),
    }
}

#[derive(Debug, Clone, Copy)]
pub struct InferenceBackend;

impl AgentBackend for InferenceBackend {
    fn name(&self) -> &str {
        INFERENCE_BACKEND_KEY
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::window_share_delivery_bytes(context_window_tokens)
    }

    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err("Cairn inference's models are its deployments, read by the catalog refresh".into())
    }

    fn serves(&self, _orch: &Orchestrator, _project_id: Option<&str>) -> Vec<ServedVerb> {
        provider_serves()
    }

    fn zero_data_retention(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _provider: &str,
        model: &str,
    ) -> Result<crate::backends::retention::ZdrMet, String> {
        Ok(crate::backends::retention::ZdrMet {
            basis: cairn_models::interface::retention::ZdrBasis::OperatorHardware,
            detail: format!(
                "{model} runs on a Cairn inference deployment, on hardware this workspace enrolled"
            ),
            exclude: Vec::new(),
        })
    }

    fn decision_route(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        offer: &SelectedOffer,
        _admitted: &crate::backends::Admitted,
    ) -> Result<(DecisionRoute, String), DecisionFailure> {
        let mut loading = false;
        let ready = ready_blocking(
            orch,
            &offer.model,
            VerbKind::Decide,
            &decision_requester(project_id),
            Some(Duration::ZERO),
            || false,
            |_| loading = true,
        );
        let route = ready.map_err(|error| {
            if loading {
                DecisionFailure::NotReady(error)
            } else {
                DecisionFailure::Failed(error)
            }
        })?;
        Ok((
            adapter::decision_route(&route, offer.served.verb.decide()),
            route.served_name,
        ))
    }

    fn response_completion_availability(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        _project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        let inventory = run_db_blocking(|| inference_route::served_inventory(orch))?;
        inference_route::resolve_model(&inventory, model).map(|_| ())
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        let route = ready_blocking(
            orch,
            &request.model,
            VerbKind::Complete,
            &completion_requester(request.project_id.as_deref()),
            Some(request.timeout),
            || false,
            |said| {
                log::info!(
                    "inference: a completion waits for {}: {said}",
                    request.model
                )
            },
        )
        .map_err(CompletionError::Upstream)?;
        Ok(adapter::complete(
            orch.models_runtime().complete.as_ref(),
            &route,
            request,
            &orch.segment_ids,
        )?)
    }

    fn relay_route(
        &self,
        orch: &Orchestrator,
        request: crate::backends::relay::RelayRequest<'_>,
        _admitted: crate::backends::Admitted,
    ) -> Result<cairn_models::interface::relay::RelayRoute, crate::backends::relay::RelayRefusal>
    {
        let crate::backends::relay::RelayRequest {
            model,
            door,
            requester,
            wait,
        } = request;
        let started = std::time::Instant::now();
        let cancel = wait.cancel.clone();
        let budget = wait.budget;
        let route = ready_blocking(
            orch,
            model,
            door.verb(),
            requester,
            Some(budget),
            || cancel.load(std::sync::atomic::Ordering::Relaxed),
            |said| (wait.waiting)(said),
        )
        .map_err(|error| crate::backends::relay::RelayRefusal::of_wait(error, &wait, started))?;
        Ok(adapter::relay_route(&route, model))
    }

    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::InProcess
    }

    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        let adapter = adapter::InferenceAdapter::new(&config);
        crate::backends::http_loop::start_session(config, orch, adapter)
    }

    fn supports_resume(&self) -> bool {
        true
    }

    fn replays_stored_transcript(&self) -> bool {
        true
    }

    fn supports_warm_processes(&self) -> bool {
        false
    }

    fn runtime_launch_capability(
        &self,
        _launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        Ok(crate::backends::stateless_http_runtime_capability(
            "inference-http",
        ))
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
