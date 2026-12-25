use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::models::decision::{
    question_problems, Decision, DecisionNode, DecisionQuestion, MeasuredBy, SegmentSource,
};
use crate::models::RecipeNode;
use cairn_common::home_retention::SEGMENT_IDS_DIR;
use cairn_models::decide::segments::SegmentIds;
use cairn_models::interface::decide::{decide_needs, read_from_chat, DecisionCall, DecisionRoute};
use cairn_models::interface::retention::{CostSource, Requirements, ZeroDataRetention};
use cairn_models::interface::{
    Catalog, ModelScope, Models, NoOffer, OfferQuery, SelectedOffer, Unable,
};
use cairn_models::types::catalog::{VerbKind, Wire};
use cairn_models::types::decision::DecideNeeds;
use cairn_models::types::usage::{BillingUnit, Charge};

use crate::backends::launch::{admit_probe, admit_route};
use crate::backends::Admitted;

use super::decide_adapters::{
    self, AdapterCall, AdapterUse, BucketAdapters, DecideCaller, FleetStager,
};
use super::Orchestrator;

#[doc(hidden)]
pub fn decision_segment_cache(home: &std::path::Path) -> SegmentIds {
    if let Err(error) = std::fs::remove_file(home.join("instinct-segment-ids-v1.json")) {
        if error.kind() != std::io::ErrorKind::NotFound {
            log::warn!("could not remove obsolete decision segment cache: {error}");
        }
    }
    SegmentIds::with_directory(home.join(SEGMENT_IDS_DIR))
}

// WHY: A cold local model must load before it can answer, so this is far above a warm
// decision's sub-second time.
const DECISION_TIMEOUT: Duration = Duration::from_secs(30);

const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

const ALTERNATIVES_NAMED: usize = 3;

const OBSERVATION_TTL: Duration = Duration::from_secs(10 * 60);

#[derive(Default)]
pub(crate) struct DecisionObservations {
    seen: Mutex<HashMap<(String, String), Observation>>,
}

struct Observation {
    unable: Option<String>,
    at: Instant,
}

impl DecisionObservations {
    fn get(&self, offer: &SelectedOffer) -> Option<Option<String>> {
        let seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        seen.get(&(offer.provider.clone(), offer.model.clone()))
            .filter(|observation| observation.at.elapsed() < OBSERVATION_TTL)
            .map(|observation| observation.unable.clone())
    }

    fn record(&self, offer: &SelectedOffer, unable: Option<String>) {
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        seen.insert(
            (offer.provider.clone(), offer.model.clone()),
            Observation {
                unable,
                at: Instant::now(),
            },
        );
    }

    pub(crate) fn unable(&self, provider: &str) -> Vec<Unable> {
        let seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        let mut unable: Vec<Unable> = seen
            .iter()
            .filter(|((key, _), observation)| {
                key == provider && observation.at.elapsed() < OBSERVATION_TTL
            })
            .filter_map(|((_, model), observation)| {
                Some(Unable {
                    model: model.clone(),
                    verb: VerbKind::Decide,
                    why: observation.unable.clone()?,
                })
            })
            .collect();
        unable.sort_by(|a, b| a.model.cmp(&b.model));
        unable
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionDiagnostic {
    pub node_id: String,
    pub node_name: String,
    pub blocking: bool,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DecisionFailure {
    Unanswerable(String),
    Failed(String),
}

impl std::fmt::Display for DecisionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unanswerable(text) | Self::Failed(text) => f.write_str(text),
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct NamedDecision<'a> {
    pub id: &'a str,
    pub name: &'a str,
    pub decision: &'a DecisionNode,
}

fn recipe_decisions(nodes: &[RecipeNode]) -> Vec<NamedDecision<'_>> {
    nodes
        .iter()
        .filter_map(|node| {
            Some(NamedDecision {
                id: &node.id,
                name: &node.name,
                decision: node.decision_config.as_ref()?,
            })
        })
        .collect()
}

fn decision_query(target: Option<&str>) -> OfferQuery<'_> {
    OfferQuery {
        requested: target,
        ..OfferQuery::new(VerbKind::Decide)
    }
}

fn unmeasurable_by(offer: &SelectedOffer, questions: &[DecisionQuestion]) -> Option<String> {
    if offer.measured_by().is_none() {
        return Some(format!(
            "{} on {} serves no decisions over {}",
            offer.model, offer.provider, offer.served.wire
        ));
    }
    let unmeasurable = cairn_models::decide::unmeasurable(questions, offer.served.wire);
    (!unmeasurable.is_empty()).then(|| {
        format!(
            "{} on {} answers decisions over {}, which cannot ask this: {}",
            offer.model,
            offer.provider,
            offer.served.wire,
            unmeasurable.join(" ")
        )
    })
}

fn unsupported_by(offer: &SelectedOffer, needs: &DecideNeeds) -> Option<String> {
    let unmet = offer.served.verb.decide()?.needs_unmet(needs);
    (!unmet.is_empty()).then(|| {
        format!(
            "{} on {} answers decisions over {}, but its offer does not declare {}, so this decision's segments, images or adapter cannot be sent there (read cairn://models/catalog for the flags each offer declares)",
            offer.model,
            offer.provider,
            offer.served.wire,
            unmet.join(", ")
        )
    })
}

fn alternatives(catalog: &Catalog, questions: &[DecisionQuestion], needs: &DecideNeeds) -> String {
    let able: Vec<String> = catalog
        .offers_serving(VerbKind::Decide)
        .into_iter()
        .filter(|offer| {
            unmeasurable_by(offer, questions).is_none() && unsupported_by(offer, needs).is_none()
        })
        .map(|offer| format!("{}/{}", offer.provider, offer.model))
        .collect();
    let mut named = able
        .iter()
        .take(ALTERNATIVES_NAMED)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if able.len() > ALTERNATIVES_NAMED {
        named.push_str(&format!(" and {} more", able.len() - ALTERNATIVES_NAMED));
    }
    named
}

fn by_inputs(
    catalog: &Catalog,
    query: OfferQuery<'_>,
    needs: &DecideNeeds,
) -> Result<Option<SelectedOffer>, String> {
    let mut providers: Vec<String> = catalog
        .offers_serving(VerbKind::Decide)
        .into_iter()
        .map(|offer| offer.provider)
        .collect();
    providers.sort_unstable();
    providers.dedup();
    let reached: Vec<SelectedOffer> = providers
        .iter()
        .filter_map(|provider| {
            catalog
                .offer_for(OfferQuery {
                    provider: Some(provider.as_str()),
                    ..query
                })
                .ok()
        })
        .collect();
    let (mut able, unable): (Vec<SelectedOffer>, Vec<SelectedOffer>) = reached
        .into_iter()
        .partition(|offer| unsupported_by(offer, needs).is_none());
    match able.len() {
        1 => Ok(able.pop()),
        0 if !unable.is_empty() => Err(unable
            .iter()
            .filter_map(|offer| unsupported_by(offer, needs))
            .collect::<Vec<_>>()
            .join("; ")),
        _ => Ok(None),
    }
}

#[doc(hidden)]
pub fn select(
    catalog: &Catalog,
    query: OfferQuery<'_>,
    questions: &[DecisionQuestion],
    needs: &DecideNeeds,
) -> Result<SelectedOffer, String> {
    let named = query
        .requested
        .is_some_and(|requested| !requested.trim().is_empty());
    let offer = match catalog.offer_for(query) {
        Err(refusal) if refusal.ambiguous && needs.any() && query.provider.is_none() => {
            match by_inputs(catalog, query, needs)? {
                Some(offer) => Ok(offer),
                None => Err(refusal),
            }
        }
        other => other,
    };
    let offer = offer.map_err(|mut refusal| {
        let alternatives = alternatives(catalog, questions, needs);
        if named && !alternatives.is_empty() && !refusal.ambiguous {
            let suffix = format!("offers that serve decide: {alternatives}");
            refusal.detail = Some(match refusal.detail.take() {
                Some(detail) => format!("{detail}; {suffix}"),
                None => suffix,
            });
        }
        refusal.to_string()
    })?;
    match unmeasurable_by(&offer, questions).or_else(|| unsupported_by(&offer, needs)) {
        None => Ok(offer),
        Some(refusal) => {
            let alternatives = alternatives(catalog, questions, needs);
            Err(if named && !alternatives.is_empty() {
                format!("{refusal} Offers that serve decide: {alternatives}.")
            } else {
                refusal
            })
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecideRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    pub input: String,
    pub questions: Vec<DecisionQuestion>,
    #[serde(default)]
    pub requirements: Requirements,
    #[serde(default)]
    pub segments: Vec<SegmentSource>,
    #[serde(default)]
    pub segment_codec: Option<String>,
    #[serde(default)]
    pub segment_frame: Option<String>,
    #[serde(default)]
    pub images: Vec<String>,
    #[serde(default)]
    pub adapter: Option<String>,
}

impl DecideRequest {
    fn needs(&self) -> DecideNeeds<'_> {
        DecideNeeds {
            segment_codec: self.segment_codec.as_deref(),
            segment_frame: self.segment_frame.as_deref(),
            ..decide_needs(
                &self.segments,
                &self.images,
                self.adapter.as_deref(),
                &self.questions,
            )
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct DecideAsk<'a> {
    questions: &'a [DecisionQuestion],
    input: &'a str,
    segments: &'a [SegmentSource],
    segment_codec: Option<&'a str>,
    segment_frame: Option<&'a str>,
    images: &'a [String],
    adapter: Option<&'a str>,
    deadline: Option<Instant>,
    bucket: Option<&'a BucketAdapters>,
    resident_only: bool,
    segment_stats: Option<&'a std::cell::Cell<cairn_models::decide::segments::SegmentStats>>,
}

impl<'a> DecideAsk<'a> {
    fn needs(&self) -> DecideNeeds<'a> {
        DecideNeeds {
            segment_codec: self.segment_codec,
            segment_frame: self.segment_frame,
            ..decide_needs(self.segments, self.images, self.adapter, self.questions)
        }
    }
}

fn question_needs(questions: &[DecisionQuestion]) -> DecideNeeds<'static> {
    decide_needs(&[], &[], None, questions)
}

pub(super) fn segment_input_problems(
    segments: &[SegmentSource],
    segment_codec: Option<&str>,
    segment_frame: Option<&str>,
) -> Vec<String> {
    let mut problems = Vec::new();
    for (index, segment) in segments.iter().enumerate() {
        if segment.content.is_empty() {
            problems.push(format!("segment {index} has no content"));
        }
    }
    for (key, value) in [
        ("segmentCodec", segment_codec),
        ("segmentFrame", segment_frame),
    ] {
        let Some(value) = value else { continue };
        if value.trim().is_empty() {
            problems.push(format!(
                "{key} is empty; name one the offer lists, or leave it out for the server's default"
            ));
        } else if segments.is_empty() {
            problems.push(format!(
                "{key} is given without segments, the only input it applies to"
            ));
        }
    }
    problems
}

fn input_problems(request: &DecideRequest) -> Vec<String> {
    let mut problems = segment_input_problems(
        &request.segments,
        request.segment_codec.as_deref(),
        request.segment_frame.as_deref(),
    );
    for (index, image) in request.images.iter().enumerate() {
        if !(image.starts_with("data:image/") && image.contains(";base64,")) {
            problems.push(format!(
                "image {index} is not a data:image/...;base64, URI (begins '{}')",
                image.chars().take(24).collect::<String>()
            ));
        }
    }
    if request
        .adapter
        .as_deref()
        .is_some_and(|adapter| adapter.trim().is_empty())
    {
        problems.push("adapter is empty; name one the server lists, or leave it out".to_string());
    }
    problems
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfferView {
    pub provider: String,
    pub model: String,
    pub measured_by: MeasuredBy,
    pub wire: Wire,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecideOutcome {
    #[serde(flatten)]
    pub decision: Decision,
    pub offer: OfferView,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_source: Option<CostSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_data_retention: Option<ZeroDataRetention>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adapters: Vec<AdapterUse>,
}

#[derive(Default)]
struct DecisionOfferBounds<'a> {
    budget: Option<&'a DecisionBudget>,
    resident_only: bool,
}

impl Orchestrator {
    #[doc(hidden)]
    pub fn resident_shadow_offer(
        &self,
        project_id: &str,
        model: &str,
        codec: &str,
        frame: &str,
    ) -> Option<SelectedOffer> {
        use cairn_models::types::catalog::{ModelAvailability, INFERENCE_BACKEND_KEY};

        let catalog = self
            .catalog(&ModelScope {
                project_id: Some(project_id.to_string()),
            })
            .ok()?;
        let needs = DecideNeeds {
            segments: true,
            segment_codec: Some(codec),
            segment_frame: Some(frame),
            ..DecideNeeds::default()
        };
        catalog
            .models()
            .into_iter()
            .flat_map(|entry| entry.offers)
            .filter(|offer| offer.model == model && offer.provider == INFERENCE_BACKEND_KEY)
            .filter(|offer| {
                matches!(
                    offer.availability_for(VerbKind::Decide),
                    Some(ModelAvailability::Loaded { .. })
                )
            })
            .filter_map(|offer| offer.selected(VerbKind::Decide))
            .find(|offer| {
                offer.served.wire == Wire::SystemOne && unsupported_by(offer, &needs).is_none()
            })
    }

    #[doc(hidden)]
    pub fn decide_shadow_blocking(
        &self,
        project_id: &str,
        offer: &SelectedOffer,
        request: &DecideRequest,
        deadline: Instant,
    ) -> Result<(Decision, cairn_models::decide::segments::SegmentStats), DecisionFailure> {
        let stats = std::cell::Cell::default();
        self.decide_blocking(
            Some(project_id),
            OfferQuery {
                requested: Some(&offer.model),
                provider: Some(&offer.provider),
                ..OfferQuery::new(VerbKind::Decide)
            },
            DecideAsk {
                questions: &request.questions,
                input: &request.input,
                segments: &request.segments,
                segment_codec: request.segment_codec.as_deref(),
                segment_frame: request.segment_frame.as_deref(),
                deadline: Some(deadline),
                resident_only: true,
                segment_stats: Some(&stats),
                ..DecideAsk::default()
            },
            &request.requirements,
            None,
        )
        .map(|(decision, _, _, _)| (decision, stats.get()))
    }

    pub(crate) fn decision_offer(
        &self,
        project_id: Option<&str>,
        query: OfferQuery<'_>,
        questions: &[DecisionQuestion],
        requirements: &Requirements,
    ) -> Result<(SelectedOffer, Admitted), DecisionFailure> {
        self.decision_offer_bounded(
            project_id,
            query,
            questions,
            &question_needs(questions),
            requirements,
            DecisionOfferBounds::default(),
        )
    }
    fn decision_offer_bounded(
        &self,
        project_id: Option<&str>,
        query: OfferQuery<'_>,
        questions: &[DecisionQuestion],
        needs: &DecideNeeds,
        requirements: &Requirements,
        bounds: DecisionOfferBounds<'_>,
    ) -> Result<(SelectedOffer, Admitted), DecisionFailure> {
        let DecisionOfferBounds {
            budget,
            resident_only,
        } = bounds;
        let scope = ModelScope {
            project_id: project_id.map(str::to_string),
        };
        for _ in 0..32 {
            let catalog = self.catalog(&scope).map_err(DecisionFailure::Failed)?;
            let offer =
                select(&catalog, query, questions, needs).map_err(DecisionFailure::Unanswerable)?;
            if resident_only && offer.served.wire != Wire::SystemOne {
                return Err(DecisionFailure::Unanswerable(
                    "no healthy resident SystemOne offer".into(),
                ));
            }
            let admitted = admit_route(self, &offer, requirements, project_id, VerbKind::Decide)
                .map_err(DecisionFailure::Unanswerable)?;
            if resident_only
                || self
                    .confirm_offer(project_id, &offer, budget)
                    .map_err(DecisionFailure::Failed)?
            {
                return Ok((offer, admitted));
            }
        }
        Err(DecisionFailure::Unanswerable(
            "no decision-capable offer could be confirmed".to_string(),
        ))
    }

    pub(crate) fn decision_target(
        &self,
        project_id: Option<&str>,
        decision: &DecisionNode,
    ) -> Result<Option<String>, String> {
        let allotment = match &decision.models {
            Some(models) => models.clone(),
            None => match self.get_settings().decision_model {
                Some(raw) => vec![cairn_config::allotment::AllotmentEntry::parse(&raw)?],
                None => return Ok(None),
            },
        };
        let record = self
            .select_models(
                project_id,
                &allotment,
                VerbKind::Decide,
                &Default::default(),
                Default::default(),
            )
            .map_err(String::from)?;
        Ok(Some(cairn_config::allotment::model_ref(&record.chosen)))
    }

    #[doc(hidden)]
    pub fn decision_inputs(&self, project_id: Option<&str>) -> Result<String, String> {
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        let mut offers: Vec<String> = catalog
            .offers_serving(VerbKind::Decide)
            .into_iter()
            .map(|offer| format!("{}/{}@{}", offer.provider, offer.model, offer.served.wire))
            .collect();
        offers.sort_unstable();
        Ok(format!(
            "decisionModel={:?}; decide={}",
            self.get_settings().decision_model,
            offers.join(",")
        ))
    }

    #[doc(hidden)]
    pub fn node_decision_offer(
        &self,
        project_id: Option<&str>,
        decision: &DecisionNode,
    ) -> Result<SelectedOffer, DecisionFailure> {
        let target = self
            .decision_target(project_id, decision)
            .map_err(DecisionFailure::Unanswerable)?;
        self.decision_offer(
            project_id,
            decision_query(target.as_deref()),
            &decision.questions,
            &Requirements::default(),
        )
        .map(|(offer, _)| offer)
    }

    fn confirm_offer(
        &self,
        project_id: Option<&str>,
        offer: &SelectedOffer,
        budget: Option<&DecisionBudget>,
    ) -> Result<bool, String> {
        if !read_from_chat(offer.served.wire) {
            return Ok(true);
        }
        if let Some(unable) = self.decision_observations.get(offer) {
            return Ok(unable.is_none());
        }
        let admitted = admit_probe(self, offer)?;
        let (route, model) = self.decision_route(project_id, offer, &admitted)?;
        let complete = self.models_runtime.complete.clone();
        let mut budget = budget.cloned();
        if let Some(budget) = budget.as_mut() {
            budget.offer_identity = Some((offer.provider.clone(), offer.model.clone()));
        }
        let outcome = std::thread::spawn(move || {
            let bounded = budget.as_ref().map(|budget| BudgetedComplete {
                inner: complete.as_ref(),
                budget,
                probe: true,
            });
            let transport: &dyn cairn_models::interface::complete::Complete = bounded
                .as_ref()
                .map(|c| c as &dyn cairn_models::interface::complete::Complete)
                .unwrap_or(complete.as_ref());
            cairn_models::decide::probe(transport, &route, &model, PROBE_TIMEOUT)
        })
        .join()
        .map_err(|_| "the decision capability probe panicked".to_string())?;
        match outcome {
            Ok(()) => {
                self.decision_observations.record(offer, None);
                Ok(true)
            }
            Err(error) => match error.incapability() {
                Some(why) => {
                    self.decision_observations.record(offer, Some(why));
                    Ok(false)
                }
                None => Err(format!(
                    "{} on {} could not be confirmed to answer decisions: {error}",
                    offer.model, offer.provider
                )),
            },
        }
    }

    fn decision_route(
        &self,
        project_id: Option<&str>,
        offer: &SelectedOffer,
        admitted: &Admitted,
    ) -> Result<(DecisionRoute, String), String> {
        crate::backends::backend_for_name(Some(&offer.provider))
            .decision_route(self, project_id, offer, admitted)
    }

    pub fn decision_diagnostics(
        &self,
        nodes: &[RecipeNode],
        project_id: Option<&str>,
    ) -> Vec<DecisionDiagnostic> {
        self.diagnose_decisions(
            &recipe_decisions(nodes),
            project_id,
            "Saving or launching the recipe",
        )
    }

    pub(crate) fn diagnose_decisions(
        &self,
        nodes: &[NamedDecision<'_>],
        project_id: Option<&str>,
        gate: &str,
    ) -> Vec<DecisionDiagnostic> {
        let scope = ModelScope {
            project_id: project_id.map(str::to_string),
        };
        let catalog = self.catalog(&scope);
        nodes
            .iter()
            .filter_map(|node| {
                let decision = node.decision;
                let report = |blocking: bool, rest: String| DecisionDiagnostic {
                    node_id: node.id.to_string(),
                    node_name: node.name.to_string(),
                    blocking,
                    message: format!("Decision node '{}' {rest}", node.name),
                };
                let catalog = match &catalog {
                    Ok(catalog) => catalog,
                    Err(error) => {
                        return Some(report(
                            true,
                            format!("can't be checked: the model catalog could not be read: {error}"),
                        ))
                    }
                };
                let target = match self.decision_target(project_id, decision) {
                    Ok(target) => target,
                    Err(refusal) => return Some(report(true, format!("can't be answered: {refusal}"))),
                };
                let needs = question_needs(&decision.questions);
                let offer = match select(catalog, decision_query(target.as_deref()), &decision.questions, &needs)
                {
                    Ok(offer) => offer,
                    Err(refusal) => return Some(report(true, format!("can't be answered: {refusal}"))),
                };
                (read_from_chat(offer.served.wire)
                    && self.decision_observations.get(&offer).is_none())
                .then(|| {
                    report(
                        false,
                        format!(
                            "will be answered by {} on {} from logprobs, which has not been seen to answer yet. {gate} asks it one probe question first.",
                            offer.model, offer.provider
                        ),
                    )
                })
            })
            .collect()
    }

    pub(crate) fn decision_problems(
        &self,
        nodes: &[RecipeNode],
        project_id: Option<&str>,
    ) -> Vec<String> {
        self.named_decision_problems(&recipe_decisions(nodes), project_id)
    }

    pub(crate) fn named_decision_problems(
        &self,
        nodes: &[NamedDecision<'_>],
        project_id: Option<&str>,
    ) -> Vec<String> {
        nodes
            .iter()
            .filter_map(|node| {
                self.node_decision_offer(project_id, node.decision)
                    .err()
                    .map(|refusal| {
                        format!("Decision node '{}' can't be answered: {refusal}", node.name)
                    })
            })
            .collect()
    }

    #[doc(hidden)]
    pub fn refuse_unanswerable_decisions(
        &self,
        nodes: &[RecipeNode],
        project_id: Option<&str>,
    ) -> Result<(), String> {
        match self.decision_problems(nodes, project_id).as_slice() {
            [] => Ok(()),
            problems => Err(problems.join("\n")),
        }
    }

    #[doc(hidden)]
    pub async fn decide(
        &self,
        project_id: Option<&str>,
        decision: &DecisionNode,
        input: String,
    ) -> Result<Decision, DecisionFailure> {
        let orch = self.clone();
        let project_id = project_id.map(str::to_string);
        let decision = decision.clone();
        let problems = decide_adapters::adapter_problems(None, &decision.questions);
        if !problems.is_empty() {
            return Err(DecisionFailure::Unanswerable(format!(
                "This decision can't be sent: {}.",
                problems.join("; ")
            )));
        }
        if decide_adapters::names_bucket_uri(None, &decision.questions) {
            return Err(DecisionFailure::Unanswerable(
                "bucket adapters need a calling run".into(),
            ));
        }
        tokio::task::spawn_blocking(move || {
            let target = orch
                .decision_target(project_id.as_deref(), &decision)
                .map_err(DecisionFailure::Unanswerable)?;
            orch.decide_blocking(
                project_id.as_deref(),
                decision_query(target.as_deref()),
                DecideAsk {
                    questions: &decision.questions,
                    input: &input,
                    ..DecideAsk::default()
                },
                &Requirements::default(),
                None,
            )
            .map(|(decision, _, _, _)| decision)
        })
        .await
        .map_err(|error| DecisionFailure::Failed(format!("the decision task failed: {error}")))?
    }

    pub async fn decide_named(
        &self,
        project_id: Option<&str>,
        request: DecideRequest,
    ) -> Result<DecideOutcome, DecisionFailure> {
        self.decide_named_with_budget(project_id, request, None, None, None)
            .await
    }

    pub async fn decide_named_until(
        &self,
        project_id: Option<&str>,
        request: DecideRequest,
        deadline: Instant,
        caller: Option<DecideCaller>,
    ) -> Result<DecideOutcome, DecisionFailure> {
        self.decide_named_with_budget(project_id, request, None, Some(deadline), caller)
            .await
    }
    #[doc(hidden)]
    pub async fn decide_named_bounded(
        &self,
        project_id: Option<&str>,
        request: DecideRequest,
        budget: DecisionBudget,
    ) -> Result<DecideOutcome, DecisionFailure> {
        let deadline = budget.deadline.clone();
        deadline
            .timeout(self.decide_named_with_budget(project_id, request, Some(budget), None, None))
            .await
            .map_err(|_| {
                DecisionFailure::Failed(
                    "decision deadline elapsed; in-flight usage remains accounted".into(),
                )
            })?
    }
    async fn decide_named_with_budget(
        &self,
        project_id: Option<&str>,
        mut request: DecideRequest,
        budget: Option<DecisionBudget>,
        deadline: Option<Instant>,
        caller: Option<DecideCaller>,
    ) -> Result<DecideOutcome, DecisionFailure> {
        let started = Instant::now();
        let problems =
            decide_adapters::adapter_problems(request.adapter.as_deref(), &request.questions);
        if !problems.is_empty() {
            return Err(DecisionFailure::Unanswerable(format!(
                "This decision can't be sent: {}.",
                problems.join("; ")
            )));
        }
        let bucket =
            if decide_adapters::names_bucket_uri(request.adapter.as_deref(), &request.questions) {
                let (orch, scope, asked) = (
                    self.clone(),
                    project_id.map(str::to_string),
                    request.clone(),
                );
                tokio::task::spawn_blocking(move || {
                    orch.adapters_offered(scope.as_deref(), &asked)
                })
                .await
                .map_err(|error| {
                    DecisionFailure::Failed(format!("the decision task failed: {error}"))
                })??;
                decide_adapters::resolve(
                    self,
                    caller.as_ref(),
                    &mut request.adapter,
                    &mut request.questions,
                )
                .await?
            } else {
                None
            };
        let orch = self.clone();
        let scope = project_id.map(str::to_string);
        let mut budget = budget;
        if let Some(budget) = budget.as_mut() {
            budget.pricing = Some((self.clone(), scope.clone()));
        }
        let worker = budget.as_ref().map(|b| b.accounting.worker());
        let (mut decision, offer, admitted, adapters) = tokio::task::spawn_blocking(move || {
            let _worker = worker;
            orch.decide_named_blocking(
                scope.as_deref(),
                &request,
                budget.as_ref(),
                deadline,
                bucket.as_ref(),
            )
        })
        .await
        .map_err(|error| DecisionFailure::Failed(format!("the decision task failed: {error}")))??;
        let (cost, cost_source) =
            self.call_cost(project_id, &offer.provider, &offer.model, &decision.usage);
        decision.usage.cost_usd = cost;
        let measured_by = offer.measured_by().ok_or_else(|| {
            DecisionFailure::Failed(format!(
                "{} on {} answered over {}, which measures nothing",
                offer.model, offer.provider, offer.served.wire
            ))
        })?;
        Ok(DecideOutcome {
            decision,
            offer: OfferView {
                measured_by,
                wire: offer.served.wire,
                provider: offer.provider,
                model: offer.model,
            },
            latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            cost_source,
            zero_data_retention: admitted
                .zero_data_retention()
                .map(|admitted| admitted.report.clone()),
            adapters,
        })
    }

    fn adapters_offered(
        &self,
        project_id: Option<&str>,
        request: &DecideRequest,
    ) -> Result<(), DecisionFailure> {
        let named = |value: &Option<String>| {
            value
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        };
        let Some(model) = named(&request.model) else {
            return Ok(());
        };
        let provider = named(&request.provider);
        let catalog = self
            .catalog(&ModelScope {
                project_id: project_id.map(str::to_string),
            })
            .map_err(DecisionFailure::Failed)?;
        select(
            &catalog,
            OfferQuery {
                requested: Some(&model),
                provider: provider.as_deref(),
                ..OfferQuery::new(VerbKind::Decide)
            },
            &request.questions,
            &request.needs(),
        )
        .map(|_| ())
        .map_err(DecisionFailure::Unanswerable)
    }

    fn decide_named_blocking(
        &self,
        project_id: Option<&str>,
        request: &DecideRequest,
        budget: Option<&DecisionBudget>,
        deadline: Option<Instant>,
        bucket: Option<&BucketAdapters>,
    ) -> Result<(Decision, SelectedOffer, Admitted, Vec<AdapterUse>), DecisionFailure> {
        let named = |value: &Option<String>| {
            value
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        };
        let Some(model) = named(&request.model) else {
            return Err(DecisionFailure::Unanswerable(
                self.unnamed_model_refusal(project_id, &request.questions)?,
            ));
        };
        let problems = question_problems(&request.questions);
        if !problems.is_empty() {
            return Err(DecisionFailure::Unanswerable(format!(
                "These questions can't be asked: {}.",
                problems.join("; ")
            )));
        }
        let problems = input_problems(request);
        if !problems.is_empty() {
            return Err(DecisionFailure::Unanswerable(format!(
                "This decision can't be sent: {}.",
                problems.join("; ")
            )));
        }
        let provider = named(&request.provider);
        self.decide_blocking(
            project_id,
            OfferQuery {
                requested: Some(&model),
                provider: provider.as_deref(),
                ..OfferQuery::new(VerbKind::Decide)
            },
            DecideAsk {
                questions: &request.questions,
                input: &request.input,
                segments: &request.segments,
                segment_codec: request.segment_codec.as_deref(),
                segment_frame: request.segment_frame.as_deref(),
                images: &request.images,
                adapter: request.adapter.as_deref(),
                deadline,
                bucket,
                resident_only: false,
                segment_stats: None,
            },
            &request.requirements,
            budget,
        )
    }

    fn unnamed_model_refusal(
        &self,
        project_id: Option<&str>,
        questions: &[DecisionQuestion],
    ) -> Result<String, DecisionFailure> {
        let catalog = self
            .catalog(&ModelScope {
                project_id: project_id.map(str::to_string),
            })
            .map_err(DecisionFailure::Failed)?;
        let lead = "Name the model to decide with (a catalog id, or `model` with `provider`): this door never chooses one";
        let alternatives = alternatives(&catalog, questions, &question_needs(questions));
        Ok(if alternatives.is_empty() {
            let nothing = NoOffer {
                verb: VerbKind::Decide,
                requested: None,
                detail: None,
                ambiguous: false,
            };
            format!("{lead}. {nothing}")
        } else {
            format!("{lead}; offers that serve decide: {alternatives}.")
        })
    }

    fn decide_blocking(
        &self,
        project_id: Option<&str>,
        query: OfferQuery<'_>,
        ask: DecideAsk<'_>,
        requirements: &Requirements,
        budget: Option<&DecisionBudget>,
    ) -> Result<(Decision, SelectedOffer, Admitted, Vec<AdapterUse>), DecisionFailure> {
        if let Some(budget) = budget {
            budget
                .remaining()
                .map_err(|e| DecisionFailure::Failed(e.to_string()))?;
        }
        let (offer, admitted) = self.decision_offer_bounded(
            project_id,
            query,
            ask.questions,
            &ask.needs(),
            requirements,
            DecisionOfferBounds {
                budget,
                resident_only: ask.resident_only,
            },
        )?;
        let (route, sent) = if ask.resident_only {
            crate::backends::inference::resident_segment_decision_route(
                self,
                &offer,
                &admitted,
                ask.segment_codec,
                ask.segment_frame,
            )
            .map_err(DecisionFailure::Failed)?
            .ok_or_else(|| DecisionFailure::Unanswerable("no healthy resident offer".into()))?
        } else {
            self.decision_route(project_id, &offer, &admitted)
                .map_err(DecisionFailure::Failed)?
        };
        let mut call_budget = budget.cloned();
        if let Some(budget) = call_budget.as_mut() {
            budget.zero_data_retention = admitted.zero_data_retention().map(|a| a.report.clone());
            budget.offer_identity = Some((offer.provider.clone(), offer.model.clone()));
        }
        let bounded = call_budget.as_ref().map(|budget| BudgetedComplete {
            inner: self.models_runtime.complete.as_ref(),
            budget,
            probe: false,
        });
        let transport: &dyn cairn_models::interface::complete::Complete = bounded
            .as_ref()
            .map(|c| c as &dyn cairn_models::interface::complete::Complete)
            .unwrap_or(self.models_runtime.complete.as_ref());
        let mut adapter_uses = Vec::new();
        let mut staging = None;
        if let Some(adapters) = ask.bucket {
            let selected = match &route {
                DecisionRoute::SystemOne { endpoint, .. }
                    if offer.provider == cairn_models::types::catalog::INFERENCE_BACKEND_KEY =>
                {
                    endpoint
                }
                _ => {
                    return Err(DecisionFailure::Unanswerable(
                        "bucket adapters stage only onto Cairn inference deployments".into(),
                    ))
                }
            };
            let endpoint = selected.url.clone();
            let host = adapters
                .handle
                .block_on(super::inference_route::adapter_host(self, selected))
                .map_err(DecisionFailure::Unanswerable)?;
            let stager = FleetStager {
                orch: self,
                route: &route,
                handle: &adapters.handle,
            };
            let staged =
                self.stage_bucket_adapters(adapters, &host, &endpoint, &stager, ask.deadline)?;
            adapter_uses = staged.uses;
            staging = Some((adapters, host, endpoint, staged.containment, staged.target));
        }
        let segment_ids = (!ask.segments.is_empty()
            && matches!(&route, DecisionRoute::SystemOne { .. }))
        .then_some(self.segment_ids.as_ref());
        let send = || {
            cairn_models::decide::decide(
                transport,
                DecisionCall {
                    segments: ask.segments,
                    segment_codec: ask.segment_codec,
                    segment_frame: ask.segment_frame,
                    images: ask.images,
                    adapter: ask.adapter,
                    segment_ids,
                    segment_stats: ask.segment_stats,
                    deadline: ask.deadline,
                    ..DecisionCall::new(&route, &sent, ask.input, ask.questions, DECISION_TIMEOUT)
                },
            )
        };
        let mut result = send();
        let restage: HashSet<String> = match (&result, &staging) {
            (Err(error), Some((adapters, _, _, _, _))) => {
                let ours = adapters.keys();
                cairn_models::decide::missing_adapters(error)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|name| ours.contains(name))
                    .collect()
            }
            _ => HashSet::new(),
        };
        if let (false, Some((adapters, host, endpoint, containment, target))) =
            (restage.is_empty(), &staging)
        {
            let stager = FleetStager {
                orch: self,
                route: &route,
                handle: &adapters.handle,
            };
            AdapterCall {
                orch: self,
                adapters,
                host,
                endpoint,
                stager: &stager,
                deadline: ask.deadline,
                containment,
                target,
            }
            .restage(&mut adapter_uses, &restage)?;
            result = send();
        }
        match &result {
            Ok(_) if read_from_chat(offer.served.wire) => {
                self.decision_observations.record(&offer, None)
            }
            Err(error) => {
                if let Some(why) = error.incapability() {
                    self.decision_observations.record(&offer, Some(why));
                }
            }
            Ok(_) => {}
        }
        result
            .map(|decision| (decision, offer, admitted, adapter_uses))
            .map_err(|error| {
                if error.refuses_the_request() {
                    DecisionFailure::Unanswerable(error.to_string())
                } else {
                    DecisionFailure::Failed(error.to_string())
                }
            })
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::DecideRequest;
    use cairn_models::interface::retention::Requirements;

    use crate::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth};

    use crate::orchestrator::models::ModelRuntime;
    use crate::orchestrator::Orchestrator;
    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire,
    };

    use serde_json::{json, Value};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[derive(Default)]
    pub struct Scripted {
        pub replies: Mutex<VecDeque<Value>>,
        pub calls: Mutex<usize>,
        pub delay: Mutex<Option<Duration>>,
    }

    impl Scripted {
        pub fn calls(&self) -> usize {
            *self.calls.lock().unwrap()
        }
    }

    impl Complete for Scripted {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            *self.calls.lock().unwrap() += 1;
            let delay = *self.delay.lock().unwrap();
            if let Some(delay) = delay {
                std::thread::sleep(delay);
            }
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("a request the script did not expect");
            if let Some(error) = reply.get("upstreamError").and_then(Value::as_str) {
                return Err(CompletionError::Upstream(error.to_string()));
            }
            Ok(match call.wire {
                CompletionWire::Decisions(_) => {
                    CompletionReply::Decisions(serde_json::from_value(reply).unwrap())
                }
                _ => CompletionReply::Chat(serde_json::from_value(reply).unwrap()),
            })
        }
    }

    pub fn with_logprobs() -> Value {
        json!({"model": "qwen3", "choices": [{
            "message": {"role": "assistant", "content": "Yes"},
            "logprobs": {"content": [{"token": "Yes", "logprob": -0.1, "top_logprobs": [
                {"token": "Yes", "logprob": -0.1}, {"token": "No", "logprob": -2.5}
            ]}]}
        }]})
    }

    pub async fn workspace_with_server(
        protocol: CustomProtocol,
        api_key: Option<&str>,
        model: &str,
        replies: Vec<Value>,
    ) -> (Orchestrator, Arc<Scripted>, String) {
        let mut orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let scripted = Arc::new(Scripted {
            replies: Mutex::new(replies.into()),
            ..Scripted::default()
        });
        orch.models_runtime = ModelRuntime {
            complete: scripted.clone(),
            ..orch.models_runtime.clone()
        };
        let account = orch
            .add_custom_provider(
                "Sparks".into(),
                ProviderAuth::custom_endpoint(
                    "http://sparks.invalid/v1",
                    protocol,
                    api_key,
                    &[],
                    CustomModelPolicy::Explicit {
                        ids: vec![model.into()],
                    },
                    CustomSampling::default(),
                    1,
                )
                .unwrap(),
                None,
            )
            .unwrap();
        let key = cairn_models::types::catalog::custom_key(&account.id);
        orch.refresh_provider_model_catalog_blocking(&key);
        (orch, scripted, key)
    }

    pub fn choosing_b() -> Value {
        json!({"model": "qwen3", "choices": [{
            "message": {"role": "assistant", "content": "B"},
            "logprobs": {"content": [{"token": "B", "logprob": 0.86_f64.ln(), "top_logprobs": [
                {"token": "B", "logprob": 0.86_f64.ln()}, {"token": "A", "logprob": 0.14_f64.ln()}
            ]}]}
        }]})
    }

    pub fn named_request(model: Option<&str>, questions: Value) -> DecideRequest {
        serde_json::from_value(json!({
            "model": model,
            "input": "The checkout page times out for every customer.",
            "questions": questions,
        }))
        .unwrap()
    }

    #[derive(Default)]
    pub struct OpenRouterDecisions {
        pub sent: Mutex<Vec<SentRequest>>,
        pub omit_cost: std::sync::atomic::AtomicBool,
        pub cached_tokens: Mutex<Option<i64>>,
    }

    impl Complete for OpenRouterDecisions {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let CompletionWire::SystemOne(endpoint) = call.wire else {
                panic!("expected System One, got {}", call.wire.family());
            };
            self.sent.lock().unwrap().push((
                endpoint.url.clone(),
                endpoint.headers.clone(),
                call.body,
            ));
            let mut usage = if self.omit_cost.load(std::sync::atomic::Ordering::SeqCst) {
                json!({"input_tokens": 476, "output_tokens": 70})
            } else {
                json!({"cost": 0.000019992, "input_tokens": 476, "output_tokens": 70})
            };
            if let Some(cached) = *self.cached_tokens.lock().unwrap() {
                usage["cached_tokens"] = json!(cached);
            }
            Ok(CompletionReply::SystemOne(
                serde_json::from_value(json!({
                    "answers": {
                        "is_bug": {"noul": 0.96, "type": "noul"},
                        "team": {"choice": "payments", "confidence": 0.75, "type": "choice",
                                 "probabilities": {"account": 0, "frontend": 0.16, "payments": 0.84}},
                        "urgency": {"confidence": 0.99, "score": 1.99, "type": "score",
                                    "legend": {"0": "later", "1": "this week", "2": "now"},
                                    "probabilities": {"0": 0, "1": 0.01, "2": 0.99}}
                    },
                    "id": "gen-dec-1789738314-X5e5eKGQdvR9rblyX250",
                    "model": "typesafe/jev-1.14-20261014",
                    "provider": "TypeSafe",
                    "usage": usage
                }))
                .unwrap(),
            ))
        }
    }

    pub async fn with_openrouter_complete(complete: Arc<dyn Complete>) -> Orchestrator {
        let (mut orch, _) = openrouter_decisions().await;
        orch.models_runtime.complete = complete;
        orch
    }

    pub async fn openrouter_decisions() -> (Orchestrator, Arc<OpenRouterDecisions>) {
        let mut orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let recorder = Arc::new(OpenRouterDecisions::default());
        orch.models_runtime = ModelRuntime {
            complete: recorder.clone(),
            ..orch.models_runtime.clone()
        };
        crate::backends::retention::fixtures::install_openrouter(&orch);
        orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "openrouter".into(),
            models: crate::backends::openrouter::decode_decision_models(include_str!(
                "../backends/openrouter/testdata/decisions_models.json"
            ))
            .unwrap(),
            options: Vec::new(),
            refreshed_at: Some(1_790_000_000),
            error: None,
        });
        (orch, recorder)
    }

    pub fn triage() -> Value {
        json!([
            {"name": "is_bug", "type": "predicate", "instructions": "Is this a defect?"},
            {"name": "team", "type": "choice", "instructions": "Which team?",
             "options": [{"value": "account"}, {"value": "frontend"}, {"value": "payments"}]},
            {"name": "urgency", "type": "score", "instructions": "How urgent?",
             "levels": [{"label": "later"}, {"label": "this week"}, {"label": "now"}]}
        ])
    }

    pub fn jev(requirements: Requirements) -> DecideRequest {
        DecideRequest {
            requirements,
            ..named_request(Some("openrouter/typesafe/jev-1.14"), triage())
        }
    }

    pub type SentRequest = (String, Vec<(String, String)>, Value);
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub struct DecisionCallRecord {
    pub category: String,
    pub provider: String,
    pub model: String,
    pub input_tokens: Option<i64>,
    #[serde(default)]
    pub cached_input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub latency_ms: u64,
    pub late: bool,
    pub error: Option<String>,
    pub response: Option<String>,
    pub completed: bool,
    pub cost_usd: Option<f64>,
    pub cost_source: Option<CostSource>,
    pub zero_data_retention: Option<ZeroDataRetention>,
}
#[derive(Default)]
struct AccountingState {
    records: Mutex<Vec<DecisionCallRecord>>,
    active: std::sync::atomic::AtomicUsize,
    settled: tokio::sync::Notify,
}
#[derive(Clone, Default)]
#[doc(hidden)]
pub struct DecisionAccounting(std::sync::Arc<AccountingState>);
impl DecisionAccounting {
    pub fn snapshot(&self) -> Vec<DecisionCallRecord> {
        self.0
            .records
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub fn is_settled(&self) -> bool {
        self.0.active.load(std::sync::atomic::Ordering::SeqCst) == 0
    }
    pub async fn wait_settled(&self) {
        loop {
            let notified = self.0.settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_settled() {
                return;
            }
            notified.await;
        }
    }
    fn worker(&self) -> AccountingWorker {
        self.0
            .active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        AccountingWorker(self.clone())
    }
}
struct AccountingWorker(DecisionAccounting);
impl Drop for AccountingWorker {
    fn drop(&mut self) {
        self.0
             .0
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        self.0 .0.settled.notify_waiters();
    }
}
#[derive(Clone)]
#[doc(hidden)]
pub struct DecisionBudget {
    pub deadline: crate::deadline::Deadline,
    pub category: String,
    pub accounting: DecisionAccounting,
    zero_data_retention: Option<ZeroDataRetention>,
    pricing: Option<(Orchestrator, Option<String>)>,
    offer_identity: Option<(String, String)>,
}
impl DecisionBudget {
    pub fn new(
        deadline: impl Into<crate::deadline::Deadline>,
        category: impl Into<String>,
        accounting: DecisionAccounting,
    ) -> Self {
        Self {
            deadline: deadline.into(),
            category: category.into(),
            accounting,
            zero_data_retention: None,
            pricing: None,
            offer_identity: None,
        }
    }
    fn remaining(&self) -> Result<Duration, cairn_models::interface::complete::CompletionError> {
        self.deadline
            .remaining()
            .ok_or(cairn_models::interface::complete::CompletionError::Timeout)
    }
}
static BOUNDED_REQUESTS: (Mutex<usize>, std::sync::Condvar) =
    (Mutex::new(0), std::sync::Condvar::new());
struct DecisionPermit;
impl DecisionPermit {
    fn acquire(
        budget: &DecisionBudget,
    ) -> Result<Self, cairn_models::interface::complete::CompletionError> {
        let mut count = BOUNDED_REQUESTS.0.lock().unwrap_or_else(|e| e.into_inner());
        while *count >= 8 {
            let remaining = budget.remaining()?;
            count = BOUNDED_REQUESTS
                .1
                .wait_timeout(count, remaining)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        budget.remaining()?;
        *count += 1;
        Ok(Self)
    }
}
impl Drop for DecisionPermit {
    fn drop(&mut self) {
        *BOUNDED_REQUESTS.0.lock().unwrap_or_else(|e| e.into_inner()) -= 1;
        BOUNDED_REQUESTS.1.notify_one();
    }
}
struct BudgetedComplete<'a> {
    inner: &'a dyn cairn_models::interface::complete::Complete,
    budget: &'a DecisionBudget,
    probe: bool,
}
impl cairn_models::interface::complete::Complete for BudgetedComplete<'_> {
    fn complete(
        &self,
        mut call: cairn_models::interface::complete::CompletionCall<'_>,
    ) -> Result<
        cairn_models::interface::complete::CompletionReply,
        cairn_models::interface::complete::CompletionError,
    > {
        use cairn_models::interface::complete::{CompletionError, CompletionReply, Delivery};
        let _permit = DecisionPermit::acquire(self.budget)?;
        let remaining = self.budget.remaining()?;
        match &mut call.delivery {
            Delivery::Whole { timeout } => *timeout = (*timeout).min(remaining),
            _ => {
                return Err(CompletionError::InvalidRequest(
                    "decide requires whole delivery".into(),
                ))
            }
        }
        let provider = call.wire.backend_key().to_string();
        let model = call
            .body
            .get("model")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let started = Instant::now();
        let record_index = {
            let mut records = self
                .budget
                .accounting
                .0
                .records
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let index = records.len();
            records.push(DecisionCallRecord {
                category: if self.probe {
                    "probe".into()
                } else {
                    self.budget.category.clone()
                },
                provider: provider.clone(),
                model: model.clone(),
                input_tokens: None,
                cached_input_tokens: None,
                output_tokens: None,
                total_tokens: None,
                latency_ms: 0,
                late: false,
                error: None,
                response: None,
                completed: false,
                cost_usd: None,
                cost_source: None,
                zero_data_retention: self.budget.zero_data_retention.clone(),
            });
            index
        };
        let result = self.inner.complete(call);
        let (output_tokens, total_tokens) = match &result {
            Ok(CompletionReply::Chat(r)) => r
                .usage
                .as_ref()
                .map(|u| {
                    (
                        u.completion_tokens.map(i64::from),
                        u.total_tokens.map(i64::from),
                    )
                })
                .unwrap_or_default(),
            Ok(CompletionReply::Decisions(r)) => r
                .usage
                .as_ref()
                .map(|u| (u.output_tokens, u.total_tokens))
                .unwrap_or_default(),
            Ok(CompletionReply::SystemOne(r)) => r
                .usage
                .as_ref()
                .map(|u| {
                    (
                        u.output_tokens,
                        u.input_tokens.zip(u.output_tokens).map(|(a, b)| a + b),
                    )
                })
                .unwrap_or_default(),
            _ => (None, None),
        };
        let usage = match &result {
            Ok(reply) => cairn_models::decide::reply_usage(reply),
            Err(CompletionError::SegmentsMissing {
                usage: Some(usage), ..
            }) => cairn_models::decide::systemone_usage(usage),
            Err(_) => Default::default(),
        };
        let input_tokens = usage.prompt_tokens;
        let cached_input_tokens = usage
            .metered
            .quantity(Charge::CacheRead, BillingUnit::Tokens)
            .map(|tokens| i64::try_from(tokens).unwrap_or(i64::MAX));
        let usage = usage.metered;
        let (priced_provider, priced_model) = self
            .budget
            .offer_identity
            .as_ref()
            .map(|(p, m)| (p.as_str(), m.as_str()))
            .unwrap_or((&provider, &model));
        let (cost_usd, cost_source) = self
            .budget
            .pricing
            .as_ref()
            .map(|(orch, project)| {
                orch.call_cost(project.as_deref(), priced_provider, priced_model, &usage)
            })
            .unwrap_or((None, None));
        self.budget
            .accounting
            .0
            .records
            .lock()
            .unwrap_or_else(|e| e.into_inner())[record_index] = DecisionCallRecord {
            category: if self.probe {
                "probe".into()
            } else {
                self.budget.category.clone()
            },
            provider,
            model,
            input_tokens,
            cached_input_tokens,
            output_tokens,
            total_tokens,
            latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            late: self.budget.deadline.expired(),
            error: result.as_ref().err().map(ToString::to_string),
            response: result.as_ref().ok().map(|reply| format!("{reply:?}")),
            completed: true,
            cost_usd,
            cost_source,
            zero_data_retention: self.budget.zero_data_retention.clone(),
        };
        result
    }
}

#[cfg(test)]
mod bounded_tests {
    use super::*;
    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire, Delivery,
    };
    use cairn_models::wire::decisions::http::DecisionsEndpoint;
    use serde_json::json;

    struct Transport {
        observed: Mutex<Vec<Duration>>,
        delay: Duration,
    }
    impl Complete for Transport {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let Delivery::Whole { timeout } = call.delivery else {
                panic!("whole request")
            };
            self.observed.lock().unwrap().push(timeout);
            std::thread::sleep(self.delay);
            Ok(CompletionReply::Decisions(serde_json::from_value(json!({
                "model":"fixture", "answers":[], "usage":{"input_tokens":17,"output_tokens":0,"total_tokens":17}
            })).unwrap()))
        }
    }
    fn endpoint() -> DecisionsEndpoint {
        DecisionsEndpoint {
            provider_name: "fixture".into(),
            backend_key: "fixture".into(),
            url: "http://fixture.invalid".into(),
            withdrawal: None,
            headers: vec![],
            context_limits: None,
            connect_timeout: None,
            extras: Default::default(),
        }
    }
    #[test]
    fn expired_budget_never_starts_a_request() {
        let transport = Transport {
            observed: Mutex::new(vec![]),
            delay: Duration::ZERO,
        };
        let budget = DecisionBudget::new(
            Instant::now() - Duration::from_secs(1),
            "pairwise",
            Default::default(),
        );
        let complete = BudgetedComplete {
            inner: &transport,
            budget: &budget,
            probe: false,
        };
        assert!(matches!(
            complete.complete(CompletionCall::whole(
                CompletionWire::Decisions(&endpoint()),
                json!({}),
                DECISION_TIMEOUT
            )),
            Err(CompletionError::Timeout)
        ));
        assert!(transport.observed.lock().unwrap().is_empty());
        assert!(budget.accounting.snapshot().is_empty());
    }
    #[tokio::test]
    async fn late_reply_is_counted_after_caller_returns_and_no_next_request_starts() {
        let accounting = DecisionAccounting::default();
        let worker = accounting.worker();
        let observed = std::sync::Arc::new(Transport {
            observed: Mutex::new(vec![]),
            delay: Duration::from_millis(30),
        });
        let transport = observed.clone();
        let budget = DecisionBudget::new(
            Instant::now() + Duration::from_millis(15),
            "pairwise",
            accounting.clone(),
        );
        let (sent, started) = tokio::sync::oneshot::channel();
        let handle = tokio::task::spawn_blocking(move || {
            let _worker = worker;
            let complete = BudgetedComplete {
                inner: transport.as_ref(),
                budget: &budget,
                probe: false,
            };
            sent.send(()).unwrap();
            complete
                .complete(CompletionCall::whole(
                    CompletionWire::Decisions(&endpoint()),
                    json!({"model":"fixture"}),
                    DECISION_TIMEOUT,
                ))
                .unwrap();
            assert!(complete
                .complete(CompletionCall::whole(
                    CompletionWire::Decisions(&endpoint()),
                    json!({}),
                    DECISION_TIMEOUT
                ))
                .is_err());
        });
        started.await.unwrap();
        assert!(!accounting.is_settled());
        drop(handle);
        accounting.wait_settled().await;
        let records = accounting.snapshot();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].input_tokens, Some(17));
        assert_eq!(
            records[0].cached_input_tokens, None,
            "the fixture reports none"
        );
        assert_eq!(records[0].output_tokens, Some(0));
        assert!(records[0].late);
        assert!(records[0].response.is_some());
        assert!(observed.observed.lock().unwrap()[0] <= Duration::from_millis(15));
    }
}
