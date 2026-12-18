//! The orchestrator's side of the cairn-models facet's `decide` verb.
//!
//! The facet measures; this module decides where. It reports what each
//! logprobs offer was seen unable to do into the catalog, resolves an authored
//! model or tier to an offer serving `decide` through the facet's one selector
//! ([`cairn_models::interface::Catalog::offer_for`]), confirms that offer can
//! measure the node's questions, and runs the facet's blocking `decide` off the
//! async runtime. Which providers serve `decide` at all, and over which wire,
//! is each backend's own declaration (`AgentBackend::serves`).
//!
//! Where an offer is reached is its backend's answer
//! (`AgentBackend::decision_route`), from the wire the offer declares: a
//! custom provider's Decisions or OpenAI-chat endpoint, TypeSafe's System One
//! endpoint on its own key, or OpenRouter's for the decision models its
//! listing reports. The
//! subscriptions and OpenCode serve no `decide`, so a workspace with only
//! those refuses with the fixes rather than asking a chat model to report its
//! own probabilities.
//!
//! A chat provider's protocol says only that logprobs *might* be served. So a
//! logprobs offer is admitted (at save, import, validation, and launch) only
//! once it has been seen to answer: [`DecisionObservations`] holds what each
//! one did, from a one-question probe or a real decision. One seen unable
//! leaves the catalog's decision offers, so selection moves past it and every
//! surface stops offering it.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::models::decision::{
    question_problems, Decision, DecisionNode, DecisionQuestion, MeasuredBy, SegmentSource,
};
use crate::models::RecipeNode;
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

/// Bounds each provider request. A native decision answers in under a second
/// and a single logprobs token barely longer; this leaves room for a cold
/// local model without letting a hung server hold the node.
const DECISION_TIMEOUT: Duration = Duration::from_secs(30);

/// Bounds the capability probe, which can run inside a save or a launch.
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// How many offers a refusal names as the ones that do serve `decide`.
const ALTERNATIVES_NAMED: usize = 3;

/// How long an observation stands. A server reconfigured to serve logprobs,
/// or a model swapped behind an id, is seen afresh after this.
const OBSERVATION_TTL: Duration = Duration::from_secs(10 * 60);

/// What each logprobs offer, by provider and model, was seen to do.
#[derive(Default)]
pub(crate) struct DecisionObservations {
    seen: Mutex<HashMap<(String, String), Observation>>,
}

struct Observation {
    /// `None` when it answered; otherwise why it cannot.
    unable: Option<String>,
    at: Instant,
}

impl DecisionObservations {
    /// What `offer` was last seen to do, while that still stands: `Some(None)`
    /// when it answered, `Some(Some(why))` when it could not.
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

    /// The models on `provider` seen unable to decide, each with why, in
    /// model order.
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

/// One decision node's standing, as a recipe read reports it.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionDiagnostic {
    pub node_id: String,
    pub node_name: String,
    /// Whether saving or launching the recipe refuses it as it stands. A
    /// non-blocking diagnostic is a note: an offer not yet seen to answer.
    pub blocking: bool,
    pub message: String,
}

/// Why a decision produced no answers, split by what a caller should do
/// about it.
#[derive(Debug, Clone, PartialEq)]
pub enum DecisionFailure {
    /// Nothing in scope can answer these questions as asked: no offer serves
    /// `decide`, the one selected cannot measure them, none could be
    /// confirmed, or the request itself cannot be asked (no model named,
    /// malformed questions, longer than the model's context). Only a configuration or request change fixes it,
    /// so retrying is pointless. The text names the fixes.
    Unanswerable(String),
    /// An offer that can answer was found and something went wrong reaching
    /// it: the catalog read, the route, a probe that could not tell, or the
    /// provider call itself.
    Failed(String),
}

impl std::fmt::Display for DecisionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unanswerable(text) | Self::Failed(text) => f.write_str(text),
        }
    }
}

/// One decision node as its diagnostics name it, whichever consumer holds
/// it: a recipe node or a route node.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NamedDecision<'a> {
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

/// What a decision node asks the catalog for: the `provider/model` selection
/// chose for it, or, when it has no allotment, the best offer.
fn decision_query(target: Option<&str>) -> OfferQuery<'_> {
    OfferQuery {
        requested: target,
        ..OfferQuery::new(VerbKind::Decide)
    }
}

/// Why `offer` cannot ask `questions`, when it cannot.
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

/// Why `offer` cannot take a call that `needs` these optional inputs, when
/// it cannot: the catalog flags its offer does not declare.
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

/// The offers that could answer `questions` instead, named `provider/model`:
/// at most [`ALTERNATIVES_NAMED`], then how many more. Every offer serving
/// `decide` in scope, whatever provider the request narrowed to, less any
/// that cannot measure these questions or take the inputs `needs` names.
/// Empty when there are none.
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

/// The one offer of the ambiguous name `query` asks for that can take the
/// inputs `needs` names, each provider's offer of it resolved as that
/// provider alone would: `Some` when exactly one can, `None` when several
/// can (the name stays ambiguous), and the refusal naming each offer and the
/// flags it lacks when none can.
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

/// The offer `query` selects for `questions` from `catalog`, or the refusal.
///
/// The one gate every decision passes, before anything is probed: the
/// catalog's selector, then whether the offer can measure these questions
/// and take the optional inputs `needs` names. When a model was named and
/// refused, the refusal ends by naming the offers that do serve `decide`,
/// so the fix is in the text.
fn select(
    catalog: &Catalog,
    query: OfferQuery<'_>,
    questions: &[DecisionQuestion],
    needs: &DecideNeeds,
) -> Result<SelectedOffer, String> {
    let named = query
        .requested
        .is_some_and(|requested| !requested.trim().is_empty());
    let offer = match catalog.offer_for(query) {
        // A name several providers offer is not ambiguous for a call only
        // one of them can take.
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

/// A decision asked through `run cairn://models/decide`: the questions, the
/// state they judge, and the model that must answer them. Nothing here is
/// chosen for the caller: no workspace default, no best offer.
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecideRequest {
    /// A catalog id, native id, alias, or `provider/model`, as any verb's
    /// selector reads it. Optional only so its absence is refused by name.
    #[serde(default)]
    pub model: Option<String>,
    /// Only this provider's offers of `model`.
    #[serde(default)]
    pub provider: Option<String>,
    pub input: String,
    pub questions: Vec<DecisionQuestion>,
    /// What the deployment that answers must keep to (zero data retention).
    #[serde(default)]
    pub requirements: Requirements,
    /// Context read before `input`, cached on the server by content. Only an
    /// offer declaring `supportsSegments` takes it.
    #[serde(default)]
    pub segments: Vec<SegmentSource>,
    /// `data:image/...;base64,` URIs every question sees, in order. Only an
    /// offer declaring `supportsImages` takes them.
    #[serde(default)]
    pub images: Vec<String>,
    /// The post-context adapter every question is answered under unless it
    /// names its own. Only an offer declaring `supportsPostContextAdapters`
    /// takes it.
    #[serde(default)]
    pub adapter: Option<String>,
}

/// What one decision asks: its questions about its input, the optional
/// System One inputs beside them, and when its caller stops waiting.
#[derive(Debug, Clone, Copy, Default)]
struct DecideAsk<'a> {
    questions: &'a [DecisionQuestion],
    input: &'a str,
    segments: &'a [SegmentSource],
    images: &'a [String],
    adapter: Option<&'a str>,
    deadline: Option<Instant>,
    bucket: Option<&'a BucketAdapters>,
}

impl DecideAsk<'_> {
    fn needs(&self) -> DecideNeeds {
        decide_needs(self.segments, self.images, self.adapter, self.questions)
    }
}

/// What questions alone need of an offer: only their own adapters.
fn question_needs(questions: &[DecisionQuestion]) -> DecideNeeds {
    decide_needs(&[], &[], None, questions)
}

/// What is wrong with a named decision's segments, images and adapter as
/// written, each as a clause.
fn input_problems(request: &DecideRequest) -> Vec<String> {
    let mut problems = Vec::new();
    for (index, segment) in request.segments.iter().enumerate() {
        if segment.content.is_empty() {
            problems.push(format!("segment {index} has no content"));
        }
    }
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

/// The offer that answered a named decision.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfferView {
    pub provider: String,
    /// The id the provider was sent.
    pub model: String,
    pub measured_by: MeasuredBy,
    pub wire: Wire,
}

/// What the decide door returns: the facet's [`Decision`] (its answers,
/// refusals, and usage), with the offer that answered, how long the whole
/// call took (a first-time probe included), where its `cost` came from, and
/// how a zero-data-retention requirement was met when one applied.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecideOutcome {
    /// Its `cost` is the provider's figure, or the catalog's list price for
    /// what it reported when it gave none (`cost_source` says which).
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

impl Orchestrator {
    /// The offer `query` selects for `questions` in `project_id`'s scope,
    /// confirmed able to measure them, or the refusal naming the fixes. Only
    /// offers of what `query` asked for are walked: one recorded unable is
    /// refused, never replaced by another model.
    ///
    /// May ask an unconfirmed chat logprobs offer one probe question, so it
    /// blocks for up to [`PROBE_TIMEOUT`]; the probe runs on its own thread,
    /// so this is safe to call from an async worker.
    ///
    /// `requirements` are admitted on the selected offer before it is probed,
    /// so an offer that cannot keep them is refused before any request.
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
            None,
        )
    }
    fn decision_offer_bounded(
        &self,
        project_id: Option<&str>,
        query: OfferQuery<'_>,
        questions: &[DecisionQuestion],
        needs: &DecideNeeds,
        requirements: &Requirements,
        budget: Option<&DecisionBudget>,
    ) -> Result<(SelectedOffer, Admitted), DecisionFailure> {
        let scope = ModelScope {
            project_id: project_id.map(str::to_string),
        };
        // Each pass either returns or records one more offer as unable, which
        // the next catalog read no longer offers, so the walk ends; the bound
        // only guards against an observation expiring mid-walk.
        for _ in 0..32 {
            let catalog = self.catalog(&scope).map_err(DecisionFailure::Failed)?;
            let offer =
                select(&catalog, query, questions, needs).map_err(DecisionFailure::Unanswerable)?;
            let admitted = admit_route(self, &offer, requirements, project_id, VerbKind::Decide)
                .map_err(DecisionFailure::Unanswerable)?;
            if self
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

    /// The model a decision node is answered by, as `provider/model`: chosen
    /// within its allotment, else within the workspace's `decisionModel` (a
    /// pool or `provider/model`), on the Decide verb. `None` when neither is
    /// set, which leaves the choice to the catalog's best decision offer.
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

    /// What a decision with no allotment of its own is refused or answered
    /// under in `project_id`'s scope: the workspace's `decisionModel` and
    /// every offer serving `decide`. Equal fingerprints refuse alike, so a
    /// consumer that parked a refusal re-asks only once this changes.
    pub(crate) fn decision_inputs(&self, project_id: Option<&str>) -> Result<String, String> {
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

    /// The offer a recipe's decision node would be answered by
    /// ([`Self::decision_target`]).
    pub(crate) fn node_decision_offer(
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

    /// Whether `offer` can answer decisions: an offer over a decision wire by
    /// its protocol, whatever it measures, and one over chat by what it was
    /// seen to do, probing it if nothing stands. `Ok(false)` means it was seen unable (and is now recorded so);
    /// an error means the probe could not tell.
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

    /// The deployment `offer` is measured on, as its backend reaches it, and
    /// the id it is sent there.
    fn decision_route(
        &self,
        project_id: Option<&str>,
        offer: &SelectedOffer,
        admitted: &Admitted,
    ) -> Result<(DecisionRoute, String), String> {
        crate::backends::backend_for_name(Some(&offer.provider))
            .decision_route(self, project_id, offer, admitted)
    }

    /// Where each decision node in `nodes` stands in `project_id`'s scope,
    /// from what is already known. Nothing is asked of any provider, so this
    /// is cheap enough for every read: it is the load-time report, while save
    /// and launch ([`Self::refuse_unanswerable_decisions`]) are the gates.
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

    /// [`Self::decision_diagnostics`] over any consumer's decision nodes.
    /// `gate` names what will probe an offer not yet seen to answer.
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

    /// Every decision node in `nodes` that nothing in `project_id`'s scope can
    /// answer, each as a sentence naming the node and the fixes.
    pub(crate) fn decision_problems(
        &self,
        nodes: &[RecipeNode],
        project_id: Option<&str>,
    ) -> Vec<String> {
        self.named_decision_problems(&recipe_decisions(nodes), project_id)
    }

    /// [`Self::decision_problems`] over any consumer's decision nodes. May
    /// probe an unconfirmed chat logprobs offer, so it blocks for up to
    /// [`PROBE_TIMEOUT`].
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

    /// Refuse a recipe whose decision nodes nothing can answer. Called where a
    /// recipe is saved, imported, validated, and launched, so the gap is
    /// reported before an execution exists rather than discovered as a
    /// blocked node.
    pub(crate) fn refuse_unanswerable_decisions(
        &self,
        nodes: &[RecipeNode],
        project_id: Option<&str>,
    ) -> Result<(), String> {
        match self.decision_problems(nodes, project_id).as_slice() {
            [] => Ok(()),
            problems => Err(problems.join("\n")),
        }
    }

    /// Answer `decision`'s questions about `input`, one answer per question in
    /// order. A refused question is an answer; an error means nothing
    /// answered.
    pub(crate) async fn decide(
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

    /// Answer `request`'s questions with the model it names, and only that
    /// model: the door behind `run cairn://models/decide`. Selection, the
    /// one-time probe, and what the call reveals about the offer are the
    /// recipe path's own; the answers come back raw, with no thresholds.
    ///
    /// The facet's decide is one whole request per provider call and takes no
    /// cancel token. Dropping this future releases the caller at once; the
    /// blocking worker then detaches and ends within its own bounds, a
    /// [`PROBE_TIMEOUT`] probe and a [`DECISION_TIMEOUT`] per provider request.
    pub async fn decide_named(
        &self,
        project_id: Option<&str>,
        request: DecideRequest,
    ) -> Result<DecideOutcome, DecisionFailure> {
        self.decide_named_with_budget(project_id, request, None, None, None)
            .await
    }

    /// [`Self::decide_named`] for a caller that stops waiting at `deadline`:
    /// the blocking worker it leaves starts no request after it, so an
    /// abandoned call uploads no further segments and sends no decision.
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
    pub(crate) async fn decide_named_bounded(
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
        // `select` admits only an offer that measures, so this always holds.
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
            &decide_needs(
                &request.segments,
                &request.images,
                request.adapter.as_deref(),
                &request.questions,
            ),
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
                images: &request.images,
                adapter: request.adapter.as_deref(),
                deadline,
                bucket,
            },
            &request.requirements,
            budget,
        )
    }

    /// The refusal for a named decision that names no model, with the offers
    /// it could have named.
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

    /// Select, confirm, and ask: the one path every decision takes, so what a
    /// call reveals about its offer is recorded whoever asked.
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
            budget,
        )?;
        let (route, sent) = self
            .decision_route(project_id, &offer, &admitted)
            .map_err(DecisionFailure::Failed)?;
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
            decide_adapters::admit(&host, &adapters.resolved)
                .map_err(DecisionFailure::Unanswerable)?;
            let containment = self
                .head_containment(&host.executor)
                .map_err(DecisionFailure::Unanswerable)?;
            let stager = FleetStager {
                orch: self,
                route: &route,
                handle: &adapters.handle,
            };
            let call = AdapterCall {
                orch: self,
                adapters,
                host: &host,
                endpoint: &endpoint,
                stager: &stager,
                deadline: ask.deadline,
                containment: &containment,
            };
            adapter_uses = call.journal()?;
            call.ensure(&mut adapter_uses, &HashSet::new())?;
            staging = Some((adapters, host, endpoint, containment));
        }
        let send = || {
            cairn_models::decide::decide(
                transport,
                DecisionCall {
                    segments: ask.segments,
                    images: ask.images,
                    adapter: ask.adapter,
                    segment_ids: Some(self.decision_segment_ids.as_ref()),
                    deadline: ask.deadline,
                    ..DecisionCall::new(&route, &sent, ask.input, ask.questions, DECISION_TIMEOUT)
                },
            )
        };
        let mut result = send();
        let restage: HashSet<String> = match (&result, &staging) {
            (Err(error), Some((adapters, _, _, _))) => {
                let ours = adapters.keys();
                cairn_models::decide::missing_adapters(error)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|name| ours.contains(name))
                    .collect()
            }
            _ => HashSet::new(),
        };
        if let (false, Some((adapters, host, endpoint, containment))) =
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
            }
            .ensure(&mut adapter_uses, &restage)?;
            result = send();
        }
        // What a real decision reveals about the model is kept, so the next
        // save or launch does not admit an offer this one just found unable.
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

/// The scripted provider these tests ask, shared with the run handler's tests
/// of the decide door.
/// Fixtures this module's tests share with other modules' and crates' tests.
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

    /// A server that answers from a script and counts what it was asked.
    #[derive(Default)]
    pub struct Scripted {
        pub replies: Mutex<VecDeque<Value>>,
        pub calls: Mutex<usize>,
        /// How long each reply takes, when it should not be at once.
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
            // `{"upstreamError": text}` scripts the provider call itself failing.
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

    /// What a chat server that serves logprobs answers.
    pub fn with_logprobs() -> Value {
        json!({"model": "qwen3", "choices": [{
            "message": {"role": "assistant", "content": "Yes"},
            "logprobs": {"content": [{"token": "Yes", "logprob": -0.1, "top_logprobs": [
                {"token": "Yes", "logprob": -0.1}, {"token": "No", "logprob": -2.5}
            ]}]}
        }]})
    }

    /// A bare workspace whose one provider is a custom server speaking
    /// `protocol` and serving `model`, answering from `replies`, with that
    /// provider's backend key.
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

    /// What a chat server that serves logprobs answers to a two-option
    /// choice, offered as `A` and `B`: mostly the second.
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

    /// Records where each System One request went and answers OpenRouter's
    /// documented reply.
    #[derive(Default)]
    pub struct OpenRouterDecisions {
        pub sent: Mutex<Vec<SentRequest>>,
        /// Answer without `usage.cost`, as a provider that reports no cost.
        pub omit_cost: std::sync::atomic::AtomicBool,
        /// Report this many of the input tokens as read from cache.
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

    /// OpenRouter's decision models reach `decide` through what discovery
    /// declared: selected by id, sent over System One to the Decisions API on
    /// the workspace key, answered with typed answers, and listed with their
    /// price on every surface that shows decision offers.
    /// A workspace with OpenRouter's decision models listed, its System One
    /// requests recorded.
    /// Catalog, credential and retention fixtures with a caller-owned transport.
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

    /// The three questions the scripted System One reply answers.
    pub fn triage() -> Value {
        json!([
            {"name": "is_bug", "type": "predicate", "instructions": "Is this a defect?"},
            {"name": "team", "type": "choice", "instructions": "Which team?",
             "options": [{"value": "account"}, {"value": "frontend"}, {"value": "payments"}]},
            {"name": "urgency", "type": "score", "instructions": "How urgent?",
             "levels": [{"label": "later"}, {"label": "this week"}, {"label": "now"}]}
        ])
    }

    /// Jev on OpenRouter asked [`triage`], held to `requirements`.
    pub fn jev(requirements: Requirements) -> DecideRequest {
        DecideRequest {
            requirements,
            ..named_request(Some("openrouter/typesafe/jev-1.14"), triage())
        }
    }

    /// One System One request as it left: its URL, headers, and body.
    pub type SentRequest = (String, Vec<(String, String)>, Value);
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    pub(crate) use super::DecideOutcome;
    use super::{DecideRequest, DecisionFailure, OfferView};
    use crate::credentials::CustomProtocol;
    use crate::models::decision::{DecisionAnswer, MeasuredBy};
    use crate::models::{CreateRecipe, Recipe, RecipeFile, UpdateRecipe, UpdateSettings};

    use crate::orchestrator::Orchestrator;

    use cairn_models::interface::retention::Requirements;
    use cairn_models::interface::{ModelScope, Models};
    use cairn_models::types::catalog::VerbKind;
    use cairn_models::types::catalog::Wire;
    use serde_json::{json, Value};

    use std::sync::Arc;
    use std::time::Duration;

    /// What a chat server that serves no logprobs answers.
    fn without_logprobs() -> Value {
        json!({"model": "qwen3", "choices": [{"message": {"role": "assistant", "content": "Yes"}}]})
    }
    /// A bare workspace whose one provider is a custom chat server serving
    /// `qwen3`, answering from `replies`.
    async fn workspace_with_chat_server(replies: Vec<Value>) -> (Orchestrator, Arc<Scripted>) {
        let (orch, scripted, _) = workspace_with_server(
            CustomProtocol::OpenAiChatCompletions,
            None,
            "qwen3",
            replies,
        )
        .await;
        (orch, scripted)
    }
    fn scale() -> Value {
        json!([{"name": "scale", "type": "choice", "instructions": "How large is this issue?",
                "options": [{"value": "small"}, {"value": "large"}]}])
    }

    fn unanswerable(failure: DecisionFailure) -> String {
        match failure {
            DecisionFailure::Unanswerable(text) => text,
            DecisionFailure::Failed(text) => panic!("expected a refusal, got a failure: {text}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_returns_the_full_distribution_and_the_offer_that_answered() {
        let (orch, server, key) = workspace_with_server(
            CustomProtocol::OpenAiChatCompletions,
            None,
            "qwen3",
            vec![with_logprobs(), choosing_b(), choosing_b()],
        )
        .await;

        let outcome = orch
            .decide_named(None, named_request(Some("qwen3"), scale()))
            .await
            .unwrap();
        assert_eq!(server.calls(), 2, "one probe, then the question");
        assert_eq!(
            outcome.offer,
            OfferView {
                provider: key.clone(),
                model: "qwen3".into(),
                measured_by: MeasuredBy::Logprobs,
                wire: Wire::OpenAiChatCompletions,
            }
        );
        let DecisionAnswer::Choice {
            pick,
            confidence,
            probabilities,
            measured_by,
            ..
        } = &outcome.decision.answers[0]
        else {
            panic!("expected a choice: {:?}", outcome.decision.answers);
        };
        assert_eq!(pick, "large");
        assert_eq!(*measured_by, MeasuredBy::Logprobs);
        assert!(confidence.is_some());
        assert_eq!(
            probabilities
                .iter()
                .map(|option| option.value.as_str())
                .collect::<Vec<_>>(),
            ["small", "large"]
        );
        assert!((probabilities[1].probability - 0.86).abs() < 1e-9);

        let body = serde_json::to_value(&outcome).unwrap();
        assert_eq!(body["provider"], key.as_str());
        assert_eq!(body["answers"][0]["measuredBy"], "logprobs");
        assert_eq!(body["offer"]["wire"], "openai-chat");
        assert!(body["latencyMs"].is_u64(), "{body}");

        orch.decide_named(None, named_request(Some("qwen3"), scale()))
            .await
            .unwrap();
        assert_eq!(server.calls(), 3, "what the probe saw stands");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_question_comes_back_as_a_refusal_in_its_position() {
        let (orch, server, _) = workspace_with_server(
            CustomProtocol::Decisions,
            Some("gateway-key"),
            "typesafe-ai/jev",
            vec![json!({
                "model": "typesafe-ai/jev",
                "answers": [
                    {"type": "refusal", "name": "damaged"},
                    {"type": "choice", "name": "queue", "choice": "billing"}
                ],
                "usage": {"input_tokens": 40, "output_tokens": 0}
            })],
        )
        .await;
        let request = named_request(
            Some("typesafe-ai/jev"),
            json!([
                {"name": "damaged", "type": "predicate", "instructions": "Is it damaged?"},
                {"name": "queue", "type": "choice", "instructions": "Which queue?",
                 "options": [{"value": "billing"}, {"value": "shipping"}]}
            ]),
        );

        let outcome = orch.decide_named(None, request).await.unwrap();
        assert_eq!(server.calls(), 1, "a native offer is never probed");
        let body = serde_json::to_value(&outcome).unwrap();
        assert_eq!(
            body["answers"][0],
            json!({"type": "refusal", "name": "damaged", "measuredBy": "native"})
        );
        assert_eq!(body["answers"][1]["pick"], "billing");
        assert_eq!(body["inputTokens"], 40);
        assert_eq!(body["offer"]["measuredBy"], "native");
        let back: DecideOutcome = serde_json::from_value(body).unwrap();
        assert!(back.decision.answers[0].is_refusal());
        assert_eq!(back, outcome);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_zero_retention_decision_on_openrouter_carries_zdr_and_says_how_it_was_kept() {
        use crate::backends::retention::fixtures::zdr_list;
        let (mut orch, recorder) = openrouter_decisions().await;
        zdr_list(
            &mut orch,
            &[
                ("typesafe/jev-1.14", "TypeSafe", "typesafe", false),
                ("typesafe/jev-1.14", "Vertex", "google-vertex/global", true),
                ("other/model", "Other", "other", false),
            ],
        );
        let accounting = super::DecisionAccounting::default();
        let outcome = orch
            .decide_named_bounded(
                None,
                jev(Requirements::zero_data_retention()),
                super::DecisionBudget::new(
                    std::time::Instant::now() + Duration::from_secs(5),
                    "fixture",
                    accounting.clone(),
                ),
            )
            .await
            .unwrap();
        let records = accounting.snapshot();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].cost_usd, outcome.decision.cost_usd());
        assert_eq!(records[0].cost_source, outcome.cost_source);
        let sent = recorder.sent.lock().unwrap().clone();
        assert_eq!(
            sent[0].2["provider"],
            json!({"zdr": true, "ignore": ["google-vertex/global"]}),
            "routes only to zero-retention endpoints, around the Safety Retention one"
        );
        let body = serde_json::to_value(&outcome).unwrap();
        let zdr = &body["zeroDataRetention"];
        assert_eq!(zdr["requiredBy"], "call");
        assert_eq!(zdr["satisfiedBy"], "openrouter-zdr-routing");
        let detail = zdr["detail"].as_str().unwrap();
        assert!(
            detail.contains("1 endpoint(s) for typesafe/jev-1.14 (TypeSafe)"),
            "{detail}"
        );
        assert!(detail.contains("google-vertex/global"), "{detail}");
        assert_eq!(body["cost"], json!(0.000019992));
        assert_eq!(body["costSource"], "provider");
    }

    fn deciding_provider(
        key: &str,
        capabilities: cairn_models::types::decision::DecideCapabilities,
    ) -> cairn_models::interface::CatalogProvider {
        use cairn_models::types::catalog::{
            claude_models, descriptor, ProviderModelCatalog, ServedVerb, Verb,
        };
        let mut model = claude_models().remove(0);
        model.id = "shared/decider".into();
        model.model = "shared/decider".into();
        model.display_name = "shared/decider".into();
        model.canonical_slug = None;
        model.serves = Some(vec![ServedVerb {
            verb: Verb::Decide(capabilities),
            wire: Wire::SystemOne,
        }]);
        cairn_models::interface::CatalogProvider {
            descriptor: descriptor(key).expect("shipped").clone(),
            installed: true,
            models: Some(ProviderModelCatalog {
                backend: key.into(),
                models: vec![model],
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            }),
            serves: Vec::new(),
            unable: Vec::new(),
            alias_resolutions: Vec::new(),
        }
    }

    /// A name two providers offer stays ambiguous for a plain decision, but
    /// a call carrying an optional input takes the one offer that declares
    /// it, and is refused naming each offer's missing flag when none does.
    #[test]
    fn optional_inputs_choose_among_an_ambiguous_names_offers() {
        use cairn_models::interface::{Catalog, OfferQuery};
        use cairn_models::types::decision::{DecideCapabilities, DecideNeeds};
        let plain = DecideCapabilities::measured(MeasuredBy::Native);
        let catalog = Catalog {
            providers: vec![
                deciding_provider("openrouter", plain),
                deciding_provider(
                    "typesafe",
                    DecideCapabilities {
                        supports_segments: true,
                        ..plain
                    },
                ),
            ],
        };
        let query = OfferQuery {
            requested: Some("shared/decider"),
            ..OfferQuery::new(VerbKind::Decide)
        };
        let questions: Vec<crate::models::decision::DecisionQuestion> = serde_json::from_value(
            json!([{"name": "q", "type": "predicate", "instructions": "?"}]),
        )
        .unwrap();
        let refused =
            super::select(&catalog, query, &questions, &DecideNeeds::default()).unwrap_err();
        assert!(refused.contains("name one"), "{refused}");

        let segments = DecideNeeds {
            segments: true,
            ..DecideNeeds::default()
        };
        let chosen = super::select(&catalog, query, &questions, &segments).unwrap();
        assert_eq!(chosen.provider, "typesafe");

        let images = DecideNeeds {
            images: true,
            ..DecideNeeds::default()
        };
        let refused = super::select(&catalog, query, &questions, &images).unwrap_err();
        assert!(refused.contains("supportsImages"), "{refused}");
        assert!(
            refused.contains("on openrouter") && refused.contains("on typesafe"),
            "{refused}"
        );
    }

    /// An offer that does not declare an optional System One input is
    /// refused at selection, naming the flag it lacks, before anything is
    /// sent; so is an image that is not a data URI.
    #[tokio::test(flavor = "multi_thread")]
    async fn inputs_an_offer_does_not_declare_are_refused_before_any_request() {
        let (orch, recorder) = openrouter_decisions().await;
        for (request, flag) in [
            (
                DecideRequest {
                    segments: vec![crate::models::decision::SegmentSource {
                        content: "fn main() {}".into(),
                        path: "src/main.rs".into(),
                    }],
                    ..jev(Requirements::default())
                },
                "supportsSegments",
            ),
            (
                DecideRequest {
                    images: vec!["data:image/png;base64,QQ==".into()],
                    ..jev(Requirements::default())
                },
                "supportsImages",
            ),
            (
                DecideRequest {
                    adapter: Some("triage-v2".into()),
                    ..jev(Requirements::default())
                },
                "supportsPostContextAdapters",
            ),
        ] {
            let refused = unanswerable(orch.decide_named(None, request).await.unwrap_err());
            assert!(
                refused.contains("typesafe/jev-1.14 on openrouter"),
                "{refused}"
            );
            assert!(refused.contains(flag), "{refused}");
            assert!(refused.contains("cairn://models/catalog"), "{refused}");
        }
        let malformed = DecideRequest {
            images: vec!["https://example.com/a.png".into()],
            ..jev(Requirements::default())
        };
        let refused = unanswerable(orch.decide_named(None, malformed).await.unwrap_err());
        assert!(
            refused.contains("image 0 is not a data:image/"),
            "{refused}"
        );
        assert!(recorder.sent.lock().unwrap().is_empty(), "nothing was sent");
        // The keys are camelCase and still deny anything unknown.
        let parsed: DecideRequest = serde_json::from_value(json!({
            "model": "m", "input": "i", "questions": [],
            "segments": [{"content": "c", "path": "p"}],
            "images": ["data:image/png;base64,QQ=="], "adapter": "a"
        }))
        .unwrap();
        assert_eq!(parsed.segments[0].path, "p");
        assert!(serde_json::from_value::<DecideRequest>(json!({
            "model": "m", "input": "i", "questions": [], "frame": "x"
        }))
        .is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_model_without_a_zero_retention_endpoint_is_refused_before_any_request() {
        use crate::backends::retention::fixtures::{unreadable_zdr_list, zdr_list};
        let (mut orch, recorder) = openrouter_decisions().await;
        // Only a Safety Retention endpoint, which may keep prompts.
        zdr_list(
            &mut orch,
            &[("typesafe/jev-1.14", "Vertex", "google-vertex/global", true)],
        );
        let refused = unanswerable(
            orch.decide_named(None, jev(Requirements::zero_data_retention()))
                .await
                .unwrap_err(),
        );
        assert!(
            refused.contains("typesafe/jev-1.14 on openrouter cannot keep it"),
            "{refused}"
        );
        assert!(
            refused.contains("no endpoint for it that retains nothing"),
            "{refused}"
        );
        assert!(refused.contains("Nothing was sent"), "{refused}");
        assert!(refused.contains("zeroDataRetentionProviders"), "{refused}");

        // An unreadable list is a refusal too, never a pass.
        unreadable_zdr_list(&mut orch);
        let refused = unanswerable(
            orch.decide_named(None, jev(Requirements::zero_data_retention()))
                .await
                .unwrap_err(),
        );
        assert!(refused.contains("could not be read"), "{refused}");
        assert!(recorder.sent.lock().unwrap().is_empty(), "nothing was sent");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_workspace_setting_requires_zero_retention_of_a_decision_that_says_nothing() {
        use crate::backends::retention::fixtures::{require_zdr_of_openrouter, zdr_list};
        let (mut orch, recorder) = openrouter_decisions().await;
        zdr_list(
            &mut orch,
            &[("typesafe/jev-1.14", "TypeSafe", "typesafe", false)],
        );
        let silent = orch
            .decide_named(None, jev(Requirements::default()))
            .await
            .unwrap();
        assert_eq!(silent.zero_data_retention, None);
        assert!(
            recorder.sent.lock().unwrap()[0].2.get("provider").is_none(),
            "nothing required, nothing sent"
        );

        require_zdr_of_openrouter(&orch);
        let floored = orch
            .decide_named(None, jev(Requirements::default()))
            .await
            .unwrap();
        let report = floored
            .zero_data_retention
            .expect("the setting required it");
        assert_eq!(
            report.required_by,
            cairn_models::interface::retention::RequiredBy::WorkspaceOpenRouterSetting
        );
        assert_eq!(
            recorder.sent.lock().unwrap()[1].2["provider"],
            json!({"zdr": true})
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_decision_whose_provider_reports_no_cost_is_priced_from_the_catalog() {
        let (orch, recorder) = openrouter_decisions().await;
        recorder
            .omit_cost
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let accounting = super::DecisionAccounting::default();
        let outcome = orch
            .decide_named_bounded(
                None,
                jev(Requirements::default()),
                super::DecisionBudget::new(
                    std::time::Instant::now() + Duration::from_secs(5),
                    "fixture",
                    accounting.clone(),
                ),
            )
            .await
            .unwrap();
        let records = accounting.snapshot();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].cost_usd, outcome.decision.cost_usd());
        assert_eq!(records[0].cost_source, outcome.cost_source);
        let body = serde_json::to_value(&outcome).unwrap();
        // 476 input tokens at Jev's listed $0.042 per million.
        let cost = body["cost"].as_f64().expect("priced");
        assert!((cost - 476.0 * 0.042e-6).abs() < 1e-12, "{cost}");
        assert_eq!(body["costSource"], "catalog");
        assert_eq!(body["cachedInputTokens"], json!(null));
    }

    /// Cached input reaches the reply and each request's record, and is
    /// priced at the catalog's cache-read rate. An offer that lists no
    /// cache-read price leaves the decision unpriced rather than charging
    /// cached tokens as input: the catalog never estimates.
    #[tokio::test(flavor = "multi_thread")]
    async fn cached_input_is_priced_at_the_cache_read_rate_or_left_unpriced() {
        let (orch, recorder) = openrouter_decisions().await;
        recorder
            .omit_cost
            .store(true, std::sync::atomic::Ordering::SeqCst);
        *recorder.cached_tokens.lock().unwrap() = Some(400);
        let orch = &orch;
        let decide = |model: &'static str| async move {
            let accounting = super::DecisionAccounting::default();
            let outcome = orch
                .decide_named_bounded(
                    None,
                    named_request(Some(model), triage()),
                    super::DecisionBudget::new(
                        std::time::Instant::now() + Duration::from_secs(5),
                        "fixture",
                        accounting.clone(),
                    ),
                )
                .await
                .unwrap();
            let records = accounting.snapshot();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].input_tokens, Some(476));
            assert_eq!(records[0].cached_input_tokens, Some(400));
            assert_eq!(records[0].cost_usd, outcome.decision.cost_usd());
            serde_json::to_value(&outcome).unwrap()
        };

        // Luna lists $0.10 per million input and nothing for a cache read.
        let luna = decide("openrouter/openai/gpt-6-luna-decisions").await;
        assert_eq!(luna["inputTokens"], 476);
        assert_eq!(luna["cachedInputTokens"], 400);
        let cost = luna["cost"].as_f64().expect("priced");
        assert!((cost - 76.0 * 0.1e-6).abs() < 1e-12, "{cost}");
        assert_eq!(luna["costSource"], "catalog");

        // Jev lists no cache-read price.
        let jev = decide("openrouter/typesafe/jev-1.14").await;
        assert_eq!(jev["cachedInputTokens"], 400);
        assert!(jev.get("cost").is_none(), "{jev}");
        assert!(jev.get("costSource").is_none(), "{jev}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_hosted_custom_provider_refuses_zero_retention_unless_the_operator_declares_it() {
        let (orch, server, key) = workspace_with_server(
            CustomProtocol::Decisions,
            Some("gateway-key"),
            "typesafe-ai/jev",
            vec![json!({
                "model": "typesafe-ai/jev",
                "answers": [{"type": "choice", "name": "scale", "choice": "large"}],
                "usage": {"input_tokens": 40, "output_tokens": 0}
            })],
        )
        .await;
        let request = || DecideRequest {
            requirements: Requirements::zero_data_retention(),
            ..named_request(Some("typesafe-ai/jev"), scale())
        };
        let refused = unanswerable(orch.decide_named(None, request()).await.unwrap_err());
        assert!(
            refused.contains("sparks.invalid, a public host"),
            "{refused}"
        );
        assert!(
            refused.contains("No offer in scope can serve it with zero retention"),
            "{refused}"
        );
        assert_eq!(server.calls(), 0, "nothing was sent");

        crate::backends::retention::fixtures::declare_zero_retention(&orch, &[&key]);
        let outcome = orch.decide_named(None, request()).await.unwrap();
        let report = outcome.zero_data_retention.expect("declared");
        assert_eq!(
            report.satisfied_by,
            cairn_models::interface::retention::ZdrBasis::OperatorDeclaration
        );
        assert_eq!(server.calls(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_model_that_cannot_decide_is_refused_naming_the_offers_that_can() {
        let (orch, server, key) = workspace_with_chat_server_keyed().await;
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec!["claude".to_string(), key.clone()]),
            ..Default::default()
        })
        .unwrap();
        orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "claude".into(),
            models: cairn_models::types::catalog::claude_models(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });

        let refused = unanswerable(
            orch.decide_named(None, named_request(Some("opus"), scale()))
                .await
                .unwrap_err(),
        );
        assert!(refused.contains("cannot answer decisions"), "{refused}");
        assert!(
            refused.contains(&format!("offers that serve decide: {key}/qwen3")),
            "{refused}"
        );
        assert_eq!(server.calls(), 0, "nothing was asked of any provider");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_never_chooses_a_model() {
        let (orch, server, key) = workspace_with_chat_server_keyed().await;
        // A workspace default exists, and the door still does not use it.
        orch.update_settings(UpdateSettings {
            decision_model: Some(Some(format!("{key}/qwen3"))),
            ..Default::default()
        })
        .unwrap();

        for model in [None, Some(""), Some("   ")] {
            let refused = unanswerable(
                orch.decide_named(None, named_request(model, scale()))
                    .await
                    .unwrap_err(),
            );
            assert!(refused.contains("never chooses one"), "{refused}");
            assert!(
                refused.contains(&format!("offers that serve decide: {key}/qwen3")),
                "{refused}"
            );
        }
        assert_eq!(server.calls(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unknown_model_is_refused_and_never_answered_by_another() {
        let (orch, server, key) = workspace_with_chat_server_keyed().await;
        let refused = unanswerable(
            orch.decide_named(None, named_request(Some("not-served"), scale()))
                .await
                .unwrap_err(),
        );
        assert!(
            refused.contains("no installed provider offers 'not-served'"),
            "{refused}"
        );
        assert!(
            refused.contains(&format!("offers that serve decide: {key}/qwen3")),
            "{refused}"
        );
        assert_eq!(server.calls(), 0);

        // Narrowing to a provider that does not offer the model is the same
        // refusal, not a fallback to the one that does.
        let mut request = named_request(Some("qwen3"), scale());
        request.provider = Some("claude".into());
        let refused = unanswerable(orch.decide_named(None, request).await.unwrap_err());
        assert!(refused.contains("'qwen3'"), "{refused}");
        assert_eq!(server.calls(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn malformed_requests_are_refused_before_anything_is_asked() {
        let (orch, server, _) = workspace_with_chat_server_keyed().await;
        let refused = unanswerable(
            orch.decide_named(None, named_request(Some("qwen3"), json!([])))
                .await
                .unwrap_err(),
        );
        assert!(refused.contains("at least one question"), "{refused}");
        assert!(serde_json::from_value::<DecideRequest>(json!({
            "model": "qwen3", "input": "x", "questions": [], "thresholds": {}
        }))
        .is_err());
        assert_eq!(server.calls(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_recipe_node_naming_an_unserved_model_is_told_what_does_serve() {
        let (orch, server, key) = workspace_with_chat_server_keyed().await;
        let options = ["yes".to_string(), "no".to_string()];
        let recipe = decision_recipe_naming(&options, Some(&format!("{key}/not-served")));
        let refused = orch
            .refuse_unanswerable_decisions(&recipe.nodes, None)
            .unwrap_err();
        assert!(
            refused.contains(&format!("'{key}/not-served'")),
            "{refused}"
        );
        assert!(
            refused.contains(&format!("offers that serve decide: {key}/qwen3")),
            "{refused}"
        );
        let [report] = orch
            .decision_diagnostics(&recipe.nodes, None)
            .try_into()
            .unwrap();
        assert!(
            report.message.contains("offers that serve decide"),
            "the load-time report and the gate say the same thing: {}",
            report.message
        );
        assert_eq!(server.calls(), 0);
    }

    async fn workspace_with_chat_server_keyed() -> (Orchestrator, Arc<Scripted>, String) {
        workspace_with_server(
            CustomProtocol::OpenAiChatCompletions,
            None,
            "qwen3",
            Vec::new(),
        )
        .await
    }

    fn decision_recipe(options: &[String]) -> Recipe {
        decision_recipe_naming(options, None)
    }

    /// A one-decision recipe whose node's allotment is `model` alone, or none.
    fn decision_recipe_naming(options: &[String], model: Option<&str>) -> Recipe {
        let options = options
            .iter()
            .map(|value| format!("{{value: {value}}}"))
            .collect::<Vec<_>>()
            .join(", ");
        let model = model
            .map(|model| format!("\n      models: [{model}]"))
            .unwrap_or_default();
        let yaml = format!(
            r#"cairnVersion: 1
name: Decides
trigger: manual
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
    config:
      triggerType: manual
  - id: db
    type: decision
    name: Touches the DB?
    position: 200@0
    config:{model}
      questions:
        - name: route
          type: choice
          instructions: Does the issue touch the database?
          options: [{options}]
edges:
  - from: trigger-1@control-out
    to: db@control-in
    type: control
"#
        );
        RecipeFile::from_yaml(&yaml)
            .unwrap()
            .into_recipe(None, None)
    }

    fn yes_no() -> Recipe {
        decision_recipe(&["yes".into(), "no".into()])
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_workspace_decision_default_answers_only_a_node_that_names_no_model() {
        use crate::models::UpdateSettings;
        let (orch, server, key) = workspace_with_chat_server_keyed().await;
        let set_default = |model: Option<&str>| {
            orch.update_settings(UpdateSettings {
                decision_model: Some(model.map(str::to_string)),
                ..Default::default()
            })
            .unwrap();
        };
        let options = ["yes".to_string(), "no".to_string()];
        let naming_qwen = decision_recipe_naming(&options, Some(&format!("{key}/qwen3")));
        // A default saving would refuse, as one stranded since it was saved.
        orch.store_settings_unchecked_for_test(UpdateSettings {
            decision_model: Some(Some("not-served".into())),
            ..Default::default()
        });

        // A node naming no model asks for the workspace default.
        let [report] = orch
            .decision_diagnostics(&yes_no().nodes, None)
            .try_into()
            .unwrap();
        assert!(report.blocking, "{}", report.message);
        assert!(
            report.message.contains("'not-served'"),
            "{}",
            report.message
        );
        let refused = orch
            .refuse_unanswerable_decisions(&yes_no().nodes, None)
            .unwrap_err();
        assert!(refused.contains("'not-served'"), "{refused}");

        // A node naming its own model ignores it.
        let [note] = orch
            .decision_diagnostics(&naming_qwen.nodes, None)
            .try_into()
            .unwrap();
        assert!(!note.blocking, "{}", note.message);
        assert!(note.message.contains("qwen3 on"), "{}", note.message);

        // Cleared, the catalog chooses again.
        set_default(None);
        let [note] = orch
            .decision_diagnostics(&yes_no().nodes, None)
            .try_into()
            .unwrap();
        assert!(!note.blocking, "{}", note.message);
        assert!(note.message.contains("qwen3 on"), "{}", note.message);
        assert_eq!(server.calls(), 0, "nothing was probed");
    }

    fn create(orch: &Orchestrator, recipe: Recipe) -> Result<Recipe, String> {
        orch.create_recipe(
            CreateRecipe {
                name: recipe.name,
                description: None,
                trigger: None,
                workspace_id: Some("default".into()),
                project_id: None,
                is_system: None,
                nodes: Some(recipe.nodes),
                edges: Some(recipe.edges),
            },
            None,
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_chat_server_without_logprobs_is_refused_before_any_execution_and_then_not_offered() {
        let (orch, server) = workspace_with_chat_server(vec![without_logprobs()]).await;
        let recipe = yes_no();

        // The launch gate: one probe finds the server cannot measure.
        let refusal = orch
            .refuse_unanswerable_decisions(&recipe.nodes, None)
            .unwrap_err();
        assert!(refusal.contains("returned no logprobs"), "{refusal}");
        assert!(
            refusal.contains("Decisions API key"),
            "names the fixes: {refusal}"
        );
        assert_eq!(server.calls(), 1);

        // What was seen stands: saving asks nothing more, and refuses.
        let refused = create(&orch, yes_no()).unwrap_err();
        assert!(refused.contains("can't be answered"), "{refused}");
        assert_eq!(server.calls(), 1);

        // And the catalog stops offering it for decisions.
        let catalog = orch.catalog(&ModelScope::default()).unwrap();
        assert!(catalog.offers_serving(VerbKind::Decide).is_empty());

        // A read reports it as blocking, naming why, without asking again.
        let [report] = orch
            .decision_diagnostics(&recipe.nodes, None)
            .try_into()
            .unwrap();
        assert!(report.blocking);
        assert!(
            report.message.contains("returned no logprobs"),
            "{}",
            report.message
        );
        assert_eq!(server.calls(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_chat_server_seen_to_answer_is_admitted_for_what_logprobs_can_ask() {
        let (orch, server) = workspace_with_chat_server(vec![with_logprobs()]).await;

        // Before anything has been asked, a read notes the offer is
        // unconfirmed, without asking it.
        let [note] = orch
            .decision_diagnostics(&yes_no().nodes, None)
            .try_into()
            .unwrap();
        assert!(!note.blocking);
        assert!(
            note.message.contains("not been seen to answer yet"),
            "{}",
            note.message
        );
        assert_eq!(server.calls(), 0);

        let saved = create(&orch, yes_no()).unwrap();
        assert_eq!(server.calls(), 1, "one probe");
        orch.refuse_unanswerable_decisions(&saved.nodes, None)
            .unwrap();
        assert_eq!(server.calls(), 1, "the probe's answer stands");

        // Twenty-one options are more than logprobs can see: refused at save,
        // before anything is asked.
        let wide: Vec<String> = (0..21).map(|index| format!("o{index}")).collect();
        let wide = decision_recipe(&wide);
        let refused = orch
            .update_recipe(
                &saved.id,
                UpdateRecipe {
                    name: None,
                    description: None,
                    trigger: None,
                    workspace_id: None,
                    project_id: None,
                    is_system: None,
                    nodes: Some(wide.nodes),
                    edges: Some(wide.edges),
                },
                None,
                Some("default"),
                None,
            )
            .unwrap_err();
        assert!(refused.contains("at most 20"), "{refused}");
        assert_eq!(server.calls(), 1);

        // Once seen to answer, a read has nothing to say; the wide recipe is
        // reported as blocking, still without asking anything.
        assert!(orch.decision_diagnostics(&saved.nodes, None).is_empty());
        let wide: Vec<String> = (0..21).map(|index| format!("o{index}")).collect();
        let [wide] = orch
            .decision_diagnostics(&decision_recipe(&wide).nodes, None)
            .try_into()
            .unwrap();
        assert!(
            wide.blocking && wide.message.contains("at most 20"),
            "{}",
            wide.message
        );
        assert_eq!(server.calls(), 1);

        // The saved recipe still loads, so it stays editable.
        assert!(orch.get_recipe(&saved.id, None).unwrap().is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_decision_inputs_change_with_the_setting_and_the_catalog_and_only_then() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let bare = orch.decision_inputs(None).unwrap();
        assert_eq!(
            orch.decision_inputs(None).unwrap(),
            bare,
            "an unchanged configuration reads the same"
        );

        orch.store_settings_unchecked_for_test(UpdateSettings {
            decision_model: Some(Some("typesafe/jev-1.14".into())),
            ..Default::default()
        });
        let named = orch.decision_inputs(None).unwrap();
        assert_ne!(named, bare, "the decisionModel setting is an input");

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
        let listed = orch.decision_inputs(None).unwrap();
        assert_ne!(listed, named, "the catalog's decide offers are an input");
        assert!(listed.contains("openrouter/"), "{listed}");
        assert_eq!(orch.decision_inputs(None).unwrap(), listed);
    }
}

/// Accounting is held by the blocking worker, not the caller future.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct DecisionCallRecord {
    pub category: String,
    pub provider: String,
    pub model: String,
    /// The whole prompt, cached or not.
    pub input_tokens: Option<i64>,
    /// The part of `input_tokens` read from the provider's prompt cache.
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
pub(crate) struct DecisionAccounting(std::sync::Arc<AccountingState>);
impl DecisionAccounting {
    pub fn snapshot(&self) -> Vec<DecisionCallRecord> {
        self.0
            .records
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// True once every worker has finished. A worker records its call before
    /// it settles, so a `true` read before [`Self::snapshot`] means that
    /// snapshot is final; a read after it proves nothing about the snapshot.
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
pub(crate) struct DecisionBudget {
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
        // Price the request even when answer parsing later refuses it or the
        // async caller has already returned, reading its usage the one way
        // the facet does and pricing it with the door's function.
        // An eviction carries what its call's earlier requests reported.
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
        // The caller prices the selected offer, not a dated model alias in
        // the reply or a backend-specific sent id.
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
        // Dropping the caller's handle cannot release the underlying permit or accounting.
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
