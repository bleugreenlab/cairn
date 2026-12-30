pub mod constraints;
pub mod requirement;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use cairn_config::allotment::{
    model_ref, AllotmentEntry, BandSource, Candidate, ExpandedAllotment, ModelsConfig,
};
use cairn_models::interface::{BenchmarkPlacement, Catalog, CatalogProvider};
use cairn_models::supply::{self, BandCandidate, SupplyAccount, SupplyInputs};
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::supply::EffectiveCost;
use cairn_models::types::supply::{CapacityRefusal, Shortfall};
use serde::{Deserialize, Serialize};

use crate::models::{ModelSelection, RuntimeExtras};

pub use constraints::ResolvedConstraints;
pub use requirement::{Requirement, RequirementResolver, RequirementSource, TopOfAllotment};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RankedCandidate {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_note: Option<String>,
    pub band: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub band_source: Option<BandSource>,
    pub maker: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_cost",
        skip_serializing_if = "Option::is_none"
    )]
    pub cost: Option<Option<CandidateCost>>,
    pub note: String,
}

impl RankedCandidate {
    pub fn ranked_cost(&self) -> Option<&CandidateCost> {
        self.cost.as_ref()?.as_ref()
    }
}

fn present_cost<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<CandidateCost>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateCost {
    #[serde(flatten)]
    pub effective: EffectiveCost,
    pub account_id: Option<String>,
    pub other_accounts: Vec<OtherAccountCost>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OtherAccountCost {
    pub account_id: String,
    pub dollars: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskEstimate {
    pub role: Option<String>,
    pub families: Vec<FamilyEstimate>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FamilyEstimate {
    pub family: String,
    pub p50: f64,
    pub p90: f64,
    pub basis: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectionRecord {
    pub allotment: Vec<AllotmentEntry>,
    pub requirement: Requirement,
    pub band: Option<String>,
    pub candidates: Vec<RankedCandidate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskEstimate>,
    pub chosen: ModelSelection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<SupplyAccount>,
    pub extras: RuntimeExtras,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub relaxations: Vec<String>,
    pub provenance: String,
    #[serde(default)]
    pub subject: SelectionSubject,
}

impl SelectionRecord {
    pub fn pick_line(&self) -> String {
        supply::pick_line(
            &self.requirement.note,
            &model_ref(&self.chosen),
            self.extras.reasoning_effort.as_deref(),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectionSubject {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SelectionRefusal {
    Misconfigured { message: String },
    NoSupply(CapacityRefusal),
}

impl SelectionRefusal {
    pub fn message(&self) -> &str {
        match self {
            Self::Misconfigured { message } => message,
            Self::NoSupply(refusal) => &refusal.reason,
        }
    }

    pub fn context(self, context: impl fmt::Display) -> Self {
        match self {
            Self::Misconfigured { message } => Self::Misconfigured {
                message: format!("{context}: {message}"),
            },
            Self::NoSupply(mut refusal) => {
                refusal.reason = format!("{context}: {}", refusal.reason);
                Self::NoSupply(refusal)
            }
        }
    }
}

impl fmt::Display for SelectionRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl From<SelectionRefusal> for String {
    fn from(refusal: SelectionRefusal) -> Self {
        refusal.message().to_string()
    }
}

impl From<String> for SelectionRefusal {
    fn from(message: String) -> Self {
        Self::Misconfigured { message }
    }
}

fn refuse(message: impl Into<String>) -> SelectionRefusal {
    SelectionRefusal::Misconfigured {
        message: message.into(),
    }
}

pub fn effective_allotment(
    node: Option<&[AllotmentEntry]>,
    agent: &[AllotmentEntry],
    default_models: &[AllotmentEntry],
) -> Vec<AllotmentEntry> {
    match node {
        Some(node) if !node.is_empty() => node.to_vec(),
        _ if !agent.is_empty() => agent.to_vec(),
        _ => default_models.to_vec(),
    }
}

pub const CALIBRATE_BENCHMARKS: &str =
    "place a benchmarked model in a band to calibrate suggestions";

pub struct BenchmarkPlacer<'a> {
    catalog: &'a Catalog,
    thresholds: Vec<(String, f64)>,
}

impl<'a> BenchmarkPlacer<'a> {
    pub fn new(models: &ModelsConfig, catalog: &'a Catalog) -> Self {
        let thresholds = models
            .bands()
            .into_iter()
            .filter_map(|band| {
                let lowest = models
                    .ladder
                    .iter()
                    .filter(|rung| rung.band.as_deref() == Some(band.id.as_str()))
                    .filter_map(|rung| {
                        catalog
                            .benchmark(&rung.model.backend, rung.model.model.as_str())
                            .filter(|placed| !placed.is_floor())
                            .map(|placed| placed.level)
                    })
                    .min_by(f64::total_cmp)?;
                Some((band.id, lowest))
            })
            .collect();
        Self {
            catalog,
            thresholds,
        }
    }

    pub fn is_calibrated(&self) -> bool {
        !self.thresholds.is_empty()
    }

    pub fn placement(&self, provider: &str, model: &str) -> Option<BenchmarkPlacement> {
        self.catalog.benchmark(provider, model)
    }

    pub fn identity_note(&self, provider: &str, model: &str) -> Option<String> {
        self.catalog
            .providers
            .iter()
            .find(|on| on.descriptor.key == provider)?
            .identity_note(model)
    }

    pub fn suggest(&self, provider: &str, model: &str) -> Option<String> {
        let rate = self.placement(provider, model)?.level;
        self.thresholds
            .iter()
            .find(|(_, threshold)| rate >= *threshold)
            .or_else(|| self.thresholds.last())
            .map(|(band, _)| band.clone())
    }

    pub fn suggested_band(&self, model: &ModelSelection) -> Option<String> {
        self.suggest(&model.backend, model.model.as_str())
    }
}

pub trait LaunchRequirements {
    fn rules_out(&self, provider: &str, model: &str) -> Option<RuledOut>;

    fn integration_blocked(
        &self,
        _model: &ModelSelection,
        _wire: cairn_models::types::catalog::Wire,
    ) -> Option<CapacityRefusal> {
        None
    }

    fn unready(
        &self,
        _provider: &str,
        _wire: cairn_models::types::catalog::Wire,
    ) -> Option<String> {
        None
    }
}

pub struct RuledOut {
    pub requirement: String,
    pub why: String,
    pub remedy: &'static str,
}

pub struct NoLaunchRequirements;

impl LaunchRequirements for NoLaunchRequirements {
    fn rules_out(&self, _: &str, _: &str) -> Option<RuledOut> {
        None
    }
}

pub struct SelectionContext<'a> {
    pub models: &'a ModelsConfig,
    pub catalog: &'a Catalog,
    pub requirements: &'a dyn LaunchRequirements,
    pub supply: SupplyInputs<'a>,
}

impl SelectionContext<'_> {
    fn provider(&self, key: &str) -> Option<(usize, &CatalogProvider)> {
        self.catalog
            .providers
            .iter()
            .enumerate()
            .find(|(_, provider)| provider.installed && provider.descriptor.key == key)
    }
}

struct Live<'a> {
    candidate: &'a Candidate,
    provider: &'a CatalogProvider,
    order: usize,
    maker: Option<String>,
}

pub fn select(
    ctx: &SelectionContext<'_>,
    allotment: &[AllotmentEntry],
    verb: VerbKind,
    constraints: &ResolvedConstraints,
    resolver: &dyn RequirementResolver,
) -> Result<SelectionRecord, SelectionRefusal> {
    let names = allotment
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let placer = BenchmarkPlacer::new(ctx.models, ctx.catalog);
    let expanded = ctx
        .models
        .expand(allotment, &|model| placer.suggested_band(model))
        .map_err(refuse)?;
    if expanded.candidates.is_empty() {
        return Err(refuse(format!(
            "[{names}] holds no model: its pools are empty. Add models to them on the Models page, or name a model as provider/model"
        )));
    }

    let mut set_aside: Vec<RankedCandidate> = Vec::new();
    let mut ruled_out = Vec::new();
    let mut integration_blocked = None;
    let mut live: Vec<Live<'_>> = Vec::new();
    for candidate in &expanded.candidates {
        let key = candidate.model.backend.as_str();
        let model = candidate.model.model.as_str();
        let installed = ctx.provider(key);
        let excluded = constraints
            .excluded_providers
            .iter()
            .any(|provider| provider.eq_ignore_ascii_case(key));
        let why = if excluded {
            Some(format!("{key} refused this turn"))
        } else {
            match (installed, &constraints.fork_provider) {
                (_, Some(fork)) if fork != key => Some(format!(
                    "not on {fork}, where the session this launch forks lives"
                )),
                (None, _) => Some(format!("{key} is not installed")),
                (Some((_, provider)), _) => match provider.admit(model, verb) {
                    Ok(served) => {
                        if let Some(block) = ctx
                            .requirements
                            .integration_blocked(&candidate.model, served.wire)
                        {
                            if let Some(exclusion) = ctx.requirements.rules_out(key, model) {
                                ruled_out.push((candidate, exclusion));
                                continue;
                            }
                            let reason = block.reason.clone();
                            integration_blocked.get_or_insert(block);
                            Some(reason)
                        } else {
                            ctx.requirements.unready(key, served.wire)
                        }
                    }
                    Err(refusal) => Some(
                        refusal
                            .detail
                            .unwrap_or_else(|| format!("does not serve {}", verb.as_str())),
                    ),
                },
            }
        };
        match (why, installed) {
            (None, Some((order, provider))) => {
                if let Some(exclusion) = ctx.requirements.rules_out(key, model) {
                    ruled_out.push((candidate, exclusion));
                } else {
                    live.push(Live {
                        candidate,
                        provider,
                        order,
                        maker: provider.maker(model),
                    });
                }
            }
            (why, _) => set_aside.push(aside(candidate, None, why.unwrap_or_default())),
        }
    }
    if live.is_empty() {
        if let Some(block) = integration_blocked {
            return Err(SelectionRefusal::NoSupply(block));
        }
        let mut by_requirement = BTreeMap::<&str, Vec<String>>::new();
        let mut remedies = BTreeSet::new();
        for (candidate, exclusion) in &ruled_out {
            by_requirement
                .entry(&exclusion.requirement)
                .or_default()
                .push(format!(
                    "{} ({})",
                    model_ref(&candidate.model),
                    exclusion.why
                ));
            remedies.insert(exclusion.remedy);
        }
        let reasons = by_requirement
            .into_iter()
            .map(|(requirement, models)| format!("{requirement} rules out {}", models.join(", ")))
            .chain(set_aside.iter().map(|c| format!("{}: {}", c.model, c.note)))
            .collect::<Vec<_>>()
            .join("; ");
        let remedy = remedies
            .into_iter()
            .map(|text| format!("; {text}"))
            .collect::<String>();
        if let Some(fork) = &constraints.fork_provider {
            return Err(refuse(format!(
                "this launch forks a {fork} session, and [{names}] has no {fork} model that can run {} ({reasons}); add a {fork} model to its models, or start it with a fresh session{remedy}",
                verb.as_str()
            )));
        }
        return Err(refuse(format!(
            "nothing in [{names}] can run {}: {reasons}{remedy}",
            verb.as_str()
        )));
    }
    set_aside.extend(ruled_out.iter().map(|(candidate, exclusion)| {
        aside(
            candidate,
            None,
            format!("ruled out: {}: {}", exclusion.requirement, exclusion.why),
        )
    }));
    let served = ExpandedAllotment {
        entries: expanded.entries.clone(),
        candidates: live.iter().map(|l| l.candidate.clone()).collect(),
        bands: expanded
            .bands
            .iter()
            .filter(|band| {
                live.iter()
                    .any(|l| l.candidate.band.as_deref() == Some(&band.id))
            })
            .cloned()
            .collect(),
    };

    let requirement = resolver.requirement(&served);
    let mut relaxations: Vec<String> = Vec::new();
    let mut band: Option<String> = served.top().map(|band| band.id.clone());
    if let Some((node, record)) = &constraints.same_band_as {
        band = same_band(ctx.models, &served, node, record, &mut relaxations);
    }

    let mut in_band = members(&served, &live, band.as_deref());
    let mut maker = MakerOutcome::Unconstrained;
    if let Some((node, record)) = &constraints.different_maker_from {
        match record.maker.clone() {
            None => {
                relaxations.push(format!(
                    "the maker of {node}'s {} is unknown, so no model can be shown to differ from it",
                    model_ref(&record.chosen)
                ));
            }
            Some(theirs) => {
                let differs = |l: &Live<'_>| l.maker.as_deref().is_some_and(|ours| ours != theirs);
                let here: Vec<&Live<'_>> = in_band.iter().copied().filter(|l| differs(l)).collect();
                let found = if here.is_empty() {
                    let tries: Vec<String> = match &band {
                        Some(from) => served
                            .relaxations_from(from)
                            .iter()
                            .map(|b| b.id.clone())
                            .collect(),
                        None => Vec::new(),
                    };
                    tries.into_iter().find_map(|next| {
                        let mut members = members(&served, &live, Some(&next));
                        members.retain(|l| differs(l));
                        (!members.is_empty()).then_some((Some(next), members))
                    })
                } else {
                    Some((band.clone(), here))
                };
                match found {
                    Some((next, members)) => {
                        if next != band {
                            let from = band.as_deref().unwrap_or("top");
                            relaxations.push(format!(
                                "band relaxed {from}→{} (no model by a maker other than {theirs} in {from} of [{names}])",
                                next.as_deref().unwrap_or("top"),
                            ));
                            band = next;
                        }
                        in_band = members;
                        for l in &live {
                            if !differs(l) {
                                let why = match &l.maker {
                                    Some(_) => format!("same maker as {node} ({theirs})"),
                                    None => {
                                        "maker unknown, so it cannot be shown to differ".to_string()
                                    }
                                };
                                set_aside.push(aside(l.candidate, l.maker.clone(), why));
                            }
                        }
                        maker = MakerOutcome::Differs { node, theirs };
                    }
                    None => {
                        relaxations.push(format!(
                            "no model from a maker other than {theirs} in [{names}]"
                        ));
                        maker = MakerOutcome::Waived { node, theirs };
                    }
                }
            }
        }
    }
    for l in &live {
        let kept = in_band
            .iter()
            .any(|m| m.candidate.model == l.candidate.model);
        let already = set_aside
            .iter()
            .any(|c| c.model == model_ref(&l.candidate.model));
        if !kept && !already {
            set_aside.push(aside(
                l.candidate,
                l.maker.clone(),
                "outside the chosen band".to_string(),
            ));
        }
    }

    let offers: Vec<_> = in_band
        .iter()
        .map(|l| BandCandidate {
            provider: l.provider,
            model: l.candidate.model.model.as_str(),
            provider_order: l.order,
        })
        .collect();
    let ranked: Vec<_> = supply::rank_band(&offers, &ctx.supply)
        .into_iter()
        .map(|ranked| (in_band[ranked.index], ranked.supply))
        .collect();
    let sole_named = expanded.candidates.len() == 1 && expanded.candidates[0].named;
    let (first, first_supply) = &ranked[0];
    if first_supply.is_err() {
        if let Some(block) = integration_blocked {
            return Err(SelectionRefusal::NoSupply(block));
        }
    }
    if let (true, Err(why)) = (sole_named, first_supply) {
        let model = model_ref(&first.candidate.model);
        if why.supply {
            return Err(SelectionRefusal::NoSupply(CapacityRefusal::of(
                &model,
                format!("{model} cannot run now: {why}"),
                why,
            )));
        }
        return Err(refuse(format!(
            "{model} cannot run now: {why}. A model named directly is never replaced by another; name a pool or another model beside it"
        )));
    }
    let Ok(first_supply) = first_supply else {
        let shortfalls: Vec<(String, &Shortfall)> = ranked
            .iter()
            .filter_map(|(l, supply)| {
                supply
                    .as_ref()
                    .err()
                    .map(|why| (model_ref(&l.candidate.model), why))
            })
            .collect();
        let reasons = shortfalls
            .iter()
            .map(|(model, why)| format!("{model}: {why}"))
            .collect::<Vec<_>>()
            .join("; ");
        let soonest = shortfalls
            .iter()
            .filter(|(_, why)| why.supply)
            .filter_map(|(_, why)| why.resets_at.map(|at| (at, *why)))
            .min_by_key(|(at, _)| *at)
            .map(|(_, why)| why);
        if shortfalls.iter().any(|(_, why)| why.supply) {
            let reason = format!("nothing in [{names}] can run now: {reasons}");
            return Err(SelectionRefusal::NoSupply(match soonest {
                Some(why) => CapacityRefusal::of(format!("[{names}]"), reason, why),
                None => CapacityRefusal {
                    subject: format!("[{names}]"),
                    reason,
                    retry_at: None,
                    retry_account: None,
                },
            }));
        }
        return Err(refuse(format!(
            "nothing in [{names}] can run {}: {reasons}",
            verb.as_str()
        )));
    };
    let mut candidates: Vec<RankedCandidate> = ranked
        .iter()
        .map(|(l, supply)| RankedCandidate {
            model: model_ref(&l.candidate.model),
            identity_note: l.provider.identity_note(l.candidate.model.model.as_str()),
            band: l.candidate.band.clone(),
            band_source: l.candidate.band_source,
            maker: l.maker.clone(),
            cost: Some(supply.as_ref().ok().map(|s| {
                CandidateCost {
                    effective: s.cost.clone(),
                    account_id: s.account.as_ref().map(|account| account.id.clone()),
                    other_accounts: s
                        .other_accounts
                        .iter()
                        .map(|(account, cost)| OtherAccountCost {
                            account_id: account.id.clone(),
                            dollars: cost.dollars,
                        })
                        .collect(),
                }
            })),
            note: match supply {
                Ok(s) => supply::describe(&l.provider.descriptor.display_name, s),
                Err(why) => why.reason.clone(),
            },
        })
        .collect();
    candidates.extend(set_aside);
    for candidate in &mut candidates {
        if let Some((provider, model)) = candidate.model.split_once('/') {
            candidate.identity_note = placer.identity_note(provider, model);
        }
    }

    let chosen = first.candidate.model.clone();
    let mut extras = first
        .candidate
        .rung
        .as_ref()
        .map(|rung| rung.option_extras())
        .unwrap_or_default();
    let effort_note = match requirement.effort {
        Some(x) => {
            if let Some(effort) = first.provider.effort(chosen.model.as_str(), x) {
                extras.reasoning_effort = effort.reasoning_effort;
            }
            None
        }
        None => Some(PROVIDER_DEFAULT_EFFORT.to_string()),
    };

    let clause = supply::describe(&first.provider.descriptor.display_name, first_supply);
    let mut notes = relaxations.clone();
    let band_rank = |id: &str| expanded.bands.iter().position(|band| band.id == id);
    let chosen_rank = band.as_deref().and_then(band_rank).unwrap_or(usize::MAX);
    let passed_over = ruled_out
        .iter()
        .filter(|(candidate, _)| match candidate.band.as_deref() {
            None => true,
            Some(id) => band_rank(id).is_some_and(|rank| rank <= chosen_rank),
        })
        .map(|(candidate, exclusion)| {
            format!("{}: {}", model_ref(&candidate.model), exclusion.requirement)
        })
        .collect::<Vec<_>>();
    if !passed_over.is_empty() {
        notes.push(format!("passed over {}", passed_over.join(", ")));
    }
    let ours = first.maker.as_deref();
    match maker {
        MakerOutcome::Unconstrained => {}
        MakerOutcome::Differs { node, theirs } => notes.push(format!(
            "maker {} differs from {node}'s {theirs}",
            ours.unwrap_or("unknown")
        )),
        MakerOutcome::Waived { node, theirs } => notes.push(match ours {
            Some(ours) if ours == theirs => format!("same maker as {node}"),
            _ => format!("maker unknown, so it may be {node}'s {theirs}"),
        }),
    }
    notes.extend(effort_note);
    if first.candidate.band_source == Some(BandSource::Benchmarks) {
        if let Some(band) = &first.candidate.band {
            notes.push(format!("band {band} suggested by benchmarks"));
        }
    }
    if let Some(note) = first.provider.identity_note(chosen.model.as_str()) {
        notes.push(note);
    }
    let provenance = supply::provenance_line(
        &requirement.note,
        &model_ref(&chosen),
        extras.reasoning_effort.as_deref(),
        &clause,
        &notes,
    );
    let mut families = BTreeMap::new();
    for (live, supply) in &ranked {
        let Some(size) = supply.as_ref().ok().and_then(|s| s.task.as_ref()) else {
            continue;
        };
        let model = live.candidate.model.model.as_str();
        let family = cairn_models::types::drain::family_of(model)
            .unwrap_or_else(|| model_ref(&live.candidate.model));
        families
            .entry(family.clone())
            .or_insert_with(|| FamilyEstimate {
                family,
                p50: size.log_mean.exp(),
                p90: (size.log_mean + 1.281_551_565_544_600_4 * size.log_sd).exp(),
                basis: vec![
                    format!("size: {} (n={})", size.basis.label(), size.samples),
                    format!(
                        "cache context: {}",
                        size.context_basis
                            .map_or("unavailable", |basis| basis.label())
                    ),
                ],
            });
    }
    Ok(SelectionRecord {
        allotment: allotment.to_vec(),
        requirement,
        band,
        candidates,
        task: Some(TaskEstimate {
            role: ctx.supply.role.map(str::to_owned),
            families: families.into_values().collect(),
        }),
        maker: first.maker.clone(),
        account: first_supply.account.clone(),
        chosen,
        extras,
        relaxations,
        provenance,
        subject: SelectionSubject::default(),
    })
}

pub const PROVIDER_DEFAULT_EFFORT: &str = "effort: provider default";

pub fn pinned(models: &ModelsConfig, catalog: &Catalog, pin: &ModelSelection) -> SelectionRecord {
    let placer = BenchmarkPlacer::new(models, catalog);
    let stored = models
        .rung(pin)
        .and_then(|rung| rung.band.clone())
        .filter(|band| models.is_band(band));
    let (band, band_source) = match stored {
        Some(band) => (Some(band), Some(BandSource::Ladder)),
        None => match placer.suggested_band(pin) {
            Some(band) => (Some(band), Some(BandSource::Benchmarks)),
            None => (None, None),
        },
    };
    let maker = catalog
        .providers
        .iter()
        .find(|provider| provider.descriptor.key == pin.backend.as_str())
        .and_then(|provider| provider.maker(pin.model.as_str()));
    let reference = model_ref(pin);
    SelectionRecord {
        allotment: vec![AllotmentEntry::Model(pin.clone())],
        requirement: Requirement {
            effort: None,
            source: RequirementSource::Pinned,
            note: "pinned".to_string(),
        },
        band: band.clone(),
        candidates: vec![RankedCandidate {
            model: reference.clone(),
            identity_note: placer.identity_note(&pin.backend, pin.model.as_str()),
            band,
            band_source,
            maker: maker.clone(),
            cost: Some(None),
            note: "pinned".to_string(),
        }],
        task: None,
        chosen: pin.clone(),
        maker,
        account: None,
        extras: RuntimeExtras::default(),
        relaxations: Vec::new(),
        provenance: match placer.identity_note(&pin.backend, pin.model.as_str()) {
            Some(note) => format!("pinned to {reference}; {note}"),
            None => format!("pinned to {reference}"),
        },
        subject: SelectionSubject::default(),
    }
}

enum MakerOutcome<'a> {
    Unconstrained,
    Differs { node: &'a str, theirs: String },
    Waived { node: &'a str, theirs: String },
}

fn aside(candidate: &Candidate, maker: Option<String>, note: String) -> RankedCandidate {
    RankedCandidate {
        model: model_ref(&candidate.model),
        identity_note: None,
        band: candidate.band.clone(),
        band_source: candidate.band_source,
        maker,
        cost: Some(None),
        note,
    }
}

fn members<'a, 'b>(
    served: &ExpandedAllotment,
    live: &'b [Live<'a>],
    band: Option<&str>,
) -> Vec<&'b Live<'a>> {
    let in_band = served.in_band(band);
    live.iter()
        .filter(|l| in_band.iter().any(|c| c.model == l.candidate.model))
        .collect()
}

fn same_band(
    models: &ModelsConfig,
    served: &ExpandedAllotment,
    node: &str,
    record: &SelectionRecord,
    relaxations: &mut Vec<String>,
) -> Option<String> {
    let theirs = record.band.clone().or_else(|| {
        relaxations.push(format!(
            "{node}'s {} is off the ladder, so sameBandAs reads it as the top",
            model_ref(&record.chosen)
        ));
        None
    });
    let Some(theirs) = theirs else {
        return served.top().map(|band| band.id.clone());
    };
    if served.bands.iter().any(|band| band.id == theirs) {
        return Some(theirs);
    }
    let all = models.bands();
    let index = all.iter().position(|band| band.id == theirs)?;
    let above = all[..index].iter().rev();
    let below = all[index + 1..].iter();
    let nearest = above
        .chain(below)
        .find(|band| served.bands.iter().any(|ours| ours.id == band.id))
        .map(|band| band.id.clone());
    if let Some(nearest) = &nearest {
        relaxations.push(format!(
            "band relaxed {theirs}→{nearest} (this allotment has no {theirs} model to match {node})"
        ));
    }
    nearest.or_else(|| served.top().map(|band| band.id.clone()))
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_config::allotment::{
        parse_allotment, parse_model_ref, ModelsConfig, Pool, PoolKind, Rung,
    };
    use cairn_models::interface::{Catalog, CatalogProvider};
    use cairn_models::supply::SupplyInputs;
    use cairn_models::types::catalog::{
        claude_models, descriptor, DiscoveredModel, DiscoveredReasoningEffort,
        ProviderModelCatalog, ServedVerb, VerbKind, Wire, OPENCODE_BACKEND_KEY,
    };
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
    use std::collections::BTreeMap;

    pub const NOW: i64 = 10_000_000;

    pub fn discovered(id: &str, efforts: &[&str], maker: Option<&str>) -> DiscoveredModel {
        let mut model = claude_models().remove(0);
        model.id = id.into();
        model.model = id.into();
        model.maker = maker.map(str::to_string);
        model.supported_reasoning_efforts = efforts
            .iter()
            .map(|e| DiscoveredReasoningEffort {
                reasoning_effort: e.to_string(),
                description: None,
            })
            .collect();
        model
    }

    pub fn provider(key: &str, models: Vec<DiscoveredModel>) -> CatalogProvider {
        CatalogProvider {
            descriptor: descriptor(key).cloned().expect("shipped"),
            installed: true,
            models: Some(ProviderModelCatalog {
                backend: key.into(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            }),
            serves: ServedVerb::conversation(Wire::OpenAiChatCompletions),
            unable: Vec::new(),
            discovery: None,
            alias_resolutions: Vec::new(),
        }
    }

    pub fn catalog() -> Catalog {
        Catalog {
            providers: vec![
                provider("claude", claude_models()),
                provider(
                    "codex",
                    vec![
                        discovered(
                            "gpt-5.6-sol",
                            &["low", "medium", "high", "xhigh", "ultra"],
                            None,
                        ),
                        discovered("gpt-5.6-terra", &["low", "medium", "high"], None),
                    ],
                ),
                provider(
                    OPENCODE_BACKEND_KEY,
                    vec![discovered("glm-5.3", &["low", "high"], Some("z-ai"))],
                ),
            ],
        }
    }

    pub fn rung(model: &str, band: &str) -> Rung {
        Rung {
            model: parse_model_ref(model).unwrap(),
            band: Some(band.into()),
            options: BTreeMap::new(),
        }
    }

    pub fn band(id: &str) -> Pool {
        Pool {
            id: id.into(),
            name: None,
            description: format!("{id} work"),
            kind: PoolKind::Band,
        }
    }

    pub fn models() -> ModelsConfig {
        ModelsConfig {
            pools: vec![
                band("lg"),
                band("md"),
                band("sm"),
                Pool {
                    id: "myth".into(),
                    name: None,
                    description: "hand-picked".into(),
                    kind: PoolKind::Set {
                        members: vec![parse_model_ref("claude/fable").unwrap()],
                    },
                },
            ],
            ladder: vec![
                rung("claude/haiku", "sm"),
                rung("claude/sonnet", "md"),
                rung("opencode-go/glm-5.3", "md"),
                rung("claude/opus", "lg"),
                rung("codex/gpt-5.6-sol", "lg"),
            ],
            ..ModelsConfig::default()
        }
    }

    pub fn windows(key: &str) -> Option<(Vec<ProviderUsageWindow>, i64)> {
        let week = |used: f64, hours: i64| ProviderUsageWindow {
            id: "week".into(),
            label: "Weekly".into(),
            scope: ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: used,
            remaining_percent: 100.0 - used,
            resets_at: Some(NOW + hours * 3600),
            reset_at_text: None,
            window_duration_mins: Some(7 * 24 * 60),
        };
        match key {
            "codex" => Some((vec![week(36.0, 14)], NOW)),
            "claude" => Some((vec![week(78.0, 120)], NOW)),
            _ => None,
        }
    }

    pub fn run(
        allotment: &[&str],
        constraints: &ResolvedConstraints,
        provider_windows: cairn_models::supply::ProviderWindows<'_>,
    ) -> Result<SelectionRecord, SelectionRefusal> {
        run_entries(
            &parse_allotment(allotment).unwrap(),
            constraints,
            provider_windows,
        )
    }

    pub fn run_entries(
        allotment: &[AllotmentEntry],
        constraints: &ResolvedConstraints,
        provider_windows: cairn_models::supply::ProviderWindows<'_>,
    ) -> Result<SelectionRecord, SelectionRefusal> {
        let models = models();
        let catalog = catalog();
        let ctx = SelectionContext {
            models: &models,
            catalog: &catalog,
            requirements: &NoLaunchRequirements,
            supply: SupplyInputs {
                store: None,
                project_id: None,
                role: None,
                model: None,
                committed: &[],
                waiting: Some(&[]),
                waiting_incomplete: false,
                assignments_incomplete: false,
                subscription_rates: &|_| None,
                provider_windows,
                now: NOW,
            },
        };
        select(
            &ctx,
            allotment,
            VerbKind::Session,
            constraints,
            &TopOfAllotment,
        )
    }
}
