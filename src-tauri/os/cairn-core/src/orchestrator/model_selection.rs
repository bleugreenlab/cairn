//! The orchestrator's half of model selection: what [`select`] reads, gathered
//! from where it lives (settings, the project overlay, the catalog, the
//! credential store, the usage book), and where a choice is stored.
//!
//! Nothing here probes a provider. Usage comes from what the book already
//! holds and the credential store's recorded health, so a preview costs a
//! catalog build, not a network round trip, and the settings and project
//! overlay are parsed again only when their files change.

use cairn_config::library::LibraryRoots;
use std::collections::BTreeMap;

use cairn_config::allotment::{
    model_ref, parse_allotment, AllotmentEntry, ModelsConfig, PoolKind, Rung,
};
use cairn_config::project_settings::{convert_project_tiers, load_project_settings_read_only};
use cairn_config::project_source::ProjectConfigSource;
use cairn_config::settings::{
    convert_settings_tiers, get_settings_path, load_settings_file, RETIRED_GRID_FILE,
};
use cairn_db::storage::run_db_blocking;
use cairn_models::interface::{Catalog, CatalogProvider, ModelScope, Models};
use cairn_models::supply::SupplyInputs;
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::usage::ProviderUsageWindow;
use serde::Serialize;

use super::Orchestrator;
use crate::credentials::RoutedProvider;
use crate::execution::model_selection::{
    select, BenchmarkPlacer, ResolvedConstraints, SelectionContext, SelectionRecord,
    SelectionRefusal, SelectionSubject, TopOfAllotment, CALIBRATE_BENCHMARKS,
};
use crate::models::PresetOptionValue;

/// What a selection preview was asked about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviewedAllotment {
    /// The allotment the caller wrote.
    Asked(Vec<String>),
    /// The workspace's default allotment.
    WorkspaceDefault,
    /// The workspace's `decisionModel`, which decide selects within.
    DecisionModel(String),
    /// No `decisionModel` is set: decide takes the catalog's best offer.
    BestDecisionOffer,
}

/// A selection preview: what was asked about, and what it chose or why it
/// refused.
#[derive(Debug, Clone)]
pub struct SelectionPreview {
    pub asked: PreviewedAllotment,
    pub record: Result<SelectionRecord, String>,
}

/// The bands, pools and ladder as Settings → Models and
/// `cairn://models/ladder` show them.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderView {
    /// The band pools, highest first, each with its members.
    pub bands: Vec<LadderBand>,
    /// The hand-picked pools.
    pub pools: Vec<LadderSet>,
    pub default_models: Vec<AllotmentEntry>,
    pub conversion_notes: Vec<String>,
    /// Served session models on installed providers that no band holds,
    /// each with the band the benchmarks suggest. A suggestion is a label:
    /// it never puts a model in a band.
    pub unplaced: Vec<UnplacedModel>,
    /// The credit lines the benchmark data's license requires.
    pub benchmark_attribution: Vec<String>,
    /// What to do when no band can calibrate suggestions yet.
    pub benchmark_note: Option<String>,
}

/// One band pool and the models in it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderBand {
    pub id: String,
    /// What a person reads: the pool's `name`, else its id.
    pub name: String,
    pub description: String,
    /// In ladder order; the members of a band are unordered.
    pub members: Vec<LadderMember>,
}

/// One hand-picked pool.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderSet {
    pub id: String,
    pub name: String,
    pub description: String,
    /// As `provider/model`.
    pub members: Vec<String>,
}

/// One ladder entry in a band, as the backend reads it against the catalog.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderMember {
    /// `provider/model`.
    pub model: String,
    pub maker: Option<String>,
    pub options: BTreeMap<String, PresetOptionValue>,
    /// Alias observation provenance, including when benchmarks cannot place it.
    pub identity_note: Option<String>,
    /// What the shipped benchmark fit says about it, in words, for
    /// `cairn://models/ladder`.
    pub benchmark: Option<String>,
    /// A newer release of this model's product line the same provider offers
    /// (`provider/model`, the newest), when there is one.
    pub superseded_by: Option<String>,
    /// The hand-picked pools it is also a member of.
    pub pools: Vec<String>,
}

/// A served model no band holds.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnplacedModel {
    /// `provider/model`.
    pub model: String,
    /// The band the benchmarks suggest, which is where an allotment naming
    /// it selects it.
    pub suggested_band: Option<String>,
    pub identity_note: Option<String>,
    pub benchmark: Option<String>,
}

/// What the shipped benchmark fit says about `model`, with its alias
/// provenance: `benchmarks: 0.655 solve rate [..], 3 sources, anchor v1`.
fn benchmark_text(placer: &BenchmarkPlacer<'_>, provider: &str, model: &str) -> Option<String> {
    let placed = placer.placement(provider, model)?;
    let summary = match placed.basis_note() {
        Some(note) if !placed.summary().contains(&note) => format!("{}; {note}", placed.summary()),
        _ => placed.summary(),
    };
    Some(match placer.identity_note(provider, model) {
        Some(note) => format!("{summary}; {note}"),
        None => summary,
    })
}

/// The newest release of `model`'s product line that `provider` lists after
/// it, as `provider/model`: what to replace an older rung with. Release order
/// alone decides; whether the newer one is worth its price is selection's.
fn superseded_by(provider: &CatalogProvider, model: &str) -> Option<String> {
    let identity = cairn_models::types::identity::identity();
    let (line, at) = identity.release(&provider.canonical(model)?)?;
    let key: &str = provider.descriptor.key.as_ref();
    provider
        .models
        .as_ref()?
        .models
        .iter()
        .filter(|listed| !listed.hidden)
        .filter_map(|listed| {
            let (other, later) = identity.release(&provider.canonical(&listed.model)?)?;
            (other == line && later > at).then_some((later, listed.model.as_str()))
        })
        .max_by_key(|(later, _)| *later)
        .map(|(_, newer)| format!("{key}/{newer}"))
}

/// The ladder view of `models` against `catalog`.
pub fn ladder_view(models: &ModelsConfig, catalog: &Catalog) -> LadderView {
    let placer = BenchmarkPlacer::new(models, catalog);
    let provider = |key: &str| {
        catalog
            .providers
            .iter()
            .find(|provider| provider.descriptor.key.as_ref() == key)
    };
    let member = |rung: &Rung| {
        let model = rung.model.model.as_str();
        let on = provider(&rung.model.backend);
        LadderMember {
            model: model_ref(&rung.model),
            maker: on.and_then(|provider| provider.maker(model)),
            options: rung.options.clone(),
            identity_note: on.and_then(|provider| provider.identity_note(model)),
            benchmark: benchmark_text(&placer, &rung.model.backend, model),
            superseded_by: on.and_then(|provider| superseded_by(provider, model)),
            pools: models
                .pools
                .iter()
                .filter(|pool| {
                    matches!(&pool.kind, PoolKind::Set { members } if members.contains(&rung.model))
                })
                .map(|pool| pool.id.clone())
                .collect(),
        }
    };
    let bands = models
        .pools
        .iter()
        .filter(|pool| pool.kind == PoolKind::Band)
        .map(|pool| LadderBand {
            id: pool.id.clone(),
            name: pool.label().to_string(),
            description: pool.description.clone(),
            members: models
                .ladder
                .iter()
                .filter(|rung| rung.band.as_deref() == Some(pool.id.as_str()))
                .map(member)
                .collect(),
        })
        .collect();
    let pools = models
        .pools
        .iter()
        .filter_map(|pool| match &pool.kind {
            PoolKind::Set { members } => Some(LadderSet {
                id: pool.id.clone(),
                name: pool.label().to_string(),
                description: pool.description.clone(),
                members: members.iter().map(model_ref).collect(),
            }),
            PoolKind::Band => None,
        })
        .collect();
    let in_a_band = |key: &str, model: &str| {
        models.ladder.iter().any(|rung| {
            rung.band
                .as_deref()
                .is_some_and(|band| models.is_band(band))
                && rung.model.backend == key
                && rung.model.model.as_str() == model
        })
    };
    let mut unplaced: Vec<UnplacedModel> = Vec::new();
    for provider in catalog
        .providers
        .iter()
        .filter(|provider| provider.installed)
    {
        let key = provider.descriptor.key.as_ref();
        let Some(listed) = &provider.models else {
            continue;
        };
        for model in listed.models.iter().filter(|model| !model.hidden) {
            let served = provider.admit(&model.model, VerbKind::Session).is_ok();
            let entry = format!("{key}/{}", model.model);
            if served
                && !in_a_band(key, &model.model)
                && !unplaced.iter().any(|known| known.model == entry)
            {
                unplaced.push(UnplacedModel {
                    suggested_band: placer.suggest(key, &model.model),
                    identity_note: provider.identity_note(&model.model),
                    benchmark: benchmark_text(&placer, key, &model.model),
                    model: entry,
                });
            }
        }
    }
    let shipped = cairn_models::types::benchmarks::shipped();
    LadderView {
        bands,
        pools,
        default_models: models.default_models.clone(),
        conversion_notes: models.conversion_notes.clone(),
        unplaced,
        benchmark_attribution: shipped.attribution(),
        benchmark_note: (!placer.is_calibrated())
            .then(|| format!("No band suggestions yet: {CALIBRATE_BENCHMARKS}.")),
    }
}

/// The kinds of definition that name an allotment of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DefinitionKind {
    Agent,
    /// An agent node's override or a decision node's allotment.
    RecipeNode,
    Response,
}

/// A definition that names an allotment of its own, and what it names.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AllotmentReference {
    pub kind: DefinitionKind,
    /// How the definition is named where it is edited: an agent's or a
    /// response's name, a recipe node as `recipe › node`.
    pub name: String,
    /// The project whose config holds it; `None` for the workspace's.
    pub project_id: Option<String>,
    pub models: Vec<AllotmentEntry>,
}

/// What a `cairn.ask` completion runs on: a model at or below its caller's
/// band, at an effort no higher than the caller's own.
#[derive(Debug, Clone, PartialEq)]
pub struct SubModelChoice {
    /// `provider/model`, as the complete door takes it.
    pub model_ref: String,
    /// The completion's options; `reasoningEffort` when one applies.
    pub options: std::collections::HashMap<String, PresetOptionValue>,
    pub band: Option<String>,
}

/// The band and effort a caller runs at, as far as they are known.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct CallerLevel {
    pub band: Option<String>,
    pub effort: Option<String>,
}

impl CallerLevel {
    fn of(record: &SelectionRecord) -> Self {
        Self {
            band: record.band.clone(),
            effort: record.extras.reasoning_effort.clone(),
        }
    }
}

/// Reasoning efforts, lowest first. Providers spell the same scale.
const EFFORTS: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max"];

fn effort_rank(effort: &str) -> Option<usize> {
    EFFORTS
        .iter()
        .position(|known| known.eq_ignore_ascii_case(effort.trim()))
}

/// Whether `model` completes by starting a provider process per call.
fn completes_per_process(catalog: &Catalog, model: &crate::models::ModelSelection) -> bool {
    catalog
        .providers
        .iter()
        .find(|provider| provider.descriptor.key == model.backend.as_str())
        .and_then(|provider| {
            provider
                .admit(model.model.as_str(), VerbKind::Complete)
                .ok()
        })
        .is_some_and(|served| served.wire.spawns_process_per_call())
}

/// Why a sub-completion never starts a process per call: a cell fans out up
/// to eight at once, and each would be its own provider process.
const NO_PROCESS: &str =
    "completes only by starting a provider process per call, which a fan-out of asks cannot afford";
const SHARED: &str = "a model served over HTTP (an API key, OpenRouter, a custom or local endpoint) or the Codex app-server pool";

/// Choose what a sub-completion runs on without ever escalating past its
/// caller. `model` is a pool id, a catalog id or `provider/model`; none means
/// the ladder's lowest band. Offers that start a provider process per call
/// are never chosen. `select_pool` runs selection over an allotment for the
/// `complete` verb.
pub(crate) fn choose_sub_model(
    models: &ModelsConfig,
    catalog: &Catalog,
    caller: &CallerLevel,
    model: Option<&str>,
    effort: Option<&str>,
    select_pool: impl FnOnce(&[AllotmentEntry]) -> Result<SelectionRecord, String>,
) -> Result<SubModelChoice, String> {
    let bands = models.bands();
    let Some(lowest) = bands.last() else {
        return Err(
            "this workspace's ladder has no bands, so cairn.ask cannot place a model at or below its caller; add bands on the Models page"
                .to_string(),
        );
    };
    // Bands are highest first, so a smaller index is a higher band.
    let rank = |id: &str| bands.iter().position(|band| band.id == id);
    let (ceiling, ceiling_said) = match caller
        .band
        .as_deref()
        .and_then(|band| rank(band).map(|at| (band, at)))
    {
        Some((band, at)) => (at, format!("the caller's band, {band}")),
        None => (
            bands.len() - 1,
            format!(
                "{}, the lowest band, since the caller's band is unknown",
                lowest.id
            ),
        ),
    };
    let at_or_below = |band: &str, what: &str| match rank(band) {
        Some(at) if at < ceiling => Err(format!(
            "cairn.ask cannot use {what}: band {band} is above {ceiling_said}"
        )),
        _ => Ok(()),
    };
    // A pool's members that do not start a process per call, named one by
    // one so selection never reaches such an offer.
    let shared = |pool: &str| -> Result<Vec<AllotmentEntry>, String> {
        let placer = crate::execution::model_selection::BenchmarkPlacer::new(models, catalog);
        let expanded = models.expand(&[AllotmentEntry::Pool(pool.to_string())], &|model| {
            placer.suggested_band(model)
        })?;
        let (spawning, kept): (Vec<_>, Vec<_>) = expanded
            .candidates
            .iter()
            .map(|candidate| candidate.model.clone())
            .partition(|model| completes_per_process(catalog, model));
        if kept.is_empty() && !spawning.is_empty() {
            let names = spawning
                .iter()
                .map(model_ref)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(format!(
                "cairn.ask cannot use pool {pool}: {names} {NO_PROCESS}; add {SHARED} to {pool}"
            ));
        }
        Ok(match kept.is_empty() {
            true => vec![AllotmentEntry::Pool(pool.to_string())],
            false => kept.into_iter().map(AllotmentEntry::Model).collect(),
        })
    };
    let record = match model.map(str::trim).filter(|model| !model.is_empty()) {
        None => select_pool(&shared(&lowest.id)?)?,
        Some(pool) if !pool.contains('/') && models.pool(pool).is_some() => {
            if models.is_band(pool) {
                at_or_below(pool, pool)?;
            }
            select_pool(&shared(pool)?)?
        }
        Some(named) => {
            fn query<'a>(
                named: &'a str,
                provider: Option<&'a str>,
            ) -> cairn_models::interface::OfferQuery<'a> {
                cairn_models::interface::OfferQuery {
                    requested: Some(named),
                    provider,
                    ..cairn_models::interface::OfferQuery::new(VerbKind::Complete)
                }
            }
            let offer = catalog
                .offer_for(query(named, None))
                .map_err(|refusal| format!("cairn.ask cannot complete with {named}: {refusal}"))?;
            // A bare id that another provider serves without a process per
            // call is taken there.
            let offer = match offer.served.wire.spawns_process_per_call() {
                false => offer,
                true => (!named.contains('/'))
                    .then(|| {
                        catalog
                            .providers
                            .iter()
                            .filter(|provider| {
                                provider.installed
                                    && provider.descriptor.key.as_ref() != offer.provider
                            })
                            .find_map(|provider| {
                                catalog
                                    .offer_for(query(named, Some(provider.descriptor.key.as_ref())))
                                    .ok()
                                    .filter(|other| !other.served.wire.spawns_process_per_call())
                            })
                    })
                    .flatten()
                    .ok_or_else(|| {
                        format!(
                            "cairn.ask cannot complete with {named}: {}/{} {NO_PROCESS} ({}); name {SHARED}",
                            offer.provider, offer.model, offer.served.wire
                        )
                    })?,
            };
            let pin = crate::models::ModelSelection::new(
                offer.provider.clone(),
                crate::models::Model::new(&offer.model),
            );
            crate::execution::model_selection::pinned(models, catalog, &pin)
        }
    };
    let chosen = model_ref(&record.chosen);
    let Some(band) = record.band.clone() else {
        return Err(format!(
            "cairn.ask cannot use {chosen}: it is on no band of the ladder, so nothing shows it sits at or below {ceiling_said}; name a pool, or place the model on the ladder"
        ));
    };
    at_or_below(&band, &chosen)?;

    let caller_effort = caller.effort.as_deref().and_then(effort_rank);
    let effort = match effort.map(str::trim).filter(|effort| !effort.is_empty()) {
        Some(asked) => {
            let Some(at) = effort_rank(asked) else {
                return Err(format!(
                    "cairn.ask effort '{asked}' is not one of {}",
                    EFFORTS.join(", ")
                ));
            };
            if let Some(own) = caller_effort.filter(|own| at > *own) {
                return Err(format!(
                    "cairn.ask effort {asked} is above the caller's own effort, {}",
                    EFFORTS[own]
                ));
            }
            Some(EFFORTS[at].to_string())
        }
        None => match (record.extras.reasoning_effort.as_deref(), caller_effort) {
            (Some(own), Some(cap)) if effort_rank(own).is_some_and(|at| at > cap) => {
                Some(EFFORTS[cap].to_string())
            }
            (own, _) => own.map(str::to_string),
        },
    };
    let mut options = std::collections::HashMap::new();
    if let Some(effort) = effort {
        options.insert(
            "reasoningEffort".to_string(),
            PresetOptionValue::Str(effort),
        );
    }
    Ok(SubModelChoice {
        model_ref: chosen,
        options,
        band: Some(band),
    })
}

/// The verb a selection preview names: `session` unless asked otherwise.
pub fn preview_verb(raw: Option<&str>) -> Result<VerbKind, String> {
    match raw.unwrap_or("session") {
        "session" => Ok(VerbKind::Session),
        "complete" => Ok(VerbKind::Complete),
        "decide" => Ok(VerbKind::Decide),
        other => Err(format!(
            "verb '{other}' does not select from an allotment; use session, complete, or decide"
        )),
    }
}

impl Orchestrator {
    /// The pools and ladder a launch in `project_id` selects within: the
    /// workspace's `models`, with the project's overlay laid over it.
    ///
    /// A workspace or project whose tier grid has not been converted yet is
    /// converted here in memory, the same conversion the one-time migration
    /// writes, so a preview never reads an empty ladder.
    ///
    /// Every launch, held-launch probe and preview asks this, so the answer is
    /// kept per project config file until `settings.yaml`, the retired tier
    /// grid or that file changes. An in-tree project's file is its checkout's
    /// live `.cairn/config.yaml`; a Workspace project's is the published view of
    /// its current store commit, so each new commit is a new entry.
    pub fn effective_models(&self, project_id: Option<&str>) -> Result<ModelsConfig, String> {
        let project = project_id
            .map(|id| {
                crate::config::project_source_context::ProjectSourceContext::load_in_blocking(
                    &self.db.local,
                    &self.config_dir,
                    id,
                )
            })
            .transpose()?;
        let source = project.as_ref().map(|project| project.source());
        let project_config = source
            .as_ref()
            .map(cairn_config::project_settings::source_config_path);
        let mut files = vec![
            get_settings_path(&self.config_dir),
            self.config_dir.join(RETIRED_GRID_FILE),
            self.config_dir
                .join(cairn_config::settings::RETIRED_LEVELS_FILE),
        ];
        files.extend(project_config.clone());
        self.models_memo.get(project_config, &files, || {
            self.read_effective_models(source.as_ref())
        })
    }

    /// [`Self::effective_models`] read from the files themselves.
    fn read_effective_models(
        &self,
        project: Option<&ProjectConfigSource<'_>>,
    ) -> Result<ModelsConfig, String> {
        let settings = self.get_settings();
        // Until the one-time conversion has written `models` (it runs at
        // startup), the file's tier grid is converted here the same way.
        let workspace_file = || load_settings_file(&self.config_dir).unwrap_or_default();
        let mut models = match &settings.models {
            Some(models) => models.clone(),
            None => convert_settings_tiers(&workspace_file(), &settings.enabled_providers).models,
        };
        if let Some(project) = project {
            let file = load_project_settings_read_only(project);
            let overlay = match &file.models {
                Some(overlay) => Some(overlay.clone()),
                None => convert_project_tiers(
                    &file,
                    &cairn_config::settings::workspace_legacy_grid(&self.config_dir)?,
                    &settings.enabled_providers,
                )
                .map(|(overlay, _)| overlay),
            };
            if let Some(mut overlay) = overlay {
                // Levels a project wrote with no band table of its own were
                // written against the workspace's, as it stood then.
                overlay.resolve_retired_levels(
                    &models,
                    &cairn_config::settings::archived_band_mins(&self.config_dir),
                );
                models.overlay(&overlay);
            }
        }
        Ok(models)
    }

    /// The ladder view of the pools and ladder `project_id` selects within.
    pub fn models_ladder(&self, project_id: Option<&str>) -> Result<LadderView, String> {
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        let models = self.effective_models(project_id)?;
        Ok(ladder_view(&models, &catalog))
    }

    /// Every agent, recipe node and response, in the workspace and in every
    /// project, that names an allotment of its own. Renaming or deleting a
    /// pool, or removing a provider, reads it to say which definitions will
    /// refuse until they are edited; nothing here rewrites them. A file that
    /// does not parse names nothing it can be held to.
    pub fn allotment_references(&self) -> Result<Vec<AllotmentReference>, String> {
        use crate::config::{responses, ConfigResult};
        let mut references = Vec::new();
        for agent in self.list_agent_configs(None, None)? {
            if !agent.models.is_empty() {
                references.push(AllotmentReference {
                    kind: DefinitionKind::Agent,
                    name: agent.name,
                    project_id: agent.project_id,
                    models: agent.models,
                });
            }
        }
        for recipe in self.list_recipes(None, None)? {
            for node in &recipe.nodes {
                let models = node
                    .agent_config
                    .as_ref()
                    .and_then(|config| config.models.as_ref())
                    .or_else(|| {
                        node.decision_config
                            .as_ref()
                            .and_then(|config| config.models.as_ref())
                    });
                if let Some(models) = models.filter(|models| !models.is_empty()) {
                    references.push(AllotmentReference {
                        kind: DefinitionKind::RecipeNode,
                        name: format!("{} › {}", recipe.name, node.name),
                        project_id: recipe.project_id.clone(),
                        models: models.clone(),
                    });
                }
            }
        }
        // A project's listing also returns the workspace's responses, so
        // each scope keeps only its own files.
        let mut scopes = vec![(None, LibraryRoots::workspace(&self.config_dir))];
        for (project_id, roots) in self.all_project_library_roots()? {
            scopes.push((Some(project_id), roots));
        }
        for (project_id, roots) in scopes {
            for listed in responses::list_responses(&roots)? {
                let ConfigResult::Ok(file) = listed else {
                    continue;
                };
                if file.is_project_scoped() != project_id.is_some() {
                    continue;
                }
                if let Some(models) = file.definition.models.filter(|models| !models.is_empty()) {
                    references.push(AllotmentReference {
                        kind: DefinitionKind::Response,
                        name: file.definition.name,
                        project_id: project_id.clone(),
                        models,
                    });
                }
            }
        }
        Ok(references)
    }

    /// What `allotment` would select for `verb` now. Nothing is stored and no
    /// constraint applies: a preview asks about one node in isolation.
    ///
    /// With no allotment it previews what a node naming none runs on: for
    /// decide, the workspace's `decisionModel`, or the catalog's best decision
    /// offer when that is unset (what [`Orchestrator::decision_target`]
    /// leaves to the catalog); for any other verb, the workspace's default
    /// allotment.
    pub fn preview_selection(
        &self,
        project_id: Option<&str>,
        allotment: Option<&[String]>,
        verb: VerbKind,
    ) -> SelectionPreview {
        let (asked, allotment) = match allotment {
            Some(raw) => (
                PreviewedAllotment::Asked(raw.to_vec()),
                parse_allotment(raw),
            ),
            None if verb == VerbKind::Decide => match self
                .get_settings()
                .decision_model
                .map(|model| model.trim().to_string())
                .filter(|model| !model.is_empty())
            {
                Some(model) => {
                    let entry = AllotmentEntry::parse(&model).map(|entry| vec![entry]);
                    (PreviewedAllotment::DecisionModel(model), entry)
                }
                None => {
                    return SelectionPreview {
                        asked: PreviewedAllotment::BestDecisionOffer,
                        record: self.best_decision_offer_record(project_id),
                    }
                }
            },
            None => (
                PreviewedAllotment::WorkspaceDefault,
                self.effective_models(project_id)
                    .map(|models| models.default_models),
            ),
        };
        let record = allotment.and_then(|allotment| {
            self.select_models(
                project_id,
                &allotment,
                verb,
                &ResolvedConstraints::default(),
                SelectionSubject::default(),
            )
            .map_err(String::from)
        });
        SelectionPreview { asked, record }
    }

    /// The catalog's best decision offer, as the record a pin to it stores.
    fn best_decision_offer_record(
        &self,
        project_id: Option<&str>,
    ) -> Result<SelectionRecord, String> {
        use cairn_models::interface::OfferQuery;
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        let offer = catalog
            .offer_for(OfferQuery::new(VerbKind::Decide))
            .map_err(|refusal| refusal.to_string())?;
        let models = self.effective_models(project_id)?;
        let chosen = cairn_config::allotment::parse_model_ref(&format!(
            "{}/{}",
            offer.provider, offer.model
        ))?;
        let mut record = crate::execution::model_selection::pinned(&models, &catalog, &chosen);
        record.provenance = format!(
            "no `decisionModel` is set, so decide takes the catalog's best decision offer, {}",
            model_ref(&chosen)
        );
        Ok(record)
    }

    /// Choose the model `allotment` runs `verb` on in `project_id`, now.
    ///
    /// Reads the effective pools and ladder, the catalog for the project's
    /// scope, the credential store's accounts with the same recent-assignment
    /// evidence session routing spreads by, and usage windows the book holds
    /// for providers the credential store does not route (OpenCode Go). The
    /// record carries `subject`; storing it is the caller's.
    pub fn select_models(
        &self,
        project_id: Option<&str>,
        allotment: &[AllotmentEntry],
        verb: VerbKind,
        constraints: &ResolvedConstraints,
        subject: SelectionSubject,
    ) -> Result<SelectionRecord, SelectionRefusal> {
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        let models = self.effective_models(project_id)?;
        let requirements = WorkspaceLaunchRequirements {
            retention: crate::backends::retention::WorkspaceRetention {
                orch: self,
                policy: crate::backends::retention::RetentionPolicy::load(self),
                project_id,
            },
            managed: &self.models_runtime().managed,
        };
        let mut record = self.with_supply(project_id, |supply| {
            let ctx = SelectionContext {
                models: &models,
                catalog: &catalog,
                requirements: &requirements,
                supply,
            };
            select(&ctx, allotment, verb, constraints, &TopOfAllotment)
        })?;
        record.subject = subject;
        Ok(record)
    }

    /// Run `f` over what supply reads in `project_id` now: the credential
    /// store's accounts with the same recent-assignment evidence session
    /// routing spreads by, and usage windows the book holds for providers the
    /// credential store does not route (OpenCode Go).
    fn with_supply<T>(&self, project_id: Option<&str>, f: impl FnOnce(SupplyInputs<'_>) -> T) -> T {
        let store = self.get_credential_store();
        let assignments = run_db_blocking({
            let db = self.db.local.clone();
            move || async move { crate::sessions::queries::account_assignments(&db).await }
        })
        .unwrap_or_default();
        let book = self.provider_usage_snapshots.all();
        let provider_windows = |key: &str| -> Option<(Vec<ProviderUsageWindow>, i64)> {
            if RoutedProvider::for_backend(key).is_some() {
                return None;
            }
            book.values()
                .filter(|snapshot| {
                    snapshot.backend == key
                        && snapshot.error.is_none()
                        && !snapshot.windows.is_empty()
                })
                .max_by_key(|snapshot| snapshot.captured_at)
                .map(|snapshot| (snapshot.windows.clone(), snapshot.captured_at))
        };
        f(SupplyInputs {
            store: store.as_ref(),
            project_id,
            assignments: &assignments,
            provider_windows: &provider_windows,
            now: chrono::Utc::now().timestamp(),
        })
    }

    /// The session model a job outside any recipe node runs on: a call, a
    /// child task, or a spawn checking its task can launch. It selects within
    /// its own allotment, else its agent's, else the workspace default.
    pub(crate) fn select_for_agent(
        &self,
        project_id: &str,
        own: Option<&[AllotmentEntry]>,
        agent: &[AllotmentEntry],
        subject: SelectionSubject,
    ) -> Result<SelectionRecord, String> {
        let defaults = self.effective_models(Some(project_id))?.default_models;
        let allotment =
            crate::execution::model_selection::effective_allotment(own, agent, &defaults);
        self.select_models(
            Some(project_id),
            &allotment,
            VerbKind::Session,
            &ResolvedConstraints::default(),
            subject,
        )
        .map_err(String::from)
    }

    /// The record a job pinned to `pin` stores in place of a selection.
    ///
    /// A pin is never replaced, but it is asked the same supply question a
    /// selection asks of its candidates: a pin whose every account is out of
    /// usage, blocked or out of credits is refused with
    /// [`SelectionRefusal::NoSupply`], so its launch holds instead of dying at
    /// session routing. Anything else about the pin (a provider not installed,
    /// no credential at all) is the launch's own error to report.
    pub(crate) fn pinned_selection(
        &self,
        project_id: Option<&str>,
        pin: &crate::models::ModelSelection,
        subject: SelectionSubject,
    ) -> Result<SelectionRecord, SelectionRefusal> {
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        let models = self.effective_models(project_id)?;
        let reference = cairn_config::allotment::model_ref(pin);
        if let Some(provider) = catalog
            .providers
            .iter()
            .find(|provider| provider.installed && provider.descriptor.key == pin.backend.as_str())
        {
            let shortfall = self.with_supply(project_id, |supply| {
                cairn_models::supply::supply_for(provider, pin.model.as_str(), &supply).err()
            });
            if let Some(why) = shortfall.filter(|why| why.supply) {
                return Err(SelectionRefusal::NoSupply(
                    cairn_models::supply::CapacityRefusal::of(
                        &reference,
                        format!("pinned {reference} cannot run now: {why}"),
                        &why,
                    ),
                ));
            }
        }
        let mut record = crate::execution::model_selection::pinned(&models, &catalog, pin);
        record.subject = subject;
        Ok(record)
    }

    /// The selection a recipe node's live attempt ran on, for a constraint
    /// that names it. `None` while that node has no stored selection.
    pub(crate) fn node_selection(
        &self,
        execution_id: &str,
        recipe_node_id: &str,
    ) -> Result<Option<SelectionRecord>, String> {
        let dbs = self.db.clone();
        let execution_id = execution_id.to_string();
        let recipe_node_id = recipe_node_id.to_string();
        let stored = run_db_blocking(move || async move {
            let db = cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
                .await
                .map_err(|error| error.to_string())?;
            db.read(move |conn| {
                Box::pin(async move {
                    cairn_db::db_records::load_node_selection_conn(
                        conn,
                        &execution_id,
                        &recipe_node_id,
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })?;
        stored
            .map(|json| {
                serde_json::from_str(&json)
                    .map_err(|error| format!("a stored selection does not parse: {error}"))
            })
            .transpose()
    }

    /// The selection stored on `job_id` when it launched, if it has one.
    pub(crate) fn job_selection(&self, job_id: &str) -> Result<Option<SelectionRecord>, String> {
        let dbs = self.db.clone();
        let job_id = job_id.to_string();
        let stored = run_db_blocking(move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    cairn_db::db_records::load_job_selection_conn(conn, &job_id).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })?;
        stored
            .map(|json| {
                serde_json::from_str(&json)
                    .map_err(|error| format!("a stored selection does not parse: {error}"))
            })
            .transpose()
    }

    /// What a `cairn.ask` from `job_id` completes with: `model` and `effort`
    /// as asked, never above the band and effort the job itself runs at
    /// ([`choose_sub_model`]).
    pub fn select_sub_model(
        &self,
        project_id: &str,
        job_id: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        let catalog = self
            .catalog(&ModelScope {
                project_id: Some(project_id.to_string()),
            })
            .map_err(|error| format!("the model catalog is unavailable: {error}"))?;
        let models = self.effective_models(Some(project_id))?;
        let caller = match self.job_selection(job_id)? {
            Some(record) => CallerLevel::of(&record),
            None => match self.job_pin(job_id)? {
                Some(pin) => CallerLevel::of(&crate::execution::model_selection::pinned(
                    &models, &catalog, &pin,
                )),
                None => CallerLevel::default(),
            },
        };
        choose_sub_model(&models, &catalog, &caller, model, effort, |allotment| {
            self.select_models(
                Some(project_id),
                allotment,
                VerbKind::Complete,
                &ResolvedConstraints::default(),
                SelectionSubject::default(),
            )
            .map_err(String::from)
        })
    }

    /// The model a job with no stored selection runs on: its own model on
    /// its current session's provider.
    fn job_pin(&self, job_id: &str) -> Result<Option<crate::models::ModelSelection>, String> {
        let dbs = self.db.clone();
        let job_id = job_id.to_string();
        let row = run_db_blocking(move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt(
                "SELECT s.backend, j.model FROM jobs j
                   LEFT JOIN sessions s ON s.id = j.current_session_id
                  WHERE j.id = ?1",
                (job_id.clone(),),
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.opt_text(0)?, row.opt_text(1)?))
                },
            )
            .await
            .map_err(|error| error.to_string())
        })?;
        Ok(match row {
            Some((Some(backend), Some(model))) if !backend.is_empty() && !model.is_empty() => Some(
                crate::models::ModelSelection::new(backend, crate::models::Model::new(&model)),
            ),
            _ => None,
        })
    }

    /// Store `record` as why `job_id` runs on the model it does.
    pub(crate) fn store_job_selection(
        &self,
        job_id: &str,
        record: &SelectionRecord,
    ) -> Result<(), String> {
        let json = serde_json::to_string(record)
            .map_err(|error| format!("a selection does not serialize: {error}"))?;
        let dbs = self.db.clone();
        let job_id = job_id.to_string();
        run_db_blocking(move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.write(move |conn| {
                let (job_id, json) = (job_id.clone(), json.clone());
                Box::pin(async move {
                    cairn_db::db_records::set_job_selection_conn(conn, &job_id, Some(&json)).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
    }
}

/// What a launch in this workspace requires before a candidate is ranked:
/// the retention policy, and a CLI on disk for a provider whose wire runs one.
struct WorkspaceLaunchRequirements<'a> {
    retention: crate::backends::retention::WorkspaceRetention<'a>,
    managed: &'a cairn_models::managed::ManagedTools,
}

impl crate::execution::model_selection::LaunchRequirements for WorkspaceLaunchRequirements<'_> {
    fn rules_out(
        &self,
        provider: &str,
        model: &str,
    ) -> Option<crate::execution::model_selection::RuledOut> {
        self.retention.rules_out(provider, model)
    }

    /// A managed CLI counts as ready once any release of it can launch, an
    /// older one behind the pin included: the follow loop swaps it later, and
    /// until then sessions run on what is there. Nothing here installs.
    fn unready(&self, provider: &str, wire: cairn_models::types::catalog::Wire) -> Option<String> {
        unready_cli(self.managed, provider, wire)
    }
}

/// Why `provider` cannot carry `wire` on this host: its managed CLI has no
/// release that can launch. `None` for a wire no CLI carries.
pub(crate) fn unready_cli(
    managed: &cairn_models::managed::ManagedTools,
    provider: &str,
    wire: cairn_models::types::catalog::Wire,
) -> Option<String> {
    use cairn_models::types::catalog::Wire;
    if !matches!(
        wire,
        Wire::ClaudeStreamJson | Wire::CodexAppServer | Wire::AgyAcp
    ) {
        return None;
    }
    let tool = super::models::managed_cli_backend(provider)?.tool(managed);
    tool.installed()
        .is_none()
        .then(|| format!("{} is not installed", tool.spec().display_name))
}

#[cfg(test)]
mod sub_model_tests {
    use super::*;
    use crate::execution::model_selection::testing::{catalog, models, NOW};
    use crate::execution::model_selection::NoLaunchRequirements;

    fn choose(
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        choose_in(catalog(), caller, model, effort)
    }

    /// [`choose`] where Claude completes through its CLI, as a subscription
    /// install does.
    fn choose_with_claude_cli(
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        let mut catalog = catalog();
        for provider in &mut catalog.providers {
            if provider.descriptor.key == "claude" {
                provider.serves = ServedVerb::conversation(Wire::ClaudeStreamJson);
            }
        }
        choose_in(catalog, caller, model, None)
    }

    fn choose_in(
        catalog: Catalog,
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        let models = models();
        let caller = CallerLevel {
            band: caller.0.map(str::to_string),
            effort: caller.1.map(str::to_string),
        };
        choose_sub_model(&models, &catalog, &caller, model, effort, |allotment| {
            let ctx = SelectionContext {
                models: &models,
                catalog: &catalog,
                requirements: &NoLaunchRequirements,
                supply: SupplyInputs {
                    store: None,
                    project_id: None,
                    assignments: &[],
                    provider_windows: &|_| None,
                    now: NOW,
                },
            };
            select(
                &ctx,
                allotment,
                VerbKind::Complete,
                &ResolvedConstraints::default(),
                &TopOfAllotment,
            )
            .map_err(String::from)
        })
    }

    #[test]
    fn the_default_is_the_lowest_band_and_never_escalates() {
        let choice = choose((Some("lg"), None), None, None).unwrap();
        assert_eq!(choice.band.as_deref(), Some("sm"));
        assert_eq!(choice.model_ref, "claude/haiku");
        // An unknown caller band still gets the lowest band, and nothing above.
        assert!(choose((None, None), None, None).is_ok());
        let refused = choose((None, None), Some("md"), None).unwrap_err();
        assert!(refused.contains("the lowest band"), "{refused}");
    }

    #[test]
    fn a_band_or_model_above_the_caller_is_refused_naming_both_bands() {
        assert_eq!(
            choose((Some("lg"), None), Some("md"), None)
                .unwrap()
                .band
                .as_deref(),
            Some("md")
        );
        let refused = choose((Some("sm"), None), Some("md"), None).unwrap_err();
        assert!(
            refused.contains("band md") && refused.contains("band, sm"),
            "{refused}"
        );
        let refused = choose((Some("md"), None), Some("claude/opus"), None).unwrap_err();
        assert!(
            refused.contains("band lg") && refused.contains("band, md"),
            "{refused}"
        );
        let refused = choose((Some("lg"), None), Some("codex/gpt-5.6-terra"), None).unwrap_err();
        assert!(refused.contains("on no band"), "{refused}");
    }

    /// An offer that starts a process per call never answers an ask: a pool
    /// falls to its other members, and a pool or model with none is refused
    /// naming the wire.
    #[test]
    fn offers_that_start_a_process_per_call_are_never_chosen() {
        let choice = choose_with_claude_cli((Some("lg"), None), Some("md")).unwrap();
        assert_eq!(choice.model_ref, "opencode-go/glm-5.3");
        let refused = choose_with_claude_cli((Some("lg"), None), None).unwrap_err();
        assert!(
            refused.contains("pool sm: claude/haiku completes only by starting a provider process"),
            "{refused}"
        );
        let refused =
            choose_with_claude_cli((Some("lg"), None), Some("claude/sonnet")).unwrap_err();
        assert!(refused.contains("claude-stream-json"), "{refused}");
    }

    #[test]
    fn effort_is_capped_at_the_callers_own() {
        let refused = choose((Some("lg"), Some("medium")), None, Some("high")).unwrap_err();
        assert!(
            refused.contains("above the caller's own effort, medium"),
            "{refused}"
        );
        let choice = choose((Some("lg"), Some("medium")), None, Some("low")).unwrap();
        assert_eq!(
            choice.options.get("reasoningEffort"),
            Some(&PresetOptionValue::Str("low".into()))
        );
        // An unknown caller effort passes the request through.
        assert!(choose((Some("lg"), None), None, Some("max")).is_ok());
        assert!(choose((Some("lg"), None), None, Some("turbo")).is_err());
    }
}
