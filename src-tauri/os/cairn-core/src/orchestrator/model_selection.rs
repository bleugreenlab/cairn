use cairn_config::library::LibraryRoots;
use std::collections::BTreeMap;

use cairn_config::allotment::{
    model_ref, parse_allotment, AllotmentEntry, ModelsConfig, PoolKind, Rung,
};
use cairn_config::project_settings::{convert_project_tiers, ProjectSettingsFile};
use cairn_config::settings::{
    convert_settings_tiers, get_settings_path, load_settings_file, RETIRED_GRID_FILE,
};
use cairn_db::storage::{
    run_db_blocking, waiting_supply_jobs, DbError, LocalDb, RowExt, WaitingSupplyJob,
};
use cairn_models::interface::{Catalog, CatalogProvider, ModelScope, Models};
use cairn_models::supply::{BandCandidate, CommittedAssignment, SupplyInputs, WaitingDemand};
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviewedAllotment {
    Asked(Vec<String>),
    WorkspaceDefault,
    DecisionModel(String),
    BestDecisionOffer,
}

#[derive(Debug, Clone)]
pub struct SelectionPreview {
    pub asked: PreviewedAllotment,
    pub record: Result<SelectionRecord, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderView {
    pub bands: Vec<LadderBand>,
    pub pools: Vec<LadderSet>,
    pub default_models: Vec<AllotmentEntry>,
    pub conversion_notes: Vec<String>,
    pub unplaced: Vec<UnplacedModel>,
    pub benchmark_attribution: Vec<String>,
    pub benchmark_note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderBand {
    pub id: String,
    pub name: String,
    pub description: String,
    pub members: Vec<LadderMember>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderSet {
    pub id: String,
    pub name: String,
    pub description: String,
    pub members: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LadderMember {
    pub model: String,
    pub maker: Option<String>,
    pub options: BTreeMap<String, PresetOptionValue>,
    pub identity_note: Option<String>,
    pub benchmark: Option<String>,
    pub superseded_by: Option<String>,
    pub pools: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnplacedModel {
    pub model: String,
    pub suggested_band: Option<String>,
    pub identity_note: Option<String>,
    pub benchmark: Option<String>,
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DefinitionKind {
    Agent,
    Response,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AllotmentReference {
    pub kind: DefinitionKind,
    pub name: String,
    pub project_id: Option<String>,
    pub models: Vec<AllotmentEntry>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubModelChoice {
    pub model_ref: String,
    pub options: std::collections::HashMap<String, PresetOptionValue>,
    pub band: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
#[doc(hidden)]
pub struct CallerLevel {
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

const EFFORTS: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max"];

fn effort_rank(effort: &str) -> Option<usize> {
    EFFORTS
        .iter()
        .position(|known| known.eq_ignore_ascii_case(effort.trim()))
}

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

const NO_PROCESS: &str =
    "completes only by starting a provider process per call, which a fan-out of asks cannot afford";
const SHARED: &str = "a model served over HTTP (an API key, OpenRouter, a custom or local endpoint) or the Codex app-server pool";

#[doc(hidden)]
pub fn choose_sub_model(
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
    pub fn effective_models(&self, project_id: Option<&str>) -> Result<ModelsConfig, String> {
        let project = project_id
            .map(|id| {
                cairn_core_base::project_source_context::ProjectSourceContext::load_in_blocking(
                    &self.db.local,
                    &self.config_dir,
                    id,
                )
            })
            .transpose()?;
        let live = match project
            .as_ref()
            .map(|project| project.live_config(&self.config_dir))
            .transpose()
        {
            Ok(live) => live,
            Err(error) => {
                log::warn!("Ignoring unavailable project model defaults: {error}");
                return self.read_effective_models(None);
            }
        };
        let read = || {
            let settings = match live
                .as_ref()
                .map(|config| config.settings_in_force())
                .transpose()
            {
                Ok(settings) => settings,
                Err(error) => {
                    log::warn!("Ignoring invalid project model defaults: {error}");
                    None
                }
            };
            self.read_effective_models(settings.as_ref())
        };
        if live
            .as_ref()
            .is_some_and(|config| config.origin_branch().is_some())
        {
            return read();
        }
        let project_config = project
            .as_ref()
            .map(|project| cairn_config::project_settings::source_config_path(&project.source()));
        let mut files = vec![
            get_settings_path(&self.config_dir),
            self.config_dir.join(RETIRED_GRID_FILE),
            self.config_dir
                .join(cairn_config::settings::RETIRED_LEVELS_FILE),
        ];
        files.extend(project_config.clone());
        self.models_memo.get(project_config, &files, read)
    }

    fn read_effective_models(
        &self,
        project: Option<&ProjectSettingsFile>,
    ) -> Result<ModelsConfig, String> {
        let settings = self.get_settings();
        let workspace_file = || load_settings_file(&self.config_dir).unwrap_or_default();
        let mut models = match &settings.models {
            Some(models) => models.clone(),
            None => convert_settings_tiers(&workspace_file(), &settings.enabled_providers).models,
        };
        if let Some(file) = project {
            let overlay = match &file.models {
                Some(overlay) => Some(overlay.clone()),
                None => convert_project_tiers(
                    file,
                    &cairn_config::settings::workspace_legacy_grid(&self.config_dir)?,
                    &settings.enabled_providers,
                )
                .map(|(overlay, _)| overlay),
            };
            if let Some(mut overlay) = overlay {
                overlay.resolve_retired_levels(
                    &models,
                    &cairn_config::settings::archived_band_mins(&self.config_dir),
                );
                models.overlay(&overlay);
            }
        }
        Ok(models)
    }

    pub fn models_ladder(&self, project_id: Option<&str>) -> Result<LadderView, String> {
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        let models = self.effective_models(project_id)?;
        Ok(ladder_view(&models, &catalog))
    }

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

    pub fn select_models(
        &self,
        project_id: Option<&str>,
        allotment: &[AllotmentEntry],
        verb: VerbKind,
        constraints: &ResolvedConstraints,
        subject: SelectionSubject,
    ) -> Result<SelectionRecord, SelectionRefusal> {
        let role = subject
            .job_id
            .as_deref()
            .and_then(|id| self.supply_role(id));
        self.select_models_for_role(
            project_id,
            allotment,
            verb,
            constraints,
            subject,
            role.as_deref(),
        )
    }

    fn supply_role(&self, job_id: &str) -> Option<String> {
        let orch = self.clone();
        let job_id = job_id.to_owned();
        run_db_blocking(move || async move {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt(
                "SELECT agent_config_id FROM jobs WHERE id=?1",
                (job_id,),
                |row| row.opt_text(0),
            )
            .await
            .map(Option::flatten)
            .map_err(|error| error.to_string())
        })
        .ok()
        .flatten()
    }

    fn select_models_for_role(
        &self,
        project_id: Option<&str>,
        allotment: &[AllotmentEntry],
        verb: VerbKind,
        constraints: &ResolvedConstraints,
        subject: SelectionSubject,
        role: Option<&str>,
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
        let mut record = self
            .with_supply(
                project_id,
                role,
                subject.job_id.as_deref(),
                chrono::Utc::now().timestamp(),
                |supply| {
                    let ctx = SelectionContext {
                        models: &models,
                        catalog: &catalog,
                        requirements: &requirements,
                        supply,
                    };
                    select(&ctx, allotment, verb, constraints, &TopOfAllotment)
                },
            )
            .map_err(|reason| {
                log::warn!("model selection waits: provider accounts cannot be read: {reason}");
                SelectionRefusal::NoSupply(cairn_attention::wakes::provider_limits::sign_in_wait(
                    crate::backends::CLAUDE_FAMILY_BACKEND,
                    None,
                ))
            })??;
        record.subject = subject;
        Ok(record)
    }

    pub(crate) fn with_supply<T>(
        &self,
        project_id: Option<&str>,
        role: Option<&str>,
        job_id: Option<&str>,
        now: i64,
        f: impl FnOnce(SupplyInputs<'_>) -> T,
    ) -> Result<T, String> {
        let store = self.provider_metadata()?;
        Ok(self.with_supply_metadata(store.as_ref(), project_id, role, job_id, now, f))
    }

    pub(crate) fn with_supply_metadata<T>(
        &self,
        store: Option<&crate::credentials::ProviderMetadata>,
        project_id: Option<&str>,
        role: Option<&str>,
        job_id: Option<&str>,
        now: i64,
        f: impl FnOnce(SupplyInputs<'_>) -> T,
    ) -> T {
        let orch = self.clone();
        let exclude = job_id.map(str::to_owned);
        let (model, committed, queued) = run_db_blocking(move || async move {
            let model = orch.supply_model().await.ok();
            let committed = committed_assignments(&orch.db.local, now, exclude.as_deref()).await;
            let queued = waiting_supply_jobs(&orch.db.local, exclude.as_deref()).await;
            Ok((model, committed, queued))
        })
        .unwrap_or_else(|error| {
            (
                None,
                Err(DbError::internal(error)),
                Err(DbError::internal("admission snapshot unavailable")),
            )
        });
        let assignments_incomplete = committed.is_err();
        let committed = committed.unwrap_or_default();
        let mut waiting_incomplete = false;
        let mut catalogs = BTreeMap::new();
        let mut configs = BTreeMap::new();
        let rows = queued.as_deref().unwrap_or_default();
        let waiting_plans: Vec<_> = rows
            .iter()
            .filter_map(|job| {
                let project = Some(job.project_id.as_str());
                let catalog = catalogs
                    .entry(&job.project_id)
                    .or_insert_with(|| {
                        self.catalog(&ModelScope {
                            project_id: project.map(str::to_owned),
                        })
                        .ok()
                    })
                    .as_ref();
                let models = configs
                    .entry(&job.project_id)
                    .or_insert_with(|| self.effective_models(project).ok())
                    .as_ref();
                let plan = catalog
                    .zip(models)
                    .and_then(|(catalog, models)| self.waiting_bands(job, models, catalog));
                waiting_incomplete |= plan.is_none();
                plan.map(|band| (job, band))
            })
            .collect();
        let waiting_bands: Vec<_> = waiting_plans
            .iter()
            .map(|(job, bands)| {
                let catalog = catalogs[&job.project_id]
                    .as_ref()
                    .expect("resolved waiting catalog");
                bands
                    .iter()
                    .map(|band| {
                        band.iter()
                            .filter_map(|selection| band_candidate(catalog, selection))
                            .collect()
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let waiting: Vec<_> = waiting_plans
            .iter()
            .zip(&waiting_bands)
            .map(|((job, _), bands)| WaitingDemand {
                project_id: Some(&job.project_id),
                role: job.agent_config_id.as_deref(),
                pinned_account_id: job.pinned_account_id.as_deref(),
                bands,
            })
            .collect();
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
            store,
            project_id,
            model: model.as_deref(),
            role,
            committed: &committed,
            waiting: queued.is_ok().then_some(waiting.as_slice()),
            waiting_incomplete,
            assignments_incomplete,
            provider_windows: &provider_windows,
            subscription_rates: &|model| {
                cairn_analytics::drain_inputs::list_price(model).map(|price| price.rates)
            },
            now,
        })
    }

    fn waiting_bands(
        &self,
        job: &WaitingSupplyJob,
        models: &ModelsConfig,
        catalog: &Catalog,
    ) -> Option<Vec<Vec<crate::models::ModelSelection>>> {
        if let Some(record) = job
            .selection
            .as_deref()
            .and_then(|json| serde_json::from_str::<SelectionRecord>(json).ok())
        {
            let chosen = model_ref(&record.chosen);
            let mut band = vec![record.chosen];
            if job.pinned_account_id.is_none() {
                band.extend(
                    record
                        .candidates
                        .iter()
                        .filter(|candidate| {
                            candidate.model != chosen
                                && candidate.ranked_cost().is_some()
                                && candidate.band == record.band
                        })
                        .filter_map(|candidate| {
                            cairn_config::allotment::parse_model_ref(&candidate.model).ok()
                        }),
                );
            }
            return Some(vec![band]);
        }
        if let Some(model) = job.model.as_deref() {
            return crate::execution::jobs::node_selection::pinned(Some(model), None)
                .map(|model| vec![vec![model]]);
        }
        let roots = self.library_roots(Some(&job.project_id)).ok()?;
        let agent =
            crate::config::agents::get_agent(&roots, job.agent_config_id.as_deref()?).ok()??;
        let allotment = crate::execution::model_selection::effective_allotment(
            None,
            &agent.models,
            &models.default_models,
        );
        let placer = BenchmarkPlacer::new(models, catalog);
        let mut expanded = models
            .expand(&allotment, &|model| placer.suggested_band(model))
            .ok()?;
        expanded
            .candidates
            .retain(|candidate| band_candidate(catalog, &candidate.model).is_some());
        expanded.bands.retain(|band| {
            expanded
                .candidates
                .iter()
                .any(|candidate| candidate.band.as_deref() == Some(band.id.as_str()))
        });
        let band_ids: Vec<_> = if expanded.bands.is_empty() {
            vec![None]
        } else {
            expanded
                .bands
                .iter()
                .map(|band| Some(band.id.as_str()))
                .collect()
        };
        let bands: Vec<Vec<_>> = band_ids
            .into_iter()
            .map(|id| {
                expanded
                    .in_band(id)
                    .iter()
                    .map(|candidate| candidate.model.clone())
                    .collect()
            })
            .filter(|band: &Vec<_>| !band.is_empty())
            .collect();
        (!bands.is_empty()).then_some(bands)
    }

    #[doc(hidden)]
    pub fn select_for_agent(
        &self,
        project_id: &str,
        own: Option<&[AllotmentEntry]>,
        agent: &[AllotmentEntry],
        role: &str,
        subject: SelectionSubject,
    ) -> Result<SelectionRecord, String> {
        let defaults = self.effective_models(Some(project_id))?.default_models;
        let allotment =
            crate::execution::model_selection::effective_allotment(own, agent, &defaults);
        self.select_models_for_role(
            Some(project_id),
            &allotment,
            VerbKind::Session,
            &ResolvedConstraints::default(),
            subject,
            Some(role),
        )
        .map_err(String::from)
    }

    pub(crate) fn pinned_integration_block(
        &self,
        project_id: Option<&str>,
        pin: &crate::models::ModelSelection,
    ) -> Result<Option<cairn_models::types::supply::CapacityRefusal>, String> {
        if super::models::managed_cli_backend(pin.backend.as_str()).is_none() {
            return Ok(None);
        }
        let catalog = self.catalog(&ModelScope {
            project_id: project_id.map(str::to_string),
        })?;
        Ok(self.catalog_integration_block(&catalog, pin))
    }

    fn catalog_integration_block(
        &self,
        catalog: &Catalog,
        pin: &crate::models::ModelSelection,
    ) -> Option<cairn_models::types::supply::CapacityRefusal> {
        let provider = catalog.providers.iter().find(|provider| {
            provider.installed && provider.descriptor.key == pin.backend.as_str()
        })?;
        let served = provider.admit(pin.model.as_str(), VerbKind::Session).ok()?;
        integration_blocked_cli(&self.models_runtime().managed, pin, served.wire)
    }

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
        if let Some(block) = self.catalog_integration_block(&catalog, pin) {
            return Err(SelectionRefusal::NoSupply(block));
        }
        let reference = cairn_config::allotment::model_ref(pin);
        if let Some(provider) = catalog
            .providers
            .iter()
            .find(|provider| provider.installed && provider.descriptor.key == pin.backend.as_str())
        {
            let role = subject
                .job_id
                .as_deref()
                .and_then(|id| self.supply_role(id));
            let shortfall = self
                .with_supply(
                    project_id,
                    role.as_deref(),
                    subject.job_id.as_deref(),
                    chrono::Utc::now().timestamp(),
                    |supply| {
                        cairn_models::supply::rank_band(
                            &[BandCandidate {
                                provider,
                                model: pin.model.as_str(),
                                provider_order: 0,
                            }],
                            &supply,
                        )
                        .into_iter()
                        .next()
                        .and_then(|ranked| ranked.supply.err())
                    },
                )
                .map_err(|reason| {
                    log::warn!(
                        "pinned selection waits: provider accounts cannot be read: {reason}"
                    );
                    SelectionRefusal::NoSupply(
                        cairn_attention::wakes::provider_limits::sign_in_wait(
                            pin.backend.as_str(),
                            Some(pin.model.as_str()),
                        ),
                    )
                })?;
            if let Some(why) = shortfall.filter(|why| why.supply) {
                return Err(SelectionRefusal::NoSupply(
                    cairn_models::types::supply::CapacityRefusal::of(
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

    #[doc(hidden)]
    pub fn node_selection(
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

    #[doc(hidden)]
    pub fn job_selection(&self, job_id: &str) -> Result<Option<SelectionRecord>, String> {
        let orch = self.clone();
        let job_id = job_id.to_string();
        run_db_blocking(move || async move { orch.load_job_selection(&job_id).await })
    }

    pub(crate) async fn load_job_selection(
        &self,
        job_id: &str,
    ) -> Result<Option<SelectionRecord>, String> {
        let db = cairn_core_base::routing::owning_db_for_job(&self.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        let job_id = job_id.to_string();
        db.read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(
                async move { cairn_db::db_records::load_job_selection_conn(conn, &job_id).await },
            )
        })
        .await
        .map_err(|error| error.to_string())?
        .map(|json| {
            serde_json::from_str(&json)
                .map_err(|error| format!("a stored selection does not parse: {error}"))
        })
        .transpose()
    }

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

    #[doc(hidden)]
    pub fn store_job_selection(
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

fn band_candidate<'a>(
    catalog: &'a Catalog,
    selection: &'a crate::models::ModelSelection,
) -> Option<BandCandidate<'a>> {
    let (provider_order, provider) =
        catalog.providers.iter().enumerate().find(|(_, provider)| {
            provider.installed && provider.descriptor.key == selection.backend.as_str()
        })?;
    let model = selection.model.as_str();
    provider.admit(model, VerbKind::Session).ok()?;
    Some(BandCandidate {
        provider,
        model,
        provider_order,
    })
}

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

    fn integration_blocked(
        &self,
        model: &crate::models::ModelSelection,
        wire: cairn_models::types::catalog::Wire,
    ) -> Option<cairn_models::types::supply::CapacityRefusal> {
        integration_blocked_cli(self.managed, model, wire)
    }

    fn unready(&self, provider: &str, wire: cairn_models::types::catalog::Wire) -> Option<String> {
        unready_cli(self.managed, provider, wire)
    }
}

#[doc(hidden)]
pub fn unready_cli(
    managed: &cairn_models::managed::ManagedTools,
    provider: &str,
    wire: cairn_models::types::catalog::Wire,
) -> Option<String> {
    let tool = managed_selection_tool(managed, provider, wire)?;
    tool.installed()
        .is_none()
        .then(|| format!("{} is not installed", tool.spec().display_name))
}

fn integration_blocked_cli(
    managed: &cairn_models::managed::ManagedTools,
    model: &crate::models::ModelSelection,
    wire: cairn_models::types::catalog::Wire,
) -> Option<cairn_models::types::supply::CapacityRefusal> {
    let reason = managed_selection_tool(managed, model.backend.as_str(), wire)?
        .integration_update_reason()?;
    Some(cairn_models::types::supply::CapacityRefusal {
        subject: cairn_attention::wakes::provider_limits::integration_update_subject(&model_ref(
            model,
        )),
        reason,
        retry_at: None,
        retry_account: None,
    })
}

fn managed_selection_tool<'a>(
    managed: &'a cairn_models::managed::ManagedTools,
    provider: &str,
    wire: cairn_models::types::catalog::Wire,
) -> Option<&'a cairn_models::managed::ManagedTool> {
    use cairn_models::types::catalog::Wire;
    if !matches!(
        wire,
        Wire::ClaudeStreamJson | Wire::CodexAppServer | Wire::AgyAcp
    ) {
        return None;
    }
    Some(super::models::managed_cli_backend(provider)?.tool(managed))
}

async fn committed_assignments(
    db: &LocalDb,
    now: i64,
    exclude_job: Option<&str>,
) -> Result<Vec<CommittedAssignment>, DbError> {
    db.query_all(
        "SELECT s.account_id, MIN(r.started_at) AS assigned_at, j.model, j.agent_config_id
         FROM sessions s
         JOIN jobs j ON j.id=s.job_id
         JOIN runs r ON r.session_id=s.id AND r.started_at IS NOT NULL
         WHERE s.account_id IS NOT NULL AND (?3 IS NULL OR s.job_id<>?3)
         GROUP BY s.id
         HAVING MIN(r.started_at) BETWEEN ?1 AND ?2
         ORDER BY assigned_at,s.id",
        (now - 31 * 86400, now, exclude_job.map(str::to_owned)),
        |row| {
            Ok(CommittedAssignment {
                account_id: row.text(0)?,
                assigned_at: row.i64(1)?,
                model: row.opt_text(2)?.unwrap_or_default(),
                role: row.opt_text(3)?,
            })
        },
    )
    .await
}

#[cfg(test)]
mod committed_assignment_tests {
    use super::*;

    #[tokio::test]
    async fn committed_assignment_crosses_the_reading_at_its_first_run_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("orch.db"))
            .await
            .unwrap();
        let reading_at = 31 * 86400 + 30;
        let first_start = reading_at + 1;
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,execution_id,project_id,issue_id,status,agent_config_id,model,created_at,updated_at)
               VALUES('j','e','p','i','running','Reviewer','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,account_id,created_at,updated_at)
               VALUES('s','j','claude','open',1,'account',1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('never-started','p','j','s','exited',NULL,'fresh',1,2),
                     ('resume','p','j','s','live',{first_start}+5,'resume',{first_start}+4,{first_start}+5),
                     ('first','p','j','s','exited',{first_start},'fresh',2,{first_start}+2);"
        ))
        .await
        .unwrap();

        assert!(committed_assignments(&db, reading_at, None)
            .await
            .unwrap()
            .is_empty());

        let now = first_start + 6;
        let assignments = committed_assignments(&db, now, None).await.unwrap();
        let [assignment] = assignments.as_slice() else {
            panic!("one committed assignment per started session");
        };
        assert!((reading_at..=now).contains(&assignment.assigned_at));
        assert_eq!(assignment.assigned_at, first_start);
        assert_eq!(assignment.account_id, "account");
        assert_eq!(assignment.model, "opus");
        assert_eq!(assignment.role.as_deref(), Some("Reviewer"));
        assert!(committed_assignments(&db, now, Some("j"))
            .await
            .unwrap()
            .is_empty());
    }
}
