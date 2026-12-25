use std::collections::HashMap;

use cairn_config::allotment::{model_ref, parse_model_ref, AllotmentEntry};
use cairn_db::turso::params;
use cairn_models::interface::{ModelScope, Models, OfferQuery};
use cairn_models::types::catalog::VerbKind;

use crate::execution::model_selection::{
    effective_allotment, ResolvedConstraints, SelectionRecord,
};
use crate::models::{ExecutionSnapshot, ModelSelection, RecipeNodeType, RecipeSnapshot};
use crate::orchestrator::model_selection::LadderView;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone)]
pub(crate) struct StepInput {
    pub(crate) node_id: String,
    pub(crate) agent_id: Option<String>,
    pub(crate) allotment: Vec<AllotmentEntry>,
    pub(crate) pin: Option<ModelSelection>,
    pub(crate) stored: Option<SelectionRecord>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum StepPick {
    Chosen(SelectionRecord),
    Predicted(SelectionRecord),
    PinnedUnplaced,
}

#[derive(Debug, Clone)]
pub struct StepPreview {
    pub node_id: String,
    pub(crate) agent_id: Option<String>,
    pub(crate) name: String,
    pub(crate) addons: Vec<String>,
    pub(crate) allotment: Vec<AllotmentEntry>,
    pub(crate) pin: Option<ModelSelection>,
    pub(crate) depends_on: Vec<String>,
    pub(crate) pick: Result<StepPick, String>,
}

impl StepPreview {
    pub fn record(&self) -> Option<&SelectionRecord> {
        match &self.pick {
            Ok(StepPick::Chosen(record) | StepPick::Predicted(record)) => Some(record),
            _ => None,
        }
    }

    #[doc(hidden)]
    pub fn model(&self) -> Option<String> {
        self.pin
            .as_ref()
            .map(model_ref)
            .or_else(|| self.record().map(|record| model_ref(&record.chosen)))
    }

    #[doc(hidden)]
    pub fn line(&self) -> String {
        let name = &self.name;
        match (&self.pick, &self.pin) {
            (Ok(StepPick::Chosen(record)), _) => format!("{name} chose: {}", record.pick_line()),
            (Ok(_), Some(pin)) => format!("{name} pinned: {}", model_ref(pin)),
            (Ok(StepPick::Predicted(record)), None) => match self.allotment.as_slice() {
                [AllotmentEntry::Model(model)] => format!("{name} = {} (exact)", model_ref(model)),
                _ if self.depends_on.is_empty() => format!("{name} now: {}", record.pick_line()),
                _ => format!(
                    "{name} now, after {}: {}",
                    self.depends_on.join(", "),
                    record.pick_line()
                ),
            },
            (Ok(StepPick::PinnedUnplaced), None) => format!("{name} pinned"),
            (Err(error), _) => format!("{name} cannot launch now: {error}"),
        }
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "node": self.node_id,
            "allotment": self.allotment,
            "pinned": self.pin.is_some(),
            "model": self.model(),
            "provenance": self.record().map(|record| record.provenance.clone()),
            "dependsOn": self.depends_on,
            "stored": matches!(self.pick, Ok(StepPick::Chosen(_))),
            "error": self.pick.as_ref().err(),
        })
    }
}

pub(crate) fn preview_steps(
    recipe: &RecipeSnapshot,
    steps: &[StepInput],
    select: impl Fn(&[AllotmentEntry], &ResolvedConstraints) -> Result<SelectionRecord, String>,
    serves_session: impl Fn(&ModelSelection) -> Result<(), String>,
) -> Vec<StepPreview> {
    let name_of = |id: &str| {
        recipe
            .nodes
            .iter()
            .find(|node| node.id == id)
            .map_or_else(|| id.to_string(), |node| node.name.clone())
    };

    let first: Vec<Option<Result<SelectionRecord, String>>> = steps
        .iter()
        .map(|step| {
            if step.stored.is_some() {
                return None;
            }
            Some(match &step.pin {
                Some(pin) => serves_session(pin)
                    .map_err(|why| format!("{}: {why}", model_ref(pin)))
                    .and_then(|()| {
                        select(
                            &[AllotmentEntry::Model(pin.clone())],
                            &ResolvedConstraints::default(),
                        )
                    }),
                None => select(&step.allotment, &ResolvedConstraints::default()),
            })
        })
        .collect();
    let picks: HashMap<String, SelectionRecord> = steps
        .iter()
        .zip(&first)
        .filter_map(|(step, first)| {
            let record = match (&step.stored, first) {
                (Some(stored), _) => stored,
                (None, Some(Ok(record))) => record,
                _ => return None,
            };
            Some((step.node_id.clone(), record.clone()))
        })
        .collect();

    steps
        .iter()
        .zip(first)
        .map(|(step, first)| {
            let allotment = if step.pin.is_some() {
                Vec::new()
            } else {
                step.allotment.clone()
            };
            let mut preview = StepPreview {
                node_id: step.node_id.clone(),
                agent_id: step.agent_id.clone(),
                name: name_of(&step.node_id),
                addons: Vec::new(),
                allotment,
                pin: step.pin.clone(),
                depends_on: Vec::new(),
                pick: Err(String::new()),
            };
            let first = match (&step.stored, first) {
                (Some(stored), _) => {
                    preview.pick = Ok(StepPick::Chosen(stored.clone()));
                    return preview;
                }
                (None, Some(first)) => first,
                (None, None) => Err(format!("{} was not previewed", preview.name)),
            };

            let node = recipe.nodes.iter().find(|node| node.id == step.node_id);
            let constraints = node
                .and_then(|node| node.agent_config.as_ref())
                .map(|config| config.constraints.clone())
                .unwrap_or_default();
            let constraint_error = if step.pin.is_none() && !constraints.is_empty() {
                node.and_then(|node| crate::execution::recipe::constraint_problem(recipe, node))
            } else {
                None
            };
            let record =
                if step.pin.is_some() || constraints.is_empty() || constraint_error.is_some() {
                    first
                } else {
                    let mut resolved = ResolvedConstraints::default();
                    for (slot, reference) in [
                        (&mut resolved.same_band_as, &constraints.same_band_as),
                        (
                            &mut resolved.different_maker_from,
                            &constraints.different_maker_from,
                        ),
                    ] {
                        if let Some(reference) = reference {
                            let name = name_of(reference);
                            if !preview.depends_on.contains(&name) {
                                preview.depends_on.push(name.clone());
                            }
                            *slot = picks.get(reference).cloned().map(|record| (name, record));
                        }
                    }
                    select(&step.allotment, &resolved)
                };
            preview.pick = match (constraint_error, record, &step.pin) {
                (Some(error), _, _) => Err(error),
                (None, Ok(record), _) => Ok(StepPick::Predicted(record)),
                (None, Err(_), Some(pin)) if serves_session(pin).is_ok() => {
                    Ok(StepPick::PinnedUnplaced)
                }
                (None, Err(error), _) => Err(error),
            };
            preview
        })
        .collect()
}

pub(crate) fn session_admitter<'a>(
    orch: &'a Orchestrator,
    project_id: &'a str,
) -> impl Fn(&ModelSelection) -> Result<(), String> + 'a {
    let providers = std::cell::RefCell::new(HashMap::new());
    move |selection: &ModelSelection| {
        let mut providers = providers.borrow_mut();
        let provider = providers
            .entry(selection.backend.clone())
            .or_insert_with(|| orch.catalog_provider(&selection.backend, Some(project_id)));
        provider
            .admit(selection.model.as_str(), VerbKind::Session)
            .map(|_| ())
            .map_err(|refusal| {
                refusal
                    .detail
                    .clone()
                    .unwrap_or_else(|| refusal.to_string())
            })
    }
}

pub fn session_offers(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Vec<ModelSelection>, String> {
    let ladder = orch.models_ladder(Some(project_id))?;
    ladder_session_offers(
        orch,
        project_id,
        &ladder,
        &session_admitter(orch, project_id),
    )
}

pub(crate) fn ladder_session_offers(
    orch: &Orchestrator,
    project_id: &str,
    ladder: &LadderView,
    serves_session: &impl Fn(&ModelSelection) -> Result<(), String>,
) -> Result<Vec<ModelSelection>, String> {
    let catalog = orch
        .catalog(&ModelScope {
            project_id: Some(project_id.to_string()),
        })
        .map_err(|error| format!("the model catalog is unavailable: {error}"))?;
    let models = ladder
        .bands
        .iter()
        .flat_map(|band| &band.members)
        .map(|member| member.model.as_str())
        .chain(
            ladder
                .unplaced
                .iter()
                .map(|unplaced| unplaced.model.as_str()),
        );
    Ok(admitted_offers(models, &|selection| {
        catalog
            .pinned_offer(OfferQuery {
                requested: Some(selection.model.as_str()),
                provider: Some(selection.backend.as_str()),
                ..OfferQuery::new(VerbKind::Session)
            })
            .is_ok()
            && serves_session(selection).is_ok()
    }))
}

fn admitted_offers<'a>(
    models: impl Iterator<Item = &'a str>,
    admit: &impl Fn(&ModelSelection) -> bool,
) -> Vec<ModelSelection> {
    let mut offered: Vec<ModelSelection> = Vec::new();
    for raw in models {
        if let Ok(selection) = parse_model_ref(raw) {
            if !offered.contains(&selection) && admit(&selection) {
                offered.push(selection);
            }
        }
    }
    offered
}

struct NodeJob {
    model: Option<String>,
    selection: Option<SelectionRecord>,
}

async fn load_snapshot_and_jobs(
    db: &LocalDb,
    execution_id: &str,
) -> Result<(ExecutionSnapshot, HashMap<String, NodeJob>), String> {
    let execution_id = execution_id.to_string();
    let (snapshot, jobs) = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT snapshot FROM executions WHERE id = ?1",
                        params![execution_id.as_str()],
                    )
                    .await?;
                let snapshot = match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                };
                drop(rows);
                let mut rows = conn
                    .query(
                        "SELECT recipe_node_id, model, selection FROM jobs
                          WHERE execution_id = ?1 AND recipe_node_id IS NOT NULL
                            AND status <> 'cancelled'
                          ORDER BY created_at DESC",
                        params![execution_id.as_str()],
                    )
                    .await?;
                let mut jobs = Vec::new();
                while let Some(row) = rows.next().await? {
                    jobs.push((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?));
                }
                Ok((snapshot, jobs))
            })
        })
        .await
        .map_err(|error| format!("Failed to load the execution: {error}"))?;
    let snapshot = snapshot.ok_or("the execution has no snapshot")?;
    let snapshot = crate::config::snapshot_migrate::load(&snapshot)
        .map_err(|error| format!("the execution's snapshot does not parse: {error}"))?;
    let mut by_node = HashMap::new();
    for (node, model, selection) in jobs {
        if by_node.contains_key(&node) {
            continue;
        }
        let selection = selection
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(|error| format!("a stored selection does not parse: {error}"))?;
        by_node.insert(node, NodeJob { model, selection });
    }
    Ok((snapshot, by_node))
}

pub(crate) async fn execution_recipe(
    db: &LocalDb,
    execution_id: &str,
) -> Result<RecipeSnapshot, String> {
    load_snapshot_and_jobs(db, execution_id)
        .await
        .map(|(snapshot, _)| snapshot.recipe)
}

pub async fn preview_execution(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    project_id: &str,
) -> Result<Vec<StepPreview>, String> {
    let (snapshot, jobs) = load_snapshot_and_jobs(db, execution_id).await?;
    let packets = cairn_workflow::delegated_packets::list_db(db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    preview_with_jobs(orch, &snapshot, &jobs, &packets, project_id)
}

pub(crate) fn preview_snapshot(
    orch: &Orchestrator,
    snapshot: &ExecutionSnapshot,
    project_id: &str,
) -> Result<Vec<StepPreview>, String> {
    preview_with_jobs(
        orch,
        snapshot,
        &HashMap::new(),
        &snapshot.inline_delegated_packets,
        project_id,
    )
}

fn preview_with_jobs(
    orch: &Orchestrator,
    snapshot: &ExecutionSnapshot,
    jobs: &HashMap<String, NodeJob>,
    packets: &[cairn_domain::DelegatedWorkPacket],
    project_id: &str,
) -> Result<Vec<StepPreview>, String> {
    let defaults = orch.effective_models(Some(project_id))?.default_models;
    let delegation: HashMap<_, _> = packets
        .iter()
        .flat_map(|packet| {
            packet
                .materialized_node_ids
                .iter()
                .map(move |id| (id.as_str(), packet))
        })
        .collect();
    let steps: Vec<StepInput> = snapshot
        .recipe
        .nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent)
        .filter_map(|node| {
            let config = node.agent_config.as_ref()?;
            let agent_id = config.agent_config_id.as_deref()?;
            let agent = snapshot.agents.get(agent_id);
            let job = jobs.get(&node.id);
            let stored = job.and_then(|job| job.selection.clone());
            let pin = match stored {
                Some(_) => None,
                None => crate::execution::jobs::pinned(
                    job.and_then(|job| job.model.as_deref()),
                    agent.and_then(|agent| {
                        agent.selection_for_node(delegation.get(node.id.as_str()).copied())
                    }),
                ),
            };
            Some(StepInput {
                node_id: node.id.clone(),
                agent_id: Some(agent_id.to_string()),
                allotment: effective_allotment(
                    config.models.as_deref(),
                    agent.map_or(&[][..], |agent| agent.models.as_slice()),
                    &defaults,
                ),
                pin,
                stored,
            })
        })
        .collect();
    let serves_session = session_admitter(orch, project_id);
    let mut previews = preview_steps(
        &snapshot.recipe,
        &steps,
        |allotment, constraints| {
            orch.select_models(
                Some(project_id),
                allotment,
                VerbKind::Session,
                constraints,
                Default::default(),
            )
            .map_err(String::from)
        },
        serves_session,
    );
    if let (Some(owner), Some(cairn_domain::ResolvedExecution::Declarative { settings, .. })) = (
        snapshot.declarative_owner(),
        snapshot.provenance.as_ref().map(|record| &record.resolved),
    ) {
        if let Some(preview) = previews.iter_mut().find(|preview| preview.node_id == owner) {
            preview.addons = settings
                .addons_pinned
                .iter()
                .map(|addon| addon.id.clone())
                .collect();
        }
    }
    Ok(previews)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection(backend: &str, model: &str) -> ModelSelection {
        ModelSelection {
            backend: backend.to_string(),
            model: model.into(),
        }
    }

    #[test]
    fn offers_drop_what_the_door_refuses_and_repeat_nothing() {
        let offered = admitted_offers(
            [
                "claude/sonnet",
                "codex/gpt-5",
                "claude/sonnet",
                "ollama/gemma4:e4b",
                "not a model ref",
            ]
            .into_iter(),
            &|selection: &ModelSelection| selection.backend != "codex",
        );
        assert_eq!(
            offered,
            vec![
                selection("claude", "sonnet"),
                selection("ollama", "gemma4:e4b")
            ]
        );
    }
}
