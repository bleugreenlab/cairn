use crate::config::library_roots;
use crate::config::project_source_context::ProjectSourceContext;
use cairn_common::ids;
use cairn_config::library::LibraryRoots;
use cairn_models::types::catalog::VerbKind;
use std::sync::Arc;

use crate::models::Continuity;

#[derive(Clone, Copy)]
pub(crate) enum SystemRecipe {
    InferenceGenerate,
}

impl SystemRecipe {
    fn id(self) -> &'static str {
        match self {
            Self::InferenceGenerate => "inference-generate",
        }
    }
}

pub(crate) fn get_selected_recipe(
    config_dir: &std::path::Path,
    source: &ProjectSourceContext,
    recipe_id: &str,
) -> Result<crate::models::Recipe, String> {
    select_recipe_for_launch(config_dir, source, recipe_id, None).map(|file| file.recipe)
}

fn select_recipe_for_launch(
    config_dir: &std::path::Path,
    source: &ProjectSourceContext,
    recipe_id: &str,
    system: Option<SystemRecipe>,
) -> Result<crate::config::recipes::FileRecipe, String> {
    let core_reference = system.map(|system| format!("cairn://packs/core/recipes/{}", system.id()));
    let recipe_id = core_reference.as_deref().unwrap_or(recipe_id);
    let project_id = source.project_id.as_str();
    let file_recipe = crate::config::recipes::get_recipe(
        &library_roots::roots(config_dir, Some(source)),
        recipe_id,
    )?
    .ok_or_else(|| format!("Recipe not found: {recipe_id}"))?;
    if file_recipe.recipe.is_system != system.is_some() {
        return Err(format!(
            "Recipe '{}' requires a system launch",
            file_recipe.recipe.id
        ));
    }
    if system.is_some() {
        return Ok(file_recipe);
    }
    let id = file_recipe.recipe.id.as_str();
    let policy = library_roots::contextual_packages(Some(source));
    let selection = policy.selection(
        crate::config::contextual_packages::ContextualPackageKind::Recipe,
        id,
        &file_recipe.bundles,
    );
    if !policy.is_selected(
        crate::config::contextual_packages::ContextualPackageKind::Recipe,
        id,
        &file_recipe.bundles,
    ) {
        let reason = if matches!(
            selection,
            crate::config::contextual_packages::ContextualPackageSelection::ExplicitlyDisabled
        ) {
            "disabled"
        } else {
            "not enabled"
        };
        return Err(format!(
            "Recipe '{}' is {reason} for project {project_id}",
            file_recipe.recipe.name
        ));
    }
    Ok(file_recipe)
}
use crate::config::{agents as config_agents, skills as config_skills, ConfigResult};
use crate::execution::canonical;
use crate::execution::model_selection::{ResolvedConstraints, SelectionRecord, SelectionRefusal};
use crate::execution::Initiator;
use crate::models::{
    BranchTarget, Execution, ExecutionSnapshot, ExecutionStatus, Fence, Job, LaunchCustomization,
    ModelSelection, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeSnapshot, RuntimeExtras,
    SkillSnapshot, TriggerContext, TriggerType,
};
use crate::orchestrator::Orchestrator;
use cairn_config::allotment::{model_ref, AllotmentEntry};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use serde::Serialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LaunchIntent {
    #[default]
    NewAttempt,
    ParallelAlternative,
    AutomaticTrigger,
}

impl LaunchIntent {
    fn supersedes(self) -> bool {
        matches!(self, LaunchIntent::NewAttempt)
    }
}

pub async fn create_jobs_for_execution(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Vec<Job>, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|e| e.to_string())?;
    let defaults = crate::execution::creation::project_default_branches(&orch.config_dir);
    let execution_id = execution_id.to_string();
    db.write(|conn| {
        let defaults = defaults.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            crate::execution::advancement::create_jobs_for_execution_conn(
                conn,
                &*defaults,
                &execution_id,
            )
            .await
        })
    })
    .await
    .map_err(|e| format!("Failed to create jobs for execution: {e}"))
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartedRecipe {
    #[serde(flatten)]
    pub execution: Execution,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub launch_adjustments: Vec<String>,
}

#[doc(hidden)]
pub struct Launched {
    pub execution: Execution,
    pub superseded_execution_ids: Vec<String>,
    pub launch_adjustments: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_recipe_execution_and_advance(
    orch: &Orchestrator,
    issue_id: &str,
    recipe_id: Option<&str>,
    project_id: &str,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    customization: Option<LaunchCustomization>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    after: &[crate::routes::TriggerClause],
) -> Result<Launched, String> {
    start_recipe_execution_and_advance_attributed(
        orch,
        issue_id,
        recipe_id,
        project_id,
        initiated_via,
        branch_target,
        continuity,
        customization,
        trigger_type,
        intent,
        after,
        None,
        FilingCapture::NoReply,
        None,
        LaunchPlacement::default(),
    )
    .await
}

#[derive(Debug, Clone, Default)]
pub struct LaunchPlacement {
    pub runner_device_id: Option<String>,
    pub initiator: Option<Initiator>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum FilingCapture {
    NoReply,
    Caller,
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn start_recipe_execution_and_advance_attributed(
    orch: &Orchestrator,
    issue_id: &str,
    recipe_id: Option<&str>,
    project_id: &str,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    customization: Option<LaunchCustomization>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    after: &[crate::routes::TriggerClause],
    principal: Option<crate::execution::gates::cancellation::Actor>,
    filing_capture: FilingCapture,
    upstream: Option<crate::upstream_contributions::UpstreamLaunch>,
    placement: LaunchPlacement,
) -> Result<Launched, String> {
    use crate::upstream_contributions::{UpstreamLaunch, UpstreamWork};
    let mut gates = after.to_vec();
    let (minted_id, upstream) = match upstream {
        Some(UpstreamLaunch::Steward(launch)) => {
            let (execution_id, target, adopt_gate) = launch.into_parts();
            gates.extend(adopt_gate);
            (Some(execution_id), Some(UpstreamWork::Steward(target)))
        }
        Some(UpstreamLaunch::Cut(cut)) => (None, Some(UpstreamWork::Cut(cut))),
        None => (None, None),
    };
    start_and_advance(
        orch,
        minted_id,
        issue_id,
        recipe_id,
        project_id,
        initiated_via,
        branch_target,
        continuity,
        customization,
        trigger_type,
        intent,
        &gates,
        principal,
        filing_capture,
        upstream,
        placement,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_inference_generate_execution(
    orch: &Orchestrator,
    execution_id: String,
    issue_id: &str,
    customization: Option<LaunchCustomization>,
    project_id: &str,
    initiated_via: Option<&str>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
) -> Result<Launched, String> {
    start_and_advance(
        orch,
        Some(execution_id),
        issue_id,
        Some(SystemRecipe::InferenceGenerate.id()),
        project_id,
        initiated_via,
        None,
        None,
        customization,
        trigger_type,
        intent,
        &[],
        None,
        FilingCapture::NoReply,
        None,
        LaunchPlacement::default(),
        None,
        Some(SystemRecipe::InferenceGenerate),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_and_advance(
    orch: &Orchestrator,
    minted_id: Option<String>,
    issue_id: &str,
    recipe_id: Option<&str>,
    project_id: &str,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    customization: Option<LaunchCustomization>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    after: &[crate::routes::TriggerClause],
    principal: Option<crate::execution::gates::cancellation::Actor>,
    filing_capture: FilingCapture,
    upstream: Option<crate::upstream_contributions::UpstreamWork>,
    placement: LaunchPlacement,
    adopted_branch: Option<String>,
    system: Option<SystemRecipe>,
) -> Result<Launched, String> {
    let gates = crate::execution::gates::authoring::canonical_predicates(after, "after")?;
    let launched = launch_recipe_execution(
        orch,
        minted_id,
        issue_id,
        recipe_id,
        project_id,
        customization,
        placement.initiator,
        initiated_via,
        placement.runner_device_id,
        branch_target,
        continuity,
        trigger_type,
        intent,
        &gates,
        principal,
        upstream,
        adopted_branch,
        system,
    )
    .await?;
    let execution = &launched.execution;
    let execution_change =
        crate::notify::execution_db_change_ids("insert", &execution.id, Some(issue_id), project_id);
    if execution.status == ExecutionStatus::Held {
        let _ = orch.services.emitter.emit("db-change", execution_change);
        if !gates.is_empty() {
            crate::execution::gates::sweep::notify_gate_evidence_changed();
        }
        if filing_capture == FilingCapture::NoReply {
            crate::execution::placement::filing::filed_unreported(orch, &execution.id, project_id)
                .await;
        }
        return Ok(launched);
    }
    let jobs = create_jobs_for_execution(orch, &execution.id).await?;
    let _ = orch.services.emitter.emit("db-change", execution_change);
    for job in &jobs {
        let _ = orch
            .services
            .emitter
            .emit("db-change", crate::notify::job_db_change(job, "insert"));
    }
    if let Some(ref tx) = orch.effect_tx {
        let _ = tx.send(crate::effects::types::WorkflowEffect::AdvanceDag {
            execution_id: execution.id.clone(),
            outbox_entry_id: None,
        });
    }
    if filing_capture == FilingCapture::NoReply {
        crate::execution::placement::filing::filed_unreported(orch, &execution.id, project_id)
            .await;
    }
    Ok(launched)
}

#[allow(clippy::too_many_arguments)]
pub async fn start_recipe_execution_impl(
    orch: &Orchestrator,
    issue_id: &str,
    recipe_id: Option<&str>,
    project_id: &str,
    customization: Option<LaunchCustomization>,
    initiator: Option<Initiator>,
    initiated_via: Option<&str>,
    runner_device_id: Option<String>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    filed_by_operator: bool,
) -> Result<StartedRecipe, String> {
    launch_recipe_execution(
        orch,
        None,
        issue_id,
        recipe_id,
        project_id,
        customization,
        initiator,
        initiated_via,
        runner_device_id,
        branch_target,
        continuity,
        trigger_type,
        intent,
        &[],
        filed_by_operator.then(|| crate::execution::gates::cancellation::Actor {
            kind: "operator".into(),
            id: None,
        }),
        None,
        None,
        None,
    )
    .await
    .map(|launched| StartedRecipe {
        execution: launched.execution,
        launch_adjustments: launched.launch_adjustments,
    })
}

#[allow(clippy::too_many_arguments)]
async fn launch_recipe_execution(
    orch: &Orchestrator,
    minted_id: Option<String>,
    issue_id: &str,
    recipe_id: Option<&str>,
    project_id: &str,
    customization: Option<LaunchCustomization>,
    initiator: Option<Initiator>,
    initiated_via: Option<&str>,
    runner_device_id: Option<String>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    gates: &[String],
    principal: Option<crate::execution::gates::cancellation::Actor>,
    upstream: Option<crate::upstream_contributions::UpstreamWork>,
    adopted_branch: Option<String>,
    system: Option<SystemRecipe>,
) -> Result<Launched, String> {
    let now = chrono::Utc::now().timestamp() as i32;
    let this_device = orch.anon_device_manager.device_id();
    let owner_device = runner_device_id.unwrap_or_else(|| this_device.clone());

    let db = resolve_owning_db_for_project(orch, project_id).await?;
    let reservation = match &upstream {
        Some(crate::upstream_contributions::UpstreamWork::Steward(target)) => {
            Some(target.contribution_id.clone())
        }
        _ => None,
    };

    if reservation.is_none() {
        crate::upstream_contributions::filing::admit_plain_launch(&db, issue_id).await?;
    }
    let (recipe, mut snapshot) = match customization {
        Some(LaunchCustomization::Prepared(prepared)) => {
            let (recipe, mut snapshot) = *prepared;
            snapshot.trigger_context.issue_id = Some(issue_id.into());
            (recipe, snapshot)
        }
        customization => {
            compose_launch_snapshot(
                orch,
                Some(issue_id),
                recipe_id,
                project_id,
                customization,
                initiated_via,
                branch_target,
                continuity,
                trigger_type.clone(),
                upstream
                    .as_ref()
                    .map(crate::upstream_contributions::UpstreamWork::kind),
                system,
            )
            .await?
        }
    };
    match upstream {
        Some(crate::upstream_contributions::UpstreamWork::Steward(target)) => {
            snapshot.contribution = Some(target);
        }
        Some(crate::upstream_contributions::UpstreamWork::Cut(cut)) => snapshot.cut = Some(cut),
        None => {}
    }
    snapshot.adopted_branch = adopted_branch;
    cairn_core_base::storage::skill_prompts::share_skill_prompts(&db, &mut snapshot)
        .await
        .map_err(|e| e.to_string())?;
    let snapshot_json = snapshot.to_json()?;

    let satisfied = if gates.is_empty() {
        std::collections::HashSet::new()
    } else {
        crate::execution::gates::authoring::already_satisfied(orch, gates).await
    };

    let held = !gates.is_empty();

    let exec_id = minted_id.unwrap_or_else(|| ids::mint_child(issue_id));
    let launch = insert_issue_execution_atomic(
        db.clone(),
        orch.db.clone(),
        issue_id.to_string(),
        NewExecution {
            id: exec_id.clone(),
            recipe_id: recipe.id.clone(),
            issue_id: Some(issue_id.to_string()),
            project_id: None,
            status: if held { "held" } else { "running" }.to_string(),
            started_at: now,
            completed_at: None,
            snapshot: Some(snapshot_json),
            seq: None,
            initiator: initiator.clone(),
            triggered_by: trigger_type.to_string(),
            runner_device_id: owner_device.clone(),
            lifecycle: crate::models::ExecutionLifecycle::Canonical,
        },
        intent,
        match principal.as_ref() {
            Some(principal) if principal.kind == "operator" => {
                canonical::SupersessionActor::operator_ui()
            }
            Some(principal) => canonical::SupersessionActor {
                kind: match principal.kind.as_str() {
                    "node" => "node",
                    "thread" => "thread",
                    _ => "system",
                },
                reference: principal.id.clone(),
            },
            None if initiated_via == Some("external") => {
                canonical::SupersessionActor::external(None)
            }
            None => canonical::SupersessionActor::system(),
        },
        LaunchGates {
            predicates: gates.to_vec(),
            satisfied,
            filed_at: orch.services.clock.now(),
            principal,
        },
        reservation,
    )
    .await?;

    stop_superseded_agents(orch, &launch.supersessions);
    if !held
        || gates
            .iter()
            .any(|gate| cairn_workflow::gates::store::waited_edge(gate).is_some())
    {
        settle_queue_after_filing(orch, &exec_id).await;
    }

    let execution = Execution {
        id: exec_id,
        recipe_id: recipe.id,
        issue_id: Some(issue_id.to_string()),
        project_id: None,
        status: if held {
            ExecutionStatus::Held
        } else {
            ExecutionStatus::Running
        },
        started_at: now as i64,
        completed_at: None,
        seq: Some(launch.seq),
        initiator: initiator.clone(),
        triggered_by: trigger_type,
        runner_device_id: Some(owner_device),
        lifecycle: launch.lifecycle,
        released_at: None,
        release_override_json: None,
        gate_census: None,
    };
    Ok(Launched {
        execution,
        launch_adjustments: snapshot.launch_adjustments,
        superseded_execution_ids: launch
            .supersessions
            .into_iter()
            .map(|event| event.superseded_execution_id)
            .collect(),
    })
}

async fn settle_queue_after_filing(orch: &Orchestrator, execution_id: &str) {
    if let Err(error) = crate::execution::queue::settle(orch).await {
        log::warn!("run queue could not settle after filing execution {execution_id}: {error}");
    }
}

fn resolve_execution_owner(
    roots: &LibraryRoots,
    settings: &mut cairn_domain::EffectiveExecutionSettings,
    worker: Option<cairn_domain::SystemWorker>,
    branch_target: BranchTarget,
) -> Result<config_agents::LaunchAgent, String> {
    let launch = if let Some(worker) = worker {
        config_agents::resolve_core_system_agent(roots, worker.agent_id())
            .map(|resolved| config_agents::LaunchAgent {
                agent: resolved.item,
                adjustment: None,
            })
            .map_err(|error| error.to_string())
    } else {
        config_agents::resolve_launch_agent(roots, &settings.agent)
    }
    .map_err(|error| {
        format!(
            "Cannot resolve execution agent '{}': {error}",
            settings.agent
        )
    })?;
    let owner = &launch.agent;
    if worker.is_none() && owner.system {
        return Err(format!(
            "Agent '{}' is a system worker and cannot be selected as execution.agent",
            owner.id
        ));
    }
    settings.agent = owner.id.clone();

    let mut pins = std::collections::BTreeMap::new();
    for reference in &settings.addons {
        let pin = cairn_config::addons::resolve_and_pin_addon(roots, reference)
            .map_err(|error| format!("Cannot resolve execution addon '{reference}': {error}"))?;
        if let Some(previous) = pins.insert(pin.id.to_ascii_lowercase(), pin.clone()) {
            if previous != pin {
                return Err(format!(
                    "Addon '{}' selects two different definitions; choose one",
                    pin.id
                ));
            }
        }
    }
    settings.addons = pins.keys().cloned().collect();
    cairn_domain::canonicalize_addons(&mut settings.addons);
    settings.addons_pinned = settings
        .addons
        .iter()
        .filter_map(|id| pins.remove(id))
        .collect();
    let publishes_pr = settings.deliver.publishes_pr();
    if settings.has_addon("coordinate")
        && (!publishes_pr || branch_target == BranchTarget::Base || owner.read_only)
    {
        return Err("The coordinate addon requires PR delivery, a new integration branch, and a writable agent. Use a Thread for standing work on the base branch.".into());
    }
    if publishes_pr && owner.read_only && !settings.has_addon("team") {
        return Err(format!(
            "Agent '{}' is read-only and cannot deliver a PR alone. Add the team addon, choose a writable agent, or use report delivery.",
            owner.id
        ));
    }
    if settings.source.models == cairn_domain::ExecutionSource::AutoPolicy {
        settings.models = settings
            .addons_pinned
            .iter()
            .find_map(|addon| addon.frontmatter.models.as_ref())
            .cloned()
            .unwrap_or_else(|| owner.models.clone());
    }
    Ok(launch)
}

#[allow(clippy::too_many_arguments)]
async fn compose_launch_snapshot(
    orch: &Orchestrator,
    issue_id: Option<&str>,
    recipe_id: Option<&str>,
    project_id: &str,
    customization: Option<LaunchCustomization>,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    trigger_type: TriggerType,
    upstream: Option<crate::upstream_contributions::UpstreamKind>,
    system: Option<SystemRecipe>,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    let source = project_source_for_recipe(orch, project_id).await?;
    let roots = library_roots::roots(&orch.config_dir, Some(&source));

    let (file, customization, requested, named) = match (recipe_id, customization) {
        (id, Some(LaunchCustomization::Contract(requested))) => {
            let named = requested.preset.is_some();
            let file = if named || id.is_some_and(|id| id != "declarative") {
                let id = id.ok_or("A named preset must be resolved before launch")?;
                Some(select_recipe_for_launch(
                    &orch.config_dir,
                    &source,
                    id,
                    system,
                )?)
            } else {
                None
            };
            (file, None, Some(requested), named)
        }
        (Some(id), customization) => (
            Some(select_recipe_for_launch(
                &orch.config_dir,
                &source,
                id,
                system,
            )?),
            customization,
            None,
            true,
        ),
        (None, _) => return Err("No recipe specified for execution".into()),
    };

    let mut pinned_skill_packages = std::collections::BTreeMap::new();
    let worker =
        system.and_then(|binding| crate::config::recipes::reserved_system_worker(binding.id()));
    let mut declarative_owner = None;
    let (recipe, provenance) = match file {
        Some(file) if file.preset.is_none() => {
            if requested.as_ref().is_some_and(|request| {
                request.settings != cairn_domain::ExecutionSettings::default()
            }) {
                return Err(
                    "Declarative execution fields cannot override a legacy DAG recipe".into(),
                );
            }
            let mut provenance = cairn_domain::ExecutionProvenance::legacy(file.recipe.id.clone());
            if let Some(requested) = requested {
                provenance.requested = requested;
            } else if named && system.is_none() {
                provenance.requested.preset = recipe_id.map(str::to_owned);
            }
            (file.recipe, provenance)
        }
        file => {
            let standalone = file.is_none();
            let (preset, id) = match file {
                Some(file) => (file.preset.expect("preset variant"), file.recipe.id),
                None => (
                    cairn_domain::ExecutionPresetFile {
                        cairn_version: 1,
                        name: "Execution".into(),
                        description: None,
                        bundles: Vec::new(),
                        system: false,
                        branch_targets: branch_target
                            .map_or_else(cairn_domain::default_branch_targets, |target| {
                                vec![target]
                            }),
                        execution: Default::default(),
                    },
                    "declarative".into(),
                ),
            };
            let requested = requested.unwrap_or_else(|| cairn_domain::RequestedExecution {
                preset: (named && system.is_none()).then(|| recipe_id.unwrap_or(&id).to_owned()),
                settings: Default::default(),
            });
            if requested.settings.plan.is_some() || requested.settings.team.is_some() {
                return Err("Use execution.addons to select plan or team; plan and team fields are supported only in legacy presets".into());
            }
            let mut settings = requested.settings.resolve(&preset.execution)?;
            if standalone
                && branch_target == Some(BranchTarget::Base)
                && settings.deliver.publishes_pr()
            {
                return Err("PR delivery requires a new branch. Choose a new branch, or use report or none delivery on the base branch.".into());
            }
            let owner = resolve_execution_owner(
                &roots,
                &mut settings,
                worker,
                branch_target
                    .or_else(|| preset.branch_targets.first().copied())
                    .unwrap_or_default(),
            )?;
            use cairn_domain::ExecutionDelivery;
            let authored_schema = match &settings.deliver {
                ExecutionDelivery::Structured(delivery) => delivery.schema.as_ref(),
                ExecutionDelivery::Dual(delivery) => delivery.artifact.schema.as_ref(),
                ExecutionDelivery::Standard(_) => None,
            };
            if let Some(schema) = authored_schema {
                jsonschema::validator_for(schema)
                    .map_err(|error| format!("Invalid delivery schema: {error}"))?;
            }
            let authored_models =
                settings.source.models != cairn_domain::ExecutionSource::AutoPolicy;
            let mut concrete = None;
            if authored_models {
                for model in &settings.models {
                    match select_execution_model(orch, project_id, std::slice::from_ref(model)) {
                        Ok(selection)
                            if matches!(settings.models.as_slice(), [AllotmentEntry::Model(_)]) =>
                        {
                            concrete = Some((selection.band, selection.extras.reasoning_effort));
                        }
                        Ok(_) | Err(SelectionRefusal::NoSupply(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            if settings.models.is_empty() {
                settings.models = orch.effective_models(Some(project_id))?.default_models;
            }
            let (tier, effort) = concrete.unwrap_or_else(|| match settings.models.as_slice() {
                [AllotmentEntry::Pool(pool)] if matches!(pool.as_str(), "sm" | "md" | "lg") => {
                    (Some(pool.clone()), None)
                }
                _ => (None, None),
            });
            let mut skills_pinned = Vec::new();
            for skill in &settings.skills {
                let (pin, package) =
                    config_skills::capture_execution_skill(&roots, skill, settings.source.skills)?;
                if pinned_skill_packages
                    .insert(pin.name.clone(), package)
                    .is_some()
                {
                    return Err(format!("Skill '{skill}' is attached more than once"));
                }
                skills_pinned.push(pin);
            }
            declarative_owner = Some((
                settings.agent.clone(),
                owner.agent.snapshot(),
                owner.adjustment,
            ));
            let mut recipe = preset.compile(&settings, worker)?;
            recipe.id = id;
            let provenance = cairn_domain::ExecutionProvenance {
                requested,
                resolved: cairn_domain::ResolvedExecution::Declarative {
                    allocator_version: cairn_domain::EXECUTION_CONTRACT_VERSION.into(),
                    features: None,
                    score: None,
                    effort,
                    tier,
                    skills_pinned,
                    settings: Box::new(settings),
                },
            };
            (recipe, provenance)
        }
    };

    let mut snapshot = build_execution_snapshot_from_files(
        orch,
        &roots,
        &recipe,
        issue_id,
        project_id,
        trigger_type,
        None,
        Some(provenance),
        worker,
    )?;
    if let Some((id, agent, adjustment)) = declarative_owner {
        snapshot.agents.insert(id, agent);
        snapshot.launch_adjustments.extend(adjustment);
    }
    snapshot.trigger_context.initiated_via = initiated_via.map(str::to_string);
    snapshot.pinned_skill_packages = pinned_skill_packages;
    let overrides = match customization {
        None => None,
        Some(LaunchCustomization::Contract(_)) => unreachable!("contract already compiled"),
        Some(LaunchCustomization::Prepared(_)) => {
            return Err("Cannot preflight an already prepared launch".into())
        }
        Some(LaunchCustomization::Snapshot(overrides)) => Some(overrides),
        Some(LaunchCustomization::Deltas(deltas)) => {
            if snapshot.is_declarative() && deltas.edits_structure() {
                return Err(cairn_domain::DECLARATIVE_GRAPH_EDIT_REFUSAL.into());
            }
            let resolve_agent =
                |agent_id: &str| -> Result<Option<crate::models::AgentSnapshot>, String> {
                    match config_agents::get_agent(&roots, agent_id) {
                        Ok(Some(file_agent)) => Ok(Some(file_agent.snapshot())),
                        Ok(None) => Ok(None),
                        Err(error) => Err(format!("Failed to load agent '{agent_id}': {error}")),
                    }
                };
            Some(deltas.compile(&snapshot, &resolve_agent)?)
        }
    };

    if let Some(overrides) = overrides {
        if snapshot.is_declarative() {
            overrides.apply_within_declarative(&mut snapshot)?;
        } else {
            if let Some(recipe_override) = overrides.recipe {
                snapshot.recipe = recipe_override;
            }
            if let Some(agents_override) = overrides.agents {
                for (agent_id, mut agent_snapshot) in agents_override {
                    agent_snapshot.read_only = match snapshot.agents.get(&agent_id) {
                        Some(agent) => agent.read_only,
                        None => config_agents::get_agent(&roots, &agent_id)?
                            .map(|agent| agent.read_only),
                    };
                    snapshot.agents.insert(agent_id, agent_snapshot);
                }
            }

            let new_agent_ids: Vec<String> = snapshot
                .recipe
                .nodes
                .iter()
                .filter(|n| n.node_type == RecipeNodeType::Agent)
                .filter_map(|n| {
                    n.agent_config
                        .as_ref()
                        .and_then(|cfg| cfg.agent_config_id.clone())
                })
                .filter(|id| !snapshot.agents.contains_key(id))
                .collect();

            if !new_agent_ids.is_empty() {
                for agent_id in new_agent_ids {
                    if let Ok(Some(file_agent)) = config_agents::get_agent(&roots, &agent_id) {
                        snapshot
                            .agents
                            .insert(agent_id.clone(), file_agent.snapshot());
                    }
                }
            }
        }
    }

    if !snapshot.is_declarative() {
        resolve_graph_agents(&roots, &mut snapshot)?;
    }

    crate::execution::branch_target::apply_branch_target(
        &mut snapshot,
        branch_target,
        &recipe.branch_targets,
    )?;

    snapshot.continuity = continuity.unwrap_or_default();

    match upstream {
        Some(crate::upstream_contributions::UpstreamKind::Steward) => {
            crate::execution::branch_target::prune_for_contribution(&mut snapshot)?;
            let db = resolve_owning_db_for_project(orch, project_id).await?;
            crate::execution::review_verdicts::require_verdict_node(&db, &snapshot).await?;
        }
        Some(crate::upstream_contributions::UpstreamKind::Cut) => {
            crate::execution::branch_target::check_cut_shape(&snapshot)?;
        }
        None => {}
    }

    check_node_constraints(&snapshot.recipe)?;
    Ok((recipe, snapshot))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_issue_launch(
    orch: &Orchestrator,
    issue_id: Option<&str>,
    recipe_id: &str,
    project_id: &str,
    customization: Option<LaunchCustomization>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    upstream: Option<crate::upstream_contributions::UpstreamKind>,
) -> Result<(), String> {
    prepare_issue_launch(
        orch,
        issue_id,
        recipe_id,
        project_id,
        customization,
        branch_target,
        continuity,
        upstream,
    )
    .await
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_issue_launch(
    orch: &Orchestrator,
    issue_id: Option<&str>,
    recipe_id: &str,
    project_id: &str,
    customization: Option<LaunchCustomization>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    upstream: Option<crate::upstream_contributions::UpstreamKind>,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    compose_launch_snapshot(
        orch,
        issue_id,
        Some(recipe_id),
        project_id,
        customization,
        Some("external"),
        branch_target,
        continuity,
        TriggerType::Manual,
        upstream,
        None,
    )
    .await
}

pub(crate) async fn snapshot_for_launch(
    orch: &Orchestrator,
    project_id: &str,
    recipe_id: &str,
) -> Result<ExecutionSnapshot, String> {
    compose_launch_snapshot(
        orch,
        None,
        Some(recipe_id),
        project_id,
        None,
        None,
        None,
        None,
        TriggerType::Manual,
        None,
        None,
    )
    .await
    .map(|(_, snapshot)| snapshot)
}

pub(crate) async fn snapshot_for_system_launch(
    orch: &Orchestrator,
    project_id: &str,
    system: SystemRecipe,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    compose_launch_snapshot(
        orch,
        None,
        Some(system.id()),
        project_id,
        None,
        None,
        None,
        None,
        TriggerType::Manual,
        None,
        Some(system),
    )
    .await
}

pub async fn start_manual_execution_impl(
    orch: &Orchestrator,
    recipe_id: &str,
    project_id: &str,
    initiator: Option<Initiator>,
    branch_target: Option<BranchTarget>,
) -> Result<StartedRecipe, String> {
    let now = chrono::Utc::now().timestamp() as i32;

    let db = resolve_owning_db_for_project(orch, project_id).await?;

    let (recipe, mut snapshot) = compose_launch_snapshot(
        orch,
        None,
        Some(recipe_id),
        project_id,
        None,
        None,
        branch_target,
        None,
        TriggerType::Manual,
        None,
        None,
    )
    .await?;
    cairn_core_base::storage::skill_prompts::share_skill_prompts(&db, &mut snapshot)
        .await
        .map_err(|e| e.to_string())?;
    let snapshot_json = snapshot.to_json()?;

    let exec_id = ids::mint_child(project_id);
    insert_execution(
        db.clone(),
        NewExecution {
            id: exec_id.clone(),
            recipe_id: recipe.id.clone(),
            issue_id: None,
            project_id: Some(project_id.to_string()),
            status: "running".to_string(),
            started_at: now,
            completed_at: None,
            snapshot: Some(snapshot_json),
            seq: None,
            initiator: initiator.clone(),
            triggered_by: "manual".to_string(),
            runner_device_id: orch.anon_device_manager.device_id(),
            lifecycle: crate::models::ExecutionLifecycle::Canonical,
        },
    )
    .await?;

    let execution = Execution {
        id: exec_id,
        recipe_id: recipe.id,
        issue_id: None,
        project_id: Some(project_id.to_string()),
        status: ExecutionStatus::Running,
        started_at: now as i64,
        completed_at: None,
        released_at: None,
        release_override_json: None,
        gate_census: None,
        seq: None,
        initiator: initiator.clone(),
        triggered_by: TriggerType::Manual,
        runner_device_id: Some(orch.anon_device_manager.device_id()),
        lifecycle: crate::models::ExecutionLifecycle::Canonical,
    };
    Ok(StartedRecipe {
        execution,
        launch_adjustments: snapshot.launch_adjustments,
    })
}

pub(crate) async fn start_event_triggered_execution(
    orch: &Orchestrator,
    recipe: &crate::models::Recipe,
    trigger_type: TriggerType,
    event_payload: serde_json::Value,
    issue_id: Option<&str>,
    project_id: &str,
    initiator: Option<Initiator>,
) -> Result<Execution, String> {
    if recipe.is_system || crate::config::recipes::reserved_system_recipe(&recipe.id) {
        return Err(format!("Recipe '{}' requires a system launch", recipe.id));
    }
    let now = chrono::Utc::now().timestamp() as i32;

    let trigger_type_str = trigger_type.to_string();

    let db = resolve_owning_db_for_project(orch, project_id).await?;

    if let Some(issue_id) = issue_id {
        crate::upstream_contributions::filing::admit_plain_launch(&db, issue_id).await?;
    }

    let roots = orch.library_roots_async(Some(project_id)).await?;
    let mut snapshot = build_execution_snapshot_from_files(
        orch,
        &roots,
        recipe,
        issue_id,
        project_id,
        trigger_type,
        Some(event_payload),
        None,
        None,
    )?;
    resolve_graph_agents(&roots, &mut snapshot)?;
    cairn_core_base::storage::skill_prompts::share_skill_prompts(&db, &mut snapshot)
        .await
        .map_err(|e| e.to_string())?;
    let snapshot_json = snapshot.to_json()?;

    let exec_id = ids::mint_child(project_id);
    let new_execution = NewExecution {
        id: exec_id.clone(),
        recipe_id: recipe.id.clone(),
        issue_id: issue_id.map(str::to_string),
        project_id: if issue_id.is_none() {
            Some(project_id.to_string())
        } else {
            None
        },
        status: "running".to_string(),
        started_at: now,
        completed_at: None,
        snapshot: Some(snapshot_json),
        seq: None,
        initiator: initiator.clone(),
        triggered_by: trigger_type_str.clone(),
        runner_device_id: orch.anon_device_manager.device_id(),
        lifecycle: crate::models::ExecutionLifecycle::Canonical,
    };
    let (next_seq, lifecycle) = match issue_id {
        Some(issue_id) => {
            let launch = insert_issue_execution_atomic(
                db.clone(),
                orch.db.clone(),
                issue_id.to_string(),
                new_execution,
                LaunchIntent::AutomaticTrigger,
                canonical::SupersessionActor::system(),
                LaunchGates::default(),
                None,
            )
            .await?;
            stop_superseded_agents(orch, &launch.supersessions);
            settle_queue_after_filing(orch, &exec_id).await;
            (Some(launch.seq), launch.lifecycle)
        }
        None => {
            insert_execution(db.clone(), new_execution).await?;
            (None, crate::models::ExecutionLifecycle::Canonical)
        }
    };

    Ok(Execution {
        id: exec_id,
        recipe_id: recipe.id.clone(),
        released_at: None,
        release_override_json: None,
        gate_census: None,
        issue_id: issue_id.map(|s| s.to_string()),
        project_id: if issue_id.is_none() {
            Some(project_id.to_string())
        } else {
            None
        },
        status: ExecutionStatus::Running,
        started_at: now as i64,
        completed_at: None,
        seq: next_seq,
        initiator: initiator.clone(),
        triggered_by: trigger_type_str.parse().unwrap_or_default(),
        runner_device_id: Some(orch.anon_device_manager.device_id()),
        lifecycle,
    })
}

pub fn check_node_constraints(recipe: &RecipeSnapshot) -> Result<(), String> {
    let problems: Vec<String> = recipe
        .nodes
        .iter()
        .filter_map(|node| constraint_problem(recipe, node))
        .collect();
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("\n"))
    }
}

pub(crate) fn constraint_problem(recipe: &RecipeSnapshot, node: &RecipeNode) -> Option<String> {
    let constraints = &node.agent_config.as_ref()?.constraints;
    if constraints.is_empty() {
        return None;
    }
    let upstream = upstream_of(recipe, &node.id);
    constraints
        .check_references(&node.id, |id| {
            upstream.contains(id)
                && recipe
                    .nodes
                    .iter()
                    .any(|other| other.id == id && other.node_type == RecipeNodeType::Agent)
        })
        .err()
}

fn upstream_of(recipe: &RecipeSnapshot, node_id: &str) -> std::collections::HashSet<String> {
    let mut seen = std::collections::HashSet::new();
    let mut frontier = vec![node_id.to_string()];
    while let Some(current) = frontier.pop() {
        for edge in &recipe.edges {
            if matches!(
                edge.edge_type,
                RecipeEdgeType::Control | RecipeEdgeType::Context
            ) && edge.target_node_id == current
                && seen.insert(edge.source_node_id.clone())
            {
                frontier.push(edge.source_node_id.clone());
            }
        }
    }
    seen
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "value")]
pub enum LaunchSelectionOverride {
    Allotment(Vec<AllotmentEntry>),
    Concrete(ModelSelection),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectionPreview {
    allotment: Vec<AllotmentEntry>,
    pinned: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    record: Option<SelectionRecord>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    depends_on: Vec<String>,
    line: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchPlan {
    recipe: RecipeSnapshot,
    nodes: Vec<ResolvedLaunchNode>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedLaunchNode {
    node_id: String,
    agent_id: String,
    agent_name: String,
    prompt_present: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolved: Option<ResolvedAgentRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    available: Vec<ModelSelection>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedAgentRow {
    selection: ModelSelection,
    extras: RuntimeExtras,
    #[serde(skip_serializing_if = "Option::is_none")]
    fence: Option<Fence>,
    preview: SelectionPreview,
    available: Vec<ModelSelection>,
}

#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchOverrides {
    #[serde(default)]
    nodes: HashMap<String, LaunchSelectionOverride>,
    #[serde(default)]
    recipe: Option<RecipeSnapshot>,
}

fn select_execution_model(
    orch: &Orchestrator,
    project_id: &str,
    allotment: &[AllotmentEntry],
) -> Result<SelectionRecord, SelectionRefusal> {
    orch.select_models(
        Some(project_id),
        allotment,
        VerbKind::Session,
        &ResolvedConstraints::default(),
        Default::default(),
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionLaunchPreview {
    preset: Option<cairn_domain::ExecutionSettings>,
    requested: cairn_domain::RequestedExecution,
    sources: Option<cairn_domain::ExecutionSources>,
    resolved: Option<cairn_domain::EffectiveExecutionSettings>,
    model: Option<ModelSelection>,
    blocked_reason: Option<String>,
    supply_reason: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    launch_adjustments: Vec<String>,
}

pub async fn preview_execution_launch(
    orch: &Orchestrator,
    project_id: &str,
    issue_id: Option<&str>,
    recipe_id: Option<&str>,
    requested: cairn_domain::RequestedExecution,
    branch_target: Option<BranchTarget>,
) -> Result<ExecutionLaunchPreview, String> {
    let source = project_source_for_recipe(orch, project_id).await?;
    let recipe_id = recipe_id.or(requested.preset.as_deref());
    let mut response = ExecutionLaunchPreview {
        preset: None,
        requested: requested.clone(),
        sources: None,
        resolved: None,
        model: None,
        blocked_reason: None,
        supply_reason: None,
        launch_adjustments: Vec::new(),
    };
    if let Some(id) = recipe_id.filter(|id| *id != "declarative") {
        match select_recipe_for_launch(&orch.config_dir, &source, id, None) {
            Ok(file) => response.preset = file.preset.map(|preset| preset.execution),
            Err(error) => {
                response.blocked_reason = Some(error);
                return Ok(response);
            }
        }
    }
    let defaults = cairn_domain::ExecutionSettings::default();
    if let Ok(settings) = requested
        .settings
        .resolve(response.preset.as_ref().unwrap_or(&defaults))
    {
        response.sources = Some(settings.source.clone());
        response.resolved = Some(settings);
    }
    let result = compose_launch_snapshot(
        orch,
        issue_id,
        recipe_id,
        project_id,
        Some(LaunchCustomization::Contract(requested.clone())),
        None,
        branch_target,
        None,
        TriggerType::Manual,
        None,
        None,
    )
    .await;
    match result {
        Ok((_, snapshot)) => {
            response.launch_adjustments = snapshot.launch_adjustments;
            if let Some(cairn_domain::ResolvedExecution::Declarative { settings, .. }) =
                snapshot.provenance.map(|record| record.resolved)
            {
                match select_execution_model(orch, project_id, &settings.models) {
                    Ok(selection) => response.model = Some(selection.chosen),
                    Err(SelectionRefusal::NoSupply(refusal)) => {
                        response.supply_reason = Some(refusal.reason);
                    }
                    Err(error) => response.blocked_reason = Some(error.into()),
                }
                response.sources = Some(settings.source.clone());
                response.resolved = Some(*settings);
            } else {
                response.resolved = None;
                response.sources = None;
            }
        }
        Err(error) => response.blocked_reason = Some(error),
    }
    Ok(response)
}

pub async fn resolve_recipe_launch(
    orch: &Orchestrator,
    recipe_id: &str,
    project_id: &str,
    _issue_id: Option<&str>,
    overrides: Option<LaunchOverrides>,
) -> Result<LaunchPlan, String> {
    let source = project_source_for_recipe(orch, project_id).await?;
    let roots = library_roots::roots(&orch.config_dir, Some(&source));
    let file = select_recipe_for_launch(&orch.config_dir, &source, recipe_id, None)?;
    let mut recipe = file.recipe;
    if let Some(preset) = file.preset {
        let mut settings = cairn_domain::ExecutionSettings::default().resolve(&preset.execution)?;
        resolve_execution_owner(
            &roots,
            &mut settings,
            None,
            preset.branch_targets.first().copied().unwrap_or_default(),
        )?;
        let mut scoped = preset.compile(&settings, None)?;
        scoped.id = recipe.id;
        recipe = scoped;
    }
    let overrides = overrides.unwrap_or_default();

    let recipe_snapshot = overrides.recipe.clone().unwrap_or_else(|| RecipeSnapshot {
        id: recipe.id.clone(),
        name: recipe.name.clone(),
        description: recipe.description.clone(),
        trigger: recipe.trigger.clone(),
        nodes: recipe.nodes.clone(),
        edges: recipe.edges.clone(),
    });

    let serves_session = crate::execution::launch_preview::session_admitter(orch, project_id);
    let ladder = orch.models_ladder(Some(project_id))?;
    let offered = crate::execution::launch_preview::ladder_session_offers(
        orch,
        project_id,
        &ladder,
        &serves_session,
    )?;
    let nodes = resolve_launch_nodes(
        &recipe_snapshot,
        &overrides,
        &ladder.default_models,
        offered,
        |agent_id| config_agents::get_agent(&roots, agent_id).map_err(|e| e.to_string()),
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

    Ok(LaunchPlan {
        recipe: recipe_snapshot,
        nodes,
    })
}

fn resolve_launch_nodes(
    recipe: &RecipeSnapshot,
    overrides: &LaunchOverrides,
    default_models: &[AllotmentEntry],
    offered: Vec<ModelSelection>,
    load_agent: impl Fn(&str) -> Result<Option<config_agents::FileAgent>, String>,
    select: impl Fn(&[AllotmentEntry], &ResolvedConstraints) -> Result<SelectionRecord, String>,
    serves_session: impl Fn(&ModelSelection) -> Result<(), String>,
) -> Vec<ResolvedLaunchNode> {
    let union = |selection: Option<&ModelSelection>| -> Vec<ModelSelection> {
        let mut list = offered.clone();
        if let Some(selection) = selection {
            if !list.contains(selection) {
                list.push(selection.clone());
            }
        }
        list
    };
    let agent_nodes: Vec<(&RecipeNode, String)> = recipe
        .nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent)
        .filter_map(|node| {
            let agent_id = node.agent_config.as_ref()?.agent_config_id.clone()?;
            Some((node, agent_id))
        })
        .collect();

    let mut agents: HashMap<String, config_agents::FileAgent> = HashMap::new();
    let mut failed: HashMap<String, String> = HashMap::new();
    let mut steps = Vec::new();
    for (node, agent_id) in &agent_nodes {
        match load_agent(agent_id) {
            Ok(Some(agent)) => {
                let node_models = node.agent_config.as_ref().and_then(|c| c.models.clone());
                let (allotment, pin) = match overrides.nodes.get(&node.id) {
                    Some(LaunchSelectionOverride::Concrete(pin)) => (Vec::new(), Some(pin.clone())),
                    Some(LaunchSelectionOverride::Allotment(allotment)) => {
                        (allotment.clone(), None)
                    }
                    None => (
                        crate::execution::model_selection::effective_allotment(
                            node_models.as_deref(),
                            &agent.models,
                            default_models,
                        ),
                        None,
                    ),
                };
                steps.push(crate::execution::launch_preview::StepInput {
                    node_id: node.id.clone(),
                    agent_id: Some(agent_id.clone()),
                    allotment,
                    pin,
                    stored: None,
                });
                agents.insert(node.id.clone(), agent);
            }
            Ok(None) => {
                failed.insert(
                    node.id.clone(),
                    format!("Agent config not found: {agent_id}"),
                );
            }
            Err(e) => {
                failed.insert(
                    node.id.clone(),
                    format!("Failed to load agent '{agent_id}': {e}"),
                );
            }
        }
    }
    let mut previews: HashMap<String, crate::execution::launch_preview::StepPreview> =
        crate::execution::launch_preview::preview_steps(recipe, &steps, select, serves_session)
            .into_iter()
            .map(|preview| (preview.node_id.clone(), preview))
            .collect();

    let mut nodes = Vec::new();
    for (node, agent_id) in &agent_nodes {
        let (Some(preview), Some(agent)) = (previews.remove(&node.id), agents.remove(&node.id))
        else {
            let error = failed
                .remove(&node.id)
                .unwrap_or_else(|| format!("Agent config not found: {agent_id}"));
            nodes.push(ResolvedLaunchNode {
                node_id: node.id.clone(),
                agent_id: agent_id.clone(),
                agent_name: agent_id.clone(),
                prompt_present: false,
                resolved: None,
                error: Some(error),
                available: union(None),
            });
            continue;
        };
        let crate::execution::launch_preview::StepPreview {
            allotment,
            pin,
            depends_on,
            pick,
            ..
        } = preview;
        use crate::execution::launch_preview::StepPick;
        let row = match pick {
            Ok(StepPick::Predicted(record) | StepPick::Chosen(record)) => Ok(record),
            Ok(StepPick::PinnedUnplaced) => Err(String::new()),
            Err(error) => Err(error),
        };
        let (resolved, error) = match (row, pin) {
            (Ok(record), pin) => {
                let selection = pin.clone().unwrap_or_else(|| record.chosen.clone());
                let line = match (&pin, depends_on.is_empty()) {
                    (Some(pin), _) => format!("pinned to {}", model_ref(pin)),
                    (None, true) => record.provenance.clone(),
                    (None, false) => format!(
                        "depends on {}: would pick now {}",
                        depends_on.join(", "),
                        record.provenance
                    ),
                };
                (
                    Some(ResolvedAgentRow {
                        extras: if pin.is_some() {
                            RuntimeExtras::default()
                        } else {
                            record.extras.clone()
                        },
                        available: union(Some(&selection)),
                        selection,
                        fence: agent.fence,
                        preview: SelectionPreview {
                            allotment: if pin.is_some() { Vec::new() } else { allotment },
                            pinned: pin.is_some(),
                            record: Some(record),
                            depends_on,
                            line,
                        },
                    }),
                    None,
                )
            }
            (Err(error), Some(pin)) if error.is_empty() => (
                Some(ResolvedAgentRow {
                    extras: RuntimeExtras::default(),
                    available: union(Some(&pin)),
                    fence: agent.fence,
                    preview: SelectionPreview {
                        allotment: Vec::new(),
                        pinned: true,
                        record: None,
                        depends_on,
                        line: format!("pinned to {}", model_ref(&pin)),
                    },
                    selection: pin,
                }),
                None,
            ),
            (Err(error), _) => (None, Some(error)),
        };
        let available = resolved
            .as_ref()
            .map(|row| row.available.clone())
            .unwrap_or_else(|| union(None));
        nodes.push(ResolvedLaunchNode {
            node_id: node.id.clone(),
            agent_id: agent_id.clone(),
            agent_name: agent.name.clone(),
            prompt_present: !agent.prompt.is_empty(),
            resolved,
            error,
            available,
        });
    }
    nodes
}

pub(crate) async fn project_source_for_recipe(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<ProjectSourceContext, String> {
    ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, project_id).await
}

pub(super) struct NewExecution {
    pub(super) id: String,
    pub(super) recipe_id: String,
    pub(super) issue_id: Option<String>,
    pub(super) project_id: Option<String>,
    pub(super) status: String,
    pub(super) started_at: i32,
    pub(super) completed_at: Option<i32>,
    pub(super) snapshot: Option<String>,
    pub(super) seq: Option<i32>,
    pub(super) initiator: Option<Initiator>,
    pub(super) triggered_by: String,
    pub(super) runner_device_id: String,
    pub(super) lifecycle: crate::models::ExecutionLifecycle,
}

#[cfg(test)]
pub(crate) async fn file_held_with_observed_satisfaction(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    issue_id: &str,
    recipe_id: &str,
    snapshot: String,
    gates: Vec<String>,
    satisfied: std::collections::HashSet<String>,
) -> Result<String, String> {
    let exec_id = ids::mint_child(issue_id);
    insert_issue_execution_atomic(
        db,
        orch.db.clone(),
        issue_id.to_string(),
        NewExecution {
            id: exec_id.clone(),
            recipe_id: recipe_id.to_string(),
            issue_id: Some(issue_id.to_string()),
            project_id: None,
            status: "held".to_string(),
            started_at: 1,
            completed_at: None,
            snapshot: Some(snapshot),
            seq: None,
            initiator: None,
            triggered_by: TriggerType::Manual.to_string(),
            runner_device_id: orch.anon_device_manager.device_id(),
            lifecycle: crate::models::ExecutionLifecycle::Canonical,
        },
        LaunchIntent::NewAttempt,
        canonical::SupersessionActor::operator_ui(),
        LaunchGates {
            predicates: gates,
            satisfied,
            filed_at: orch.services.clock.now(),
            principal: None,
        },
        None,
    )
    .await?;
    Ok(exec_id)
}

#[derive(Default)]
struct LaunchGates {
    predicates: Vec<String>,
    satisfied: std::collections::HashSet<String>,
    filed_at: i64,
    principal: Option<crate::execution::gates::cancellation::Actor>,
}

struct IssueLaunch {
    seq: i32,
    lifecycle: crate::models::ExecutionLifecycle,
    supersessions: Vec<crate::execution::canonical::Supersession>,
}

#[allow(clippy::too_many_arguments)]
async fn insert_issue_execution_atomic(
    db: Arc<LocalDb>,
    dbs: Arc<cairn_core_base::db::DbState>,
    issue_id: String,
    mut execution: NewExecution,
    intent: LaunchIntent,
    actor: crate::execution::canonical::SupersessionActor,
    gates: LaunchGates,
    reservation: Option<String>,
) -> Result<IssueLaunch, String> {
    let LaunchGates {
        predicates: gates,
        satisfied,
        filed_at,
        principal,
    } = gates;
    if !gates.is_empty() && intent == LaunchIntent::AutomaticTrigger {
        return Err(
            "an automatic launch cannot be held: `after:` gates are set by whoever files the \
             execution"
                .to_string(),
        );
    }
    let own_db = db.clone();
    db.write(move |conn| {
        let issue_id = issue_id.clone();
        let actor = actor.clone();
        let principal = principal.clone();
        let gates = gates.clone();
        let satisfied = satisfied.clone();
        let dbs = dbs.clone();
        let own_db = own_db.clone();
        let reservation = reservation.clone();
        let mut execution = NewExecution {
            id: execution.id.clone(),
            recipe_id: execution.recipe_id.clone(),
            issue_id: execution.issue_id.clone(),
            project_id: execution.project_id.clone(),
            status: execution.status.clone(),
            started_at: execution.started_at,
            completed_at: execution.completed_at,
            snapshot: execution.snapshot.take(),
            seq: execution.seq,
            initiator: execution.initiator.clone(),
            triggered_by: execution.triggered_by.clone(),
            runner_device_id: execution.runner_device_id.clone(),
            lifecycle: execution.lifecycle,
        };
        Box::pin(async move {
            use crate::upstream_contributions::filing;
            let remembered = filing::remembered_conn(conn, &issue_id).await?;
            if reservation.is_none() && remembered.is_some() {
                return Err(filing::plain_launch_refusal());
            }
            if let Some(reservation) = reservation.as_deref() {
                let mut claim = conn.query(
                    "SELECT 1 FROM upstream_contributions
                      WHERE id = ?1 AND claim_execution_id = ?2 AND claim_issue_id = ?3
                        AND id = json_extract(?4, '$.contribution.contributionId')
                        AND upstream_full_name = json_extract(?4, '$.contribution.upstreamFullName')
                        AND pr_number = json_extract(?4, '$.contribution.prNumber')
                        AND head_repository = json_extract(?4, '$.contribution.headRepository')
                        AND head_ref = json_extract(?4, '$.contribution.headRef')
                        AND base_ref = json_extract(?4, '$.contribution.baseRef')",
                    params![reservation, execution.id.as_str(), issue_id.as_str(), execution.snapshot.as_deref()],
                ).await?;
                if gates.is_empty() || claim.next().await?.is_none() {
                    return Err(cairn_core_base::storage::DbError::internal(
                        "A stewarding launch needs a matching contribution reservation and adopt gate. Nothing was filed.",
                    ));
                }
            }
            let now = chrono::Utc::now().timestamp();
            crate::execution::gates::authoring::refuse_cycles_conn(
                conn, &dbs, &own_db, &issue_id, None, &gates, &satisfied,
            )
            .await?;
            let seq = crate::execution::canonical::next_seq_conn(conn, &issue_id).await?;
            let held = !gates.is_empty();

            let mut supersessions = if intent.supersedes() {
                crate::execution::canonical::supersede_pending_conn(
                    conn, &issue_id, execution.id.as_str(), &actor, now,
                ).await?
            } else {
                Vec::new()
            };
            if intent.supersedes() && !held {
                supersessions.extend(
                crate::execution::canonical::supersede_canonical_conn(
                    conn,
                    &issue_id,
                    execution.id.as_str(),
                    &actor,
                    now,
                )
                .await?);
            }

            let lifecycle = match intent {
                LaunchIntent::NewAttempt if held => crate::models::ExecutionLifecycle::Pending,
                LaunchIntent::NewAttempt => crate::models::ExecutionLifecycle::Canonical,
                LaunchIntent::ParallelAlternative => crate::models::ExecutionLifecycle::Parallel,
                LaunchIntent::AutomaticTrigger => {
                    if crate::execution::canonical::issue_has_canonical_execution(conn, &issue_id)
                        .await?
                    {
                        crate::models::ExecutionLifecycle::Parallel
                    } else {
                        crate::models::ExecutionLifecycle::Canonical
                    }
                }
            };

            execution.seq = Some(seq);
            execution.lifecycle = lifecycle;
            if let Some(contribution_id) = reservation.as_deref() {
                cairn_db::storage::upstream_contributions::settle_claim_conn(
                    conn,
                    contribution_id,
                    execution.id.as_str(),
                )
                .await?;
            }
            insert_execution_conn(conn, &execution).await?;
            if let Some(principal) = principal {
                conn.execute(
                    "UPDATE executions SET filing_principal_kind = ?2, filing_principal_id = ?3 WHERE id = ?1",
                    params![execution.id.as_str(), principal.kind.as_str(), principal.id.as_deref()],
                ).await?;
            }
            if held {
                let gate_ids = cairn_workflow::gates::store::insert_gates_conn(
                    conn,
                    execution.id.as_str(),
                    &gates,
                    filed_at,
                )
                .await?;
                for (gate_id, predicate) in gate_ids.iter().zip(&gates) {
                    if satisfied.contains(predicate) {
                        cairn_workflow::gates::store::record_outcome_conn(
                            conn,
                            gate_id,
                            "satisfied",
                            Some(now),
                        )
                        .await?;
                    }
                }
            }
            let (project_id, merged, closed, done) = {
                use cairn_core_base::storage::RowExt;
                let mut rows = conn
                    .query(
                        "SELECT project_id, merged_at IS NOT NULL, closed_at IS NOT NULL, done_at IS NOT NULL
                           FROM issues WHERE id = ?1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => (
                        row.opt_text(0)?,
                        row.i64(1)? != 0,
                        row.i64(2)? != 0,
                        row.i64(3)? != 0,
                    ),
                    None => (None, false, false, false),
                }
            };
            let project_id = project_id.as_deref();
            for supersession in &supersessions {
                let _ = cairn_db::stored_status::executions::set_superseded(
                    conn,
                    &supersession.superseded_execution_id,
                    project_id,
                    Some(i64::from(seq)),
                )
                .await?;
            }
            if held {
                let _ = cairn_db::stored_status::executions::set_held(
                    conn,
                    execution.id.as_str(),
                    project_id,
                )
                .await?;
                use cairn_db::stored_status::executions::{set_issue_resolved, IssueResolution};
                for (resolved, resolution) in [
                    (merged, IssueResolution::Merged),
                    (closed, IssueResolution::Closed),
                    (done, IssueResolution::Done),
                ] {
                    if resolved {
                        let _ = set_issue_resolved(conn, &issue_id, project_id, resolution).await?;
                    }
                }
            }
            crate::transitions::outcome::recompute_issue_status_conn(conn, &issue_id).await?;

            Ok(IssueLaunch {
                seq,
                lifecycle,
                supersessions,
            })
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) fn stop_superseded_agents(
    orch: &Orchestrator,
    supersessions: &[crate::execution::canonical::Supersession],
) {
    for supersession in supersessions {
        log::info!(
            "superseded execution {}: interrupting {} frozen job(s)",
            &supersession.superseded_execution_id
                [..supersession.superseded_execution_id.len().min(8)],
            supersession.stop_targets.len(),
        );
        for job_id in &supersession.stop_targets {
            if let Err(error) = crate::orchestrator::lifecycle::stop_job(orch, job_id) {
                log::warn!(
                    "superseded job {}: interrupt failed, leaving it fenced: {error}",
                    &job_id[..job_id.len().min(8)]
                );
            }
        }
    }
}

async fn insert_execution_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution: &NewExecution,
) -> cairn_core_base::storage::DbResult<()> {
    let provenance = execution
        .snapshot
        .as_deref()
        .map(serde_json::from_str::<ExecutionSnapshot>)
        .transpose()
        .map_err(|error| cairn_core_base::storage::DbError::Row(error.to_string()))?
        .and_then(|snapshot| snapshot.provenance)
        .unwrap_or_else(|| cairn_domain::ExecutionProvenance::legacy(execution.recipe_id.clone()));
    let (requested, resolved) = cairn_db::execution_provenance::encode(&provenance)?;
    conn.execute(
        "INSERT INTO executions (
            id, recipe_id, issue_id, project_id, status, started_at,
            completed_at, snapshot, seq, initiator_sub,
            initiator_org_id, triggered_by, runner_device_id, lifecycle, requested, resolved
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        params![
            execution.id.as_str(),
            execution.recipe_id.as_str(),
            execution.issue_id.as_deref(),
            execution.project_id.as_deref(),
            execution.status.as_str(),
            execution.started_at,
            execution.completed_at,
            execution.snapshot.as_deref(),
            execution.seq,
            execution.initiator.as_ref().map(|i| i.sub.as_str()),
            execution.initiator.as_ref().map(|i| i.org_id.as_str()),
            execution.triggered_by.as_str(),
            execution.runner_device_id.as_str(),
            execution.lifecycle.to_string(),
            requested.as_str(),
            resolved.as_str(),
        ],
    )
    .await?;
    Ok(())
}

pub(super) async fn insert_execution(
    db: Arc<LocalDb>,
    execution: NewExecution,
) -> Result<(), String> {
    db.write(move |conn| {
        let execution = NewExecution {
            id: execution.id.clone(),
            recipe_id: execution.recipe_id.clone(),
            issue_id: execution.issue_id.clone(),
            project_id: execution.project_id.clone(),
            status: execution.status.clone(),
            started_at: execution.started_at,
            completed_at: execution.completed_at,
            snapshot: execution.snapshot.clone(),
            seq: execution.seq,
            initiator: execution.initiator.clone(),
            triggered_by: execution.triggered_by.clone(),
            runner_device_id: execution.runner_device_id.clone(),
            lifecycle: execution.lifecycle,
        };
        Box::pin(async move { insert_execution_conn(conn, &execution).await })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) async fn resolve_filed_recipe_id(
    orch: &Orchestrator,
    project_id: &str,
    recipe: Option<&str>,
) -> Result<Option<crate::execution::recipe_resolution::FiledRecipe>, String> {
    use crate::execution::recipe_resolution::FiledRecipe;
    let Some(recipe) = recipe.map(str::trim).filter(|recipe| !recipe.is_empty()) else {
        return Ok(None);
    };
    let roots = orch.library_roots_async(Some(project_id)).await?;
    let resolved = crate::config::recipes::get_recipe(&roots, recipe)?;
    if resolved.is_some()
        && matches!(
            cairn_config::library::LibraryRef::parse(
                cairn_config::library::LibraryKind::Recipe,
                recipe
            ),
            Ok(cairn_config::library::LibraryRef::Pack { .. })
        )
    {
        return Ok(Some(FiledRecipe::named(recipe)));
    }
    let (id, former_name) = carry_former_name(&roots, recipe)?;
    Ok(Some(FiledRecipe { id, former_name }))
}

pub(crate) fn carry_former_name(
    roots: &LibraryRoots,
    id: &str,
) -> Result<(String, Option<String>), String> {
    if let Some(file_recipe) = crate::config::recipes::get_recipe(roots, id)? {
        return Ok((file_recipe.recipe.id, None));
    }
    if let Some(current) = crate::execution::recipe_resolution::current_recipe_name(id) {
        if let Some(file_recipe) = crate::config::recipes::get_recipe(roots, current)? {
            return Ok((file_recipe.recipe.id, Some(id.to_string())));
        }
    }
    Ok((id.to_string(), None))
}

async fn resolve_owning_db_for_project(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Arc<LocalDb>, String> {
    cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())
}

#[allow(clippy::too_many_arguments)]
fn build_execution_snapshot_from_files(
    orch: &Orchestrator,
    roots: &LibraryRoots,
    recipe: &crate::models::Recipe,
    issue_id: Option<&str>,
    project_id: &str,
    trigger_type: TriggerType,
    event_payload: Option<serde_json::Value>,
    provenance: Option<cairn_domain::ExecutionProvenance>,
    worker: Option<cairn_domain::SystemWorker>,
) -> Result<ExecutionSnapshot, String> {
    let recipe = recipe.clone();
    orch.refuse_unanswerable_decisions(&recipe.nodes, Some(project_id))?;
    let recipe_snapshot = RecipeSnapshot {
        id: recipe.id.clone(),
        name: recipe.name,
        description: recipe.description,
        trigger: recipe.trigger,
        nodes: recipe.nodes.clone(),
        edges: recipe.edges,
    };
    check_node_constraints(&recipe_snapshot)?;
    let all_skills = load_all_skills(roots);
    let agent_ids: Vec<String> = recipe
        .nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent)
        .filter_map(|node| {
            node.agent_config
                .as_ref()
                .and_then(|config| config.agent_config_id.clone())
        })
        .collect();
    let trigger_context = TriggerContext {
        issue_id: issue_id.map(str::to_string),
        project_id: project_id.to_string(),
        trigger_type,
        event_payload,
        initiated_via: None,
    };
    let mut snapshot = ExecutionSnapshot::new(
        recipe_snapshot,
        Default::default(),
        Default::default(),
        trigger_context,
    );
    snapshot.provenance = provenance;
    for agent_id in agent_ids {
        let agent = if worker.is_some_and(|worker| agent_id == worker.agent_id()) {
            Some(config_agents::resolve_core_system_agent(roots, &agent_id)?.item)
        } else {
            config_agents::get_agent(roots, &agent_id).ok().flatten()
        };
        if let Some(file_agent) = agent {
            for (skill_id, skill_snapshot) in &all_skills {
                snapshot
                    .skills
                    .entry(skill_id.clone())
                    .or_insert_with(|| skill_snapshot.clone());
            }
            snapshot.agents.insert(agent_id, file_agent.snapshot());
        }
    }
    Ok(snapshot)
}

fn resolve_graph_agents(
    roots: &LibraryRoots,
    snapshot: &mut ExecutionSnapshot,
) -> Result<(), String> {
    let mut resolved = std::collections::HashMap::new();
    for node in &mut snapshot.recipe.nodes {
        if node.node_type != RecipeNodeType::Agent {
            continue;
        }
        let Some(id) = node
            .agent_config
            .as_mut()
            .and_then(|config| config.agent_config_id.as_mut())
        else {
            continue;
        };
        if let Some(canonical) = resolved.get(id) {
            *id = String::clone(canonical);
            continue;
        }
        if snapshot.agents.contains_key(id) || config_agents::retired_agent(id).is_none() {
            continue;
        }
        let launch = config_agents::resolve_delegate_launch(roots, id)
            .map_err(|error| format!("Cannot bind recipe node '{}': {error}", node.id))?;
        let canonical = launch.agent.id.clone();
        resolved.insert(id.clone(), canonical.clone());
        *id = canonical.clone();
        snapshot
            .agents
            .entry(canonical)
            .or_insert_with(|| launch.agent.snapshot());
        snapshot.launch_adjustments.extend(launch.adjustment);
    }
    if !snapshot.agents.is_empty() && snapshot.skills.is_empty() {
        snapshot.skills = load_all_skills(roots);
    }
    Ok(())
}

fn load_all_skills(roots: &LibraryRoots) -> std::collections::HashMap<String, SkillSnapshot> {
    let mut skills = std::collections::HashMap::new();
    if let Ok(file_skills) = config_skills::list_skills(roots) {
        for result in file_skills {
            if let ConfigResult::Ok(skill) = result {
                skills
                    .entry(skill.id.clone())
                    .or_insert_with(|| SkillSnapshot {
                        id: skill.id,
                        name: skill.name,
                        description: skill.description,
                        prompt: crate::models::SkillPrompt::inline(skill.prompt),
                        allowed_tools: skill.allowed_tools,
                    });
            }
        }
    }
    skills
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::allotment::parse_model_ref;

    #[test]
    fn execution_owner_preflight_pins_addons_and_refuses_incompatible_roles() {
        use cairn_config::library::{test_support, LibraryKind, ProjectTrust};
        use cairn_domain::ExecutionSettings;
        use serde_json::json;

        let home = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        test_support::install_pack_lock(home.path(), "core", &[(LibraryKind::Addon, "removed")]);
        let roots = LibraryRoots::workspace(home.path()).with_project(test_support::project(
            repo.path(),
            "sample",
            ProjectTrust::Untrusted,
        ));
        let write = |kind, id, body| test_support::write_item(home.path(), kind, id, body);
        write(
            LibraryKind::Agent,
            "agent",
            "---\nname: Agent\ndescription: Fixture agent\nmodels: [sm]\n---\nOwner",
        );
        write(
            LibraryKind::Agent,
            "reader",
            "---\nname: Reader\ndescription: Fixture agent\nreadOnly: true\n---\nReader",
        );
        for (id, definition) in [
            (
                "plan",
                include_str!("../../../../packs/core/addons/plan.md"),
            ),
            (
                "team",
                include_str!("../../../../packs/core/addons/team.md"),
            ),
            (
                "coordinate",
                include_str!("../../../../packs/core/addons/coordinate.md"),
            ),
        ] {
            write(LibraryKind::Addon, id, definition);
        }
        write(LibraryKind::Addon, "invalid", "---\nunknown: true\n---\n");
        test_support::write_pack_item(
            home.path(),
            "core",
            LibraryKind::Agent,
            "inference-profiler",
            "---\nname: Inference profiler\ndescription: Fixture agent\nsystem: true\n---\nSystem",
        );
        test_support::write_item(
            &repo.path().join(".cairn"),
            LibraryKind::Addon,
            "local-addon",
            "---\nname: Project addon\n---\nLocal",
        );

        let resolve = |input, target| {
            let mut settings = serde_json::from_value::<ExecutionSettings>(input)
                .unwrap()
                .resolve(&ExecutionSettings::default())
                .unwrap();
            resolve_execution_owner(&roots, &mut settings, None, target)?;
            Ok::<_, String>(settings)
        };
        let effective = resolve(
            json!({"agent":"reader","addons":["team","PLAN","team"]}),
            BranchTarget::New,
        )
        .unwrap();
        assert_eq!(effective.addons, ["plan", "team"]);
        assert_eq!(effective.models, [AllotmentEntry::Pool("lg".into())]);
        assert!(effective.addons_pinned.iter().all(|pin| {
            pin.address.starts_with("cairn://") && !pin.revision.is_empty() && !pin.body.is_empty()
        }));
        let refusals = [
            (
                json!({"agent":"reader","addons":[]}),
                BranchTarget::New,
                "read-only",
            ),
            (
                json!({"addons":["coordinate"],"deliver":"report"}),
                BranchTarget::New,
                "Use a Thread",
            ),
            (
                json!({"addons":["coordinate"]}),
                BranchTarget::Base,
                "Use a Thread",
            ),
            (
                json!({"addons":["coordinate","team"],"agent":"reader"}),
                BranchTarget::New,
                "Use a Thread",
            ),
            (
                json!({"agent":"inference-profiler","addons":[]}),
                BranchTarget::New,
                "system worker",
            ),
        ];
        for (input, target, expected) in refusals {
            let refusal = resolve(input, target).unwrap_err();
            assert!(refusal.contains(expected), "{refusal}");
        }
        for (id, expected) in [
            ("absent", "not found"),
            ("cairn://packs/core/addons/removed", "was removed"),
            ("invalid", "unknown"),
            ("local-addon", "has not been trusted"),
        ] {
            let refusal = resolve(json!({"addons":[id]}), BranchTarget::New)
                .unwrap_err()
                .to_ascii_lowercase();
            assert!(refusal.contains(expected), "{refusal}");
        }
    }

    #[test]
    fn a_former_name_is_carried_only_when_no_file_answers_it() {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        std::fs::write(
            config_dir.join("recipes/build.yaml"),
            include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"),
        )
        .unwrap();
        let roots = LibraryRoots::workspace(config_dir);
        assert_eq!(
            carry_former_name(&roots, "PlanBuild").unwrap(),
            ("build".to_string(), Some("PlanBuild".to_string()))
        );
        std::fs::write(
            config_dir.join("recipes/planbuild.yaml"),
            include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"),
        )
        .unwrap();
        assert_eq!(
            carry_former_name(&roots, "planbuild").unwrap(),
            ("planbuild".to_string(), None)
        );
    }
    use crate::execution::model_selection::tests::{run_entries, windows};
    use crate::models::{AgentNodeConfig, Model, NodePosition, RecipeEdge, RecipeTrigger};
    use cairn_config::allotment::NodeConstraints;
    #[allow(unused_imports)]
    use cairn_config::library::{LibraryRoots, Origin};

    fn install_declarative_fixture(orch: &Orchestrator) {
        for (path, body) in [
            (
                "agents/agent.md",
                include_str!("../../../../packs/core/agents/agent.md"),
            ),
            (
                "agents/review.md",
                include_str!("../../../../packs/core/agents/review.md"),
            ),
            (
                "addons/plan.md",
                include_str!("../../../../packs/core/addons/plan.md"),
            ),
            (
                "recipes/build.yaml",
                include_str!("../../../../packs/core/recipes/build.yaml"),
            ),
        ] {
            let path = orch.config_dir.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        }
    }

    #[tokio::test]
    async fn default_filing_and_preview_survive_exhausted_supply() {
        use crate::execution::filing::{resolve_filing, start_execution_from_collection};
        use crate::execution::gates::{
            authoring::parse_after,
            sweep::testing::{env, execution},
        };
        use crate::execution::model_selection::tests::{band, discovered, rung};
        use cairn_models::types::{catalog::ProviderModelCatalog, usage::ProviderUsageSnapshot};
        use serde_json::json;

        let env = env("declarative-filing-supply.db").await;
        let orch = &env.orch;
        install_declarative_fixture(orch);
        orch.update_settings(crate::models::UpdateSettings {
            enabled_providers: Some(vec!["openrouter".into()]),
            models: Some(cairn_config::allotment::ModelsConfig {
                pools: ["sm", "md", "lg"].into_iter().map(band).collect(),
                ladder: vec![rung("openrouter/fixture/model", "md")],
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: "openrouter".into(),
            models: vec![discovered("fixture/model", &[], None)],
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });

        let preview =
            || preview_execution_launch(orch, "p", Some("i2"), None, Default::default(), None);
        let available = preview().await.unwrap();
        assert!(available.model.is_some(), "{:?}", available.blocked_reason);
        let (_, snapshot) =
            prepare_issue_launch(orch, Some("i2"), "build", "p", None, None, None, None)
                .await
                .unwrap();
        assert!(matches!(
            snapshot.provenance.unwrap().resolved,
            cairn_domain::ResolvedExecution::Declarative {
                tier: None,
                effort: None,
                ..
            }
        ));
        let now = chrono::Utc::now().timestamp();
        let (mut window, _) = windows("claude").unwrap();
        window[0].used_percent = 100.0;
        window[0].remaining_percent = 0.0;
        window[0].resets_at = Some(now + 3600);
        orch.provider_usage_snapshots
            .record(
                None,
                ProviderUsageSnapshot {
                    backend: "openrouter".into(),
                    source: "fixture".into(),
                    captured_at: now,
                    windows: window,
                    ..Default::default()
                },
            )
            .unwrap();

        let exhausted = preview().await.unwrap();
        assert!(
            exhausted.blocked_reason.is_none(),
            "{:?}",
            exhausted.blocked_reason
        );
        assert!(exhausted.supply_reason.is_some());
        assert!(exhausted.model.is_none());
        assert_eq!(
            exhausted.resolved.unwrap().models,
            available.resolved.unwrap().models
        );

        let filing = resolve_filing(orch, "prj", 2, None, Default::default(), None)
            .await
            .unwrap();
        assert_eq!(filing.resolution.recipe, "build");
        let after = parse_after(
            Some(&json!([{
                "fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "merged"
            }])),
            "after",
        )
        .unwrap();
        start_execution_from_collection(
            orch,
            "prj",
            2,
            filing,
            None,
            None,
            None,
            LaunchIntent::NewAttempt,
            after,
        )
        .await
        .unwrap();
        let (id, status, released, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released, jobs), ("held", None, 0));
        let stored = env
            .db
            .query_opt_text("SELECT snapshot FROM executions WHERE id = ?1", (id,))
            .await
            .unwrap()
            .unwrap();
        let snapshot: ExecutionSnapshot = serde_json::from_str(&stored).unwrap();
        assert!(matches!(
            snapshot.provenance.unwrap().resolved,
            cairn_domain::ResolvedExecution::Declarative {
                tier: None,
                effort: None,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn standalone_base_preview_and_launch_agree_on_delivery() {
        use crate::execution::gates::sweep::testing::env;
        use serde_json::json;

        let env = env("declarative-base-delivery.db").await;
        install_declarative_fixture(&env.orch);
        for (deliver, refused) in [
            (json!("pr"), true),
            (
                json!({"pr": true, "artifact": {"artifact": "result"}}),
                true,
            ),
            (json!("report"), false),
            (json!("none"), false),
        ] {
            let requested = cairn_domain::RequestedExecution {
                preset: None,
                settings: serde_json::from_value(json!({"deliver": deliver, "review": false}))
                    .unwrap(),
            };
            let preview = preview_execution_launch(
                &env.orch,
                "p",
                Some("i2"),
                None,
                requested.clone(),
                Some(BranchTarget::Base),
            )
            .await
            .unwrap();
            let launch = prepare_issue_launch(
                &env.orch,
                Some("i2"),
                "declarative",
                "p",
                Some(LaunchCustomization::Contract(requested)),
                Some(BranchTarget::Base),
                None,
                None,
            )
            .await;
            if refused {
                let Err(error) = launch else {
                    panic!("cannot publish a PR on base");
                };
                assert!(error.contains("requires a new branch"), "{error}");
                assert_eq!(preview.blocked_reason.as_deref(), Some(error.as_str()));
            } else {
                assert_eq!(launch.unwrap().1.branch_target, BranchTarget::Base);
                assert!(preview.resolved.is_some());
            }
        }
    }

    async fn pending_filing(
        env: &crate::execution::gates::sweep::testing::Env,
        id: &str,
        intent: LaunchIntent,
        held: bool,
    ) -> Result<IssueLaunch, String> {
        insert_issue_execution_atomic(
            env.db.clone(),
            env.orch.db.clone(),
            "i2".into(),
            NewExecution {
                id: id.into(),
                recipe_id: "recipe".into(),
                issue_id: Some("i2".into()),
                project_id: Some("p".into()),
                status: if held { "held" } else { "running" }.into(),
                started_at: 1,
                completed_at: None,
                snapshot: None,
                seq: None,
                initiator: None,
                triggered_by: TriggerType::Manual.to_string(),
                runner_device_id: "test-device".into(),
                lifecycle: crate::models::ExecutionLifecycle::Canonical,
            },
            intent,
            canonical::SupersessionActor {
                kind: "agent",
                reference: Some("filing-node".into()),
            },
            LaunchGates {
                predicates: if held {
                    vec![r#"{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}"#.into()]
                } else {
                    Vec::new()
                },
                filed_at: 10,
                ..Default::default()
            },
            None,
        )
        .await
    }

    async fn pending_state(env: &crate::execution::gates::sweep::testing::Env, id: &str) -> String {
        env.db
            .query_opt_text(
                "SELECT lifecycle FROM executions WHERE id = ?1",
                params![id],
            )
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn plain_insert_rechecks_stewardship_after_preflight() {
        use crate::execution::gates::sweep::testing::{count, env};
        use crate::upstream_contributions::filing::admit_plain_launch;

        let env = env("remembered-admission.db").await;
        admit_plain_launch(&env.db, "i2").await.unwrap();

        pending_filing(&env, "steward", LaunchIntent::NewAttempt, false)
            .await
            .unwrap();
        pending_filing(&env, "ordinary", LaunchIntent::ParallelAlternative, false)
            .await
            .unwrap();
        env.db
            .execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'steward'",
                (r#"{"contribution":{"contributionId":"c","upstreamFullName":"a/b","prNumber":1,"headRepository":"fork/b","headRef":"topic","baseRef":"main"}}"#,),
            )
            .await
            .unwrap();

        let error = pending_filing(&env, "refused", LaunchIntent::NewAttempt, false)
            .await
            .err()
            .expect("stewardship must be checked inside the insert transaction");
        assert!(
            error.contains("stewards an upstream pull request"),
            "{error}"
        );
        assert_eq!(pending_state(&env, "steward").await, "canonical");
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM executions WHERE id = 'refused'").await,
            0
        );
        assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_supersessions WHERE successor_execution_id = 'refused'").await, 0);
    }

    #[tokio::test]
    async fn pending_succession_immediate_filing_replaces_a_held_attempt() {
        use crate::execution::gates::sweep::testing::{count, env};
        let env = env("pending-immediate.db").await;
        pending_filing(&env, "held-a", LaunchIntent::NewAttempt, true)
            .await
            .unwrap();
        let next = pending_filing(&env, "immediate-b", LaunchIntent::NewAttempt, false)
            .await
            .unwrap();
        assert_eq!(next.seq, 2);
        assert_eq!(next.supersessions.len(), 1);
        assert!(next.supersessions[0].stop_targets.is_empty());
        assert_eq!(pending_state(&env, "held-a").await, "superseded");
        assert_eq!(pending_state(&env, "immediate-b").await, "canonical");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE execution_id = 'held-a'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM jobs WHERE execution_id = 'held-a'"
            )
            .await,
            0
        );
        assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_supersessions WHERE superseded_execution_id = 'held-a' AND successor_execution_id = 'immediate-b' AND reason = 'successor_created' AND actor_kind = 'agent' AND actor_ref = 'filing-node' AND created_at > 0").await, 1);
    }

    #[tokio::test]
    async fn pending_succession_concurrent_authored_holds_have_one_winner() {
        use crate::execution::gates::sweep::testing::{count, env};
        let env = env("pending-concurrent.db").await;
        let (a, b) = tokio::join!(
            pending_filing(&env, "held-a", LaunchIntent::NewAttempt, true),
            pending_filing(&env, "held-b", LaunchIntent::NewAttempt, true),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(a.seq, b.seq);
        let (older, newer) = if a.seq < b.seq {
            ("held-a", "held-b")
        } else {
            ("held-b", "held-a")
        };
        assert_eq!(pending_state(&env, older).await, "superseded");
        assert_eq!(pending_state(&env, newer).await, "pending");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2' AND lifecycle = 'pending'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE execution_id IN ('held-a', 'held-b')"
            )
            .await,
            2
        );
        let audit = env.db.query_opt_text("SELECT successor_execution_id FROM execution_supersessions WHERE superseded_execution_id = ?1", params![older]).await.unwrap();
        assert_eq!(audit.as_deref(), Some(newer));
    }

    #[tokio::test]
    async fn pending_succession_failed_insert_rolls_back_the_fence_and_audit() {
        use crate::execution::gates::sweep::testing::{count, env};
        let env = env("pending-rollback.db").await;
        pending_filing(&env, "held-a", LaunchIntent::NewAttempt, true)
            .await
            .unwrap();
        pending_filing(&env, "held-a", LaunchIntent::NewAttempt, false)
            .await
            .err()
            .unwrap();
        assert_eq!(pending_state(&env, "held-a").await, "pending");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE issue_id = 'i2'"
            )
            .await,
            0
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE execution_id = 'held-a'"
            )
            .await,
            1
        );
        let next = pending_filing(&env, "held-b", LaunchIntent::NewAttempt, true)
            .await
            .unwrap();
        assert_eq!(next.seq, 2, "a failed insertion consumes no sequence");
        assert_eq!(next.supersessions.len(), 1);
    }

    #[tokio::test]
    async fn pending_succession_parallel_and_automatic_do_not_replace_pending() {
        use crate::execution::gates::sweep::testing::{count, env};
        let env = env("pending-independent.db").await;
        crate::execution::gates::sweep::testing::file(
            &env,
            2,
            serde_json::json!([{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}]),
        )
        .await
        .unwrap();
        let held = crate::execution::gates::sweep::testing::execution(&env, 2)
            .await
            .0;
        let parallel = pending_filing(&env, "parallel", LaunchIntent::ParallelAlternative, true)
            .await
            .unwrap();
        let automatic = pending_filing(&env, "automatic", LaunchIntent::AutomaticTrigger, false)
            .await
            .unwrap();
        let automatic_again = pending_filing(
            &env,
            "automatic-again",
            LaunchIntent::AutomaticTrigger,
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            parallel.lifecycle,
            crate::models::ExecutionLifecycle::Parallel
        );
        assert_eq!(
            automatic.lifecycle,
            crate::models::ExecutionLifecycle::Canonical
        );
        assert_eq!(
            automatic_again.lifecycle,
            crate::models::ExecutionLifecycle::Parallel
        );
        assert!(parallel.supersessions.is_empty());
        assert!(automatic.supersessions.is_empty());
        assert!(automatic_again.supersessions.is_empty());
        assert_eq!(pending_state(&env, &held).await, "pending");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE issue_id = 'i2'"
            )
            .await,
            0
        );
        assert_eq!(
            count(
                &env,
                &format!("SELECT COUNT(*) FROM execution_gates WHERE execution_id IN ('{held}', 'parallel')")
            )
            .await,
            2
        );
        env.db
            .execute(
                "UPDATE execution_gates SET satisfied_at = 20 WHERE execution_id = ?1",
                params![held.as_str()],
            )
            .await
            .unwrap();
        assert_eq!(
            crate::execution::gates::sweep::release(
                &env.orch,
                &held,
                crate::execution::gates::sweep::ReleaseCause::Satisfied,
            )
            .await
            .unwrap(),
            crate::execution::gates::sweep::ReleaseOutcome::Released,
            "an independent automatic canonical must not strand the held next attempt"
        );
        assert_eq!(pending_state(&env, &held).await, "canonical");
        assert_eq!(pending_state(&env, "automatic").await, "superseded");
        assert_eq!(pending_state(&env, "parallel").await, "parallel");
        assert_eq!(pending_state(&env, "automatic-again").await, "parallel");
        assert!(
            count(
                &env,
                &format!("SELECT COUNT(*) FROM jobs WHERE execution_id = '{held}'")
            )
            .await
                > 0
        );
    }

    fn agent_node(id: &str, agent_id: &str) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type: RecipeNodeType::Agent,
            name: format!("Node {id}"),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: Some(AgentNodeConfig {
                rounds: None,
                agent_config_id: Some(agent_id.to_string()),
                models: None,
                constraints: NodeConstraints::default(),
                output_schema: None,
                git_config: None,
            }),
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn reviewing(id: &str, builder: &str) -> RecipeNode {
        let mut node = agent_node(id, "review");
        node.agent_config.as_mut().unwrap().constraints = NodeConstraints {
            same_band_as: Some(builder.to_string()),
            different_maker_from: Some(builder.to_string()),
        };
        node
    }

    fn recipe(nodes: Vec<RecipeNode>, edges: &[(&str, &str)]) -> RecipeSnapshot {
        RecipeSnapshot {
            id: "r".to_string(),
            name: "R".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes,
            edges: edges
                .iter()
                .map(|(from, to)| RecipeEdge {
                    id: format!("{from}-{to}"),
                    edge_type: RecipeEdgeType::Control,
                    source_node_id: from.to_string(),
                    source_handle: "control-out".to_string(),
                    target_node_id: to.to_string(),
                    target_handle: "control-in".to_string(),
                })
                .collect(),
        }
    }

    fn file_agent(id: &str, models: &[&str]) -> config_agents::FileAgent {
        config_agents::FileAgent {
            id: id.to_string(),
            name: format!("Agent {id}"),
            description: String::new(),
            prompt: "do work".to_string(),
            models: cairn_config::allotment::parse_allotment(models).unwrap_or_default(),
            fence: None,
            skills: None,
            hooks: None,
            icon: None,
            bundles: Vec::new(),
            origin: Origin::Project { key: "demo".into() },
            file_path: std::path::PathBuf::new(),
            seed_budget_tokens: None,
            seed_eras: None,
            read_only: false,
            system: false,
        }
    }

    fn offered() -> Vec<ModelSelection> {
        ["claude/sonnet", "claude/opus", "codex/gpt-5.6-sol"]
            .into_iter()
            .map(|raw| parse_model_ref(raw).unwrap())
            .collect()
    }

    fn preview(
        recipe: &RecipeSnapshot,
        overrides: &LaunchOverrides,
        agent_models: &[&str],
        serves_session: impl Fn(&ModelSelection) -> Result<(), String>,
    ) -> Vec<ResolvedLaunchNode> {
        resolve_launch_nodes(
            recipe,
            overrides,
            &[AllotmentEntry::Pool("md".into())],
            offered(),
            |id| Ok((id != "ghost").then(|| file_agent(id, agent_models))),
            |allotment, constraints| {
                run_entries(allotment, constraints, &windows).map_err(String::from)
            },
            serves_session,
        )
    }

    fn chosen(row: &ResolvedLaunchNode) -> String {
        model_ref(&row.resolved.as_ref().expect("a preview").selection)
    }

    #[test]
    fn a_row_previews_the_pick_with_its_provenance() {
        let out = preview(
            &recipe(vec![agent_node("n1", "builder")], &[]),
            &LaunchOverrides::default(),
            &["lg"],
            |_| Ok(()),
        );
        let row = out[0].resolved.as_ref().unwrap();
        assert_eq!(chosen(&out[0]), "codex/gpt-5.6-sol");
        assert!(!row.preview.pinned);
        assert_eq!(
            row.preview.allotment,
            vec![AllotmentEntry::Pool("lg".into())]
        );
    }

    #[test]
    fn the_default_and_an_allotment_override_are_what_the_row_selects_within() {
        let nodes = recipe(vec![agent_node("n1", "builder")], &[]);
        let out = preview(&nodes, &LaunchOverrides::default(), &[], |_| Ok(()));
        assert_eq!(
            out[0].resolved.as_ref().unwrap().preview.allotment,
            vec![AllotmentEntry::Pool("md".into())]
        );
        let mut overrides = LaunchOverrides::default();
        overrides.nodes.insert(
            "n1".into(),
            LaunchSelectionOverride::Allotment(vec![AllotmentEntry::Pool("sm".into())]),
        );
        let out = preview(&nodes, &overrides, &["lg"], |_| Ok(()));
        assert_eq!(chosen(&out[0]), "claude/haiku");
    }

    #[test]
    fn an_unknown_pool_is_a_row_error_that_can_still_be_pinned() {
        let out = preview(
            &recipe(vec![agent_node("n1", "weird")], &[]),
            &LaunchOverrides::default(),
            &["xl"],
            |_| Ok(()),
        );
        assert!(out[0].resolved.is_none());
        assert!(!out[0].available.is_empty());
    }

    #[test]
    fn a_concrete_override_pins_verbatim_and_is_selectable() {
        let mut overrides = LaunchOverrides::default();
        let pin = ModelSelection::new("claude", Model::new("custom-xl"));
        overrides
            .nodes
            .insert("n1".into(), LaunchSelectionOverride::Concrete(pin.clone()));
        let out = preview(
            &recipe(vec![agent_node("n1", "builder")], &[]),
            &overrides,
            &["lg"],
            |_| Ok(()),
        );
        let row = out[0].resolved.as_ref().unwrap();
        assert_eq!(row.selection, pin);
        assert!(row.preview.pinned);
        assert!(out[0].available.contains(&pin));
    }

    #[test]
    fn a_constrained_row_depends_on_its_upstream_pick() {
        let out = preview(
            &recipe(
                vec![agent_node("n1", "builder"), reviewing("n2", "n1")],
                &[("n1", "n2")],
            ),
            &LaunchOverrides::default(),
            &["lg"],
            |_| Ok(()),
        );
        assert_eq!(chosen(&out[0]), "codex/gpt-5.6-sol");
        assert_eq!(chosen(&out[1]), "claude/opus");
        let review = &out[1].resolved.as_ref().unwrap().preview;
        assert_eq!(review.depends_on, vec!["Node n1"]);
    }

    #[test]
    fn a_constraint_naming_a_node_that_is_not_upstream_is_a_row_error() {
        let nodes = recipe(
            vec![agent_node("n1", "builder"), reviewing("n2", "n1")],
            &[("n2", "n1")],
        );
        let out = preview(&nodes, &LaunchOverrides::default(), &["lg"], |_| Ok(()));
        assert!(out[1]
            .error
            .as_ref()
            .unwrap()
            .contains("not an agent node upstream"));
        assert!(check_node_constraints(&nodes).is_err());
    }

    #[test]
    fn a_missing_agent_is_a_row_error() {
        let out = preview(
            &recipe(vec![agent_node("n1", "ghost")], &[]),
            &LaunchOverrides::default(),
            &["lg"],
            |_| Ok(()),
        );
        assert!(out[0].error.as_ref().unwrap().contains("not found"));
    }

    #[test]
    fn a_pin_that_cannot_hold_a_session_says_so() {
        let mut overrides = LaunchOverrides::default();
        overrides.nodes.insert(
            "n1".into(),
            LaunchSelectionOverride::Concrete(ModelSelection::new(
                "codex",
                Model::new("gpt-image-2"),
            )),
        );
        let out = preview(
            &recipe(vec![agent_node("n1", "builder")], &[]),
            &overrides,
            &["lg"],
            |selection| {
                if selection.model.as_str() == "gpt-image-2" {
                    Err("'gpt-image-2' on codex serves only image".to_string())
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(
            out[0].error.as_deref(),
            Some("codex/gpt-image-2: 'gpt-image-2' on codex serves only image")
        );
    }

    #[test]
    fn a_launch_override_round_trips_its_wire_shape() {
        let allotment: LaunchSelectionOverride =
            serde_json::from_value(serde_json::json!({"kind": "allotment", "value": ["lg"]}))
                .unwrap();
        assert!(matches!(allotment, LaunchSelectionOverride::Allotment(_)));
        let pin: LaunchSelectionOverride = serde_json::from_value(serde_json::json!({
            "kind": "concrete", "value": {"backend": "claude", "model": "opus"}
        }))
        .unwrap();
        assert!(matches!(pin, LaunchSelectionOverride::Concrete(_)));
        assert!(serde_json::from_value::<LaunchSelectionOverride>(
            serde_json::json!({"kind": "tier", "value": "lg"})
        )
        .is_err());
    }

    fn recipe_yaml(name: &str) -> String {
        format!(
            "cairnVersion: 1\nname: {name}\ntrigger: manual\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\nedges: []\n"
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pack_pinned_launch_snapshots_the_pinned_pack_s_recipe() {
        use cairn_config::library::{test_support, LibraryKind};
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("home");
        let project_dir = temp.path().join("repo");
        std::fs::create_dir_all(&project_dir).unwrap();
        test_support::install_pack_lock(&config_dir, "core", &[]);
        test_support::write_item(
            &test_support::pack_root(&config_dir, "core"),
            LibraryKind::Recipe,
            "build",
            &recipe_yaml("Core Build"),
        );
        test_support::write_item(
            &config_dir,
            LibraryKind::Recipe,
            "build",
            &recipe_yaml("My Build"),
        );

        let local = Arc::new(cairn_core_base::storage::migrated_test_db("pinned-launch.db").await);
        let index = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(temp.path().join("index"))
                .unwrap(),
        );
        let dbs = Arc::new(cairn_core_base::db::DbState::new(local, index));
        let services =
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            dbs,
            services,
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        let source = ProjectSourceContext {
            project_id: "p".into(),
            project_key: "p".into(),
            checkout: project_dir.clone(),
            workspace: None,
        };
        let snapshot_of = |reference: &str| {
            let recipe = get_selected_recipe(&config_dir, &source, reference)?;
            build_execution_snapshot_from_files(
                &orch,
                &library_roots::roots(&config_dir, Some(&source)),
                &recipe,
                None,
                "p",
                TriggerType::Manual,
                None,
                None,
                None,
            )
        };

        assert_eq!(snapshot_of("build").unwrap().recipe.name, "My Build");
        assert_eq!(
            snapshot_of("cairn://packs/core/recipes/build")
                .unwrap()
                .recipe
                .name,
            "Core Build"
        );

        let roots = LibraryRoots::workspace(&config_dir).with_project(test_support::project(
            &project_dir,
            "p",
            cairn_config::library::ProjectTrust::Trusted,
        ));
        test_support::write_item(
            &project_dir.join(".cairn"),
            LibraryKind::Agent,
            "agent",
            "---\nname: Project Builder\ndescription: Project implementation\n---\n\nUse the vocabulary from the project playbook.",
        );
        let cairn_domain::RecipeDefinition::Preset(preset) = cairn_domain::RecipeDefinition::parse(
            "cairnVersion: 1\nname: Project work\nexecution: {deliver: pr}",
        )
        .unwrap() else {
            panic!("Expected a declarative preset");
        };
        let settings = cairn_domain::ExecutionSettings::default()
            .resolve(&preset.execution)
            .unwrap();
        let recipe = preset.compile(&settings, None).unwrap();
        let provenance = cairn_domain::ExecutionProvenance {
            requested: Default::default(),
            resolved: cairn_domain::ResolvedExecution::Declarative {
                allocator_version: "fixture".into(),
                features: None,
                score: None,
                effort: None,
                tier: None,
                skills_pinned: vec![],
                settings: Box::new(settings.clone()),
            },
        };
        let snapshot = build_execution_snapshot_from_files(
            &orch,
            &roots,
            &recipe,
            None,
            "p",
            TriggerType::Manual,
            None,
            Some(provenance),
            None,
        )
        .unwrap();
        let owner = snapshot.declarative_owner().unwrap();
        let body = crate::orchestrator::session::declarative_owner_base(
            &snapshot.agents["agent"].prompt,
            snapshot.neutral_owner_body.as_deref(),
        );
        assert!(body.contains("Use the vocabulary from the project playbook."));
        assert!(crate::orchestrator::session::declarative_owner_sections(
            &snapshot, owner, &settings
        )
        .contains("cairn:~/create-pr"));

        std::fs::remove_file(config_dir.join("recipes/build.yaml")).unwrap();
        test_support::install_pack_lock(&config_dir, "extra", &[]);
        test_support::write_item(
            &test_support::pack_root(&config_dir, "extra"),
            LibraryKind::Recipe,
            "build",
            &recipe_yaml("Extra Build"),
        );
        assert!(snapshot_of("build").is_err());
        assert_eq!(
            snapshot_of("cairn://packs/core/recipes/build")
                .unwrap()
                .recipe
                .name,
            "Core Build"
        );
        assert_eq!(
            snapshot_of("cairn://packs/extra/recipes/build")
                .unwrap()
                .recipe
                .name,
            "Extra Build"
        );
    }
}
