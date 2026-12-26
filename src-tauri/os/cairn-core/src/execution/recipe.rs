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

#[doc(hidden)]
pub fn get_selected_recipe(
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
    crate::execution::gates::authoring::validate_query_gates(orch, gates, "after").await?;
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

#[doc(hidden)]
pub fn resolve_execution_owner(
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
#[doc(hidden)]
pub async fn prepare_issue_launch(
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
    pub allotment: Vec<AllotmentEntry>,
    pub pinned: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    record: Option<SelectionRecord>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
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
    pub resolved: Option<ResolvedAgentRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub available: Vec<ModelSelection>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedAgentRow {
    pub selection: ModelSelection,
    extras: RuntimeExtras,
    #[serde(skip_serializing_if = "Option::is_none")]
    fence: Option<Fence>,
    pub preview: SelectionPreview,
    available: Vec<ModelSelection>,
}

#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchOverrides {
    #[serde(default)]
    pub nodes: HashMap<String, LaunchSelectionOverride>,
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
    pub resolved: Option<cairn_domain::EffectiveExecutionSettings>,
    pub model: Option<ModelSelection>,
    pub blocked_reason: Option<String>,
    pub supply_reason: Option<String>,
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

#[doc(hidden)]
pub fn resolve_launch_nodes(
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

#[doc(hidden)]
pub struct NewExecution {
    pub id: String,
    pub recipe_id: String,
    pub issue_id: Option<String>,
    pub project_id: Option<String>,
    pub status: String,
    pub started_at: i32,
    pub completed_at: Option<i32>,
    pub snapshot: Option<String>,
    pub seq: Option<i32>,
    pub initiator: Option<Initiator>,
    pub triggered_by: String,
    pub runner_device_id: String,
    pub lifecycle: crate::models::ExecutionLifecycle,
}

#[derive(Default)]
#[doc(hidden)]
pub struct LaunchGates {
    pub predicates: Vec<String>,
    pub satisfied: std::collections::HashSet<String>,
    pub filed_at: i64,
    pub principal: Option<crate::execution::gates::cancellation::Actor>,
}

#[doc(hidden)]
pub struct IssueLaunch {
    pub seq: i32,
    pub lifecycle: crate::models::ExecutionLifecycle,
    pub supersessions: Vec<crate::execution::canonical::Supersession>,
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn insert_issue_execution_atomic(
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

#[doc(hidden)]
pub fn carry_former_name(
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
#[doc(hidden)]
pub fn build_execution_snapshot_from_files(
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
