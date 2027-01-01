use cairn_common::ids;
use cairn_config::library::LibraryRoots;
use cairn_core_base::library_roots;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_models::types::catalog::VerbKind;
use std::sync::Arc;

use crate::models::Continuity;

use crate::config::{agents as config_agents, ConfigResult};
use crate::execution::canonical;
use crate::execution::model_selection::{ResolvedConstraints, SelectionRecord, SelectionRefusal};
use crate::execution::Initiator;
use crate::models::{
    BranchTarget, Execution, ExecutionRequest, ExecutionSnapshot, ExecutionStatus, Job,
    LaunchInput, ModelSelection, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeSnapshot,
    SkillSnapshot, TriggerContext, TriggerType,
};
use crate::orchestrator::Orchestrator;
use cairn_config::allotment::AllotmentEntry;
use cairn_config::skills as config_skills;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_platform::stack::off_frame;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LaunchIntent {
    #[default]
    NewAttempt,
    ParallelAlternative,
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
pub struct StartedIssueExecution {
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
pub async fn start_execution_and_advance(
    orch: &Orchestrator,
    issue_id: &str,
    project_id: &str,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    input: LaunchInput,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    after: &[crate::routes::TriggerClause],
    principal: Option<crate::execution::gates::cancellation::Actor>,
    filing_capture: FilingCapture,
    upstream: Option<crate::upstream::UpstreamLaunch>,
    placement: LaunchPlacement,
) -> Result<Launched, String> {
    use crate::upstream::{UpstreamLaunch, UpstreamWork};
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
    off_frame(|| {
        start_and_advance(
            orch,
            minted_id,
            issue_id,
            project_id,
            initiated_via,
            branch_target,
            continuity,
            input,
            trigger_type,
            intent,
            &gates,
            principal,
            filing_capture,
            upstream,
            placement,
        )
    })
    .await
}

pub fn prepare_pull_request_launch(
    project_id: &str,
    branch: &str,
    now: i64,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    let (id, name) = ("branch-pull-request", "Pull request");
    let nodes = serde_json::json!([{
        "id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 0.0, "y": 0.0}
    }]);
    let recipe = serde_json::from_value(serde_json::json!({
        "id": id, "name": name, "trigger": "manual", "projectId": project_id, "isSystem": true,
        "version": 1, "nodes": nodes, "edges": [], "createdAt": now, "updatedAt": now
    }))
    .map_err(|error| format!("the pull request recipe is malformed: {error}"))?;
    let snapshot = serde_json::from_value(serde_json::json!({
        "recipe": {
            "id": id, "name": name, "trigger": "manual", "nodes": nodes, "edges": []
        },
        "agents": {}, "skills": {},
        "triggerContext": {"projectId": project_id, "triggerType": "manual"},
        "adoptedBranch": branch,
        "createdAt": now
    }))
    .map_err(|error| format!("the pull request snapshot is malformed: {error}"))?;
    Ok((recipe, snapshot))
}

#[allow(clippy::too_many_arguments)]
pub async fn start_prepared_execution(
    orch: &Orchestrator,
    execution_id: String,
    issue_id: &str,
    prepared: Box<(crate::models::Recipe, ExecutionSnapshot)>,
    project_id: &str,
    initiated_via: Option<&str>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
) -> Result<Launched, String> {
    start_and_advance(
        orch,
        Some(execution_id),
        issue_id,
        project_id,
        initiated_via,
        None,
        None,
        LaunchInput::Prepared(prepared),
        trigger_type,
        intent,
        &[],
        None,
        FilingCapture::NoReply,
        None,
        LaunchPlacement::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_and_advance(
    orch: &Orchestrator,
    minted_id: Option<String>,
    issue_id: &str,
    project_id: &str,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    input: LaunchInput,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    after: &[crate::routes::TriggerClause],
    principal: Option<crate::execution::gates::cancellation::Actor>,
    filing_capture: FilingCapture,
    upstream: Option<crate::upstream::UpstreamWork>,
    placement: LaunchPlacement,
) -> Result<Launched, String> {
    let gates = crate::execution::gates::authoring::canonical_predicates(after, "after")?;
    let launched = off_frame(|| {
        launch_execution(
            orch,
            minted_id,
            issue_id,
            project_id,
            input,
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
        )
    })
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
            off_frame(|| {
                crate::execution::placement::filing::filed_unreported(
                    orch,
                    &execution.id,
                    project_id,
                )
            })
            .await;
        }
        return Ok(launched);
    }
    let jobs = off_frame(|| create_jobs_for_execution(orch, &execution.id)).await?;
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
        off_frame(|| {
            crate::execution::placement::filing::filed_unreported(orch, &execution.id, project_id)
        })
        .await;
    }
    Ok(launched)
}

#[allow(clippy::too_many_arguments)]
pub async fn start_issue_execution(
    orch: &Orchestrator,
    issue_id: &str,
    project_id: &str,
    request: ExecutionRequest,
    initiator: Option<Initiator>,
    initiated_via: Option<&str>,
    runner_device_id: Option<String>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    filed_by_operator: bool,
) -> Result<StartedIssueExecution, String> {
    launch_execution(
        orch,
        None,
        issue_id,
        project_id,
        LaunchInput::Request(request),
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
    )
    .await
    .map(|launched| StartedIssueExecution {
        execution: launched.execution,
        launch_adjustments: launched.launch_adjustments,
    })
}

#[allow(clippy::too_many_arguments)]
async fn launch_execution(
    orch: &Orchestrator,
    minted_id: Option<String>,
    issue_id: &str,
    project_id: &str,
    input: LaunchInput,
    initiator: Option<Initiator>,
    initiated_via: Option<&str>,
    runner_device_id: Option<String>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    trigger_type: TriggerType,
    intent: LaunchIntent,
    gates: &[String],
    principal: Option<crate::execution::gates::cancellation::Actor>,
    upstream: Option<crate::upstream::UpstreamWork>,
) -> Result<Launched, String> {
    let now = chrono::Utc::now().timestamp() as i32;
    let this_device = orch.anon_device_manager.device_id();
    let owner_device = runner_device_id.unwrap_or_else(|| this_device.clone());

    let db = resolve_owning_db_for_project(orch, project_id).await?;
    crate::execution::gates::authoring::validate_query_gates(orch, gates, "after").await?;
    let reservation = match &upstream {
        Some(crate::upstream::UpstreamWork::Steward(target)) => {
            Some(target.contribution_id.clone())
        }
        _ => None,
    };

    if reservation.is_none() {
        crate::upstream::admit_plain_launch(&db, issue_id).await?;
    }
    let (recipe, mut snapshot) = match input {
        LaunchInput::Prepared(prepared) => {
            let (recipe, mut snapshot) = *prepared;
            snapshot.trigger_context.issue_id = Some(issue_id.into());
            (recipe, snapshot)
        }
        LaunchInput::Request(request) => {
            off_frame(|| {
                compose_launch_snapshot(
                    orch,
                    Some(issue_id),
                    project_id,
                    &request,
                    initiated_via,
                    branch_target,
                    continuity,
                    trigger_type.clone(),
                    upstream.as_ref().map(crate::upstream::UpstreamWork::kind),
                    None,
                )
            })
            .await?
        }
    };
    match upstream {
        Some(crate::upstream::UpstreamWork::Steward(target)) => {
            snapshot.contribution = Some(target);
        }
        Some(crate::upstream::UpstreamWork::Cut(cut)) => snapshot.cut = Some(cut),
        None => {}
    }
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
    let launch = off_frame(|| {
        insert_issue_execution_atomic(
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
    })
    .await?;

    stop_superseded_agents(orch, &launch.supersessions);
    if !held
        || gates
            .iter()
            .any(|gate| cairn_workflow::gates::store::waited_edge(gate).is_some())
    {
        off_frame(|| settle_queue_after_filing(orch, &exec_id)).await;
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
    if let Err(error) = off_frame(|| crate::execution::queue::settle(orch)).await {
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

struct CompiledExecution {
    recipe: crate::models::Recipe,
    provenance: cairn_domain::ExecutionProvenance,
    owner: (String, crate::models::AgentSnapshot),
    adjustment: Option<String>,
    skill_packages: std::collections::BTreeMap<String, crate::models::PinnedSkillPackage>,
}

fn compile_execution(
    orch: &Orchestrator,
    roots: &LibraryRoots,
    project_id: Option<&str>,
    requested: &cairn_domain::ExecutionSettings,
    branch_target: Option<BranchTarget>,
    worker: Option<cairn_domain::SystemWorker>,
) -> Result<CompiledExecution, String> {
    if requested.plan.is_some() || requested.team.is_some() {
        return Err("Use execution.addons to select plan or team".into());
    }
    let mut settings = requested.resolve(&Default::default())?;
    if branch_target == Some(BranchTarget::Base) && settings.deliver.publishes_pr() {
        return Err("PR delivery requires a new branch. Choose a new branch, or use report or none delivery on the base branch.".into());
    }
    let owner = resolve_execution_owner(
        roots,
        &mut settings,
        worker,
        branch_target.unwrap_or_default(),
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
    let mut concrete = None;
    if settings.source.models != cairn_domain::ExecutionSource::AutoPolicy {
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
        settings.models = orch.effective_models(project_id)?.default_models;
    }
    let (tier, effort) = concrete.unwrap_or_else(|| match settings.models.as_slice() {
        [AllotmentEntry::Pool(pool)] if matches!(pool.as_str(), "sm" | "md" | "lg") => {
            (Some(pool.clone()), None)
        }
        _ => (None, None),
    });
    let mut skill_packages = std::collections::BTreeMap::new();
    let mut skills_pinned = Vec::new();
    for skill in &settings.skills {
        let (pin, package) =
            config_skills::capture_execution_skill(roots, skill, settings.source.skills)?;
        if skill_packages.insert(pin.name.clone(), package).is_some() {
            return Err(format!("Skill '{skill}' is attached more than once"));
        }
        skills_pinned.push(pin);
    }
    let (id, name) = match worker {
        Some(cairn_domain::SystemWorker::InferenceProfiler) => {
            ("inference-generate", "Generate a profile".to_string())
        }
        None => ("declarative", settings.label()),
    };
    let mut recipe = cairn_domain::ExecutionGraphSpec {
        name,
        branch_targets: branch_target
            .map_or_else(cairn_domain::default_branch_targets, |target| vec![target]),
    }
    .compile(&settings, worker)?;
    recipe.id = id.into();
    Ok(CompiledExecution {
        recipe,
        owner: (settings.agent.clone(), owner.agent.snapshot()),
        adjustment: owner.adjustment,
        skill_packages,
        provenance: cairn_domain::ExecutionProvenance {
            requested: cairn_domain::RequestedExecution {
                preset: None,
                settings: requested.clone(),
            },
            resolved: cairn_domain::ResolvedExecution::Declarative {
                allocator_version: cairn_domain::EXECUTION_CONTRACT_VERSION.into(),
                features: None,
                score: None,
                effort,
                tier,
                skills_pinned,
                settings: Box::new(settings),
            },
        },
    })
}

pub fn check_execution_settings(
    orch: &Orchestrator,
    roots: &LibraryRoots,
    project_id: Option<&str>,
    settings: &cairn_domain::ExecutionSettings,
) -> Result<(), String> {
    compile_execution(orch, roots, project_id, settings, None, None).map(|_| ())
}

#[allow(clippy::too_many_arguments)]
async fn compose_launch_snapshot(
    orch: &Orchestrator,
    issue_id: Option<&str>,
    project_id: &str,
    request: &ExecutionRequest,
    initiated_via: Option<&str>,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    trigger_type: TriggerType,
    upstream: Option<crate::upstream::UpstreamKind>,
    worker: Option<cairn_domain::SystemWorker>,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    let source =
        ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, project_id).await?;
    let roots = library_roots::roots(&orch.config_dir, Some(&source));
    let CompiledExecution {
        recipe,
        provenance,
        owner: (owner_id, owner),
        adjustment,
        skill_packages,
    } = compile_execution(
        orch,
        &roots,
        Some(project_id),
        &request.settings,
        branch_target,
        worker,
    )?;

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
    snapshot.agents.insert(owner_id, owner);
    snapshot.launch_adjustments.extend(adjustment);
    snapshot.trigger_context.initiated_via = initiated_via.map(str::to_string);
    snapshot.pinned_skill_packages = skill_packages;
    if let Some(overrides) = &request.overrides {
        overrides.apply(&mut snapshot)?;
    }

    crate::execution::branch_target::apply_branch_target(
        &mut snapshot,
        branch_target,
        &recipe.branch_targets,
    )?;

    snapshot.continuity = continuity.unwrap_or_default();

    match upstream {
        Some(crate::upstream::UpstreamKind::Steward) => {
            crate::execution::branch_target::prune_for_contribution(&mut snapshot)?;
            let db = resolve_owning_db_for_project(orch, project_id).await?;
            crate::execution::review_verdicts::require_verdict_node(&db, &snapshot).await?;
        }
        Some(crate::upstream::UpstreamKind::Cut) => {
            crate::execution::branch_target::check_cut_shape(&snapshot)?;
        }
        None => {}
    }

    check_node_constraints(&snapshot.recipe)?;
    Ok((recipe, snapshot))
}

#[doc(hidden)]
pub async fn prepare_issue_launch(
    orch: &Orchestrator,
    issue_id: Option<&str>,
    project_id: &str,
    request: &ExecutionRequest,
    branch_target: Option<BranchTarget>,
    continuity: Option<Continuity>,
    upstream: Option<crate::upstream::UpstreamKind>,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    compose_launch_snapshot(
        orch,
        issue_id,
        project_id,
        request,
        Some("external"),
        branch_target,
        continuity,
        TriggerType::Manual,
        upstream,
        None,
    )
    .await
}

pub async fn prepare_system_launch(
    orch: &Orchestrator,
    project_id: &str,
    worker: cairn_domain::SystemWorker,
    settings: cairn_domain::ExecutionSettings,
) -> Result<(crate::models::Recipe, ExecutionSnapshot), String> {
    compose_launch_snapshot(
        orch,
        None,
        project_id,
        &settings.into(),
        None,
        None,
        None,
        TriggerType::Manual,
        None,
        Some(worker),
    )
    .await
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

fn select_execution_model(
    orch: &Orchestrator,
    project_id: Option<&str>,
    allotment: &[AllotmentEntry],
) -> Result<SelectionRecord, SelectionRefusal> {
    orch.select_models(
        project_id,
        allotment,
        VerbKind::Session,
        &ResolvedConstraints::default(),
        Default::default(),
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionLaunchPreview {
    requested: cairn_domain::ExecutionSettings,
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
    requested: cairn_domain::ExecutionSettings,
    branch_target: Option<BranchTarget>,
) -> Result<ExecutionLaunchPreview, String> {
    let resolved = requested.resolve(&Default::default()).ok();
    let mut response = ExecutionLaunchPreview {
        requested: requested.clone(),
        sources: resolved.as_ref().map(|settings| settings.source.clone()),
        resolved,
        model: None,
        blocked_reason: None,
        supply_reason: None,
        launch_adjustments: Vec::new(),
    };
    let result = compose_launch_snapshot(
        orch,
        issue_id,
        project_id,
        &requested.into(),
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
                match select_execution_model(orch, Some(project_id), &settings.models) {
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
            use crate::upstream;
            let remembered = upstream::remembered_conn(conn, &issue_id).await?;
            if reservation.is_none() && remembered.is_some() {
                return Err(upstream::plain_launch_refusal());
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
