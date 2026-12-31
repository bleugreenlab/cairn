mod admission;

use cairn_core::internal::orchestrator::inference_records::{
    select_generations, GenerationRow, STARTING,
};
use std::collections::BTreeMap;

use cairn_db::turso::params;

use super::{executor_snapshots, load_inventory, pool_hardware, preflight, resolve_pool};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ConfirmPolicy, ExecutionSnapshot, RecipeNode, RecipeNodeType};
use cairn_core_base::storage::{LocalDb, RowExt};

pub use admission::admit_launch;
use admission::{execution_state, ExecutionState};

pub const RECIPE: &str = "inference-generate";

pub const LAUNCH_FAILED: &str = "launchFailed";

pub const AGENT_MODE: &str = "agent";

pub const PROFILE_ARTIFACT: &str = "profile";

pub(crate) fn sole_agent(snapshot: &ExecutionSnapshot) -> Result<&RecipeNode, String> {
    let agent = only_agent(&snapshot.recipe.nodes)?;
    if snapshot.recipe.edges.iter().any(|edge| {
        edge.edge_type == cairn_core::models::RecipeEdgeType::Control
            && edge.source_node_id == agent.id
    }) {
        return Err(format!(
            "the {RECIPE} recipe's agent node {} must end the graph, and a control edge leaves it",
            agent.name
        ));
    }
    profile_node(snapshot, agent)?;
    Ok(agent)
}

fn profile_node<'s>(
    snapshot: &'s ExecutionSnapshot,
    agent: &RecipeNode,
) -> Result<&'s RecipeNode, String> {
    let artifacts: Vec<&RecipeNode> = snapshot
        .recipe
        .nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Artifact)
        .collect();
    let [profile] = artifacts.as_slice() else {
        return Err(format!(
            "the {RECIPE} recipe must end in exactly one {PROFILE_ARTIFACT} artifact, and it has {}",
            artifacts.len()
        ));
    };
    let confirmed = profile.artifact_config.as_ref().is_some_and(|config| {
        config.name == PROFILE_ARTIFACT && config.confirm_policy == ConfirmPolicy::User
    });
    if !confirmed {
        return Err(format!(
            "the {RECIPE} recipe's artifact node {} must be the {PROFILE_ARTIFACT} artifact the operator confirms",
            profile.name
        ));
    }
    let fed = snapshot.recipe.edges.iter().any(|edge| {
        edge.edge_type == cairn_core::models::RecipeEdgeType::Context
            && edge.source_node_id == agent.id
            && edge.source_handle == "context-out"
            && edge.target_node_id == profile.id
    });
    if !fed {
        return Err(format!(
            "the {RECIPE} recipe's agent node {} must write the {PROFILE_ARTIFACT} artifact",
            agent.name
        ));
    }
    if snapshot
        .recipe
        .edges
        .iter()
        .any(|edge| edge.source_node_id == profile.id)
    {
        return Err(format!(
            "the {RECIPE} recipe's {PROFILE_ARTIFACT} artifact must end the graph, and an edge leaves it"
        ));
    }
    Ok(profile)
}

pub(crate) async fn ends_in_profile(owning: &LocalDb, execution_id: &str) -> Option<bool> {
    let snapshot = stored_snapshot(owning, execution_id).await.ok()?;
    let agent = only_agent(&snapshot.recipe.nodes).ok()?;
    Some(profile_node(&snapshot, agent).is_ok())
}

fn only_agent(nodes: &[RecipeNode]) -> Result<&RecipeNode, String> {
    let mut agents = Vec::new();
    for node in nodes {
        match &node.node_type {
            RecipeNodeType::Agent => agents.push(node),
            RecipeNodeType::Trigger
            | RecipeNodeType::Context
            | RecipeNodeType::Instruction
            | RecipeNodeType::Artifact => {}
            other => {
                return Err(format!(
                    "the {RECIPE} recipe must run one agent and nothing else, and its node \
                     {} is a {other} node",
                    node.name
                ))
            }
        }
    }
    match agents.as_slice() {
        [agent]
            if agent
                .agent_config
                .as_ref()
                .and_then(|config| config.agent_config_id.as_deref())
                .is_some() =>
        {
            Ok(agent)
        }
        [agent] => Err(format!(
            "the {RECIPE} recipe's agent node {} names no agent",
            agent.name
        )),
        _ => Err(format!(
            "the {RECIPE} recipe must run exactly one agent, and it runs {}",
            agents.len()
        )),
    }
}

fn native_tools_refusal(model: &str, backend: &str) -> Option<String> {
    cairn_core::internal::backends::backend_for_name(Some(backend))
        .native_tools_removed()
        .err()
        .map(|why| {
            format!(
                "the generation's agent would run {model} on {backend}, and {why}. Its scope is \
                 enforced at Cairn's resource gate, so it may not keep tools that reach the \
                 machine around it. Give the Inference Profiler agent a model whose backend \
                 removes them (Claude and Codex do) and start the generation again; Cairn does \
                 not substitute another model."
            )
        })
}

fn predicted_refusal(
    orch: &Orchestrator,
    project_id: &str,
    snapshot: &ExecutionSnapshot,
    node_id: &str,
) -> Option<String> {
    use cairn_core::execution::launch_preview::StepPick;
    let step = cairn_core::execution::launch_preview::preview_snapshot(orch, snapshot, project_id)
        .ok()?
        .into_iter()
        .find(|step| step.node_id == node_id)?;
    let model = match &step.pick {
        Ok(StepPick::Chosen(record) | StepPick::Predicted(record)) => {
            record.chosen.model.as_str().to_string()
        }
        Ok(StepPick::PinnedUnplaced) => step.pin.as_ref()?.model.as_str().to_string(),
        Err(_) => return None,
    };
    let pin = step
        .agent_id
        .as_deref()
        .and_then(|agent| snapshot.agents.get(agent))
        .and_then(|agent| agent.selection.as_ref());
    let backend = cairn_core::internal::backends::effective_backend_name(pin, Some(&model))
        .unwrap_or_else(|| cairn_models::types::catalog::CLAUDE_FAMILY_BACKEND.to_string());
    native_tools_refusal(&model, &backend)
}

fn filing(model: &str, pool: &str) -> (String, String) {
    (
        format!("Run {model} on {pool}"),
        format!("Cairn is working out how to run {model} on {pool}."),
    )
}

const APPLE_ENGINE_RULE: &str = "On Apple silicon, draft on oMLX (omlx-metal); choose another \
     engine only when oMLX cannot serve the model, and say why with a citation. oMLX serves \
     image input, embeddings, reranking and decisions as well as chat.";

fn launch_prompt(
    id: &str,
    model: &str,
    pool: &str,
    target: Option<&super::replacement::Target>,
    build: Option<&str>,
) -> String {
    let mut description = format!(
        "Work out how to run {model} on {pool}. Generation: {id} \
         (cairn://inference/generations/{id}). Choose the engine yourself. {APPLE_ENGINE_RULE} \
         On CUDA, draft on vLLM, and on llama.cpp where vLLM does not serve the model, \
         including its required modalities. Choose the best-quality quantisation that fits comfortably, \
         preferring engine-native builds (mlx-community / oQ for oMLX). Never ask the \
         operator to choose engines or quantisations. Ask only real trade-offs, in plain \
         words with each option's cost and a suggested default, only when the default is \
         not obviously right. Research, draft, then start verification and end your turn. \
         Cairn wakes you when verification settles; never tell the operator to come back \
         when it finishes. Read its result on waking and repair failures before \
         resubmitting. When it passes, write cairn:~/profile {{}} and end your turn: Cairn \
         renders the profile from the passing trial, and confirming it is what saves it."
    );
    if let Some(build) = build {
        description.push_str(&format!(
            "\n\nThe operator chose the build: run {model} from the weights in the Hugging Face \
             repository `{build}`. Choose the engine that serves those weights; if none can, end \
             the generation saying why rather than switching builds."
        ));
    }
    let Some(target) = target else {
        return description;
    };
    let profile = target.profile_id.as_str();
    let fence = "`".repeat(longest_backtick_run(&target.body).max(2) + 1);
    description.push_str(&format!(
        "\n\n## Regenerating profile `{profile}`\n\n\
         The operator started this generation to regenerate the existing profile `{profile}` \
         in place.\n\n\
         - Starting it does not change the saved profile. Until this generation's first draft \
         is accepted, `{profile}` stays exactly as saved, and it stays unstartable until the \
         operator confirms a profile of it.\n\
         - The first accepted draft overwrites `{profile}`. If the generation then ends \
         without the operator confirming its profile (it fails, is cancelled or is \
         abandoned), that draft is removed.\n\
         - The saved profile as it stood at the start is kept below, on this issue, whatever \
         happens to the inventory.\n\
         - Starting a regeneration saves nothing a draft runs. Each draft is verified as \
         written, and only the operator's confirmation of the profile Cairn renders from its \
         passing trial saves it, even when the draft is the saved profile unchanged.\n\n\
         Captured at the start: revision {prior_revision} of generation `{prior}`, inventory \
         revision {inventory_revision}, profile digest `{digest}`, runnable-surface digest \
         `{surface}`.\n\n\
         Begin from the saved profile, and write the draft as `generated.profile` under the \
         same id, `{profile}`: no other existing profile can be replaced.\n\n\
         {fence}json\n{body}\n{fence}\n",
        prior = target.prior_generation,
        prior_revision = target.prior_revision,
        inventory_revision = target.inventory_revision,
        digest = target.profile_digest,
        surface = target.surface_digest,
        body = target.body,
    ));
    description
}

fn longest_backtick_run(text: &str) -> usize {
    text.split(|c| c != '`').map(str::len).max().unwrap_or(0)
}

async fn snapshot_on_issue(
    owning: &LocalDb,
    issue_id: &str,
    target: &super::replacement::Target,
) -> Result<(), String> {
    let issue = issue_id.to_string();
    let body = target.body.clone();
    let found = owning
        .read(move |conn| {
            let issue = issue.clone();
            let body = body.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT content FROM comments WHERE issue_id = ?1",
                        params![issue.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    if row.text(0)?.contains(&body) {
                        return Ok(true);
                    }
                }
                Ok(false)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if found {
        Ok(())
    } else {
        Err(format!(
            "the saved snapshot of profile {} is not readable from the issue",
            target.profile_id
        ))
    }
}

async fn record(
    db: &LocalDb,
    row: &GenerationRow,
    target: Option<&super::replacement::Target>,
    run: Option<i64>,
) -> Result<(), String> {
    let (row, target) = (row.clone(), target.cloned());
    db.write(move |conn| {
        let (row, target) = (row.clone(), target.clone());
        Box::pin(async move {
            cairn_core::internal::orchestrator::inference_records::insert_generation_in(conn, &row)
                .await?;
            if let Some(target) = &target {
                super::replacement::record_in(conn, &row.id, target).await?;
            }
            if let Some(run) = run {
                let bound = conn
                    .execute(
                        "UPDATE inference_runs SET generation_id = ?2, updated_at = ?3
                          WHERE id = ?1 AND outcome IS NULL AND generation_id IS NULL",
                        cairn_db::turso::params![run, row.id.as_str(), row.started_at],
                    )
                    .await?;
                if bound != 1 {
                    return Err(cairn_core_base::storage::DbError::Row(format!(
                        "run {run} ended or was bound to another generation"
                    )));
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone)]
pub struct LaunchedGeneration {
    pub generation: GenerationRow,
    pub issue_uri: String,
}

fn generation_settings() -> cairn_core::models::ExecutionSettings {
    use cairn_core::models::{
        ExecutionChoice, ExecutionDelivery, ExecutionReview, ExecutionSettings, StructuredDelivery,
    };
    ExecutionSettings {
        deliver: Some(ExecutionChoice::Value(ExecutionDelivery::Structured(
            StructuredDelivery {
                artifact: PROFILE_ARTIFACT.into(),
                confirm: Some(true),
                schema: Some(serde_json::json!({
                    "type": "object",
                    "required": ["title", "content"],
                    "properties": {
                        "title": {"type": "string", "description": "Profile title"},
                        "content": {
                            "type": "string",
                            "description": "The profile Cairn renders from passing verification"
                        },
                        "summary": {"type": "string", "description": "1-2 sentence summary"}
                    }
                })),
            },
        ))),
        addons: Some(ExecutionChoice::Value(Vec::new())),
        review: Some(ExecutionChoice::Value(ExecutionReview::Enabled(false))),
        ..Default::default()
    }
}

async fn prepare_generation(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<(cairn_core::models::Recipe, ExecutionSnapshot), String> {
    cairn_core::execution::recipe::prepare_system_launch(
        orch,
        project_id,
        cairn_core::models::SystemWorker::InferenceProfiler,
        generation_settings(),
    )
    .await
}

pub async fn launch(
    orch: &Orchestrator,
    project_id: &str,
    model: &str,
    pool: &str,
    replacement: Option<&str>,
    run: Option<i64>,
    build: Option<&str>,
) -> Result<LaunchedGeneration, String> {
    let target = match replacement {
        Some(profile) => Some(super::replacement::capture(&orch.db.local, model, profile).await?),
        None => None,
    };
    let inventory = load_inventory(&orch.db.local).await?;
    let detected = resolve_pool(orch, pool)?;
    let reported = pool_hardware(&detected, &executor_snapshots(orch), &BTreeMap::new());
    preflight(
        &inventory,
        &orch.fleet.network(),
        model,
        &detected,
        reported,
    )?;
    let (recipe, mut snapshot) = prepare_generation(orch, project_id).await?;
    let agent = sole_agent(&snapshot)?;
    if let Some(refusal) = predicted_refusal(orch, project_id, &snapshot, &agent.id) {
        return Err(refusal);
    }

    let owning = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project_key = cairn_core_base::projects::crud::get_db(&owning, project_id)
        .await
        .map_err(|error| error.to_string())?
        .map(|project| project.key)
        .ok_or_else(|| format!("project {project_id} not found"))?;
    let id = uuid::Uuid::new_v4().to_string();
    let pool_key = detected.key.0.clone();
    let authorship = cairn_core_base::issues::authorship::installation_machine_authorship(
        orch.anon_device_manager.device_id(),
        orch.services.clock.now(),
    )
    .map_err(|error| error.to_string())?;
    let (title, description) = filing(model, &pool_key);
    let prompt = launch_prompt(&id, model, &pool_key, target.as_ref(), build);
    let agent_id = agent
        .agent_config
        .as_ref()
        .and_then(|config| config.agent_config_id.clone())
        .ok_or("generation agent has no config id")?;
    let agent_snapshot = snapshot
        .agents
        .get_mut(&agent_id)
        .ok_or("generation agent has no snapshot")?;
    agent_snapshot.prompt.push_str(&format!("\n\n{prompt}"));
    // WHY: Snapshot refresh would otherwise overwrite the generation-specific prompt.
    agent_snapshot.edited_keys.insert("prompt".to_string());
    let prepared = Box::new((recipe, snapshot));
    let issue = cairn_core::issues::mutations::create_issue_in_project(
        orch,
        &project_key,
        title,
        Some(description),
        None,
        None,
        None,
        None,
        authorship,
    )
    .await?;
    let issue_uri = cairn_uri::build_issue_uri(&project_key, issue.number);

    let execution_id = cairn_common::ids::mint_child(&issue.issue_id);
    let row = GenerationRow {
        id: id.clone(),
        project_id: project_id.to_string(),
        issue_id: Some(issue.issue_id.clone()),
        job_id: String::new(),
        mode: AGENT_MODE.into(),
        execution_id: Some(execution_id.clone()),
        attempts: 0,
        draft_revision: 0,
        draft_digest: None,
        verification_id: None,
        cleanup_pending: false,
        node_uri: String::new(),
        model: model.to_string(),
        pool: pool_key,
        state: STARTING.to_string(),
        draft_profile: None,
        draft_written_at: None,
        profile_artifact_id: None,
        profile_revision: None,
        profile_surface_digest: None,
        profile_verification_id: None,
        profile_confirmed_at: None,
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: cairn_core::internal::orchestrator::inference::now_ms(),
        finished_at: None,
    };
    let clock = &*orch.services.clock;
    let regenerating = target.as_ref().map(|target| target.profile_id.as_str());
    if let Some(target) = &target {
        let preserved = cairn_core_base::issues::comments::create(
            &owning,
            clock,
            cairn_core::models::CreateComment {
                issue_id: issue.issue_id.clone(),
                content: prompt,
                source: cairn_core::models::CommentSource::Agent,
            },
        )
        .await;
        if let Err(error) = preserved {
            let error = error.to_string();
            tell_unrecorded(orch, &owning, &issue.issue_id, &id, regenerating, &error).await;
            return Err(format!(
                "{issue_uri} was filed, but its saved profile could not be preserved: {error}"
            ));
        }
        if let Err(error) = snapshot_on_issue(&owning, &issue.issue_id, target).await {
            tell_unrecorded(orch, &owning, &issue.issue_id, &id, regenerating, &error).await;
            return Err(format!(
                "{issue_uri} was filed, but its generation was not started: {error}"
            ));
        }
    }
    if let Err(error) = record(&orch.db.local, &row, target.as_ref(), run).await {
        tell_unrecorded(orch, &owning, &issue.issue_id, &id, regenerating, &error).await;
        return Err(format!(
            "{issue_uri} was filed, but its generation could not be recorded: {error}"
        ));
    }
    orch.notifier.emit_change("inference_generations");
    if let Err(error) = super::scope::mark_issue_runs(&orch.db.local, &id, &issue.issue_id).await {
        let _ = end_starting(&orch.db.local, &owning, clock, &row, &error).await;
        orch.notifier.emit_change("comments");
        return Err(format!(
            "{issue_uri} was filed, but its runs could not be scoped: {error}"
        ));
    }

    let started = cairn_core::execution::recipe::start_prepared_execution(
        orch,
        execution_id.clone(),
        &issue.issue_id,
        prepared,
        project_id,
        None,
        cairn_core::models::TriggerType::Manual,
        cairn_core::execution::recipe::LaunchIntent::NewAttempt,
    )
    .await
    .and_then(|launched| {
        (launched.execution.id == execution_id)
            .then_some(())
            .ok_or_else(|| {
                format!(
                    "the execution started as {}, not {execution_id}",
                    launched.execution.id
                )
            })
    });
    if let Err(error) = started {
        let _ = end_starting(&orch.db.local, &owning, clock, &row, &error).await;
        orch.notifier.emit_change("inference_generations");
        orch.notifier.emit_change("comments");
        return Err(format!(
            "{issue_uri} was filed, but its agent could not be started: {error}"
        ));
    }
    Ok(LaunchedGeneration {
        generation: row,
        issue_uri,
    })
}

pub async fn issue_uri(orch: &Orchestrator, generation: &GenerationRow) -> Option<String> {
    let issue_id = generation.issue_id.clone()?;
    let owning = cairn_core_base::routing::owning_db_for_project(&orch.db, &generation.project_id)
        .await
        .ok()?;
    owning
        .read(move |conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id \
                         WHERE i.id = ?1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => Some(cairn_uri::build_issue_uri(&row.text(0)?, row.i64(1)? as i32)),
                    None => None,
                })
            })
        })
        .await
        .ok()
        .flatten()
}

async fn fail_starting(db: &LocalDb, id: &str, reason: &str) -> Result<bool, String> {
    let (id, outcome) = (
        id.to_string(),
        serde_json::json!({ "reason": reason }).to_string(),
    );
    let now = cairn_core::internal::orchestrator::inference::now_ms();
    db.write(move |conn| {
        let (id, outcome) = (id.clone(), outcome.clone());
        Box::pin(async move {
            let changed = conn
                .execute(
                    "UPDATE inference_generations SET state = ?2, outcome_json = ?3, finished_at = ?4 \
                     WHERE id = ?1 AND state = ?5",
                    params![id.as_str(), LAUNCH_FAILED, outcome.as_str(), now, STARTING],
                )
                .await?;
            Ok(changed > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn tell_unrecorded(
    orch: &Orchestrator,
    owning: &LocalDb,
    issue_id: &str,
    generation_id: &str,
    regenerating: Option<&str>,
    reason: &str,
) {
    if let Err(error) = note_failed_launch(
        owning,
        &*orch.services.clock,
        issue_id,
        generation_id,
        false,
        regenerating,
        reason,
    )
    .await
    {
        log::warn!(
            "generation {generation_id}: its issue could not be told its launch failed: {error}"
        );
    }
    orch.notifier.emit_change("comments");
}

async fn end_starting(
    private: &LocalDb,
    owning: &LocalDb,
    clock: &dyn cairn_core_base::services::Clock,
    generation: &GenerationRow,
    reason: &str,
) -> Result<bool, String> {
    if !fail_starting(private, &generation.id, reason).await? {
        return Ok(false);
    }
    if let Some(issue_id) = generation.issue_id.as_deref() {
        let regenerating = super::replacement::load(private, &generation.id)
            .await
            .ok()
            .flatten()
            .map(|target| target.profile_id);
        if let Err(error) = note_failed_launch(
            owning,
            clock,
            issue_id,
            &generation.id,
            true,
            regenerating.as_deref(),
            reason,
        )
        .await
        {
            log::warn!(
                "generation {}: its issue could not be told its launch failed: {error}",
                generation.id
            );
        }
    }
    Ok(true)
}

async fn note_failed_launch(
    owning: &LocalDb,
    clock: &dyn cairn_core_base::services::Clock,
    issue_id: &str,
    generation_id: &str,
    recorded: bool,
    regenerating: Option<&str>,
    reason: &str,
) -> Result<(), String> {
    let ended = if recorded {
        format!("Generation `{generation_id}` ended `{LAUNCH_FAILED}` before its agent ran")
    } else {
        format!("Generation `{generation_id}` was never recorded, so it did not start")
    };
    let kept = regenerating
        .map(|profile| {
            format!(
                " Profile `{profile}` was not changed and is not being regenerated: it is still \
                 the saved profile shown above."
            )
        })
        .unwrap_or_default();
    let content = format!(
        "**Launch failed.** {ended}: {reason}. No agent works on this issue.{kept} To try \
         again, start a new generation from Settings > Inference."
    );
    cairn_core_base::issues::comments::create(
        owning,
        clock,
        cairn_core::models::CreateComment {
            issue_id: issue_id.to_string(),
            content,
            source: cairn_core::models::CommentSource::Agent,
        },
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

async fn generation_for_execution(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<GenerationRow>, String> {
    Ok(select_generations(
        db,
        "WHERE execution_id = ?1",
        Some(execution_id.to_string()),
    )
    .await?
    .pop())
}

struct JobFacts {
    issue_id: Option<String>,
    execution_id: Option<String>,
    recipe_node_id: Option<String>,
    parent_job_id: Option<String>,
}

async fn job_facts(db: &LocalDb, job_id: &str) -> Result<Option<JobFacts>, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT issue_id, execution_id, recipe_node_id, parent_job_id FROM jobs \
                     WHERE id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => Some(JobFacts {
                    issue_id: row.opt_text(0)?,
                    execution_id: row.opt_text(1)?,
                    recipe_node_id: row.opt_text(2)?,
                    parent_job_id: row.opt_text(3)?,
                }),
                None => None,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn stored_snapshot(db: &LocalDb, execution_id: &str) -> Result<ExecutionSnapshot, String> {
    let execution_id = execution_id.to_string();
    let json = db
        .read(move |conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT snapshot FROM executions WHERE id = ?1",
                        params![execution_id.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .ok_or("its execution has no snapshot")?;
    cairn_core::config::snapshot_migrate::load(&json)
        .map_err(|error| format!("its execution's snapshot does not parse: {error}"))
}

pub async fn reconcile_starting(orch: &Orchestrator) -> Result<usize, String> {
    let starting = select_generations(
        &orch.db.local,
        "WHERE state = ?1",
        Some(STARTING.to_string()),
    )
    .await?;
    let ended = settle_each(&starting, |generation| settle_starting(orch, generation)).await;
    if ended > 0 {
        orch.notifier.emit_change("inference_generations");
    }
    Ok(ended)
}

async fn settle_each<'a, F, Fut>(starting: &'a [GenerationRow], mut settle: F) -> usize
where
    F: FnMut(&'a GenerationRow) -> Fut,
    Fut: std::future::Future<Output = Result<bool, String>>,
{
    let mut ended = 0;
    for generation in starting {
        match settle(generation).await {
            Ok(true) => ended += 1,
            Ok(false) => {}
            Err(error) => log::warn!(
                "generation {}: it could not be settled and stays starting: {error}",
                generation.id
            ),
        }
    }
    ended
}

#[doc(hidden)]
pub async fn settle_starting(
    orch: &Orchestrator,
    generation: &GenerationRow,
) -> Result<bool, String> {
    let owning = cairn_core_base::routing::owning_db_for_project(&orch.db, &generation.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let reason = match generation.execution_id.as_deref() {
        None => "it names no execution".to_string(),
        Some(execution_id) => match execution_state(&owning, execution_id).await? {
            ExecutionState::Missing => {
                "its start was interrupted before its execution was created".to_string()
            }
            ExecutionState::Ended(status) => {
                format!("its execution ended ({status}) before its agent launched")
            }
            ExecutionState::Live => return Ok(false),
        },
    };
    let ended = end_starting(
        &orch.db.local,
        &owning,
        &*orch.services.clock,
        generation,
        &reason,
    )
    .await?;
    if ended {
        orch.notifier.emit_change("comments");
    }
    Ok(ended)
}

#[cfg(test)]
#[path = "launch_tests.rs"]
mod tests;
