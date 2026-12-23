use super::*;
use crate::execution::model_selection::{
    effective_allotment, ResolvedConstraints, SelectionRecord, SelectionRefusal, SelectionSubject,
};
use crate::models::ModelSelection;
use cairn_config::allotment::NodeConstraints;
use cairn_models::supply::CapacityRefusal;
use cairn_models::types::catalog::VerbKind;

pub(super) fn select_job_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> Result<(), SelectionRefusal> {
    match choose_job_model(orch, owning_db, job)? {
        None => {}
        Some(Choice::Pinned(record)) => {
            log::info!("[select] job {}: {}", job.id, record.provenance);
            orch.store_job_selection(&job.id, &record)?;
        }
        Some(Choice::Selected(record)) => {
            log::info!("[select] job {}: {}", job.id, record.provenance);
            store_node_model(owning_db, &job.id, &record)?;
        }
    }
    Ok(())
}

enum Choice {
    Pinned(SelectionRecord),
    Selected(SelectionRecord),
}

#[derive(Debug, Default)]
pub(crate) struct LaunchProbe {
    pub backend: Option<String>,
    pub supply: Option<CapacityRefusal>,
}

pub(crate) fn probe_launch(orch: &Orchestrator, job_id: &str) -> Result<LaunchProbe, String> {
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found",
    ))?;
    if let Some(record) = orch.job_selection(job_id)? {
        return Ok(LaunchProbe {
            backend: Some(record.chosen.backend.as_str().to_string()),
            supply: orch.pinned_integration_block(Some(&job.project_id), &record.chosen)?,
        });
    }
    Ok(match choose_job_model(orch, &owning_db, &job) {
        Ok(Some(Choice::Pinned(record) | Choice::Selected(record))) => LaunchProbe {
            backend: Some(record.chosen.backend.as_str().to_string()),
            supply: None,
        },
        Err(SelectionRefusal::NoSupply(refusal)) => LaunchProbe {
            backend: None,
            supply: Some(refusal),
        },
        Ok(None) | Err(SelectionRefusal::Misconfigured { .. }) => LaunchProbe::default(),
    })
}

fn choose_job_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> Result<Option<Choice>, SelectionRefusal> {
    let Some(agent_id) = job.agent_config_id.as_deref() else {
        return Ok(None);
    };
    if orch.job_selection(&job.id)?.is_some() {
        return Ok(None);
    }
    let snapshot = match job.execution_id.as_deref() {
        Some(execution_id) => load_snapshot(owning_db, execution_id)?,
        None => None,
    };
    let agent = snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.agents.get(agent_id));
    let subject = SelectionSubject {
        issue_id: job.issue_id.clone(),
        execution_id: job.execution_id.clone(),
        node_id: job.recipe_node_id.clone(),
        job_id: Some(job.id.clone()),
    };

    let delegated = match (&job.execution_id, &job.recipe_node_id) {
        (Some(execution), Some(node)) => {
            let execution = execution.clone();
            let node = node.clone();
            let db = owning_db.clone();
            run_db(async move {
                db.read(move |conn| {
                    let execution = execution.clone();
                    let node = node.clone();
                    Box::pin(async move {
                        cairn_workflow::delegated_packets::find_by_node(conn, &execution, &node)
                            .await
                    })
                })
                .await
                .map_err(|error| db_error("Failed to read the delegated task", error))
            })?
        }
        _ => None,
    };
    let agent_pin = agent.and_then(|agent| agent.selection_for_node(delegated.as_ref()));
    let session_pin = match (job.model.as_deref(), job.current_session_id.as_ref()) {
        (Some(model), Some(id)) => run_db(load_session_optional(owning_db.clone(), id.clone()))?
            .filter(|session| session.status == SessionStatus::Open && session.backend_id.is_some())
            .map(|session| ModelSelection::new(session.backend, Model::new(model))),
        _ => None,
    };
    if let Some(pin) = session_pin.or_else(|| pinned(job.model.as_deref(), agent_pin)) {
        let record = orch.pinned_selection(Some(&job.project_id), &pin, subject)?;
        crate::backends::agy::refuse_off_provider(pin.backend.as_str(), Some(pin.model.as_str()))?;
        return Ok(Some(Choice::Pinned(record)));
    }

    match (snapshot.as_ref(), job.recipe_node_id.as_deref()) {
        (Some(snapshot), Some(node_id)) => {
            select_node_model(orch, owning_db, job, snapshot, agent, node_id, subject)
                .map(|record| Some(Choice::Selected(record)))
        }
        (_, None) => select_host_model(orch, owning_db, job, agent_id, agent, subject)
            .map(|record| record.map(Choice::Selected)),
        (None, Some(_)) => match job.execution_id.as_deref() {
            Some(execution_id) => Err(format!("Execution {execution_id} has no snapshot").into()),
            None => Ok(None),
        },
    }
}

pub(crate) fn pinned(
    job_model: Option<&str>,
    agent: Option<&ModelSelection>,
) -> Option<ModelSelection> {
    match (job_model, agent) {
        (Some(model), Some(selection)) if selection.model.as_str() == model => {
            Some(selection.clone())
        }
        (Some(model), _) => Some(ModelSelection::new(
            crate::backends::resolved_backend_for_model(model),
            Model::new(model),
        )),
        (None, selection) => selection.cloned(),
    }
}

fn load_snapshot(
    owning_db: &Arc<LocalDb>,
    execution_id: &str,
) -> Result<Option<ExecutionSnapshot>, String> {
    run_db({
        let db = owning_db.clone();
        let execution_id = execution_id.to_string();
        async move {
            db.read(move |conn| {
                let execution_id = execution_id.clone();
                Box::pin(async move { load_execution_snapshot_conn(conn, &execution_id).await })
            })
            .await
            .map_err(|e| db_error("Failed to load execution snapshot", e))
        }
    })
}

fn select_host_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    agent_id: &str,
    agent: Option<&AgentSnapshot>,
    subject: SelectionSubject,
) -> Result<Option<SelectionRecord>, SelectionRefusal> {
    if has_run_on_a_provider(owning_db, &job.id)? {
        return Ok(None);
    }
    let models = match agent {
        Some(agent) => agent.models.clone(),
        None => {
            crate::config::agents::get_agent(&orch.library_roots(Some(&job.project_id))?, agent_id)
                .map_err(|e| format!("Failed to load agent config '{agent_id}': {e}"))?
                .ok_or_else(|| format!("Agent config '{agent_id}' not found"))?
                .models
        }
    };
    let defaults = orch.effective_models(Some(&job.project_id))?.default_models;
    let allotment = effective_allotment(None, &models, &defaults);
    let constraints = ResolvedConstraints {
        fork_provider: forked_provider(owning_db, &job.id)?,
        ..ResolvedConstraints::default()
    };
    orch.select_models(
        Some(&job.project_id),
        &allotment,
        VerbKind::Session,
        &constraints,
        subject,
    )
    .map(Some)
    .map_err(|refusal| refusal.context(format!("{agent_id} cannot launch")))
}

fn forked_provider(owning_db: &Arc<LocalDb>, job_id: &str) -> Result<Option<String>, String> {
    let job_id = job_id.to_string();
    run_db({
        let db = owning_db.clone();
        async move {
            db.read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT s.backend FROM jobs j
                             JOIN sessions s ON s.id = j.current_session_id
                             JOIN sessions parent ON parent.id = s.parent_session_id
                             WHERE j.id = ?1
                               AND s.backend_id IS NULL
                               AND parent.job_id IS NOT j.id",
                            params![job_id.as_str()],
                        )
                        .await?;
                    match rows.next().await? {
                        Some(row) => Ok(Some(row.get::<String>(0)?)),
                        None => Ok(None),
                    }
                })
            })
            .await
            .map_err(|e| db_error("Failed to read the job's session", e))
        }
    })
}

fn has_run_on_a_provider(owning_db: &Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
    let job_id = job_id.to_string();
    run_db({
        let db = owning_db.clone();
        async move {
            db.read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT 1 FROM sessions
                             WHERE job_id = ?1 AND backend_id IS NOT NULL LIMIT 1",
                            params![job_id.as_str()],
                        )
                        .await?;
                    Ok(rows.next().await?.is_some())
                })
            })
            .await
            .map_err(|e| db_error("Failed to read the job's sessions", e))
        }
    })
}

fn select_node_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    snapshot: &ExecutionSnapshot,
    agent: Option<&AgentSnapshot>,
    node_id: &str,
    subject: SelectionSubject,
) -> Result<SelectionRecord, SelectionRefusal> {
    let execution_id = job.execution_id.as_deref().unwrap_or_default();
    let node = snapshot.recipe.nodes.iter().find(|node| node.id == node_id);
    let node_config = node.and_then(|node| node.agent_config.as_ref());
    let label = node.map_or(node_id, |node| node.name.as_str());
    let defaults = orch.effective_models(Some(&job.project_id))?.default_models;
    let allotment = effective_allotment(
        node_config.and_then(|config| config.models.as_deref()),
        agent.map_or(&[][..], |agent| agent.models.as_slice()),
        &defaults,
    );
    let mut constraints = match node_config {
        Some(config) => resolve_constraints(orch, execution_id, snapshot, &config.constraints)?,
        None => ResolvedConstraints::default(),
    };
    constraints.fork_provider = forked_provider(owning_db, &job.id)?;
    orch.select_models(
        Some(&job.project_id),
        &allotment,
        VerbKind::Session,
        &constraints,
        subject,
    )
    .map_err(|refusal| refusal.context(format!("{label} cannot launch")))
}

fn resolve_constraints(
    orch: &Orchestrator,
    execution_id: &str,
    snapshot: &ExecutionSnapshot,
    constraints: &NodeConstraints,
) -> Result<ResolvedConstraints, String> {
    let mut resolved = ResolvedConstraints::default();
    for (name, slot, reference) in [
        (
            "sameBandAs",
            &mut resolved.same_band_as,
            &constraints.same_band_as,
        ),
        (
            "differentMakerFrom",
            &mut resolved.different_maker_from,
            &constraints.different_maker_from,
        ),
    ] {
        let Some(reference) = reference else {
            continue;
        };
        let upstream = snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.id == *reference)
            .map_or(reference.as_str(), |node| node.name.as_str())
            .to_string();
        let record = orch.node_selection(execution_id, reference)?.ok_or_else(|| {
            format!(
                "{name} names '{upstream}', which has not launched yet; a constraint reads the choice its node stores when it launches"
            )
        })?;
        *slot = Some((upstream, record));
    }
    Ok(resolved)
}

pub(crate) fn reselect_for_provider_refusal(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    excluded_providers: &std::collections::BTreeSet<String>,
) -> Result<Option<SelectionRecord>, String> {
    let snapshot = match job.execution_id.as_deref() {
        Some(execution_id) => load_snapshot(owning_db, execution_id)?,
        None => None,
    };
    let node_config = snapshot
        .as_ref()
        .zip(job.recipe_node_id.as_deref())
        .and_then(|(snapshot, node_id)| {
            snapshot
                .recipe
                .nodes
                .iter()
                .find(|node| node.id == node_id)
                .and_then(|node| node.agent_config.as_ref())
        });
    let allotment = match orch.job_selection(&job.id)? {
        Some(record) if !record.allotment.is_empty() => record.allotment,
        _ => {
            let agent_models = match (snapshot.as_ref(), job.agent_config_id.as_deref()) {
                (Some(snapshot), Some(agent_id)) if snapshot.agents.contains_key(agent_id) => {
                    snapshot.agents[agent_id].models.clone()
                }
                (_, Some(agent_id)) => orch
                    .library_roots(Some(&job.project_id))
                    .ok()
                    .and_then(|roots| {
                        crate::config::agents::get_agent(&roots, agent_id)
                            .ok()
                            .flatten()
                    })
                    .map(|agent| agent.models)
                    .unwrap_or_default(),
                (_, None) => Vec::new(),
            };
            let defaults = orch.effective_models(Some(&job.project_id))?.default_models;
            effective_allotment(
                node_config.and_then(|config| config.models.as_deref()),
                &agent_models,
                &defaults,
            )
        }
    };
    if allotment.is_empty() {
        return Ok(None);
    }
    let mut constraints = match (snapshot.as_ref(), job.execution_id.as_deref(), node_config) {
        (Some(snapshot), Some(execution_id), Some(config)) => {
            resolve_constraints(orch, execution_id, snapshot, &config.constraints)
                .unwrap_or_default()
        }
        _ => ResolvedConstraints::default(),
    };
    constraints.fork_provider = None;
    constraints.excluded_providers = excluded_providers
        .iter()
        .map(|provider| provider.to_ascii_lowercase())
        .collect();
    let subject = SelectionSubject {
        issue_id: job.issue_id.clone(),
        execution_id: job.execution_id.clone(),
        node_id: job.recipe_node_id.clone(),
        job_id: Some(job.id.clone()),
    };
    match orch.select_models(
        Some(&job.project_id),
        &allotment,
        VerbKind::Session,
        &constraints,
        subject,
    ) {
        Ok(record) => {
            let still_excluded = constraints
                .excluded_providers
                .iter()
                .any(|provider| provider.eq_ignore_ascii_case(record.chosen.backend.as_str()));
            if still_excluded {
                return Ok(None);
            }
            Ok(Some(record))
        }
        Err(_) => Ok(None),
    }
}

pub(crate) fn store_job_model_selection(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    record: &SelectionRecord,
) -> Result<(), String> {
    let json = serde_json::to_string(record)
        .map_err(|error| format!("a selection does not serialize: {error}"))?;
    let model = record.chosen.model.as_str().to_string();
    let job_id = job_id.to_string();
    run_db({
        let db = owning_db.clone();
        async move {
            db.write(move |conn| {
                let (job_id, json, model) = (job_id.clone(), json.clone(), model.clone());
                Box::pin(async move {
                    conn.execute(
                        "UPDATE jobs SET model = ?1, selection = ?2, updated_at = ?3 WHERE id = ?4",
                        params![
                            model.as_str(),
                            json.as_str(),
                            chrono::Utc::now().timestamp(),
                            job_id.as_str()
                        ],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|e| db_error("Failed to store the job's selection", e))
        }
    })
}

fn store_node_model(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    record: &SelectionRecord,
) -> Result<(), String> {
    let json = serde_json::to_string(record)
        .map_err(|error| format!("a selection does not serialize: {error}"))?;
    let model = record.chosen.model.as_str().to_string();
    let backend = record.chosen.backend.clone();
    let job_id = job_id.to_string();
    run_db({
        let db = owning_db.clone();
        async move {
            db.write(move |conn| {
                let (job_id, json, model, backend) =
                    (job_id.clone(), json.clone(), model.clone(), backend.clone());
                Box::pin(async move {
                    conn.execute(
                        "UPDATE jobs SET model = ?1, selection = ?2, updated_at = ?3 WHERE id = ?4",
                        params![
                            model.as_str(),
                            json.as_str(),
                            chrono::Utc::now().timestamp(),
                            job_id.as_str()
                        ],
                    )
                    .await?;
                    conn.execute(
                        "UPDATE sessions SET backend = ?1
                         WHERE id = (SELECT current_session_id FROM jobs WHERE id = ?2)
                           AND status = 'open' AND backend_id IS NULL",
                        params![backend.as_str(), job_id.as_str()],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|e| db_error("Failed to store the job's selection", e))
        }
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::models::UpdateSettings;
    use crate::orchestrator::models::testing::bare_orchestrator;
    use cairn_config::allotment::{model_ref, parse_model_ref, ModelsConfig, Pool, PoolKind, Rung};
    use cairn_models::types::catalog::{claude_models, DiscoveredModel, ProviderModelCatalog};

    fn band(id: &str) -> Pool {
        Pool {
            id: id.into(),
            name: None,
            description: format!("{id} work"),
            kind: PoolKind::Band,
        }
    }

    fn rung(model: &str, band: &str) -> Rung {
        Rung {
            model: parse_model_ref(model).unwrap(),
            band: Some(band.into()),
            options: Default::default(),
        }
    }

    fn ladder(rungs: &[(&str, &str)]) -> ModelsConfig {
        ModelsConfig {
            pools: vec![band("lg"), band("md"), band("sm")],
            ladder: rungs
                .iter()
                .map(|(model, band)| rung(model, band))
                .collect(),
            ..ModelsConfig::default()
        }
    }

    pub(in crate::execution::jobs) fn two_makers() -> ModelsConfig {
        ladder(&[
            ("claude/haiku", "sm"),
            ("claude/sonnet", "md"),
            ("codex/gpt-5.6-terra", "md"),
            ("claude/opus", "lg"),
            ("codex/gpt-5.6-sol", "lg"),
        ])
    }

    pub(in crate::execution::jobs) fn codex_on_top() -> ModelsConfig {
        ladder(&[
            ("claude/haiku", "sm"),
            ("claude/sonnet", "md"),
            ("claude/opus", "md"),
            ("codex/gpt-5.6-sol", "lg"),
        ])
    }

    fn chat(id: &str) -> DiscoveredModel {
        let mut model = claude_models().remove(0);
        model.id = id.into();
        model.model = id.into();
        model.display_name = id.into();
        model.supported_reasoning_efforts = ["low", "medium", "high"]
            .into_iter()
            .map(
                |effort| cairn_models::types::catalog::DiscoveredReasoningEffort {
                    reasoning_effort: effort.into(),
                    description: None,
                },
            )
            .collect();
        model
    }

    fn agent_node(
        id: &str,
        agent: &str,
        models: Option<&[&str]>,
        upstream: Option<&str>,
    ) -> serde_json::Value {
        let mut config = serde_json::json!({ "agentConfigId": agent });
        if let Some(models) = models {
            config["models"] = serde_json::json!(models);
        }
        if let Some(upstream) = upstream {
            config["constraints"] =
                serde_json::json!({ "sameBandAs": upstream, "differentMakerFrom": upstream });
        }
        serde_json::json!({
            "id": id, "nodeType": "agent", "name": id,
            "position": { "x": 0.0, "y": 0.0 }, "agentConfig": config
        })
    }

    pub(in crate::execution::jobs) fn serve_claude_and_codex(
        orch: &Orchestrator,
        models: ModelsConfig,
    ) {
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec!["claude".into(), "codex".into()]),
            models: Some(models),
            ..Default::default()
        })
        .unwrap();
        for (backend, models) in [
            ("claude", claude_models()),
            ("codex", vec![chat("gpt-5.6-sol"), chat("gpt-5.6-terra")]),
        ] {
            orch.seed_model_catalog_for_test(ProviderModelCatalog {
                backend: backend.into(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            });
        }
    }

    #[tokio::test]
    async fn spawned_tasks_select_independently_of_the_shared_agent_snapshot() {
        use crate::execution::delegation::{
            runtime::spawn::{
                spawn_task_packets_within,
                unstarted_child_testing::{explore_payload, parent_fixture},
            },
            SpawnTaskPacketsInput,
        };
        use std::time::Duration;

        let (orch, _) = parent_fixture("delegated-task-models.db").await;
        serve_claude_and_codex(&orch, codex_on_top());
        std::fs::write(
            orch.config_dir.join("agents/explore.md"),
            "---\nname: Explore\ndescription: Reads code\nmodels: [lg]\n---\nExplore the code.\n",
        )
        .unwrap();
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
               VALUES ('t', 'p', 'general', 'active', 1, 1);
             UPDATE jobs SET thread_id='t', issue_id=NULL WHERE id='j-parent';
             UPDATE runs SET issue_id=NULL WHERE id='run-parent';
             UPDATE executions SET issue_id=NULL WHERE id='e';",
        )
        .await
        .unwrap();
        let agent = serde_json::json!({
            "id": "explore", "name": "Explore", "description": "Reads code",
            "prompt": "Explore the code.", "tools": [], "models": ["lg"],
            "selection": {"backend": "claude", "model": "gemini-4-neon"},
            "editedKeys": []
        });
        db.execute(
            "UPDATE executions SET snapshot=json_set(snapshot, '$.agents.explore', json(?1))
             WHERE id='e'",
            params![agent.to_string()],
        )
        .await
        .unwrap();

        let mut opus = explore_payload("opus task");
        opus.models = Some(serde_json::from_value(serde_json::json!(["claude/opus"])).unwrap());
        let mut terra = explore_payload("terra task");
        terra.models =
            Some(serde_json::from_value(serde_json::json!(["codex/gpt-5.6-terra"])).unwrap());
        let mut fork = explore_payload("edited pin fork");
        fork.session = crate::execution::delegation::DelegatedTaskSessionMode::Fork;
        let tasks = [
            (terra, "codex/gpt-5.6-terra", false),
            (explore_payload("default task"), "codex/gpt-5.6-sol", false),
            (fork, "claude/sonnet", true),
            (opus, "claude/opus", false),
        ];
        for (payload, expected, edited) in tasks {
            if edited {
                db.execute(
                    "UPDATE executions SET snapshot=json_set(snapshot,
                        '$.agents.explore.selection.model', 'sonnet',
                        '$.agents.explore.editedKeys', json('[\"selection\"]'))
                     WHERE id='e'",
                    (),
                )
                .await
                .unwrap();
            }
            let outcome = spawn_task_packets_within(
                &orch,
                SpawnTaskPacketsInput {
                    run_id: Some("run-parent"),
                    cwd: "/tmp",
                    payloads: &[payload],
                    parent_tool_use_id: None,
                    background: true,
                    model_facing: true,
                },
                Duration::from_millis(200),
            )
            .await;
            assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
            let child = &outcome.spawned[0].job_id;
            assert_eq!(
                db.query_text(
                    "SELECT status FROM jobs WHERE id = ?1",
                    params![child.as_str()]
                )
                .await
                .unwrap()
                .as_deref(),
                Some("pending")
            );
            let snapshot = crate::execution::snapshot_edit::load_execution_snapshot(db, "e")
                .await
                .unwrap()
                .unwrap();
            crate::execution::snapshot_edit::sync_pending_recipe_models(db, "e", &snapshot)
                .await
                .unwrap();
            if expected == "claude/opus" {
                crate::execution::snapshot_edit::update_execution_agent(
                    &orch,
                    "e",
                    "explore",
                    serde_json::json!({
                        "selection": {"backend": "codex", "model": "gpt-5.6-terra"}
                    }),
                    None,
                    None,
                )
                .await
                .unwrap();
            }
            let pending = job(db, child);
            assert_eq!(pending.execution_id.as_deref(), Some("e"));
            assert_eq!(pending.thread_id.as_deref(), Some("t"));
            assert_eq!(pending.model.as_deref(), edited.then_some("sonnet"));
            let preview = crate::execution::launch_preview::preview_execution(&orch, db, "e", "p")
                .await
                .unwrap();
            let step = preview
                .iter()
                .find(|step| Some(step.node_id.as_str()) == pending.recipe_node_id.as_deref())
                .unwrap();
            assert_eq!(step.model().as_deref(), Some(expected), "{}", step.line());
            assert_eq!(
                model_ref(&launch(&orch, db, child).unwrap().chosen),
                expected
            );
            let (provider, model) = expected.split_once('/').unwrap();
            let launched = job(db, child);
            assert_eq!(launched.model.as_deref(), Some(model));
            let backend = db
                .query_opt_text(
                    "SELECT backend FROM sessions WHERE id=?1",
                    params![launched.current_session_id.unwrap()],
                )
                .await
                .unwrap();
            assert_eq!(backend.as_deref(), Some(provider));
        }
    }

    #[tokio::test]
    async fn a_bare_model_keeps_its_bound_session_provider_without_a_listing() {
        let (orch, db, _repo) = execution(two_makers(), &[("build-1", None, None)]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                VALUES('s','build-1','codex','native','open',1,1,1);
             UPDATE jobs SET current_session_id='s',model='unlisted' WHERE id='build-1';",
        )
        .await
        .unwrap();
        assert_eq!(
            model_ref(&launch(&orch, &db, "build-1").unwrap().chosen),
            "codex/unlisted"
        );
    }

    #[tokio::test]
    async fn a_closed_session_does_not_override_an_edited_provider() {
        let (orch, db, _repo) = execution(two_makers(), &[("build-1", None, None)]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                VALUES('s','build-1','claude','native','closed',1,1,1);
             UPDATE jobs SET current_session_id='s',model='opus' WHERE id='build-1';",
        )
        .await
        .unwrap();
        crate::execution::snapshot_edit::update_execution_agent(
            &orch,
            "x",
            "build",
            serde_json::json!({
                "selection": {"backend": "codex", "model": "gpt-5.6-terra"}
            }),
            None,
            None,
        )
        .await
        .unwrap();

        let edited = job(&db, "build-1");
        assert_eq!(edited.current_session_id.as_deref(), Some("s"));
        assert_eq!(edited.model.as_deref(), Some("gpt-5.6-terra"));
        assert_eq!(
            model_ref(&launch(&orch, &db, "build-1").unwrap().chosen),
            "codex/gpt-5.6-terra"
        );
    }

    #[tokio::test]
    async fn a_known_off_provider_pair_is_not_saved() {
        let (orch, db, _repo) = execution(two_makers(), &[("build-1", None, None)]).await;
        db.execute(
            "UPDATE jobs SET model='gemini-4-neon' WHERE id='build-1'",
            (),
        )
        .await
        .unwrap();

        let refusal = launch(&orch, &db, "build-1").unwrap_err();
        assert!(refusal.contains("only on Antigravity"), "{refusal}");
        assert!(orch.job_selection("build-1").unwrap().is_none());
    }

    type NodeSpec<'a> = (&'a str, Option<&'a [&'a str]>, Option<&'a str>);

    async fn execution(
        models: ModelsConfig,
        nodes: &[NodeSpec<'_>],
    ) -> (Orchestrator, Arc<LocalDb>, tempfile::TempDir) {
        let orch = bare_orchestrator().await;
        serve_claude_and_codex(&orch, models);
        let agent = |id: &str| {
            serde_json::json!({
                "id": id, "name": id, "description": "", "prompt": "p",
                "tools": [], "models": ["sm", "md", "lg"]
            })
        };
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "build", "name": "Build", "description": null, "trigger": "manual",
                "nodes": nodes.iter().map(|(id, models, upstream)| {
                    let agent = if upstream.is_some() { "review" } else { "build" };
                    agent_node(id, agent, *models, *upstream)
                }).collect::<Vec<_>>(),
                "edges": nodes.iter().filter_map(|(id, _, upstream)| {
                    let upstream = (*upstream)?;
                    Some(serde_json::json!({
                        "id": format!("{upstream}-{id}"), "edgeType": "control",
                        "sourceNodeId": upstream, "sourceHandle": "control-out",
                        "targetNodeId": id, "targetHandle": "control-in"
                    }))
                }).collect::<Vec<_>>()
            },
            "agents": { "build": agent("build"), "review": agent("review") },
            "skills": {},
            "triggerContext": { "issueId": null, "projectId": "p", "triggerType": "manual" },
            "createdAt": 1
        });
        let repo = tempfile::tempdir().unwrap();
        let db = orch.db.local.clone();
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', ?1, 1, 1)",
            params![repo.path().to_string_lossy().to_string()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
             VALUES ('x', 'build', 'p', 'running', 1, ?1)",
            params![snapshot.to_string()],
        )
        .await
        .unwrap();
        for (index, (node, _, upstream)) in nodes.iter().enumerate() {
            let agent = if upstream.is_some() {
                "review"
            } else {
                "build"
            };
            db.execute(
                "INSERT INTO jobs (id, project_id, execution_id, recipe_node_id, agent_config_id,
                                   status, created_at, updated_at)
                 VALUES (?1, 'p', 'x', ?1, ?2, 'pending', ?3, ?3)",
                params![*node, agent, index as i64 + 1],
            )
            .await
            .unwrap();
        }
        (orch, db, repo)
    }

    fn job(db: &Arc<LocalDb>, id: &str) -> DbJob {
        run_db(load_job(db.clone(), id.to_string(), "test job")).unwrap()
    }

    fn launch(orch: &Orchestrator, db: &Arc<LocalDb>, id: &str) -> Result<SelectionRecord, String> {
        select_job_model(orch, db, &job(db, id))?;
        Ok(orch
            .job_selection(id)?
            .expect("a launched node stores its selection"))
    }

    fn unsubjected(mut record: SelectionRecord) -> SelectionRecord {
        record.subject = Default::default();
        record
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_preview_predicts_what_each_steps_launch_stores() {
        let exact: &[&str] = &["claude/sonnet"];
        let (orch, db, _repo) = execution(
            two_makers(),
            &[
                ("builder-1", Some(&["md"]), None),
                ("exact", Some(exact), None),
                ("pinned", None, None),
                ("review", None, Some("builder-1")),
            ],
        )
        .await;
        db.execute("UPDATE jobs SET model = 'opus' WHERE id = 'pinned'", ())
            .await
            .unwrap();
        let preview = || async {
            crate::execution::launch_preview::preview_execution(&orch, &db, "x", "p")
                .await
                .unwrap()
        };
        let step = |steps: &[crate::execution::launch_preview::StepPreview], id: &str| {
            steps
                .iter()
                .find(|step| step.node_id == id)
                .cloned()
                .unwrap()
        };

        let before = preview().await;
        let builder = step(&before, "builder-1");
        let review = step(&before, "review");
        let predicted_review = review.record().cloned().unwrap();

        let launched = launch(&orch, &db, "builder-1").unwrap();
        assert_eq!(
            unsubjected(builder.record().cloned().unwrap()),
            unsubjected(launched.clone())
        );
        assert_eq!(
            unsubjected(step(&before, "exact").record().cloned().unwrap()),
            unsubjected(launch(&orch, &db, "exact").unwrap())
        );

        let after = preview().await;
        let review = step(&after, "review").record().cloned().unwrap();
        assert_eq!(review, predicted_review);
        assert_eq!(model_ref(&review.chosen), "codex/gpt-5.6-terra");
        assert_eq!(
            unsubjected(review),
            unsubjected(launch(&orch, &db, "review").unwrap())
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_stores_its_selection_at_launch_and_a_resumed_job_keeps_it() {
        let (orch, db, _repo) = execution(two_makers(), &[("builder-1", None, None)]).await;
        let stored = launch(&orch, &db, "builder-1").unwrap();
        assert_eq!(model_ref(&stored.chosen), "claude/opus");
        assert_eq!(stored.subject.job_id.as_deref(), Some("builder-1"));
        assert_eq!(job(&db, "builder-1").model.as_deref(), Some("opus"));

        orch.update_settings(UpdateSettings {
            models: Some(ladder(&[
                ("claude/opus", "md"),
                ("codex/gpt-5.6-sol", "lg"),
            ])),
            ..Default::default()
        })
        .unwrap();
        let now = orch
            .preview_selection(Some("p"), Some(&["lg".to_string()]), VerbKind::Session)
            .record
            .unwrap();
        assert_eq!(model_ref(&now.chosen), "codex/gpt-5.6-sol");

        select_job_model(&orch, &db, &job(&db, "builder-1")).unwrap();
        assert_eq!(
            orch.job_selection("builder-1").unwrap().as_ref(),
            Some(&stored)
        );
        db.execute("UPDATE jobs SET model = NULL WHERE id = 'builder-1'", ())
            .await
            .unwrap();
        select_job_model(&orch, &db, &job(&db, "builder-1")).unwrap();
        assert_eq!(
            orch.job_selection("builder-1").unwrap().as_ref(),
            Some(&stored)
        );
        let agent = load_agent_config(&orch, &job(&db, "builder-1"))
            .unwrap()
            .unwrap();
        assert_eq!(
            agent.selection.as_ref().map(model_ref).as_deref(),
            Some("claude/opus")
        );
        assert_eq!(agent.extras.as_ref(), Some(&stored.extras));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_forking_task_selects_on_its_forked_sessions_provider() {
        use cairn_models::managed::{claude::CLAUDE, testing};

        let codex_only: &[&str] = &["codex/gpt-5.6-sol"];
        let claude_only: &[&str] = &["claude/opus"];
        let (mut orch, db, _repo) = execution(
            codex_on_top(),
            &[
                ("task-fork", None, None),
                ("task-codex", Some(codex_only), None),
                ("updating-fork", None, None),
                ("claude-only", Some(claude_only), None),
                ("unbound", None, None),
            ],
        )
        .await;
        db.execute(
            "INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
             VALUES ('parent', 'p', 'running', 'ps', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at, backend_id)
             VALUES ('ps', 'parent', 'claude', 'open', 1, 1, 1, 'cli-1')",
            (),
        )
        .await
        .unwrap();
        for (job_id, session) in [
            ("task-fork", "fs1"),
            ("task-codex", "fs2"),
            ("updating-fork", "fs3"),
        ] {
            db.execute(
                "INSERT INTO sessions (id, job_id, backend, status, parent_session_id, sequence, created_at, updated_at)
                 VALUES (?1, ?2, 'claude', 'open', 'ps', 2, 1, 1)",
                params![session, job_id],
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE jobs SET current_session_id = ?1 WHERE id = ?2",
                params![session, job_id],
            )
            .await
            .unwrap();
        }

        let forked = launch(&orch, &db, "task-fork").unwrap();
        assert_eq!(model_ref(&forked.chosen), "claude/opus");

        launch(&orch, &db, "task-codex").unwrap_err();
        assert_eq!(orch.job_selection("task-codex").unwrap(), None);

        let release = tempfile::tempdir().unwrap();
        let claude = testing::installed_release(&CLAUDE, release.path(), "exit 1");
        assert!(claude.installed().is_some());
        let marker = release
            .path()
            .join("tools")
            .join(CLAUDE.name)
            .join("current.json");
        let mut current: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
        current["integration"] = serde_json::json!(CLAUDE.integration + 1);
        std::fs::write(marker, serde_json::to_vec(&current).unwrap()).unwrap();
        assert!(claude.installed().is_none());
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.claude = Arc::new(claude);
        orch.set_models_runtime_for_test(runtime);

        serve_claude_and_codex(
            &orch,
            ladder(&[("codex/gpt-5.6-sol", "md"), ("claude/opus", "lg")]),
        );
        let unbound = launch(&orch, &db, "unbound").unwrap();
        assert_eq!(model_ref(&unbound.chosen), "codex/gpt-5.6-sol");

        let refusals = ["claude-only", "updating-fork"].map(|id| {
            match choose_job_model(&orch, &db, &job(&db, id)) {
                Err(refusal) => refusal,
                Ok(_) => panic!("{id} must not select while Claude Code is updating"),
            }
        });
        assert!(
            refusals.iter().all(|refusal| matches!(
                refusal,
                SelectionRefusal::NoSupply(hold) if hold.reason.contains("Claude Code")
            )),
            "CLI-only and forked work must both get recoverable Claude Code holds: {refusals:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reviewer_reads_its_builders_stored_choice_and_relaxes_only_the_band() {
        let sonnet_lg: &[&str] = &["claude/sonnet", "lg"];
        let md_opus: &[&str] = &["md", "claude/opus"];
        let anthropic_only: &[&str] = &["claude/opus", "claude/sonnet"];
        let (orch, db, _repo) = execution(
            two_makers(),
            &[
                ("builder-1", Some(&["md"]), None),
                ("builder-2", Some(&["lg"]), None),
                ("review-same", None, Some("builder-1")),
                ("review-up", Some(sonnet_lg), Some("builder-1")),
                ("review-down", Some(md_opus), Some("builder-2")),
                ("review-none", Some(anthropic_only), Some("builder-2")),
                ("builder-pinned", None, None),
                ("review-pinned", None, Some("builder-pinned")),
            ],
        )
        .await;

        launch(&orch, &db, "review-same").unwrap_err();
        assert_eq!(orch.job_selection("review-same").unwrap(), None);

        assert_eq!(
            model_ref(&launch(&orch, &db, "builder-1").unwrap().chosen),
            "claude/sonnet"
        );
        assert_eq!(
            model_ref(&launch(&orch, &db, "builder-2").unwrap().chosen),
            "claude/opus"
        );

        let same = launch(&orch, &db, "review-same").unwrap();
        assert_eq!(model_ref(&same.chosen), "codex/gpt-5.6-terra");
        assert_eq!(same.band.as_deref(), Some("md"));
        assert!(same.relaxations.is_empty(), "{:?}", same.relaxations);

        let up = launch(&orch, &db, "review-up").unwrap();
        assert_eq!(model_ref(&up.chosen), "codex/gpt-5.6-sol");

        let down = launch(&orch, &db, "review-down").unwrap();
        assert_eq!(model_ref(&down.chosen), "codex/gpt-5.6-terra");

        db.execute(
            "UPDATE jobs SET model = 'opus' WHERE id = 'builder-pinned'",
            (),
        )
        .await
        .unwrap();
        let pin = launch(&orch, &db, "builder-pinned").unwrap();
        assert_eq!(model_ref(&pin.chosen), "claude/opus");
        assert_eq!(pin.band.as_deref(), Some("lg"));
        assert_eq!(pin.maker.as_deref(), Some("anthropic"));
        assert_eq!(job(&db, "builder-pinned").model.as_deref(), Some("opus"));
        let reads_pin = launch(&orch, &db, "review-pinned").unwrap();
        assert_eq!(model_ref(&reads_pin.chosen), "codex/gpt-5.6-sol");

        let open = launch(&orch, &db, "review-none").unwrap();
        assert_eq!(model_ref(&open.chosen), "claude/opus");
        assert_eq!(job(&db, "review-none").model.as_deref(), Some("opus"));
    }
}
