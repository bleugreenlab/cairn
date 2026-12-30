use super::*;
use crate::execution::model_selection::{
    effective_allotment, ResolvedConstraints, SelectionRecord, SelectionRefusal, SelectionSubject,
};
use crate::models::ModelSelection;
use cairn_config::allotment::NodeConstraints;
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::supply::CapacityRefusal;

#[doc(hidden)]
pub fn select_job_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> Result<(), SelectionRefusal> {
    if job.agent_config_id.is_none() {
        return Ok(());
    }
    let guard = LaunchSelectionGuard::capture(owning_db, job)?;
    if let Some(choice) = choose_guarded_job_model(orch, owning_db, job, &guard)? {
        store_launch_selection(owning_db, &job.id, guard, choice)?;
    }
    Ok(())
}

const STALE_LAUNCH_SELECTION: &str = "The job's model selection inputs changed; retry launch";

#[derive(PartialEq, Eq)]
struct LaunchSelectionGuard {
    model: Option<String>,
    current_session_id: Option<String>,
    execution_id: Option<String>,
    selection: Option<String>,
    snapshot: Option<String>,
    session_backend: Option<String>,
    session_backend_id: Option<String>,
    session_status: Option<String>,
    fork_provider: Option<String>,
}

impl LaunchSelectionGuard {
    fn capture(owning_db: &Arc<LocalDb>, job: &DbJob) -> Result<Self, String> {
        let db = owning_db.clone();
        let job_id = job.id.clone();
        let guard = run_db(async move {
            db.read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move { Self::read(conn, &job_id).await })
            })
            .await
            .map_err(|error| db_error("Failed to read the job's model selection inputs", error))
        })?
        .ok_or(STALE_LAUNCH_SELECTION)?;
        if guard.model != job.model
            || guard.current_session_id != job.current_session_id
            || guard.execution_id != job.execution_id
        {
            return Err(STALE_LAUNCH_SELECTION.into());
        }
        Ok(guard)
    }

    async fn read(
        conn: &cairn_db::storage::TrackedConnection,
        job_id: &str,
    ) -> DbResult<Option<Self>> {
        let mut rows = conn
            .query(
                "SELECT j.model, j.current_session_id, j.execution_id, j.selection,
                        e.snapshot, s.backend, s.backend_id, s.status,
                        CASE WHEN s.backend_id IS NULL AND parent.id IS NOT NULL
                                   AND parent.job_id IS NOT j.id THEN s.backend END
                   FROM jobs j
                   LEFT JOIN executions e ON e.id = j.execution_id
                   LEFT JOIN sessions s ON s.id = j.current_session_id
                   LEFT JOIN sessions parent ON parent.id = s.parent_session_id
                  WHERE j.id = ?1",
                (job_id,),
            )
            .await?;
        rows.next()
            .await?
            .map(|row| {
                Ok(Self {
                    model: row.opt_text(0)?,
                    current_session_id: row.opt_text(1)?,
                    execution_id: row.opt_text(2)?,
                    selection: row.opt_text(3)?,
                    snapshot: row.opt_text(4)?,
                    session_backend: row.opt_text(5)?,
                    session_backend_id: row.opt_text(6)?,
                    session_status: row.opt_text(7)?,
                    fork_provider: row.opt_text(8)?,
                })
            })
            .transpose()
    }
}

#[doc(hidden)]
pub enum Choice {
    Pinned(SelectionRecord),
    Selected(SelectionRecord),
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct LaunchProbe {
    pub backend: Option<String>,
    pub supply: Option<CapacityRefusal>,
}

#[doc(hidden)]
pub fn probe_launch(orch: &Orchestrator, job_id: &str) -> Result<LaunchProbe, String> {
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

#[doc(hidden)]
pub fn choose_job_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> Result<Option<Choice>, SelectionRefusal> {
    if job.agent_config_id.is_none() {
        return Ok(None);
    }
    let guard = LaunchSelectionGuard::capture(owning_db, job)?;
    choose_guarded_job_model(orch, owning_db, job, &guard)
}

fn choose_guarded_job_model(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    guard: &LaunchSelectionGuard,
) -> Result<Option<Choice>, SelectionRefusal> {
    let Some(agent_id) = job.agent_config_id.as_deref() else {
        return Ok(None);
    };
    if let Some(json) = &guard.selection {
        serde_json::from_str::<SelectionRecord>(json)
            .map_err(|error| format!("a stored selection does not parse: {error}"))?;
        return Ok(None);
    }
    let snapshot = match job.execution_id.as_ref().zip(guard.snapshot.as_ref()) {
        Some((execution_id, json)) => {
            let db = owning_db.clone();
            let (execution_id, json) = (execution_id.clone(), json.clone());
            Some(run_db(async move {
                db.read(move |conn| {
                    let (execution_id, json) = (execution_id.clone(), json.clone());
                    Box::pin(async move {
                        crate::config::snapshot_migrate::load_conn(conn, &execution_id, &json).await
                    })
                })
                .await
                .map_err(|error| db_error("Failed to load execution snapshot", error))
            })?)
        }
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
    let session_pin = match (job.model.as_deref(), guard.session_backend.as_deref()) {
        (Some(model), Some(backend))
            if guard.session_status.as_deref() == Some("open")
                && guard.session_backend_id.is_some() =>
        {
            Some(ModelSelection::new(backend, Model::new(model)))
        }
        _ => None,
    };
    if let Some(pin) = session_pin.or_else(|| pinned(job.model.as_deref(), agent_pin)) {
        let record = orch.pinned_selection(Some(&job.project_id), &pin, subject)?;
        crate::backends::agy::refuse_off_provider(pin.backend.as_str(), Some(pin.model.as_str()))?;
        return Ok(Some(Choice::Pinned(record)));
    }

    match (snapshot.as_ref(), job.recipe_node_id.as_deref()) {
        (Some(snapshot), Some(node_id)) => select_node_model(
            orch,
            job,
            snapshot,
            agent,
            node_id,
            guard.fork_provider.clone(),
            subject,
        )
        .map(|record| Some(Choice::Selected(record))),
        (_, None) => select_host_model(
            orch,
            owning_db,
            job,
            agent_id,
            agent,
            guard.fork_provider.clone(),
            subject,
        )
        .map(|record| record.map(Choice::Selected)),
        (None, Some(_)) => match job.execution_id.as_deref() {
            Some(execution_id) => Err(format!("Execution {execution_id} has no snapshot").into()),
            None => Ok(None),
        },
    }
}

#[doc(hidden)]
pub fn pinned(job_model: Option<&str>, agent: Option<&ModelSelection>) -> Option<ModelSelection> {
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
    fork_provider: Option<String>,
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
        fork_provider,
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

pub(super) fn has_run_on_a_provider(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<bool, String> {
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
    job: &DbJob,
    snapshot: &ExecutionSnapshot,
    agent: Option<&AgentSnapshot>,
    node_id: &str,
    fork_provider: Option<String>,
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
    constraints.fork_provider = fork_provider;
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

#[doc(hidden)]
pub fn store_job_model_selection(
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

fn store_launch_selection(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    guard: LaunchSelectionGuard,
    choice: Choice,
) -> Result<(), String> {
    let (record, selected) = match &choice {
        Choice::Pinned(record) => (record, false),
        Choice::Selected(record) => (record, true),
    };
    let json = serde_json::to_string(record)
        .map_err(|error| format!("a selection does not serialize: {error}"))?;
    let model = record.chosen.model.as_str().to_string();
    let backend = record.chosen.backend.clone();
    let provenance = &record.provenance;
    let guard = Arc::new(guard);
    let stored = run_db({
        let job_id = job_id.to_string();
        let db = owning_db.clone();
        async move {
            // WHY: The snapshot and current session can change without writing the job row.
            db.exclusive(move |conn| {
                let (job_id, json, model, backend) =
                    (job_id.clone(), json.clone(), model.clone(), backend.clone());
                let guard = guard.clone();
                Box::pin(async move {
                    if LaunchSelectionGuard::read(conn, &job_id).await?.as_ref() != Some(&*guard) {
                        return Ok(false);
                    }
                    if !selected {
                        cairn_db::db_records::set_job_selection_conn(conn, &job_id, Some(&json))
                            .await?;
                        return Ok(true);
                    }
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
                    Ok(true)
                })
            })
            .await
            .map_err(|e| db_error("Failed to store the job's selection", e))
        }
    })?;
    if !stored {
        return Err(STALE_LAUNCH_SELECTION.into());
    }
    log::info!("[select] job {job_id}: {provenance}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::model_selection::{Requirement, RequirementSource};

    #[tokio::test]
    async fn launch_selection_persistence_refuses_intervening_edits() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(dir.path().join("launch-selection.db"))
                .await
                .unwrap(),
        );
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                VALUES ('p', 'default', 'P', 'p', '/repo', 1, 1);
             INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
                VALUES ('x', 'build', 'p', 'running', 1,
                    '{\"agents\":{\"build\":{\"selection\":{\"backend\":\"ollama\",\"model\":\"shared\"}}}}');
             INSERT INTO jobs (id, project_id, execution_id, agent_config_id,
                               status, model, created_at, updated_at)
                VALUES ('j', 'p', 'x', 'build', 'pending', 'shared', 1, 1);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                VALUES ('s', 'j', 'ollama', 'open', 1, 1, 1);
             UPDATE jobs SET current_session_id = 's' WHERE id = 'j';",
        )
        .await
        .unwrap();
        let record = SelectionRecord {
            allotment: Vec::new(),
            requirement: Requirement {
                effort: None,
                source: RequirementSource::Pinned,
                note: String::new(),
            },
            band: None,
            candidates: Vec::new(),
            task: None,
            chosen: ModelSelection::new("ollama", Model::new("shared")),
            maker: None,
            account: None,
            extras: Default::default(),
            relaxations: Vec::new(),
            provenance: String::new(),
            subject: SelectionSubject::default(),
        };
        let read_guard = || async {
            db.read(|conn| Box::pin(LaunchSelectionGuard::read(conn, "j")))
                .await
                .unwrap()
                .unwrap()
        };
        let edits = [
            (
                "UPDATE executions SET snapshot = json_set(snapshot,
                    '$.agents.build.selection.backend', 'claude') WHERE id = 'x'",
                "UPDATE executions SET snapshot = json_set(snapshot,
                    '$.agents.build.selection.backend', 'ollama') WHERE id = 'x'",
            ),
            (
                "UPDATE sessions SET backend = 'claude' WHERE id = 's'",
                "UPDATE sessions SET backend = 'ollama' WHERE id = 's'",
            ),
            (
                "UPDATE jobs SET model = 'edited' WHERE id = 'j'",
                "UPDATE jobs SET model = 'shared' WHERE id = 'j'",
            ),
            (
                "UPDATE jobs SET current_session_id = NULL WHERE id = 'j'",
                "UPDATE jobs SET current_session_id = 's' WHERE id = 'j'",
            ),
            (
                "UPDATE jobs SET selection = '{}' WHERE id = 'j'",
                "UPDATE jobs SET selection = NULL WHERE id = 'j'",
            ),
        ];
        for (edit, restore) in edits {
            for choice in [
                Choice::Pinned(record.clone()),
                Choice::Selected(record.clone()),
            ] {
                let job = load_job(db.clone(), "j".into(), "missing fixture job")
                    .await
                    .unwrap();
                let guard = LaunchSelectionGuard::capture(&db, &job).unwrap();
                db.execute(edit, ()).await.unwrap();
                let edited = read_guard().await;
                assert!(
                    store_launch_selection(&db, "j", guard, choice).is_err(),
                    "{edit}"
                );
                assert!(read_guard().await == edited, "{edit}");
                db.execute(restore, ()).await.unwrap();
            }
        }
        let guard = read_guard().await;
        store_launch_selection(&db, "j", guard, Choice::Pinned(record.clone())).unwrap();
        let pinned = read_guard().await;
        let stored: SelectionRecord = serde_json::from_str(&pinned.selection.unwrap()).unwrap();
        assert_eq!(stored, record);
        assert_eq!(pinned.model.as_deref(), Some("shared"));
        assert_eq!(pinned.session_backend.as_deref(), Some("ollama"));

        db.execute("UPDATE jobs SET selection = NULL WHERE id = 'j'", ())
            .await
            .unwrap();
        let guard = read_guard().await;
        let mut record = record;
        record.chosen = ModelSelection::new("claude", Model::new("sonnet"));
        store_launch_selection(&db, "j", guard, Choice::Selected(record.clone())).unwrap();
        let selected = read_guard().await;
        let stored: SelectionRecord = serde_json::from_str(&selected.selection.unwrap()).unwrap();
        assert_eq!(stored, record);
        assert_eq!(selected.model.as_deref(), Some("sonnet"));
        assert_eq!(selected.session_backend.as_deref(), Some("claude"));
    }
}
