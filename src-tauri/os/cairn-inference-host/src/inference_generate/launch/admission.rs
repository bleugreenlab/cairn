use cairn_core::internal::orchestrator::inference_records::{GenerationRow, RUNNING, STARTING};

use cairn_db::turso::params;

use super::{
    end_starting, generation_for_execution, job_facts, native_tools_refusal, sole_agent,
    stored_snapshot,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

enum Refusal {
    Ends(String),
    Job(String),
}

#[doc(hidden)]
pub async fn admit_launch(
    orch: &Orchestrator,
    execution_id: &str,
    job_id: &str,
    backend: &str,
) -> Result<(), String> {
    let Some(generation) = generation_for_execution(&orch.db.local, execution_id).await? else {
        return Ok(());
    };
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| format!("generation {}: {error}", generation.id))?;
    let admitted = admit(
        &orch.db.local,
        &owning,
        &*orch.services.clock,
        &generation,
        execution_id,
        job_id,
        backend,
    )
    .await;
    orch.notifier.emit_change("inference_generations");
    if admitted.is_err() {
        orch.notifier.emit_change("comments");
    }
    admitted
}

pub(super) async fn admit(
    private: &LocalDb,
    owning: &LocalDb,
    clock: &dyn cairn_core_base::services::Clock,
    generation: &GenerationRow,
    execution_id: &str,
    job_id: &str,
    backend: &str,
) -> Result<(), String> {
    match bind(private, owning, generation, execution_id, job_id, backend).await {
        Ok(()) => Ok(()),
        Err(Refusal::Job(why)) => Err(why),
        Err(Refusal::Ends(why)) => {
            end_starting(private, owning, clock, generation, &why).await?;
            Err(why)
        }
    }
}

async fn bind(
    private: &LocalDb,
    owning: &LocalDb,
    generation: &GenerationRow,
    execution_id: &str,
    job_id: &str,
    backend: &str,
) -> Result<(), Refusal> {
    let id = &generation.id;
    let facts = job_facts(owning, job_id)
        .await
        .map_err(Refusal::Job)?
        .ok_or_else(|| Refusal::Job(format!("generation {id}: job {job_id} not found")))?;
    let model = owning_job_model(owning, job_id)
        .await
        .map_err(Refusal::Job)?;

    if !generation.job_id.is_empty() {
        if generation.job_id != job_id {
            return Err(Refusal::Job(format!(
                "execution {execution_id} runs generation {id}'s agent as job {}; job {job_id} \
                 may not launch in it",
                generation.job_id
            )));
        }
        return match native_tools_refusal(&model, backend) {
            Some(why) => Err(Refusal::Job(why)),
            None => Ok(()),
        };
    }
    if generation.state != STARTING
        || generation.mode != crate::inference_generate::launch::AGENT_MODE
    {
        return Err(Refusal::Job(format!(
            "generation {id} is {} and binds no agent; job {job_id} may not launch in its \
             execution",
            generation.state
        )));
    }
    if facts.execution_id.as_deref() != Some(execution_id)
        || facts.issue_id.is_none()
        || facts.issue_id != generation.issue_id
        || facts.parent_job_id.is_some()
    {
        return Err(Refusal::Job(format!(
            "job {job_id} is not the agent of generation {id}'s issue and execution"
        )));
    }
    let snapshot = stored_snapshot(owning, execution_id)
        .await
        .map_err(|why| Refusal::Ends(format!("generation {id}: {why}")))?;
    let agent = sole_agent(&snapshot).map_err(Refusal::Ends)?;
    if facts.recipe_node_id.as_deref() != Some(agent.id.as_str()) {
        return Err(Refusal::Job(format!(
            "job {job_id} does not run generation {id}'s agent node {}",
            agent.name
        )));
    }
    if let Some(why) = native_tools_refusal(&model, backend) {
        return Err(Refusal::Ends(why));
    }
    let node_uri = cairn_core_base::jobs::queries::home_uri_for_job(owning, job_id)
        .await
        .map_err(|error| Refusal::Job(error.to_string()))?
        .ok_or_else(|| Refusal::Job(format!("job {job_id} has no node address")))?;

    let issue_id = generation.issue_id.as_deref().unwrap_or_default();
    let claimed = claim(private, id, execution_id, job_id, &node_uri, issue_id)
        .await
        .map_err(Refusal::Job)?;
    if claimed {
        return Ok(());
    }
    match generation_for_execution(private, execution_id).await {
        Ok(Some(current)) if current.job_id == job_id => Ok(()),
        Ok(_) => Err(Refusal::Job(format!(
            "generation {id} was bound to another job while job {job_id} launched"
        ))),
        Err(error) => Err(Refusal::Job(error)),
    }
}

async fn owning_job_model(db: &LocalDb, job_id: &str) -> Result<String, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT model FROM jobs WHERE id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
    .map(Option::unwrap_or_default)
}

async fn claim(
    db: &LocalDb,
    id: &str,
    execution_id: &str,
    job_id: &str,
    node_uri: &str,
    issue_id: &str,
) -> Result<bool, String> {
    let values = [id, execution_id, job_id, node_uri, issue_id].map(str::to_string);
    db.write(move |conn| {
        let [id, execution_id, job_id, node_uri, issue_id] = values.clone();
        Box::pin(async move {
            let changed = conn
                .execute(
                    "UPDATE inference_generations SET job_id = ?3, node_uri = ?4, state = ?5 \
                     WHERE id = ?1 AND execution_id = ?2 AND state = ?6 AND job_id = ''",
                    params![
                        id.as_str(),
                        execution_id.as_str(),
                        job_id.as_str(),
                        node_uri.as_str(),
                        RUNNING,
                        STARTING
                    ],
                )
                .await?;
            if changed > 0 {
                crate::inference_generate::scope::mark_issue_runs_conn(conn, &id, &issue_id)
                    .await?;
            }
            Ok(changed > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ExecutionState {
    Missing,
    Live,
    Ended(String),
}

pub(super) async fn execution_state(
    db: &LocalDb,
    execution_id: &str,
) -> Result<ExecutionState, String> {
    let execution_id = execution_id.to_string();
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT e.status, \
                            (SELECT COUNT(*) FROM jobs j WHERE j.execution_id = e.id), \
                            (SELECT COUNT(*) FROM jobs j WHERE j.execution_id = e.id \
                               AND j.status NOT IN ('complete', 'failed', 'cancelled')) \
                     FROM executions e WHERE e.id = ?1",
                    params![execution_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(ExecutionState::Missing);
            };
            let status = row.text(0)?;
            let (jobs, live) = (row.i64(1)?, row.i64(2)?);
            Ok(
                if matches!(status.as_str(), "complete" | "failed" | "cancelled")
                    || (jobs > 0 && live == 0)
                {
                    ExecutionState::Ended(status)
                } else {
                    ExecutionState::Live
                },
            )
        })
    })
    .await
    .map_err(|error| error.to_string())
}
