use super::*;
use crate::agent_process::process::{GoalPause, GoalPauseOwner, JobPauseState};
use crate::backends::stdin::GoalObservation;
use cairn_core_base::storage::run_db_blocking;
use cairn_db::remote_lifecycle::RemoteActor;
use cairn_models::wire::codex_app_server::goal::GoalStatus;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalIntent {
    On,
    Off,
}

impl GoalIntent {
    fn as_column(self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Off => "off",
        }
    }

    fn from_column(value: &str) -> Self {
        if value == "off" {
            Self::Off
        } else {
            Self::On
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalDisplay {
    On,
    Off,
    Waiting,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobGoalState {
    pub visible: bool,
    pub intent: GoalIntent,
    pub state: GoalDisplay,
    pub waiting_on: Option<String>,
}

struct GoalFacts {
    status: String,
    session_id: Option<String>,
    backend: Option<String>,
    intent: GoalIntent,
    carries_goal: bool,
}

async fn goal_facts_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<GoalFacts>> {
    let mut rows = conn
        .query(
            "SELECT j.status, j.current_session_id, j.goal_intent, s.backend
               FROM jobs j
               LEFT JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            (job_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let status = row.text(0)?;
    let session_id = row.opt_text(1)?;
    let intent = GoalIntent::from_column(&row.text(2)?);
    let backend = row.opt_text(3)?;
    let carries_goal = crate::todos::base_goal_objective_for_job_conn(conn, job_id)
        .await?
        .is_some();
    Ok(Some(GoalFacts {
        status,
        session_id,
        backend,
        intent,
        carries_goal,
    }))
}

fn load_goal_facts(orch: &Orchestrator, job_id: &str) -> Result<Option<GoalFacts>, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move { goal_facts_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

#[doc(hidden)]
pub fn goal_intent_for_job(orch: &Orchestrator, job_id: &str) -> Result<GoalIntent, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        db.query_opt_text("SELECT goal_intent FROM jobs WHERE id = ?1", (job_id,))
            .await
            .map(|value| value.map_or(GoalIntent::On, |value| GoalIntent::from_column(&value)))
            .map_err(|error| error.to_string())
    })
}

pub(crate) fn goal_intent_for_run(orch: &Orchestrator, run_id: &str) -> Result<GoalIntent, String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|error| error.to_string())?;
        db.query_opt_text(
            "SELECT j.goal_intent FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1",
            (run_id,),
        )
        .await
        .map(|value| value.map_or(GoalIntent::On, |value| GoalIntent::from_column(&value)))
        .map_err(|error| error.to_string())
    })
}

pub(crate) fn record_goal_intent_attributed(
    orch: &Orchestrator,
    job_id: &str,
    intent: GoalIntent,
    remote_action: Option<(RemoteActor, &'static str)>,
) -> Result<(), String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    let change = run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        db.write(|conn| {
            let job_id = job_id.clone();
            let remote_action = remote_action.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE jobs SET goal_intent = ?1 WHERE id = ?2",
                    (intent.as_column(), job_id.as_str()),
                )
                .await?;
                if let Some((actor, action)) = remote_action {
                    actor.record_conn(conn, &job_id, action).await?;
                }
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())?;
        Ok(crate::notify::job_db_change_for_id(&db, &job_id, "update").await)
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

pub fn job_goal_state(orch: &Orchestrator, job_id: &str) -> Result<JobGoalState, String> {
    let facts = load_goal_facts(orch, job_id)?.ok_or_else(|| format!("Job {job_id} not found"))?;
    goal_state_from_facts(orch, &facts)
}

fn goal_state_from_facts(orch: &Orchestrator, facts: &GoalFacts) -> Result<JobGoalState, String> {
    let hidden = JobGoalState {
        visible: false,
        intent: facts.intent,
        state: match facts.intent {
            GoalIntent::On => GoalDisplay::On,
            GoalIntent::Off => GoalDisplay::Off,
        },
        waiting_on: None,
    };
    if facts.backend.as_deref() != Some("codex") || !facts.carries_goal {
        return Ok(hidden);
    }
    let shown = |state, waiting_on| JobGoalState {
        visible: true,
        intent: facts.intent,
        state,
        waiting_on,
    };
    if facts.intent == GoalIntent::Off {
        return Ok(shown(GoalDisplay::Off, None));
    }
    let live_run = facts
        .session_id
        .as_deref()
        .and_then(|session_id| orch.process_state.find_process_by_session(session_id));
    let Some(run_id) = live_run else {
        return Ok(shown(GoalDisplay::On, None));
    };
    match crate::backends::stdin::inspect_goal(&orch.process_state, &run_id)? {
        None => Ok(hidden),
        Some(observation) => {
            let (state, waiting_on) = describe_goal(observation);
            Ok(shown(state, waiting_on))
        }
    }
}

fn describe_goal(observation: GoalObservation) -> (GoalDisplay, Option<String>) {
    let waiting = |on: &str| (GoalDisplay::Waiting, Some(on.to_string()));
    match observation.status {
        GoalStatus::Active => (GoalDisplay::On, None),
        GoalStatus::Paused => match observation.claim {
            None => (GoalDisplay::Unknown, None),
            Some(GoalPause::Owned(owner)) => waiting(match owner {
                GoalPauseOwner::DurableWait { .. } => "a durable wait",
                GoalPauseOwner::DependencyWait { .. } => "a delegated child",
                GoalPauseOwner::UserInput { .. } => "an answer to its question",
            }),
            Some(GoalPause::JobState(JobPauseState::Idle)) => {
                waiting("the job to run again (send it a message)")
            }
            Some(GoalPause::JobState(JobPauseState::Blocked)) => waiting("the job to be unblocked"),
            Some(GoalPause::Interrupted) => {
                waiting("the job to run again after a stop (send it a message)")
            }
            Some(GoalPause::OperatorCompact) => waiting("compaction to finish"),
        },
        GoalStatus::Blocked => waiting("Codex, which reports the goal blocked"),
        GoalStatus::UsageLimited => waiting("usage limits to reset"),
        GoalStatus::BudgetLimited => waiting("more token budget"),
        GoalStatus::Complete => waiting("nothing: the goal is marked complete"),
    }
}

pub fn set_job_goal_intent(
    orch: &Orchestrator,
    job_id: &str,
    intent: GoalIntent,
) -> Result<JobGoalState, String> {
    set_job_goal_intent_attributed(orch, job_id, intent, None)
}

pub fn set_job_goal_intent_attributed(
    orch: &Orchestrator,
    job_id: &str,
    intent: GoalIntent,
    remote: Option<RemoteActor>,
) -> Result<JobGoalState, String> {
    let facts = load_goal_facts(orch, job_id)?.ok_or_else(|| format!("Job {job_id} not found"))?;
    record_goal_intent_attributed(
        orch,
        job_id,
        intent,
        remote.map(|actor| (actor, "set_job_goal_intent")),
    )?;
    let live_run = facts
        .session_id
        .as_deref()
        .and_then(|session_id| orch.process_state.find_process_by_session(session_id));
    if let Some(run_id) = live_run {
        let (runnable, job_pause) = match (intent, facts.status.as_str()) {
            (_, "running" | "pending") => (JobRunnable::Attested, None),
            (GoalIntent::On, "idle") => (JobRunnable::Unknown, Some(JobPauseState::Idle)),
            (GoalIntent::On, "blocked") => (JobRunnable::Unknown, Some(JobPauseState::Blocked)),
            _ => (JobRunnable::Unknown, None),
        };
        crate::backends::stdin::apply_goal_intent(
            &orch.process_state,
            &run_id,
            intent,
            runnable,
            job_pause,
        )?;
    }
    job_goal_state(orch, job_id)
}
