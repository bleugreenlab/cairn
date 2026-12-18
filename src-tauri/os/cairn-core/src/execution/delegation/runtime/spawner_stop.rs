use crate::models::JobStatus;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone)]
pub struct TaskStopRequest {
    pub task_job_id: String,
    pub stopped_by: String,
    pub by_operator: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskStopOutcome {
    AlreadyFinished {
        // WHY: The stop reply quotes the stored status, including legacy terminal spellings outside JobStatus.
        status: String,
    },
    Stopped(TaskStopReport),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskStopReport {
    pub ran_for_secs: Option<i64>,
    pub live_runs: usize,
    pub ended_processes: usize,
    pub cancelled_batches: usize,
    pub closed_terminals: usize,
    pub sub_tasks: Vec<String>,
    pub interrupt_error: Option<String>,
    pub end_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskStopRecord {
    pub stopped_by: String,
    pub by_operator: bool,
    pub reason: Option<String>,
}

impl TaskStopRecord {
    pub fn describe(&self) -> String {
        let who = if self.by_operator {
            "by the operator".to_string()
        } else {
            format!("by its spawner ({})", self.stopped_by)
        };
        match self.reason.as_deref() {
            Some(reason) => format!("{who}, reason: {reason}"),
            None => who,
        }
    }
}

pub async fn task_stop_record(db: &LocalDb, job_id: &str) -> Option<TaskStopRecord> {
    db.query_opt(
        "SELECT stopped_by, by_operator, reason FROM task_stops WHERE job_id = ?1",
        (job_id.to_string(),),
        |row| {
            Ok(TaskStopRecord {
                stopped_by: row.text(0)?,
                by_operator: row.i64(1)? != 0,
                reason: row.opt_text(2)?,
            })
        },
    )
    .await
    .ok()
    .flatten()
}

pub(super) fn is_terminal_status(status: &str) -> bool {
    status
        .parse::<JobStatus>()
        .is_ok_and(|status| status.is_terminal())
        || matches!(status, "completed" | "skipped")
}

enum Settled {
    Finished(String),
    Cancelled {
        started_at: Option<i64>,
        stopped_at: i64,
        sub_tasks: Vec<String>,
        live_runs: usize,
        latest_run: Option<String>,
    },
}

pub async fn stop_task(
    orch: &Orchestrator,
    request: TaskStopRequest,
) -> Result<TaskStopOutcome, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &request.task_job_id)
        .await
        .map_err(|error| error.to_string())?;
    let settled = {
        let written = request.clone();
        db.write(move |conn| {
            let request = written.clone();
            Box::pin(async move {
                let task = request.task_job_id.as_str();
                let mut rows = conn
                    .query("SELECT status, started_at FROM jobs WHERE id = ?1", (task,))
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Err(DbError::internal(format!("task job {task} not found")));
                };
                let (status, started_at) = (row.text(0)?, row.opt_i64(1)?);
                drop(rows);
                if is_terminal_status(&status) {
                    return Ok(Settled::Finished(status));
                }
                let mut ending = vec![task.to_string()];
                for job in crate::orchestrator::lifecycle::find_descendant_job_ids(conn, task).await?
                {
                    let mut rows = conn
                        .query("SELECT status FROM jobs WHERE id = ?1", (job.as_str(),))
                        .await?;
                    let unfinished = match rows.next().await? {
                        Some(row) => !is_terminal_status(&row.text(0)?),
                        None => false,
                    };
                    drop(rows);
                    if unfinished {
                        ending.push(job);
                    }
                }
                let mut live_runs = 0;
                for job in &ending {
                    let mut rows = conn
                        .query(
                            "SELECT COUNT(*) FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live')",
                            (job.as_str(),),
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        live_runs += usize::try_from(row.i64(0)?).unwrap_or(0);
                    }
                }
                let mut rows = conn
                    .query(
                        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                        (task,),
                    )
                    .await?;
                let latest_run = match rows.next().await? {
                    Some(row) => Some(row.text(0)?),
                    None => None,
                };
                drop(rows);
                let now = chrono::Utc::now().timestamp();
                conn.execute(
                    "INSERT INTO task_stops (job_id, stopped_by, by_operator, reason, stopped_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        task,
                        request.stopped_by.as_str(),
                        i64::from(request.by_operator),
                        request.reason.as_deref(),
                        now
                    ],
                )
                .await?;
                for job in &ending {
                    cairn_workflow::advancement::cancel_job_conn(
                        conn,
                        job,
                        now,
                        cairn_workflow::advancement::SessionCloseReason::JobCancelled,
                    )
                    .await?;
                }
                ending.remove(0);
                Ok(Settled::Cancelled {
                    started_at,
                    stopped_at: now,
                    sub_tasks: ending,
                    live_runs,
                    latest_run,
                })
            })
        })
        .await
        .map_err(|error| format!("Could not stop task job {}: {error}", request.task_job_id))?
    };
    let (started_at, stopped_at, sub_tasks, live_runs, latest_run) = match settled {
        Settled::Finished(status) => return Ok(TaskStopOutcome::AlreadyFinished { status }),
        Settled::Cancelled {
            started_at,
            stopped_at,
            sub_tasks,
            live_runs,
            latest_run,
        } => (started_at, stopped_at, sub_tasks, live_runs, latest_run),
    };

    // WHY: Commit cancellation before interrupting; a crash must not leave a resumable task after a permanent stop.
    let ending: Vec<String> = std::iter::once(request.task_job_id.clone())
        .chain(sub_tasks.iter().cloned())
        .collect();
    let cancelled_batches = ending
        .iter()
        .map(|job| {
            orch.fleet.cancel_job_requests(
                job,
                cairn_fleet::execution_lifetime::CancelCause::JobStopped,
            )
        })
        .sum();
    let (interrupt_error, closed_terminals, ended_processes, end_errors) = {
        let orch = orch.clone();
        let ending = ending.clone();
        tokio::task::spawn_blocking(move || {
            let stopped = crate::orchestrator::lifecycle::operator_stop_job(
                &orch,
                &ending[0],
                crate::orchestrator::lifecycle::StopOrigin::Cairn,
            )
            .err();
            let closed = ending
                .iter()
                .map(|job| crate::orchestrator::lifecycle::finalize_job_terminals(&orch, job))
                .sum::<usize>();
            let (ended, errors) =
                crate::orchestrator::lifecycle::end_processes_of_cancelled_jobs(&orch, &ending);
            (stopped, closed, ended, errors)
        })
        .await
        .map_err(|error| format!("task stop panicked: {error}"))?
    };
    for job in &ending {
        let change = crate::notify::job_db_change_for_id(&db, job, "update").await;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    crate::execution::jobs::wake_waiters_of_settled_job(
        orch,
        &request.task_job_id,
        latest_run.as_deref(),
    );

    let mut homes = Vec::with_capacity(sub_tasks.len());
    for job in &sub_tasks {
        homes.push(
            cairn_core_base::jobs::queries::home_uri_for_job(&db, job)
                .await
                .ok()
                .flatten()
                .unwrap_or_else(|| format!("job `{job}`")),
        );
    }
    Ok(TaskStopOutcome::Stopped(TaskStopReport {
        ran_for_secs: started_at.map(|started| (stopped_at - started).max(0)),
        live_runs,
        ended_processes,
        cancelled_batches,
        closed_terminals,
        sub_tasks: homes,
        interrupt_error,
        end_error: (!end_errors.is_empty()).then(|| end_errors.join("; ")),
    }))
}

pub async fn is_spawner_lineage(
    db: &LocalDb,
    actor_job_id: &str,
    actor_home: &str,
    task_job_id: &str,
) -> Result<bool, String> {
    let mut current = task_job_id.to_string();
    for _ in 0..64 {
        let parent = db
            .query_opt(
                "SELECT parent_job_id FROM jobs WHERE id = ?1",
                (current.clone(),),
                |row| row.opt_text(0),
            )
            .await
            .map_err(|error| format!("read the lineage of task job {task_job_id}: {error}"))?
            .ok_or_else(|| format!("job {current} in the lineage of {task_job_id} is missing"))?;
        let Some(parent) = parent else {
            return Ok(false);
        };
        if parent == actor_job_id {
            return Ok(true);
        }
        let home = cairn_core_base::jobs::queries::home_uri_for_job(db, &parent)
            .await
            .map_err(|error| format!("read the home of job {parent}: {error}"))?;
        if home.as_deref() == Some(actor_home) {
            return Ok(true);
        }
        current = parent;
    }
    Err(format!(
        "the lineage of task job {task_job_id} is deeper than any task tree"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn tree() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("task-stop-lineage.db").await;
        db.execute_script(
            r#"INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p1', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
               INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, created_at, updated_at)
               VALUES ('i1', 'p1', 7, 'Parent issue', '', 'active', 'active', 'none', 0, 1, 1);
               INSERT INTO jobs (id, project_id, issue_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('j-node', 'p1', 'i1', 'running', 'builder', 'builder', 1, 1),
                      ('j-other', 'p1', 'i1', 'running', 'planner', 'planner', 1, 1);
               INSERT INTO jobs (id, parent_job_id, project_id, issue_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('j-task', 'j-node', 'p1', 'i1', 'running', 'probe', 'probe', 2, 2),
                      ('j-sibling', 'j-node', 'p1', 'i1', 'running', 'other', 'other', 2, 2),
                      ('j-sub', 'j-task', 'p1', 'i1', 'running', 'deeper', 'deeper', 3, 3);"#,
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn only_the_spawner_lineage_may_stop_a_task() {
        let db = tree().await;
        let node = "cairn://p/cairn/7/1/builder";
        let task = "cairn://p/cairn/7/1/builder/task/probe";
        assert!(is_spawner_lineage(&db, "j-node", node, "j-task")
            .await
            .unwrap());
        assert!(is_spawner_lineage(&db, "j-task", task, "j-sub")
            .await
            .unwrap());
        assert!(is_spawner_lineage(&db, "j-node", node, "j-sub")
            .await
            .unwrap());
        let refused = [
            ("j-task", task, "j-task"),
            (
                "j-sibling",
                "cairn://p/cairn/7/1/builder/task/other",
                "j-task",
            ),
            ("j-other", "cairn://p/cairn/7/1/planner", "j-task"),
            (
                "j-sub",
                "cairn://p/cairn/7/1/builder/task/probe/task/deeper",
                "j-task",
            ),
        ];
        for (actor, home, target) in refused {
            assert!(
                !is_spawner_lineage(&db, actor, home, target).await.unwrap(),
                "{actor} must not stop {target}"
            );
        }
        assert!(
            is_spawner_lineage(&db, "j-node", node, "j-missing")
                .await
                .is_err(),
            "a lookup that finds nothing fails closed"
        );
    }
}
