#![allow(dead_code)]

use std::path::{Path, PathBuf};

use super::turns::{create_turn_conn, transition_job_to_running};
use super::*;
use crate::models::DelegatedOutputContract;

pub(crate) const WORKFLOW_AGENT_CONFIG_ID: &str = "workflow";

pub fn is_workflow_agent_config(agent_config_id: Option<&str>) -> bool {
    agent_config_id == Some(WORKFLOW_AGENT_CONFIG_ID)
}

pub async fn is_workflow_job(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let agent_config_id = db
        .query_opt_text(
            "SELECT agent_config_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| format!("failed to read agent config of job {job_id}: {error}"))?;
    Ok(is_workflow_agent_config(agent_config_id.as_deref()))
}

#[doc(hidden)]
pub struct CreateWorkflowRunInput {
    pub parent_job_id: Option<String>,
    pub project_id: Option<String>,
    pub issue_id: Option<String>,
    pub base_branch: Option<String>,
    pub execution_id: Option<String>,
    pub workflow_id: String,
    pub script_path: PathBuf,
    pub description: String,
    pub args_json: String,
    pub output_contract: DelegatedOutputContract,
    pub branch_policy: CallBranchPolicy,
    pub label: Option<String>,
    pub phase: Option<String>,
    pub parent_tool_use_id: Option<String>,
    pub task_index: Option<i32>,
}

#[doc(hidden)]
pub struct PreparedWorkflowRun {
    _recorded_view: Option<cairn_config::library::RecordedLibraryLease>,
    pub job_id: String,
    pub run_id: String,
    pub session_id: String,
    pub project_id: String,
    pub repository_path: PathBuf,
    pub anchor_branch: String,
    pub branch_mode: String,
    pub package_path: PathBuf,
    pub script_path: PathBuf,
    pub args_json: String,
    pub execution_id: Option<String>,
    pub turn_id: String,
    pub workflow_id: String,
    pub output_name: String,
}

#[doc(hidden)]
pub fn prepare_workflow_run(
    orch: &Orchestrator,
    input: CreateWorkflowRunInput,
) -> Result<PreparedWorkflowRun, String> {
    let (db, project_id, issue_id, thread_id, execution_id, anchor_branch, inherited_head) =
        match input.parent_job_id.clone() {
            Some(parent_job_id) => {
                let db = run_db({
                    let dbs = orch.db.clone();
                    let parent_job_id = parent_job_id.clone();
                    async move {
                        cairn_core_base::routing::owning_db_for_job(&dbs, &parent_job_id)
                            .await
                            .map_err(|e| e.to_string())
                    }
                })?;
                let parent_job = run_db(load_job(
                    db.clone(),
                    parent_job_id.clone(),
                    "Parent job not found",
                ))?;
                let execution_id = input
                    .execution_id
                    .clone()
                    .or_else(|| parent_job.execution_id.clone());
                (
                    db,
                    parent_job.project_id.clone(),
                    parent_job.issue_id.clone(),
                    parent_job.thread_id.clone(),
                    execution_id,
                    parent_job.branch.clone().or(parent_job.base_branch.clone()),
                    parent_job.base_commit.clone(),
                )
            }
            None => {
                let project_id = input
                    .project_id
                    .clone()
                    .ok_or("Standalone workflow requires a project_id")?;
                let execution_id = input
                    .execution_id
                    .clone()
                    .ok_or("Standalone workflow requires an execution_id")?;
                // WHY: Keep standalone team workflow rows with their owning execution and issue, not in the runner's private database.
                let db = run_db({
                    let dbs = orch.db.clone();
                    let project_id = project_id.clone();
                    async move {
                        cairn_core_base::projects::crud::owning_db(&dbs, &project_id)
                            .await
                            .map_err(|e| e.to_string())
                    }
                })?;
                (
                    db,
                    project_id,
                    input.issue_id.clone(),
                    None,
                    Some(execution_id),
                    input.base_branch.clone(),
                    None,
                )
            }
        };
    let project_path = run_db(load_project_path(orch.db.clone(), project_id.clone()))?
        .ok_or("Workflow project has no local repository path")?;
    let anchor_branch = anchor_branch.ok_or("Workflow execution anchor has no logical branch")?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_path);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    super::lifecycle::import_project_store_locked(
        orch,
        &db,
        &project_id,
        &jj,
        &store,
        &project_path,
        "workflow run preparation",
    )?;
    let base_commit = match inherited_head {
        Some(head) => head,
        None => cairn_core_base::jj::resolve_base_rev(&jj, &store, &anchor_branch, |revision| {
            orch.services
                .git
                .rev_parse(&project_path, vec![revision.to_string()])
                .ok()
                .filter(|sha| !sha.is_empty())
        }),
    };
    let node_path = run_db({
        let db = db.clone();
        let project_id = project_id.clone();
        async move { Ok(project_node_modules(db, project_id).await) }
    })?;

    let package_path = input.script_path.parent().unwrap_or_else(|| Path::new("."));
    let recorded_package = cairn_core_base::library_roots::recorded_package(
        &orch.config_dir,
        package_path,
        &input.script_path,
    )?;

    let recorded_view = if let Some(package) = &recorded_package {
        let lease = cairn_core_base::library_roots::acquire_recorded_view(&orch.config_dir)?;
        package.require_available(package_path, &input.script_path)?;
        Some(lease)
    } else {
        None
    };

    let job_id = ids::mint_child(&project_id);
    let run_id = ids::mint_child(&job_id);
    let session_id = ids::mint_session_id().into_string();
    let turn_id = ids::mint_child(&run_id);
    let now = chrono::Utc::now().timestamp() as i32;

    let branch = match input.branch_policy {
        CallBranchPolicy::Inherit => Some(anchor_branch.clone()),
        CallBranchPolicy::None => None,
    };

    let output_name = input.output_contract.artifact_name();
    let output_contract_json = serde_json::to_string(&input.output_contract)
        .map_err(|e| format!("Failed to serialize workflow output contract: {e}"))?;

    run_db(insert_child_job_session_run(
        db.clone(),
        ChildInsert {
            job_id: job_id.clone(),
            run_id: run_id.clone(),
            session_id: session_id.clone(),
            parent_job_id: input.parent_job_id.clone(),
            branch,
            agent_config_id: WORKFLOW_AGENT_CONFIG_ID.to_string(),
            project_id: project_id.clone(),
            issue_id: issue_id.clone(),
            execution_id: execution_id.clone(),
            description: input.description.clone(),
            model: None,
            selection: None,
            base_commit: Some(base_commit),
            output_contract: Some(output_contract_json),
            label: input.label.clone(),
            phase: input.phase.clone(),
            parent_tool_use_id: input.parent_tool_use_id.clone(),
            task_index: input.task_index,
            now,
        },
    ))?;

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::job_db_change_ids(
            "insert",
            &job_id,
            issue_id.as_deref(),
            thread_id.as_deref(),
            execution_id.as_deref(),
            input.parent_job_id.as_deref(),
            None,
            &project_id,
        ),
    );
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::run_db_change_ids(
            "insert",
            &run_id,
            Some(&job_id),
            issue_id.as_deref(),
            Some(&project_id),
        ),
    );

    let seed = format!(
        "Workflow `{}` invoked.\n\nArgs:\n{}",
        input.workflow_id, input.args_json
    );
    store_launch_event(orch, &run_id, &session_id, &seed, now)?;

    super::turns::create_initial_turn(orch, &turn_id, &session_id, &job_id)?;

    let workflow_run_row = WorkflowRunRow {
        run_id: run_id.clone(),
        job_id: job_id.clone(),
        session_id: Some(session_id.clone()),
        workflow_id: input.workflow_id.clone(),
        project_id: project_id.clone(),
        execution_id: execution_id.clone(),
        anchor_branch: Some(anchor_branch.clone()),
        branch_mode: match input.branch_policy {
            CallBranchPolicy::None => "none".to_string(),
            CallBranchPolicy::Inherit => "inherit".to_string(),
        },
        package_path: package_path.to_string_lossy().into_owned(),
        script_path: input.script_path.to_string_lossy().into_owned(),
        args_json: input.args_json.clone(),
        output_name: output_name.clone(),
        node_path: node_path.clone(),
    };
    if let Err(e) = run_db({
        let db = orch.db.local.clone();
        async move { persist_workflow_run_row(&db, &workflow_run_row).await }
    }) {
        if let Some(package) = recorded_package {
            let error = format!(
                "Cannot start workflow from {} without durable restart paths: {e}",
                package.root.display()
            );
            crate::orchestrator::lifecycle::fail_run(orch, &run_id, &error);
            return Err(error);
        }
        log::warn!("Failed to record workflow_run spawn params for {run_id}: {e}");
    }

    Ok(PreparedWorkflowRun {
        _recorded_view: recorded_view,
        job_id,
        run_id,
        session_id,
        project_id,
        repository_path: project_path,
        anchor_branch,
        branch_mode: match input.branch_policy {
            CallBranchPolicy::None => "none".to_string(),
            CallBranchPolicy::Inherit => "inherit".to_string(),
        },
        package_path: input
            .script_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf(),
        script_path: input.script_path,
        args_json: input.args_json,
        execution_id,
        turn_id,
        workflow_id: input.workflow_id,
        output_name,
    })
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct WorkflowRunRow {
    pub run_id: String,
    pub job_id: String,
    pub session_id: Option<String>,
    pub workflow_id: String,
    pub project_id: String,
    pub execution_id: Option<String>,
    pub anchor_branch: Option<String>,
    pub branch_mode: String,
    pub package_path: String,
    pub script_path: String,
    pub args_json: String,
    pub output_name: String,
    pub node_path: Option<String>,
}

#[doc(hidden)]
pub async fn persist_workflow_run_row(db: &LocalDb, row: &WorkflowRunRow) -> Result<(), String> {
    let row = row.clone();
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let row = row.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT OR REPLACE INTO workflow_run \
                 (run_id, job_id, session_id, workflow_id, project_id, execution_id, \
                  anchor_branch, branch_mode, package_path, script_path, args_json, \
                  output_name, node_path, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    row.run_id.as_str(),
                    row.job_id.as_str(),
                    row.session_id.as_deref(),
                    row.workflow_id.as_str(),
                    row.project_id.as_str(),
                    row.execution_id.as_deref(),
                    row.anchor_branch.as_deref(),
                    row.branch_mode.as_str(),
                    row.package_path.as_str(),
                    row.script_path.as_str(),
                    row.args_json.as_str(),
                    row.output_name.as_str(),
                    row.node_path.as_deref(),
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn load_all_workflow_run_rows(db: &LocalDb) -> Result<Vec<WorkflowRunRow>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT run_id, job_id, session_id, workflow_id, project_id, execution_id, \
                     anchor_branch, branch_mode, package_path, script_path, args_json, \
                     output_name, node_path \
                     FROM workflow_run",
                    (),
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(WorkflowRunRow {
                    run_id: row.text(0)?,
                    job_id: row.text(1)?,
                    session_id: row.opt_text(2)?,
                    workflow_id: row.text(3)?,
                    project_id: row.opt_text(4)?.unwrap_or_default(),
                    execution_id: row.opt_text(5)?,
                    anchor_branch: row.opt_text(6)?,
                    branch_mode: row.text(7)?,
                    package_path: row.opt_text(8)?.unwrap_or_default(),
                    script_path: row.text(9)?,
                    args_json: row.text(10)?,
                    output_name: row.text(11)?,
                    node_path: row.opt_text(12)?,
                });
            }
            Ok(out)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn delete_workflow_run_row(db: &LocalDb, run_id: &str) -> Result<(), String> {
    let run_id = run_id.to_string();
    db.write(move |conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM workflow_run WHERE run_id = ?1",
                params![run_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) async fn mark_workflow_unfenced(
    db: &LocalDb,
    run_id: &str,
    executor_id: Option<&str>,
) -> Result<(), String> {
    db.execute(
        "UPDATE workflow_run SET unfenced_executor_id = ?2 WHERE run_id = ?1",
        (run_id, executor_id),
    )
    .await
    .map(drop)
    .map_err(|error| format!("failed to record where workflow run {run_id} starts: {error}"))
}

async fn project_node_modules(db: Arc<LocalDb>, project_id: String) -> Option<String> {
    let repo_path: String = db
        .read(|conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT repo_path FROM projects WHERE id = ?1 LIMIT 1",
                        (project_id.as_str(),),
                    )
                    .await?;
                Ok(rows.next().await?.and_then(|row| row.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()?;
    let node_modules = Path::new(&repo_path).join("node_modules");
    node_modules
        .is_dir()
        .then(|| node_modules.to_string_lossy().into_owned())
}

#[doc(hidden)]
pub async fn redispatch_crashed_workflows(orch: &Orchestrator) {
    let rows = match load_all_workflow_run_rows(&orch.db.local).await {
        Ok(rows) => rows,
        Err(e) => {
            log::warn!("workflow re-dispatch: failed to load spawn records: {e}");
            return;
        }
    };
    if rows.is_empty() {
        return;
    }
    let mut redispatched = 0usize;
    for row in rows {
        match redispatch_one_workflow(orch, &row).await {
            Ok(true) => redispatched += 1,
            Ok(false) => {}
            Err(e) => log::warn!("workflow re-dispatch for run {} failed: {e}", row.run_id),
        }
    }
    if redispatched > 0 {
        log::info!("Re-dispatching {redispatched} crashed workflow run(s) on startup");
    }
}

async fn redispatch_one_workflow(
    orch: &Orchestrator,
    row: &WorkflowRunRow,
) -> Result<bool, String> {
    let owning = cairn_core_base::routing::owning_db_for_run(&orch.db, &row.run_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());

    let Some(status) = current_run_status(&owning, &row.run_id).await? else {
        let _ = delete_workflow_run_row(&orch.db.local, &row.run_id).await;
        return Ok(false);
    };
    if matches!(
        status.as_str(),
        "exited" | "failed" | "complete" | "completed"
    ) {
        let exit_reason = current_run_exit_reason(&owning, &row.run_id).await?;
        let restartable = status == "failed" || exit_reason.as_deref() == Some("user_stop");
        if !restartable {
            let _ = delete_workflow_run_row(&orch.db.local, &row.run_id).await;
        }
        return Ok(false);
    }

    if !workflow_owner(&owning, &row.job_id)
        .await?
        .is_some_and(|owner| owner.is_live())
    {
        return Ok(false);
    }
    if latest_turn_failed(&owning, &row.job_id).await? {
        finish_recording_failure(orch, &row.job_id).await;
        return Ok(false);
    }
    let Some(session_id) = row.session_id.clone() else {
        return Ok(false);
    };

    let prepared = match prepare_respawn(orch, row).await {
        Ok(None) => return Ok(false),
        Ok(Some(prepared)) => Ok(prepared),
        Err(error) => Err(error),
    };
    let mut attempt = begin_attempt(orch, &owning, row, session_id).await?;
    let prepared = match prepared {
        Ok(prepared) => prepared,
        // WHY: Left unrecorded, the same refusal would repeat at every start.
        Err(error) => {
            settle_unstarted_attempt(orch, &owning, attempt, &error, true).await;
            return Err(error);
        }
    };
    // WHY: The start can wait minutes for a machine to reattach, and callbacks are refused until
    // startup recovery finishes.
    let detached = orch.clone();
    let row = row.clone();
    orch.spawn_detached(async move {
        use crate::backends::workflow::{
            start_workflow_process, StartRefusal, MACHINE_RETURN_PACE,
        };
        let mut announced = false;
        loop {
            let params = prepared.spawn_params(&row, &attempt);
            match start_workflow_process(&detached, params, true, &mut attempt.claim).await {
                Ok(()) => return,
                Err(StartRefusal::Failed(error)) => {
                    log::warn!(
                        "workflow re-dispatch for run {} failed: {error}",
                        row.run_id
                    );
                    settle_unstarted_attempt(&detached, &owning, attempt, &error, true).await;
                    return;
                }
                // WHY: A failed read says nothing about the workflow, so it must not end the job.
                Err(StartRefusal::Unreadable(error)) => {
                    if detached.fleet.runner_stopping_since().is_some() {
                        return;
                    }
                    if !std::mem::replace(&mut announced, true) {
                        log::warn!(
                            "workflow run {} waits to start until its state can be read: {error}",
                            row.run_id
                        );
                    }
                    tokio::time::sleep(MACHINE_RETURN_PACE).await;
                }
            }
        }
    });
    Ok(true)
}

// WHY: A failure is written to the turn, then the run, then the job. When Cairn stops in between, the
// execution sweep does not reach a workflow's job, and the delegated-child repair reaches it only
// while a parent still waits.
async fn finish_recording_failure(orch: &Orchestrator, job_id: &str) {
    let (orch, job) = (orch.clone(), job_id.to_string());
    let finished = tokio::task::spawn_blocking(move || {
        match crate::execution::advancement::reduce_delegated_child_job(&orch, &job)? {
            Some(_) => crate::execution::delegation::resume_suspended_parent_after_task_completion(
                &orch, &job,
            ),
            None => Ok(()),
        }
    })
    .await
    .unwrap_or_else(|error| Err(error.to_string()));
    if let Err(error) = finished {
        log::warn!("could not finish recording the failure of workflow job {job_id}: {error}");
    }
}

struct WorkflowOwner {
    job: crate::models::JobStatus,
    issue_resolved: bool,
}

impl WorkflowOwner {
    fn is_live(&self) -> bool {
        !self.job.is_terminal() && !self.issue_resolved
    }
}

async fn workflow_owner(db: &LocalDb, job_id: &str) -> Result<Option<WorkflowOwner>, String> {
    use cairn_attention::runtime::RecipientHost as _;
    let job_id = job_id.to_string();
    let read = db
        .read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let status = row.text(0)?;
                drop(rows);
                let resolved = crate::attention_host::CoreRecipients
                    .job_issue_is_resolved(conn, &job_id)
                    .await?;
                Ok(Some((status, resolved)))
            })
        })
        .await
        .map_err(|error| format!("could not read who owns workflow job {job_id}: {error}"))?;
    read.map(|(status, issue_resolved)| {
        Ok(WorkflowOwner {
            job: status
                .parse()
                .map_err(|error| format!("workflow job {job_id}: {error}"))?,
            issue_resolved,
        })
    })
    .transpose()
}

pub(crate) async fn start_ended_by(
    db: &LocalDb,
    run_id: &str,
    needs_live_owner: bool,
) -> Result<Option<String>, String> {
    let status = current_run_status(db, run_id).await?;
    if status.as_deref() != Some("starting") {
        return Ok(Some(format!(
            "its run ended before its process started ({})",
            status.as_deref().unwrap_or("missing")
        )));
    }
    if !needs_live_owner {
        return Ok(None);
    }
    let job_id = db
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (run_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    let owner = match job_id {
        Some(job_id) => workflow_owner(db, &job_id).await?,
        None => None,
    };
    Ok((!owner.is_some_and(|owner| owner.is_live()))
        .then(|| "its job or issue ended before its process started".to_string()))
}

// WHY: A crashed run covers both a workflow the host cut off and one that failed on its own. Only
// the turn tells them apart, and a failed one has already been reported to its caller.
async fn latest_turn_failed(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    db.query_opt_text(
        "SELECT state FROM turns WHERE job_id = ?1 ORDER BY sequence DESC LIMIT 1",
        (job_id.to_string(),),
    )
    .await
    .map(|state| state.as_deref() == Some("failed"))
    .map_err(|error| error.to_string())
}

struct PreparedRespawn {
    _recorded_lease: Option<cairn_config::library::RecordedLibraryLease>,
    _view: Option<RedispatchView>,
    repository_path: PathBuf,
    anchor_branch: String,
    package_path: PathBuf,
    script_path: PathBuf,
}

impl PreparedRespawn {
    fn spawn_params(
        &self,
        row: &WorkflowRunRow,
        attempt: &Attempt,
    ) -> crate::backends::workflow::WorkflowSpawnParams {
        crate::backends::workflow::WorkflowSpawnParams {
            run_id: row.run_id.clone(),
            workflow_id: row.workflow_id.clone(),
            project_id: row.project_id.clone(),
            repository_path: self.repository_path.clone(),
            anchor_branch: self.anchor_branch.clone(),
            branch_mode: row.branch_mode.clone(),
            package_path: self.package_path.clone(),
            script_path: self.script_path.clone(),
            args_json: row.args_json.clone(),
            turn_id: attempt.turn_id.clone(),
            session_id: Some(attempt.session_id.clone()),
            output_name: row.output_name.clone(),
            replace_existing: true,
        }
    }
}

async fn prepare_respawn(
    orch: &Orchestrator,
    row: &WorkflowRunRow,
) -> Result<Option<PreparedRespawn>, String> {
    if row.workflow_id == cairn_fleet::models::records::RETIRED_WORKFLOW {
        return Err(format!(
            "workflow run {} is a retired profile generation and is not restarted; start a new generation from Settings > Inference",
            row.run_id
        ));
    }
    let (package, script) = (Path::new(&row.package_path), Path::new(&row.script_path));
    let _recorded_lease = if let Some(recorded) =
        cairn_core_base::library_roots::recorded_package(&orch.config_dir, package, script)?
    {
        let lease = cairn_core_base::library_roots::acquire_recorded_view(&orch.config_dir)?;
        if !load_workflow_run_row_by_job(&orch.db.local, &row.job_id)
            .await?
            .is_some_and(|durable| {
                durable.run_id == row.run_id
                    && durable.package_path == row.package_path
                    && durable.script_path == row.script_path
            })
        {
            return Ok(None);
        }
        recorded.require_available(package, script)?;
        Some(lease)
    } else {
        None
    };

    let (repository_path, _) =
        cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&orch.db, &row.project_id)
            .await
            .map_err(|error| error.to_string())?;
    let (home, package, script) = (
        orch.config_dir.clone(),
        PathBuf::from(&row.package_path),
        PathBuf::from(&row.script_path),
    );
    let (_view, package_path, script_path) =
        tokio::task::spawn_blocking(move || redispatch_package(&home, &package, &script))
            .await
            .map_err(|error| format!("workflow package view task failed: {error}"))??;
    Ok(Some(PreparedRespawn {
        _recorded_lease,
        _view,
        repository_path: PathBuf::from(
            repository_path.ok_or("Workflow project has no local repository path")?,
        ),
        anchor_branch: row
            .anchor_branch
            .clone()
            .ok_or("Workflow execution anchor has no logical branch")?,
        package_path,
        script_path,
    }))
}

// WHY: The claim lasts as long as the attempt. Without it the stale-run reaper can end the run while
// the start waits to try again or settlement waits to see whether Cairn is stopping.
struct Attempt {
    run_id: String,
    session_id: String,
    turn_id: String,
    claim: Option<crate::orchestrator::JobLaunchClaim>,
}

async fn begin_attempt(
    orch: &Orchestrator,
    owning: &LocalDb,
    row: &WorkflowRunRow,
    session_id: String,
) -> Result<Attempt, String> {
    let attempt = Attempt {
        run_id: row.run_id.clone(),
        turn_id: ids::mint_child(&row.run_id),
        session_id,
        claim: Some(crate::backends::workflow::claim_launch(
            orch,
            &row.job_id,
            &row.run_id,
        )),
    };
    reset_run_for_redispatch(
        owning,
        &attempt.run_id,
        &row.job_id,
        &attempt.session_id,
        &attempt.turn_id,
    )
    .await?;
    Ok(attempt)
}

// WHY: The turn has no run until the process starts, so failing the run alone would leave it pending.
async fn settle_unstarted_attempt(
    orch: &Orchestrator,
    owning: &LocalDb,
    attempt: Attempt,
    error: &str,
    next_start_reruns: bool,
) {
    use crate::orchestrator::lifecycle;
    let run_id = attempt.run_id.clone();
    if next_start_reruns {
        let stopping = orch.clone();
        let stopping =
            tokio::task::spawn_blocking(move || lifecycle::runner_is_stopping(&stopping, true))
                .await
                .unwrap_or(false);
        if stopping {
            log::info!("workflow run {run_id} did not start before Cairn stopped; the next start re-runs it");
            return;
        }
    }
    let active = current_run_status(owning, &run_id)
        .await
        .map(|status| matches!(status.as_deref(), Some("starting" | "live")))
        .unwrap_or(true);
    let orch = orch.clone();
    let Attempt {
        run_id: settled_run,
        session_id,
        turn_id,
        claim,
    } = attempt;
    let reason = format!("Workflow failed to start: {error}");
    // WHY: A claimed job reads as running, so failing it under the claim would not end it.
    drop(claim);
    let settled = tokio::task::spawn_blocking(move || {
        let outcome = if active {
            crate::backends::workflow::record_workflow_failure(
                &orch,
                &run_id,
                Some(&session_id),
                &reason,
                None,
            );
            crate::models::TurnState::Failed
        } else {
            // WHY: A stop requested before the process existed has nothing left to claim it, and
            // would make a later restart's failure read as that stop.
            orch.process_state.take_workflow_stop_requested(&run_id);
            crate::models::TurnState::Cancelled
        };
        match lifecycle::common::settle_turn_outcome(
            &orch,
            &turn_id,
            outcome,
            None,
            lifecycle::FailureOwner::Operator,
        ) {
            Ok(change) => {
                let _ = orch.services.emitter.emit("db-change", change);
            }
            Err(error) => log::debug!("unstarted workflow turn {turn_id}: {error}"),
        }
        if active {
            lifecycle::fail_run(&orch, &run_id, "workflow spawn failed");
        }
    })
    .await;
    if let Err(error) = settled {
        log::error!("Settling workflow run {settled_run} that did not start failed: {error}");
    }
}

#[doc(hidden)]
pub enum RedispatchView {
    Workspace {
        _snapshot: cairn_core_base::project_config_store::WorkspaceSnapshot,
    },
    Recorded {
        _lease: cairn_config::library::RecordedLibraryLease,
    },
}

#[doc(hidden)]
pub fn redispatch_package(
    home: &Path,
    package: &Path,
    script: &Path,
) -> Result<(Option<RedispatchView>, PathBuf, PathBuf), String> {
    if let Some(recorded) = cairn_core_base::library_roots::recorded_package(home, package, script)?
    {
        let lease = cairn_core_base::library_roots::acquire_recorded_view(home)?;
        recorded.require_available(package, script)?;
        return Ok((
            Some(RedispatchView::Recorded { _lease: lease }),
            package.to_path_buf(),
            script.to_path_buf(),
        ));
    }
    let Some(view) = cairn_core_base::project_config_store::ProjectConfigStore::reacquire_view_of(
        home, package,
    )?
    else {
        return Ok((None, package.to_path_buf(), script.to_path_buf()));
    };
    let root = view.definitions_root().to_path_buf();
    let relative = |path: &Path| {
        path.strip_prefix(&root)
            .map(Path::to_path_buf)
            .map_err(|_| {
                format!(
                    "workflow path {} is outside its recorded config view {}",
                    path.display(),
                    root.display()
                )
            })
    };
    let (package_rel, script_rel) = (relative(package)?, relative(script)?);
    let entry = script_rel.to_string_lossy().replace('\\', "/");
    if view.file(&entry)?.is_none() {
        return Err(format!(
            "workflow entry {entry} is not in project config commit {}; it cannot be restarted",
            view.sha()
        ));
    }
    Ok((
        Some(RedispatchView::Workspace { _snapshot: view }),
        root.join(package_rel),
        root.join(script_rel),
    ))
}

pub async fn restart_workflow(orch: &Orchestrator, workflow_job_id: &str) -> Result<(), String> {
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, workflow_job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let Some(row) = load_workflow_run_row_by_job(&orch.db.local, workflow_job_id).await? else {
        return Err(format!(
            "No restartable workflow record for job {workflow_job_id} (already completed?)"
        ));
    };
    match current_run_status(&owning, &row.run_id).await? {
        Some(status)
            if matches!(
                status.as_str(),
                "exited" | "failed" | "crashed" | "complete" | "completed"
            ) => {}
        Some(other) => {
            return Err(format!(
                "Workflow run {} is {other}, not stopped/failed; refusing restart",
                row.run_id
            ));
        }
        None => return Err(format!("Workflow run {} not found", row.run_id)),
    }
    let owner = workflow_owner(&owning, &row.job_id).await?;
    let Some(session_id) = row.session_id.clone() else {
        return Ok(());
    };
    let Some(prepared) = prepare_respawn(orch, &row).await? else {
        return Ok(());
    };
    let mut attempt = begin_attempt(orch, &owning, &row, session_id).await?;
    // WHY: Startup re-runs only a live job, so a restarted one left `failed` would be dropped if
    // Cairn stopped during it.
    let reopens = owner.is_some_and(|owner| {
        !owner.issue_resolved && owner.job != crate::models::JobStatus::Cancelled
    });
    let reopened = if reopens {
        transition_job_to_running(orch, &row.job_id)
    } else {
        Ok(())
    };
    let started = match reopened {
        Ok(()) => crate::backends::workflow::start_workflow_process(
            orch,
            prepared.spawn_params(&row, &attempt),
            false,
            &mut attempt.claim,
        )
        .await
        .map_err(crate::backends::workflow::StartRefusal::into_error),
        Err(error) => Err(error),
    };
    if let Err(error) = &started {
        settle_unstarted_attempt(orch, &owning, attempt, error, reopens).await;
    }
    started
}

pub(crate) async fn load_workflow_run_row_by_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<WorkflowRunRow>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT run_id, job_id, session_id, workflow_id, project_id, execution_id, \
                     anchor_branch, branch_mode, package_path, script_path, args_json, \
                     output_name, node_path \
                     FROM workflow_run WHERE job_id = ?1 LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(WorkflowRunRow {
                    run_id: row.text(0)?,
                    job_id: row.text(1)?,
                    session_id: row.opt_text(2)?,
                    workflow_id: row.text(3)?,
                    project_id: row.opt_text(4)?.unwrap_or_default(),
                    execution_id: row.opt_text(5)?,
                    anchor_branch: row.opt_text(6)?,
                    branch_mode: row.text(7)?,
                    package_path: row.opt_text(8)?.unwrap_or_default(),
                    script_path: row.text(9)?,
                    args_json: row.text(10)?,
                    output_name: row.text(11)?,
                    node_path: row.opt_text(12)?,
                })),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn workflow_run_record_exists(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM workflow_run WHERE job_id = ?1 LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn current_run_exit_reason(db: &LocalDb, run_id: &str) -> Result<Option<String>, String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT exit_reason FROM runs WHERE id = ?1 LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(row.opt_text(0)?),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn current_run_status(db: &LocalDb, run_id: &str) -> Result<Option<String>, String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM runs WHERE id = ?1 LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            Ok(rows.next().await?.and_then(|row| row.text(0).ok()))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn reset_run_for_redispatch(
    db: &LocalDb,
    run_id: &str,
    job_id: &str,
    session_id: &str,
    turn_id: &str,
) -> Result<(), String> {
    let run_id = run_id.to_string();
    let job_id = job_id.to_string();
    let session_id = session_id.to_string();
    let turn_id = turn_id.to_string();
    db.write(move |conn| {
        let run_id = run_id.clone();
        let job_id = job_id.clone();
        let session_id = session_id.clone();
        let turn_id = turn_id.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp() as i32;
            conn.execute(
                "UPDATE turns SET state = 'interrupted', ended_at = ?1, updated_at = ?1 \
                 WHERE job_id = ?2 AND state = 'running'",
                params![now, job_id.as_str()],
            )
            .await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            let mut rows = conn
                .query(
                    "UPDATE turns SET state = 'failed', ended_at = ?1, updated_at = ?1 \
                     WHERE job_id = ?2 AND state = 'pending' RETURNING id",
                    params![now, job_id.as_str()],
                )
                .await?;
            let mut failed = Vec::new();
            while let Some(row) = rows.next().await? {
                failed.push(row.text(0)?);
            }
            drop(rows);
            for turn_id in &failed {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator)
                    .await?;
            }
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            // WHY: The stale-run reaper measures its grace interval from started_at.
            conn.execute(
                "UPDATE runs SET status = 'starting', exit_reason = NULL, exited_at = NULL, error_message = NULL, \
                 started_at = ?1, updated_at = ?1 WHERE id = ?2",
                params![now, run_id.as_str()],
            )
            .await?;
            let _ =
                cairn_db::stored_status::jobs::set_no_turn_running(conn, &job_id, i64::from(now))
                    .await?;
            create_turn_conn(
                conn,
                &turn_id,
                &session_id,
                &job_id,
                None,
                crate::models::TurnStartReason::Initial,
            )
            .await
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) async fn start_workflow_run(
    orch: &Orchestrator,
    prepared: &PreparedWorkflowRun,
) -> Result<(), String> {
    crate::backends::workflow::spawn_workflow_process(
        orch,
        crate::backends::workflow::WorkflowSpawnParams {
            run_id: prepared.run_id.clone(),
            workflow_id: prepared.workflow_id.clone(),
            project_id: prepared.project_id.clone(),
            repository_path: prepared.repository_path.clone(),
            anchor_branch: prepared.anchor_branch.clone(),
            branch_mode: prepared.branch_mode.clone(),
            package_path: prepared.package_path.clone(),
            script_path: prepared.script_path.clone(),
            args_json: prepared.args_json.clone(),
            turn_id: prepared.turn_id.clone(),
            session_id: Some(prepared.session_id.clone()),
            output_name: prepared.output_name.clone(),
            replace_existing: false,
        },
    )
    .await
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchedWorkflow {
    pub project_key: String,
    pub issue_id: String,
    pub issue_number: i32,
    pub exec_seq: i32,
    pub node_segment: String,
    pub job_id: String,
    pub run_id: String,
}

// WHY: Workflow-relative Cairn addresses need an issue number even for a caller-less launch.
pub async fn launch_standalone_workflow(
    orch: &Orchestrator,
    project_id: &str,
    workflow_id: &str,
    args_json: serde_json::Value,
    title: Option<String>,
) -> Result<LaunchedWorkflow, String> {
    let owning = cairn_core_base::projects::crud::owning_db(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let (project_key, stored_default_branch) = {
        let project_id = project_id.to_string();
        owning
            .read(move |conn| {
                let project_id = project_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT key, default_branch FROM projects WHERE id = ?1 LIMIT 1",
                            (project_id.as_str(),),
                        )
                        .await?;
                    match rows.next().await? {
                        Some(row) => Ok((row.text(0)?, row.opt_text(1)?)),
                        None => Err(cairn_core_base::storage::DbError::Row(format!(
                            "Project not found: {project_id}"
                        ))),
                    }
                })
            })
            .await
            .map_err(|e| e.to_string())?
    };
    let base_branch = stored_default_branch.unwrap_or_else(|| "main".to_string());

    let workflow = cairn_config::workflows::get_workflow(
        &orch.library_roots_async(Some(project_id)).await?,
        workflow_id,
    )?
    .ok_or_else(|| format!("Workflow not found: {workflow_id}"))?;
    if !args_json.is_object() {
        return Err("Workflow args must be a JSON object.".to_string());
    }
    if let Some(schema) = workflow.args_schema.as_ref() {
        crate::artifacts::writes::validate_against_schema(schema, &args_json)
            .map_err(|e| format!("Workflow `{workflow_id}` args validation failed.\n\n{e}"))?;
    }
    let args_str = args_json.to_string();
    let contract =
        crate::execution::delegation::resolve_delegated_output_contract(workflow.output.as_ref())?;

    let display_name = if workflow.name.trim().is_empty() {
        workflow_id
    } else {
        workflow.name.as_str()
    };
    let issue = crate::issues::crud::create(
        &owning,
        &*orch.services.clock,
        crate::models::CreateIssue {
            project_id: project_id.to_string(),
            title: title.unwrap_or_else(|| format!("Workflow: {display_name}")),
            description: Some(format!("Standalone run of the `{workflow_id}` workflow.")),
            backend_override: None,
            label_ids: None,
        },
        cairn_core_base::issues::authorship::installation_machine_authorship(
            orch.anon_device_manager.device_id(),
            orch.services.clock.now(),
        )
        .map_err(|error| error.to_string())?,
    )
    .await
    .map_err(|e| e.to_string())?;
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::issue_db_change(&issue, "insert"),
    );

    let now = chrono::Utc::now().timestamp() as i32;
    let execution_id = ids::mint_child(project_id);
    let snapshot = crate::models::ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        branch_target: Default::default(),
        continuity: Default::default(),
        recipe: crate::models::RecipeSnapshot {
            id: format!("workflow-{workflow_id}"),
            name: format!("Workflow: {display_name}"),
            description: Some("Standalone workflow run".to_string()),
            trigger: crate::models::RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        },
        agents: std::collections::HashMap::new(),
        skills: std::collections::HashMap::new(),
        trigger_context: crate::models::TriggerContext {
            issue_id: Some(issue.id.clone()),
            project_id: project_id.to_string(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: Some("workflow".to_string()),
        },
        inline_delegated_packets: vec![],
        created_at: now as i64,
    };
    crate::execution::recipe::insert_execution(
        owning.clone(),
        crate::execution::recipe::NewExecution {
            id: execution_id.clone(),
            recipe_id: snapshot.recipe.id.clone(),
            issue_id: Some(issue.id.clone()),
            project_id: Some(project_id.to_owned()),
            status: "running".into(),
            started_at: now,
            completed_at: None,
            snapshot: Some(snapshot.to_json()?),
            seq: Some(1),
            initiator: None,
            triggered_by: "manual".into(),
            runner_device_id: orch.anon_device_manager.device_id(),
            lifecycle: crate::models::ExecutionLifecycle::Canonical,
        },
    )
    .await?;
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::execution_db_change_ids(
            "insert",
            &execution_id,
            Some(&issue.id),
            project_id,
        ),
    );

    let branch_policy = match workflow.branch {
        cairn_config::workflows::WorkflowBranchMode::None => super::CallBranchPolicy::None,
        cairn_config::workflows::WorkflowBranchMode::Inherit => super::CallBranchPolicy::Inherit,
    };
    let prepared = prepare_workflow_run(
        orch,
        CreateWorkflowRunInput {
            parent_job_id: None,
            project_id: Some(project_id.to_string()),
            issue_id: Some(issue.id.clone()),
            base_branch: Some(base_branch),
            execution_id: Some(execution_id.clone()),
            workflow_id: workflow_id.to_string(),
            script_path: workflow.script_path.clone(),
            description: format!("Workflow: {workflow_id}"),
            args_json: args_str,
            output_contract: contract,
            branch_policy,
            label: None,
            phase: None,
            parent_tool_use_id: None,
            task_index: None,
        },
    )?;

    if let Err(e) = start_workflow_run(orch, &prepared).await {
        // WHY: Remove the durable launch record on spawn failure so startup cannot redispatch a permanently starting workflow.
        let _ = delete_workflow_run_row(&orch.db.local, &prepared.run_id).await;
        let attempt = Attempt {
            run_id: prepared.run_id.clone(),
            session_id: prepared.session_id.clone(),
            turn_id: prepared.turn_id.clone(),
            claim: None,
        };
        settle_unstarted_attempt(orch, &owning, attempt, &e, false).await;
        return Err(e);
    }

    let node_segment = {
        let job_id = prepared.job_id.clone();
        owning
            .read(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT uri_segment FROM jobs WHERE id = ?1 LIMIT 1",
                            (job_id.as_str(),),
                        )
                        .await?;
                    Ok(rows.next().await?.and_then(|row| row.text(0).ok()))
                })
            })
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_default()
    };

    Ok(LaunchedWorkflow {
        project_key,
        issue_id: issue.id.clone(),
        issue_number: issue.number,
        exec_seq: 1,
        node_segment,
        job_id: prepared.job_id,
        run_id: prepared.run_id,
    })
}
