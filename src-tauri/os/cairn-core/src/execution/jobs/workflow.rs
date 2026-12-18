#![allow(dead_code)]

use std::path::{Path, PathBuf};

use super::turns::create_initial_turn_db;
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

pub(crate) struct CreateWorkflowRunInput {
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

pub(crate) struct PreparedWorkflowRun {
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

pub(crate) fn prepare_workflow_run(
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
        package_path: input
            .script_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_string_lossy()
            .into_owned(),
        script_path: input.script_path.to_string_lossy().into_owned(),
        args_json: input.args_json.clone(),
        output_name: output_name.clone(),
        node_path: node_path.clone(),
    };
    if let Err(e) = run_db({
        let db = orch.db.local.clone();
        async move { persist_workflow_run_row(&db, &workflow_run_row).await }
    }) {
        log::warn!("Failed to record workflow_run spawn params for {run_id}: {e}");
    }

    Ok(PreparedWorkflowRun {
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
pub(crate) struct WorkflowRunRow {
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

pub(crate) async fn persist_workflow_run_row(
    db: &LocalDb,
    row: &WorkflowRunRow,
) -> Result<(), String> {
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

pub(crate) async fn load_all_workflow_run_rows(
    db: &LocalDb,
) -> Result<Vec<WorkflowRunRow>, String> {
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

pub(crate) async fn delete_workflow_run_row(db: &LocalDb, run_id: &str) -> Result<(), String> {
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

pub(crate) async fn redispatch_crashed_workflows(orch: &Orchestrator) {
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
        log::info!("Re-dispatched {redispatched} crashed workflow run(s) on startup");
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

    respawn_workflow_run(orch, owning, row).await
}

async fn respawn_workflow_run(
    orch: &Orchestrator,
    owning: Arc<LocalDb>,
    row: &WorkflowRunRow,
) -> Result<bool, String> {
    if row.workflow_id == crate::orchestrator::inference_generate::RETIRED_WORKFLOW {
        return Err(format!(
            "workflow run {} is a retired profile generation and is not restarted; start a new generation from Settings > Inference",
            row.run_id
        ));
    }
    let Some(session_id) = row.session_id.clone() else {
        return Ok(false);
    };

    reset_run_for_redispatch(&owning, &row.run_id, &row.job_id).await?;

    let turn_id = ids::mint_child(&row.run_id);
    create_initial_turn_db(
        owning.clone(),
        turn_id.clone(),
        session_id.clone(),
        row.job_id.clone(),
    )
    .await?;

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
    crate::backends::workflow::spawn_workflow_process(
        orch,
        crate::backends::workflow::WorkflowSpawnParams {
            run_id: row.run_id.clone(),
            workflow_id: row.workflow_id.clone(),
            project_id: row.project_id.clone(),
            repository_path: PathBuf::from(
                repository_path.ok_or("Workflow project has no local repository path")?,
            ),
            anchor_branch: row
                .anchor_branch
                .clone()
                .ok_or("Workflow execution anchor has no logical branch")?,
            branch_mode: row.branch_mode.clone(),
            package_path,
            script_path,
            args_json: row.args_json.clone(),
            turn_id,
            session_id: Some(session_id),
            output_name: row.output_name.clone(),
            replace_existing: true,
        },
    )
    .await?;
    Ok(true)
}

fn redispatch_package(
    home: &Path,
    package: &Path,
    script: &Path,
) -> Result<
    (
        Option<cairn_core_base::project_config_store::WorkspaceSnapshot>,
        PathBuf,
        PathBuf,
    ),
    String,
> {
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
    Ok((Some(view), root.join(package_rel), root.join(script_rel)))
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
    respawn_workflow_run(orch, owning, &row).await.map(|_| ())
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

pub(crate) async fn workflow_run_record_exists(db: &LocalDb, job_id: &str) -> Result<bool, String> {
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

async fn current_run_status(db: &LocalDb, run_id: &str) -> Result<Option<String>, String> {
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

async fn reset_run_for_redispatch(db: &LocalDb, run_id: &str, job_id: &str) -> Result<(), String> {
    let run_id = run_id.to_string();
    let job_id = job_id.to_string();
    db.write(move |conn| {
        let run_id = run_id.clone();
        let job_id = job_id.clone();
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
            Ok(())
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

    let workflow = crate::config::workflows::get_workflow(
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
    let snapshot_json = snapshot.to_json()?;
    let device_id = orch.anon_device_manager.device_id();
    {
        let execution_id = execution_id.clone();
        let recipe_id = snapshot.recipe.id.clone();
        let issue_id = issue.id.clone();
        let project_id = project_id.to_string();
        owning
            .write(move |conn| {
                let execution_id = execution_id.clone();
                let recipe_id = recipe_id.clone();
                let issue_id = issue_id.clone();
                let project_id = project_id.clone();
                let snapshot_json = snapshot_json.clone();
                let device_id = device_id.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO executions (
                            id, recipe_id, issue_id, project_id, status, started_at,
                            completed_at, snapshot, seq, triggered_by, runner_device_id
                         ) VALUES (?1, ?2, ?3, ?4, 'running', ?5, NULL, ?6, 1, 'manual', ?7)",
                        params![
                            execution_id.as_str(),
                            recipe_id.as_str(),
                            issue_id.as_str(),
                            project_id.as_str(),
                            now,
                            snapshot_json.as_str(),
                            device_id.as_str(),
                        ],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|e| e.to_string())?;
    }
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
        crate::config::workflows::WorkflowBranchMode::None => super::CallBranchPolicy::None,
        crate::config::workflows::WorkflowBranchMode::Inherit => super::CallBranchPolicy::Inherit,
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
        crate::orchestrator::session::insert_error_event(
            orch,
            &prepared.run_id,
            Some(&prepared.session_id),
            &format!("Workflow failed to start: {e}"),
        );
        crate::orchestrator::lifecycle::fail_run(orch, &prepared.run_id, "workflow spawn failed");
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

#[cfg(test)]
mod redispatch_tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    async fn migrated_db() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("wf-redispatch.db"))
            .await
            .unwrap();
        db
    }

    fn sample_row() -> WorkflowRunRow {
        WorkflowRunRow {
            run_id: "wf-run".to_string(),
            job_id: "j-wf".to_string(),
            session_id: Some("sess".to_string()),
            workflow_id: "deep-research".to_string(),
            project_id: "p".to_string(),
            execution_id: Some("e".to_string()),
            anchor_branch: Some("agent/prj-9-parent".to_string()),
            branch_mode: "inherit".to_string(),
            package_path: "/wf".to_string(),
            script_path: "/wf/main.ts".to_string(),
            args_json: "{\"q\":1}".to_string(),
            output_name: "return".to_string(),
            node_path: Some("/repo/node_modules".to_string()),
        }
    }

    async fn turn_state(db: &LocalDb, turn_id: &str) -> Option<String> {
        let turn_id = turn_id.to_string();
        db.read(|conn| {
            let turn_id = turn_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT state FROM turns WHERE id = ?1", (turn_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn seed_crashed_run(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',4,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-wf','e','i','p','running','flow','Flow','workflow',1,1)",
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-wf',1,1)",
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) \
             VALUES ('wf-run','j-wf','i','crashed',1,1)",
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, \
             start_reason, created_at, updated_at) \
             VALUES ('t-run','sess','wf-run','j-wf',1,'running','initial',1,1)",
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, \
             start_reason, created_at, updated_at) \
             VALUES ('t-pend','sess',NULL,'j-wf',2,'pending','dependency_unblock',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("sweep.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(
                TestServicesBuilder::new()
                    .with_git(cairn_core_base::services::RealGitClient)
                    .build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        (orch, local)
    }

    async fn seed_chain(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',9,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    async fn seed_terminal_run(
        db: &LocalDb,
        tag: &str,
        status: &str,
        exit_reason: Option<&str>,
        with_run: bool,
    ) {
        let job = format!("job-{tag}");
        if with_run {
            db.execute(
                format!(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('{job}','e','i','p','running','{tag}','{tag}','workflow',1,1)"
                ),
                (),
            )
            .await
            .unwrap();
            db.execute(
                format!("INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess-{tag}','{job}',1,1)"),
                (),
            )
            .await
            .unwrap();
            let er = exit_reason.map_or("NULL".to_string(), |r| format!("'{r}'"));
            db.execute(
                format!("INSERT INTO runs (id, job_id, issue_id, status, exit_reason, created_at, updated_at) VALUES ('{tag}','{job}','i','{status}',{er},1,1)"),
                (),
            )
            .await
            .unwrap();
        }
        let row = WorkflowRunRow {
            run_id: tag.to_string(),
            job_id: job,
            session_id: Some(format!("sess-{tag}")),
            workflow_id: "deep-research".to_string(),
            project_id: "p".to_string(),
            execution_id: Some("e".to_string()),
            anchor_branch: Some("main".to_string()),
            branch_mode: "none".to_string(),
            package_path: "/wf".to_string(),
            script_path: "/wf/main.ts".to_string(),
            args_json: "{}".to_string(),
            output_name: "return".to_string(),
            node_path: None,
        };
        persist_workflow_run_row(db, &row).await.unwrap();
    }

    #[tokio::test]
    async fn startup_sweep_preserves_restartable_terminal_records_and_prunes_the_rest() {
        let (orch, db) = orch_with_db().await;
        seed_chain(&db).await;
        seed_terminal_run(&db, "wf-stop", "exited", Some("user_stop"), true).await;
        seed_terminal_run(&db, "wf-fail", "failed", None, true).await;
        seed_terminal_run(&db, "wf-done", "exited", None, true).await;
        seed_terminal_run(&db, "wf-missing", "exited", None, false).await;

        redispatch_crashed_workflows(&orch).await;

        let rows = load_all_workflow_run_rows(&db).await.unwrap();
        let ids: std::collections::HashSet<&str> = rows.iter().map(|r| r.run_id.as_str()).collect();
        assert!(
            ids.contains("wf-stop"),
            "a stopped workflow's record must survive the sweep for Restart"
        );
        assert!(
            ids.contains("wf-fail"),
            "a failed workflow's record must survive the sweep for Restart"
        );
        assert!(
            !ids.contains("wf-done"),
            "a cleanly-completed leftover is dropped"
        );
        assert!(
            !ids.contains("wf-missing"),
            "a stale missing-run record is dropped"
        );
        assert_eq!(
            current_run_status(&db, "wf-stop").await.unwrap().as_deref(),
            Some("exited")
        );
    }

    #[tokio::test]
    async fn workflow_run_row_roundtrips_and_deletes() {
        let db = migrated_db().await;
        persist_workflow_run_row(&db, &sample_row()).await.unwrap();
        let rows = load_all_workflow_run_rows(&db).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, "wf-run");
        assert_eq!(rows[0].script_path, "/wf/main.ts");
        assert_eq!(rows[0].project_id, "p");
        assert_eq!(rows[0].execution_id.as_deref(), Some("e"));
        assert_eq!(rows[0].anchor_branch.as_deref(), Some("agent/prj-9-parent"));
        assert_eq!(rows[0].branch_mode, "inherit");
        assert_eq!(rows[0].package_path, "/wf");
        assert_eq!(rows[0].args_json, "{\"q\":1}");
        assert_eq!(rows[0].node_path.as_deref(), Some("/repo/node_modules"));
        delete_workflow_run_row(&db, "wf-run").await.unwrap();
        assert!(load_all_workflow_run_rows(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn workflow_run_record_exists_tracks_the_row_by_job() {
        let db = migrated_db().await;
        persist_workflow_run_row(&db, &sample_row()).await.unwrap();
        assert!(workflow_run_record_exists(&db, "j-wf").await.unwrap());
        assert!(!workflow_run_record_exists(&db, "j-other").await.unwrap());
        delete_workflow_run_row(&db, "wf-run").await.unwrap();
        assert!(!workflow_run_record_exists(&db, "j-wf").await.unwrap());
    }

    #[tokio::test]
    async fn reset_terminalizes_turns_and_resets_run() {
        let db = migrated_db().await;
        seed_crashed_run(&db).await;
        reset_run_for_redispatch(&db, "wf-run", "j-wf")
            .await
            .unwrap();
        assert_eq!(
            current_run_status(&db, "wf-run").await.unwrap().as_deref(),
            Some("starting")
        );
        assert_eq!(
            turn_state(&db, "t-run").await.as_deref(),
            Some("interrupted")
        );
        assert_eq!(turn_state(&db, "t-pend").await.as_deref(), Some("failed"));
    }

    async fn job_status(db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        db.read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn exec_status(db: &LocalDb, exec_id: &str) -> Option<String> {
        let exec_id = exec_id.to_string();
        db.read(move |conn| {
            let exec_id = exec_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status FROM executions WHERE id = ?1",
                        (exec_id.as_str(),),
                    )
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    async fn seed_standalone_workflow(db: &LocalDb, turn: &str, with_artifact: bool) {
        let contract = serde_json::to_string(
            &crate::execution::delegation::resolve_delegated_output_contract(None).unwrap(),
        )
        .unwrap();
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i','p',3,'T','active','none',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','workflow-fan-out','i','p','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        db.execute(
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, output_contract, created_at, updated_at) VALUES ('j-wf','e','i','p','running','fan-out','fan-out','workflow',?1,1,1)",
            (contract.as_str(),),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s','j-wf',1,1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            format!("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('t','s','j-wf',1,'{turn}','initial',1,1)"),
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs(id, job_id, project_id, issue_id, session_id, status, created_at, updated_at)
             VALUES('r-wf', 'j-wf', 'p', 'i', 's', ?1, 1, 1)",
            (if turn == "running" { "live" } else { "exited" },),
        )
        .await
        .unwrap();
        if with_artifact {
            db.execute(
                "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at) VALUES ('a','j-wf','return','{}',1,'return',1,1)",
                (),
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn standalone_prepare_mints_top_level_nodeless_workflow_job() {
        let (orch, db) = orch_with_db().await;
        seed_chain(&db).await;
        let repo = tempfile::tempdir().unwrap();
        assert!(crate::env::git()
            .args(["init", "-q", "-b", "main"])
            .current_dir(repo.path())
            .status()
            .unwrap()
            .success());
        std::fs::write(repo.path().join("README.md"), "base\n").unwrap();
        for args in [
            &["config", "user.email", "test@example.com"][..],
            &["config", "user.name", "Test"],
            &["add", "README.md"],
            &["commit", "-q", "-m", "base"],
        ] {
            assert!(crate::env::git()
                .args(args)
                .current_dir(repo.path())
                .status()
                .unwrap()
                .success());
        }
        db.execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            (repo.path().to_string_lossy().as_ref(),),
        )
        .await
        .unwrap();

        let contract =
            crate::execution::delegation::resolve_delegated_output_contract(None).unwrap();
        let prepared = prepare_workflow_run(
            &orch,
            CreateWorkflowRunInput {
                parent_job_id: None,
                project_id: Some("p".to_string()),
                issue_id: Some("i".to_string()),
                base_branch: Some("main".to_string()),
                execution_id: Some("e".to_string()),
                workflow_id: "fan-out".to_string(),
                script_path: std::path::PathBuf::from("/wf/main.ts"),
                description: "Workflow: fan-out".to_string(),
                args_json: "{}".to_string(),
                output_contract: contract,
                branch_policy: CallBranchPolicy::None,
                label: None,
                phase: None,
                parent_tool_use_id: None,
                task_index: None,
            },
        )
        .unwrap();

        #[allow(clippy::type_complexity)]
        let (parent, recipe_node, agent_cfg, exec_id, issue_id, has_contract, segment): (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            bool,
            Option<String>,
        ) = db
            .read({
                let job_id = prepared.job_id.clone();
                move |conn| {
                    let job_id = job_id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT parent_job_id, recipe_node_id, agent_config_id, \
                                 execution_id, issue_id, output_contract, uri_segment \
                                 FROM jobs WHERE id = ?1",
                                (job_id.as_str(),),
                            )
                            .await?;
                        let row = rows.next().await?.unwrap();
                        Ok((
                            row.opt_text(0)?,
                            row.opt_text(1)?,
                            row.opt_text(2)?,
                            row.opt_text(3)?,
                            row.opt_text(4)?,
                            row.opt_text(5)?.is_some(),
                            row.opt_text(6)?,
                        ))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(parent, None, "standalone workflow job has no parent");
        assert_eq!(recipe_node, None, "workflow job is node-less");
        assert_eq!(agent_cfg.as_deref(), Some("workflow"));
        assert_eq!(exec_id.as_deref(), Some("e"));
        assert_eq!(issue_id.as_deref(), Some("i"));
        assert!(has_contract, "carries its own output contract");
        assert!(segment.is_some(), "addressable node segment allocated");
    }

    #[tokio::test]
    async fn standalone_workflow_reduces_complete_with_artifact() {
        let (orch, db) = orch_with_db().await;
        seed_standalone_workflow(&db, "complete", true).await;
        let derived =
            crate::execution::advancement::reduce_delegated_child_job(&orch, "j-wf").unwrap();
        assert_eq!(derived, Some(crate::models::JobStatus::Complete));
        assert_eq!(job_status(&db, "j-wf").await.as_deref(), Some("complete"));
        assert_eq!(exec_status(&db, "e").await.as_deref(), Some("complete"));
    }

    #[tokio::test]
    async fn standalone_workflow_reduces_failed_on_failure() {
        let (orch, db) = orch_with_db().await;
        seed_standalone_workflow(&db, "failed", false).await;
        let derived =
            crate::execution::advancement::reduce_delegated_child_job(&orch, "j-wf").unwrap();
        assert_eq!(derived, Some(crate::models::JobStatus::Failed));
        assert_eq!(job_status(&db, "j-wf").await.as_deref(), Some("failed"));
        assert_eq!(exec_status(&db, "e").await.as_deref(), Some("failed"));
    }

    #[tokio::test]
    async fn standalone_workflow_reduce_is_a_noop_while_running() {
        let (orch, db) = orch_with_db().await;
        seed_standalone_workflow(&db, "running", false).await;
        let derived =
            crate::execution::advancement::reduce_delegated_child_job(&orch, "j-wf").unwrap();
        assert_eq!(derived, None);
        assert_eq!(job_status(&db, "j-wf").await.as_deref(), Some("running"));
        assert_eq!(exec_status(&db, "e").await.as_deref(), Some("running"));
    }

    #[test]
    fn a_restarted_workspace_workflow_runs_its_recorded_commit() {
        use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
        let home = tempfile::tempdir().unwrap();
        let principal = cairn_common::identity::PrincipalRef::Machine {
            device_id: "restart-test".into(),
        };
        let store = ProjectConfigStore::initialize(home.path(), "p", &principal).unwrap();
        let entry = |body: &str| StoreEffect::Write {
            path: "workflows/flow/main.ts".into(),
            bytes: body.as_bytes().to_vec(),
        };
        let recorded = store
            .transaction(
                store.snapshot().unwrap().sha(),
                &principal,
                "v1",
                &[entry("v1")],
            )
            .unwrap();
        let root = recorded.definitions_root().to_path_buf();
        let (package, script) = (
            root.join("workflows/flow"),
            root.join("workflows/flow/main.ts"),
        );
        store
            .transaction(recorded.sha(), &principal, "v2", &[entry("v2")])
            .unwrap();
        drop(recorded);
        std::fs::remove_dir_all(&root).unwrap();

        let (view, package_path, script_path) =
            redispatch_package(home.path(), &package, &script).unwrap();
        assert!(view.is_some());
        assert_eq!(
            (package_path, script_path.clone()),
            (package.clone(), script.clone())
        );
        assert_eq!(std::fs::read(&script_path).unwrap(), b"v1");
        std::fs::write(&script_path, b"v9").unwrap();
        assert!(redispatch_package(home.path(), &package, &script).is_err());
        let in_tree = home.path().join("repo/.cairn/workflows/flow");
        let (view, package_path, _) =
            redispatch_package(home.path(), &in_tree, &in_tree.join("main.ts")).unwrap();
        assert!(view.is_none());
        assert_eq!(package_path, in_tree);
    }
}
