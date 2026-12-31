use cairn_common::executor_protocol::{
    CellOwnerRef, ExecutorSelector, ResidencyAcquireRequest, ResidencyFence, ResidencyOperation,
    ResidencyResult,
};
use cairn_core::execution::terminal_refs::TerminalOwner;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::batches::sandbox_policy::{
    decide_resident_confinement, ConfinementDecision, RunCheckout,
};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

use super::recovery::RestartPolicy;

pub(crate) async fn terminal_resource_for_cwd(
    db: &LocalDb,
    cwd: &str,
    slug: String,
) -> Result<CairnResource, String> {
    let cwd = cwd.to_string();
    let match_row = db
        .read(|conn| {
            let cwd = cwd.clone();
            Box::pin(async move {
                let mut projects = conn
                    .query(
                        "SELECT id FROM projects
                         WHERE ?1 = repo_path OR ?1 LIKE repo_path || '/%'
                         ORDER BY length(repo_path) DESC LIMIT 1",
                        (cwd.as_str(),),
                    )
                    .await?;
                projects.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if let Some(project_id) = match_row {
        terminal_resource_for_project(db, &project_id, slug).await
    } else {
        Err(format!(
            "Terminal cwd is not inside an explicit managed project: {cwd}"
        ))
    }
}

pub(crate) async fn terminal_resource_for_job(
    db: &LocalDb,
    job_id: &str,
    slug: String,
) -> Result<CairnResource, String> {
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Job not found: {job_id}"))?;
    let uri = format!("{home}/terminal/{slug}");
    let resource = cairn_uri::parse_uri(&uri)
        .ok_or_else(|| format!("Job {job_id} has no addressable terminal at {uri}"))?;
    cairn_uri::delegate_thread_descendant(resource)
}

pub(super) async fn terminal_owner_and_resource(
    db: &LocalDb,
    job_id: Option<&str>,
    project_id: Option<&str>,
    slug: &str,
) -> Result<(TerminalOwner, CairnResource), String> {
    if let Some(job_id) = job_id {
        return Ok((
            TerminalOwner::Job {
                job_id: job_id.to_string(),
            },
            terminal_resource_for_job(db, job_id, slug.to_string()).await?,
        ));
    }
    let project_id = project_id.ok_or("project terminal row has no project")?;
    Ok((
        TerminalOwner::Project {
            project_id: project_id.to_string(),
        },
        terminal_resource_for_project(db, project_id, slug.to_string()).await?,
    ))
}

pub(crate) async fn terminal_resource_for_project(
    db: &LocalDb,
    project_id: &str,
    slug: String,
) -> Result<CairnResource, String> {
    let project_id = project_id.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let slug = slug.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT key FROM projects WHERE id = ?1 LIMIT 1",
                    (project_id.as_str(),),
                )
                .await?;
            let row = rows.next().await?.ok_or_else(|| {
                cairn_core_base::storage::DbError::Row(format!("Project not found: {project_id}"))
            })?;
            Ok(CairnResource::ProjectTerminal {
                project: row.text(0)?,
                slug,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

impl TerminalResourceTarget {
    pub(super) fn checkout_kind(&self) -> RunCheckout {
        if self.branch.is_some() {
            RunCheckout::AgentOwned
        } else {
            RunCheckout::ProjectLive
        }
    }

    pub(super) async fn decide_confinement(
        &self,
        orch: &Orchestrator,
        command: &str,
    ) -> Result<ConfinementDecision, String> {
        decide_resident_confinement(
            orch,
            &self.cwd,
            self.checkout_kind(),
            self.run_id.as_deref(),
            Some(&self.project_id),
            (!command.is_empty()).then_some(command),
        )
        .await
        .map_err(|reason| {
            format!(
                "Could not start terminal `{}`: {reason}. Nothing was started.",
                self.slug
            )
        })
    }
}

pub(super) async fn materialize_terminal_lease(
    orch: &Orchestrator,
    mut target: TerminalResourceTarget,
    command: &str,
) -> Result<
    (
        TerminalResourceTarget,
        cairn_core::internal::fleet::residency::ResidentLanding,
    ),
    String,
> {
    let fenced = target
        .decide_confinement(orch, command)
        .await?
        .spawns_fenced();
    let selector = target.selector.clone();
    let selector = selector.as_ref();
    let mut request = terminal_residency_acquisition(orch, &target).await?;
    let holder = request.holder.clone();
    let allowed = cairn_core::internal::fleet::unfenced::for_resident(
        orch,
        fenced,
        target.checkout_kind(),
        &holder,
        selector,
    )
    .await;
    let fenced_spawn = fenced && allowed.is_none();
    let surface = format!("terminal `{}`", target.slug);
    let rehomed_from = cairn_core::internal::fleet::residency::place_for_resident_process(
        orch,
        &orch.db.local,
        &holder,
        target.job_id.as_deref(),
        selector,
        fenced_spawn,
        &surface,
    )
    .await?;
    request.executor = selector.cloned();
    request.explicit_executor_name = selector.and_then(|value| value.name.clone());
    // WHY: acquiring a reused lease overwrites initial_base_commit with its pinned
    // commit, so the live tip is captured first for the refresh gate.
    let resolved_tip = request.initial_base_commit.clone();
    let job_terminal = target.branch.is_some();
    let result =
        cairn_core::internal::fleet::residency::acquire_terminal_home(orch, request, fenced_spawn)
            .await;
    let ResidencyResult::State { cell } = result else {
        log::warn!("terminal lease acquisition refused: {result:?}");
        return Err(
            match cairn_core::internal::fleet::residency::acquisition_refusal_text(&result) {
                Some(reason) => {
                    format!("Could not start {surface}: {reason}. Nothing was started.")
                }
                None => {
                    "Could not start the terminal: its environment did not become available. Retry."
                        .to_string()
                }
            },
        );
    };
    let fence = {
        let residency = cell.residency.as_ref().ok_or_else(|| {
            "Could not start the terminal: its environment did not become available. Retry."
                .to_string()
        })?;
        ResidencyFence {
            holder,
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: cell.cell_epoch,
        }
    };
    // WHY: acquisition can rejoin an environment on another machine; a mismatch
    // releases nothing, because the job's environment may be in use.
    let machine = cairn_core::internal::fleet::residency::verify_resident_landing(
        orch,
        &fence.holder,
        selector,
        &surface,
    )?;
    let unfenced = cairn_core::internal::fleet::unfenced::on_landing(
        orch,
        fenced,
        allowed.as_ref(),
        &fence.holder,
        &surface,
    )
    .await?;
    let cwd = cell.path;
    if job_terminal {
        ensure_terminal_checkout_current(orch, &fence, &resolved_tip).await?;
    }
    target.cwd = cwd;
    target.lease = Some(fence);
    Ok((
        target,
        cairn_core::internal::fleet::residency::ResidentLanding {
            machine,
            rehomed_from,
            unfenced,
        },
    ))
}

pub(super) async fn ensure_terminal_checkout_current(
    orch: &Orchestrator,
    fence: &ResidencyFence,
    tip: &str,
) -> Result<(), String> {
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::RefreshCheckout {
                fence: fence.clone(),
                base_commit: tip.to_string(),
                require_clean: false,
                hold_for_terminal_command: false,
            },
        )
        .await;
    match result {
        ResidencyResult::State { .. } => Ok(()),
        other => Err(format!(
            "failed to refresh terminal checkout to {tip}: {other:?}"
        )),
    }
}

pub(super) async fn resolve_job_terminal_tip(
    orch: &Orchestrator,
    target: &TerminalResourceTarget,
) -> Result<Option<String>, String> {
    let Some(branch) = target.branch.as_deref() else {
        return Ok(None);
    };
    resolve_terminal_branch_tip(orch, &target.repo_path, branch)
        .await
        .map(Some)
}

pub(super) async fn resolve_terminal_branch_tip(
    orch: &Orchestrator,
    repo_path: &str,
    branch: &str,
) -> Result<String, String> {
    let branch = branch.to_string();
    let repo_path = repo_path.to_string();
    let jj_binary_path = orch.jj_binary_path.clone();
    let config_dir = orch.config_dir.clone();
    let tip = tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        let store =
            cairn_core_base::jj::project_store_dir(&config_dir, std::path::Path::new(&repo_path));
        cairn_core_base::jj::bookmark_commit(&jj, &store, &branch).ok_or_else(|| {
            format!("agent terminal branch `{branch}` does not resolve to a committed head")
        })
    })
    .await
    .map_err(|error| format!("terminal branch resolution task failed: {error}"))??;
    Ok(tip)
}

pub(super) struct TerminalDeliveryTarget {
    pub(super) slug: String,
    pub(super) managed_branch: Option<(String, String)>,
}

pub(super) async fn terminal_delivery_target(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Option<TerminalDeliveryTarget>> {
    let session_id = session_id.to_string();
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT t.slug, j.branch, p.repo_path
                    FROM job_terminals t
                    LEFT JOIN jobs j ON j.id = t.job_id
                    LEFT JOIN projects p ON p.id = j.project_id
                    WHERE t.session_id = ?1
                    LIMIT 1
                    ",
                    params![session_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let slug = row.text(0)?;
            let managed_branch = match (row.opt_text(1)?, row.opt_text(2)?) {
                (Some(branch), Some(repo_path)) => Some((branch, repo_path)),
                _ => None,
            };
            Ok(Some(TerminalDeliveryTarget {
                slug,
                managed_branch,
            }))
        })
    })
    .await
}

pub(super) async fn terminal_residency_acquisition(
    orch: &Orchestrator,
    target: &TerminalResourceTarget,
) -> Result<ResidencyAcquireRequest, String> {
    let fleet_config = cairn_core::config::settings::load_fleet(&orch.config_dir);
    let wait_horizon_unix_ms =
        cairn_core::internal::fleet::default_wait_horizon_unix_ms(&fleet_config);
    if let (Some(job_id), Some(branch)) = (target.job_id.as_deref(), target.branch.as_deref()) {
        let base_commit = resolve_terminal_branch_tip(orch, &target.repo_path, branch).await?;
        return cairn_core::internal::fleet::residency::job_residency_request(
            &orch.db.local,
            job_id,
            &base_commit,
            wait_horizon_unix_ms,
            cairn_fleet::unix_time_ms(),
        )
        .await;
    }
    let owner_id = target
        .job_id
        .clone()
        .unwrap_or_else(|| target.project_id.clone());
    cairn_core::internal::fleet::residency::live_checkout_residency_request(
        &owner_id,
        &target.project_id,
        &target.repo_path,
        target.owner_ref.clone(),
        wait_horizon_unix_ms,
    )
    .await
}

fn owner_issue_coordinate(number: i32, exec_seq: i32, node_id: &str) -> (Option<i32>, Option<i32>) {
    match cairn_uri::NodeAddress::new(number, exec_seq, node_id) {
        cairn_uri::NodeAddress::Thread { .. } => (None, None),
        cairn_uri::NodeAddress::Node { .. } => (Some(number), Some(exec_seq)),
    }
}

#[derive(Clone)]
pub(super) struct TerminalResourceTarget {
    pub(super) slug: String,
    pub(super) job_id: Option<String>,
    pub(super) project_id: String,
    pub(super) run_id: Option<String>,
    pub(super) cwd: String,
    pub(super) branch: Option<String>,
    pub(super) repo_path: String,
    pub(super) owner_ref: Option<CellOwnerRef>,
    pub(super) lease: Option<ResidencyFence>,
    pub(super) selector: Option<ExecutorSelector>,
    pub(super) created_by_run_id: Option<String>,
    pub(super) replaces: Option<String>,
    pub(super) restart_policy: RestartPolicy,
}

pub(super) async fn resolve_terminal_resource_target(
    db: &LocalDb,
    resource: &CairnResource,
) -> DbResult<TerminalResourceTarget> {
    let resource = resource.clone();
    db.read(|conn| {
        Box::pin(async move {
            match resource {
                CairnResource::NodeTerminal {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    slug,
                } => {
                    let address = cairn_uri::build_node_terminal_uri(
                        &project, number, exec_seq, &node_id, &slug,
                    );
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn, &project, number, exec_seq, &node_id, None,
                    )
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!(
                            "No job owns the terminal target {address}. {}",
                            cairn_core::internal::resource_support::node_owner::node_job_not_found_message(
                                &project, number, exec_seq, &node_id
                            )
                        ))
                    })?;
                    let (issue_number, execution_seq) =
                        owner_issue_coordinate(number, exec_seq, &node_id);
                    let mut rows = conn
                        .query(
                            "
                            SELECT j.project_id, r.id, j.branch, p.repo_path
                            FROM jobs j
                            JOIN projects p ON j.project_id = p.id
                            LEFT JOIN runs r ON r.job_id = j.id
                            WHERE j.id = ?1
                            ORDER BY r.created_at DESC
                            LIMIT 1
                            ",
                            (job_id.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("No job found for id {job_id}"))
                    })?;
                    Ok(TerminalResourceTarget {
                        slug,
                        job_id: Some(job_id.clone()),
                        project_id: row.text(0)?,
                        cwd: cairn_core::scratch::ensure_job_scratch_dir(&job_id, None)
                            .to_string_lossy()
                            .into_owned(),
                        run_id: row.opt_text(1)?,
                        branch: row.opt_text(2)?,
                        repo_path: row.text(3)?,
                        owner_ref: Some(CellOwnerRef {
                            project_id: row.text(0)?,
                            project_key: Some(project.clone()),
                            issue_number,
                            job_id: Some(job_id.clone()),
                            execution_seq,
                            node_kind: Some(node_id),
                        }),
                        lease: None,
                        selector: None,
                        created_by_run_id: None,
                        replaces: None,
                        restart_policy: RestartPolicy::Auto,
                    })
                }
                CairnResource::TaskTerminal {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    task_name,
                    slug,
                } => {
                    let address = cairn_uri::build_task_terminal_uri(
                        &project, number, exec_seq, &node_id, &task_name, &slug,
                    );
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn,
                        &project,
                        number,
                        exec_seq,
                        &node_id,
                        Some(&task_name),
                    )
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!(
                            "No job owns the terminal target {address}"
                        ))
                    })?;
                    let (issue_number, execution_seq) =
                        owner_issue_coordinate(number, exec_seq, &node_id);
                    let mut rows = conn
                        .query(
                            "
                            SELECT j.project_id, r.id, j.branch, p.repo_path
                            FROM jobs j
                            JOIN projects p ON j.project_id = p.id
                            LEFT JOIN runs r ON r.job_id = j.id
                            WHERE j.id = ?1
                            ORDER BY r.created_at DESC
                            LIMIT 1
                            ",
                            (job_id.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("No job found for id {job_id}"))
                    })?;
                    Ok(TerminalResourceTarget {
                        slug,
                        job_id: Some(job_id.clone()),
                        project_id: row.text(0)?,
                        cwd: cairn_core::scratch::ensure_job_scratch_dir(&job_id, None)
                            .to_string_lossy()
                            .into_owned(),
                        run_id: row.opt_text(1)?,
                        branch: row.opt_text(2)?,
                        repo_path: row.text(3)?,
                        owner_ref: Some(CellOwnerRef {
                            project_id: row.text(0)?,
                            project_key: Some(project.clone()),
                            issue_number,
                            job_id: Some(job_id.clone()),
                            execution_seq,
                            node_kind: Some(task_name),
                        }),
                        lease: None,
                        selector: None,
                        created_by_run_id: None,
                        replaces: None,
                        restart_policy: RestartPolicy::Auto,
                    })
                }
                CairnResource::ProjectTerminal { project, slug } => {
                    let lookup_key = cairn_uri::canonical_project(&project);
                    let mut rows = conn
                        .query(
                            "SELECT id, repo_path FROM projects WHERE key = ?1 LIMIT 1",
                            (lookup_key.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("No project found for key {project}"))
                    })?;
                    Ok(TerminalResourceTarget {
                        slug,
                        job_id: None,
                        project_id: row.text(0)?,
                        cwd: row.text(1)?,
                        run_id: None,
                        branch: None,
                        repo_path: row.text(1)?,
                        owner_ref: None,
                        lease: None,
                        selector: None,
                        created_by_run_id: None,
                        replaces: None,
                        restart_policy: RestartPolicy::Auto,
                    })
                }
                _ => Err(cairn_core_base::storage::DbError::Row(
                    "Resource is not a terminal URI".to_string(),
                )),
            }
        })
    })
    .await
}

pub(super) async fn terminal_slug_live_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    slug: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM job_terminals
             WHERE job_id = ?1 AND slug = ?2 AND status != 'exited'",
            (job_id, slug),
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        cairn_core_base::storage::DbError::Row("missing terminal count".to_string())
    })?;
    Ok(row.i64(0)? > 0)
}

pub(super) async fn terminal_slug_live_for_project(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    slug: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM job_terminals
             WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2 AND status != 'exited'",
            (project_id, slug),
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        cairn_core_base::storage::DbError::Row("missing terminal count".to_string())
    })?;
    Ok(row.i64(0)? > 0)
}
