use cairn_common::executor_protocol::{ResidencyFence, ResidentProcessStatus, StorageStopEvidence};
use cairn_core::execution::terminal_refs::{terminal_machine_name, TerminalOwner};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::execution_outputs::announce_in_terminal;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

use super::create::new_capture;
use super::finalize::finalize_lost_capture;
use super::restart::restart_terminal_process;
use super::spawn::{
    insert_terminal_session, install_terminal_event_handler, spawn_terminal_heartbeat,
    TerminalSessionParts,
};
use super::target::{
    terminal_resource_for_job, terminal_resource_for_project, TerminalResourceTarget,
};
use super::wakes::{ensure_lifetime_subscription, reconcile_terminal_exit_wake};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RestartPolicy {
    #[default]
    Auto,
    Never,
}

impl RestartPolicy {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Never => "never",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "auto" => Ok(Self::Auto),
            "never" => Ok(Self::Never),
            other => Err(format!(
                "payload.restart must be \"auto\" (start the command again after an involuntary stop; the default) or \"never\" (never run it again), not {other:?}"
            )),
        }
    }

    pub(crate) fn from_row(value: Option<&str>) -> Self {
        match value {
            Some("never") => Self::Never,
            _ => Self::Auto,
        }
    }
}

pub(crate) fn terminal_restarts_on_loss(policy: RestartPolicy) -> bool {
    matches!(policy, RestartPolicy::Auto)
}

pub(super) fn not_restarted_by_policy_reason(cause: &str) -> String {
    format!("not restarted by its own policy (restart: never): {cause}")
}

pub(super) fn terminal_storage_reason(
    evidence: &StorageStopEvidence,
    exit_verified: bool,
) -> String {
    let exit = if exit_verified {
        "Terminal exit verified."
    } else {
        "Cairn attempted to stop this terminal but could not verify its exit."
    };
    format!(
        "{} {exit} Before restarting, free space on that filesystem or reduce or redirect the command's writes",
        evidence.owner_explanation()
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TerminalCommandMode {
    LifetimeProcess,
    ShellInput,
}

impl TerminalCommandMode {
    pub(super) fn for_persisted_row(title: Option<&str>) -> Self {
        match title {
            Some(_) => Self::ShellInput,
            None => Self::LifetimeProcess,
        }
    }
}

pub(super) fn executor_lost_notice(machine: Option<&str>) -> String {
    let running = match machine {
        Some(machine) => format!("The executor running this terminal ({machine})"),
        None => "The executor running this terminal".to_string(),
    };
    format!(
        "\r\n{running} went away. Cairn will start the terminal again when an executor takes the work back up.\r\n"
    )
}

fn terminal_restarted_notice(machine: Option<&str>, rehomed_from: Option<&str>) -> String {
    let mut notice = match machine {
        Some(machine) => format!("\r\nCairn started this terminal again, on {machine}."),
        None => "\r\nCairn started this terminal again.".to_string(),
    };
    if let Some(from) = rehomed_from {
        notice.push_str(&format!(
            " Its environment moved here from {from} to stay on the executor it was created for; uncommitted files and installed packages there did not move."
        ));
    }
    notice.push_str("\r\n");
    notice
}

pub(super) const RESTART_DID_NOT_HOLD_NOTICE: &str = "\r\nThis terminal stopped again right after \
Cairn started it, so it has been left stopped.\r\n";

pub(super) fn terminal_should_recover(
    pty_state: &cairn_core_base::services::PtyState,
    executor_lost: bool,
    terminal_uri: &str,
) -> bool {
    executor_lost && !pty_state.terminal_restart_unsettled(terminal_uri)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExitDisposition {
    Recover,
    LeaveAlone,
    Finalize,
}

pub(super) fn exit_disposition(
    should_recover: bool,
    fence: Option<DbResult<crate::terminal_host::TerminalRecovery>>,
) -> ExitDisposition {
    use crate::terminal_host::TerminalRecovery;
    let Some(fence) = fence else {
        return ExitDisposition::Finalize;
    };
    if !should_recover {
        return ExitDisposition::Finalize;
    }
    match fence {
        Ok(TerminalRecovery::Fenced) => ExitDisposition::Recover,
        Ok(TerminalRecovery::AlreadyRecovering) => ExitDisposition::LeaveAlone,
        Ok(TerminalRecovery::NotRecoverable) => ExitDisposition::Finalize,
        // WHY: a transient fence error keeps the environment held; only Finalize releases,
        // and a released environment cannot go back to a restart already in flight.
        Err(_) => ExitDisposition::LeaveAlone,
    }
}

pub(super) fn note_terminal_restart(
    orch: &Orchestrator,
    terminal_uri: &str,
    session_id: &str,
    rehomed_from: Option<&str>,
) {
    orch.pty_state.note_terminal_restart(terminal_uri);
    let notice = terminal_restarted_notice(
        terminal_machine_name(orch, session_id).as_deref(),
        rehomed_from,
    );
    announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        session_id,
        &notice,
    );
}

pub(super) fn owner_row_scope(owner: &TerminalOwner) -> (&'static str, &str) {
    match owner {
        TerminalOwner::Job { job_id } => ("job_id = ?1", job_id.as_str()),
        TerminalOwner::Project { project_id } => {
            ("project_id = ?1 AND job_id IS NULL", project_id.as_str())
        }
    }
}

pub(super) async fn settle_terminal_as_lost(
    orch: &Orchestrator,
    owner: &TerminalOwner,
    slug: &str,
    terminal_uri: &str,
    reason: &str,
    expected_row: &str,
    output_tail: Option<String>,
) -> Result<bool, String> {
    let owner = owner.clone();
    let slug = slug.to_string();
    let reason = reason.to_string();
    let expected_row = expected_row.to_string();
    let settled = orch
        .db
        .local
        .write(|conn| {
            let owner = owner.clone();
            let slug = slug.clone();
            let reason = reason.clone();
            let expected_row = expected_row.clone();
            let output_tail = output_tail.clone();
            Box::pin(async move {
                let (scope, scope_id) = owner_row_scope(&owner);
                let now = chrono::Utc::now().timestamp();
                Ok(conn
                    .execute(
                        format!(
                            "UPDATE job_terminals
                             SET status = 'exited', exited_at = COALESCE(exited_at, lost_at, ?4),
                                 exit_reason = ?3, output_tail = COALESCE(?6, output_tail),
                                 residency_holder = NULL, residency_incarnation_id = NULL,
                                 cell_epoch = NULL, process_generation = NULL
                             WHERE {scope} AND slug = ?2 AND id = ?5
                               AND (status IN ('running', 'recovering')
                                    OR (status = 'exited' AND residency_holder IS NOT NULL))"
                        ),
                        params![
                            scope_id,
                            slug.as_str(),
                            reason.as_str(),
                            now,
                            expected_row.as_str(),
                            output_tail.as_deref()
                        ],
                    )
                    .await?
                    > 0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if settled {
        finalize_lost_capture(orch, &expected_row, &reason).await;
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "job_terminals", "action": "update"}),
        );
    }
    reconcile_terminal_exit_wake(orch, terminal_uri).await?;
    Ok(settled)
}

pub(crate) async fn settle_recovering_terminal(
    orch: &Orchestrator,
    terminal_id: &str,
    reason: &str,
) -> Result<bool, String> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, project_id, slug FROM job_terminals
             WHERE id = ?1 AND status = 'recovering'",
            params![terminal_id.to_string()],
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id, slug)) = row else {
        return Ok(false);
    };
    let (owner, resource) = match (job_id, project_id) {
        (Some(job_id), _) => (
            TerminalOwner::Job {
                job_id: job_id.clone(),
            },
            terminal_resource_for_job(&orch.db.local, &job_id, slug.clone()).await,
        ),
        (None, Some(project_id)) => (
            TerminalOwner::Project {
                project_id: project_id.clone(),
            },
            terminal_resource_for_project(&orch.db.local, &project_id, slug.clone()).await,
        ),
        (None, None) => return Err("terminal row names neither a job nor a project".into()),
    };
    let uri = resource
        .map(|resource| resource.to_uri())
        .unwrap_or_default();
    settle_terminal_as_lost(orch, &owner, &slug, &uri, reason, terminal_id, None).await
}

pub async fn restart_residency_terminals(
    orch: &Orchestrator,
    fence: ResidencyFence,
    window_elapsed: bool,
) -> Result<String, String> {
    let residency_holder = fence.holder.storage_key().clone();
    let restartable_processes: std::collections::HashSet<String> = orch
        .fleet
        .snapshot()
        .cells
        .into_iter()
        .filter(|cell| {
            cell.residency
                .as_ref()
                .is_some_and(|residency| residency.holder == fence.holder)
        })
        .flat_map(|cell| cell.occupancy.processes.into_iter())
        .filter_map(|(key, process)| match process.status {
            ResidentProcessStatus::Starting | ResidentProcessStatus::Running { .. } => Some(key),
            ResidentProcessStatus::Exited {
                restartable: true,
                executor_lost: true,
                ..
            } => Some(key),
            _ => None,
        })
        .collect();
    let slugs = terminal_slugs_for_lease(&orch.db.local, &fence, &restartable_processes).await?;
    if slugs.is_empty() {
        return Err(format!(
            "No terminal row is bound to lease {residency_holder}"
        ));
    }
    let mut sessions = Vec::with_capacity(slugs.len());
    let mut first_error = None;
    for slug in slugs {
        match restart_terminal_process(orch, fence.clone(), &slug, window_elapsed).await {
            Ok(Some(session)) => sessions.push(session),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%slug, %error, "terminal recovery could not answer one terminal; its siblings continue");
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(sessions.join(",")),
    }
}

pub(super) async fn terminal_slugs_for_lease(
    db: &LocalDb,
    fence: &ResidencyFence,
    restartable_processes: &std::collections::HashSet<String>,
) -> Result<Vec<String>, String> {
    let fence = fence.clone();
    let restartable_processes = restartable_processes.clone();
    db.read(|conn| {
        let fence = fence.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT slug, status, session_id FROM job_terminals
                 WHERE residency_holder = ?1 AND residency_incarnation_id = ?2 AND cell_epoch = ?3
                   AND COALESCE(exit_reason,'') NOT LIKE 'issue resolved:%'
                 ORDER BY created_at, slug",
                    (
                        fence.holder.storage_key().as_str(),
                        fence.incarnation_id.as_str(),
                        fence.cell_epoch as i64,
                    ),
                )
                .await?;
            let mut slugs = Vec::new();
            while let Some(row) = rows.next().await? {
                let status = row.text(1)?;
                let session_id = row.text(2)?;
                if status != "closing"
                    && (status == "running"
                        || status == "recovering"
                        || restartable_processes.contains(&session_id))
                {
                    slugs.push(row.text(0)?);
                }
            }
            Ok(slugs)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) struct RecoveryRow {
    pub(super) id: String,
    pub(super) job_id: Option<String>,
    pub(super) project_id: Option<String>,
    pub(super) slug: String,
    pub(super) command: String,
    pub(super) title: Option<String>,
    pub(super) executor_selector: Option<String>,
    pub(super) created_by_run_id: Option<String>,
    pub(super) restart_policy: RestartPolicy,
    pub(super) session_id: String,
    pub(super) status: String,
    pub(super) process_generation: Option<u64>,
}

const READOPTED_NOTICE: &str =
    "\r\nCairn lost sight of this terminal and found its process still running, \
so it took it back up as it was. It was not started again. Cairn commands \
run inside it are refused until it is started again, because its callback relay did not \
survive the runner restart (cairn/5689).\r\n";

pub(super) async fn readopt_terminal_process(
    orch: &Orchestrator,
    resource: CairnResource,
    target: TerminalResourceTarget,
    fence: ResidencyFence,
    row: &RecoveryRow,
    generation: u64,
) -> Result<Option<String>, String> {
    let session_id = row.session_id.clone();
    let readopted = orch
        .db
        .local
        .execute(
            "UPDATE job_terminals
             SET status = 'running', lost_at = NULL, process_generation = ?3
             WHERE id = ?1 AND session_id = ?2 AND status = 'recovering'",
            params![row.id.clone(), session_id.clone(), generation as i64],
        )
        .await
        .map_err(|error| error.to_string())?;
    if readopted == 0 {
        return Ok(None);
    }
    let output_id = match cairn_core_base::execution_outputs::load_for_terminal(
        &orch.db.local,
        &row.id,
    )
    .await
    {
        Ok(Some(record)) => {
            if let Err(error) = cairn_core_base::execution_outputs::note_gap(
                &orch.db.local,
                &record.id,
                cairn_core_base::execution_outputs::READOPT_GAP_NOTE,
            )
            .await
            {
                tracing::warn!(%session_id, %error, "could not note a re-adopted terminal's capture gap");
            }
            Some(record.id)
        }
        Ok(None) => {
            let capture = new_capture(&resource, &target);
            match cairn_core_base::execution_outputs::attach_with_roots(
                &orch.db.local,
                &row.id,
                &capture,
                cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            )
            .await
            {
                Ok(output_id) => {
                    if let Some(job_id) = target.job_id.as_deref() {
                        cairn_core_base::execution_outputs::adopt_legacy_capture(
                            &orch.db.local,
                            &cairn_core_base::execution_outputs::CaptureRoots::configured(
                                &orch.config_dir,
                            ),
                            &cairn_core::scratch::legacy_terminal_log_path(job_id, &target.slug),
                            &output_id,
                        )
                        .await;
                    }
                    Some(output_id)
                }
                Err(error) => {
                    tracing::warn!(%session_id, %error, "could not attach a capture to a re-adopted terminal");
                    None
                }
            }
        }
        Err(error) => {
            tracing::warn!(%session_id, %error, "could not load a re-adopted terminal's capture");
            None
        }
    };
    let output_log = match output_id.as_deref() {
        Some(id) => {
            cairn_core_base::execution_outputs::TerminalLog::open_registered(
                orch.output_access(),
                id,
                orch.services.emitter.clone(),
            )
            .await
        }
        None => None,
    };
    ensure_lifetime_subscription(orch);
    let parts = TerminalSessionParts::new(&target, &fence, &session_id, generation, output_log);
    insert_terminal_session(orch, &session_id, &parts)?;
    spawn_terminal_heartbeat(orch, &session_id, &fence);
    install_terminal_event_handler(
        orch,
        &resource,
        &target,
        &session_id,
        &fence,
        &parts,
        &row.command,
        cairn_core_base::execution_outputs::StreamLedger::mid_stream(),
    )
    .await?;
    announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        &session_id,
        READOPTED_NOTICE,
    );
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": "update"}),
    );
    Ok(Some(session_id))
}
