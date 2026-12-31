use cairn_common::executor_protocol::{
    ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult, ResidentProcessKind,
    ResidentPtySize,
};
use cairn_core::execution::terminal_refs::StopOutcome;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::services::{ensure_submitted_line, LeaseTerminalBinding};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

use super::target::{
    ensure_terminal_checkout_current, resolve_terminal_branch_tip,
    resolve_terminal_resource_target, terminal_delivery_target, terminal_owner_and_resource,
    TerminalResourceTarget,
};
use super::wakes::reconcile_terminal_exit_wake;

pub(crate) async fn release_terminal_by_session(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<(), String> {
    let binding = terminal_binding_by_session(orch, session_id, BindingPurpose::Release).await?;
    release_terminal_process(orch, &binding).await?;
    if let Ok(mut sessions) = orch.pty_state.sessions.lock() {
        sessions.remove(session_id);
    }
    if let Ok(mut handlers) = orch.pty_state.lifetime_handlers.lock() {
        handlers.remove(&(
            binding.fence.holder.storage_key().clone(),
            binding.process_key.clone(),
        ));
    }
    Ok(())
}

pub(super) fn terminal_owns_residency_lifetime(holder: &ResidencyHolder) -> bool {
    matches!(holder, ResidencyHolder::ProjectTerminals { .. })
}

pub(super) async fn release_terminal_process(
    orch: &Orchestrator,
    binding: &cairn_core_base::services::LeaseTerminalBinding,
) -> Result<(), String> {
    let stop = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: binding.fence.clone(),
                process_key: binding.process_key.clone(),
            },
        )
        .await;
    let cell = match stop {
        ResidencyResult::State { cell } => cell,
        ResidencyResult::Failed { diagnostic, .. } => {
            return Err(format!(
                "Failed to stop terminal before release: {diagnostic}"
            ));
        }
        other => orch
            .fleet
            .snapshot()
            .cells
            .into_iter()
            .find(|cell| {
                cell.cell_epoch == binding.fence.cell_epoch
                    && cell.residency.as_ref().is_some_and(|residency| {
                        residency.holder == binding.fence.holder
                            && residency.incarnation_id == binding.fence.incarnation_id
                    })
            })
            .ok_or_else(|| format!("Failed to stop terminal before release: {other:?}"))?,
    };
    if cell
        .occupancy
        .live_processes()
        .any(|(key, _)| key == &binding.process_key)
    {
        return Err("Terminal exit is still being recorded; close will be retried".into());
    }
    let release_group = terminal_owns_residency_lifetime(&binding.fence.holder)
        && cell.residency.is_some()
        && cell.occupancy.live_processes().next().is_none();
    if release_group {
        let release = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Release {
                    fence: binding.fence.clone(),
                },
            )
            .await;
        if !matches!(release, ResidencyResult::Released { .. }) {
            return Err(format!("Failed to release terminal lease: {release:?}"));
        }
    }
    Ok(())
}

pub(crate) async fn resize_terminal_by_session(
    orch: &Orchestrator,
    session_id: &str,
    cols: u16,
    rows: u16,
) -> Result<(), String> {
    let binding = terminal_binding_by_session(orch, session_id, BindingPurpose::Operate).await?;
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::ResizePty {
                fence: binding.fence,
                process_key: binding.process_key,
                process_generation: binding.process_generation,
                size: ResidentPtySize {
                    rows,
                    cols,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            },
        )
        .await;
    if matches!(result, ResidencyResult::State { .. }) {
        Ok(())
    } else {
        Err(format!("Failed to resize terminal: {result:?}"))
    }
}

pub(super) fn terminal_binding_from_cells(
    cells: &[cairn_common::executor_protocol::PersistentCellState],
    residency_holder: &str,
    incarnation_id: &str,
    cell_epoch: u64,
    slug: Option<&str>,
    process_generation: Option<u64>,
) -> Option<cairn_core_base::services::LeaseTerminalBinding> {
    cells.iter().find_map(|cell| {
        if cell.cell_epoch != cell_epoch {
            return None;
        }
        let residency = cell.residency.as_ref()?;
        if residency.holder.storage_key() != residency_holder
            || residency.incarnation_id != incarnation_id
        {
            return None;
        }
        let terminals = || {
            cell.occupancy
                .processes
                .iter()
                .filter(|(_, process)| matches!(process.kind, ResidentProcessKind::Terminal { .. }))
        };
        let process_key = slug
            .and_then(|slug| {
                terminals()
                    .find(|(key, process)| {
                        key.as_str() == slug
                            || matches!(
                                &process.kind,
                                ResidentProcessKind::Terminal { slug: process_slug }
                                    if process_slug == slug
                            )
                    })
                    .map(|(key, _)| key.clone())
            })
            .or_else(|| {
                let mut matches = terminals().filter(|(_, process)| {
                    process_generation.is_none_or(|generation| process.generation == generation)
                });
                let (process_key, _) = matches.next()?;
                matches.next().is_none().then(|| process_key.clone())
            })?;
        let process_generation = cell.occupancy.processes.get(&process_key)?.generation;
        Some(cairn_core_base::services::LeaseTerminalBinding {
            fence: ResidencyFence {
                holder: residency.holder.clone(),
                incarnation_id: residency.incarnation_id.clone(),
                cell_epoch: cell.cell_epoch,
            },
            process_key,
            process_generation,
        })
    })
}

#[derive(Debug)]
pub(crate) enum TerminalBindingError {
    Ended {
        session_id: String,
        exited_at: Option<i64>,
    },
    Unreachable {
        session_id: String,
    },
    Closing {
        session_id: String,
    },
    Other(String),
}

impl std::fmt::Display for TerminalBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ended {
                session_id,
                exited_at,
            } => {
                let when = exited_at
                    .and_then(cairn_core::internal::clock::stamp)
                    .map(|stamp| format!(" (it exited at {stamp})"))
                    .unwrap_or_default();
                write!(
                    f,
                    "Terminal session {session_id} is no longer running{when}; create it again."
                )
            }
            Self::Unreachable { session_id } => write!(
                f,
                "Terminal session {session_id} is not reachable right now; retry, or create it again."
            ),
            Self::Closing { session_id } => write!(
                f,
                "Terminal session {session_id} is being removed; its slug frees once the removal completes."
            ),
            Self::Other(message) => f.write_str(message),
        }
    }
}

impl From<TerminalBindingError> for String {
    fn from(error: TerminalBindingError) -> Self {
        error.to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindingPurpose {
    Operate,
    Release,
}

async fn persisted_terminal_binding_by_session(
    orch: &Orchestrator,
    session_id: &str,
    purpose: BindingPurpose,
) -> Result<cairn_core_base::services::LeaseTerminalBinding, TerminalBindingError> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT slug, residency_holder, residency_incarnation_id, cell_epoch,
                    process_generation, status, exited_at
             FROM job_terminals
             WHERE session_id = ?1
             LIMIT 1",
            params![session_id.to_string()],
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_i64(3)?.map(|value| value as u64),
                    row.opt_i64(4)?.map(|value| value as u64),
                    row.text(5)?,
                    row.opt_i64(6)?,
                ))
            },
        )
        .await
        .map_err(|error| TerminalBindingError::Other(error.to_string()))?;
    let ended = |exited_at| TerminalBindingError::Ended {
        session_id: session_id.to_string(),
        exited_at,
    };
    let Some((
        slug,
        residency_holder,
        incarnation_id,
        cell_epoch,
        process_generation,
        status,
        exited_at,
    )) = row
    else {
        return Err(ended(None));
    };
    match (status.as_str(), purpose) {
        ("running", _) | ("closing", BindingPurpose::Release) => {}
        ("closing", BindingPurpose::Operate) => {
            return Err(TerminalBindingError::Closing {
                session_id: session_id.to_string(),
            });
        }
        ("recovering", _) => {
            return Err(TerminalBindingError::Unreachable {
                session_id: session_id.to_string(),
            });
        }
        _ => return Err(ended(exited_at)),
    }
    let (Some(residency_holder), Some(incarnation_id), Some(cell_epoch)) =
        (residency_holder, incarnation_id, cell_epoch)
    else {
        return Err(ended(exited_at));
    };
    terminal_binding_from_cells(
        &orch.fleet.snapshot().cells,
        &residency_holder,
        &incarnation_id,
        cell_epoch,
        slug.as_deref(),
        process_generation,
    )
    .ok_or_else(|| TerminalBindingError::Unreachable {
        session_id: session_id.to_string(),
    })
}

async fn terminal_binding_by_session(
    orch: &Orchestrator,
    session_id: &str,
    purpose: BindingPurpose,
) -> Result<cairn_core_base::services::LeaseTerminalBinding, TerminalBindingError> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|error| TerminalBindingError::Other(error.to_string()))?
        .get(session_id)
        .cloned();
    if let Some(session) = session {
        return session
            .lock()
            .map_err(|error| TerminalBindingError::Other(error.to_string()))?
            .lease
            .clone()
            .ok_or_else(|| {
                TerminalBindingError::Other(
                    "This terminal has no executor process binding".to_string(),
                )
            });
    }
    persisted_terminal_binding_by_session(orch, session_id, purpose).await
}

pub async fn stop_terminal_for_resolution(
    orch: &Orchestrator,
    session_id: &str,
    resolution: cairn_core::transitions::Resolution,
) -> Result<StopOutcome, String> {
    let reason = match resolution {
        cairn_core::transitions::Resolution::Merged => "issue resolved: merged",
        cairn_core::transitions::Resolution::Closed => "issue resolved: closed",
        cairn_core::transitions::Resolution::Done => "issue resolved: done",
    };
    orch.db
        .local
        .execute(
            "UPDATE job_terminals SET exit_reason=?2, restart_policy='never',
             status=CASE WHEN status='recovering' THEN 'running' ELSE status END
         WHERE session_id=?1 AND status IN ('running','recovering')",
            (session_id.to_string(), reason.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    stop_terminal_by_session(orch, session_id).await
}

pub async fn stop_terminal_by_session(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<StopOutcome, String> {
    let binding = match terminal_binding_by_session(orch, session_id, BindingPurpose::Operate).await
    {
        Ok(binding) => binding,
        Err(TerminalBindingError::Ended { .. }) => return Ok(StopOutcome::AlreadyEnded),
        Err(error) => return Err(error.to_string()),
    };
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: binding.fence,
                process_key: binding.process_key,
            },
        )
        .await;
    match result {
        ResidencyResult::State { .. } => Ok(StopOutcome::Stopped),
        ResidencyResult::Failed { diagnostic, .. } => {
            Err(format!("Failed to stop terminal: {diagnostic}"))
        }
        other => Err(format!("Failed to stop terminal: {other:?}")),
    }
}

struct TerminalTargetRow {
    id: String,
    session_id: String,
    status: String,
    exit_code: Option<i32>,
    exited_at: Option<i64>,
    unfenced_executor_id: Option<String>,
}

async fn lookup_terminal_row_for_target(
    db: &LocalDb,
    target: &TerminalResourceTarget,
) -> DbResult<Option<TerminalTargetRow>> {
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let slug = target.slug.clone();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = if let Some(job_id) = job_id {
                conn.query(
                    "
                    SELECT id, session_id, status, exit_code, exited_at, unfenced_executor_id
                    FROM job_terminals
                    WHERE job_id = ?1 AND slug = ?2
                    LIMIT 1
                    ",
                    (job_id.as_str(), slug.as_str()),
                )
                .await?
            } else {
                conn.query(
                    "
                    SELECT id, session_id, status, exit_code, exited_at, unfenced_executor_id
                    FROM job_terminals
                    WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2
                    LIMIT 1
                    ",
                    (project_id.as_str(), slug.as_str()),
                )
                .await?
            };
            rows.next()
                .await?
                .map(|row| {
                    Ok(TerminalTargetRow {
                        id: row.text(0)?,
                        session_id: row.text(1)?,
                        status: row.text(2)?,
                        exit_code: row.opt_i64(3)?.map(|code| code as i32),
                        exited_at: row.opt_i64(4)?,
                        unfenced_executor_id: row.opt_text(5)?,
                    })
                })
                .transpose()
        })
    })
    .await
}

pub(crate) async fn remove_exited_terminal(
    orch: &Orchestrator,
    terminal_id: &str,
) -> Result<bool, String> {
    let terminal_id = terminal_id.to_string();
    let identity = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, project_id, slug FROM job_terminals WHERE id = ?1",
            params![terminal_id.as_str()],
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    if let Some((job_id, project_id, slug)) = identity {
        let (_, resource) = terminal_owner_and_resource(
            &orch.db.local,
            job_id.as_deref(),
            project_id.as_deref(),
            &slug,
        )
        .await?;
        reconcile_terminal_exit_wake(orch, &resource.to_uri()).await?;
    }
    let removed = orch
        .db
        .local
        .write(|conn| {
            let terminal_id = terminal_id.clone();
            Box::pin(async move {
                Ok(conn
                    .execute(
                        "DELETE FROM job_terminals WHERE id = ?1 AND status = 'exited'",
                        params![terminal_id.as_str()],
                    )
                    .await?
                    > 0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if removed {
        crate::terminal_host::emit_terminal_change(orch, "delete");
    }
    Ok(removed)
}

pub(crate) fn terminal_session_binding(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<LeaseTerminalBinding, String> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|e| format!("Failed to access sessions: {e}"))?
        .get(session_id)
        .cloned()
        .ok_or_else(|| format!("Terminal session not running: {session_id}"))?;
    let guard = session
        .lock()
        .map_err(|e| format!("Failed to lock terminal session: {e}"))?;
    guard
        .lease
        .clone()
        .ok_or_else(|| "This terminal has no executor process binding".to_string())
}

pub(crate) async fn write_terminal_input_by_session(
    orch: &Orchestrator,
    session_id: &str,
    content: &str,
) -> Result<(), String> {
    let binding = terminal_session_binding(orch, session_id)?;
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::WriteProcessInput {
                fence: binding.fence,
                process_key: binding.process_key,
                process_generation: binding.process_generation,
                data: content.as_bytes().to_vec(),
            },
        )
        .await;
    if matches!(result, ResidencyResult::State { .. }) {
        Ok(())
    } else {
        Err(format!("Failed to write terminal input: {result:?}"))
    }
}

pub(super) fn delivery_completes_a_command(content: &str, submit: bool) -> bool {
    submit || content.contains(['\n', '\r'])
}

async fn align_terminal_before_delivery(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<(), String> {
    let target = terminal_delivery_target(&orch.db.local, session_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Terminal session not found: {session_id}"))?;
    let Some((branch, repo_path)) = target.managed_branch else {
        return Ok(());
    };
    let tip = resolve_terminal_branch_tip(orch, &repo_path, &branch).await?;
    let binding = terminal_session_binding(orch, session_id)?;
    ensure_terminal_checkout_current(orch, &binding.fence, &tip)
        .await
        .map_err(|error| {
            format!(
                "terminal {} was not sent input because its checkout could not be aligned to the \
                 logical head {tip}: {error}",
                target.slug
            )
        })
}

pub(crate) async fn deliver_terminal_input(
    orch: &Orchestrator,
    session_id: &str,
    content: &str,
    submit: bool,
) -> Result<usize, String> {
    if delivery_completes_a_command(content, submit) {
        align_terminal_before_delivery(orch, session_id).await?;
    }
    let to_write = if submit {
        ensure_submitted_line(content)
    } else {
        std::borrow::Cow::Borrowed(content)
    };
    write_terminal_input_by_session(orch, session_id, &to_write).await?;
    Ok(to_write.len())
}

pub async fn append_terminal_input(
    orch: &Orchestrator,
    resource: &CairnResource,
    content: &str,
    submit: bool,
    caller_run_id: Option<&str>,
) -> Result<String, String> {
    let target = resolve_terminal_resource_target(&orch.db.local, resource)
        .await
        .map_err(|e| e.to_string())?;
    let row = lookup_terminal_row_for_target(&orch.db.local, &target)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Terminal not found: {}", target.slug))?;
    if let (Some(_), Some(run_id)) = (&row.unfenced_executor_id, caller_run_id) {
        if super::create::job_id_for_run(&orch.db.local, run_id).await? != target.job_id {
            return Err(format!(
                "Terminal {} runs without a sandbox, so only the agent that owns it can type into it. Nothing was sent.",
                target.slug
            ));
        }
    }

    let written = deliver_terminal_input(orch, &row.session_id, content, submit).await?;

    Ok(format!(
        "Sent {} chars to terminal {}",
        written, target.slug
    ))
}

pub async fn delete_terminal_by_resource(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<String, String> {
    let target = resolve_terminal_resource_target(&orch.db.local, resource)
        .await
        .map_err(|e| e.to_string())?;
    let slug = target.slug.as_str();
    let row = lookup_terminal_row_for_target(&orch.db.local, &target)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Terminal not found: {slug}"))?;

    match row.status.as_str() {
        "running" => match stop_terminal_by_session(orch, &row.session_id).await? {
            StopOutcome::Stopped => Ok(format!(
                "Stopped terminal {slug}; its output stays readable. Delete again to remove it."
            )),
            StopOutcome::AlreadyEnded => Ok(format!(
                "Terminal {slug} had already exited; delete again to remove it."
            )),
        },
        "exited" => {
            if remove_exited_terminal(orch, &row.id).await? {
                Ok(format!(
                    "Removed terminal {slug}{}.",
                    exit_summary(row.exit_code, row.exited_at)
                ))
            } else {
                Err(format!(
                    "Terminal {slug} changed while it was being removed; read it to see its state."
                ))
            }
        }
        "closing" => Ok(format!("Terminal {slug} is already being removed.")),
        "recovering" => {
            crate::terminal_host::close_job_terminal(orch, row.id).await?;
            let remaining = lookup_terminal_row_for_target(&orch.db.local, &target)
                .await
                .map_err(|e| e.to_string())?;
            Ok(match remaining {
                None => format!("Removed terminal {slug}."),
                Some(_) => {
                    format!("Removing terminal {slug}; it completes once its executor reconnects.")
                }
            })
        }
        other => Err(format!("Terminal {slug} is in an unknown state: {other}")),
    }
}

fn exit_summary(exit_code: Option<i32>, exited_at: Option<i64>) -> String {
    let code = exit_code.map(|code| format!(" {code}")).unwrap_or_default();
    let at = exited_at
        .and_then(cairn_core::internal::clock::stamp)
        .map(|stamp| format!(" at {stamp}"))
        .unwrap_or_default();
    format!(" (exited{code}{at})")
}
