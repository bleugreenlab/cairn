use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::execution_outputs::emit_terminal_data;
use cairn_core_base::services::OutputRing;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use serde::Serialize;
use std::sync::{Arc, Mutex};

use super::create::resource_slug;
use super::target::{terminal_resource_for_job, terminal_resource_for_project};

pub(super) async fn finalize_lost_capture(orch: &Orchestrator, terminal_id: &str, reason: &str) {
    let end = cairn_core_base::execution_outputs::CaptureEnd {
        exit_code: None,
        exit_reason: Some(reason.to_string()),
        summary: None,
    };
    if let Err(error) = cairn_core_base::execution_outputs::finalize_terminal(
        &orch.db.local,
        &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        terminal_id,
        None,
        end,
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        tracing::warn!(%terminal_id, %error, "could not finalize a lost terminal's capture");
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PtyExitPayload {
    pub session_id: String,
    pub exit_code: Option<i32>,
}

pub(super) fn block_on_background_db<T, F>(fut: F) -> DbResult<T>
where
    T: Send,
    F: std::future::Future<Output = DbResult<T>> + Send,
{
    // WHY: lifetime events arrive on the runner's Tokio transport, where a nested
    // runtime panics, so the database work runs on a separate thread.
    cairn_core_base::storage::run_db_blocking(move || async move { Ok(fut.await) }).unwrap_or_else(
        |error| {
            Err(cairn_core_base::storage::DbError::internal(format!(
                "terminal finalizer: {error}"
            )))
        },
    )
}

struct TerminalExitContext {
    exit_reason: Option<String>,
    created_at: Option<i64>,
    injection: Option<(String, i32)>,
}

async fn mark_terminal_exited_and_load_context(
    db: Arc<LocalDb>,
    terminal_session_id: String,
    job_id: Option<String>,
    exit_code: Option<i32>,
    output_tail: Option<String>,
    exit_reason: Option<String>,
) -> DbResult<Option<TerminalExitContext>> {
    db.write(|conn| {
        let terminal_session_id = terminal_session_id.clone();
        let job_id = job_id.clone();
        let output_tail = output_tail.clone();
        let exit_reason = exit_reason.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            let transitioned = conn
                .execute(
                    "UPDATE job_terminals
                 SET status = 'exited', exit_code = ?2, exited_at = ?3, output_tail = ?4,
                     exit_reason = COALESCE(exit_reason, ?5)
                 WHERE session_id = ?1 AND status = 'running'",
                    params![
                        terminal_session_id.as_str(),
                        exit_code.map(|code| code as i64),
                        now,
                        output_tail.as_deref(),
                        exit_reason.as_deref()
                    ],
                )
                .await?;
            if transitioned == 0 {
                return Ok(None);
            }

            let mut rows = conn
                .query(
                    "SELECT created_at, exit_reason FROM job_terminals WHERE session_id = ?1 LIMIT 1",
                    params![terminal_session_id.as_str()],
                )
                .await?;
            let row = rows.next().await?;
            let created_at = row.as_ref().map(|row| row.i64(0)).transpose()?;
            let exit_reason = row.as_ref().map(|row| row.opt_text(1)).transpose()?.flatten();
            drop(rows);

            let injection = match (job_id, exit_code.filter(|code| *code != 0)) {
                (Some(job_id), Some(code)) => {
                    let mut rows = conn
                        .query(
                            "SELECT current_session_id FROM jobs WHERE id = ?1 LIMIT 1",
                            params![job_id.as_str()],
                        )
                        .await?;
                    rows.next()
                        .await?
                        .map(|row| row.opt_text(0))
                        .transpose()?
                        .flatten()
                        .map(|session_id| (session_id, code))
                }
                _ => None,
            };

            Ok(Some(TerminalExitContext {
                exit_reason,
                created_at,
                injection,
            }))
        })
    })
    .await
}

fn capture_output_tail(buffer: &Arc<Mutex<OutputRing>>) -> Option<String> {
    let bytes: Vec<u8> = buffer
        .lock()
        .map(|b| b.iter().copied().collect())
        .unwrap_or_default();
    if bytes.is_empty() {
        return None;
    }
    let text = String::from_utf8_lossy(&bytes);
    let chars: Vec<char> = text.chars().collect();
    let start = chars.len().saturating_sub(2000);
    let tail: String = chars[start..].iter().collect();
    if tail.trim().is_empty() {
        None
    } else {
        Some(tail)
    }
}

pub(super) fn remove_pty_session(
    pty_state: &cairn_core_base::services::PtyState,
    session_id: &str,
) {
    if let Ok(mut sessions) = pty_state.sessions.lock() {
        sessions.remove(session_id);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn finalize_terminal_session(
    orch: &Orchestrator,
    session_id: &str,
    exit_code: Option<i32>,
    buffer: &Arc<Mutex<OutputRing>>,
    command: &str,
    job_id: Option<String>,
    process_ref: &str,
    detail_uri: &str,
    exit_reason: Option<&str>,
) -> bool {
    let output_tail = capture_output_tail(buffer);

    let record = match block_on_background_db(finalize_session_capture(
        orch.db.local.clone(),
        cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        session_id.to_string(),
        live_capture(orch, session_id),
        exit_code,
        exit_reason.map(ToOwned::to_owned),
    )) {
        Ok(record) => record,
        Err(error) => {
            log::warn!("failed to finalize the capture of {process_ref}: {error}");
            None
        }
    };

    let context = match block_on_background_db(mark_terminal_exited_and_load_context(
        orch.db.local.clone(),
        session_id.to_string(),
        job_id,
        exit_code,
        output_tail.clone(),
        exit_reason.map(ToOwned::to_owned),
    )) {
        Ok(context) => context,
        Err(error) => {
            log::warn!("failed to mark terminal exited for {process_ref}: {error}");
            None
        }
    };
    if context.is_none() && record.is_none() {
        remove_pty_session(&orch.pty_state, session_id);
        return false;
    }

    let _ = orch.services.emitter.emit(
        "pty-exit",
        serde_json::to_value(PtyExitPayload {
            session_id: session_id.to_string(),
            exit_code,
        })
        .unwrap_or_default(),
    );

    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": "update"}),
    );

    let exit_reason = context
        .as_ref()
        .and_then(|context| context.exit_reason.as_deref())
        .or(exit_reason);
    let runtime_secs = context
        .as_ref()
        .and_then(|context| context.created_at)
        .or_else(|| record.as_ref().map(|record| record.created_at))
        .map(|created| (chrono::Utc::now().timestamp() - created).max(0));
    let retained = record
        .as_ref()
        .map(cairn_core_base::execution_outputs::RetainedNotice::from);

    if let Err(error) = cairn_core_base::terminal_wakes::route_terminal_exit(
        &cairn_core::attention_host::runtime(orch),
        process_ref,
        detail_uri,
        exit_code,
        runtime_secs,
        output_tail.as_deref(),
        exit_reason,
        retained.as_ref(),
    ) {
        log::warn!("failed to route terminal-exit wake for {process_ref}: {error}");
    }

    if let Some((injection_session_id, code)) = context.and_then(|context| context.injection) {
        send_terminal_exit_context(
            orch,
            &injection_session_id,
            session_id,
            code,
            buffer,
            command,
        );
    }

    remove_pty_session(&orch.pty_state, session_id);
    true
}

pub(super) struct LiveCapture {
    terminal_id: String,
    pub(super) id: String,
    summary: cairn_core_base::execution_outputs::CaptureSummary,
}

pub(super) fn live_capture(orch: &Orchestrator, session_id: &str) -> Option<LiveCapture> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .ok()?
        .get(session_id)?
        .clone();
    let log = session.lock().ok()?.output_log.clone()?;
    let mut guard = log.lock().ok()?;
    let log = guard.as_mut()?;
    log.flush();
    Some(LiveCapture {
        terminal_id: log.terminal_id()?.to_owned(),
        id: log.output_id().to_owned(),
        summary: log.summary(),
    })
}

pub async fn finalize_exited_terminal_capture(
    orch: &Orchestrator,
    session_id: &str,
) -> Result<Option<String>, String> {
    let exit = orch
        .db
        .local
        .query_opt(
            "SELECT exit_code,exit_reason,exited_at FROM job_terminals
         WHERE session_id=?1 AND status='exited'",
            (session_id.to_string(),),
            |row| Ok((row.opt_i64(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Terminal {session_id} has no confirmed exit"))?;
    let Some(mut record) =
        cairn_core_base::execution_outputs::load_for_session(&orch.db.local, session_id)
            .await
            .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    if record.is_capturing() {
        let summary = live_capture(orch, session_id)
            .filter(|live| live.id == record.id)
            .map(|live| live.summary);
        if let Some(finalized) = cairn_core_base::execution_outputs::finalize_terminal(
            &orch.db.local,
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            record
                .terminal_id
                .as_deref()
                .expect("capture loaded by terminal session"),
            Some(&record.id),
            cairn_core_base::execution_outputs::CaptureEnd {
                exit_code: exit.0.map(|code| code as i32),
                exit_reason: exit.1,
                summary,
            },
            exit.2.unwrap_or_else(|| chrono::Utc::now().timestamp()),
        )
        .await
        .map_err(|error| error.to_string())?
        {
            record = finalized;
        } else {
            record = cairn_core_base::execution_outputs::load(&orch.db.local, &record.id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| {
                    "Retained terminal output disappeared during finalization".to_string()
                })?;
        }
    }
    if record.is_capturing() {
        return Err(format!(
            "Terminal output {} is still awaiting finalization",
            record.retained_uri()
        ));
    }
    Ok(record.disclosure())
}

pub(super) async fn finalize_session_capture(
    db: Arc<LocalDb>,
    roots: cairn_core_base::execution_outputs::CaptureRoots,
    session_id: String,
    live: Option<LiveCapture>,
    exit_code: Option<i32>,
    exit_reason: Option<String>,
) -> DbResult<Option<cairn_core_base::execution_outputs::OutputRecord>> {
    let (terminal_id, id, summary) = if let Some(live) = live {
        (live.terminal_id, live.id, Some(live.summary))
    } else {
        let Some(record) =
            cairn_core_base::execution_outputs::load_for_session(&db, &session_id).await?
        else {
            return Ok(None);
        };
        let Some(terminal_id) = record.terminal_id else {
            return Ok(None);
        };
        (terminal_id, record.id, None)
    };
    let exit_reason = db
        .query_opt(
            "SELECT exit_reason FROM job_terminals WHERE session_id=?1",
            (session_id,),
            |row| row.opt_text(0),
        )
        .await?
        .flatten()
        .or(exit_reason);
    let end = cairn_core_base::execution_outputs::CaptureEnd {
        exit_code,
        exit_reason,
        summary,
    };
    cairn_core_base::execution_outputs::finalize_terminal(
        &db,
        &roots,
        &terminal_id,
        Some(&id),
        end,
        chrono::Utc::now().timestamp(),
    )
    .await
}

pub(crate) async fn settle_lost_terminal(
    orch: &Orchestrator,
    session_id: &str,
    exit_code: Option<i32>,
    reason: &str,
) -> Result<bool, String> {
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, project_id, slug, command, residency_holder
             FROM job_terminals WHERE session_id = ?1 AND status = 'running'",
            params![session_id.to_string()],
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((job_id, project_id, slug, command, residency_holder)) = row else {
        return Ok(false);
    };
    let resource = match (job_id.as_deref(), project_id.as_deref()) {
        (Some(job_id), _) => terminal_resource_for_job(&orch.db.local, job_id, slug.clone()).await,
        (None, Some(project_id)) => {
            terminal_resource_for_project(&orch.db.local, project_id, slug.clone()).await
        }
        (None, None) => Err("terminal row names neither a job nor a project".into()),
    };
    let (process_ref, detail_uri) = match resource {
        Ok(resource) => (resource_slug(&resource), resource.to_uri()),
        Err(error) => {
            tracing::warn!(%session_id, %error, "settling a lost terminal whose owner no longer resolves");
            (slug.clone(), String::new())
        }
    };

    let transcript = orch
        .pty_state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(session_id).cloned())
        .and_then(|session| {
            let session = session.lock().ok()?;
            Some((session.output_buffer.clone()?, session.output_log.clone()?))
        });
    let buffer = match transcript {
        Some((buffer, log)) => {
            emit_terminal_data(
                &*orch.services.emitter,
                session_id,
                &format!("\r\nCairn ended this terminal: {reason}.\r\n"),
                &buffer,
                &log,
            );
            buffer
        }
        None => Arc::new(Mutex::new(OutputRing::default())),
    };
    if let Some(holder) = residency_holder {
        if let Ok(mut handlers) = orch.pty_state.lifetime_handlers.lock() {
            handlers.remove(&(holder, session_id.to_string()));
        }
    }
    orch.pty_state.forget_terminal_restart(&detail_uri);

    let finalize_orch = orch.clone();
    let session_id = session_id.to_string();
    let reason = reason.to_string();
    tokio::task::spawn_blocking(move || {
        finalize_terminal_session(
            &finalize_orch,
            &session_id,
            exit_code,
            &buffer,
            &command,
            job_id,
            &process_ref,
            &detail_uri,
            Some(&reason),
        )
    })
    .await
    .map_err(|error| format!("terminal settle task failed: {error}"))
}

fn send_terminal_exit_context(
    orch: &Orchestrator,
    session_id: &str,
    _terminal_session_id: &str,
    exit_code: i32,
    buffer: &Arc<Mutex<OutputRing>>,
    command: &str,
) {
    let output = {
        let buf_guard = buffer.lock().unwrap();
        let bytes: Vec<u8> = buf_guard.iter().copied().collect();
        String::from_utf8_lossy(&bytes).to_string()
    };

    let cmd_display: String = command.chars().take(100).collect();
    let truncated_output: String = output.chars().take(2000).collect();

    let content = format!(
        "[Terminal Update] Background command '{}' exited with code {}:\n```\n{}\n```",
        cmd_display, exit_code, truncated_output
    );

    let process_state = orch.process_state.clone();

    let run_id = match process_state.find_process_by_session(session_id) {
        Some(rid) => rid,
        None => {
            log::info!(
                "No active process for session {}, skipping terminal context",
                &session_id[..8.min(session_id.len())]
            );
            return;
        }
    };

    if cairn_core::internal::backends::run_takes_input_only_between_turns(&process_state, &run_id) {
        log::info!(
            "Run {run_id} takes input only between turns; not writing the terminal update to it"
        );
        return;
    }

    match cairn_core::internal::backends::stdin::send_user_message(
        &process_state,
        &run_id,
        &cairn_core::internal::agent_process::stdin::MessageContent::text(&content),
        session_id,
        None,
        cairn_models::interface::session::InputAuthor::Cairn,
    ) {
        Ok(()) => {
            log::info!(
                "Sent terminal context to session {}: command='{}' exit_code={}",
                &session_id[..8.min(session_id.len())],
                cmd_display,
                exit_code
            );
        }
        Err(e) => {
            log::warn!("Failed to send terminal context: {}", e);
        }
    }
}
