use cairn_common::executor_protocol::{
    ResidencyFence, ResidencyOperation, ResidencyResult, ResidentProcessEvent,
    ResidentProcessEventKind, ResidentProcessIoMode, ResidentProcessKind, ResidentProcessSpec,
    ResidentProcessStatus, ResidentPtySize, ResidentStreamFraming, RESIDENT_PROCESS_DEFAULT_SHELL,
    RESIDENT_PROCESS_SHELL_COMMAND_FLAG,
};
use cairn_common::ids;
use cairn_core::internal::fleet::{RelayAuthorityFleetExt as _, ResidencyRoutesFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::execution_outputs::emit_terminal_data;
use cairn_core_base::services::{ensure_submitted_line, OutputRing, PtySession};
use cairn_core_base::storage::{DbResult, LocalDb};
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use super::create::{
    insert_terminal_resource, new_capture, resource_slug, rollback_terminal_creation,
    AgentTerminalCreatedPayload, CreationRollback,
};
use super::finalize::{block_on_background_db, finalize_terminal_session, remove_pty_session};
use super::recovery::{
    executor_lost_notice, exit_disposition, not_restarted_by_policy_reason,
    terminal_restarts_on_loss, terminal_should_recover, terminal_storage_reason, ExitDisposition,
    TerminalCommandMode, RESTART_DID_NOT_HOLD_NOTICE,
};
use super::session::{release_terminal_process, write_terminal_input_by_session};
use super::target::TerminalResourceTarget;
use super::wakes::{ensure_lifetime_subscription, reconcile_exited_terminal_wakes};

#[cfg(test)]
pub(super) const TASK_SPAWN_FILE: &str = file!();

pub(super) struct TerminalSessionParts {
    session: Arc<Mutex<PtySession>>,
    output_buffer: Arc<Mutex<OutputRing>>,
    last_output_at: Arc<Mutex<SystemTime>>,
    output_watchers: Arc<Mutex<Vec<cairn_core_base::services::TerminalOutputWatcher>>>,
    terminal_log: Arc<Mutex<Option<cairn_core_base::execution_outputs::TerminalLog>>>,
}

impl TerminalSessionParts {
    pub(super) fn new(
        _target: &TerminalResourceTarget,
        fence: &ResidencyFence,
        session_id: &str,
        process_generation: u64,
        output_log: Option<cairn_core_base::execution_outputs::TerminalLog>,
    ) -> Self {
        let output_buffer = Arc::new(Mutex::new(OutputRing::default()));
        let last_output_at = Arc::new(Mutex::new(SystemTime::now()));
        let output_watchers = Arc::new(Mutex::new(Vec::new()));
        let terminal_log = Arc::new(Mutex::new(output_log));
        let session = Arc::new(Mutex::new(PtySession {
            master: None,
            writer: None,
            lease: Some(cairn_core_base::services::LeaseTerminalBinding {
                fence: fence.clone(),
                process_key: session_id.to_string(),
                process_generation,
            }),
            child: Box::new(cairn_core_base::services::RemoteTerminalChild),
            output_buffer: Some(output_buffer.clone()),
            is_agent_spawned: true,
            last_output_at: Some(last_output_at.clone()),
            command_state: None,
            output_watchers: Some(output_watchers.clone()),
            output_log: Some(terminal_log.clone()),
        }));
        Self {
            session,
            output_buffer,
            last_output_at,
            output_watchers,
            terminal_log,
        }
    }
}

pub(super) fn insert_terminal_session(
    orch: &Orchestrator,
    session_id: &str,
    parts: &TerminalSessionParts,
) -> Result<(), String> {
    orch.pty_state
        .sessions
        .lock()
        .map(|mut sessions| {
            sessions.insert(session_id.to_string(), parts.session.clone());
        })
        .map_err(|error| error.to_string())
}

pub(super) fn spawn_terminal_heartbeat(
    orch: &Orchestrator,
    session_id: &str,
    fence: &ResidencyFence,
) {
    let heartbeat_orch = orch.clone();
    let heartbeat_session = session_id.to_string();
    let heartbeat_fence = fence.clone();
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        interval.tick().await;
        loop {
            interval.tick().await;
            let still_bound = heartbeat_orch
                .pty_state
                .sessions
                .lock()
                .ok()
                .and_then(|sessions| sessions.get(&heartbeat_session).cloned())
                .and_then(|session| session.lock().ok().and_then(|guard| guard.lease.clone()))
                .is_some_and(|binding| binding.fence == heartbeat_fence);
            if !still_bound {
                break;
            }
            let renewed = heartbeat_orch
                .fleet
                .operate_residency(
                    heartbeat_orch.residency_ports().as_ref(),
                    ResidencyOperation::Renew {
                        fence: heartbeat_fence.clone(),
                    },
                )
                .await;
            if !matches!(renewed, ResidencyResult::State { .. }) {
                tracing::warn!(
                    residency_holder = %heartbeat_fence.holder,
                    result = ?renewed,
                    "terminal lease heartbeat failed"
                );
                break;
            }
        }
    });
}

#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn install_terminal_event_handler(
    orch: &Orchestrator,
    resource: &CairnResource,
    target: &TerminalResourceTarget,
    session_id: &str,
    fence: &ResidencyFence,
    parts: &TerminalSessionParts,
    command: &str,
    stream: cairn_core_base::execution_outputs::StreamLedger,
) -> Result<(), String> {
    let detail_uri = resource.to_uri();
    if let Ok(persisted) = cairn_core::internal::orchestrator::wakes::list_terminal_output_watchers(
        &orch.db.local,
        &detail_uri,
    )
    .await
    {
        if let Ok(mut watchers) = parts.output_watchers.lock() {
            for (subscription_id, job_id, phrase, terminal_uri) in persisted {
                watchers.push(cairn_core_base::services::TerminalOutputWatcher {
                    subscription_id,
                    job_id,
                    phrase,
                    carry: String::new(),
                    terminal_uri,
                });
            }
        }
    }
    let event_orch = orch.clone();
    let event_sid = session_id.to_string();
    let event_fence = fence.clone();
    let event_session = parts.session.clone();
    let event_buffer = parts.output_buffer.clone();
    let event_last = parts.last_output_at.clone();
    let event_watchers = parts.output_watchers.clone();
    let event_log = parts.terminal_log.clone();
    let event_command = command.to_string();
    let event_job = target.job_id.clone();
    let event_process_ref = resource_slug(resource);
    let event_uri = detail_uri.clone();
    let event_policy = target.restart_policy;
    let event_stream = Mutex::new(stream);
    let reports_end = orch.fleet.reports_resident_output_end(&fence.holder);
    let handler = Arc::new(move |event: ResidentProcessEvent| {
        if event.incarnation_id != event_fence.incarnation_id
            || event.cell_epoch != event_fence.cell_epoch
        {
            return;
        }
        let matches = event_session
            .lock()
            .ok()
            .and_then(|s| s.lease.as_ref().map(|l| l.process_generation))
            .is_some_and(|generation| generation == 0 || generation == event.process_generation);
        if !matches {
            return;
        }
        match event.event {
            ResidentProcessEventKind::StorageStopped { evidence } => {
                // WHY: the stop is unverified and the process may still run, so this arm
                // neither finalizes nor releases.
                let reason = terminal_storage_reason(&evidence, false);
                let text = format!("\r\nCairn: {reason}.\r\n");
                emit_terminal_data(
                    &*event_orch.services.emitter,
                    &event_sid,
                    &text,
                    &event_buffer,
                    &event_log,
                );
                cairn_core_base::terminal_wakes::scan_and_route_terminal_output(
                    &cairn_core::attention_host::runtime(&event_orch),
                    &event_watchers,
                    &text,
                );
            }
            ResidentProcessEventKind::Output { sequence, data, .. } => {
                let fresh = cairn_fleet::output_guard::is_released_tail(sequence)
                    || event_stream
                        .lock()
                        .map_or(true, |mut stream| stream.accept(sequence));
                if !fresh || data.is_empty() {
                    return;
                }
                let text = String::from_utf8_lossy(&data).into_owned();
                emit_terminal_data(
                    &*event_orch.services.emitter,
                    &event_sid,
                    &text,
                    &event_buffer,
                    &event_log,
                );
                if let Ok(mut last) = event_last.lock() {
                    *last = SystemTime::now();
                }
                cairn_core_base::terminal_wakes::scan_and_route_terminal_output(
                    &cairn_core::attention_host::runtime(&event_orch),
                    &event_watchers,
                    &text,
                );
            }
            ResidentProcessEventKind::State {
                status:
                    ResidentProcessStatus::Exited {
                        exit_code,
                        executor_lost,
                        evidence,
                        ..
                    },
            } => {
                let executor_lost = executor_lost && evidence.is_none();
                let declined_by_policy = executor_lost && !terminal_restarts_on_loss(event_policy);
                let should_recover = !declined_by_policy
                    && terminal_should_recover(&event_orch.pty_state, executor_lost, &event_uri);
                let fence = should_recover.then(|| {
                    block_on_background_db(crate::terminal_host::mark_terminal_recovering(
                        event_orch.db.local.clone(),
                        event_sid.clone(),
                    ))
                });
                if let Some(Err(error)) = fence.as_ref() {
                    tracing::warn!(
                        session_id = %event_sid, %error,
                        "could not hand a terminal to recovery; leaving its environment held \
                         rather than releasing what a later recovery would need"
                    );
                }
                let restart_did_not_hold = executor_lost && !should_recover && !declined_by_policy;
                match exit_disposition(should_recover, fence) {
                    ExitDisposition::LeaveAlone => return,
                    ExitDisposition::Recover => {
                        let notice = executor_lost_notice(
                            cairn_core::internal::fleet::residency::residency_machine_name(
                                &event_orch,
                                &event.holder,
                            )
                            .as_deref(),
                        );
                        emit_terminal_data(
                            &*event_orch.services.emitter,
                            &event_sid,
                            &notice,
                            &event_buffer,
                            &event_log,
                        );
                        if let Ok(mut handlers) = event_orch.pty_state.lifetime_handlers.lock() {
                            handlers.remove(&(event_fence.holder.storage_key(), event_sid.clone()));
                        }
                        remove_pty_session(&event_orch.pty_state, &event_sid);
                        let _ = event_orch.services.emitter.emit(
                            "db-change",
                            serde_json::json!({"table": "job_terminals", "action": "update"}),
                        );
                        return;
                    }
                    ExitDisposition::Finalize => {}
                }
                let policy_reason = evidence
                    .as_ref()
                    .map(|evidence| terminal_storage_reason(evidence, true))
                    .or_else(|| {
                        declined_by_policy
                            .then(|| not_restarted_by_policy_reason("its executor went away"))
                    });
                if let Some(reason) = policy_reason.as_deref() {
                    let intro = if evidence.is_some() {
                        "Cairn:"
                    } else {
                        "Cairn ended this terminal:"
                    };
                    emit_terminal_data(
                        &*event_orch.services.emitter,
                        &event_sid,
                        &format!("\r\n{intro} {reason}.\r\n"),
                        &event_buffer,
                        &event_log,
                    );
                }
                if restart_did_not_hold {
                    emit_terminal_data(
                        &*event_orch.services.emitter,
                        &event_sid,
                        RESTART_DID_NOT_HOLD_NOTICE,
                        &event_buffer,
                        &event_log,
                    );
                }
                if let Ok(mut handlers) = event_orch.pty_state.lifetime_handlers.lock() {
                    handlers.remove(&(event_fence.holder.storage_key(), event_sid.clone()));
                }
                event_orch.pty_state.forget_terminal_restart(&event_uri);
                let verdict = event_stream
                    .lock()
                    .ok()
                    .map(|stream| stream.verdict(reports_end, executor_lost));
                if let (Some(verdict), Ok(mut log)) = (verdict, event_log.lock()) {
                    if let Some(log) = log.as_mut() {
                        log.settle_stream(verdict);
                    }
                }
                finalize_terminal_session(
                    &event_orch,
                    &event_sid,
                    exit_code,
                    &event_buffer,
                    &event_command,
                    event_job.clone(),
                    &event_process_ref,
                    &event_uri,
                    policy_reason.as_deref(),
                );
                let release_orch = event_orch.clone();
                let release_binding = cairn_core_base::services::LeaseTerminalBinding {
                    fence: event_fence.clone(),
                    process_key: event_sid.clone(),
                    process_generation: event.process_generation,
                };
                cairn_common::task::spawn(async move {
                    if let Err(error) =
                        release_terminal_process(&release_orch, &release_binding).await
                    {
                        tracing::warn!(process_key = %release_binding.process_key, %error, "failed to release settled terminal process");
                    }
                });
            }
            ResidentProcessEventKind::OutputEnded {
                sequence,
                still_open,
            } => {
                let end = if still_open {
                    cairn_core_base::execution_outputs::StreamEnd::StillOpen
                } else {
                    cairn_core_base::execution_outputs::StreamEnd::Closed
                };
                if let Ok(mut stream) = event_stream.lock() {
                    stream.end(sequence, end);
                }
            }
            ResidentProcessEventKind::State { .. } => {}
        }
    });
    orch.pty_state
        .lifetime_handlers
        .lock()
        .map(|mut handlers| {
            handlers.insert(
                (fence.holder.storage_key().clone(), session_id.to_string()),
                handler,
            );
        })
        .map_err(|error| error.to_string())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn spawn_terminal_session(
    orch: &Orchestrator,
    resource: CairnResource,
    target: TerminalResourceTarget,
    command: String,
    description: Option<String>,
    title: Option<String>,
    shell: Option<String>,
    size: ResidentPtySize,
) -> Result<String, String> {
    let command_mode = TerminalCommandMode::for_persisted_row(title.as_deref());
    let fence = target
        .lease
        .clone()
        .ok_or("terminal directory has no residency")?;
    let node_scratch = match target.job_id.as_deref() {
        Some(job_id) => cairn_core::internal::node_scratch::grant_for_run(
            orch,
            target.run_id.as_deref(),
            job_id,
        )
        .await?
        .map(|mut grant| {
            grant.holder_address = Some(resource.to_uri());
            grant
        }),
        None => None,
    };
    let rollback = if target.replaces.is_some() {
        CreationRollback::KeepRow
    } else {
        CreationRollback::DeleteRow
    };
    ensure_lifetime_subscription(orch);

    let session_id = ids::mint_session_id().into_string();
    let parts = TerminalSessionParts::new(&target, &fence, &session_id, 0, None);
    let session = parts.session.clone();
    if let Err(error) = insert_terminal_session(orch, &session_id, &parts) {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(error);
    }

    let own_wake = target.replaces.is_some().then(|| resource.to_uri());
    if let Err(error) = reconcile_exited_terminal_wakes(orch, own_wake.as_deref()).await {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(format!(
            "Could not reconcile previous terminal wake: {error}"
        ));
    }

    // WHY: an executor may report Exited before StartProcess returns, so the row
    // and the event handler exist before the process starts.
    let capture = new_capture(&resource, &target);
    let output_id = match insert_terminal_resource(
        &orch.db.local,
        &target,
        &session_id,
        &command,
        (title.as_deref(), description.as_deref()),
        &capture,
        cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
    )
    .await
    {
        Ok(output_id) => output_id,
        Err(error) => {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(format!("Database error: {error}"));
        }
    };
    if let Some(job_id) = target.job_id.as_deref() {
        cairn_core::execution::resolution_cleanups::note_job_acquisition(&orch.db, job_id).await;
    }
    if let (Some(_), Some(job_id)) = (target.replaces.as_ref(), target.job_id.as_deref()) {
        cairn_core_base::execution_outputs::adopt_legacy_capture(
            &orch.db.local,
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            &cairn_core::scratch::legacy_terminal_log_path(job_id, &target.slug),
            &output_id,
        )
        .await;
    }
    let output_log = cairn_core_base::execution_outputs::TerminalLog::open_registered(
        orch.output_access(),
        &output_id,
        orch.services.emitter.clone(),
    )
    .await;
    if let Ok(mut log) = parts.terminal_log.lock() {
        *log = output_log;
    }
    spawn_terminal_heartbeat(orch, &session_id, &fence);
    if let Err(error) = install_terminal_event_handler(
        orch,
        &resource,
        &target,
        &session_id,
        &fence,
        &parts,
        &command,
        cairn_core_base::execution_outputs::StreamLedger::from_first_chunk(),
    )
    .await
    {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(error);
    }

    let home_uri = match (target.run_id.as_deref(), target.job_id.as_deref()) {
        (Some(run_id), Some(job_id)) => {
            cairn_core::runs::batches::process_env::job_home_uri(orch, run_id, job_id).await
        }
        _ => None,
    };
    let env = terminal_process_env(
        target.run_id.as_deref(),
        home_uri.as_deref(),
        target.branch.as_deref(),
        &session_id,
    );
    let (env, relay) = match cairn_core::internal::fleet::residency::route_resident_callbacks(
        orch,
        &fence.holder,
        &session_id,
        target.job_id.as_deref(),
        target.run_id.as_deref(),
        env,
    ) {
        Ok(routed) => (routed.env, Some(routed.relay)),
        Err(error) => {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(error);
        }
    };
    let checkout_kind = target.checkout_kind();
    let program = shell.unwrap_or_else(|| RESIDENT_PROCESS_DEFAULT_SHELL.to_string());
    let decision = match target.decide_confinement(orch, &command).await {
        Ok(decision) => decision,
        Err(error) => {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(error);
        }
    };
    let allowed = cairn_core::internal::fleet::unfenced::for_resident(
        orch,
        decision.spawns_fenced(),
        checkout_kind,
        &fence.holder,
        target.selector.as_ref(),
    )
    .await;
    let unfenced = match cairn_core::internal::fleet::unfenced::on_landing(
        orch,
        decision.spawns_fenced(),
        allowed.as_ref(),
        &fence.holder,
        &format!("terminal `{}`", target.slug),
    )
    .await
    {
        Ok(unfenced) => unfenced,
        Err(error) => {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(error);
        }
    };
    if let Err(error) = orch
        .db
        .local
        .execute(
            "UPDATE job_terminals SET unfenced_executor_id = ?2 WHERE session_id = ?1",
            params![
                session_id.as_str(),
                unfenced
                    .as_ref()
                    .map(|machine| machine.executor_id.as_str())
            ],
        )
        .await
    {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(format!("Database error: {error}"));
    }
    let decision = match unfenced {
        Some(_) => cairn_core::runs::batches::sandbox_policy::ConfinementDecision::CredentialFloor,
        None => decision,
    };
    let confinement = cairn_core::runs::batches::sandbox_policy::confine_resident(
        orch,
        decision,
        &target.cwd,
        checkout_kind,
        target.run_id.as_deref(),
        (!command.is_empty()).then_some(command.as_str()),
    )
    .await;
    let sandbox_mode = confinement.sandbox_mode(checkout_kind);
    let sandbox_policy = confinement.fenced().map(|(policy, _)| {
        cairn_core::runs::batches::sandbox_policy::resident_sandbox_policy(policy)
    });
    let args = match command_mode {
        TerminalCommandMode::LifetimeProcess if !command.is_empty() => vec![
            RESIDENT_PROCESS_SHELL_COMMAND_FLAG.to_string(),
            command.clone(),
        ],
        _ => Vec::new(),
    };
    let result = orch
        .operate_residency_as(
            ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: session_id.clone(),
                kind: ResidentProcessKind::Terminal {
                    slug: target.slug.clone(),
                },
                reservation: None,
                process: Box::new(ResidentProcessSpec {
                    secret_env: Default::default(),
                    preview: None,
                    stdout_framing: ResidentStreamFraming::Bytes,
                    runtime_packages: Vec::new(),
                    program,
                    args,
                    launch_command: (!command.is_empty()).then_some(command.clone()),
                    cwd: String::new(),
                    cwd_root: cairn_common::executor_protocol::ResidentProcessCwdRoot::Checkout,
                    env,
                    sandbox_mode,
                    sandbox_policy,
                    runtime_assets: Vec::new(),
                    io: ResidentProcessIoMode::Pty { size },
                    node_scratch,
                    relay,
                }),
            },
            target.job_id.clone(),
        )
        .await;
    let ResidencyResult::State { cell } = result else {
        let error = format!("failed to start terminal PTY: {result:?}");
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(error);
    };
    let Some(generation) = cell
        .residency
        .as_ref()
        .and_then(|_| cell.occupancy.processes.get(&session_id))
        .map(|process| process.generation)
    else {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err("terminal PTY start returned no process generation".to_string());
    };
    if let Ok(mut guard) = session.lock() {
        if let Some(binding) = guard.lease.as_mut() {
            binding.process_generation = generation;
        }
    }

    if let Err(error) =
        persist_terminal_process_generation(&orch.db.local, &target, generation).await
    {
        rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
        return Err(format!("Database error: {error}"));
    }
    if matches!(command_mode, TerminalCommandMode::ShellInput) && !command.is_empty() {
        let input = ensure_submitted_line(&command).into_owned();
        if let Err(error) = write_terminal_input_by_session(orch, &session_id, &input).await {
            rollback_terminal_creation(orch, &session_id, &fence, rollback).await;
            return Err(error);
        }
    }

    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": "update"}),
    );
    if let Some(run_id) = target.run_id.clone() {
        let _ = orch.services.emitter.emit(
            "agent-terminal-created",
            serde_json::to_value(AgentTerminalCreatedPayload {
                run_id,
                session_id: session_id.clone(),
                command,
                description,
            })
            .unwrap_or_default(),
        );
    }
    Ok(session_id)
}

fn terminal_process_env(
    run_id: Option<&str>,
    home_uri: Option<&str>,
    managed_branch: Option<&str>,
    session_id: &str,
) -> Vec<(String, String)> {
    let mut env = cairn_core::runs::batches::process_env::placed_process_env(
        run_id,
        home_uri,
        None,
        managed_branch,
        None,
    );
    env.push(("CAIRN_TERMINAL_SESSION_ID".into(), session_id.to_string()));
    env.push(("TERM".into(), "xterm-256color".into()));
    env
}

async fn persist_terminal_process_generation(
    db: &LocalDb,
    target: &TerminalResourceTarget,
    generation: u64,
) -> DbResult<()> {
    let job_id = target.job_id.clone();
    let project_id = target.project_id.clone();
    let slug = target.slug.clone();
    db.write(|conn| {
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let slug = slug.clone();
        Box::pin(async move {
        let updated = if let Some(job_id) = job_id.as_deref() {
            conn.execute(
                "UPDATE job_terminals SET process_generation = ?1 WHERE job_id = ?2 AND slug = ?3",
                params![generation as i64, job_id, slug.as_str()],
            ).await?
        } else {
            conn.execute(
                "UPDATE job_terminals SET process_generation = ?1 WHERE project_id = ?2 AND job_id IS NULL AND slug = ?3",
                params![generation as i64, project_id.as_str(), slug.as_str()],
            ).await?
        };
        if updated != 1 {
            return Err(cairn_core_base::storage::DbError::Row(format!(
                "terminal generation binding disappeared for slug {slug}"
            )));
        }
        Ok(())
        })
    }).await
}
