use cairn_common::executor_protocol::{
    ResidencyFence, ResidencyOperation, ResidencyResult, ResidentProcessStatus, ResidentPtySize,
};
use cairn_core::execution::terminal_refs::TerminalOwner;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

use super::finalize::settle_lost_terminal;
use super::recovery::{
    not_restarted_by_policy_reason, note_terminal_restart, owner_row_scope,
    readopt_terminal_process, settle_terminal_as_lost, terminal_restarts_on_loss, RecoveryRow,
    RestartPolicy, TerminalCommandMode,
};
use super::spawn::spawn_terminal_session;
use super::target::{
    ensure_terminal_checkout_current, materialize_terminal_lease, resolve_job_terminal_tip,
    resolve_terminal_resource_target, terminal_owner_and_resource,
};

pub(super) async fn restart_terminal_process(
    orch: &Orchestrator,
    fence: ResidencyFence,
    slug: &str,
    window_elapsed: bool,
) -> Result<Option<String>, String> {
    let residency_holder = fence.holder.storage_key().clone();
    let incarnation_id = fence.incarnation_id.clone();
    let cell_epoch = fence.cell_epoch;
    let slug = slug.to_string();
    let row = orch
        .db
        .local
        .read(|conn| {
            let residency_holder = residency_holder.clone();
            let slug = slug.clone();
            let incarnation_id = incarnation_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id, project_id, slug, command, title, id, executor_selector,
                                created_by_run_id, restart_policy, session_id, status, process_generation
                 FROM job_terminals
                 WHERE slug = ?2 AND ((residency_holder = ?1 AND residency_incarnation_id = ?3 AND cell_epoch = ?4)
                    OR (status = 'exited'
                        AND ('terminal:' || COALESCE(job_id, project_id)) = ?1))
                 LIMIT 1",
                        (residency_holder.as_str(), slug.as_str(), incarnation_id.as_str(), cell_epoch as i64),
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(format!(
                        "No terminal row is bound to lease {residency_holder}"
                    ))
                })?;
                Ok(RecoveryRow {
                    job_id: row.opt_text(0)?,
                    project_id: row.opt_text(1)?,
                    slug: row.text(2)?,
                    command: row.text(3)?,
                    title: row.opt_text(4)?,
                    id: row.text(5)?,
                    executor_selector: row.opt_text(6)?,
                    created_by_run_id: row.opt_text(7)?,
                    restart_policy: RestartPolicy::from_row(row.opt_text(8)?.as_deref()),
                    session_id: row.text(9)?,
                    status: row.text(10)?,
                    process_generation: row.opt_i64(11)?.map(|generation| generation as u64),
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let terminal_id = row.id.clone();
    let (owner, resource) = terminal_owner_and_resource(
        &orch.db.local,
        row.job_id.as_deref(),
        row.project_id.as_deref(),
        &row.slug,
    )
    .await?;
    let terminal_uri = resource.to_uri();
    let selector = match cairn_core::internal::fleet::residency::resident_selector_from_row(
        row.executor_selector.as_deref(),
    ) {
        Ok(selector) => selector,
        Err(error) => {
            let reason = format!(
                "recovery refused: terminal `{slug}` was not started again because {error}. Nothing was started."
            );
            settle_terminal_as_lost(
                orch,
                &owner,
                &slug,
                &terminal_uri,
                &reason,
                &terminal_id,
                None,
            )
            .await?;
            return Err(reason);
        }
    };
    let mut target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .map_err(|error| error.to_string())?;
    target.selector = selector;
    target.created_by_run_id = row.created_by_run_id.clone();
    target.replaces = Some(terminal_id.clone());
    target.restart_policy = row.restart_policy;
    let title = row.title.clone();
    let command = match TerminalCommandMode::for_persisted_row(title.as_deref()) {
        TerminalCommandMode::ShellInput => String::new(),
        TerminalCommandMode::LifetimeProcess => row.command.clone(),
    };
    let cell = orch.fleet.snapshot().cells.into_iter().find(|cell| {
        cell.cell_epoch == fence.cell_epoch
            && cell.residency.as_ref().is_some_and(|residency| {
                residency.holder == fence.holder && residency.incarnation_id == fence.incarnation_id
            })
    });
    let Some(cell) = cell else {
        if !window_elapsed {
            return Err(
                "terminal lease fence is stale while its executor may still reclaim it".into(),
            );
        }
        if !terminal_restarts_on_loss(row.restart_policy) {
            let reason = not_restarted_by_policy_reason(
                "no executor took its environment back up within the owner-recovery window",
            );
            settle_terminal_as_lost(
                orch,
                &owner,
                &slug,
                &terminal_uri,
                &reason,
                &terminal_id,
                None,
            )
            .await?;
            return Ok(None);
        }
        let (target, landing) = match materialize_terminal_lease(orch, target, &command).await {
            Ok(placed) => placed,
            Err(refusal) => {
                settle_terminal_as_lost(
                    orch,
                    &owner,
                    &slug,
                    &terminal_uri,
                    &format!("recovery refused: {refusal}"),
                    &terminal_id,
                    None,
                )
                .await?;
                return Err(refusal);
            }
        };
        let session_id = restart_spawn_or_settle(
            orch,
            &owner,
            &slug,
            &terminal_uri,
            &terminal_id,
            spawn_terminal_session(
                orch,
                resource,
                target,
                command,
                None,
                title,
                None,
                ResidentPtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .await,
        )
        .await?;
        note_terminal_restart(
            orch,
            &terminal_uri,
            &session_id,
            landing.rehomed_from.as_deref(),
        );
        return Ok(Some(session_id));
    };
    let lease = cell
        .residency
        .as_ref()
        .ok_or("terminal lease has no lifetime state")?;
    if lease.phase == cairn_common::executor_protocol::ResidencyPhase::AwaitingReclaim {
        let reclaimed = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Reclaim {
                    fence: fence.clone(),
                },
            )
            .await;
        if !matches!(reclaimed, ResidencyResult::State { .. }) {
            return Err(format!("failed to reclaim terminal lease: {reclaimed:?}"));
        }
    }
    target.cwd = cell.path;
    target.lease = Some(fence.clone());
    let answer = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Renew {
                fence: fence.clone(),
            },
        )
        .await;
    let observed_here = orch
        .pty_state
        .sessions
        .lock()
        .map(|sessions| sessions.contains_key(&row.session_id))
        .unwrap_or(false);
    match judge_surviving_process(&answer, &row.session_id, row.process_generation) {
        SurvivingProcess::Alive { .. } if observed_here => return Ok(None),
        SurvivingProcess::Alive { generation } => {
            return readopt_terminal_process(orch, resource, target, fence, &row, generation).await;
        }
        SurvivingProcess::Unknown => {
            tracing::info!(
                terminal = %terminal_uri, result = ?answer,
                "terminal executor did not say whether its process survives; asking again next pass"
            );
            return Ok(None);
        }
        SurvivingProcess::Gone => {}
    }
    if !terminal_restarts_on_loss(row.restart_policy) {
        return recover_without_restart(orch, &row, &owner, &terminal_uri, observed_here).await;
    }
    if let Some(tip) = resolve_job_terminal_tip(orch, &target).await? {
        ensure_terminal_checkout_current(orch, &fence, &tip).await?;
    }
    target.lease = Some(fence);
    let session_id = restart_spawn_or_settle(
        orch,
        &owner,
        &slug,
        &terminal_uri,
        &terminal_id,
        spawn_terminal_session(
            orch,
            resource,
            target,
            command,
            None,
            title,
            None,
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await,
    )
    .await?;
    note_terminal_restart(orch, &terminal_uri, &session_id, None);
    Ok(Some(session_id))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SurvivingProcess {
    Alive { generation: u64 },
    Gone,
    Unknown,
}

pub(super) fn judge_surviving_process(
    answer: &ResidencyResult,
    session_id: &str,
    process_generation: Option<u64>,
) -> SurvivingProcess {
    match answer {
        ResidencyResult::State { cell } => match cell.occupancy.processes.get(session_id) {
            Some(process)
                if matches!(
                    process.status,
                    ResidentProcessStatus::Starting | ResidentProcessStatus::Running { .. }
                ) && process_generation.is_none_or(|bound| bound == process.generation) =>
            {
                SurvivingProcess::Alive {
                    generation: process.generation,
                }
            }
            Some(process)
                if process_generation.is_some_and(|bound| bound != process.generation) =>
            {
                // WHY: another generation may still hold this key; starting beside it would
                // run two processes under one terminal, so the answer is Unknown.
                SurvivingProcess::Unknown
            }
            _ => SurvivingProcess::Gone,
        },
        ResidencyResult::Failed {
            kind:
                cairn_common::executor_protocol::ResidencyFailureKind::StaleEpoch
                | cairn_common::executor_protocol::ResidencyFailureKind::NotFound,
            ..
        } => SurvivingProcess::Gone,
        _ => SurvivingProcess::Unknown,
    }
}

async fn recover_without_restart(
    orch: &Orchestrator,
    row: &RecoveryRow,
    owner: &TerminalOwner,
    terminal_uri: &str,
    observed_here: bool,
) -> Result<Option<String>, String> {
    let cause = if row.status == "recovering" && !observed_here {
        "the runner restarted"
    } else {
        "its executor went away"
    };
    let reason = not_restarted_by_policy_reason(cause);
    if observed_here && row.status == "running" {
        settle_lost_terminal(orch, &row.session_id, None, &reason).await?;
    } else {
        settle_terminal_as_lost(orch, owner, &row.slug, terminal_uri, &reason, &row.id, None)
            .await?;
    }
    Ok(None)
}

pub(super) async fn restart_spawn_or_settle(
    orch: &Orchestrator,
    owner: &TerminalOwner,
    slug: &str,
    terminal_uri: &str,
    replaced_row: &str,
    spawned: Result<String, String>,
) -> Result<String, String> {
    let error = match spawned {
        Ok(session_id) => return Ok(session_id),
        Err(error) => error,
    };
    let reason =
        format!("Cairn could not start this terminal again after its executor was lost ({error})");
    let settle = |row: String| {
        let reason = reason.clone();
        async move {
            settle_terminal_as_lost(orch, owner, slug, terminal_uri, &reason, &row, None).await
        }
    };
    let settled = match settle(replaced_row.to_string()).await {
        Ok(false) => match failed_replacement_row(orch, owner, slug, replaced_row).await {
            Ok(Some(row)) => settle(row).await,
            Ok(None) => Ok(false),
            Err(error) => Err(error),
        },
        other => other,
    };
    if let Err(settle_error) = settled {
        tracing::warn!(%terminal_uri, %settle_error, "could not settle a terminal recovery failed to restart");
    }
    Err(error)
}

async fn failed_replacement_row(
    orch: &Orchestrator,
    owner: &TerminalOwner,
    slug: &str,
    replaced_row: &str,
) -> Result<Option<String>, String> {
    let owner = owner.clone();
    let slug = slug.to_string();
    let replaced_row = replaced_row.to_string();
    let holder = orch
        .db
        .local
        .read(|conn| {
            let owner = owner.clone();
            let slug = slug.clone();
            let replaced_row = replaced_row.clone();
            Box::pin(async move {
                let (scope, scope_id) = owner_row_scope(&owner);
                let mut rows = conn
                    .query(
                        format!(
                            "SELECT id, session_id FROM job_terminals
                              WHERE {scope} AND slug = ?2 AND id != ?3
                              LIMIT 1"
                        ),
                        (scope_id, slug.as_str(), replaced_row.as_str()),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.text(1)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((id, session_id)) = holder else {
        return Ok(None);
    };
    // WHY: another restart registers its session before inserting its row, so a live
    // session here is a replacement still starting, not this failure's leftover.
    let live = orch
        .pty_state
        .sessions
        .lock()
        .map(|sessions| sessions.contains_key(&session_id))
        .unwrap_or(true);
    Ok((!live).then_some(id))
}
