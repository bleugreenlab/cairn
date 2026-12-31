use super::*;

fn agy_source_refused(
    orch: &Orchestrator,
    hold: &ProviderLimitHold,
    project_id: Option<&str>,
    model: Option<&str>,
    source: &str,
    now: i64,
) -> bool {
    if hold.account_id.as_deref() != Some(source) {
        return false;
    }
    if hold.boundary_account_id.as_deref() == Some(source)
        && hold.retry_not_before.is_some_and(|at| at > now)
    {
        return true;
    }
    if hold.resume_gate.as_deref() != Some(RESUME_GATE_UNDECLARED_RESET) {
        return false;
    }
    !orch
        .provider_metadata()
        .ok()
        .flatten()
        .is_some_and(|store| {
            store.routed_account_is_available(
                crate::credentials::RoutedProvider::Agy,
                project_id,
                source,
                model,
                now,
            ) && store.accounts.iter().any(|account| {
                account.id == source
                    && account.health.as_ref().is_some_and(|health| {
                        newer_positive_quota(health, hold.created_at, model, now)
                    })
            })
        })
}

fn newer_positive_quota(
    health: &crate::credentials::ProviderAccountHealth,
    refused_at: i64,
    model: Option<&str>,
    now: i64,
) -> bool {
    let Some(measured_at) = health.windows_captured_at.filter(|at| *at > refused_at) else {
        return false;
    };
    let mut windows = health
        .windows
        .iter()
        .filter(|window| window.is_live_at(measured_at, now) && window.matches_model(model))
        .peekable();
    windows.peek().is_some()
        && windows
            .all(|window| window.remaining_percent.is_finite() && window.remaining_percent > 0.0)
}

#[doc(hidden)]
pub async fn agy_successor_source_refused(
    orch: &Orchestrator,
    db: &LocalDb,
    turn: &str,
    project_id: Option<&str>,
    model: Option<&str>,
    source: &str,
    now: i64,
) -> Result<bool, String> {
    let hold = db
        .query_opt(
            format!(
                "SELECT {COLUMNS} FROM provider_limit_holds
                 WHERE turn_id=(SELECT predecessor_id FROM turns WHERE id=?1)
                   AND state='resolved' AND kind='yield' AND backend='agy'
                   AND account_id=?2
                 ORDER BY resolved_at DESC LIMIT 1"
            ),
            (turn.to_owned(), source.to_owned()),
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(hold.is_some_and(|hold| agy_source_refused(orch, &hold, project_id, model, source, now)))
}

async fn sign_ins_unreadable(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    let waits = hold.waits_for_sign_ins() || hold.recovers_pooled_session();
    let account = db
        .query_opt(
            "SELECT s.account_id FROM jobs j JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            (hold.job_id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    let account = hold.login_account_id.clone().or(account);
    let (probe, backend) = (orch.clone(), hold.backend.clone());
    let unavailable = tokio::task::spawn_blocking(move || {
        if waits {
            probe.sign_ins_unavailable(&backend, account.as_deref())
        } else {
            probe.provider_metadata().err()
        }
    })
    .await
    .map_err(|error| format!("sign-in probe for hold {} failed: {error}", hold.id))?;
    if let Some(reason) = unavailable {
        log::info!(
            "hold {} waits: sign-ins cannot be read yet: {reason}",
            hold.id
        );
        if hold.recovers_pooled_session() {
            crate::orchestrator::wakes::rest_recovery_on_sign_ins(db, &hold.id).await?;
        }
        let reset = hold.retry_not_before.filter(|at| *at > now);
        let boundary = reset.and(hold.boundary_account_id.clone());
        let at = match hold.kind {
            HoldKind::Yield => reset.or(Some(now + SUPPLY_RECHECK_SECS)),
            HoldKind::Launch | HoldKind::Resume => reset,
        };
        rearm(db, hold, at, boundary, None, now).await?;
        return Ok(true);
    }
    // WHY: from here on, whatever still refuses the hold is not the sign-ins, so it stops saying so.
    if let Some(model) = hold.subject.as_deref().and_then(|subject| {
        sign_in_wait_model_ref(subject).or_else(|| pooled_recovery_model_ref(subject))
    }) {
        db.execute(
            "UPDATE provider_limit_holds SET subject=?2, observed_text=NULL
              WHERE id=?1 AND state='active'",
            params![hold.id.as_str(), model],
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    Ok(false)
}

#[doc(hidden)]
pub async fn hold_can_launch(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    now: i64,
) -> Result<bool, String> {
    if let Some((thread, key)) = hold.subject.as_deref().and_then(|subject| {
        subject
            .strip_prefix(THREAD_OWNERSHIP_HOLD_PREFIX)?
            .split_once('/')
    }) {
        if !orch.codex_pool.can_place_resume(key, thread) {
            rearm(
                db,
                hold,
                Some(now + crate::backends::codex::pool::SWEEP_INTERVAL.as_secs() as i64),
                None,
                None,
                now,
            )
            .await?;
            return Ok(false);
        }
        return Ok(true);
    }
    if sign_ins_unreadable(orch, db, hold, now).await? {
        return Ok(false);
    }
    if hold.kind == HoldKind::Launch {
        let probe_orch = orch.clone();
        let job = hold.job_id.clone();
        let probe = tokio::task::spawn_blocking(move || {
            crate::execution::jobs::probe_launch(&probe_orch, &job)
        })
        .await
        .map_err(|error| format!("supply probe for hold {} failed: {error}", hold.id))??;
        return match probe.supply {
            None if match probe.backend.as_deref() {
                Some(backend) => provider_left_empty(orch, db, hold, backend).await?,
                None => false,
            } =>
            {
                rearm(db, hold, None, None, None, now).await?;
                Ok(false)
            }
            None => Ok(true),
            Some(refusal) => {
                rearm(
                    db,
                    hold,
                    refusal.retry_at,
                    refusal.retry_account,
                    Some(refusal.reason),
                    now,
                )
                .await?;
                Ok(false)
            }
        };
    }
    use crate::credentials::{RoutedAvailability, RoutedProvider};
    let Some(provider) = RoutedProvider::for_backend(&hold.backend) else {
        return Ok(true);
    };
    if provider != RoutedProvider::Agy && provider_left_empty(orch, db, hold, &hold.backend).await?
    {
        rearm(db, hold, None, None, None, now).await?;
        return Ok(false);
    }
    if let Some(reason) =
        crate::orchestrator::models::managed_cli_backend(&hold.backend).and_then(|cli| {
            cli.tool(&orch.models_runtime().managed)
                .integration_update_reason()
        })
    {
        let reset = hold.retry_not_before.filter(|at| {
            *at > now || (provider == RoutedProvider::Agy && hold.kind == HoldKind::Yield)
        });
        let boundary = reset.and(hold.boundary_account_id.clone());
        rearm(db, hold, reset, boundary, Some(reason), now).await?;
        return Ok(false);
    }
    let job = hold.job_id.clone();
    let Some((project_id, model, pinned, conversation)) = db
        .query_opt(
            "SELECT COALESCE(j.project_id, i.project_id), j.model, s.account_id, s.backend_id FROM jobs j
               LEFT JOIN issues i ON i.id = j.issue_id
               LEFT JOIN sessions s ON s.id = j.current_session_id
              WHERE j.id = ?1",
            (job,),
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(true);
    };
    let snapshot =
        crate::orchestrator::session::snapshot_account_override_for_job(orch, &hold.job_id)?;
    if provider == RoutedProvider::Agy {
        let policy = crate::orchestrator::session::AccountPolicy::resolve(
            orch,
            provider,
            project_id.as_deref(),
            snapshot.as_deref(),
        );
        let legacy = pinned.is_none() && conversation.as_deref().is_some_and(|id| !id.is_empty());
        if pinned.is_some() || legacy {
            let source_refused = pinned.as_deref().is_some_and(|source| {
                agy_source_refused(
                    orch,
                    hold,
                    project_id.as_deref(),
                    model.as_deref(),
                    source,
                    now,
                )
            });
            use crate::orchestrator::session::{agy_residence, AgyConversation, AgyResidence};
            let lives_here = crate::backends::agy::agy_conversation_is_here(
                orch,
                db,
                "",
                conversation.as_deref(),
                pinned.as_deref(),
            )
            .await?;
            match agy_residence(
                orch,
                &hold.job_id,
                project_id.as_deref(),
                model.as_deref(),
                AgyConversation {
                    account: pinned.as_deref(),
                    refused: source_refused,
                    lives_here,
                },
                now,
            )? {
                AgyResidence::Resume if legacy && hold.kind == HoldKind::Yield => {
                    return Ok(
                        hold.is_queue_held() || hold.retry_not_before.is_some_and(|at| at <= now)
                    );
                }
                AgyResidence::Resume | AgyResidence::Replace(_) => return Ok(true),
                AgyResidence::Wait => {
                    let future = hold.retry_not_before.filter(|at| *at > now);
                    if hold.is_queue_held() || future.is_none() {
                        let boundary = future.and(hold.boundary_account_id.clone());
                        rearm(db, hold, future, boundary, None, now).await?;
                    }
                    return Ok(false);
                }
            }
        }
        let account = policy.explicit_id();
        let availability = orch.routed_availability(
            provider,
            project_id.as_deref(),
            account,
            model.as_deref(),
            now,
        );
        match availability {
            RoutedAvailability::Now(id)
                if !(hold.retry_not_before.is_some_and(|at| at > now)
                    && hold.boundary_account_id.as_deref() == Some(id.as_str())) =>
            {
                return Ok(true)
            }
            RoutedAvailability::At(at, id) if at > now => {
                rearm(db, hold, Some(at), Some(id), None, now).await?;
            }
            _ if hold.retry_not_before.is_none_or(|at| at <= now) => {
                rearm(db, hold, None, None, None, now).await?;
            }
            _ => {}
        }
        return Ok(false);
    }
    if crate::orchestrator::session::routed_session_can_launch(
        orch,
        provider,
        pinned.as_deref(),
        project_id.as_deref(),
        model.as_deref(),
        snapshot.as_deref(),
    ) {
        return Ok(true);
    }
    let policy = crate::orchestrator::session::AccountPolicy::resolve(
        orch,
        provider,
        project_id.as_deref(),
        snapshot.as_deref(),
    );
    let (at, account) = match orch.routed_availability(
        provider,
        project_id.as_deref(),
        policy.explicit_id(),
        model.as_deref(),
        now,
    ) {
        RoutedAvailability::Now(_) | RoutedAvailability::NoCandidates => return Ok(true),
        RoutedAvailability::At(at, _) if at <= now => return Ok(true),
        RoutedAvailability::At(at, account) => (Some(at), Some(account)),
        RoutedAvailability::Unknown | RoutedAvailability::Unreadable => (None, None),
    };
    let account = account.filter(|account| hold.account_id.as_deref() != Some(account.as_str()));
    rearm(db, hold, at, account, None, now).await?;
    Ok(false)
}

#[doc(hidden)]
pub async fn provider_left_empty(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
    backend: &str,
) -> Result<bool, String> {
    let Some(provider) = crate::credentials::RoutedProvider::for_backend(backend) else {
        return Ok(false);
    };
    let store = orch.provider_metadata()?;
    let project_id = db
        .query_opt(
            "SELECT COALESCE(j.project_id, i.project_id) FROM jobs j
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE j.id = ?1",
            (hold.job_id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    let snapshot =
        crate::orchestrator::session::snapshot_account_override_for_job(orch, &hold.job_id)?;
    let policy = crate::orchestrator::session::AccountPolicy::resolve(
        orch,
        provider,
        project_id.as_deref(),
        snapshot.as_deref(),
    );
    Ok(
        crate::orchestrator::session::provider_has_no_account_in_scope(
            store.as_ref(),
            provider,
            project_id.as_deref(),
            policy.explicit_id(),
        ),
    )
}
