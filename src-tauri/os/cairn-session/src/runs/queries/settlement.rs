use cairn_db::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;
use cairn_domain::{CodexRetryTerminal, TurnEndReason};

pub const ORPHAN_REAPED_EXIT_REASON: &str = "orphan_reaped";

pub const CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON: &str = "codex_handoff_unconfirmed";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StaleRunSettlement {
    HostRestart,
    Reaped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettledTurnOutcome {
    HandedOff,
    Interrupted,
    Cancelled,
    Failed,
    YieldedForHeldCall,
    ReturnedToWait,
    OrphanedPending,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettledTurn {
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub turn_id: String,
    pub outcome: SettledTurnOutcome,
}

pub async fn settle_stale_run(
    conn: &TrackedConnection,
    run_id: &str,
    exit_reason: &str,
    settlement: StaleRunSettlement,
    now: i64,
) -> DbResult<Option<Vec<SettledTurn>>> {
    let (status, exit_reason) = match recorded_end_for_run(conn, run_id).await? {
        Some(RecordedEnd::RetryTerminal(reason)) => ("crashed", reason.exit_reason()),
        Some(RecordedEnd::HandedOff) => ("exited", CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON),
        None => ("crashed", exit_reason),
    };
    let updated = conn
        .execute(
            "UPDATE runs
             SET status = ?5,
                 exit_reason = ?1,
                 exited_at = ?2,
                 updated_at = ?3
             WHERE id = ?4
               AND status IN ('starting', 'live')",
            params![exit_reason, now, now, run_id, status],
        )
        .await?;
    if updated == 0 {
        return Ok(None);
    }
    if let Some(withdrawn) = cairn_db::storage::withdraw_queued_ordinary_admission(
        conn,
        run_id,
        &format!("run settled as stale ({exit_reason})"),
        now,
    )
    .await?
    {
        cairn_attention::push::return_withdrawn_delivery_conn(conn, &withdrawn).await;
    }
    cairn_db::storage::withdraw_queued_call_admission(
        conn,
        run_id,
        &format!("run settled as stale ({exit_reason})"),
        now,
    )
    .await?;

    Ok(Some(
        settle_stranded_turns(conn, run_id, settlement, now).await?,
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecordedEnd {
    RetryTerminal(CodexRetryTerminal),
    HandedOff,
}

async fn recorded_end_for_run(
    conn: &TrackedConnection,
    run_id: &str,
) -> DbResult<Option<RecordedEnd>> {
    let mut rows = conn
        .query("SELECT exit_reason FROM runs WHERE id = ?1", (run_id,))
        .await?;
    let reason = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    Ok(reason.as_deref().and_then(|reason| {
        if reason == CODEX_HANDOFF_UNCONFIRMED_EXIT_REASON {
            return Some(RecordedEnd::HandedOff);
        }
        CodexRetryTerminal::from_exit_reason(reason).map(RecordedEnd::RetryTerminal)
    }))
}

async fn release_unstarted_turn(
    conn: &TrackedConnection,
    turn_id: &str,
    now: i64,
) -> DbResult<bool> {
    let released = conn
        .execute(
            "UPDATE turns SET run_id = NULL, updated_at = ?2
             WHERE id = ?1 AND state = 'pending'
               AND NOT EXISTS (
                   SELECT 1 FROM runs r WHERE r.id = turns.run_id AND r.started_at IS NOT NULL
               )",
            params![turn_id, now],
        )
        .await?;
    if released == 0 {
        return Ok(false);
    }
    {
        use cairn_db::stored_status::notifications as stored;
        let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator).await?;
    }
    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
        conn,
        turn_id,
        cairn_db::stored_status::jobs::HeadTurn::Running,
        now,
    )
    .await?;
    return_unsent_input(
        conn,
        turn_id,
        cairn_attention::push::TurnDelivery::NeverSent,
    )
    .await;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(true)
}

pub async fn release_turn_of_stale_run(
    conn: &TrackedConnection,
    turn_id: &str,
    run_id: &str,
    now: i64,
) -> DbResult<bool> {
    if recorded_end_for_run(conn, run_id).await?.is_some() {
        return Ok(false);
    }
    let mut rows = conn
        .query(
            "SELECT 1 FROM turns WHERE id = ?1 AND run_id = ?2",
            params![turn_id, run_id],
        )
        .await?;
    let bound = rows.next().await?.is_some();
    drop(rows);
    Ok(bound && release_unstarted_turn(conn, turn_id, now).await?)
}

pub(super) async fn return_turn_to_wait(
    conn: &TrackedConnection,
    turn_id: &str,
    now: i64,
) -> DbResult<bool> {
    // WHY: a wait reads `resolved` once its launch is handed over, which for a start deferred in
    // memory leaves nothing durable. A hold on the job owns such a turn itself.
    let mut rows = conn
        .query(
            "SELECT w.id, w.state, w.kind, w.job_id
             FROM turns t
             JOIN agent_waits w ON w.predecessor_turn_id = t.predecessor_id
             WHERE t.id = ?1 AND t.start_reason = 'wait_resolved' AND w.job_id = t.job_id
               AND (w.state = 'resolving'
                    OR (w.state = 'resolved' AND w.successor_turn_id = t.id
                        AND NOT EXISTS (
                            SELECT 1 FROM provider_limit_holds h
                            WHERE h.job_id = t.job_id AND h.state = 'active'
                        )))
               AND CASE WHEN json_valid(w.resolution_json)
                        THEN COALESCE(json_extract(w.resolution_json, '$.outcome'), '')
                        ELSE '' END <> 'abandoned'
             ORDER BY w.state = 'resolving' DESC, w.created_at, w.id
             LIMIT 1",
            params![turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let (wait_id, state, kind, job_id) =
        (row.text(0)?, row.text(1)?, row.opt_text(2)?, row.text(3)?);
    drop(rows);
    if !release_unstarted_turn(conn, turn_id, now).await? {
        return Ok(false);
    }
    if state == "resolved" {
        conn.execute(
            "UPDATE agent_waits SET state = 'resolving', resolved_at = NULL, resolving_at = ?2
             WHERE id = ?1 AND state = 'resolved'",
            params![wait_id.as_str(), now.saturating_mul(1000)],
        )
        .await?;
        let delta = cairn_db::stored_status::jobs::wait_delta(
            Some(("resolved", kind.as_deref())),
            Some(("resolving", kind.as_deref())),
        );
        let _ = cairn_db::stored_status::jobs::add_open_cairn_waits(conn, &job_id, delta).await?;
    }
    log::info!("returned never-started turn {turn_id} to wait {wait_id}");
    Ok(true)
}

async fn return_unsent_input(
    conn: &TrackedConnection,
    turn_id: &str,
    delivery: cairn_attention::push::TurnDelivery,
) {
    match cairn_attention::push::revert_turn_deliveries_conn(conn, turn_id, delivery).await {
        Ok(0) => {}
        Ok(restored) => log::info!(
            "returned {restored} push(es) from never-started turn {turn_id} to the pending queue"
        ),
        // WHY: A failed revert must not fail the write: the run would stay unsettled, and a lost
        // revert costs only one wake.
        Err(error) => log::warn!(
            "could not return turn {turn_id}'s attention delivery ({error}); that wake will not be redelivered"
        ),
    }
}

pub async fn settle_stranded_turns(
    conn: &TrackedConnection,
    run_id: &str,
    settlement: StaleRunSettlement,
    now: i64,
) -> DbResult<Vec<SettledTurn>> {
    let recorded = recorded_end_for_run(conn, run_id).await?;
    let retry_terminal = matches!(recorded, Some(RecordedEnd::RetryTerminal(_)));
    let mut turn_rows = conn
        .query(
            "SELECT t.id, t.state, t.job_id,
                    COALESCE(j.parent_job_id IS NOT NULL OR j.agent_config_id = 'workflow', 0)
             FROM turns t LEFT JOIN jobs j ON j.id = t.job_id
             WHERE t.run_id = ?1
               AND state IN ('running', 'pending')",
            params![run_id],
        )
        .await?;
    let mut stranded = Vec::new();
    while let Some(row) = turn_rows.next().await? {
        stranded.push((
            row.text(0)?,
            row.text(1)?,
            row.opt_text(2)?,
            row.i64(3)? != 0,
        ));
    }

    let mut settled = Vec::new();
    let retry_end_reason = TurnEndReason::ProviderRetryTerminal.to_string();
    for (turn_id, turn_state, job_id, terminal_child) in stranded {
        let settled_as = |turn_id: String, outcome| SettledTurn {
            job_id: job_id.clone(),
            run_id: Some(run_id.to_string()),
            turn_id,
            outcome,
        };
        if recorded.is_none()
            && settlement == StaleRunSettlement::HostRestart
            && turn_state == "running"
            && owns_held_call(conn, &turn_id).await?
        {
            conn.execute(
                "UPDATE turns
                 SET state = 'yielded',
                     yield_reason = 'wait',
                     ended_at = ?1,
                     updated_at = ?1
                 WHERE id = ?2 AND state = 'running'",
                params![now, turn_id.as_str()],
            )
            .await?;
            let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                conn,
                &turn_id,
                cairn_db::stored_status::jobs::HeadTurn::Idle,
                now,
            )
            .await?;
            conn.on_commit(cairn_db::admission_hint::evidence_changed);
            settled.push(settled_as(turn_id, SettledTurnOutcome::YieldedForHeldCall));
            continue;
        }
        if recorded.is_none()
            && turn_state == "pending"
            && return_turn_to_wait(conn, &turn_id, now).await?
        {
            settled.push(settled_as(turn_id, SettledTurnOutcome::ReturnedToWait));
            continue;
        }
        if (recorded.is_some() || settlement == StaleRunSettlement::Reaped)
            && turn_state == "running"
        {
            let mut cancelled = conn
                .query(
                    "UPDATE agent_waits
                     SET state = 'cancelled', resolved_at = ?2
                     WHERE predecessor_turn_id = ?1
                       AND state = 'pending'
                       AND hold = 'inline'
                     RETURNING job_id, kind",
                    params![turn_id.as_str(), now],
                )
                .await?;
            let mut removed = Vec::new();
            while let Some(row) = cancelled.next().await? {
                removed.push((row.text(0)?, row.opt_text(1)?));
            }
            drop(cancelled);
            for (job, kind) in removed {
                let delta = cairn_db::stored_status::jobs::wait_delta(
                    Some(("pending", kind.as_deref())),
                    Some(("cancelled", kind.as_deref())),
                );
                let _ =
                    cairn_db::stored_status::jobs::add_open_cairn_waits(conn, &job, delta).await?;
            }
        }
        let (target_state, end_reason, outcome) = match (settlement, turn_state.as_str()) {
            (_, state) if retry_terminal => {
                if terminal_child || state == "pending" {
                    (
                        "failed",
                        Some(retry_end_reason.as_str()),
                        SettledTurnOutcome::Failed,
                    )
                } else {
                    (
                        "interrupted",
                        Some(retry_end_reason.as_str()),
                        SettledTurnOutcome::Interrupted,
                    )
                }
            }
            (_, "running") if recorded == Some(RecordedEnd::HandedOff) => (
                "complete",
                Some("artifact_handoff"),
                SettledTurnOutcome::HandedOff,
            ),
            (StaleRunSettlement::HostRestart, "running") => (
                "interrupted",
                Some("host_restart"),
                SettledTurnOutcome::Interrupted,
            ),
            (StaleRunSettlement::HostRestart, "pending") => (
                "cancelled",
                Some("host_restart"),
                SettledTurnOutcome::Cancelled,
            ),
            (StaleRunSettlement::Reaped, "running") => {
                ("interrupted", None, SettledTurnOutcome::Interrupted)
            }
            (StaleRunSettlement::Reaped, "pending") => ("failed", None, SettledTurnOutcome::Failed),
            _ => continue,
        };
        conn.execute(
            "UPDATE turns
             SET state = ?1,
                 end_reason = COALESCE(?2, end_reason),
                 ended_at = ?3,
                 updated_at = ?3
             WHERE id = ?4",
            params![target_state, end_reason, now, turn_id.as_str()],
        )
        .await?;
        {
            use cairn_db::stored_status::notifications as stored;
            let _ =
                stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator).await?;
        }
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            &turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Idle,
            now,
        )
        .await?;
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
        if settlement == StaleRunSettlement::HostRestart && turn_state == "pending" {
            return_unsent_input(conn, &turn_id, cairn_attention::push::TurnDelivery::Unknown).await;
        }
        settled.push(settled_as(turn_id, outcome));
    }
    Ok(settled)
}

async fn owns_held_call(conn: &TrackedConnection, turn_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM agent_waits
             WHERE predecessor_turn_id = ?1
               AND state IN ('pending', 'resolving')
               AND hold = 'inline'
             LIMIT 1",
            params![turn_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}
