use super::run_query_db_scoped;
use super::settlement::{
    return_turn_to_wait, settle_stale_run, SettledTurn, SettledTurnOutcome, StaleRunSettlement,
    ORPHAN_REAPED_EXIT_REASON,
};
use cairn_db::error::CairnError;
use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use std::sync::Arc;

#[derive(Default)]
pub struct ReconcileResult {
    stale_run_count: usize,
    turn_count: usize,
    orphaned_pending_count: usize,
    pub reproject_job_ids: Vec<String>,
    pub stranded_thread_task_ids: Vec<String>,
    pub never_launched_job_ids: Vec<String>,
    pub settled_turns: Vec<SettledTurn>,
    reaped_count: usize,
}

pub fn reconcile_stale_runs_with(
    db: Arc<LocalDb>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
) {
    let _ = reconcile_stale_runs_inner(
        db,
        emitter,
        boot_at,
        processes,
        &Default::default(),
        &Default::default(),
    );
}

pub fn reconcile_stale_runs_with_claims(
    db: Arc<LocalDb>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    claimed_job_ids: &std::collections::HashSet<String>,
) {
    let _ = reconcile_stale_runs_inner(
        db,
        emitter,
        boot_at,
        processes,
        claimed_job_ids,
        &Default::default(),
    );
}

pub fn reconcile_stale_runs_inner(
    db: Arc<LocalDb>,
    emitter: &dyn cairn_platform::services::emitter::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    claimed_job_ids: &std::collections::HashSet<String>,
    admitted_run_ids: &std::collections::HashSet<String>,
) -> Result<ReconcileResult, CairnError> {
    let claims = claimed_job_ids.clone();
    let admitted = admitted_run_ids.clone();
    let outcome = run_query_db_scoped(|| {
        reconcile_stale_runs_db(
            db.clone(),
            processes,
            boot_at,
            claims.clone(),
            admitted.clone(),
        )
    });
    match &outcome {
        Ok(result) if result.stale_run_count == 0 && result.orphaned_pending_count == 0 => {}
        Ok(result) => {
            log::info!(
                "Reconciled {} stale runs and {} orphaned pending turns on startup; orphan processes stopped: {}",
                result.stale_run_count,
                result.orphaned_pending_count,
                result.reaped_count
            );
            // WHY: Bare on purpose: this sweep carries no run ids, so the frontend broad-invalidates
            // the runs family. See notify::run_db_change_ids.
            let _ = emitter.emit(
                "db-change",
                serde_json::json!({"table": "runs", "action": "update"}),
            );
            if result.turn_count > 0 || result.orphaned_pending_count > 0 {
                let _ = emitter.emit(
                    "db-change",
                    serde_json::json!({"table": "turns", "action": "update"}),
                );
            }
        }
        Err(err) => {
            log::warn!("Failed to reconcile stale runs on startup: {}", err);
        }
    }
    outcome
}

pub(super) async fn reconcile_pool_servers(
    db: &LocalDb,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    boot_at: i64,
) -> Result<(), CairnError> {
    let ours = format!("codex-pool-{boot_at}-");
    let earlier: Vec<crate::agent_process::orphan::RecordedPoolServer> =
        cairn_db::storage::pool_servers(db)
            .await
            .map_err(CairnError::from)?
            .into_iter()
            .filter(|server| !server.server_id.starts_with(&ours))
            .map(|server| crate::agent_process::orphan::RecordedPoolServer {
                exited: server.exited_at.is_some(),
                server_id: server.server_id,
                pid: server.pid,
                start_token: server.start_token,
                boot_id: server.boot_id,
            })
            .collect();
    if earlier.is_empty() {
        return Ok(());
    }
    let this_boot = cairn_common::process_identity::boot_id();
    let sweep =
        crate::agent_process::orphan::reap_pool_servers(processes, &earlier, this_boot.as_deref());
    log::info!(
        "startup recovery: {} shared Codex server(s) from earlier boots, {} signalled, {} not confirmed stopped",
        earlier.len(),
        sweep.signalled.len(),
        sweep.unconfirmed.len()
    );
    let ids: Vec<String> = earlier
        .into_iter()
        .map(|server| server.server_id)
        .filter(|id| !sweep.unconfirmed.contains(id))
        .collect();
    cairn_db::storage::delete_pool_servers(db, &ids)
        .await
        .map_err(CairnError::from)
}

async fn reconcile_stale_runs_db(
    db: Arc<LocalDb>,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
    boot_at: i64,
    claimed_job_ids: std::collections::HashSet<String>,
    admitted_run_ids: std::collections::HashSet<String>,
) -> Result<ReconcileResult, CairnError> {
    let stale: Vec<(String, Option<String>, Option<String>)> = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, session_id, started_at, created_at, job_id
                         FROM runs
                         WHERE status IN ('starting', 'live')",
                        (),
                    )
                    .await?;
                let mut stale = Vec::new();
                while let Some(row) = rows.next().await? {
                    let (id, session_id) = (row.text(0)?, row.opt_text(1)?);
                    if !admitted_run_ids.contains(&id)
                        && crate::runs::ownership::predates_host_boot(
                            row.opt_i64(2)?,
                            row.i64(3)?,
                            boot_at,
                        )
                    {
                        stale.push((id, session_id, row.opt_text(4)?));
                    }
                }
                Ok(stale)
            })
        })
        .await
        .map_err(CairnError::from)?;
    reconcile_pool_servers(&db, processes, boot_at).await?;
    let session_ids: Vec<String> = stale.iter().filter_map(|(_, s, _)| s.clone()).collect();
    let reaped = crate::agent_process::orphan::reap_sessions(processes, &session_ids);

    db.write(move |conn| {
        let stale = stale.clone();
        let reaped = reaped.clone();
        let claimed_job_ids = claimed_job_ids.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();

            let mut turn_count = 0usize;
            let mut reaped_count = 0usize;
            let mut stale_run_count = 0usize;
            let mut reproject_job_ids = std::collections::HashSet::new();
            let mut swept_turns = Vec::new();
            for (run_id, session_id, job_id) in &stale {
                let was_reaped = session_id
                    .as_deref()
                    .is_some_and(|session_id| reaped.iter().any(|s| s == session_id));
                let exit_reason = if was_reaped {
                    ORPHAN_REAPED_EXIT_REASON
                } else {
                    "crash"
                };
                let Some(settled_turns) = settle_stale_run(
                    conn,
                    run_id,
                    exit_reason,
                    StaleRunSettlement::HostRestart,
                    now,
                )
                .await?
                else {
                    continue;
                };
                stale_run_count += 1;
                if was_reaped {
                    reaped_count += 1;
                }
                turn_count += settled_turns.len();
                swept_turns.extend(settled_turns);
                if let Some(job_id) = job_id {
                    if !claimed_job_ids.contains(job_id) {
                        reproject_job_ids.insert(job_id.clone());
                    }
                }
            }

            let mut rows = conn
                .query(
                    "SELECT j.id, j.current_turn_id
                     FROM jobs j
                     WHERE j.status NOT IN ('complete', 'cancelled', 'failed')
                       AND EXISTS (
                           SELECT 1 FROM turns s
                           WHERE s.predecessor_id = j.current_turn_id
                             AND s.job_id = j.id
                       )",
                    (),
                )
                .await?;
            let mut stale_heads = Vec::new();
            while let Some(row) = rows.next().await? {
                stale_heads.push((row.text(0)?, row.text(1)?));
            }
            drop(rows);
            for (job_id, head) in &stale_heads {
                if claimed_job_ids.contains(job_id) {
                    continue;
                }
                let Some(tail) = turn_chain_tail(conn, job_id, head).await? else {
                    log::warn!("Job {job_id}'s turn chain from {head} does not end; its head is left alone");
                    continue;
                };
                let moved = conn
                    .execute(
                        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2 AND current_turn_id = ?3",
                        params![tail.id.as_str(), job_id.as_str(), head.as_str()],
                    )
                    .await?;
                if moved != 1 {
                    continue;
                }
                let _ = cairn_db::stored_status::jobs::set_head_turn(
                    conn,
                    job_id,
                    cairn_db::stored_status::jobs::HeadTurn::of(
                        &tail.state,
                        &tail.start_reason,
                        tail.run_id.as_deref(),
                        tail.end_reason.as_deref(),
                    ),
                    now,
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                log::warn!(
                    "Re-pointed job {job_id}'s head from {head}, which already had a successor, to its latest turn {}",
                    tail.id
                );
                reproject_job_ids.insert(job_id.clone());
            }

            // WHY: Select only after the stale-run settlement: a predecessor's resume run can be the
            // only active run hiding a runless pending head, which shows only once that run is crashed.
            let mut rows = conn
                .query(
                    concat!("SELECT t.id, t.job_id
                     FROM turns t
                     WHERE t.state = 'pending'
                       AND t.run_id IS NULL
                       AND t.job_id IS NOT NULL
                       AND t.created_at < ?1
                       AND NOT EXISTS (
                           SELECT 1 FROM runs r
                           WHERE r.job_id = t.job_id
                             AND r.status IN ('starting', 'live')
                       )
                       -- An installed message replacement's turn is its
                       -- durable launch intent, relaunched after this sweep.
                       AND NOT EXISTS (
                           SELECT 1 FROM message_replacements m
                           WHERE m.new_turn_id = t.id AND m.stage = 'installed'
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM permission_requests pr
                           WHERE ", cairn_db::permission_owns_successor_sql!(), "
                       )"),
                    params![boot_at],
                )
                .await?;
            let mut orphaned_pending = Vec::new();
            while let Some(row) = rows.next().await? {
                let turn_id = row.text(0)?;
                let job_id = row.text(1)?;
                if !claimed_job_ids.contains(&job_id) {
                    orphaned_pending.push((turn_id, job_id));
                }
            }
            drop(rows);

            let mut orphaned_pending_count = 0usize;
            for (turn_id, job_id) in &orphaned_pending {
                if return_turn_to_wait(conn, turn_id, now).await? {
                    continue;
                }
                let updated = conn
                    .execute(
                        "UPDATE turns
                         SET state = 'cancelled',
                             end_reason = 'orphaned_pending',
                             ended_at = ?1,
                             updated_at = ?1
                         WHERE id = ?2
                           AND state = 'pending'
                           AND run_id IS NULL
                           AND NOT EXISTS (
                               SELECT 1 FROM runs r
                               WHERE r.job_id = turns.job_id
                                 AND r.status IN ('starting', 'live')
                           )",
                        params![now, turn_id.as_str()],
                    )
                    .await?;
                if updated > 0 {
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Idle,
                        now,
                    )
                    .await?;
                }
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                if updated > 0 {
                    use cairn_db::stored_status::notifications as stored;
                    let _ =
                        stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator)
                            .await?;
                    orphaned_pending_count += 1;
                    reproject_job_ids.insert(job_id.clone());
                    swept_turns.push(SettledTurn {
                        job_id: Some(job_id.clone()),
                        run_id: None,
                        turn_id: turn_id.clone(),
                        outcome: SettledTurnOutcome::OrphanedPending,
                    });
                }
            }

            // WHY: Keep `jobs` the only table in FROM. A JOIN on turns lets the planner drive from
            // turns and re-run the sorted subquery per turn row, holding startup for tens of minutes.
            let mut rows = conn
                .query(
                    "SELECT j.id
                     FROM jobs j
                     WHERE j.status = 'running'
                       AND EXISTS (
                           SELECT 1 FROM turns t
                           WHERE t.id = (
                               SELECT latest.id FROM turns latest
                               WHERE latest.job_id = j.id
                               ORDER BY latest.created_at DESC, latest.sequence DESC
                               LIMIT 1
                           )
                             AND t.state = 'cancelled'
                             AND t.end_reason = 'orphaned_pending'
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM runs r
                           WHERE r.job_id = j.id
                             AND r.status IN ('starting', 'live')
                       )",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    reproject_job_ids.insert(job_id);
                }
            }

            let mut rows = conn
                .query(
                    "SELECT j.id
                     FROM jobs j
                     WHERE j.status = 'running'
                       AND (
                           SELECT latest.state FROM turns latest
                           WHERE latest.job_id = j.id
                           ORDER BY latest.created_at DESC, latest.sequence DESC
                           LIMIT 1
                       ) IN ('complete', 'failed')",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    reproject_job_ids.insert(job_id);
                }
            }

            let mut rows = conn
                .query(
                    concat!("SELECT j.id
                     FROM jobs j
                     WHERE j.status IN ('running', 'pending', 'idle', 'blocked')
                       AND j.thread_id IS NULL
                       AND EXISTS (
                           SELECT 1 FROM issues i
                           WHERE i.id = j.issue_id
                             AND i.status IN (", cairn_db::resolved_issue_statuses_sql!(), ")
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM runs r
                           WHERE r.job_id = j.id
                             AND r.status IN ('starting', 'live')
                       )"),
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    reproject_job_ids.insert(job_id);
                }
            }

            let mut rows = conn
                .query(
                    &format!(
                        "SELECT j.id
                         FROM jobs j
                         WHERE j.status = 'idle'
                           AND j.thread_id IS NOT NULL
                           AND j.execution_id IS NOT NULL
                           AND NOT (CASE WHEN {} THEN 1 ELSE 0 END)
                           AND NOT EXISTS (
                               SELECT 1 FROM runs r
                               WHERE r.job_id = j.id
                                 AND r.status IN ('starting', 'live')
                           )
                           AND (
                               (
                                   SELECT latest.state FROM turns latest
                                   WHERE latest.job_id = j.id
                                   ORDER BY latest.created_at DESC, latest.sequence DESC
                                   LIMIT 1
                               ) IN ('complete', 'failed', 'interrupted', 'cancelled')
                               OR (
                                   j.recipe_node_id IS NULL
                                   AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id)
                                   AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id)
                               )
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM prompts p JOIN runs r ON p.run_id = r.id
                               WHERE r.job_id = j.id
                                 AND p.response IS NULL AND p.withdrawn_at IS NULL
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM permission_requests pr JOIN runs r ON pr.run_id = r.id
                               WHERE COALESCE(pr.job_id, r.job_id) = j.id AND {pending_card}
                           )
                           AND NOT EXISTS (
                               SELECT 1 FROM agent_waits w
                               WHERE w.job_id = j.id AND w.state IN ('pending', 'resolving')
                           )",
                        cairn_db::lineage::SESSION_JOB_SHAPE,
                        pending_card = cairn_db::pending_permission_card_sql!(),
                    ),
                    (),
                )
                .await?;
            let mut stranded_thread_task_ids = Vec::new();
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    stranded_thread_task_ids.push(job_id);
                }
            }
            drop(rows);

            let mut rows = conn
                .query(
                    &format!(
                        "SELECT j.id
                         FROM jobs j
                         WHERE j.status IN ('running', 'pending')
                           AND j.recipe_node_id IS NOT NULL
                           AND NOT (CASE WHEN {} THEN 1 ELSE 0 END)
                           AND j.started_at IS NOT NULL
                           AND j.started_at < ?1
                           AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id AND NOT {})
                           AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id AND NOT {})
                           AND NOT EXISTS (
                               SELECT 1 FROM provider_limit_holds h
                               WHERE h.job_id = j.id AND h.state = 'active'
                           )
                           AND EXISTS (
                               SELECT 1 FROM executions e
                               WHERE e.id = j.execution_id
                                 AND e.status = 'running'
                                 AND {}
                           )",
                        cairn_db::lineage::SESSION_JOB_SHAPE,
                        cairn_db::primer_run_sql!("r"),
                        cairn_db::primer_turn_sql!("t"),
                        cairn_db::live_execution_sql!()
                    ),
                    params![boot_at],
                )
                .await?;
            let mut never_launched_job_ids = Vec::new();
            while let Some(row) = rows.next().await? {
                let job_id = row.text(0)?;
                if !claimed_job_ids.contains(&job_id) {
                    never_launched_job_ids.push(job_id);
                }
            }

            Ok(ReconcileResult {
                stale_run_count,
                turn_count,
                reaped_count,
                orphaned_pending_count,
                reproject_job_ids: reproject_job_ids.into_iter().collect(),
                stranded_thread_task_ids,
                never_launched_job_ids,
                settled_turns: swept_turns,
            })
        })
    })
    .await
    .map_err(CairnError::from)
}

struct TurnChainTail {
    id: String,
    state: String,
    start_reason: String,
    run_id: Option<String>,
    end_reason: Option<String>,
}

const TURN_CHAIN_WALK_LIMIT: usize = 4096;

async fn turn_chain_tail(
    conn: &TrackedConnection,
    job_id: &str,
    turn_id: &str,
) -> DbResult<Option<TurnChainTail>> {
    let mut current = turn_id.to_string();
    for _ in 0..TURN_CHAIN_WALK_LIMIT {
        let mut rows = conn
            .query(
                "SELECT id FROM turns WHERE predecessor_id = ?1 AND job_id = ?2
                 ORDER BY sequence DESC, created_at DESC LIMIT 1",
                params![current.as_str(), job_id],
            )
            .await?;
        let next = match rows.next().await? {
            Some(row) => Some(row.text(0)?),
            None => None,
        };
        drop(rows);
        if let Some(next) = next {
            current = next;
            continue;
        }
        let mut rows = conn
            .query(
                "SELECT state, start_reason, run_id, end_reason FROM turns WHERE id = ?1",
                params![current.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        return Ok(Some(TurnChainTail {
            state: row.text(0)?,
            start_reason: row.text(1)?,
            run_id: row.opt_text(2)?,
            end_reason: row.opt_text(3)?,
            id: current,
        }));
    }
    Ok(None)
}
