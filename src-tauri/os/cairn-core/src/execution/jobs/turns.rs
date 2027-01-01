use super::*;

#[derive(Clone)]
#[doc(hidden)]
pub struct TurnHead {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub state: TurnState,
}

#[doc(hidden)]
pub async fn claim_retry_turn_start_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
    run_id: &str,
) -> DbResult<bool> {
    let now = chrono::Utc::now().timestamp() as i32;
    let changed = conn
        .execute(
            "UPDATE turns
                SET state = 'running', run_id = ?1,
                    started_at = ?2, updated_at = ?2
              WHERE id = ?3
                AND state = 'pending'
                AND start_reason = 'retry'
                AND job_id IS NOT NULL
                AND id = (SELECT current_turn_id FROM jobs WHERE id = turns.job_id)",
            params![run_id, now, turn_id],
        )
        .await?;
    if changed > 0 {
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Running,
            i64::from(now),
        )
        .await?;
    }
    Ok(changed > 0)
}

pub(crate) fn claim_retry_turn_start(
    orch: &Orchestrator,
    turn_id: &str,
    run_id: &str,
) -> Result<bool, String> {
    let (db, claimed) = run_db({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        let run_id = run_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            let claimed = db
                .write(|conn| {
                    let turn_id = turn_id.clone();
                    let run_id = run_id.clone();
                    Box::pin(
                        async move { claim_retry_turn_start_conn(conn, &turn_id, &run_id).await },
                    )
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok((db, claimed))
        }
    })?;
    if claimed {
        let change = run_db({
            let db = db.clone();
            let turn_id = turn_id.to_string();
            async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }

    Ok(claimed)
}

pub(crate) const TURN_AWAITS_LAUNCH_SQL: &str =
    "(t.state = 'pending' OR (t.state = 'running' AND t.start_reason = 'retry' AND t.run_id = r.id))";

fn start_prepared_turn(
    orch: &Orchestrator,
    turn_id: &str,
    launch_run_id: &str,
    run_id: &str,
) -> Result<(), String> {
    let (db, reserved) = run_db({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        let launch_run_id = launch_run_id.to_string();
        let run_id = run_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            let reserved = db
                .write(|conn| {
                    let turn_id = turn_id.clone();
                    let launch_run_id = launch_run_id.clone();
                    let run_id = run_id.clone();
                    Box::pin(async move {
                        let now = chrono::Utc::now().timestamp() as i32;
                        let changed = conn
                            .execute(
                                "UPDATE turns SET run_id = ?1, updated_at = ?2
                                  WHERE id = ?3 AND run_id = ?4
                                    AND state = 'running' AND start_reason = 'retry'",
                                params![
                                    run_id.as_str(),
                                    now,
                                    turn_id.as_str(),
                                    launch_run_id.as_str()
                                ],
                            )
                            .await?;
                        Ok(changed > 0)
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok((db, reserved))
        }
    })?;
    if !reserved {
        return start_turn(orch, turn_id, run_id);
    }
    anchor_review_turn(orch, &db, turn_id)?;
    let change = run_db({
        let turn_id = turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

#[doc(hidden)]
pub async fn supersede_pending_retry_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<bool> {
    let now = chrono::Utc::now().timestamp() as i32;
    let changed = conn
        .execute(
            "UPDATE turns
                SET start_reason = 'follow_up', updated_at = ?1
              WHERE id = ?2 AND state = 'pending' AND start_reason = 'retry'",
            params![now, turn_id],
        )
        .await?;
    Ok(changed > 0)
}

#[doc(hidden)]
pub async fn claim_retry_successor_if_head_matches_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    session_id: &str,
    expected_head_turn_id: &str,
) -> DbResult<Option<String>> {
    let Some(head) = get_head_turn_conn(conn, job_id).await? else {
        return Ok(None);
    };
    if head.id != expected_head_turn_id || !head.state.is_terminal() {
        return Ok(None);
    }
    let mut active_rows = conn
        .query(
            "SELECT 1 FROM turns WHERE job_id = ?1 AND state IN ('pending', 'running') LIMIT 1",
            (job_id,),
        )
        .await?;
    if active_rows.next().await?.is_some() {
        return Ok(None);
    }
    let mut successor_rows = conn
        .query(
            "SELECT 1 FROM turns WHERE predecessor_id = ?1 LIMIT 1",
            (expected_head_turn_id,),
        )
        .await?;
    if successor_rows.next().await?.is_some() {
        return Ok(None);
    }
    let retry_turn_id = ids::mint_child(job_id);
    create_successor_turn_conn(
        conn,
        &retry_turn_id,
        session_id,
        job_id,
        expected_head_turn_id,
        TurnStartReason::Retry,
    )
    .await?;
    Ok(Some(retry_turn_id))
}

#[doc(hidden)]
pub async fn consecutive_retry_turn_count_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    head_turn_id: &str,
) -> DbResult<u32> {
    let mut count = 0;
    let mut turn_id = Some(head_turn_id.to_string());
    while let Some(id) = turn_id {
        let mut rows = conn
            .query(
                "SELECT start_reason, predecessor_id FROM turns WHERE id = ?1",
                (id.as_str(),),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            break;
        };
        if row.text(0)? != TurnStartReason::Retry.to_string() {
            break;
        }
        count += 1;
        turn_id = row.opt_text(1)?;
    }
    Ok(count)
}

pub(crate) fn consecutive_retry_turn_count(
    db: Arc<LocalDb>,
    head_turn_id: &str,
) -> Result<u32, String> {
    run_db({
        let head_turn_id = head_turn_id.to_string();
        async move {
            db.read(|conn| {
                let head_turn_id = head_turn_id.clone();
                Box::pin(
                    async move { consecutive_retry_turn_count_conn(conn, &head_turn_id).await },
                )
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

#[doc(hidden)]
pub fn claim_retry_successor_if_head_matches(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    job_id: &str,
    session_id: &str,
    expected_head_turn_id: &str,
) -> Result<Option<String>, String> {
    let claimed = run_db({
        let job_id = job_id.to_string();
        let session_id = session_id.to_string();
        let expected_head_turn_id = expected_head_turn_id.to_string();
        let db = db.clone();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                let session_id = session_id.clone();
                let expected_head_turn_id = expected_head_turn_id.clone();
                Box::pin(async move {
                    claim_retry_successor_if_head_matches_conn(
                        conn,
                        &job_id,
                        &session_id,
                        &expected_head_turn_id,
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    if let Some(turn_id) = claimed.as_deref() {
        let change = run_db({
            let db = db.clone();
            let turn_id = turn_id.to_string();
            async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "insert").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(claimed)
}

#[doc(hidden)]
pub fn pending_retry_head_matches(
    db: Arc<LocalDb>,
    job_id: &str,
    retry_turn_id: &str,
) -> Result<bool, String> {
    run_db({
        let job_id = job_id.to_string();
        let retry_turn_id = retry_turn_id.to_string();
        async move {
            db.read(|conn| {
                let job_id = job_id.clone();
                let retry_turn_id = retry_turn_id.clone();
                Box::pin(async move {
                    let Some(head) = get_head_turn_conn(conn, &job_id).await? else {
                        return Ok(false);
                    };
                    if head.id != retry_turn_id
                        || !matches!(head.state, TurnState::Pending | TurnState::Running)
                    {
                        return Ok(false);
                    }
                    let mut rows = conn
                        .query(
                            "SELECT start_reason FROM turns WHERE id = ?1",
                            (retry_turn_id.as_str(),),
                        )
                        .await?;
                    Ok(rows
                        .next()
                        .await?
                        .map(|row| row.text(0))
                        .transpose()?
                        .as_deref()
                        == Some("retry"))
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

#[doc(hidden)]
pub fn abandon_pending_retry_if_head_matches(
    db: Arc<LocalDb>,
    job_id: &str,
    retry_turn_id: &str,
) -> Result<bool, String> {
    run_db({
        let job_id = job_id.to_string();
        let retry_turn_id = retry_turn_id.to_string();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                let retry_turn_id = retry_turn_id.clone();
                Box::pin(async move {
                    let Some(head) = get_head_turn_conn(conn, &job_id).await? else {
                        return Ok(false);
                    };
                    if head.id != retry_turn_id
                        || !matches!(head.state, TurnState::Pending | TurnState::Running)
                    {
                        return Ok(false);
                    }
                    let now = chrono::Utc::now().timestamp() as i32;
                    let changed = conn
                        .execute(
                            "UPDATE turns
                                SET state = 'interrupted', ended_at = ?1, updated_at = ?1
                              WHERE id = ?2
                                AND state IN ('pending', 'running')
                                AND start_reason = 'retry'",
                            params![now, retry_turn_id.as_str()],
                        )
                        .await?;
                    if changed > 0 {
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &retry_turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            i64::from(now),
                        )
                        .await?;
                        let mut rows = conn
                            .query(
                                "SELECT predecessor_id FROM turns WHERE id = ?1",
                                params![retry_turn_id.as_str()],
                            )
                            .await?;
                        let predecessor = match rows.next().await? {
                            Some(row) => row.opt_text(0)?,
                            None => None,
                        };
                        drop(rows);
                        if let Some(predecessor) = predecessor {
                            let _ = cairn_db::stored_status::notifications::failure_given_up(
                                conn,
                                &predecessor,
                            )
                            .await?;
                        }
                    }
                    conn.on_commit(cairn_db::admission_hint::evidence_changed);
                    Ok(changed > 0)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

async fn next_turn_sequence_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<i32> {
    let mut rows = conn
        .query(
            "SELECT MAX(sequence) FROM turns WHERE session_id = ?1",
            (session_id,),
        )
        .await?;
    let max_seq = rows
        .next()
        .await?
        .map(|row| row.opt_i64(0))
        .transpose()?
        .flatten();
    Ok(max_seq.map(|seq| seq as i32).unwrap_or(0) + 1)
}

#[doc(hidden)]
pub async fn get_head_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<TurnHead>> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT t.id, t.state
             FROM jobs j
             LEFT JOIN turns current ON current.id = j.current_turn_id
             JOIN turns t ON t.id = COALESCE(
                 current.id,
                 (SELECT fallback.id
                    FROM turns fallback
                   WHERE fallback.job_id = j.id AND NOT ",
                cairn_db::primer_turn_sql!("fallback"),
                "
                   ORDER BY fallback.created_at DESC, fallback.sequence DESC
                   LIMIT 1)
             )
             WHERE j.id = ?1
             LIMIT 1"
            ),
            (job_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            let state = row.text(1)?.parse().map_err(DbError::Row)?;
            Ok(TurnHead {
                id: row.text(0)?,
                state,
            })
        })
        .transpose()
}

async fn durable_wait_owns_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1
               FROM agent_waits
              WHERE job_id = ?1
                AND state IN ('pending', 'resolving')
                AND (
                    predecessor_turn_id = ?2
                    OR successor_turn_id = ?2
                )
              LIMIT 1",
            params![job_id, turn_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

#[doc(hidden)]
pub async fn create_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
    session_id: &str,
    job_id: &str,
    predecessor_id: Option<&str>,
    start_reason: TurnStartReason,
) -> DbResult<()> {
    let mut active_rows = conn
        .query(
            "SELECT COUNT(*) FROM turns
             WHERE job_id = ?1 AND (state = 'pending' OR state = 'running')",
            (job_id,),
        )
        .await?;
    let active_count = active_rows
        .next()
        .await?
        .map(|row| row.i64(0))
        .transpose()?
        .unwrap_or(0);
    if active_count > 0 {
        return Err(db_internal(format!(
            "Job {} already has an active turn (pending or running)",
            job_id
        )));
    }

    if let Some(pred_id) = predecessor_id {
        let mut successor_rows = conn
            .query(
                "SELECT COUNT(*) FROM turns WHERE predecessor_id = ?1",
                (pred_id,),
            )
            .await?;
        let successor_count = successor_rows
            .next()
            .await?
            .map(|row| row.i64(0))
            .transpose()?
            .unwrap_or(0);
        if successor_count > 0 {
            return Err(db_internal(format!(
                "Turn {} already has a successor",
                pred_id
            )));
        }
    }

    let now = chrono::Utc::now().timestamp() as i32;
    let sequence = next_turn_sequence_conn(conn, session_id).await?;
    let state = TurnState::Pending.to_string();
    let reason = start_reason.to_string();
    conn.execute(
        "INSERT INTO turns(
            id, session_id, run_id, job_id, sequence, predecessor_id,
            state, yield_reason, start_reason, created_at, started_at, ended_at, updated_at
        )
        VALUES (?1, ?2, NULL, ?3, ?4, ?5, ?6, NULL, ?7, ?8, NULL, NULL, ?8)",
        params![
            turn_id,
            session_id,
            Some(job_id),
            sequence,
            predecessor_id,
            state.as_str(),
            reason.as_str(),
            now,
        ],
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2",
        params![Some(turn_id), job_id],
    )
    .await?;
    let _ =
        cairn_db::stored_status::notifications::turn_started(conn, job_id, turn_id, i64::from(now))
            .await?;
    let _ = cairn_db::stored_status::jobs::set_head_turn(
        conn,
        job_id,
        cairn_db::stored_status::jobs::HeadTurn::Running,
        i64::from(now),
    )
    .await?;
    Ok(())
}

pub(super) async fn create_initial_turn_db(
    db: Arc<LocalDb>,
    turn_id: String,
    session_id: String,
    job_id: String,
) -> Result<(), String> {
    db.write(|conn| {
        let turn_id = turn_id.clone();
        let session_id = session_id.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            create_turn_conn(
                conn,
                &turn_id,
                &session_id,
                &job_id,
                None,
                TurnStartReason::Initial,
            )
            .await
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(super) fn create_initial_turn(
    orch: &Orchestrator,
    turn_id: &str,
    session_id: &str,
    job_id: &str,
) -> Result<(), String> {
    let db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    run_db(create_initial_turn_db(
        db.clone(),
        turn_id.to_string(),
        session_id.to_string(),
        job_id.to_string(),
    ))?;
    let change = run_db({
        let db = db.clone();
        let turn_id = turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "insert").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

pub(super) async fn create_successor_turn_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    turn_id: &str,
    session_id: &str,
    job_id: &str,
    predecessor_id: &str,
    start_reason: TurnStartReason,
) -> DbResult<()> {
    let mut rows = conn
        .query("SELECT state FROM turns WHERE id = ?1", (predecessor_id,))
        .await?;
    let pred_state = rows
        .next()
        .await?
        .map(|row| row.text(0))
        .transpose()?
        .ok_or_else(|| db_internal("Predecessor turn not found"))?;
    let pred_state: TurnState = pred_state
        .parse()
        .map_err(|e| db_internal(format!("Invalid predecessor state: {e}")))?;
    if !pred_state.is_terminal() {
        return Err(db_internal(format!(
            "Predecessor turn {} is in non-terminal state {:?}",
            predecessor_id, pred_state
        )));
    }

    create_turn_conn(
        conn,
        turn_id,
        session_id,
        job_id,
        Some(predecessor_id),
        start_reason,
    )
    .await
}

#[doc(hidden)]
pub fn create_followup_turn(
    orch: &Orchestrator,
    session_id: &str,
    job_id: &str,
    supersede_pending_retry: bool,
    start_reason: TurnStartReason,
) -> Result<String, String> {
    #[cfg(any(test, feature = "test-utils"))]
    let is_correction_recovery = matches!(start_reason, TurnStartReason::CorrectionRecovery);
    let (db, turn_id, created) = run_db({
        let dbs = orch.db.clone();
        let session_id = session_id.to_string();
        let job_id = job_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())?;
            let (turn_id, created) = db
                .write(|conn| {
                    let session_id = session_id.clone();
                    let job_id = job_id.clone();
                    let start_reason = start_reason.clone();
                    Box::pin(async move {
                        let head_turn = get_head_turn_conn(conn, &job_id).await?;
                        let new_turn_id = ids::mint_child(&job_id);
                        if let Some(head) = head_turn {
                            if head.state == TurnState::Pending {
                                if supersede_pending_retry {
                                    supersede_pending_retry_conn(conn, &head.id).await?;
                                }
                                return Ok((head.id, false));
                            }
                            create_successor_turn_conn(
                                conn,
                                &new_turn_id,
                                &session_id,
                                &job_id,
                                &head.id,
                                start_reason,
                            )
                            .await?;
                            Ok((new_turn_id, true))
                        } else {
                            create_turn_conn(
                                conn,
                                &new_turn_id,
                                &session_id,
                                &job_id,
                                None,
                                start_reason,
                            )
                            .await?;
                            Ok((new_turn_id, true))
                        }
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok((db, turn_id, created))
        }
    })?;
    if created {
        #[cfg(any(test, feature = "test-utils"))]
        if is_correction_recovery {
            use crate::messages::replacement_lifecycle_tests::{reach, LifecyclePoint};
            reach(orch, job_id, LifecyclePoint::RecoveryTurnCommitted);
        }
        let change = run_db({
            let db = db.clone();
            let turn_id = turn_id.clone();
            async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "insert").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(turn_id)
}

// WHY: The Codex reader takes the same job launch lock and requires a published turn to already be running on its run.
pub(super) fn start_prepared_turn_and_publish(
    orch: &Orchestrator,
    turn_id: &str,
    launch_run_id: &str,
    identity: &crate::agent_process::process::ProcessIdentity,
) -> Result<crate::agent_process::process::ProcessTurnOwner, String> {
    let run_id = identity.run_id();
    start_prepared_turn(orch, turn_id, launch_run_id, run_id)?;
    #[cfg(any(test, feature = "test-utils"))]
    crate::orchestrator::lifecycle::test_hooks::reach(
        &orch.db.local,
        crate::orchestrator::lifecycle::test_hooks::Seam::BeforeOpeningTurnBinds,
    );
    orch.process_state
        .begin_turn_if_identity(identity, turn_id)
        .ok_or_else(|| {
            format!("process {run_id} disappeared or was replaced during prepared turn attachment")
        })
}

fn launch_identity_disagreements(
    record: &str,
    stored: [Option<&str>; 3],
    launch: [&str; 3],
) -> Option<String> {
    let disagreements: Vec<String> = ["session", "job", "run"]
        .into_iter()
        .zip(stored)
        .zip(launch)
        .filter(|((_, stored), launch)| *stored != Some(*launch))
        .map(|((field, stored), launch)| {
            format!(
                "{field} disagrees ({record}: {}, launch: {launch})",
                stored.unwrap_or("none")
            )
        })
        .collect();
    (!disagreements.is_empty()).then(|| disagreements.join("; "))
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum CodexGoalTurnAdmission {
    Admitted(String),
    Deferred {
        predecessor_turn_id: String,
        fence: cairn_session::backends::codex::runtime::GoalTurnFence,
    },
    RunEnding,
    DeliveredTurnOver,
}

// WHY: a kill records its exit reason under the launch lock, then releases it before the process and run are gone.
async fn run_is_ending_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    run_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM runs WHERE id = ?1 AND exit_reason IS NOT NULL",
            (run_id,),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

async fn terminal_predecessor_fence_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    predecessor_id: &str,
) -> DbResult<Option<cairn_session::backends::codex::runtime::GoalTurnFence>> {
    use cairn_session::backends::codex::runtime::GoalTurnFence;
    let mut rows = conn
        .query(
            "SELECT end_reason FROM turns WHERE id = ?1",
            (predecessor_id,),
        )
        .await?;
    let end_reason = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    if let Some(fence) = predecessor_end_fence(end_reason.as_deref()) {
        return Ok(Some(fence));
    }
    let mut rows = conn
        .query("SELECT status FROM jobs WHERE id = ?1", (job_id,))
        .await?;
    let status = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    Ok(
        matches!(status.as_deref(), Some("complete" | "failed" | "cancelled"))
            .then_some(GoalTurnFence::JobEnded),
    )
}

fn predecessor_end_fence(
    end_reason: Option<&str>,
) -> Option<cairn_session::backends::codex::runtime::GoalTurnFence> {
    use cairn_session::backends::codex::runtime::GoalTurnFence;
    match end_reason {
        Some("user_stop") => Some(GoalTurnFence::UserStop),
        Some("artifact_handoff") => Some(GoalTurnFence::ArtifactHandoff),
        _ => None,
    }
}

pub(crate) fn goal_admission_reads_job_status(
    db: Arc<LocalDb>,
    job_id: &str,
    current_turn_id: Option<&str>,
    provider_turn_id: &str,
) -> Result<bool, String> {
    let job_id = job_id.to_string();
    let current_turn_id = current_turn_id.map(str::to_string);
    let marker_id = format!("codex-goal-turn:{provider_turn_id}");
    run_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            let current_turn_id = current_turn_id.clone();
            let marker_id = marker_id.clone();
            Box::pin(async move {
                let mut bound = conn
                    .query("SELECT 1 FROM events WHERE id = ?1", (marker_id.as_str(),))
                    .await?;
                if bound.next().await?.is_some() {
                    return Ok(false);
                }
                drop(bound);
                let predecessor = match current_turn_id {
                    Some(turn_id) => turn_id,
                    None => match get_head_turn_conn(conn, &job_id).await? {
                        Some(head) => head.id,
                        None => return Ok(false),
                    },
                };
                let mut rows = conn
                    .query(
                        "SELECT state, end_reason FROM turns WHERE id = ?1",
                        (predecessor.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(false);
                };
                let settled = row
                    .text(0)?
                    .parse::<TurnState>()
                    .is_ok_and(|state| state.is_terminal());
                let end_reason = row.opt_text(1)?;
                drop(rows);
                if !settled || durable_wait_owns_turn_conn(conn, &job_id, &predecessor).await? {
                    return Ok(false);
                }
                Ok(predecessor_end_fence(end_reason.as_deref()).is_none())
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

// WHY: Codex runs one turn per thread, so an unbound start queued ahead of a different delivered turn's start predates delivery.
pub(crate) fn goal_start_superseded_by_delivery(
    db: Arc<LocalDb>,
    current_turn_id: &str,
    delivered_turn_id: &str,
    provider_turn_id: &str,
) -> Result<bool, String> {
    if delivered_turn_id == provider_turn_id {
        return Ok(false);
    }
    let (current, delivered, incoming) = (
        current_turn_id.to_string(),
        format!("codex-goal-turn:{delivered_turn_id}"),
        format!("codex-goal-turn:{provider_turn_id}"),
    );
    run_db(async move {
        db.query_opt_i64(
            "SELECT (SELECT state FROM turns WHERE id = ?1) = 'running'
                AND NOT EXISTS (SELECT 1 FROM events WHERE id = ?2)
                AND NOT EXISTS (SELECT 1 FROM events WHERE id = ?3)",
            (current, delivered, incoming),
        )
        .await
        .map(|stale| stale == Some(1))
        .map_err(|error| error.to_string())
    })
}

pub(crate) const CODEX_GOAL_TURN_ON_CLOSED_RUN: &str =
    "Codex provider turn arrived on a closed run";

#[doc(hidden)]
pub fn admit_codex_goal_turn(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    run_id: &str,
    session_id: &str,
    job_id: &str,
    provider_turn_id: &str,
    current_turn_id: Option<&str>,
) -> Result<CodexGoalTurnAdmission, String> {
    admit_codex_turn(
        orch,
        db,
        run_id,
        session_id,
        job_id,
        provider_turn_id,
        current_turn_id,
        false,
    )
}

// WHY: a permission yields its turn without the launch lock, so only this write can tell whether a delivered turn is still running.
#[allow(clippy::too_many_arguments)]
pub(crate) fn admit_codex_turn(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    run_id: &str,
    session_id: &str,
    job_id: &str,
    provider_turn_id: &str,
    current_turn_id: Option<&str>,
    attach_only: bool,
) -> Result<CodexGoalTurnAdmission, String> {
    let run_id = run_id.to_string();
    let session_id = session_id.to_string();
    let job_id = job_id.to_string();
    let provider_turn_id = provider_turn_id.to_string();
    let current_turn_id = current_turn_id.map(str::to_string);
    let marker_id = format!("codex-goal-turn:{provider_turn_id}");
    let turn_id = run_db({
        let db = db.clone();
        async move {
            db.write(|conn| {
                let run_id = run_id.clone();
                let session_id = session_id.clone();
                let job_id = job_id.clone();
                let provider_turn_id = provider_turn_id.clone();
                let current_turn_id = current_turn_id.clone();
                let marker_id = marker_id.clone();
                Box::pin(async move {
                    let mut existing = conn
                        .query(
                            "SELECT e.turn_id, e.run_id, e.session_id, t.job_id
                               FROM events e
                               LEFT JOIN turns t ON t.id = e.turn_id
                              WHERE e.id = ?1",
                            (marker_id.as_str(),),
                        )
                        .await?;
                    if let Some(row) = existing.next().await? {
                        let turn_id = row
                            .opt_text(0)?
                            .ok_or_else(|| db_internal("Codex goal turn marker has no Cairn turn"))?;
                        let marker_run = row.text(1)?;
                        let marker_session = row.opt_text(2)?;
                        let marker_job = row.opt_text(3)?;
                        if let Some(disagreements) = launch_identity_disagreements(
                            "marker",
                            [
                                marker_session.as_deref(),
                                marker_job.as_deref(),
                                Some(marker_run.as_str()),
                            ],
                            [session_id.as_str(), job_id.as_str(), run_id.as_str()],
                        ) {
                            return Err(db_internal(format!(
                                "Codex provider turn {provider_turn_id} is already bound to another Cairn run through turn {turn_id}: {disagreements}"
                            )));
                        }
                        return Ok(CodexGoalTurnAdmission::Admitted(turn_id));
                    }

                    let mut run_rows = conn
                        .query("SELECT status FROM runs WHERE id = ?1", (run_id.as_str(),))
                        .await?;
                    if let Some(row) = run_rows.next().await? {
                        let status = row.text(0)?;
                        if matches!(status.as_str(), "exited" | "crashed") {
                            return Err(db_internal(format!(
                                "{CODEX_GOAL_TURN_ON_CLOSED_RUN}: run {run_id} is {status}"
                            )));
                        }
                    }
                    drop(run_rows);

                    let turn_id = if let Some(current_turn_id) = current_turn_id {
                        let mut rows = conn
                            .query(
                                "SELECT session_id, job_id, run_id, state FROM turns WHERE id = ?1",
                                (current_turn_id.as_str(),),
                            )
                            .await?;
                        let row = rows
                            .next()
                            .await?
                            .ok_or_else(|| {
                                db_internal(format!("active Cairn turn {current_turn_id} not found"))
                            })?;
                        let turn_session = row.text(0)?;
                        let turn_job = row.opt_text(1)?;
                        let turn_run = row.opt_text(2)?;
                        if let Some(disagreements) = launch_identity_disagreements(
                            "turn",
                            [
                                Some(turn_session.as_str()),
                                turn_job.as_deref(),
                                turn_run.as_deref(),
                            ],
                            [session_id.as_str(), job_id.as_str(), run_id.as_str()],
                        ) {
                            return Err(db_internal(format!(
                                "Codex provider turn conflicts with active Cairn turn {current_turn_id}: {disagreements}"
                            )));
                        }
                        let state = row.text(3)?;
                        if state != "running" {
                            if attach_only {
                                return Ok(CodexGoalTurnAdmission::DeliveredTurnOver);
                            }
                            if durable_wait_owns_turn_conn(conn, &job_id, &current_turn_id).await? {
                                return Ok(CodexGoalTurnAdmission::Deferred {
                                    predecessor_turn_id: current_turn_id,
                                    fence: cairn_session::backends::codex::runtime::GoalTurnFence::DurableWait,
                                });
                            }
                            let state: TurnState = state
                                .parse()
                                .map_err(|error: String| db_internal(error))?;
                            // WHY: Stop settles the Cairn turn before pausing the provider, so a native successor may already be in flight.
                            if state.is_terminal() {
                                if let Some(fence) =
                                    terminal_predecessor_fence_conn(conn, &job_id, &current_turn_id)
                                        .await?
                                {
                                    return Ok(CodexGoalTurnAdmission::Deferred {
                                        predecessor_turn_id: current_turn_id,
                                        fence,
                                    });
                                }
                                if run_is_ending_conn(conn, &run_id).await? {
                                    return Ok(CodexGoalTurnAdmission::RunEnding);
                                }
                                let new_turn_id = ids::mint_child(&job_id);
                                create_successor_turn_conn(
                                    conn,
                                    &new_turn_id,
                                    &session_id,
                                    &job_id,
                                    &current_turn_id,
                                    TurnStartReason::FollowUp,
                                )
                                .await?;
                                let now = chrono::Utc::now().timestamp() as i32;
                                conn.execute(
                                    "UPDATE turns SET state='running', run_id=?1, started_at=?2, updated_at=?2 WHERE id=?3 AND state='pending'",
                                    params![run_id.as_str(), now, new_turn_id.as_str()],
                                )
                                .await?;
                                new_turn_id
                            } else {
                                return Err(db_internal(format!(
                                    "Codex provider turn conflicts with active Cairn turn {current_turn_id}: turn is {state}, neither running nor terminal"
                                )));
                            }
                        } else {
                            current_turn_id
                        }
                    } else {
                        let head = get_head_turn_conn(conn, &job_id)
                            .await?
                            .ok_or_else(|| db_internal("Codex goal continuation has no predecessor"))?;
                        if attach_only && head.state.is_terminal() {
                            return Ok(CodexGoalTurnAdmission::DeliveredTurnOver);
                        }
                        if durable_wait_owns_turn_conn(conn, &job_id, &head.id).await? {
                            return Ok(CodexGoalTurnAdmission::Deferred {
                                predecessor_turn_id: head.id,
                                fence: cairn_session::backends::codex::runtime::GoalTurnFence::DurableWait,
                            });
                        }
                        if !head.state.is_terminal() {
                            return Err(db_internal(format!(
                                "Codex goal continuation conflicts with non-terminal turn {} without durable suspension ownership",
                                head.id
                            )));
                        }
                        if let Some(fence) =
                            terminal_predecessor_fence_conn(conn, &job_id, &head.id).await?
                        {
                            return Ok(CodexGoalTurnAdmission::Deferred {
                                predecessor_turn_id: head.id,
                                fence,
                            });
                        }
                        if run_is_ending_conn(conn, &run_id).await? {
                            return Ok(CodexGoalTurnAdmission::RunEnding);
                        }
                        let new_turn_id = ids::mint_child(&job_id);
                        create_successor_turn_conn(
                            conn,
                            &new_turn_id,
                            &session_id,
                            &job_id,
                            &head.id,
                            TurnStartReason::FollowUp,
                        )
                        .await?;
                        let now = chrono::Utc::now().timestamp() as i32;
                        conn.execute(
                            "UPDATE turns SET state='running', run_id=?1, started_at=?2, updated_at=?2 WHERE id=?3 AND state='pending'",
                            params![run_id.as_str(), now, new_turn_id.as_str()],
                        )
                        .await?;
                        new_turn_id
                    };
                    let now = chrono::Utc::now().timestamp() as i32;
                    let data = {
                        use cairn_session::agent_process::stream::TranscriptJson;
                        crate::agent_process::stream::TranscriptEvent {
                            event_type: "system:codex_goal_turn_started".to_string(),
                            session_id: Some(session_id.clone()),
                            parent_tool_use_id: None,
                            content: None,
                            thinking: None,
                            tool_name: None,
                            tool_input: None,
                            tool_uses: None,
                            tool_use_id: None,
                            tool_result: None,
                            is_error: false,
                            thinking_ms: None,
                            queued_message_id: None,
                            raw: Some(serde_json::json!({"providerTurnId": provider_turn_id})),
                        }
                        .observed()
                        .to_event_json()
                    };
                    crate::transcripts::stream_store::insert_event_conn(
                        conn,
                        &crate::transcripts::stream_store::EventInsert {
                            id: marker_id.clone(),
                            run_id: run_id.clone(),
                            session_id: Some(session_id.clone()),
                            timestamp: now,
                            selected_model: None,
                            event_type: "system:codex_goal_turn_started".to_string(),
                            data,
                            parent_tool_use_id: None,
                            created_at: now,
                            input_tokens: None,
                            cache_read_tokens: None,
                            cache_create_tokens: None,
                            output_tokens: None,
                            thinking_tokens: None,
                            turn_id: Some(turn_id.clone()),
                            cost_usd: None,
                        },
                    )
                    .await?;
                    conn.execute(
                        "UPDATE jobs SET current_turn_id=?1, status='running', updated_at=?2 WHERE id=?3",
                        params![turn_id.as_str(), now, job_id.as_str()],
                    )
                    .await?;
                    {
                        use cairn_db::stored_status::notifications as stored;
                        let _ = stored::current_turn_moved(conn, &job_id, Some(&turn_id)).await?;
                        let _ = stored::job_status_written(conn, &job_id, "running").await?;
                    }
                    let _ = cairn_db::stored_status::jobs::set_head_turn(
                        conn,
                        &job_id,
                        cairn_db::stored_status::jobs::HeadTurn::Running,
                        i64::from(now),
                    )
                    .await?;
                    Ok(CodexGoalTurnAdmission::Admitted(turn_id))
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    let CodexGoalTurnAdmission::Admitted(admitted_turn_id) = &turn_id else {
        return Ok(turn_id);
    };
    let change = run_db({
        let db = db.clone();
        let turn_id = admitted_turn_id.clone();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(turn_id)
}

pub(super) fn anchor_review_turn(
    orch: &Orchestrator,
    db: &LocalDb,
    turn_id: &str,
) -> Result<(), String> {
    run_db_borrowed(crate::artifacts::review_anchor::at_turn_start(
        orch, db, turn_id,
    ))
}

pub fn start_turn(orch: &Orchestrator, turn_id: &str, run_id: &str) -> Result<(), String> {
    let (db, _session_id, _job_id) = run_db({
        let dbs = orch.db.clone();
        let turn_id = turn_id.to_string();
        let run_id = run_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            let (session_id, job_id) = db
                .write(|conn| {
                    let turn_id = turn_id.clone();
                    let run_id = run_id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT state, session_id, job_id FROM turns WHERE id = ?1",
                                (turn_id.as_str(),),
                            )
                            .await?;
                        let row = rows
                            .next()
                            .await?
                            .ok_or_else(|| db_internal("turn not found"))?;
                        let current = row.text(0)?;
                        let session_id = row.text(1)?;
                        let job_id = row.opt_text(2)?;
                        drop(rows);
                        let from: TurnState = current.parse().map_err(|_| {
                            db_internal(format!("unparseable current state: {}", current))
                        })?;
                        let run = cairn_core_base::storage::query_opt_text_conn(
                            conn,
                            "SELECT status FROM runs WHERE id = ?1",
                            (run_id.as_str(),),
                        )
                        .await?;
                        match cairn_workflow_core::turn::start_on(&from, run.as_deref()) {
                            Ok(()) => {}
                            Err(cairn_workflow_core::turn::NOT_PENDING) => {
                                return Err(db_internal(format!(
                                    "turn {} can only start from pending, got {}",
                                    turn_id, from
                                )));
                            }
                            Err(reason) => {
                                return Err(db_internal(format!(
                                    "turn {turn_id} cannot start on run {run_id}: {reason}"
                                )));
                            }
                        }
                        let now = chrono::Utc::now().timestamp() as i32;
                        conn.execute(
                            "UPDATE turns
                             SET state = 'running', run_id = ?1, started_at = ?2, updated_at = ?2,
                                 failure_reason = NULL
                             WHERE id = ?3",
                            params![run_id.as_str(), now, turn_id.as_str()],
                        )
                        .await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Running,
                            i64::from(now),
                        )
                        .await?;
                        Ok((session_id, job_id))
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok((db, session_id, job_id))
        }
    })?;
    anchor_review_turn(orch, &db, turn_id)?;
    let change = run_db({
        let db = db.clone();
        let turn_id = turn_id.to_string();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}

fn valid_running_transition(from: &JobStatus) -> bool {
    matches!(
        from,
        JobStatus::Pending
            | JobStatus::Complete
            | JobStatus::Failed
            | JobStatus::Blocked
            | JobStatus::Idle
    )
}

pub(super) fn transition_job_to_running(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let (execution_id, issue_id) = run_db({
        let db = db.clone();
        let job_id = job_id.to_string();
        async move {
            db.write(|conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT status, execution_id, issue_id FROM jobs WHERE id = ?1",
                            (job_id.as_str(),),
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        return Err(db_internal(format!("job not found: {job_id}")));
                    };
                    let current_str = row.text(0)?;
                    let execution_id = row.opt_text(1)?;
                    let issue_id = row.opt_text(2)?;
                    let from: JobStatus = current_str.parse().map_err(|_| {
                        db_internal(format!("unparseable current status: {}", current_str))
                    })?;
                    if from == JobStatus::Running {
                        return Ok((execution_id, issue_id));
                    }
                    if !valid_running_transition(&from) {
                        return Err(db_internal(format!(
                            "transition not allowed for job {job_id}: {from} -> running"
                        )));
                    }
                    let now = chrono::Utc::now().timestamp() as i32;
                    if from == JobStatus::Pending {
                        conn.execute(
                            "UPDATE jobs
                             SET status = 'running', started_at = ?1, updated_at = ?1
                             WHERE id = ?2",
                            params![now, job_id.as_str()],
                        )
                        .await?;
                    } else {
                        conn.execute(
                            "UPDATE jobs SET status = 'running', updated_at = ?1 WHERE id = ?2",
                            params![now, job_id.as_str()],
                        )
                        .await?;
                    }

                    let effective_issue_id = if let Some(exec_id) = execution_id.as_deref() {
                        conn.execute(
                            "UPDATE executions SET status = 'running' WHERE id = ?1",
                            (exec_id,),
                        )
                        .await?;
                        issue_id
                            .clone()
                            .or(load_execution_issue_id_conn(conn, exec_id).await?)
                    } else {
                        issue_id.clone()
                    };
                    if let Some(issue_id) = effective_issue_id.as_deref() {
                        crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id)
                            .await?;
                    }
                    Ok((execution_id, effective_issue_id))
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    })?;
    let job = run_db({
        let db = db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::jobs::queries::get_job(&db, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let _ = orch
        .services
        .emitter
        .emit("db-change", crate::notify::job_db_change(&job, "update"));
    if let Some(execution_id) = execution_id.as_deref() {
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::execution_db_change_ids(
                "update",
                execution_id,
                issue_id.as_deref(),
                &job.project_id,
            ),
        );
    }
    if let Some(issue_id) = issue_id.as_deref() {
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::issue_db_change_ids("update", issue_id, Some(&job.project_id)),
        );
    }
    Ok(())
}
