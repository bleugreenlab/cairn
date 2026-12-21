use crate::models::{TurnEndReason, TurnState, TurnYieldReason};
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_platform::services::emitter::EventEmitter;
use cairn_workflow_core::turn::{self, Settle};

use super::TransitionError;

#[derive(Clone)]
enum Transition {
    Start {
        run_id: String,
    },
    Outcome {
        outcome: TurnState,
        end_reason: Option<TurnEndReason>,
    },
    Yield {
        reason: TurnYieldReason,
    },
    Interrupt {
        end_reason: Option<TurnEndReason>,
    },
}

impl Transition {
    fn target(&self) -> TurnState {
        match self {
            Transition::Start { .. } => TurnState::Running,
            Transition::Outcome { outcome, .. } => outcome.clone(),
            Transition::Yield { .. } => TurnState::Yielded,
            Transition::Interrupt { .. } => TurnState::Interrupted,
        }
    }
}

pub async fn start_turn(
    db: &LocalDb,
    turn_id: &str,
    run_id: &str,
    emitter: &dyn EventEmitter,
) -> Result<(), TransitionError> {
    let run_id = run_id.to_string();
    apply_transition(db, turn_id, Transition::Start { run_id }, emitter).await
}

pub async fn apply_turn_outcome(
    db: &LocalDb,
    turn_id: &str,
    outcome: TurnState,
    end_reason: Option<TurnEndReason>,
    emitter: &dyn EventEmitter,
) -> Result<(), TransitionError> {
    if !turn::outcome_accepted(&outcome) {
        return Err(TransitionError {
            entity: "turn",
            id: turn_id.to_string(),
            from: "unknown".to_string(),
            to: outcome.to_string(),
            reason: turn::OUTCOME_ONLY.to_string(),
        });
    }
    let transition = Transition::Outcome {
        outcome,
        end_reason,
    };
    apply_transition(db, turn_id, transition, emitter).await
}

pub async fn yield_turn(
    db: &LocalDb,
    turn_id: &str,
    reason: TurnYieldReason,
    emitter: &dyn EventEmitter,
) -> Result<(), TransitionError> {
    apply_transition(db, turn_id, Transition::Yield { reason }, emitter).await
}

// WHY: runs in the caller's transaction so whatever owns the wait commits together
// with the yielded head.
pub async fn yield_running_turn_conn(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    reason: TurnYieldReason,
    now: i64,
) -> crate::storage::DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE turns
             SET state = ?1, yield_reason = ?2, end_reason = NULL, ended_at = ?3, updated_at = ?3
             WHERE id = ?4 AND state = ?5",
            params![
                TurnState::Yielded.to_string(),
                reason.to_string(),
                now,
                turn_id,
                TurnState::Running.to_string()
            ],
        )
        .await?;
    if changed > 0 {
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Idle,
            now,
        )
        .await?;
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
    }
    Ok(changed > 0)
}

pub async fn interrupt_turn(
    db: &LocalDb,
    turn_id: &str,
    end_reason: Option<TurnEndReason>,
    emitter: &dyn EventEmitter,
) -> Result<(), TransitionError> {
    apply_transition(db, turn_id, Transition::Interrupt { end_reason }, emitter).await
}

async fn apply_transition(
    db: &LocalDb,
    turn_id: &str,
    transition: Transition,
    emitter: &dyn EventEmitter,
) -> Result<(), TransitionError> {
    let target = transition.target();
    let turn_id_owned = turn_id.to_string();
    let outcome = db
        .write(|conn| {
            let turn_id = turn_id_owned.clone();
            let transition = transition.clone();
            let target = target.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM turns WHERE id = ?1 LIMIT 1",
                        (turn_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(Err((
                        "unknown".to_string(),
                        format!("turn not found: {turn_id}"),
                    )));
                };
                let current = row.text(0)?;
                drop(rows);
                let Ok(from) = current.parse::<TurnState>() else {
                    let reason = format!("unparseable current state: {current}");
                    return Ok(Err((current, reason)));
                };
                let decision = match &transition {
                    Transition::Start { run_id } => {
                        let run = crate::storage::query_opt_text_conn(
                            conn,
                            "SELECT status FROM runs WHERE id = ?1",
                            (run_id.as_str(),),
                        )
                        .await?;
                        turn::start_on(&from, run.as_deref()).map(|()| Settle::Apply)
                    }
                    Transition::Outcome { outcome, .. } => turn::outcome(&from, outcome),
                    Transition::Yield { .. } => turn::yield_from(&from).map(|()| Settle::Apply),
                    Transition::Interrupt { .. } => turn::interrupt(&from),
                };
                match decision {
                    Err(reason) => return Ok(Err((from.to_string(), reason.to_string()))),
                    Ok(Settle::AlreadyThere) => return Ok(Ok(false)),
                    Ok(Settle::Apply) => {}
                }

                let now = chrono::Utc::now().timestamp();
                let (yield_reason, end_reason) = match transition {
                    Transition::Start { run_id } => {
                        conn.execute(
                            "UPDATE turns
                             SET state = 'running', run_id = ?1, started_at = ?2, updated_at = ?3
                             WHERE id = ?4",
                            params![run_id.as_str(), now, now, turn_id.as_str()],
                        )
                        .await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Running,
                            now,
                        )
                        .await?;
                        return Ok(Ok(true));
                    }
                    Transition::Outcome { end_reason, .. }
                    | Transition::Interrupt { end_reason } => (None, end_reason),
                    Transition::Yield { reason } => (Some(reason), None),
                };
                conn.execute(
                    "UPDATE turns
                     SET state = ?1, yield_reason = ?2, end_reason = ?3, ended_at = ?4, updated_at = ?5
                     WHERE id = ?6",
                    params![
                        target.to_string(),
                        yield_reason.map(|value| value.to_string()),
                        end_reason.map(|value| value.to_string()),
                        now,
                        now,
                        turn_id.as_str()
                    ],
                )
                .await?;
                {
                    use cairn_db::stored_status::notifications as stored;
                    let _ =
                        stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator)
                            .await?;
                }
                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                    conn,
                    &turn_id,
                    cairn_db::stored_status::jobs::HeadTurn::Idle,
                    now,
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                Ok(Ok(true))
            })
        })
        .await
        .map_err(|error| turn_db_error(turn_id, "unknown", &target.to_string(), error))?;
    match outcome {
        Err((from, reason)) => Err(TransitionError {
            entity: "turn",
            id: turn_id.to_string(),
            from,
            to: target.to_string(),
            reason,
        }),
        Ok(changed) => {
            if changed {
                emit_turn_update(db, turn_id, emitter).await;
            }
            Ok(())
        }
    }
}

fn turn_db_error(turn_id: &str, from: &str, to: &str, error: DbError) -> TransitionError {
    TransitionError {
        entity: "turn",
        id: turn_id.to_string(),
        from: from.to_string(),
        to: to.to_string(),
        reason: format!("DB error: {error}"),
    }
}

async fn emit_turn_update(db: &LocalDb, turn_id: &str, emitter: &dyn EventEmitter) {
    let change = cairn_db::changes::turn_db_change_for_id(db, turn_id, "update").await;
    let _ = emitter.emit("db-change", change);
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::admission_hint::sent_on_this_thread;
    use cairn_platform::services::emitter::CapturingEmitter;

    #[tokio::test(flavor = "current_thread")]
    async fn a_turn_start_is_marked_against_its_delivery_jobs_first_completion() {
        let db = crate::storage::migrated_test_db("turn-delivery-mark.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'project', '/tmp/project', 1, 1);
             INSERT INTO jobs(id,project_id,status,delivery_lifecycle,created_at,updated_at)
               VALUES('delivery','project','pending',1,1,1),('other','project','pending',0,1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('first','s','delivery',1,'pending','initial',1,1),
                     ('unmarked','s2','other',1,'pending','initial',1,1);
             UPDATE turns SET state='running', started_at=2 WHERE id IN ('first','unmarked');
             UPDATE jobs SET status='idle', updated_at=3 WHERE id='delivery';
             UPDATE jobs SET status='complete', completed_at=5, updated_at=5 WHERE id='delivery';
             UPDATE jobs SET status='complete', completed_at=5, updated_at=5 WHERE id='other';
             UPDATE jobs SET status='idle', completed_at=NULL, updated_at=6 WHERE id='delivery';
             UPDATE jobs SET status='complete', completed_at=9, updated_at=9 WHERE id='delivery';
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,started_at,created_at,updated_at)
               VALUES('after','s','delivery',2,'running','follow_up',10,10,10);",
        )
        .await
        .unwrap();
        async fn read(db: &LocalDb, sql: &'static str) -> i64 {
            db.read(move |conn| {
                Box::pin(async move {
                    let mut rows = conn.query(sql, ()).await?;
                    let row = rows.next().await?.expect("one row");
                    row.i64(0)
                })
            })
            .await
            .unwrap()
        }
        assert_eq!(
            read(
                &db,
                "SELECT COALESCE(started_after_job_complete, -1) FROM turns WHERE id='first'"
            )
            .await,
            0,
            "started before any completion"
        );
        assert_eq!(
            read(
                &db,
                "SELECT COALESCE(started_after_job_complete, -1) FROM turns WHERE id='unmarked'"
            )
            .await,
            -1,
            "not a delivery job"
        );
        assert_eq!(
            read(
                &db,
                "SELECT COALESCE(started_after_job_complete, -1) FROM turns WHERE id='after'"
            )
            .await,
            1,
            "started after the job once completed"
        );
        assert_eq!(
            read(
                &db,
                "SELECT COALESCE(first_completed_at, -1) FROM jobs WHERE id='delivery'"
            )
            .await,
            5,
            "the first completion stands through later transitions"
        );
        assert_eq!(
            read(
                &db,
                "SELECT COALESCE(first_completed_at, -1) FROM jobs WHERE id='other'"
            )
            .await,
            -1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn activity_transitions_hint_after_commit_not_on_rollback() {
        let db = crate::storage::migrated_test_db("turn-activity-hint.db").await;
        let emitter = CapturingEmitter::new();
        for (sequence, state) in [TurnState::Yielded].into_iter().enumerate() {
            let id = format!("hint-{sequence}");
            db.execute(
                "INSERT INTO turns(id,session_id,sequence,state,start_reason,created_at,updated_at)
                 VALUES(?1,'hint-session',?2,'running','initial',1,1)",
                params![id.as_str(), sequence as i64],
            )
            .await
            .unwrap();
            let before = sent_on_this_thread();
            match state {
                TurnState::Yielded => {
                    yield_turn(&db, &id, TurnYieldReason::UserInput, &emitter).await
                }
                TurnState::Interrupted => interrupt_turn(&db, &id, None, &emitter).await,
                _ => apply_turn_outcome(&db, &id, state.clone(), None, &emitter).await,
            }
            .unwrap();
            assert_eq!(sent_on_this_thread(), before + 1, "{state}");
        }

        db.execute(
            "INSERT INTO turns(id,session_id,sequence,state,start_reason,created_at,updated_at)
             VALUES('rollback','hint-session',9,'running','initial',1,1)",
            (),
        )
        .await
        .unwrap();
        let before = sent_on_this_thread();
        let result: crate::storage::DbResult<()> = db
            .write(|conn| {
                Box::pin(async move {
                    assert!(
                        yield_running_turn_conn(conn, "rollback", TurnYieldReason::Wait, 2).await?
                    );
                    assert_eq!(sent_on_this_thread(), before, "hint must wait for commit");
                    Err(DbError::internal("rollback"))
                })
            })
            .await;
        assert!(result.is_err());
        assert_eq!(sent_on_this_thread(), before);
        db.write(|conn| {
            Box::pin(async move {
                assert!(yield_running_turn_conn(conn, "rollback", TurnYieldReason::Wait, 2).await?);
                assert_eq!(sent_on_this_thread(), before);
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(sent_on_this_thread(), before + 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_settlers_end_a_turn_exactly_once() {
        use std::sync::Arc;
        for round in 0..8 {
            let db = Arc::new(
                LocalDb::open_migrated_for_test(
                    tempfile::tempdir()
                        .unwrap()
                        .keep()
                        .join(format!("turn-race-{round}.db")),
                )
                .await
                .unwrap(),
            );
            db.execute(
                "INSERT INTO turns(id,session_id,sequence,state,start_reason,created_at,updated_at)
                 VALUES('turn-1','s',1,'running','initial',1,1)",
                (),
            )
            .await
            .unwrap();
            let emitter = Arc::new(CapturingEmitter::new());
            let complete = tokio::spawn({
                let (db, emitter) = (db.clone(), emitter.clone());
                async move {
                    apply_turn_outcome(&db, "turn-1", TurnState::Complete, None, &*emitter).await
                }
            });
            let interrupt = tokio::spawn({
                let (db, emitter) = (db.clone(), emitter.clone());
                async move { interrupt_turn(&db, "turn-1", None, &*emitter).await }
            });
            let (complete, interrupt) = tokio::join!(complete, interrupt);
            let (complete, interrupt) = (complete.unwrap(), interrupt.unwrap());
            assert_ne!(
                complete.is_ok(),
                interrupt.is_ok(),
                "round {round}: {complete:?} {interrupt:?}"
            );
            let state = db
                .query_opt_text("SELECT state FROM turns WHERE id = 'turn-1'", ())
                .await
                .unwrap()
                .unwrap();
            let refused = complete
                .as_ref()
                .err()
                .or(interrupt.as_ref().err())
                .unwrap();
            assert_eq!(refused.from, state, "round {round}");
            assert_eq!(refused.reason, turn::ALREADY_TERMINAL);
        }
    }
}
