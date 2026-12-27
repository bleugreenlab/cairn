use std::collections::HashSet;

use crate::storage::{DbError, DbResult, QueryConn, RowExt, StatementCache, TrackedConnection};
use crate::turso::params;

pub const WORK_HEAD_WALK_LIMIT: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkHead {
    pub id: String,
    pub state: String,
    pub end_reason: Option<String>,
    pub ended: Option<i64>,
}

pub async fn work_head_turn_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<WorkHead>> {
    work_head_turn(&StatementCache::new(conn), job_id).await
}

pub async fn work_head_turn(
    cache: &StatementCache<'_>,
    job_id: &str,
) -> DbResult<Option<WorkHead>> {
    let pointer = match cache
        .first(
            "SELECT current_turn_id FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?
    {
        Some(row) => row.opt_text(0)?,
        None => return Ok(None),
    };
    let Some(mut current) = pointer else {
        return newest_unrefused_turn(cache, job_id).await;
    };
    let mut visited = HashSet::new();
    for _ in 0..WORK_HEAD_WALK_LIMIT {
        if !visited.insert(current.clone()) {
            return Err(DbError::Row(format!(
                "job {job_id}'s turn predecessors cycle at {current}"
            )));
        }
        let Some(row) = cache
            .first(
                "SELECT job_id, state, end_reason, COALESCE(ended_at, updated_at), predecessor_id
                   FROM turns WHERE id = ?1",
                params![current.as_str()],
            )
            .await?
        else {
            return Err(DbError::Row(format!(
                "job {job_id}'s head walk names missing turn {current}"
            )));
        };
        let turn_job = row.opt_text(0)?;
        let state = row.text(1)?;
        let end_reason = row.opt_text(2)?;
        let ended = row.opt_i64(3)?;
        let predecessor = row.opt_text(4)?;
        if turn_job.as_deref() != Some(job_id) {
            return Err(DbError::Row(format!(
                "job {job_id}'s head walk reached turn {current} of another job"
            )));
        }
        if !(state == "cancelled" && end_reason.as_deref() == Some("launch_refused")) {
            return Ok(Some(WorkHead {
                id: current,
                state,
                end_reason,
                ended,
            }));
        }
        let Some(predecessor) = predecessor else {
            return Ok(None);
        };
        current = predecessor;
    }
    newest_unrefused_turn(cache, job_id).await
}

pub fn rests_after_work(status: &str) -> bool {
    matches!(status, "complete" | "idle" | "failed" | "cancelled")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutTurn {
    pub turn_id: String,
    pub ended_at: i64,
    pub end_reason: cairn_domain::TurnEndReason,
    pub silent_secs: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutTurns {
    pub turns: Vec<CutTurn>,
    pub retry_terminal: Option<cairn_domain::CodexRetryTerminal>,
}

impl CutTurns {
    pub fn head(&self) -> &CutTurn {
        &self.turns[0]
    }
}

const CUT_RUN_LIMIT: usize = 8;

fn cut_reason(state: &str, end_reason: Option<&str>) -> Option<cairn_domain::TurnEndReason> {
    if state != "interrupted" {
        return None;
    }
    end_reason?
        .parse::<cairn_domain::TurnEndReason>()
        .ok()
        .filter(cairn_domain::TurnEndReason::truncates_work)
}

pub async fn cut_turns_at_head_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<CutTurns>> {
    let Some(head) = work_head_turn_conn(conn, job_id).await? else {
        return Ok(None);
    };
    if cut_reason(&head.state, head.end_reason.as_deref()).is_none() {
        return Ok(None);
    }
    let mut recent = Vec::new();
    {
        let mut rows = conn
            .query(
                "SELECT id, state, end_reason, COALESCE(ended_at, updated_at), run_id,
                        COALESCE(started_at, created_at)
                   FROM turns
                  WHERE job_id = ?1
                    AND NOT (state = 'cancelled' AND COALESCE(end_reason, '') = 'launch_refused')
                  ORDER BY created_at DESC, sequence DESC LIMIT ?2",
                params![job_id, (CUT_RUN_LIMIT * 4) as i64],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            recent.push((
                row.text(0)?,
                row.text(1)?,
                row.opt_text(2)?,
                row.opt_i64(3)?.unwrap_or_default(),
                row.opt_text(4)?,
                row.opt_i64(5)?,
            ));
        }
    }
    let start = recent
        .iter()
        .position(|(id, ..)| *id == head.id)
        .unwrap_or(recent.len());
    let mut turns = Vec::new();
    let mut head_run = None;
    if start == recent.len() {
        recent.clear();
        recent.push((
            head.id.clone(),
            head.state.clone(),
            head.end_reason.clone(),
            head.ended.unwrap_or_default(),
            None,
            None,
        ));
    } else {
        recent.drain(..start);
    }
    for (turn_id, state, end_reason, ended_at, run_id, started_at) in
        recent.into_iter().take(CUT_RUN_LIMIT)
    {
        let Some(end_reason) = cut_reason(&state, end_reason.as_deref()) else {
            break;
        };
        if turns.is_empty() {
            head_run = run_id.clone();
        }
        let silent_secs = match (&end_reason, run_id.as_deref(), started_at) {
            (cairn_domain::TurnEndReason::WatchdogRecovery, Some(run_id), Some(started_at)) => {
                silence_before_cut(conn, run_id, &turn_id, started_at, ended_at).await?
            }
            _ => None,
        };
        turns.push(CutTurn {
            turn_id,
            ended_at,
            end_reason,
            silent_secs,
        });
    }
    if turns.is_empty() {
        return Ok(None);
    }
    let retry_terminal = match head_run {
        Some(run_id) => conn
            .query_first_row(
                "SELECT exit_reason FROM runs WHERE id = ?1",
                params![run_id.as_str()],
            )
            .await?
            .map(|row| row.opt_text(0))
            .transpose()?
            .flatten()
            .as_deref()
            .and_then(cairn_domain::CodexRetryTerminal::from_exit_reason),
        None => None,
    };
    Ok(Some(CutTurns {
        turns,
        retry_terminal,
    }))
}

pub async fn ended_on_cut_turns_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<CutTurns>> {
    let status = match conn
        .query_first_row("SELECT status FROM jobs WHERE id = ?1", params![job_id])
        .await?
    {
        Some(row) => row.text(0)?,
        None => return Ok(None),
    };
    if !rests_after_work(&status) {
        return Ok(None);
    }
    cut_turns_at_head_conn(conn, job_id).await
}

async fn silence_before_cut(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: &str,
    started_at: i64,
    ended_at: i64,
) -> DbResult<Option<i64>> {
    let progress = match conn
        .query_first_row(
            "SELECT last_provider_progress_at FROM codex_watchdog_leases
              WHERE run_id = ?1
                AND (provider_turn_id = ?2
                     OR (state IN ('expired', 'recovery_claimed', 'terminalized', 'recovery_failed')
                         AND armed_at >= ?3 AND phase_deadline_at <= ?4))
              ORDER BY provider_turn_id = ?2 DESC, phase_deadline_at DESC LIMIT 1",
            params![run_id, turn_id, started_at, ended_at],
        )
        .await?
    {
        Some(row) => row.i64(0)?,
        None => return Ok(None),
    };
    let silent = ended_at - progress;
    Ok((progress > 0 && silent >= 0).then_some(silent))
}

async fn newest_unrefused_turn(
    cache: &StatementCache<'_>,
    job_id: &str,
) -> DbResult<Option<WorkHead>> {
    let Some(row) = cache
        .first(
            concat!(
                "SELECT t.id, t.state, t.end_reason, COALESCE(t.ended_at, t.updated_at) FROM turns t
              WHERE t.job_id = ?1
                AND NOT (t.state = 'cancelled' AND COALESCE(t.end_reason, '') = 'launch_refused')
                AND NOT ",
                crate::primer_turn_sql!("t"),
                "
              ORDER BY t.created_at DESC, t.sequence DESC LIMIT 1"
            ),
            params![job_id],
        )
        .await?
    else {
        return Ok(None);
    };
    Ok(Some(WorkHead {
        id: row.text(0)?,
        state: row.text(1)?,
        end_reason: row.opt_text(2)?,
        ended: row.opt_i64(3)?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::migrated_test_db;

    const SEED: &str = "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p','w','P','proj','/nonexistent',1,1);
         INSERT INTO jobs(id, project_id, status, created_at, updated_at) VALUES ('job','p','idle',1,1);";

    async fn head(db: &crate::storage::LocalDb) -> DbResult<Option<WorkHead>> {
        db.read(|conn| Box::pin(async move { work_head_turn_conn(conn, "job").await }))
            .await
    }

    #[tokio::test]
    async fn a_refused_launch_streak_past_the_walk_limit_still_finds_the_work_turn() {
        let db = migrated_test_db("job-head-long-streak").await;
        let mut script = format!(
            "{SEED}
             INSERT INTO turns(id, session_id, job_id, sequence, state, end_reason, created_at, updated_at, ended_at)
               VALUES ('work','s','job',0,'interrupted','watchdog_recovery',1,1,1);"
        );
        let streak = WORK_HEAD_WALK_LIMIT + 44;
        for n in 1..=streak {
            let predecessor = if n == 1 {
                "work".to_string()
            } else {
                format!("r{}", n - 1)
            };
            script.push_str(&format!(
                "INSERT INTO turns(id, session_id, job_id, sequence, predecessor_id, state, end_reason, created_at, updated_at)
                   VALUES ('r{n}','s','job',{n},'{predecessor}','cancelled','launch_refused',{at},{at});",
                at = n + 1
            ));
        }
        script.push_str(&format!(
            "UPDATE jobs SET current_turn_id = 'r{streak}' WHERE id = 'job';"
        ));
        db.execute_script(&script).await.unwrap();

        let head = head(&db).await.unwrap().expect("the work turn");
        assert_eq!(head.id, "work");
        assert_eq!(head.end_reason.as_deref(), Some("watchdog_recovery"));
    }

    #[tokio::test]
    async fn a_predecessor_cycle_is_still_an_error() {
        let db = migrated_test_db("job-head-cycle").await;
        db.execute_script(format!(
            "{SEED}
             INSERT INTO turns(id, session_id, job_id, sequence, state, end_reason, created_at, updated_at)
               VALUES ('a','s','job',1,'cancelled','launch_refused',1,1);
             INSERT INTO turns(id, session_id, job_id, sequence, predecessor_id, state, end_reason, created_at, updated_at)
               VALUES ('b','s','job',2,'a','cancelled','launch_refused',2,2);
             UPDATE turns SET predecessor_id = 'b' WHERE id = 'a';
             UPDATE jobs SET current_turn_id = 'b' WHERE id = 'job';"
        ))
        .await
        .unwrap();

        let error = head(&db).await.unwrap_err().to_string();
        assert!(error.contains("cycle"), "{error}");
    }
}
