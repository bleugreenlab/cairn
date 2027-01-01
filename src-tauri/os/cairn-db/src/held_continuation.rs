use crate::storage::{DbResult, LocalDb, QueryConn, RowExt, TrackedConnection};
use crate::turso::params;

// WHY: holds saved by earlier builds name their turn under the two preclaimed keys.
pub fn carried_turns(resume_json: &str) -> Vec<String> {
    let Ok(saved) = serde_json::from_str::<serde_json::Value>(resume_json) else {
        return Vec::new();
    };
    let listed = saved
        .get("carried_turns")
        .and_then(|turns| turns.as_array())
        .into_iter()
        .flatten();
    ["preclaimed_successor_turn_id", "preclaimed_retry_turn_id"]
        .into_iter()
        .filter_map(|key| saved.get(key))
        .chain(listed)
        .filter_map(|turn| turn.as_str())
        .map(str::to_string)
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarryingHold {
    pub id: String,
    pub owes: bool,
    pub continued_by: Option<String>,
}

// WHY: a claim resolves the hold before its launch has a turn, and a failed launch puts the hold
// back. Until the job's head moves past both, a resolved hold still owes what it carries.
const CARRYING_HOLDS: &str = "SELECT h.id, h.resume_json,
        h.state = 'active' OR (h.state = 'resolved' AND j.status <> 'cancelled' AND COALESCE(
          head.id = h.turn_id OR (head.predecessor_id = h.turn_id
            AND (head.state = 'pending' OR (head.state = 'cancelled'
              AND (head.end_reason = 'launch_refused' OR (head.started_at IS NULL
                AND head.end_reason IN ('orphaned_pending', 'host_restart')))))), 0))
   FROM turns t
   JOIN provider_limit_holds h ON h.job_id = t.job_id
   JOIN jobs j ON j.id = h.job_id
   LEFT JOIN turns head ON head.id = j.current_turn_id
  WHERE t.id = ?1 AND h.kind = 'resume' AND instr(h.resume_json, ?1) > 0
  ORDER BY h.state = 'active' DESC, h.created_at DESC, h.updated_at DESC, h.state = 'resolved' DESC";

pub async fn hold_carrying_conn(
    conn: &TrackedConnection,
    turn_id: &str,
) -> DbResult<Option<CarryingHold>> {
    let mut rows = conn.query(CARRYING_HOLDS, params![turn_id]).await?;
    while let Some(row) = rows.next().await? {
        let resume_json = row.text(1)?;
        if !carried_turns(&resume_json)
            .iter()
            .any(|turn| turn == turn_id)
        {
            continue;
        }
        return Ok(Some(CarryingHold {
            id: row.text(0)?,
            owes: row.i64(2)? != 0,
            continued_by: serde_json::from_str::<serde_json::Value>(&resume_json)
                .ok()
                .and_then(|saved| Some(saved.get("continued_by")?.as_str()?.to_string())),
        }));
    }
    Ok(None)
}

// WHY: an active hold is skipped because the launch that takes it retires it only if its saved
// input is unchanged; that retirement records the turn itself.
pub async fn record_continued_by_conn(
    conn: &TrackedConnection,
    job_id: &str,
    carried: &[String],
    turn_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT id, resume_json FROM provider_limit_holds
              WHERE job_id = ?1 AND kind = 'resume' AND state <> 'active' AND resume_json IS NOT NULL",
            params![job_id],
        )
        .await?;
    let mut holds = Vec::new();
    while let Some(row) = rows.next().await? {
        if carried_turns(&row.text(1)?)
            .iter()
            .any(|turn| carried.contains(turn))
        {
            holds.push(row.text(0)?);
        }
    }
    drop(rows);
    for hold in holds {
        conn.execute(
            "UPDATE provider_limit_holds
                SET resume_json = json_set(resume_json, '$.continued_by', ?2) WHERE id = ?1",
            params![hold.as_str(), turn_id],
        )
        .await?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Continuation {
    pub turn_id: String,
    pub state: String,
    pub started_at: Option<i64>,
    pub end_reason: Option<String>,
    pub held: bool,
}

async fn turn_conn(conn: &TrackedConnection, turn_id: &str) -> DbResult<Option<Continuation>> {
    conn.query_first_row(
        "SELECT id, state, started_at, end_reason FROM turns WHERE id = ?1",
        params![turn_id],
    )
    .await?
    .map(|row| {
        Ok(Continuation {
            turn_id: row.text(0)?,
            state: row.text(1)?,
            started_at: row.opt_i64(2)?,
            end_reason: row.opt_text(3)?,
            held: false,
        })
    })
    .transpose()
}

// WHY: a hold settles the turn an answer was minted with, and its release starts another. Only the
// hold knows which turn took the answer: a later turn of the job may have nothing to do with it.
pub async fn continuation_through_holds(
    db: &LocalDb,
    first_turn_id: &str,
) -> DbResult<Option<Continuation>> {
    let first_turn_id = first_turn_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let Some(first) = turn_conn(conn, &first_turn_id).await? else {
                return Ok(None);
            };
            if !matches!(first.state.as_str(), "pending" | "cancelled") {
                return Ok(Some(first));
            }
            let Some(hold) = hold_carrying_conn(conn, &first_turn_id).await? else {
                return Ok(Some(first));
            };
            let continued = match hold.continued_by.as_deref() {
                Some(turn_id) => turn_conn(conn, turn_id).await?,
                None => None,
            };
            Ok(Some(match continued {
                Some(turn) if turn.state != "cancelled" || !hold.owes => turn,
                _ => Continuation {
                    held: hold.owes,
                    ..first
                },
            }))
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::migrated_test_db;

    const SEED: &str = "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p','w','P','proj','/nonexistent',1,1);
         INSERT INTO jobs(id, project_id, status, created_at, updated_at) VALUES ('job','p','idle',1,1);
         INSERT INTO turns(id, session_id, job_id, sequence, state, end_reason, created_at, updated_at)
           VALUES ('answer','s','job',1,'cancelled','launch_refused',1,1);
         UPDATE jobs SET current_turn_id='answer' WHERE id='job';
         INSERT INTO provider_limit_holds(id, job_id, turn_id, backend, boundary_source, kind, resume_json, created_at, updated_at)
           VALUES ('hold','job','answer','claude','queue','resume','{\"carried_turns\":[\"answer\"]}',2,2);";

    fn turn(id: &str, sequence: i64, state: &str, started: &str, end_reason: &str) -> String {
        format!(
            "INSERT INTO turns(id, session_id, job_id, sequence, predecessor_id, state, started_at, end_reason, created_at, updated_at)
               VALUES ('{id}','s','job',{sequence},'answer','{state}',{started},{end_reason},3,3);
             UPDATE jobs SET current_turn_id='{id}' WHERE id='job';"
        )
    }

    #[tokio::test]
    async fn an_answer_is_followed_only_through_the_hold_that_carried_it() {
        let db = migrated_test_db("held-continuation").await;
        db.execute_script(SEED).await.unwrap();
        let steps = [
            ("a hold waits", String::new(), ("answer", true)),
            (
                "its claim has no turn yet",
                "UPDATE provider_limit_holds SET state='resolved', resolved_at=3;".to_string(),
                ("answer", true),
            ),
            (
                "its launch is not recorded yet",
                turn("next", 2, "pending", "NULL", "NULL"),
                ("answer", true),
            ),
            (
                "its launch was refused and is about to be put back",
                "UPDATE turns SET state='cancelled', end_reason='launch_refused' WHERE id='next';
                 UPDATE provider_limit_holds SET resume_json=json_set(resume_json,'$.continued_by','next');"
                    .to_string(),
                ("answer", true),
            ),
            (
                "its launch runs",
                "UPDATE turns SET state='running', end_reason=NULL, started_at=4 WHERE id='next';"
                    .to_string(),
                ("next", false),
            ),
            (
                "an unrelated turn follows a hold that never delivered",
                "UPDATE provider_limit_holds SET resume_json=json_remove(resume_json,'$.continued_by');"
                    .to_string(),
                ("answer", false),
            ),
            (
                "a message took the hold with it",
                "UPDATE provider_limit_holds SET state='superseded', resume_json=json_set(resume_json,'$.continued_by','next');"
                    .to_string(),
                ("next", false),
            ),
            (
                "an earlier build's hold",
                "UPDATE provider_limit_holds SET state='resolved', resume_json='{\"preclaimed_successor_turn_id\":\"answer\",\"continued_by\":\"next\"}';"
                    .to_string(),
                ("next", false),
            ),
            (
                "a hold that carried something else",
                "UPDATE provider_limit_holds SET resume_json='{\"carried_turns\":[\"other\"],\"continued_by\":\"answer\"}';"
                    .to_string(),
                ("answer", false),
            ),
        ];
        for (step, sql, expected) in steps {
            if !sql.is_empty() {
                db.execute_script(&sql).await.unwrap();
            }
            let reached = continuation_through_holds(&db, "answer")
                .await
                .unwrap()
                .unwrap();
            assert_eq!((reached.turn_id.as_str(), reached.held), expected, "{step}");
        }
    }
}
