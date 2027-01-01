use std::collections::HashMap;

use turso::Value;

use super::super::{DbResult, RowExt, TrackedConnection};
use crate::sql::{placeholders, IN_LIST_CHUNK};

pub fn job_session_spans(jobs: usize) -> String {
    format!(
        "SELECT job_id, session_id, run_seq, \
         (SELECT MAX(turn.sequence) FROM turns turn WHERE turn.session_id = runs.session_id) \
         FROM runs WHERE job_id IN ({}) AND session_id IS NOT NULL",
        placeholders(jobs)
    )
}

pub const JOB_TURNS: &str = "SELECT turn.id, turn.session_id, turn.sequence FROM turns turn \
     WHERE turn.session_id IN \
     (SELECT session_id FROM runs WHERE job_id = ?1 AND session_id IS NOT NULL)";

#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionSpan {
    session_id: String,
    offset: i64,
    last: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobTurnNumbers {
    spans: Vec<SessionSpan>,
}

impl JobTurnNumbers {
    pub fn from_sessions(sessions: impl IntoIterator<Item = (String, Option<i64>, i64)>) -> Self {
        let mut sessions: Vec<_> = sessions.into_iter().collect();
        sessions.sort_by(|a, b| (a.1.is_none(), a.1, &a.0).cmp(&(b.1.is_none(), b.1, &b.0)));
        let mut offset = 0;
        let spans = sessions
            .into_iter()
            .map(|(session_id, _, last)| {
                let last = last.max(0);
                let span = SessionSpan {
                    session_id,
                    offset,
                    last,
                };
                offset += last;
                span
            })
            .collect();
        Self { spans }
    }

    pub fn number(&self, session_id: &str, sequence: i64) -> Option<i64> {
        if sequence < 1 {
            return None;
        }
        self.spans
            .iter()
            .find(|span| span.session_id == session_id)
            .map(|span| span.offset + sequence)
    }

    pub fn locate(&self, number: i64) -> Option<(&str, i64)> {
        if number < 1 {
            return None;
        }
        self.spans
            .iter()
            .find(|span| number > span.offset && number <= span.offset + span.last)
            .map(|span| (span.session_id.as_str(), number - span.offset))
    }
}

pub async fn job_turn_numbers(conn: &TrackedConnection, job_id: &str) -> DbResult<JobTurnNumbers> {
    let mut numbers = jobs_turn_numbers(conn, &[job_id.to_string()]).await?;
    Ok(numbers.remove(job_id).unwrap_or_default())
}

pub async fn jobs_turn_numbers(
    conn: &TrackedConnection,
    job_ids: &[String],
) -> DbResult<HashMap<String, JobTurnNumbers>> {
    type Sessions = HashMap<String, (Option<i64>, i64)>;
    let mut jobs: HashMap<String, Sessions> = HashMap::new();
    for chunk in job_ids.chunks(IN_LIST_CHUNK) {
        let params: Vec<Value> = chunk.iter().cloned().map(Value::Text).collect();
        let mut rows = conn.query(&job_session_spans(chunk.len()), params).await?;
        while let Some(row) = rows.next().await? {
            let (run_seq, last) = (row.opt_i64(2)?, row.opt_i64(3)?.unwrap_or(0));
            let entry = jobs
                .entry(row.text(0)?)
                .or_default()
                .entry(row.text(1)?)
                .or_insert((run_seq, last));
            entry.0 = match (entry.0, run_seq) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
    }
    Ok(jobs
        .into_iter()
        .map(|(job, sessions)| {
            let numbers = JobTurnNumbers::from_sessions(
                sessions
                    .into_iter()
                    .map(|(session, (first_run, last))| (session, first_run, last)),
            );
            (job, numbers)
        })
        .collect())
}

pub async fn job_turn_number_map(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<HashMap<String, i32>> {
    let numbers = job_turn_numbers(conn, job_id).await?;
    let mut rows = conn.query(JOB_TURNS, (job_id,)).await?;
    let mut map = HashMap::new();
    while let Some(row) = rows.next().await? {
        let (turn, session, sequence) = (row.text(0)?, row.text(1)?, row.i64(2)?);
        if let Some(number) = numbers
            .number(&session, sequence)
            .and_then(|number| i32::try_from(number).ok())
        {
            map.insert(turn, number);
        }
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, query_plan};

    fn numbers(sessions: &[(&str, Option<i64>, i64)]) -> JobTurnNumbers {
        JobTurnNumbers::from_sessions(
            sessions
                .iter()
                .map(|(session, first, last)| (session.to_string(), *first, *last)),
        )
    }

    #[test]
    fn later_sessions_continue_after_the_ones_before_them() {
        let numbers = numbers(&[
            ("c", Some(4), 2),
            ("a", Some(1), 30),
            ("empty", Some(3), 0),
            ("b", Some(2), 4),
        ]);
        assert_eq!(numbers.number("a", 7), Some(7));
        assert_eq!(numbers.number("b", 1), Some(31));
        assert_eq!(numbers.number("c", 2), Some(36));
        assert_eq!(numbers.number("absent", 1), None);
        assert_eq!(numbers.number("b", 0), None);
        for (number, expected) in [
            (1, Some(("a", 1))),
            (30, Some(("a", 30))),
            (31, Some(("b", 1))),
            (34, Some(("b", 4))),
            (36, Some(("c", 2))),
            (37, None),
            (0, None),
            (-3, None),
        ] {
            assert_eq!(numbers.locate(number), expected, "{number}");
        }
    }

    #[tokio::test]
    async fn stored_turns_number_across_sessions_with_holes_and_shared_runs() {
        let db = migrated_test_db("job-turn-numbers").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','proj','/nonexistent',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at) VALUES
               ('job','p','complete',1,1), ('other','p','complete',1,1);
             INSERT INTO runs(id, job_id, session_id, run_seq, created_at, updated_at) VALUES
               ('r1','job','s1',1,1,1), ('r2','job','s1',2,2,2), ('r3','job','s2',3,3,3),
               ('r4','job',NULL,4,4,4), ('r5','other','s9',1,5,5);
             INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at) VALUES
               ('t1','s1','r1',1,1,1), ('t3','s1','r2',3,2,2),
               ('u1','s2','r3',1,3,3), ('u2','s2',NULL,2,4,4), ('x1','s9','r5',1,5,5);",
        )
        .await
        .unwrap();
        let (map, numbers) = db
            .read(|conn| {
                Box::pin(async move {
                    Ok((
                        job_turn_number_map(conn, "job").await?,
                        job_turn_numbers(conn, "job").await?,
                    ))
                })
            })
            .await
            .unwrap();
        let expected: HashMap<String, i32> = [("t1", 1), ("t3", 3), ("u1", 4), ("u2", 5)]
            .into_iter()
            .map(|(turn, number)| (turn.to_string(), number))
            .collect();
        assert_eq!(map, expected);
        assert_eq!(numbers.locate(2), Some(("s1", 2)), "a hole stays a hole");
        assert_eq!(numbers.locate(5), Some(("s2", 2)));
        assert_eq!(numbers.locate(6), None);

        let both = db
            .read(|conn| {
                Box::pin(async move {
                    jobs_turn_numbers(conn, &["job".into(), "other".into(), "absent".into()]).await
                })
            })
            .await
            .unwrap();
        assert_eq!(both.len(), 2);
        assert_eq!(both["job"], numbers);
        assert_eq!(both["other"].number("s9", 1), Some(1));
        assert_eq!(both["other"].number("s1", 1), None);

        for (sql, binds) in [
            (job_session_spans(1), vec!["job".into()]),
            (job_session_spans(2), vec!["job".into(), "other".into()]),
            (JOB_TURNS.to_string(), vec!["job".into()]),
        ] {
            let plan = query_plan(&db, &sql, binds).await;
            assert!(plan.contains("idx_runs_job_id"), "{sql}\n{plan}");
            assert!(plan.contains("idx_turns_session"), "{sql}\n{plan}");
            assert!(!plan.contains("SCAN"), "{sql}\n{plan}");
        }
    }
}
