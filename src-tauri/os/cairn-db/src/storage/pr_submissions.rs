//! PR submissions: the exact heads of a pull request that Cairn observed
//! published for review (docs/recipe-execution.md, "Submission").
//!
//! A submission is written only after its head is seen on the forge (or, for
//! a project without an origin, sealed by the publish step), in the same
//! transaction as whatever settled that publication. Each merge request has a
//! numbered sequence of generations and at most one current row; recording a
//! new head supersedes the current one in the same transaction. Rows are
//! otherwise immutable, which the table's triggers enforce.
//!
//! Every function here takes a [`TrackedConnection`] so callers compose a
//! submission into the transaction that observed the publication. Two
//! concurrent submitters for one merge request conflict on the current row
//! they both supersede and on `idx_pr_submissions_one_current`, so one loses
//! and retries rather than both committing.
//!
//! # What the merge queue cites
//!
//! [`SubmittedHead`] is the submission half of the queue's
//! `AuthorizedExactHead`: the submission id, the producing project, issue,
//! execution, job and node, the merge request, PR number and branch, and the
//! exact head, observed base and generation, with when it was submitted.
//! Approval and priority come from merge authorization, not from here. The
//! queue's check-in carries a `submission_id` naming a row of this table and
//! admits it only while [`is_current_conn`] holds for its head.

use super::{DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::Value;

/// A head observed published, to record as the merge request's current
/// submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSubmission {
    pub project_id: String,
    pub issue_id: String,
    pub execution_id: String,
    pub job_id: String,
    pub node_id: String,
    pub merge_request_id: String,
    /// `None` only for a project without a forge PR.
    pub pr_number: Option<i64>,
    pub branch: String,
    pub head_oid: String,
    pub base_oid: Option<String>,
    pub artifact_id: String,
    pub artifact_version: i64,
    /// The publish attempt that opened the PR, on the first-open path.
    pub publish_attempt_id: Option<String>,
    /// The submission Cairn carried onto a new base to produce this head.
    pub carried_from: Option<String>,
    pub now_ms: i64,
}

/// The identity of one submitted head: what the merge queue's exact-head
/// proof takes from submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmittedHead {
    pub submission_id: String,
    pub project_id: String,
    pub issue_id: String,
    pub execution_id: String,
    pub job_id: String,
    pub node_id: String,
    pub merge_request_id: String,
    pub pr_number: Option<i64>,
    pub branch: String,
    pub head_oid: String,
    pub base_oid: Option<String>,
    pub generation: i64,
    pub submitted_at_ms: i64,
}

/// A stored submission: its head plus the provenance that produced it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submission {
    pub head: SubmittedHead,
    pub artifact_id: String,
    pub artifact_version: i64,
    pub publish_attempt_id: Option<String>,
    pub carried_from: Option<String>,
    pub superseded_at_ms: Option<i64>,
    pub superseded_by: Option<String>,
}

impl Submission {
    pub fn is_current(&self) -> bool {
        self.superseded_at_ms.is_none()
    }

    /// The review fingerprint a submission-gated job is announced under.
    pub fn fingerprint(&self) -> String {
        format!("submission:{}", self.head.submission_id)
    }
}

/// What [`submit_conn`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Submit {
    /// A new generation is now current.
    Recorded(Box<Submission>),
    /// The current submission already names this head; nothing was written.
    Unchanged(Box<Submission>),
}

impl Submit {
    pub fn submission(&self) -> &Submission {
        match self {
            Self::Recorded(submission) | Self::Unchanged(submission) => submission,
        }
    }

    pub fn is_recorded(&self) -> bool {
        matches!(self, Self::Recorded(_))
    }
}

const COLUMNS: &str = "id, project_id, issue_id, execution_id, job_id, node_id, merge_request_id, \
     pr_number, branch, head_oid, base_oid, generation, submitted_at_ms, artifact_id, \
     artifact_version, publish_attempt_id, carried_from, superseded_at_ms, superseded_by";

fn map(row: &crate::turso::Row) -> DbResult<Submission> {
    Ok(Submission {
        head: SubmittedHead {
            submission_id: row.text(0)?,
            project_id: row.text(1)?,
            issue_id: row.text(2)?,
            execution_id: row.text(3)?,
            job_id: row.text(4)?,
            node_id: row.text(5)?,
            merge_request_id: row.text(6)?,
            pr_number: row.opt_i64(7)?,
            branch: row.text(8)?,
            head_oid: row.text(9)?,
            base_oid: row.opt_text(10)?,
            generation: row.i64(11)?,
            submitted_at_ms: row.i64(12)?,
        },
        artifact_id: row.text(13)?,
        artifact_version: row.i64(14)?,
        publish_attempt_id: row.opt_text(15)?,
        carried_from: row.opt_text(16)?,
        superseded_at_ms: row.opt_i64(17)?,
        superseded_by: row.opt_text(18)?,
    })
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

fn opt_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, text)
}

async fn one(
    conn: &TrackedConnection,
    filter: &str,
    params: Vec<Value>,
) -> DbResult<Option<Submission>> {
    let mut rows = conn
        .query(
            format!("SELECT {COLUMNS} FROM pr_submissions WHERE {filter} LIMIT 1"),
            params,
        )
        .await?;
    rows.next().await?.map(|row| map(&row)).transpose()
}

/// Record `new` as its merge request's current submission, in the caller's
/// transaction. Idempotent on the head: when the current submission already
/// names `new.head_oid` this writes nothing and returns it as
/// [`Submit::Unchanged`]. Otherwise it supersedes the current row and inserts
/// the next generation.
pub async fn submit_conn(conn: &TrackedConnection, new: &NewSubmission) -> DbResult<Submit> {
    let current = current_for_merge_request_conn(conn, &new.merge_request_id).await?;
    if let Some(current) = current.as_ref() {
        if current.head.head_oid == new.head_oid {
            return Ok(Submit::Unchanged(Box::new(current.clone())));
        }
    }
    let generation = current.as_ref().map_or(1, |row| row.head.generation + 1);
    let id = uuid::Uuid::new_v4().to_string();
    if let Some(current) = current.as_ref() {
        conn.execute(
            "UPDATE pr_submissions SET superseded_at_ms = ?1, superseded_by = ?2 \
             WHERE id = ?3 AND superseded_at_ms IS NULL",
            vec![
                Value::Integer(new.now_ms),
                text(&id),
                text(&current.head.submission_id),
            ],
        )
        .await?;
    }
    conn.execute(
        "INSERT INTO pr_submissions (id, project_id, issue_id, execution_id, job_id, node_id, \
         merge_request_id, pr_number, branch, head_oid, base_oid, generation, artifact_id, \
         artifact_version, publish_attempt_id, carried_from, submitted_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
        vec![
            text(&id),
            text(&new.project_id),
            text(&new.issue_id),
            text(&new.execution_id),
            text(&new.job_id),
            text(&new.node_id),
            text(&new.merge_request_id),
            new.pr_number.map_or(Value::Null, Value::Integer),
            text(&new.branch),
            text(&new.head_oid),
            opt_text(new.base_oid.as_deref()),
            Value::Integer(generation),
            text(&new.artifact_id),
            Value::Integer(new.artifact_version),
            opt_text(new.publish_attempt_id.as_deref()),
            opt_text(new.carried_from.as_deref()),
            Value::Integer(new.now_ms),
        ],
    )
    .await?;
    let recorded = get_conn(conn, &id)
        .await?
        .ok_or_else(|| super::DbError::Row(format!("pr submission {id} vanished after insert")))?;
    Ok(Submit::Recorded(Box::new(recorded)))
}

pub async fn get_conn(conn: &TrackedConnection, id: &str) -> DbResult<Option<Submission>> {
    one(conn, "id = ?1", vec![text(id)]).await
}

pub async fn current_for_merge_request_conn(
    conn: &TrackedConnection,
    merge_request_id: &str,
) -> DbResult<Option<Submission>> {
    one(
        conn,
        "merge_request_id = ?1 AND superseded_at_ms IS NULL",
        vec![text(merge_request_id)],
    )
    .await
}

/// The issue's current submission. An issue has one PR at a time, so the
/// newest current row is the one in force.
pub async fn current_for_issue_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<Submission>> {
    one(
        conn,
        "issue_id = ?1 AND superseded_at_ms IS NULL ORDER BY submitted_at_ms DESC",
        vec![text(issue_id)],
    )
    .await
}

pub async fn current_for_job_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<Submission>> {
    one(
        conn,
        "job_id = ?1 AND superseded_at_ms IS NULL ORDER BY submitted_at_ms DESC",
        vec![text(job_id)],
    )
    .await
}

/// Whether submission `id` is current and names `head_oid`: the predicate
/// landing and queue ingress hold an exact head to.
pub async fn is_current_conn(conn: &TrackedConnection, id: &str, head_oid: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM pr_submissions \
             WHERE id = ?1 AND head_oid = ?2 AND superseded_at_ms IS NULL",
            vec![text(id), text(head_oid)],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// Every current submission, for boot recovery of what each one owes.
pub async fn all_current(db: &LocalDb) -> DbResult<Vec<Submission>> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM pr_submissions WHERE superseded_at_ms IS NULL"),
        (),
        map,
    )
    .await
}

pub async fn current_for_job(db: &LocalDb, job_id: &str) -> DbResult<Option<Submission>> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { current_for_job_conn(conn, &job_id).await })
    })
    .await
}

pub async fn current_for_issue(db: &LocalDb, issue_id: &str) -> DbResult<Option<Submission>> {
    let issue_id = issue_id.to_string();
    db.read(move |conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move { current_for_issue_conn(conn, &issue_id).await })
    })
    .await
}

/// Whether the job is launched under the submission contract.
pub async fn job_is_gated(db: &LocalDb, job_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(
            "SELECT submission_gate FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
            |row| row.i64(0),
        )
        .await?
        .unwrap_or(0)
        != 0)
}

pub async fn job_is_gated_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT submission_gate FROM jobs WHERE id = ?1",
            vec![text(job_id)],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.i64(0)? != 0,
        None => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> LocalDb {
        let db = super::super::migrated_test_db("pr_submissions").await;
        db.execute(super::super::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','project',1,'T','active',1,1);
             INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('x','build','running',1);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, status, created_at, updated_at)
               VALUES ('j','x','project','i','idle',1,1);
             INSERT INTO merge_requests (id,job_id,project_id,issue_id,source_branch,target_branch,title,status,opened_at,updated_at)
               VALUES ('mr','j','project','i','agent/i','main','PR','open',1,1);",
        )
        .await
        .unwrap();
        db
    }

    fn new(head: &str, now_ms: i64) -> NewSubmission {
        NewSubmission {
            project_id: "project".into(),
            issue_id: "i".into(),
            execution_id: "x".into(),
            job_id: "j".into(),
            node_id: "builder".into(),
            merge_request_id: "mr".into(),
            pr_number: Some(7),
            branch: "agent/i".into(),
            head_oid: head.into(),
            base_oid: Some("base".into()),
            artifact_id: "artifact".into(),
            artifact_version: 1,
            publish_attempt_id: None,
            carried_from: None,
            now_ms,
        }
    }

    async fn submit(db: &LocalDb, new: NewSubmission) -> Submit {
        db.write(move |conn| {
            let new = new.clone();
            Box::pin(async move { submit_conn(conn, &new).await })
        })
        .await
        .unwrap()
    }

    async fn is_current(db: &LocalDb, id: &str, head: &str) -> bool {
        let (id, head) = (id.to_string(), head.to_string());
        db.read(move |conn| {
            let (id, head) = (id.clone(), head.clone());
            Box::pin(async move { is_current_conn(conn, &id, &head).await })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn generations_advance_one_current_row_and_a_repeat_head_writes_nothing() {
        let db = db().await;
        let Submit::Recorded(first) = submit(&db, new("h1", 10)).await else {
            panic!("first head records");
        };
        assert_eq!(first.head.generation, 1);
        assert_eq!(
            first.fingerprint(),
            format!("submission:{}", first.head.submission_id)
        );

        // The same head again, even from a later write, is unchanged.
        let again = submit(&db, new("h1", 11)).await;
        assert_eq!(again, Submit::Unchanged(first.clone()));

        let Submit::Recorded(second) = submit(&db, new("h2", 20)).await else {
            panic!("a new head records");
        };
        assert_eq!(second.head.generation, 2);
        let count = db
            .query_opt("SELECT COUNT(*) FROM pr_submissions", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(count, Some(2));

        let first_now = db
            .read({
                let id = first.head.submission_id.clone();
                move |conn| {
                    let id = id.clone();
                    Box::pin(async move { get_conn(conn, &id).await })
                }
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_now.superseded_at_ms, Some(20));
        assert_eq!(
            first_now.superseded_by.as_deref(),
            Some(second.head.submission_id.as_str())
        );

        assert_eq!(
            current_for_job(&db, "j").await.unwrap(),
            Some(*second.clone())
        );
        assert_eq!(
            current_for_issue(&db, "i").await.unwrap(),
            Some(*second.clone())
        );
        assert!(is_current(&db, &second.head.submission_id, "h2").await);
        assert!(!is_current(&db, &second.head.submission_id, "h1").await);
        assert!(!is_current(&db, &first.head.submission_id, "h1").await);

        // Returning to an earlier head is a new generation, never a revival.
        let Submit::Recorded(third) = submit(&db, new("h1", 30)).await else {
            panic!("an earlier head records again");
        };
        assert_eq!(third.head.generation, 3);
        assert!(!is_current(&db, &first.head.submission_id, "h1").await);
    }

    #[tokio::test]
    async fn rows_are_immutable_and_superseded_once() {
        let db = db().await;
        let Submit::Recorded(first) = submit(&db, new("h1", 10)).await else {
            panic!("records");
        };
        let id = first.head.submission_id.clone();
        let moved = db
            .execute(
                "UPDATE pr_submissions SET head_oid = 'h9' WHERE id = ?1",
                (id.as_str(),),
            )
            .await;
        assert!(moved.is_err(), "the head of a submission never changes");

        submit(&db, new("h2", 20)).await;
        let again = db
            .execute(
                "UPDATE pr_submissions SET superseded_at_ms = 99, superseded_by = 'other' WHERE id = ?1",
                (id.as_str(),),
            )
            .await;
        assert!(again.is_err(), "a submission is superseded once");
    }

    #[tokio::test]
    async fn a_second_current_row_for_one_merge_request_is_refused() {
        let db = db().await;
        submit(&db, new("h1", 10)).await;
        let duplicate = db
            .execute(
                "INSERT INTO pr_submissions (id, project_id, issue_id, execution_id, job_id, node_id, \
                 merge_request_id, branch, head_oid, generation, artifact_id, artifact_version, \
                 submitted_at_ms) VALUES ('dup','project','i','x','j','builder','mr','b','h2',2,'a',1,1)",
                (),
            )
            .await;
        assert!(
            duplicate.is_err(),
            "one current submission per merge request"
        );
    }

    #[tokio::test]
    async fn the_gate_reads_the_jobs_stamp() {
        let db = db().await;
        assert!(!job_is_gated(&db, "j").await.unwrap());
        db.execute("UPDATE jobs SET submission_gate = 1 WHERE id = 'j'", ())
            .await
            .unwrap();
        assert!(job_is_gated(&db, "j").await.unwrap());
        assert!(!job_is_gated(&db, "missing").await.unwrap());
    }
}
