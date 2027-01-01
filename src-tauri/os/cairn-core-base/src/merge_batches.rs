use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Row};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchState {
    Sealing,
    Active,
    Merged,
    Abandoned,
}

impl BatchState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sealing => "sealing",
            Self::Active => "active",
            Self::Merged => "merged",
            Self::Abandoned => "abandoned",
        }
    }

    fn parse(value: &str) -> DbResult<Self> {
        [Self::Sealing, Self::Active, Self::Merged, Self::Abandoned]
            .into_iter()
            .find(|state| state.as_str() == value)
            .ok_or_else(|| DbError::internal(format!("unknown merge batch state `{value}`")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeBatch {
    pub id: String,
    pub project_id: String,
    pub seq: i64,
    pub branch: String,
    pub parent_thread_id: Option<String>,
    pub issue_id: Option<String>,
    pub execution_id: Option<String>,
    pub state: BatchState,
    pub remediation_execution_id: Option<String>,
    lane_retries: i64,
    lane_retry_head: Option<String>,
}

impl MergeBatch {
    pub fn lane_retries_at(&self, head: &str) -> i64 {
        if self.lane_retry_head.as_deref() == Some(head) {
            self.lane_retries
        } else {
            0
        }
    }
}

const SELECT: &str = "SELECT id, project_id, seq, branch, parent_thread_id, issue_id, execution_id,
            state, remediation_execution_id, lane_retries, lane_retry_head
     FROM merge_batches";

fn map(row: &Row) -> DbResult<MergeBatch> {
    Ok(MergeBatch {
        id: row.text(0)?,
        project_id: row.text(1)?,
        seq: row.i64(2)?,
        branch: row.text(3)?,
        parent_thread_id: row.opt_text(4)?,
        issue_id: row.opt_text(5)?,
        execution_id: row.opt_text(6)?,
        state: BatchState::parse(&row.text(7)?)?,
        remediation_execution_id: row.opt_text(8)?,
        lane_retries: row.i64(9)?,
        lane_retry_head: row.opt_text(10)?,
    })
}

pub async fn get(db: &LocalDb, id: &str) -> Result<Option<MergeBatch>, String> {
    db.query_opt(format!("{SELECT} WHERE id = ?1"), params![id], map)
        .await
        .map_err(|error| error.to_string())
}

pub async fn open(db: &LocalDb, project_id: &str) -> Result<Option<MergeBatch>, String> {
    db.query_opt(
        format!("{SELECT} WHERE project_id = ?1 AND state IN ('sealing', 'active')"),
        params![project_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone)]
pub struct OpenBatchRow {
    pub id: String,
    pub seq: i64,
    pub state: BatchState,
    pub issue_number: Option<i64>,
    pub remediating: bool,
}

pub type ProjectName = (String, String, String);

pub async fn list_open(
    db: &LocalDb,
    project_id: Option<&str>,
) -> Result<Vec<(ProjectName, OpenBatchRow)>, String> {
    db.query_all(
        "SELECT p.id, p.key, p.name, b.id, b.seq, b.state, i.number,
                b.remediation_execution_id IS NOT NULL
           FROM merge_batches b JOIN projects p ON p.id = b.project_id
           LEFT JOIN issues i ON i.id = b.issue_id
          WHERE b.state IN ('sealing', 'active') AND (?1 IS NULL OR b.project_id = ?1)",
        params![project_id],
        |row| {
            Ok((
                (row.text(0)?, row.text(1)?, row.text(2)?),
                OpenBatchRow {
                    id: row.text(3)?,
                    seq: row.i64(4)?,
                    state: BatchState::parse(&row.text(5)?)?,
                    issue_number: row.opt_i64(6)?,
                    remediating: row.i64(7)? != 0,
                },
            ))
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn of_issue(db: &LocalDb, issue_id: &str) -> Result<Option<MergeBatch>, String> {
    db.query_opt(
        format!("{SELECT} WHERE issue_id = ?1 AND issue_id IS NOT NULL"),
        params![issue_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn begin(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    parent_thread_id: Option<&str>,
) -> Result<Option<MergeBatch>, String> {
    let (id, project, key, thread) = (
        uuid::Uuid::now_v7().to_string(),
        project_id.to_owned(),
        project_key.to_owned(),
        parent_thread_id.map(str::to_owned),
    );
    let inserted = {
        let id = id.clone();
        db.write(move |conn| {
            let (id, project, key, thread) =
                (id.clone(), project.clone(), key.clone(), thread.clone());
            Box::pin(async move {
                Ok(conn
                    .execute(
                        "INSERT INTO merge_batches
                         (id, project_id, seq, branch, parent_thread_id, created_at, updated_at)
                     SELECT ?1, ?2, next.seq, 'batch/' || ?3 || '-' || next.seq, ?4,
                            unixepoch(), unixepoch()
                       FROM (SELECT COALESCE(MAX(seq), 0) + 1 AS seq
                               FROM merge_batches WHERE project_id = ?2) next
                      WHERE NOT EXISTS (SELECT 1 FROM merge_batches
                                         WHERE project_id = ?2 AND state IN ('sealing', 'active'))",
                        params![
                            id.as_str(),
                            project.as_str(),
                            key.as_str(),
                            thread.as_deref()
                        ],
                    )
                    .await?)
            })
        })
        .await
        .map_err(|error| error.to_string())?
    };
    if inserted == 0 {
        return Ok(None);
    }
    get(db, &id).await
}

pub async fn name_issue(db: &LocalDb, id: &str, issue_id: &str) -> Result<bool, String> {
    changed(
        db,
        "UPDATE merge_batches SET issue_id = ?2, updated_at = unixepoch()
         WHERE id = ?1 AND state = 'sealing' AND issue_id IS NULL",
        params![id, issue_id],
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedMember {
    pub member_id: String,
    pub head: String,
    pub commit: String,
}

pub async fn seal(
    db: &LocalDb,
    batch: &MergeBatch,
    execution_id: &str,
    sealed: &[SealedMember],
) -> Result<bool, String> {
    if sealed.is_empty() {
        return Err("a batch seals at least one pull request".into());
    }
    let (id, seq, execution, sealed) = (
        batch.id.clone(),
        batch.seq,
        execution_id.to_owned(),
        sealed.to_vec(),
    );
    let written = db
        .write(move |conn| {
            let (id, execution, sealed) = (id.clone(), execution.clone(), sealed.clone());
            Box::pin(async move {
                for member in &sealed {
                    let moved = conn
                        .execute(
                            "UPDATE batch_merge_members
                                SET status = 'sealed', batch_seq = ?4, squash_commit_sha = ?5,
                                    batch_issue_id = (SELECT issue_id FROM merge_batches
                                                       WHERE id = ?1 AND state = 'sealing'),
                                    updated_at = unixepoch()
                              WHERE id = ?2 AND head_sha = ?3 AND status = 'batched'",
                            params![
                                id.as_str(),
                                member.member_id.as_str(),
                                member.head.as_str(),
                                seq,
                                member.commit.as_str()
                            ],
                        )
                        .await?;
                    if moved != 1 {
                        return Err(DbError::internal(SEAL_RACED));
                    }
                }
                let activated = conn
                    .execute(
                        "UPDATE merge_batches
                            SET state = 'active', execution_id = ?2, updated_at = unixepoch()
                          WHERE id = ?1 AND state = 'sealing'",
                        params![id.as_str(), execution.as_str()],
                    )
                    .await?;
                if activated != 1 {
                    return Err(DbError::internal(SEAL_RACED));
                }
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string());
    match written {
        Ok(()) => Ok(true),
        Err(error) if error.contains(SEAL_RACED) => Ok(false),
        Err(error) => Err(error),
    }
}

const SEAL_RACED: &str = "a batch member changed while it was being sealed";

pub async fn record_remediation(
    db: &LocalDb,
    id: &str,
    execution_id: &str,
) -> Result<bool, String> {
    changed(
        db,
        "UPDATE merge_batches SET remediation_execution_id = ?2, updated_at = unixepoch()
         WHERE id = ?1 AND state = 'active' AND remediation_execution_id IS NULL",
        params![id, execution_id],
    )
    .await
}

pub async fn note_lane_retry(db: &LocalDb, batch: &MergeBatch, head: &str) -> Result<bool, String> {
    changed(
        db,
        "UPDATE merge_batches
            SET lane_retries = ?3, lane_retry_head = ?4, updated_at = unixepoch()
          WHERE id = ?1 AND state = 'active' AND lane_retries = ?2
            AND COALESCE(lane_retry_head, '') = ?5",
        params![
            batch.id.as_str(),
            batch.lane_retries,
            batch.lane_retries_at(head) + 1,
            head,
            batch.lane_retry_head.as_deref().unwrap_or_default()
        ],
    )
    .await
}

pub async fn finish_merged(db: &LocalDb, id: &str) -> Result<bool, String> {
    changed(
        db,
        "UPDATE merge_batches SET state = 'merged', updated_at = unixepoch()
         WHERE id = ?1 AND state = 'active'
           AND NOT EXISTS (SELECT 1 FROM batch_merge_members m
                            WHERE m.batch_issue_id = merge_batches.issue_id
                              AND m.batch_issue_id IS NOT NULL AND m.status = 'sealed')",
        params![id],
    )
    .await
}

pub async fn abandon(db: &LocalDb, id: &str) -> Result<bool, String> {
    let id = id.to_owned();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE batch_merge_members
                    SET status = 'batched', batch_issue_id = NULL, batch_seq = NULL,
                        squash_commit_sha = NULL, updated_at = unixepoch()
                  WHERE status = 'sealed' AND batch_issue_id IS NOT NULL
                    AND batch_issue_id = (SELECT issue_id FROM merge_batches
                                           WHERE id = ?1 AND state = 'active')",
                params![id.as_str()],
            )
            .await?;
            let abandoned = conn
                .execute(
                    "UPDATE merge_batches SET state = 'abandoned', updated_at = unixepoch()
                      WHERE id = ?1 AND state IN ('sealing', 'active')",
                    params![id.as_str()],
                )
                .await?;
            Ok(abandoned == 1)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn changed(
    db: &LocalDb,
    sql: &str,
    params: impl cairn_db::turso::IntoParams,
) -> Result<bool, String> {
    db.execute(sql, params)
        .await
        .map(|changed| changed == 1)
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch_merge_members::{self as members, MemberStatus};
    use cairn_db::storage::TEST_PROJECT_SQL;

    async fn seeded() -> (tempfile::TempDir, LocalDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("batches.db"))
            .await
            .unwrap();
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        for (id, enrolled) in [("a", 10), ("b", 20)] {
            db.execute_script(format!(
                "INSERT INTO merge_requests
                     (id, job_id, project_id, title, source_branch, target_branch, head_sha,
                      opened_at, updated_at)
                   VALUES ('mr-{id}', 'j-{id}', 'project', 'PR', '{id}', 'main', 'h-{id}', 1, 1);
                 INSERT INTO batch_merge_members
                     (id, project_id, merge_request_id, job_id, head_sha, merge_method, actor_kind,
                      surface, notification_destination, enrolled_at, updated_at)
                   VALUES ('{id}', 'project', 'mr-{id}', 'j-{id}', 'h-{id}', 'squash', 'agent',
                           'agent-resource-write', 'armer', {enrolled}, {enrolled});"
            ))
            .await
            .unwrap();
        }
        (dir, db)
    }

    fn sealed(id: &str, head: &str) -> SealedMember {
        SealedMember {
            member_id: id.into(),
            head: head.into(),
            commit: format!("c-{id}"),
        }
    }

    #[tokio::test]
    async fn a_project_holds_one_open_batch_and_an_abandoned_one_returns_its_members_in_line() {
        let (_dir, db) = seeded().await;
        let batch = begin(&db, "project", "p", Some("t"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((batch.seq, batch.branch.as_str()), (1, "batch/p-1"));
        assert!(begin(&db, "project", "p", None).await.unwrap().is_none());
        db.execute(
            "INSERT INTO merge_batches (id, project_id, seq, branch, created_at, updated_at)
             VALUES ('second', 'project', 9, 'batch/p-9', 1, 1)",
            (),
        )
        .await
        .unwrap_err();

        assert!(name_issue(&db, &batch.id, "i-batch").await.unwrap());
        assert!(!name_issue(&db, &batch.id, "i-other").await.unwrap());
        let raced = [sealed("a", "h-a"), sealed("b", "moved")];
        assert!(!seal(&db, &batch, "e", &raced).await.unwrap());
        assert_eq!(
            members::get(&db, "a").await.unwrap().unwrap().status,
            MemberStatus::Batched,
            "a raced seal takes nobody"
        );

        let both = [sealed("a", "h-a"), sealed("b", "h-b")];
        assert!(seal(&db, &batch, "e", &both).await.unwrap());
        let member = members::get(&db, "a").await.unwrap().unwrap();
        assert_eq!(member.status, MemberStatus::Sealed);
        assert_eq!(member.batch_issue_id.as_deref(), Some("i-batch"));
        assert_eq!(member.squash_commit_sha.as_deref(), Some("c-a"));
        assert!(members::waiting(&db, "project").await.unwrap().is_empty());
        assert!(
            !finish_merged(&db, &batch.id).await.unwrap(),
            "a sealed member still owes its resolution"
        );
        assert!(record_remediation(&db, &batch.id, "e2").await.unwrap());
        assert!(!record_remediation(&db, &batch.id, "e3").await.unwrap());

        for (head, retries) in [("h1", 1), ("h1", 2), ("h2", 1)] {
            let row = get(&db, &batch.id).await.unwrap().unwrap();
            assert!(note_lane_retry(&db, &row, head).await.unwrap());
            assert!(!note_lane_retry(&db, &row, head).await.unwrap());
            let row = get(&db, &batch.id).await.unwrap().unwrap();
            assert_eq!(row.lane_retries_at(head), retries, "each head has its own");
        }

        assert!(abandon(&db, &batch.id).await.unwrap());
        let waiting = members::waiting(&db, "project").await.unwrap();
        assert_eq!(
            waiting
                .iter()
                .map(|member| (member.request.id.as_str(), member.enrolled_at))
                .collect::<Vec<_>>(),
            [("a", 10), ("b", 20)]
        );
        let next = begin(&db, "project", "p", None).await.unwrap().unwrap();
        assert_eq!(next.seq, 2);
    }
}
