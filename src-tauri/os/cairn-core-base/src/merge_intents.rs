use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::{params, Row};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMergeIntent {
    pub id: String,
    pub merge_request_id: String,
    pub head_sha: String,
    pub actor_kind: String,
    pub actor_identity: Option<String>,
    pub surface: String,
    pub notification_destination: String,
    pub method: String,
    pub precondition: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeIntentState {
    Armed,
    Landing,
    Settled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeIntent {
    pub request: NewMergeIntent,
    pub job_id: String,
    pub state: MergeIntentState,
    pub outcome: Option<String>,
    pub settled_at: Option<i64>,
    pub notified: bool,
}

const SELECT: &str =
    "SELECT i.intent_id, i.merge_request_id, i.head_sha, i.actor_kind, i.actor_identity,
            i.surface, i.notification_destination, i.method, i.precondition,
            mr.job_id, i.state, i.outcome, i.notified, i.settled_at
     FROM merge_intents i JOIN merge_requests mr ON mr.id = i.merge_request_id";

fn map(row: &Row) -> DbResult<MergeIntent> {
    let outcome = row.opt_text(11)?;
    let state = if outcome.is_some() {
        MergeIntentState::Settled
    } else if row.text(10)? == "landing" {
        MergeIntentState::Landing
    } else {
        MergeIntentState::Armed
    };
    Ok(MergeIntent {
        request: NewMergeIntent {
            id: row.text(0)?,
            merge_request_id: row.text(1)?,
            head_sha: row.text(2)?,
            actor_kind: row.text(3)?,
            actor_identity: row.opt_text(4)?,
            surface: row.text(5)?,
            notification_destination: row.text(6)?,
            method: row.text(7)?,
            precondition: row.opt_text(8)?,
        },
        job_id: row.text(9)?,
        state,
        outcome,
        settled_at: row.opt_i64(13)?,
        notified: row.i64(12)? != 0,
    })
}

pub async fn arm(db: &LocalDb, request: &NewMergeIntent) -> Result<bool, String> {
    db.execute(
        "INSERT INTO merge_intents (
             merge_request_id, intent_id, head_sha, actor_kind, actor_identity, surface,
             notification_destination, method, precondition
         )
         SELECT id, ?2, head_sha, ?4, ?5, ?6, ?7, ?8, ?9
         FROM merge_requests WHERE id = ?1 AND status = 'open' AND head_sha = ?3
           AND NOT EXISTS (SELECT 1 FROM batch_merge_members m
                           WHERE m.merge_request_id = ?1
                             AND m.status IN ('batched', 'sealed', 'rebasing'))
         ON CONFLICT(merge_request_id) DO UPDATE SET
             intent_id = excluded.intent_id,
             head_sha = excluded.head_sha,
             actor_kind = excluded.actor_kind,
             actor_identity = excluded.actor_identity,
             surface = excluded.surface,
             notification_destination = excluded.notification_destination,
             method = excluded.method,
             precondition = excluded.precondition,
             state = 'armed',
             outcome = NULL,
             settled_at = NULL,
             notified = 0
         WHERE merge_intents.notified = 1 AND merge_intents.intent_id != excluded.intent_id",
        params![
            request.merge_request_id.as_str(),
            request.id.as_str(),
            request.head_sha.as_str(),
            request.actor_kind.as_str(),
            request.actor_identity.as_deref(),
            request.surface.as_str(),
            request.notification_destination.as_str(),
            request.method.as_str(),
            request.precondition.as_deref()
        ],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|e| e.to_string())
}

pub async fn get(db: &LocalDb, merge_request_id: &str) -> Result<Option<MergeIntent>, String> {
    db.query_opt(
        format!("{SELECT} WHERE i.merge_request_id = ?1"),
        params![merge_request_id],
        map,
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn pending(
    db: &LocalDb,
    after_merge_request_id: Option<&str>,
    limit: u32,
) -> Result<Vec<MergeIntent>, String> {
    db.query_all(
        format!(
            "{SELECT} WHERE i.notified = 0 AND i.merge_request_id > ?1
             ORDER BY i.merge_request_id LIMIT ?2"
        ),
        params![after_merge_request_id.unwrap_or(""), i64::from(limit)],
        map,
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn outstanding_at_request_head(
    db: &LocalDb,
    check_request_id: &str,
) -> Result<Vec<String>, String> {
    db.query_all(
        "SELECT DISTINCT mr.job_id
         FROM merge_intents i JOIN merge_requests mr ON mr.id = i.merge_request_id
         JOIN check_requests r ON r.project_id = mr.project_id AND r.commit_sha = i.head_sha
         WHERE r.id = ?1 AND i.notified = 0 AND i.state <> 'settled'
         UNION
         SELECT mr.job_id
         FROM check_requests r JOIN merge_requests mr
             ON mr.project_id = r.project_id AND mr.head_sha = r.commit_sha AND mr.status = 'open'
         JOIN batch_merge_members m ON m.merge_request_id = mr.id AND m.status = 'rebasing'
         WHERE r.id = ?1",
        params![check_request_id],
        |row| row.text(0),
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn outstanding_in_project(db: &LocalDb, project_id: &str) -> Result<Vec<String>, String> {
    db.query_all(
        "SELECT mr.job_id
         FROM merge_intents i JOIN merge_requests mr ON mr.id = i.merge_request_id
         WHERE mr.project_id = ?1 AND i.notified = 0
         UNION
         SELECT job_id FROM batch_merge_members
         WHERE project_id = ?1 AND status IN ('batched', 'rebasing')",
        params![project_id],
        |row| row.text(0),
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn repin(db: &LocalDb, request: &NewMergeIntent, head: &str) -> Result<bool, String> {
    db.execute(
        "UPDATE merge_intents SET head_sha = ?4
         WHERE merge_request_id = ?1 AND intent_id = ?2 AND state = 'armed' AND head_sha = ?3
           AND EXISTS (SELECT 1 FROM merge_requests mr
                       WHERE mr.id = ?1 AND mr.status = 'open' AND mr.head_sha = ?4)",
        params![
            request.merge_request_id.as_str(),
            request.id.as_str(),
            request.head_sha.as_str(),
            head
        ],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|e| e.to_string())
}

pub async fn claim(db: &LocalDb, merge_request_id: &str, intent_id: &str) -> Result<bool, String> {
    db.execute(
        "UPDATE merge_intents SET state = 'landing'
         WHERE merge_request_id = ?1 AND intent_id = ?2 AND state = 'armed'",
        params![merge_request_id, intent_id],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|e| e.to_string())
}

pub async fn release(db: &LocalDb, merge_request_id: &str) -> Result<bool, String> {
    db.execute(
        "UPDATE merge_intents SET state = 'armed'
         WHERE merge_request_id = ?1 AND state = 'landing'",
        params![merge_request_id],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|e| e.to_string())
}

pub async fn settle(
    db: &LocalDb,
    merge_request_id: &str,
    intent_id: &str,
    expected: MergeIntentState,
    outcome: &str,
) -> Result<bool, String> {
    let expected = match expected {
        MergeIntentState::Armed => "armed",
        MergeIntentState::Landing => "landing",
        MergeIntentState::Settled => return Ok(false),
    };
    db.execute(
        "UPDATE merge_intents SET state = 'settled', outcome = ?4, settled_at = unixepoch()
         WHERE merge_request_id = ?1 AND intent_id = ?2 AND state = ?3",
        params![merge_request_id, intent_id, expected, outcome],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|e| e.to_string())
}

const MARK_NOTIFIED: &str = "UPDATE merge_intents SET notified = 1
    WHERE merge_request_id = ?1 AND intent_id = ?2 AND state = 'settled' AND notified = 0";

pub async fn mark_notified(
    db: &LocalDb,
    merge_request_id: &str,
    intent_id: &str,
) -> Result<bool, String> {
    db.execute(MARK_NOTIFIED, params![merge_request_id, intent_id])
        .await
        .map(|changed| changed == 1)
        .map_err(|e| e.to_string())
}

pub async fn mark_notified_conn(
    conn: &TrackedConnection,
    merge_request_id: &str,
    intent_id: &str,
) -> DbResult<bool> {
    Ok(conn
        .execute(MARK_NOTIFIED, params![merge_request_id, intent_id])
        .await?
        == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::TEST_PROJECT_SQL;

    #[tokio::test]
    async fn a_check_request_finds_only_outstanding_merges_at_its_project_and_commit() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(&dir.path().join("merge-intents.db"))
            .await
            .unwrap();
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             SELECT 'elsewhere', workspace_id, 'Elsewhere', 'elsewhere', '/elsewhere', 1, 1
             FROM projects WHERE id = 'project';
             INSERT INTO merge_requests
                 (id, job_id, project_id, title, source_branch, target_branch, head_sha, opened_at, updated_at)
             VALUES ('here', 'armed', 'project', 'PR', 'a', 'main', 'head', 1, 1),
                    ('settled', 'settled', 'project', 'PR', 'b', 'main', 'head', 1, 1),
                    ('other-head', 'other-head', 'project', 'PR', 'c', 'main', 'other', 1, 1),
                    ('elsewhere', 'elsewhere', 'elsewhere', 'PR', 'd', 'main', 'head', 1, 1);
             INSERT INTO merge_intents
                 (merge_request_id, intent_id, head_sha, actor_kind, surface, notification_destination, method)
             SELECT id, id, head_sha, 'operator-ui', 'operator-ui', '', 'squash' FROM merge_requests;
             INSERT INTO check_requests
                 (id, project_id, suite, consumer, requester_ref, priority, state, commit_sha,
                  accepted_at_ms, state_since_ms, updated_ms)
             VALUES ('request', 'project', 'heavy', 'requested', 'thread', 'review_check', 'recorded',
                     'head', 1, 1, 1);",
        )
        .await
        .unwrap();
        assert!(
            settle(&db, "settled", "settled", MergeIntentState::Armed, "done")
                .await
                .unwrap()
        );
        assert_eq!(
            outstanding_at_request_head(&db, "request").await.unwrap(),
            ["armed"]
        );
    }

    #[tokio::test]
    async fn restart_preserves_intent_phase_and_owed_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("merge-intents.db");
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        db.execute_script(
            "INSERT INTO merge_requests
                 (id, job_id, project_id, title, source_branch, target_branch, head_sha, opened_at, updated_at)
             VALUES ('mr', 'producer', 'project', 'PR', 'branch', 'main', 'submitted', 1, 1),
                    ('mr2', 'producer2', 'project', 'PR2', 'branch2', 'main', 'submitted', 1, 1);",
        )
        .await
        .unwrap();

        let request = NewMergeIntent {
            id: "first".into(),
            merge_request_id: "mr".into(),
            head_sha: "submitted".into(),
            actor_kind: "agent".into(),
            actor_identity: Some("cairn://p/project/1/1/armer".into()),
            surface: "create-pr".into(),
            notification_destination: "armer".into(),
            method: "squash".into(),
            precondition: Some("pinBump".into()),
        };
        let stale = NewMergeIntent {
            head_sha: "stale".into(),
            ..request.clone()
        };
        assert!(!arm(&db, &stale).await.unwrap());
        assert!(arm(&db, &request).await.unwrap());
        let next = NewMergeIntent {
            id: "next".into(),
            actor_identity: None,
            ..request.clone()
        };
        assert!(!arm(&db, &next).await.unwrap());
        let other_mr = NewMergeIntent {
            id: "other".into(),
            merge_request_id: "mr2".into(),
            ..request.clone()
        };
        assert!(arm(&db, &other_mr).await.unwrap());
        drop(db);

        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        let page = pending(&db, None, 1).await.unwrap();
        assert_eq!(page[0].request, request);
        assert_eq!(page[0].job_id, "producer");
        assert_eq!(page[0].state, MergeIntentState::Armed);
        assert_eq!(page[0].settled_at, None);
        let page = pending(&db, Some("mr"), 1).await.unwrap();
        assert_eq!(page[0].request, other_mr);
        assert!(!mark_notified(&db, "mr", "first").await.unwrap());
        assert!(claim(&db, "mr", "first").await.unwrap());
        assert!(!claim(&db, "mr", "first").await.unwrap());
        assert!(release(&db, "mr").await.unwrap());
        assert!(!release(&db, "mr").await.unwrap());
        assert!(claim(&db, "mr", "first").await.unwrap());
        assert!(
            !settle(&db, "mr", "first", MergeIntentState::Armed, "cancelled")
                .await
                .unwrap()
        );
        assert_eq!(
            get(&db, "mr").await.unwrap().unwrap().state,
            MergeIntentState::Landing
        );
        assert!(
            settle(&db, "mr", "first", MergeIntentState::Landing, "landed")
                .await
                .unwrap()
        );
        assert!(!arm(&db, &next).await.unwrap());
        drop(db);

        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        let page = pending(&db, None, 1).await.unwrap();
        assert_eq!(page[0].state, MergeIntentState::Settled);
        assert_eq!(page[0].outcome.as_deref(), Some("landed"));
        assert!(page[0].settled_at.is_some_and(|seconds| seconds > 0));
        assert!(!release(&db, "mr").await.unwrap());
        assert!(mark_notified(&db, "mr", "first").await.unwrap());
        assert!(!mark_notified(&db, "mr", "first").await.unwrap());
        assert_eq!(pending(&db, None, 1).await.unwrap()[0].request, other_mr);
        assert!(!arm(&db, &request).await.unwrap());
        assert!(arm(&db, &next).await.unwrap());
        assert_eq!(get(&db, "mr").await.unwrap().unwrap().settled_at, None);
        assert!(!claim(&db, "mr", "first").await.unwrap());
        assert!(
            !settle(&db, "mr", "first", MergeIntentState::Armed, "cancelled")
                .await
                .unwrap()
        );
        assert!(
            settle(&db, "mr", "next", MergeIntentState::Armed, "cancelled")
                .await
                .unwrap()
        );
        assert!(!mark_notified(&db, "mr", "first").await.unwrap());
        let stored = get(&db, "mr").await.unwrap().unwrap();
        assert_eq!(stored.request, next);
        assert_eq!(stored.outcome.as_deref(), Some("cancelled"));
        assert!(!stored.notified);
        db.execute("DELETE FROM merge_requests WHERE id = 'mr'", ())
            .await
            .unwrap();
        assert!(get(&db, "mr").await.unwrap().is_none());
        assert_eq!(
            db.query_opt(
                "SELECT COUNT(*) FROM merge_intents WHERE merge_request_id = 'mr'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            Some(0)
        );
    }
}
