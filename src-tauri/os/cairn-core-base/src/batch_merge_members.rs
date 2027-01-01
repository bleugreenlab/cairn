use cairn_db::models::PendingMerge;
use cairn_db::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::{params, Row};

use crate::merge_intents::{MergeIntent, NewMergeIntent};

pub const MAX_BOUNCES: i64 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberStatus {
    Batched,
    Sealed,
    Rebasing,
    Merged,
    Ejected,
    Cancelled,
}

impl MemberStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Batched => "batched",
            Self::Sealed => "sealed",
            Self::Rebasing => "rebasing",
            Self::Merged => "merged",
            Self::Ejected => "ejected",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_active(self) -> bool {
        matches!(self, Self::Batched | Self::Sealed | Self::Rebasing)
    }

    pub fn holds_launches(self) -> bool {
        matches!(self, Self::Batched | Self::Sealed)
    }

    fn parse(value: &str) -> DbResult<Self> {
        [
            Self::Batched,
            Self::Sealed,
            Self::Rebasing,
            Self::Merged,
            Self::Ejected,
            Self::Cancelled,
        ]
        .into_iter()
        .find(|status| status.as_str() == value)
        .ok_or_else(|| {
            cairn_db::storage::DbError::internal(format!("unknown batch member status `{value}`"))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchMember {
    pub request: NewMergeIntent,
    pub project_id: String,
    pub execution_id: Option<String>,
    pub job_id: String,
    pub batch_issue_id: Option<String>,
    pub status: MemberStatus,
    pub bounce_count: i64,
    pub ejected_reason: Option<String>,
    pub outcome: Option<String>,
    pub notified: bool,
    pub enrolled_at: i64,
    pub squash_commit_sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending {
    Merged,
    Cancelled,
    Ejected { reason: String },
}

impl Ending {
    fn status(&self) -> MemberStatus {
        match self {
            Self::Merged => MemberStatus::Merged,
            Self::Cancelled => MemberStatus::Cancelled,
            Self::Ejected { .. } => MemberStatus::Ejected,
        }
    }

    fn reason(&self) -> Option<&str> {
        match self {
            Self::Ejected { reason } => Some(reason),
            Self::Merged | Self::Cancelled => None,
        }
    }
}

const SELECT: &str = "SELECT id, merge_request_id, head_sha, actor_kind, actor_identity, surface,
            notification_destination, merge_method, precondition, project_id, execution_id,
            job_id, batch_issue_id, status, bounce_count, ejected_reason, outcome, notified,
            enrolled_at, squash_commit_sha
     FROM batch_merge_members";

fn map(row: &Row) -> DbResult<BatchMember> {
    Ok(BatchMember {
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
        project_id: row.text(9)?,
        execution_id: row.opt_text(10)?,
        job_id: row.text(11)?,
        batch_issue_id: row.opt_text(12)?,
        status: MemberStatus::parse(&row.text(13)?)?,
        bounce_count: row.i64(14)?,
        ejected_reason: row.opt_text(15)?,
        outcome: row.opt_text(16)?,
        notified: row.i64(17)? != 0,
        enrolled_at: row.i64(18)?,
        squash_commit_sha: row.opt_text(19)?,
    })
}

pub async fn waiting(db: &LocalDb, project_id: &str) -> Result<Vec<BatchMember>, String> {
    db.query_all(
        format!("{SELECT} WHERE project_id = ?1 AND status = 'batched' ORDER BY enrolled_at, id"),
        params![project_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn of_batch(db: &LocalDb, issue_id: &str) -> Result<Vec<BatchMember>, String> {
    db.query_all(
        format!(
            "{SELECT} WHERE batch_issue_id = ?1 AND batch_issue_id IS NOT NULL
             ORDER BY enrolled_at, id"
        ),
        params![issue_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn enroll(db: &LocalDb, intent: &MergeIntent) -> Result<bool, String> {
    let request = intent.request.clone();
    db.write(move |conn| {
        let request = request.clone();
        Box::pin(async move {
            let enrolled = conn
                .execute(
                    "INSERT INTO batch_merge_members (
                         id, project_id, merge_request_id, issue_id, execution_id, job_id, pr_number,
                         head_sha, merge_method, actor_kind, actor_identity, surface,
                         notification_destination, precondition, enrolled_at, updated_at
                     )
                     SELECT i.intent_id, mr.project_id, mr.id, mr.issue_id,
                            COALESCE((SELECT execution_id FROM jobs WHERE id = mr.job_id),
                                     (SELECT execution_id FROM action_runs WHERE id = mr.job_id)),
                            mr.job_id, mr.github_pr_number, i.head_sha, i.method, i.actor_kind,
                            i.actor_identity, i.surface, i.notification_destination,
                            i.precondition, unixepoch(), unixepoch()
                     FROM merge_intents i JOIN merge_requests mr ON mr.id = i.merge_request_id
                     WHERE i.merge_request_id = ?1 AND i.intent_id = ?2 AND i.state = 'armed'
                       AND mr.status = 'open' AND mr.head_sha = i.head_sha",
                    params![request.merge_request_id.as_str(), request.id.as_str()],
                )
                .await?;
            if enrolled == 1 {
                conn.execute(
                    "DELETE FROM merge_intents WHERE merge_request_id = ?1 AND intent_id = ?2",
                    params![request.merge_request_id.as_str(), request.id.as_str()],
                )
                .await?;
            }
            Ok(enrolled == 1)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn return_to_intent(db: &LocalDb, member: &BatchMember) -> Result<bool, String> {
    let request = member.request.clone();
    db.write(move |conn| {
        let request = request.clone();
        Box::pin(async move {
            let left = conn
                .execute(
                    "DELETE FROM batch_merge_members
                     WHERE id = ?1 AND head_sha = ?2 AND status = 'batched'",
                    params![request.id.as_str(), request.head_sha.as_str()],
                )
                .await?;
            if left == 1 {
                conn.execute(
                    "DELETE FROM merge_intents WHERE merge_request_id = ?1",
                    params![request.merge_request_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_intents (
                         merge_request_id, intent_id, head_sha, actor_kind, actor_identity,
                         surface, notification_destination, method, precondition
                     )
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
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
                .await?;
            }
            Ok(left == 1)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn active(db: &LocalDb, merge_request_id: &str) -> Result<Option<BatchMember>, String> {
    db.query_opt(
        format!(
            "{SELECT} WHERE merge_request_id = ?1 AND status IN ('batched', 'sealed', 'rebasing')"
        ),
        params![merge_request_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_for_job(db: &LocalDb, job_id: &str) -> Result<Option<BatchMember>, String> {
    db.query_opt(
        format!(
            "{SELECT} WHERE execution_id = (SELECT execution_id FROM jobs WHERE id = ?1)
               AND status IN ('batched', 'sealed', 'rebasing')
             ORDER BY job_id = ?1 DESC, id LIMIT 1"
        ),
        params![job_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn outstanding(db: &LocalDb, merge_request_id: &str) -> Result<Vec<BatchMember>, String> {
    db.query_all(
        format!("{SELECT} WHERE merge_request_id = ?1 AND notified = 0 ORDER BY id"),
        params![merge_request_id],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub const ACTIVE_EXECUTIONS_SQL: &str = "SELECT execution_id, status
     FROM batch_merge_members INDEXED BY idx_batch_merge_members_execution
     WHERE status IN ('batched', 'sealed', 'rebasing') AND execution_id IS NOT NULL";

pub async fn held_executions_conn(
    conn: &TrackedConnection,
) -> DbResult<std::collections::HashSet<String>> {
    let mut held = std::collections::HashSet::new();
    let mut rebasing = std::collections::HashSet::new();
    let mut rows = conn.query(ACTIVE_EXECUTIONS_SQL, ()).await?;
    while let Some(row) = rows.next().await? {
        let execution = row.text(0)?;
        if MemberStatus::parse(&row.text(1)?)?.holds_launches() {
            held.insert(execution);
        } else {
            rebasing.insert(execution);
        }
    }
    held.retain(|execution| !rebasing.contains(execution));
    Ok(held)
}

pub async fn launch_holder(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<BatchMember>, String> {
    let members = db
        .query_all(
            format!(
                "{SELECT} WHERE execution_id = ?1 AND status IN ('batched', 'sealed', 'rebasing')
                 ORDER BY status = 'sealed' DESC, id"
            ),
            params![execution_id],
            map,
        )
        .await
        .map_err(|error| error.to_string())?;
    if members.iter().any(|member| !member.status.holds_launches()) {
        return Ok(None);
    }
    Ok(members.into_iter().next())
}

pub async fn get(db: &LocalDb, id: &str) -> Result<Option<BatchMember>, String> {
    db.query_opt(format!("{SELECT} WHERE id = ?1"), params![id], map)
        .await
        .map_err(|error| error.to_string())
}

pub async fn pending(
    db: &LocalDb,
    after_id: Option<&str>,
    limit: u32,
) -> Result<Vec<BatchMember>, String> {
    db.query_all(
        format!("{SELECT} WHERE notified = 0 AND id > ?1 ORDER BY id LIMIT ?2"),
        params![after_id.unwrap_or(""), i64::from(limit)],
        map,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn is_batch_issue(db: &LocalDb, issue_id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM batch_merge_members WHERE batch_issue_id = ?1 LIMIT 1",
        params![issue_id],
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

pub async fn repin(db: &LocalDb, member: &BatchMember, head: &str) -> Result<bool, String> {
    move_to_batched(db, member, MemberStatus::Batched, head).await
}

pub async fn rebatch(db: &LocalDb, member: &BatchMember, head: &str) -> Result<bool, String> {
    move_to_batched(db, member, MemberStatus::Rebasing, head).await
}

async fn move_to_batched(
    db: &LocalDb,
    member: &BatchMember,
    from: MemberStatus,
    head: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE batch_merge_members
         SET status = 'batched', head_sha = ?4, updated_at = unixepoch()
         WHERE id = ?1 AND status = ?2 AND head_sha = ?3
           AND EXISTS (SELECT 1 FROM merge_requests mr
                       WHERE mr.id = merge_request_id AND mr.status = 'open' AND mr.head_sha = ?4)",
        params![
            member.request.id.as_str(),
            from.as_str(),
            member.request.head_sha.as_str(),
            head
        ],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|error| error.to_string())
}

pub async fn begin_rebasing(
    db: &LocalDb,
    member: &BatchMember,
    head: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE batch_merge_members
         SET status = 'rebasing', head_sha = ?5, bounce_count = bounce_count + 1,
             updated_at = unixepoch()
         WHERE id = ?1 AND head_sha = ?2 AND bounce_count = ?3 AND bounce_count < ?4
           AND (status = 'batched' OR (status = 'rebasing' AND head_sha <> ?5))",
        params![
            member.request.id.as_str(),
            member.request.head_sha.as_str(),
            member.bounce_count,
            MAX_BOUNCES,
            head
        ],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|error| error.to_string())
}

pub async fn end(
    db: &LocalDb,
    member: &BatchMember,
    ending: &Ending,
    outcome: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE batch_merge_members
         SET status = ?3, ejected_reason = ?4, outcome = ?5, updated_at = unixepoch()
         WHERE id = ?1 AND status = ?2 AND status IN ('batched', 'sealed', 'rebasing')",
        params![
            member.request.id.as_str(),
            member.status.as_str(),
            ending.status().as_str(),
            ending.reason(),
            outcome
        ],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|error| error.to_string())
}

pub async fn end_resolved_conn(
    conn: &TrackedConnection,
    merge_request_id: &str,
    merged: bool,
) -> DbResult<bool> {
    let (ending, verb) = if merged {
        (Ending::Merged, "merged")
    } else {
        (Ending::Cancelled, "closed")
    };
    Ok(conn
        .execute(
            "UPDATE batch_merge_members
             SET status = ?2, updated_at = unixepoch(),
                 outcome = 'The pull request for `' || head_sha || '` was ' || ?3 || '.'
             WHERE merge_request_id = ?1 AND status IN ('batched', 'sealed', 'rebasing')",
            params![merge_request_id, ending.status().as_str(), verb],
        )
        .await?
        == 1)
}

pub async fn pending_merge(
    db: &LocalDb,
    merge_request_id: &str,
) -> Result<Option<PendingMerge>, String> {
    db.query_opt(
        "SELECT m.status, m.head_sha, m.bounce_count, p.key, i.number
         FROM batch_merge_members m
         LEFT JOIN issues i ON i.id = m.batch_issue_id
         LEFT JOIN projects p ON p.id = i.project_id
         WHERE m.merge_request_id = ?1 AND m.status IN ('batched', 'sealed', 'rebasing')
         UNION ALL
         SELECT state, head_sha, 0, NULL, NULL FROM merge_intents
         WHERE merge_request_id = ?1 AND state <> 'settled'
         LIMIT 1",
        params![merge_request_id],
        |row| {
            Ok(PendingMerge {
                state: row
                    .text(0)?
                    .parse()
                    .map_err(cairn_db::storage::DbError::internal)?,
                head_sha: row.text(1)?,
                bounce_count: row.i64(2)?,
                batch_issue: match (row.opt_text(3)?, row.opt_i64(4)?) {
                    (Some(key), Some(number)) => {
                        Some(cairn_uri::build_issue_uri(&key, number as i32))
                    }
                    _ => None,
                },
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repair {
    pub working: bool,
    pub waiting: bool,
    pub turned: bool,
    pub asked: bool,
    pub unhanded: bool,
}

pub async fn repair(db: &LocalDb, member: &BatchMember) -> Result<Repair, String> {
    db.query_opt(
        "SELECT COALESCE(j.head_turn, 'idle') <> 'idle',
                j.open_check_requests > 0
                    OR EXISTS (SELECT 1 FROM wake_subscriptions w
                                WHERE w.job_id = j.id AND w.state = 'active'
                                  AND w.source_kind = 'condition')
                    OR EXISTS (SELECT 1 FROM provider_limit_holds h
                                WHERE h.job_id = j.id AND h.state = 'active'),
                EXISTS (SELECT 1 FROM turns t
                         WHERE t.job_id = j.id AND t.created_at >= m.updated_at
                           AND t.ended_at IS NOT NULL),
                EXISTS (SELECT 1 FROM prompts p
                         WHERE p.job_id = j.id AND p.created_at >= m.updated_at
                           AND p.response IS NULL AND p.withdrawn_at IS NULL),
                COALESCE(j.handoff_unwritten_at >= m.updated_at, 0)
         FROM batch_merge_members m JOIN jobs j ON j.id = m.job_id
         WHERE m.id = ?1",
        params![member.request.id.as_str()],
        |row| {
            Ok(Repair {
                working: row.i64(0)? != 0,
                waiting: row.i64(1)? != 0,
                turned: row.i64(2)? != 0,
                asked: row.i64(3)? != 0,
                unhanded: row.i64(4)? != 0,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("batch member {} has no builder", member.request.id))
}

pub async fn mark_notified(db: &LocalDb, id: &str) -> Result<bool, String> {
    db.execute(
        "UPDATE batch_merge_members SET notified = 1
         WHERE id = ?1 AND outcome IS NOT NULL AND notified = 0",
        params![id],
    )
    .await
    .map(|changed| changed == 1)
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge_intents;
    use cairn_db::storage::TEST_PROJECT_SQL;

    async fn seeded(path: &std::path::Path) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(path).await.unwrap();
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        db.execute_script(
            "INSERT INTO merge_requests
                 (id, job_id, project_id, title, source_branch, target_branch, head_sha, opened_at, updated_at)
             VALUES ('mr', 'producer', 'project', 'PR', 'branch', 'main', 'h1', 1, 1);",
        )
        .await
        .unwrap();
        db
    }

    async fn armed(db: &LocalDb, id: &str, head: &str) -> MergeIntent {
        let request = NewMergeIntent {
            id: id.into(),
            merge_request_id: "mr".into(),
            head_sha: head.into(),
            actor_kind: "agent".into(),
            actor_identity: Some("cairn://p/project/1/1/armer".into()),
            surface: "agent-resource-write".into(),
            notification_destination: "armer".into(),
            method: "squash".into(),
            precondition: None,
        };
        assert!(merge_intents::arm(db, &request).await.unwrap());
        merge_intents::get(db, "mr").await.unwrap().unwrap()
    }

    async fn head(db: &LocalDb, head: &str) {
        db.execute(
            "UPDATE merge_requests SET head_sha = ?1 WHERE id = 'mr'",
            params![head],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn enrolment_replaces_the_intent_and_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("members.db");
        let db = seeded(&path).await;
        let intent = armed(&db, "first", "h1").await;
        assert!(enroll(&db, &intent).await.unwrap());
        assert!(!enroll(&db, &intent).await.unwrap());
        assert!(merge_intents::get(&db, "mr").await.unwrap().is_none());
        let again = NewMergeIntent {
            id: "second".into(),
            ..intent.request.clone()
        };
        assert!(!merge_intents::arm(&db, &again).await.unwrap());
        drop(db);

        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        let member = active(&db, "mr").await.unwrap().unwrap();
        assert_eq!(member.request, intent.request);
        assert_eq!(member.status, MemberStatus::Batched);
        assert_eq!(
            pending(&db, None, 8).await.unwrap(),
            std::slice::from_ref(&member)
        );

        assert!(return_to_intent(&db, &member).await.unwrap());
        assert!(active(&db, "mr").await.unwrap().is_none());
        assert!(pending(&db, None, 8).await.unwrap().is_empty());
        let restored = merge_intents::get(&db, "mr").await.unwrap().unwrap();
        assert_eq!(restored.request, intent.request);
        assert_eq!(restored.state, merge_intents::MergeIntentState::Armed);
        assert!(
            enroll(&db, &restored).await.unwrap(),
            "turning batching on again enrols the same intent"
        );
    }

    #[tokio::test]
    async fn a_repair_that_conflicts_again_counts_another_bounce_at_its_own_head() {
        let dir = tempfile::tempdir().unwrap();
        let db = seeded(&dir.path().join("members.db")).await;
        let intent = armed(&db, "first", "h1").await;
        assert!(enroll(&db, &intent).await.unwrap());
        let member = active(&db, "mr").await.unwrap().unwrap();
        assert!(begin_rebasing(&db, &member, "h1").await.unwrap());
        let member = active(&db, "mr").await.unwrap().unwrap();
        assert!(begin_rebasing(&db, &member, "h2").await.unwrap());
        let member = active(&db, "mr").await.unwrap().unwrap();
        assert_eq!(
            (member.request.head_sha.as_str(), member.bounce_count),
            ("h2", 2)
        );
        assert!(!begin_rebasing(&db, &member, "h3").await.unwrap());
    }

    #[tokio::test]
    async fn a_moved_head_cannot_enrol() {
        let dir = tempfile::tempdir().unwrap();
        let db = seeded(&dir.path().join("members.db")).await;
        let intent = armed(&db, "first", "h1").await;
        head(&db, "h2").await;
        assert!(!enroll(&db, &intent).await.unwrap());
        assert!(merge_intents::get(&db, "mr").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn conflicts_bounce_twice_and_only_the_submitted_head_returns() {
        let dir = tempfile::tempdir().unwrap();
        let db = seeded(&dir.path().join("members.db")).await;
        let intent = armed(&db, "first", "h1").await;
        assert!(enroll(&db, &intent).await.unwrap());
        for (bounce, next) in [(1, "h2"), (2, "h3")] {
            let member = active(&db, "mr").await.unwrap().unwrap();
            let at = member.request.head_sha.clone();
            assert!(begin_rebasing(&db, &member, &at).await.unwrap());
            assert!(!begin_rebasing(&db, &member, &at).await.unwrap());
            let member = active(&db, "mr").await.unwrap().unwrap();
            assert_eq!(
                (member.status, member.bounce_count),
                (MemberStatus::Rebasing, bounce)
            );
            assert!(!begin_rebasing(&db, &member, &at).await.unwrap());
            assert!(!rebatch(&db, &member, next).await.unwrap());
            head(&db, next).await;
            assert!(!repin(&db, &member, next).await.unwrap());
            assert!(rebatch(&db, &member, next).await.unwrap());
        }
        let member = active(&db, "mr").await.unwrap().unwrap();
        assert_eq!(member.request.head_sha, "h3");
        assert!(!begin_rebasing(&db, &member, "h3").await.unwrap());
        head(&db, "h4").await;
        assert!(repin(&db, &member, "h4").await.unwrap());
        assert!(!repin(&db, &member, "h4").await.unwrap());
    }

    #[tokio::test]
    async fn an_ended_membership_owes_one_notice_and_frees_the_pull_request() {
        let dir = tempfile::tempdir().unwrap();
        let db = seeded(&dir.path().join("members.db")).await;
        let intent = armed(&db, "first", "h1").await;
        assert!(enroll(&db, &intent).await.unwrap());
        let member = active(&db, "mr").await.unwrap().unwrap();
        assert!(!mark_notified(&db, "first").await.unwrap());
        let ejected = Ending::Ejected {
            reason: "broke the batch".into(),
        };
        assert!(end(&db, &member, &ejected, "ejected").await.unwrap());
        assert!(!end(&db, &member, &Ending::Cancelled, "cancelled")
            .await
            .unwrap());
        let stored = get(&db, "first").await.unwrap().unwrap();
        assert_eq!(stored.status, MemberStatus::Ejected);
        assert_eq!(stored.ejected_reason.as_deref(), Some("broke the batch"));
        assert_eq!(pending(&db, None, 8).await.unwrap(), [stored]);
        assert!(mark_notified(&db, "first").await.unwrap());
        assert!(!mark_notified(&db, "first").await.unwrap());

        let second = armed(&db, "second", "h1").await;
        assert!(enroll(&db, &second).await.unwrap());
        db.write(|conn| Box::pin(async move { end_resolved_conn(conn, "mr", true).await }))
            .await
            .unwrap();
        let landed = get(&db, "second").await.unwrap().unwrap();
        assert_eq!(landed.status, MemberStatus::Merged);
        assert_eq!(
            landed.outcome.as_deref(),
            Some("The pull request for `h1` was merged.")
        );
    }
}
