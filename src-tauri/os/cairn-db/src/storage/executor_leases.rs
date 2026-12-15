//! Whole-machine executor leases (docs/executor.md, "Machine leases").
//!
//! A lease holds one executor for one holder job. This module is the only
//! writer of `executor_leases`; the runner's in-memory lease projection is
//! written after each of these writes succeeds, never before. At most one
//! unreleased lease stands per executor, enforced by a partial unique index, so
//! two acquires racing on one machine cannot both commit.

use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;

/// Where a lease stands. `Quiescing` and `Active` are unreleased.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LeaseState {
    /// The placement hold stands; non-holder work or inference teardown is
    /// still finishing on the machine.
    Quiescing,
    /// Nothing but the holder's work runs on the machine.
    Active,
    Released,
}

impl LeaseState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quiescing => "quiescing",
            Self::Active => "active",
            Self::Released => "released",
        }
    }

    pub fn parse(text: &str) -> DbResult<Self> {
        match text {
            "quiescing" => Ok(Self::Quiescing),
            "active" => Ok(Self::Active),
            "released" => Ok(Self::Released),
            other => Err(DbError::Row(format!("unreadable lease state {other:?}"))),
        }
    }
}

/// Why a lease ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReleaseCause {
    HolderRelease,
    OperatorRevoke,
    HolderEnded,
    Expired,
    RestartOrphan,
}

impl ReleaseCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HolderRelease => "holder_release",
            Self::OperatorRevoke => "operator_revoke",
            Self::HolderEnded => "holder_ended",
            Self::Expired => "expired",
            Self::RestartOrphan => "restart_orphan",
        }
    }

    pub fn parse(text: &str) -> DbResult<Self> {
        match text {
            "holder_release" => Ok(Self::HolderRelease),
            "operator_revoke" => Ok(Self::OperatorRevoke),
            "holder_ended" => Ok(Self::HolderEnded),
            "expired" => Ok(Self::Expired),
            "restart_orphan" => Ok(Self::RestartOrphan),
            other => Err(DbError::Row(format!(
                "unreadable lease release cause {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutorLease {
    pub id: String,
    pub executor_id: String,
    pub executor_name: String,
    pub holder_job_id: String,
    pub holder_node_uri: String,
    pub holder_project_id: String,
    pub holder_issue_number: Option<i64>,
    pub holder_thread_id: Option<String>,
    pub reason: String,
    pub state: LeaseState,
    pub authorized_by_grant_id: Option<String>,
    pub acquired_by_principal: String,
    pub acquired_at_ms: i64,
    pub quiesced_at_ms: Option<i64>,
    pub renewed_at_ms: i64,
    pub expires_at_ms: i64,
    pub released_at_ms: Option<i64>,
    pub release_cause: Option<ReleaseCause>,
    pub released_by_principal: Option<String>,
}

impl ExecutorLease {
    pub fn is_released(&self) -> bool {
        self.released_at_ms.is_some()
    }
}

const COLUMNS: &str = "id, executor_id, executor_name, holder_job_id, holder_node_uri, \
     holder_project_id, holder_issue_number, holder_thread_id, reason, state, \
     authorized_by_grant_id, acquired_by_principal, acquired_at_ms, quiesced_at_ms, \
     renewed_at_ms, expires_at_ms, released_at_ms, release_cause, released_by_principal";

fn lease(row: &turso::Row) -> DbResult<ExecutorLease> {
    Ok(ExecutorLease {
        id: row.text(0)?,
        executor_id: row.text(1)?,
        executor_name: row.text(2)?,
        holder_job_id: row.text(3)?,
        holder_node_uri: row.text(4)?,
        holder_project_id: row.text(5)?,
        holder_issue_number: row.opt_i64(6)?,
        holder_thread_id: row.opt_text(7)?,
        reason: row.text(8)?,
        state: LeaseState::parse(&row.text(9)?)?,
        authorized_by_grant_id: row.opt_text(10)?,
        acquired_by_principal: row.text(11)?,
        acquired_at_ms: row.i64(12)?,
        quiesced_at_ms: row.opt_i64(13)?,
        renewed_at_ms: row.i64(14)?,
        expires_at_ms: row.i64(15)?,
        released_at_ms: row.opt_i64(16)?,
        release_cause: row
            .opt_text(17)?
            .map(|text| ReleaseCause::parse(&text))
            .transpose()?,
        released_by_principal: row.opt_text(18)?,
    })
}

/// What an acquire found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inserted {
    Inserted,
    /// Another unreleased lease already holds the machine; nothing was written.
    Held(Box<ExecutorLease>),
}

/// Write a new lease in its `quiescing` state. A machine another lease already
/// holds is answered with that lease; a racing insert loses on the unique
/// index and surfaces as an error.
pub async fn insert_quiescing(db: &LocalDb, new: &ExecutorLease) -> DbResult<Inserted> {
    if let Some(held) = active_for_executor(db, &new.executor_id).await? {
        return Ok(Inserted::Held(Box::new(held)));
    }
    db.execute(
        format!(
            "INSERT INTO executor_leases ({COLUMNS}) VALUES \
             (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL, ?14, ?15, NULL, NULL, NULL)"
        ),
        params![
            new.id.clone(),
            new.executor_id.clone(),
            new.executor_name.clone(),
            new.holder_job_id.clone(),
            new.holder_node_uri.clone(),
            new.holder_project_id.clone(),
            new.holder_issue_number,
            new.holder_thread_id.clone(),
            new.reason.clone(),
            LeaseState::Quiescing.as_str().to_string(),
            new.authorized_by_grant_id.clone(),
            new.acquired_by_principal.clone(),
            new.acquired_at_ms,
            new.renewed_at_ms,
            new.expires_at_ms
        ],
    )
    .await?;
    Ok(Inserted::Inserted)
}

/// Move an unreleased quiescing lease to `active`. False when it was already
/// active or has been released.
pub async fn mark_active(db: &LocalDb, id: &str, at_ms: i64) -> DbResult<bool> {
    let changed = db
        .execute(
            "UPDATE executor_leases SET state = 'active', quiesced_at_ms = ?2 \
             WHERE id = ?1 AND state = 'quiescing' AND released_at_ms IS NULL",
            (id.to_string(), at_ms),
        )
        .await?;
    Ok(changed > 0)
}

/// Move an unreleased active lease back to `quiescing`, as its machine no
/// longer shows it is quiet. False when it was not active.
pub async fn mark_quiescing(db: &LocalDb, id: &str) -> DbResult<bool> {
    let changed = db
        .execute(
            "UPDATE executor_leases SET state = 'quiescing', quiesced_at_ms = NULL \
             WHERE id = ?1 AND state = 'active' AND released_at_ms IS NULL",
            (id.to_string(),),
        )
        .await?;
    Ok(changed > 0)
}

/// Release an unreleased lease as expired, only while its expiry has passed
/// at `now_ms`: a renewal that committed first keeps it. `None` when it was
/// renewed or already released.
pub async fn expire(db: &LocalDb, id: &str, now_ms: i64) -> DbResult<Option<ExecutorLease>> {
    let changed = db
        .execute(
            "UPDATE executor_leases SET state = 'released', released_at_ms = ?2, \
             release_cause = 'expired' \
             WHERE id = ?1 AND released_at_ms IS NULL AND expires_at_ms <= ?2",
            (id.to_string(), now_ms),
        )
        .await?;
    if changed == 0 {
        return Ok(None);
    }
    by_id(db, id).await
}

/// Extend an unreleased lease. False when it has been released.
pub async fn renew(
    db: &LocalDb,
    id: &str,
    renewed_at_ms: i64,
    expires_at_ms: i64,
) -> DbResult<bool> {
    let changed = db
        .execute(
            "UPDATE executor_leases SET renewed_at_ms = ?2, expires_at_ms = ?3 \
             WHERE id = ?1 AND released_at_ms IS NULL",
            (id.to_string(), renewed_at_ms, expires_at_ms),
        )
        .await?;
    Ok(changed > 0)
}

/// End an unreleased lease, returning it as released. `None` when another
/// writer already released it: exactly one release wins.
pub async fn release(
    db: &LocalDb,
    id: &str,
    cause: ReleaseCause,
    principal: Option<&str>,
    at_ms: i64,
) -> DbResult<Option<ExecutorLease>> {
    let changed = db
        .execute(
            "UPDATE executor_leases SET state = 'released', released_at_ms = ?2, \
             release_cause = ?3, released_by_principal = ?4 \
             WHERE id = ?1 AND released_at_ms IS NULL",
            params![
                id.to_string(),
                at_ms,
                cause.as_str().to_string(),
                principal.map(str::to_string)
            ],
        )
        .await?;
    if changed == 0 {
        return Ok(None);
    }
    by_id(db, id).await
}

pub async fn by_id(db: &LocalDb, id: &str) -> DbResult<Option<ExecutorLease>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM executor_leases WHERE id = ?1"),
        (id.to_string(),),
        lease,
    )
    .await
}

/// Every unreleased lease.
pub async fn active_all(db: &LocalDb) -> DbResult<Vec<ExecutorLease>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM executor_leases WHERE released_at_ms IS NULL \
             ORDER BY acquired_at_ms, id"
        ),
        (),
        lease,
    )
    .await
}

/// The machine's unreleased lease, if one stands.
pub async fn active_for_executor(
    db: &LocalDb,
    executor_id: &str,
) -> DbResult<Option<ExecutorLease>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM executor_leases \
             WHERE executor_id = ?1 AND released_at_ms IS NULL"
        ),
        (executor_id.to_string(),),
        lease,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, TEST_PROJECT_SQL};

    fn new_lease(id: &str, executor: &str) -> ExecutorLease {
        ExecutorLease {
            id: id.into(),
            executor_id: executor.into(),
            executor_name: "bginf-studio".into(),
            holder_job_id: "job-1".into(),
            holder_node_uri: "cairn://p/omlx/3/1/builder".into(),
            holder_project_id: "project".into(),
            holder_issue_number: Some(3),
            holder_thread_id: None,
            reason: "benchmark".into(),
            state: LeaseState::Quiescing,
            authorized_by_grant_id: Some("grant-1".into()),
            acquired_by_principal: "agent:job-1".into(),
            acquired_at_ms: 10,
            quiesced_at_ms: None,
            renewed_at_ms: 10,
            expires_at_ms: 1_000,
            released_at_ms: None,
            release_cause: None,
            released_by_principal: None,
        }
    }

    #[tokio::test]
    async fn one_unreleased_lease_per_machine_and_exactly_one_release_wins() {
        let db = migrated_test_db("executor-leases").await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        let first = new_lease("l1", "exec-a");
        assert_eq!(
            insert_quiescing(&db, &first).await.unwrap(),
            Inserted::Inserted
        );

        // A second acquire on the same machine is answered with the holder.
        let Inserted::Held(held) = insert_quiescing(&db, &new_lease("l2", "exec-a"))
            .await
            .unwrap()
        else {
            panic!("a held machine refuses a second lease");
        };
        assert_eq!(held.id, "l1");
        // The partial unique index stops a racing insert that skipped the read.
        let raced = db
            .execute(
                format!(
                    "INSERT INTO executor_leases ({COLUMNS}) SELECT 'l3', executor_id, \
                     executor_name, holder_job_id, holder_node_uri, holder_project_id, \
                     holder_issue_number, holder_thread_id, reason, 'quiescing', \
                     authorized_by_grant_id, acquired_by_principal, acquired_at_ms, NULL, \
                     renewed_at_ms, expires_at_ms, NULL, NULL, NULL \
                     FROM executor_leases WHERE id = 'l1'"
                ),
                (),
            )
            .await;
        assert!(
            raced.is_err(),
            "the unique index refuses a second active lease"
        );

        assert!(
            expire(&db, "l1", 999).await.unwrap().is_none(),
            "not yet expired"
        );
        assert!(mark_active(&db, "l1", 20).await.unwrap());
        assert!(mark_quiescing(&db, "l1").await.unwrap());
        assert!(
            !mark_quiescing(&db, "l1").await.unwrap(),
            "already quiescing"
        );
        assert!(mark_active(&db, "l1", 20).await.unwrap());
        assert!(!mark_active(&db, "l1", 21).await.unwrap(), "already active");
        assert!(renew(&db, "l1", 30, 2_000).await.unwrap());
        let active = active_for_executor(&db, "exec-a").await.unwrap().unwrap();
        assert_eq!(active.state, LeaseState::Active);
        assert_eq!(active.quiesced_at_ms, Some(20));
        assert_eq!(active.expires_at_ms, 2_000);

        let released = release(
            &db,
            "l1",
            ReleaseCause::OperatorRevoke,
            Some("operator"),
            40,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(released.state, LeaseState::Released);
        assert_eq!(released.release_cause, Some(ReleaseCause::OperatorRevoke));
        assert!(
            release(&db, "l1", ReleaseCause::Expired, None, 41)
                .await
                .unwrap()
                .is_none(),
            "a second release changes nothing"
        );
        assert!(!renew(&db, "l1", 50, 3_000).await.unwrap());
        assert!(active_all(&db).await.unwrap().is_empty());

        // Expiry loses to a renewal that committed first.
        insert_quiescing(&db, &new_lease("l5", "exec-b"))
            .await
            .unwrap();
        assert!(renew(&db, "l5", 900, 5_000).await.unwrap());
        assert!(expire(&db, "l5", 1_500).await.unwrap().is_none());
        let expired = expire(&db, "l5", 5_000).await.unwrap().unwrap();
        assert_eq!(expired.release_cause, Some(ReleaseCause::Expired));

        // The machine is free again.
        assert_eq!(
            insert_quiescing(&db, &new_lease("l4", "exec-a"))
                .await
                .unwrap(),
            Inserted::Inserted
        );
    }
}
