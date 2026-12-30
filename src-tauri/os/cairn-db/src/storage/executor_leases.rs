use super::authority::CapacityGrantUse;
use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;
use cairn_common::authorization::{AuthorityPlace, LeaseCapacity, LeaseOperation};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LeaseState {
    Quiescing,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CapacityReservation {
    pub cores: Option<std::num::NonZeroU32>,
    pub memory_bytes: Option<std::num::NonZeroU64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseScope {
    Whole,
    Capacity {
        reservation: CapacityReservation,
        owner_principal: String,
    },
}

impl LeaseScope {
    fn columns(&self) -> DbResult<(Option<i64>, Option<i64>, Option<String>)> {
        match self {
            Self::Whole => Ok((None, None, None)),
            Self::Capacity {
                reservation,
                owner_principal,
            } => {
                if reservation.cores.is_none() && reservation.memory_bytes.is_none() {
                    return Err(DbError::Row("empty capacity reservation".into()));
                }
                let memory = reservation
                    .memory_bytes
                    .map(|bytes| i64::try_from(bytes.get()))
                    .transpose()
                    .map_err(|_| DbError::Row("reserved memory exceeds storage range".into()))?;
                Ok((
                    reservation.cores.map(|cores| i64::from(cores.get())),
                    memory,
                    Some(owner_principal.clone()),
                ))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutorLease {
    pub capacity_appearance: Option<AppearanceSnapshot>,
    pub scope: LeaseScope,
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
     renewed_at_ms, expires_at_ms, released_at_ms, release_cause, released_by_principal, \
     reserved_cores, reserved_memory_bytes, capacity_owner_principal, capacity_appearance_json";

fn lease(row: &turso::Row) -> DbResult<ExecutorLease> {
    let scope = match (row.opt_i64(19)?, row.opt_i64(20)?, row.opt_text(21)?) {
        (None, None, None) => LeaseScope::Whole,
        (cores, memory_bytes, Some(owner_principal))
            if cores.is_some() || memory_bytes.is_some() =>
        {
            let cores = cores
                .map(|value| {
                    u32::try_from(value)
                        .ok()
                        .and_then(std::num::NonZeroU32::new)
                        .ok_or_else(|| DbError::Row("invalid reserved cores".into()))
                })
                .transpose()?;
            let memory_bytes = memory_bytes
                .map(|value| {
                    u64::try_from(value)
                        .ok()
                        .and_then(std::num::NonZeroU64::new)
                        .ok_or_else(|| DbError::Row("invalid reserved memory".into()))
                })
                .transpose()?;
            LeaseScope::Capacity {
                reservation: CapacityReservation {
                    cores,
                    memory_bytes,
                },
                owner_principal: cairn_uri::canonical_home(&owner_principal),
            }
        }
        _ => return Err(DbError::Row("invalid capacity lease scope".into())),
    };
    Ok(ExecutorLease {
        capacity_appearance: row
            .opt_text(22)?
            .map(|value| {
                serde_json::from_str(&value).map_err(|error| {
                    DbError::Row(format!("invalid capacity lease appearance: {error}"))
                })
            })
            .transpose()?,
        scope,
        id: row.text(0)?,
        executor_id: row.text(1)?,
        executor_name: row.text(2)?,
        holder_job_id: row.text(3)?,
        holder_node_uri: cairn_uri::canonical_home(&row.text(4)?),
        holder_project_id: row.text(5)?,
        holder_issue_number: row.opt_i64(6)?,
        holder_thread_id: row.opt_text(7)?,
        reason: row.text(8)?,
        state: LeaseState::parse(&row.text(9)?)?,
        authorized_by_grant_id: row.opt_text(10)?,
        acquired_by_principal: cairn_uri::canonical_home(&row.text(11)?),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inserted {
    Inserted,
    Held(Box<ExecutorLease>),
}

pub async fn insert_quiescing(db: &LocalDb, new: &ExecutorLease) -> DbResult<Inserted> {
    insert(db, new, LeaseState::Quiescing, None).await
}

pub async fn insert_capacity(
    db: &LocalDb,
    new: &ExecutorLease,
    grant: &CapacityGrantUse,
) -> DbResult<Inserted> {
    let LeaseScope::Capacity { reservation, .. } = &new.scope else {
        return Err(DbError::Row("expected capacity lease".into()));
    };
    if new.authorized_by_grant_id.as_deref() != Some(&grant.grant_id) {
        return Err(DbError::internal(
            "the lease does not cite the checked capacity grant",
        ));
    }
    check_grant_target(grant, new, *reservation, LeaseOperation::Acquire)?;
    check_service_appearance(
        new,
        new.capacity_appearance.as_ref(),
        grant.context.run_id.as_deref(),
    )?;
    insert(db, new, new.state, Some(grant)).await
}

pub async fn standing_service_job_id(
    db: &LocalDb,
    owner: &str,
    run_id: &str,
) -> DbResult<Option<String>> {
    let owner = owner.to_string();
    let run_id = run_id.to_string();
    db.read(move |conn| {
        let owner = owner.clone();
        let run_id = run_id.clone();
        Box::pin(async move { standing_service_job_id_conn(conn, &owner, &run_id).await })
    })
    .await
}

async fn standing_service_job_id_conn(
    conn: &super::TrackedConnection,
    owner: &str,
    run_id: &str,
) -> DbResult<Option<String>> {
    let Some((thread_id, service_id)) = cairn_common::identity::service_principal_ids(owner) else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT j.id FROM runs r JOIN jobs j ON j.id = r.job_id
             JOIN thread_services s ON s.thread_id = j.service_thread_id AND s.name = j.uri_segment
             JOIN threads t ON t.id = s.thread_id
             WHERE r.id = ?1 AND r.status = 'live' AND j.agent_config_id = 'service'
               AND s.id = ?2 AND s.version = 1 AND s.thread_id = ?3
               AND j.project_id = s.project_id AND t.project_id = s.project_id AND t.status = 'active'",
            params![run_id, service_id, thread_id],
        )
        .await?;
    rows.next().await?.map(|row| row.text(0)).transpose()
}

async fn check_live_service(
    conn: &super::TrackedConnection,
    lease: &ExecutorLease,
    appearance: Option<&AppearanceSnapshot>,
) -> DbResult<()> {
    check_service_appearance(lease, appearance, None)?;
    if let Some(PrincipalRef::Agent {
        node,
        run_id: Some(run_id),
    }) = appearance.map(AppearanceSnapshot::principal)
    {
        let current = standing_service_job_id_conn(conn, node, run_id).await?;
        if current.as_deref() != Some(lease.holder_job_id.as_str()) {
            return Err(DbError::internal(
                "the service run, owner thread or stored service ended before commit",
            ));
        }
    }
    Ok(())
}

fn appearance_json(appearance: Option<&AppearanceSnapshot>) -> DbResult<Option<String>> {
    appearance
        .map(|appearance| {
            serde_json::to_string(appearance).map_err(|error| {
                DbError::Row(format!(
                    "capacity lease appearance does not serialize: {error}"
                ))
            })
        })
        .transpose()
}

fn check_service_appearance(
    lease: &ExecutorLease,
    appearance: Option<&AppearanceSnapshot>,
    run_id: Option<&str>,
) -> DbResult<()> {
    if let LeaseScope::Capacity {
        owner_principal, ..
    } = &lease.scope
    {
        if cairn_common::identity::is_service_principal(owner_principal)
            && !appearance.is_some_and(|appearance| {
                appearance.evidence().transport == cairn_common::identity::AppearanceTransport::StandingServiceRelay
                    && matches!(appearance.principal(), PrincipalRef::Agent { node, run_id: Some(run) }
                        if node == owner_principal && run_id.is_none_or(|id| id == run))
            })
        {
            return Err(DbError::internal("the service lease mutation is missing its authenticated appearance"));
        }
    }
    Ok(())
}

fn check_grant_target(
    grant: &CapacityGrantUse,
    lease: &ExecutorLease,
    reservation: CapacityReservation,
    operation: LeaseOperation,
) -> DbResult<()> {
    let LeaseScope::Capacity {
        owner_principal, ..
    } = &lease.scope
    else {
        return Err(DbError::Row("expected capacity lease".into()));
    };
    let expected = LeaseCapacity {
        cores: reservation.cores.map(std::num::NonZeroU32::get),
        memory_bytes: reservation.memory_bytes.map(std::num::NonZeroU64::get),
    };
    if !matches!(&grant.request.scope.place, AuthorityPlace::Executor { executor_id, .. } if executor_id == &lease.executor_id)
        || grant.request.facts.lease_capacity != Some(expected)
        || grant.request.facts.lease_operation != Some(operation)
    {
        return Err(DbError::internal(
            "the approval does not describe the capacity lease mutation",
        ));
    }
    if cairn_common::identity::is_service_principal(owner_principal)
        && !matches!(&grant.context.actor, Some(PrincipalRef::Agent { node, run_id: None }) if node == owner_principal)
    {
        return Err(DbError::internal(
            "the capacity grant holder is not the service lease owner",
        ));
    }
    Ok(())
}

async fn insert(
    db: &LocalDb,
    new: &ExecutorLease,
    state: LeaseState,
    grant: Option<&CapacityGrantUse>,
) -> DbResult<Inserted> {
    let new = new.clone();
    let grant = grant.cloned();
    db.exclusive(move |conn| {
        let new = new.clone();
        let grant = grant.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                &format!("SELECT {COLUMNS} FROM executor_leases WHERE executor_id = ?1 AND released_at_ms IS NULL"),
                params![new.executor_id.as_str()],
            ).await?;
            let held = rows.next().await?.as_ref().map(lease).transpose()?;
            drop(rows);
            if let Some(held) = held {
                return Ok(Inserted::Held(Box::new(held)));
            }
            let (cores, memory_bytes, owner) = new.scope.columns()?;
            check_live_service(conn, &new, new.capacity_appearance.as_ref()).await?;
            if let Some(grant) = grant {
                grant.check_and_consume(conn).await?;
            }
            conn.execute(
        format!(
            "INSERT INTO executor_leases ({COLUMNS}) VALUES \
             (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL, ?14, ?15, NULL, NULL, NULL, ?16, ?17, ?18, ?19)"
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
            state.as_str().to_string(),
            new.authorized_by_grant_id.clone(),
            new.acquired_by_principal.clone(),
            new.acquired_at_ms,
            new.renewed_at_ms,
            new.expires_at_ms,
            cores,
            memory_bytes,
            owner,
            appearance_json(new.capacity_appearance.as_ref())?
        ],
    )
    .await?;
            Ok(Inserted::Inserted)
        })
    }).await
}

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

pub struct CapacityDeadline {
    pub renewed_at_ms: i64,
    pub expires_at_ms: i64,
}

pub async fn update_capacity(
    db: &LocalDb,
    expected: &ExecutorLease,
    reservation: CapacityReservation,
    now_ms: i64,
    CapacityDeadline {
        renewed_at_ms,
        expires_at_ms,
    }: CapacityDeadline,
    grant: Option<&CapacityGrantUse>,
    appearance: Option<&AppearanceSnapshot>,
) -> DbResult<bool> {
    let LeaseScope::Capacity {
        owner_principal,
        reservation: old,
    } = &expected.scope
    else {
        return Err(DbError::Row(
            "cannot update capacity on a whole lease".into(),
        ));
    };
    let (old_cores, old_memory, owner) = expected.scope.columns()?;
    let (cores, memory, _) = LeaseScope::Capacity {
        reservation,
        owner_principal: owner_principal.clone(),
    }
    .columns()?;
    if let Some(grant) = grant {
        let operation = grant
            .request
            .facts
            .lease_operation
            .ok_or_else(|| DbError::internal("capacity lease mutation has no operation"))?;
        if operation == LeaseOperation::Acquire
            || (operation == LeaseOperation::Renew && reservation != *old)
        {
            return Err(DbError::internal(
                "the capacity grant does not approve this update",
            ));
        }
        check_grant_target(grant, expected, reservation, operation)?;
    } else if renewed_at_ms != expected.renewed_at_ms
        || expires_at_ms != expected.expires_at_ms
        || reservation == *old
        || reservation.cores > old.cores
        || reservation.memory_bytes > old.memory_bytes
    {
        return Err(DbError::internal(
            "capacity growth and renewal require a live grant",
        ));
    }
    check_service_appearance(
        expected,
        appearance,
        grant.and_then(|grant| grant.context.run_id.as_deref()),
    )?;
    let expected = expected.clone();
    let appearance = appearance.cloned();
    let grant = grant.cloned();
    db.exclusive(move |conn| {
        let expected = expected.clone();
        let grant = grant.clone();
        let [owner, flat_owner] = owner
            .as_deref()
            .map(cairn_uri::home_spellings)
            .map_or([None, None], |spellings| spellings.map(Some));
        let appearance = appearance.clone();
        Box::pin(async move {
            check_live_service(conn, &expected, appearance.as_ref()).await?;
            let changed = conn
                .execute(
                    "UPDATE executor_leases SET reserved_cores = ?1, reserved_memory_bytes = ?2, \
         renewed_at_ms = ?3, expires_at_ms = ?4, capacity_appearance_json = COALESCE(?13, capacity_appearance_json),
         authorized_by_grant_id = COALESCE(?14, authorized_by_grant_id) WHERE id = ?5 AND released_at_ms IS NULL \
         AND expires_at_ms > ?6 AND expires_at_ms = ?7 AND renewed_at_ms = ?8 \
         AND capacity_owner_principal IN (?9, ?15) AND reserved_cores IS ?10 \
         AND reserved_memory_bytes IS ?11 AND expires_at_ms > ?12",
                    params![
                        cores,
                        memory,
                        renewed_at_ms,
                        expires_at_ms,
                        expected.id.clone(),
                        now_ms,
                        expected.expires_at_ms,
                        expected.renewed_at_ms,
                        owner,
                        old_cores,
                        old_memory,
                        chrono::Utc::now().timestamp_millis(),
                        appearance_json(appearance.as_ref())?,
                        grant.as_ref().map(|grant| grant.grant_id.clone()),
                        flat_owner
                    ],
                )
                .await?;
            if changed > 0 {
                if let Some(grant) = grant {
                    grant.check_and_consume(conn).await?;
                }
            }
            Ok(changed > 0)
        })
    })
    .await
}

pub async fn release(
    db: &LocalDb,
    id: &str,
    cause: ReleaseCause,
    principal: Option<&str>,
    at_ms: i64,
) -> DbResult<Option<ExecutorLease>> {
    release_with_appearance(db, id, cause, principal, at_ms, None).await
}

pub async fn release_with_appearance(
    db: &LocalDb,
    id: &str,
    cause: ReleaseCause,
    principal: Option<&str>,
    at_ms: i64,
    appearance: Option<&AppearanceSnapshot>,
) -> DbResult<Option<ExecutorLease>> {
    if cause == ReleaseCause::HolderRelease {
        if let Some(lease) = by_id(db, id).await? {
            check_service_appearance(&lease, appearance, None)?;
        }
    }
    let changed = db
        .execute(
            "UPDATE executor_leases SET state = 'released', released_at_ms = ?2, \
             release_cause = ?3, released_by_principal = ?4, \
             capacity_appearance_json = COALESCE(?5, capacity_appearance_json) \
             WHERE id = ?1 AND released_at_ms IS NULL",
            params![
                id.to_string(),
                at_ms,
                cause.as_str().to_string(),
                principal.map(str::to_string),
                appearance_json(appearance)?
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
            scope: LeaseScope::Whole,
            capacity_appearance: None,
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
    async fn capacity_shrink_keeps_the_deadline_and_rejects_stale_replacement() {
        let db = migrated_test_db("capacity-lease-shrink").await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let mut before = new_lease("capacity", "executor");
        before.renewed_at_ms = now;
        before.expires_at_ms = now + 60_000;
        before.scope = LeaseScope::Capacity {
            reservation: CapacityReservation {
                cores: std::num::NonZeroU32::new(8),
                memory_bytes: std::num::NonZeroU64::new(4096),
            },
            owner_principal: before.holder_node_uri.clone(),
        };
        assert_eq!(
            insert(&db, &before, LeaseState::Active, None)
                .await
                .unwrap(),
            Inserted::Inserted
        );
        let smaller = CapacityReservation {
            cores: std::num::NonZeroU32::new(4),
            memory_bytes: None,
        };
        let shrink = || {
            update_capacity(
                &db,
                &before,
                smaller,
                now,
                CapacityDeadline {
                    renewed_at_ms: before.renewed_at_ms,
                    expires_at_ms: before.expires_at_ms,
                },
                None,
                None,
            )
        };
        assert!(shrink().await.unwrap());
        assert!(!shrink().await.unwrap());
        let after = by_id(&db, &before.id).await.unwrap().unwrap();
        assert_eq!(after.expires_at_ms, before.expires_at_ms);
        assert_eq!(
            after.scope,
            LeaseScope::Capacity {
                reservation: smaller,
                owner_principal: before.holder_node_uri.clone(),
            }
        );
        assert!(matches!(
            insert_quiescing(&db, &new_lease("whole", "executor"))
                .await
                .unwrap(),
            Inserted::Held(_)
        ));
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

        let Inserted::Held(held) = insert_quiescing(&db, &new_lease("l2", "exec-a"))
            .await
            .unwrap()
        else {
            panic!("a held machine refuses a second lease");
        };
        assert_eq!(held.id, "l1");
        let raced = db
            .execute(
                format!(
                    "INSERT INTO executor_leases ({COLUMNS}) SELECT 'l3', executor_id, \
                     executor_name, holder_job_id, holder_node_uri, holder_project_id, \
                     holder_issue_number, holder_thread_id, reason, 'quiescing', \
                     authorized_by_grant_id, acquired_by_principal, acquired_at_ms, NULL, \
                     renewed_at_ms, expires_at_ms, NULL, NULL, NULL, NULL, NULL, NULL, NULL \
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

        insert_quiescing(&db, &new_lease("l5", "exec-b"))
            .await
            .unwrap();
        assert!(renew(&db, "l5", 900, 5_000).await.unwrap());
        assert!(expire(&db, "l5", 1_500).await.unwrap().is_none());
        let expired = expire(&db, "l5", 5_000).await.unwrap().unwrap();
        assert_eq!(expired.release_cause, Some(ReleaseCause::Expired));

        assert_eq!(
            insert_quiescing(&db, &new_lease("l4", "exec-a"))
                .await
                .unwrap(),
            Inserted::Inserted
        );
    }
}
