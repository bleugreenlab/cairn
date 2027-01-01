use cairn_common::executor_protocol::BoxSetupAttestation;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use super::{hash, token, DeviceKind};
use crate::storage::{DbResult, LocalDb, RowExt};

const EXECUTOR: &str = DeviceKind::Executor.as_str();

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetupGrant {
    pub approved: BoxSetupAttestation,
    pub runner_device_id: String,
    pub executor_id: String,
    pub device_id: String,
    pub ttl_seconds: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupGrantRefusal {
    AlreadyUsed,
    ExecutorIdTaken,
}

async fn standing_conn(
    conn: &TrackedConnection,
    setup_id: &str,
    executor_id: &str,
) -> DbResult<Option<SetupGrantRefusal>> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM executor_enrollment_grants WHERE setup_id=?1 AND setup_id IS NOT NULL AND consumed_at IS NOT NULL LIMIT 1",
            params![setup_id],
        )
        .await?;
    if rows.next().await?.is_some() {
        return Ok(Some(SetupGrantRefusal::AlreadyUsed));
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT 1 FROM executor_enrollments WHERE device_kind=?1 AND enrolled_endpoint_id=?2 LIMIT 1",
            params![EXECUTOR, executor_id],
        )
        .await?;
    if rows.next().await?.is_some() {
        return Ok(Some(SetupGrantRefusal::ExecutorIdTaken));
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT 1 FROM executor_enrollment_grants WHERE device_kind=?1 AND expected_enrolled_endpoint_id=?2 AND setup_id IS NOT ?3 LIMIT 1",
            params![EXECUTOR, executor_id, setup_id],
        )
        .await?;
    Ok(rows
        .next()
        .await?
        .map(|_| SetupGrantRefusal::ExecutorIdTaken))
}

pub async fn standing(
    db: &LocalDb,
    setup_id: &str,
    executor_id: &str,
) -> DbResult<Option<SetupGrantRefusal>> {
    let (setup_id, executor_id) = (setup_id.to_string(), executor_id.to_string());
    db.read(|conn| {
        let (setup_id, executor_id) = (setup_id.clone(), executor_id.clone());
        Box::pin(async move { standing_conn(conn, &setup_id, &executor_id).await })
    })
    .await
}

// WHY: exclusive, because two concurrent writes could each find no other grant for this setup or id.
pub async fn issue(
    db: &LocalDb,
    grant: &SetupGrant,
) -> DbResult<Result<String, SetupGrantRefusal>> {
    let raw = token();
    let digest = hash(&raw);
    let now = chrono::Utc::now().timestamp();
    let refused = db
        .exclusive(|conn| {
            let (grant, digest) = (grant.clone(), digest.clone());
            Box::pin(async move {
                let approved = grant.approved;
                if let Some(refusal) =
                    standing_conn(conn, &approved.setup_id, &grant.executor_id).await?
                {
                    return Ok(Some(refusal));
                }
                conn.execute(
                    "DELETE FROM executor_enrollment_grants WHERE setup_id=?1 AND setup_id IS NOT NULL AND consumed_at IS NULL",
                    params![approved.setup_id.clone()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO executor_enrollment_grants (token_hash,device_kind,runner_device_id,expected_enrolled_endpoint_id,expected_device_id,expires_at,created_at,setup_id,setup_image_digest,setup_system_disk_serial,setup_role) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![
                        digest,
                        EXECUTOR,
                        grant.runner_device_id,
                        grant.executor_id,
                        grant.device_id,
                        now + grant.ttl_seconds,
                        now,
                        approved.setup_id,
                        approved.measured_digest,
                        approved.system_disk_serial,
                        approved.role.as_str()
                    ],
                )
                .await?;
                Ok(None)
            })
        })
        .await?;
    Ok(refused.map_or(Ok(raw), Err))
}

pub(super) async fn refusal_conn(
    conn: &TrackedConnection,
    digest: &str,
    kind: &str,
    executor_id: &str,
    attested: Option<&BoxSetupAttestation>,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT setup_id,setup_image_digest,setup_system_disk_serial,setup_role FROM executor_enrollment_grants WHERE token_hash=?1 AND device_kind=?2 AND consumed_at IS NULL",
            params![digest, kind],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let approved = [
        row.opt_text(0)?,
        row.opt_text(1)?,
        row.opt_text(2)?,
        row.opt_text(3)?,
    ];
    drop(rows);
    let attested =
        match (approved[0].is_some(), attested) {
            (false, None) => return Ok(None),
            (false, Some(_)) => {
                return Ok(Some(
                    "this enrollment grant was not issued for a box setup".into(),
                ))
            }
            (true, None) => return Ok(Some(
                "this enrollment grant was issued for a box setup, and the machine reported none"
                    .into(),
            )),
            (true, Some(attested)) => attested,
        };
    let reported = [
        ("setup", attested.setup_id.as_str()),
        ("image digest", attested.measured_digest.as_str()),
        ("system disk serial", attested.system_disk_serial.as_str()),
        ("role", attested.role.as_str()),
    ];
    for (approved, (what, reported)) in approved.iter().zip(reported) {
        if approved.as_deref() != Some(reported) {
            return Ok(Some(format!(
                "the machine's {what} is not the one its operator approved"
            )));
        }
    }
    let mut rows = conn
        .query(
            "SELECT 1 FROM executor_enrollments WHERE device_kind=?1 AND enrolled_endpoint_id=?2 LIMIT 1",
            params![kind, executor_id],
        )
        .await?;
    Ok(rows
        .next()
        .await?
        .map(|_| "this executor ID was already enrolled, and a box setup never reuses one".into()))
}

pub async fn refusal(
    db: &LocalDb,
    raw: &str,
    executor_id: &str,
    attested: Option<&BoxSetupAttestation>,
) -> DbResult<Option<String>> {
    let (digest, executor_id, attested) = (hash(raw), executor_id.to_string(), attested.cloned());
    db.read(|conn| {
        let (digest, executor_id, attested) =
            (digest.clone(), executor_id.clone(), attested.clone());
        Box::pin(async move {
            refusal_conn(conn, &digest, EXECUTOR, &executor_id, attested.as_ref()).await
        })
    })
    .await
}

#[cfg(test)]
mod tests;
