pub use super::device_enrollment::box_setup::{self, SetupGrant, SetupGrantRefusal};
use super::device_enrollment::{self, DeviceKind};
pub use super::device_enrollment::{
    AcceptOutcome, BearerSubject, RecoverySource, UnrecognizedBearer,
};
use crate::storage::{DbResult, LocalDb, RowExt};
use cairn_common::executor_protocol::{
    BoxSetupAttestation, EnrollmentRejectionReason, ExecutorEnrollmentIdentity, ExecutorIdentity,
};

pub async fn create_grant(
    db: &LocalDb,
    runner: &str,
    endpoint: Option<&str>,
    device: Option<&str>,
    ttl: i64,
) -> Result<String, String> {
    device_enrollment::create_grant(db, DeviceKind::Executor, runner, endpoint, device, ttl).await
}
pub async fn token_may_open_handshake(db: &LocalDb, raw: &str) -> DbResult<bool> {
    device_enrollment::token_may_open_handshake(db, DeviceKind::Executor, raw).await
}
pub async fn token_is_known(db: &LocalDb, raw: &str) -> DbResult<bool> {
    device_enrollment::token_is_known(db, DeviceKind::Executor, raw).await
}
pub async fn executor_name_for_token(db: &LocalDb, raw: &str) -> Option<String> {
    device_enrollment::executor_name_for_token(db, DeviceKind::Executor, raw).await
}
pub async fn describe_unrecognized_bearer(db: &LocalDb, raw: &str) -> UnrecognizedBearer {
    device_enrollment::describe_unrecognized_bearer(db, DeviceKind::Executor, raw).await
}
pub async fn create_recovery_grant(
    db: &LocalDb,
    runner: &str,
    endpoint: &str,
    device: &str,
    ttl: i64,
) -> Result<Option<String>, String> {
    device_enrollment::create_recovery_grant(
        db,
        DeviceKind::Executor,
        runner,
        endpoint,
        device,
        ttl,
    )
    .await
}
pub async fn accept(
    db: &LocalDb,
    bearer: &str,
    enrollment: &ExecutorEnrollmentIdentity,
    identity: &ExecutorIdentity,
    attested: Option<&BoxSetupAttestation>,
    runner: &str,
    allow_recovery: bool,
) -> Result<AcceptOutcome, EnrollmentRejectionReason> {
    device_enrollment::accept_with_recovery(
        db,
        DeviceKind::Executor,
        bearer,
        enrollment,
        identity,
        attested,
        runner,
        allow_recovery,
    )
    .await
}
pub async fn rotate_credential(
    db: &LocalDb,
    current: &str,
    identity: &ExecutorIdentity,
    runner: &str,
) -> Result<Option<(String, i64)>, EnrollmentRejectionReason> {
    device_enrollment::rotate_credential(db, DeviceKind::Executor, current, identity, runner).await
}
pub async fn confirm_rotated_credential(
    db: &LocalDb,
    credential: &str,
    identity: &ExecutorIdentity,
    runner: &str,
) -> Result<bool, String> {
    device_enrollment::confirm_rotated_credential(
        db,
        DeviceKind::Executor,
        credential,
        identity,
        runner,
    )
    .await
}
pub async fn rename(db: &LocalDb, endpoint: &str, new_name: &str) -> Result<(), String> {
    device_enrollment::rename(db, endpoint, new_name).await
}
pub async fn revoke(
    db: &LocalDb,
    endpoint: &str,
    device: &str,
    runner: &str,
) -> Result<bool, String> {
    device_enrollment::revoke(db, DeviceKind::Executor, endpoint, device, runner).await
}

pub async fn is_revoked_current_credential(
    db: &LocalDb,
    raw: &str,
    identity: &ExecutorIdentity,
    runner: &str,
) -> DbResult<bool> {
    if identity.executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID {
        return Ok(false);
    }
    device_enrollment::is_revoked_current_credential(
        db,
        DeviceKind::Executor,
        raw,
        identity,
        runner,
    )
    .await
}

pub async fn enrolled_remote_identities(
    db: &LocalDb,
    runner: &str,
) -> DbResult<std::collections::BTreeSet<(String, String)>> {
    let runner = runner.to_owned();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT enrolled_endpoint_id, device_id FROM executor_enrollments
                     WHERE device_kind=?1 AND runner_device_id=?2 AND revoked_at IS NULL
                       AND enrolled_endpoint_id<>?3",
                    cairn_db::turso::params![
                        DeviceKind::Executor.as_str(),
                        runner,
                        cairn_config::fleet::COLOCATED_EXECUTOR_ID
                    ],
                )
                .await?;
            let mut identities = std::collections::BTreeSet::new();
            while let Some(row) = rows.next().await? {
                identities.insert((row.text(0)?, row.text(1)?));
            }
            Ok(identities)
        })
    })
    .await
}
