use super::{hash, token, CREDENTIAL_LIFETIME_SECONDS, CREDENTIAL_ROTATE_BEFORE_SECONDS};
use crate::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug)]
pub struct RemoteClient {
    pub enrollment_id: String,
    pub principal_json: String,
    pub display_name: String,
    pub public_key: Vec<u8>,
    pub generation: i64,
    pub expires_at: i64,
}

pub async fn redeem_verified_grant(
    db: &LocalDb,
    runner: &str,
    grant: &str,
    public_key: &[u8],
    asserted_key_backing: &str,
) -> DbResult<Option<(String, String)>> {
    let fingerprint = format!("{:x}", Sha256::digest(public_key));
    let enrollment_id = uuid::Uuid::new_v4().to_string();
    let credential = token();
    let credential_hash = hash(&credential);
    let grant = hash(grant);
    let runner = runner.to_owned();
    let key = public_key.to_vec();
    let backing = asserted_key_backing.to_owned();
    let id = enrollment_id.clone();
    let redeemed = db
        .exclusive(move |conn| {
            let (grant, runner, fingerprint) = (grant.clone(), runner.clone(), fingerprint.clone());
            let (id, credential_hash) = (id.clone(), credential_hash.clone());
            let (key, backing) = (key.clone(), backing.clone());
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let added = conn
                    .execute(
                        "INSERT INTO executor_enrollments
                         (device_kind, enrolled_endpoint_id, device_id, runner_device_id,
                          credential_hash, enrolled_at, updated_at, expires_at, enrolling_principal,
                          remote_display_name, remote_public_key, remote_asserted_key_backing,
                          remote_enrollment_approval)
                         SELECT 'remote_client', ?1, ?1, runner_device_id, ?2, ?3, ?3, ?4,
                                enrolling_principal, remote_display_name, ?5, ?6, remote_enrollment_approval
                         FROM executor_enrollment_grants
                         WHERE token_hash=?7 AND device_kind='remote_client' AND runner_device_id=?8
                           AND consumed_at IS NULL AND expires_at>?3
                           AND (remote_key_fingerprint IS NULL OR remote_key_fingerprint=?9)",
                        params![
                            id,
                            credential_hash,
                            now,
                            now + CREDENTIAL_LIFETIME_SECONDS,
                            key,
                            backing,
                            grant.clone(),
                            runner,
                            fingerprint
                        ],
                    )
                    .await?;
                if added == 0 {
                    return Ok(false);
                }
                conn.execute(
                    "UPDATE executor_enrollment_grants SET consumed_at=?2 WHERE token_hash=?1",
                    params![grant, now],
                )
                .await?;
                Ok(true)
            })
        })
        .await?;
    if redeemed {
        db.remote_client_changed();
    }
    Ok(redeemed.then_some((enrollment_id, credential)))
}

pub async fn current(
    db: &LocalDb,
    runner: &str,
    credential: &str,
) -> DbResult<Option<RemoteClient>> {
    let runner = runner.to_owned();
    let digest = hash(credential);
    db.read(move |conn| {
        let (runner, digest) = (runner.clone(), digest.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT enrolled_endpoint_id, enrolling_principal, remote_display_name,
                            remote_public_key, credential_generation, expires_at
                     FROM executor_enrollments WHERE device_kind='remote_client'
                       AND runner_device_id=?1 AND credential_hash=?2
                       AND revoked_at IS NULL AND expires_at>?3",
                    params![runner, digest, chrono::Utc::now().timestamp()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(RemoteClient {
                enrollment_id: row.text(0)?,
                principal_json: row.text(1)?,
                display_name: row.text(2)?,
                public_key: row.blob(3)?,
                generation: row.i64(4)?,
                expires_at: row.i64(5)?,
            }))
        })
    })
    .await
}

pub async fn demand_until(db: &LocalDb, runner: &str) -> DbResult<Option<i64>> {
    let runner = runner.to_owned();
    db.read(move |conn| {
        let runner = runner.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT MAX(expires_at) FROM (
                       SELECT expires_at FROM executor_enrollments
                        WHERE device_kind='remote_client' AND runner_device_id=?1 AND revoked_at IS NULL
                       UNION ALL
                       SELECT expires_at FROM executor_enrollment_grants
                        WHERE device_kind='remote_client' AND runner_device_id=?1 AND consumed_at IS NULL
                     ) WHERE expires_at>?2",
                    params![runner, chrono::Utc::now().timestamp()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.opt_i64(0),
                None => Ok(None),
            }
        })
    })
    .await
}

pub async fn stage_rotation(
    db: &LocalDb,
    runner: &str,
    credential: &str,
) -> DbResult<Option<String>> {
    let runner = runner.to_owned();
    let digest = hash(credential);
    let replacement = token();
    let next = hash(&replacement);
    let changed = db
        .write(move |conn| {
            let (runner, digest, next) = (runner.clone(), digest.clone(), next.clone());
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                Ok(conn.execute(
                    "UPDATE executor_enrollments
                     SET remote_pending_credential_hash=?4, remote_pending_expires_at=?5
                     WHERE device_kind='remote_client' AND runner_device_id=?1 AND credential_hash=?2
                       AND revoked_at IS NULL AND expires_at>?3 AND expires_at<=?6",
                    params![runner, digest, now, next, now + CREDENTIAL_LIFETIME_SECONDS,
                        now + CREDENTIAL_ROTATE_BEFORE_SECONDS],
                ).await? == 1)
            })
        })
        .await?;
    Ok(changed.then_some(replacement))
}

pub async fn confirm_rotation(
    db: &LocalDb,
    runner: &str,
    current: &str,
    replacement: &str,
) -> DbResult<bool> {
    let runner = runner.to_owned();
    let current = hash(current);
    let next = hash(replacement);
    let confirmed = db.write(move |conn| {
        let (runner, current, next) = (runner.clone(), current.clone(), next.clone());
        Box::pin(async move {
            Ok(conn.execute(
                "UPDATE executor_enrollments
                 SET credential_hash=remote_pending_credential_hash, expires_at=remote_pending_expires_at,
                     remote_pending_credential_hash=NULL, remote_pending_expires_at=NULL,
                     credential_generation=credential_generation+1, updated_at=?4
                 WHERE device_kind='remote_client' AND runner_device_id=?1 AND credential_hash=?2
                   AND remote_pending_credential_hash=?3 AND revoked_at IS NULL AND expires_at>?4
                   AND remote_pending_expires_at>?4",
                params![runner, current, next, chrono::Utc::now().timestamp()],
            ).await? == 1)
        })
    })
    .await?;
    if confirmed {
        db.remote_client_changed();
    }
    Ok(confirmed)
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteClientSummary {
    enrollment_id: String,
    display_name: String,
    key_fingerprint: String,
    asserted_key_backing: String,
    expires_at: i64,
    revoked_at: Option<i64>,
}

pub async fn list(db: &LocalDb, runner: &str) -> DbResult<Vec<RemoteClientSummary>> {
    let runner = runner.to_owned();
    db.read(move |conn| {
        let runner = runner.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT enrolled_endpoint_id, remote_display_name, remote_public_key,
                            remote_asserted_key_backing, expires_at, revoked_at
                     FROM executor_enrollments WHERE device_kind='remote_client' AND runner_device_id=?1
                     ORDER BY enrolled_at DESC, enrolled_endpoint_id LIMIT 200",
                    params![runner],
                )
                .await?;
            let mut devices = Vec::new();
            while let Some(row) = rows.next().await? {
                devices.push(RemoteClientSummary {
                    enrollment_id: row.text(0)?,
                    display_name: row.text(1)?,
                    key_fingerprint: format!("{:x}", Sha256::digest(row.blob(2)?)),
                    asserted_key_backing: row.text(3)?,
                    expires_at: row.i64(4)?,
                    revoked_at: row.opt_i64(5)?,
                });
            }
            Ok(devices)
        })
    })
    .await
}

pub async fn revoke(db: &LocalDb, runner: &str, enrollment_id: &str) -> Result<bool, String> {
    let revoked = super::revoke(
        db,
        super::DeviceKind::RemoteClient,
        enrollment_id,
        enrollment_id,
        runner,
    )
    .await?;
    if revoked {
        db.remote_client_changed();
    }
    Ok(revoked)
}

pub async fn generation_is_active(
    db: &LocalDb,
    runner: &str,
    enrollment_id: &str,
    generation: i64,
) -> DbResult<bool> {
    let (runner, id) = (runner.to_owned(), enrollment_id.to_owned());
    db.read(move |conn| {
        let (runner, id) = (runner.clone(), id.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM executor_enrollments
                     WHERE device_kind='remote_client' AND runner_device_id=?1 AND enrolled_endpoint_id=?2
                       AND credential_generation=?3 AND revoked_at IS NULL AND expires_at>?4",
                    params![runner, id, generation, chrono::Utc::now().timestamp()],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
}

pub async fn wait_until_cutoff(db: &LocalDb, runner: &str, client: &RemoteClient) {
    let mut changed = db.subscribe_remote_client_changes();
    let now = chrono::Utc::now().timestamp_millis();
    let remaining_ms = client.expires_at.saturating_mul(1_000).saturating_sub(now);
    let deadline =
        tokio::time::Instant::now() + std::time::Duration::from_millis(remaining_ms.max(0) as u64);
    loop {
        if !generation_is_active(db, runner, &client.enrollment_id, client.generation)
            .await
            .unwrap_or(false)
        {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return,
            result = changed.changed() => {
                if result.is_err() {
                    return;
                }
            }
        }
    }
}
