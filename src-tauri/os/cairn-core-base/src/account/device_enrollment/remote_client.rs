use super::{hash, token, CREDENTIAL_LIFETIME_SECONDS};
use crate::account::executor_host::{
    admit, host_identifier, ExecutorHosts, HostFacts, HostRefusal, EXECUTOR_HOST_REASON,
    MISSING_FACTS_REASON,
};
use crate::storage::{DbResult, LocalDb, RowExt};
use cairn_common::identity::KeyBacking;
use cairn_common::remote_gui::{DeviceStatus, ExecutorIndicators, HostReport, Refusal};
use cairn_db::turso::params;
use sha2::{Digest, Sha256};
use std::net::IpAddr;

const FILE_KEY_LIFETIME_SECONDS: i64 = 3 * 24 * 60 * 60;

const fn permits(permitted: KeyBacking, asserted: KeyBacking) -> bool {
    matches!(
        (permitted, asserted),
        (_, KeyBacking::OsBacked) | (KeyBacking::PrivateFile, KeyBacking::PrivateFile)
    )
}

const fn lifetime_seconds(backing: KeyBacking) -> i64 {
    match backing {
        KeyBacking::OsBacked => CREDENTIAL_LIFETIME_SECONDS,
        KeyBacking::PrivateFile => FILE_KEY_LIFETIME_SECONDS,
    }
}

#[derive(Clone, Debug)]
pub struct RemoteClient {
    pub enrollment_id: String,
    pub principal_json: String,
    pub display_name: String,
    pub public_key: Vec<u8>,
    pub generation: i64,
    pub expires_at: i64,
    pub permitted_key_backing: KeyBacking,
    pub asserted_key_backing: KeyBacking,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Redemption {
    Enrolled {
        enrollment_id: String,
        credential: String,
    },
    NoGrant,
    BackingBelowPermitted,
    Host(HostRefusal),
    WrongMachine,
    Reserved,
}

pub struct EnrollingDevice<'a> {
    pub public_key: &'a [u8],
    pub asserted: KeyBacking,
    pub host: &'a HostReport,
    pub peer: Option<IpAddr>,
}

pub async fn redeem_verified_grant(
    db: &LocalDb,
    runner: &str,
    grant: &str,
    device: EnrollingDevice<'_>,
    executors: &ExecutorHosts,
    here: Option<&str>,
) -> DbResult<Redemption> {
    let EnrollingDevice {
        public_key,
        asserted,
        host: report,
        peer,
    } = device;
    let report = report.clone();
    let here = here.map(str::to_owned);
    let fingerprint = format!("{:x}", Sha256::digest(public_key));
    let enrollment_id = uuid::Uuid::new_v4().to_string();
    let credential = token();
    let credential_hash = hash(&credential);
    let grant = hash(grant);
    let runner = runner.to_owned();
    let key = public_key.to_vec();
    let id = enrollment_id.clone();
    let executors = executors.clone();
    let outcome = db
        .exclusive(move |conn| {
            let (grant, runner, fingerprint) = (grant.clone(), runner.clone(), fingerprint.clone());
            let (id, credential_hash, key) = (id.clone(), credential_hash.clone(), key.clone());
            let (executors, report) = (executors.clone(), report.clone());
            let here = here.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let mut rows = conn
                    .query(
                        "SELECT remote_permitted_key_backing, remote_host_key_fingerprints,
                                remote_host_identifiers, remote_reserved_by_machine,
                                remote_machine_id
                         FROM executor_enrollment_grants
                         WHERE token_hash=?1 AND device_kind='remote_client' AND runner_device_id=?2
                           AND consumed_at IS NULL AND expires_at>?3
                           AND (remote_key_fingerprint IS NULL OR remote_key_fingerprint=?4)",
                        params![grant.clone(), runner.clone(), now, fingerprint],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(Redemption::NoGrant);
                };
                let Some(permitted) = KeyBacking::parse(&row.text(0)?) else {
                    return Ok(Redemption::NoGrant);
                };
                let approved = HostFacts::from_stored(row.opt_text(1)?, row.opt_text(2)?);
                let reserved_by = row.opt_text(3)?;
                let confirmed_machine = row.opt_text(4)?;
                drop(rows);
                if let Some(minted_on) = reserved_by {
                    if here
                        .as_deref()
                        .is_none_or(|here| here.eq_ignore_ascii_case(&minted_on))
                    {
                        return Ok(Redemption::Reserved);
                    }
                }
                if !permits(permitted, asserted) {
                    return Ok(Redemption::BackingBelowPermitted);
                }
                if approved.is_empty() {
                    return Ok(Redemption::Host(HostRefusal::MissingFacts));
                }
                let mut host = approved.clone();
                host.extend(&HostFacts::from_report(&report));
                if let Err(refusal) = admit(&host, peer, &report.executor, &executors) {
                    return Ok(Redemption::Host(refusal));
                }
                if !host_identifier(&report.machine_id).is_some_and(|machine| {
                    match &confirmed_machine {
                        Some(confirmed) => machine.eq_ignore_ascii_case(confirmed),
                        None => approved.identifiers.contains(&machine),
                    }
                }) {
                    return Ok(Redemption::WrongMachine);
                }
                let (host_keys, host_identifiers) = host.to_stored();
                conn.execute(
                    "INSERT INTO executor_enrollments
                     (device_kind, enrolled_endpoint_id, device_id, runner_device_id,
                      credential_hash, enrolled_at, updated_at, expires_at, enrolling_principal,
                      remote_display_name, remote_public_key, remote_asserted_key_backing,
                      remote_enrollment_approval, remote_permitted_key_backing,
                      remote_host_key_fingerprints, remote_host_identifiers, remote_peer_address,
                      remote_approval_key_fingerprint, remote_approval_permit_expires_at)
                     SELECT 'remote_client', ?1, ?1, runner_device_id, ?2, ?3, ?3, ?4,
                            enrolling_principal, remote_display_name, ?5, ?6, remote_enrollment_approval,
                            remote_permitted_key_backing, ?9, ?10, ?8, remote_approval_key_fingerprint,
                            CASE WHEN remote_approval_key_fingerprint IS NULL THEN NULL ELSE expires_at END
                     FROM executor_enrollment_grants WHERE token_hash=?7",
                    params![
                        id.clone(),
                        credential_hash,
                        now,
                        now + lifetime_seconds(permitted),
                        key,
                        asserted.as_str(),
                        grant.clone(),
                        peer.map(|address| address.to_canonical().to_string()),
                        host_keys,
                        host_identifiers
                    ],
                )
                .await?;
                conn.execute(
                    "UPDATE executor_enrollment_grants SET consumed_at=?2, remote_enrollment_id=?3
                     WHERE token_hash=?1",
                    params![grant, now, id.clone()],
                )
                .await?;
                Ok(Redemption::Enrolled {
                    enrollment_id: id,
                    credential: String::new(),
                })
            })
        })
        .await?;
    Ok(match outcome {
        Redemption::Enrolled { enrollment_id, .. } => {
            db.remote_client_changed();
            Redemption::Enrolled {
                enrollment_id,
                credential,
            }
        }
        refused => refused,
    })
}

pub const PROVISIONING_FAILED: &str = "provisioning_failed";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Retired {
    Deleted,
    Revoked(String),
    Nothing,
}

pub async fn retire_grant(db: &LocalDb, runner: &str, grant: &str) -> DbResult<Retired> {
    let (runner, digest) = (runner.to_owned(), hash(grant));
    let _access = db.end_remote_client_access().await;
    let retired = db
        .write(move |conn| {
            let (runner, digest) = (runner.clone(), digest.clone());
            Box::pin(async move {
                let deleted = conn
                    .execute(
                        "DELETE FROM executor_enrollment_grants
                         WHERE token_hash=?1 AND device_kind='remote_client'
                           AND runner_device_id=?2 AND consumed_at IS NULL",
                        params![digest.clone(), runner.clone()],
                    )
                    .await?;
                if deleted == 1 {
                    return Ok(Retired::Deleted);
                }
                let mut rows = conn
                    .query(
                        "SELECT remote_enrollment_id FROM executor_enrollment_grants
                         WHERE token_hash=?1 AND device_kind='remote_client'
                           AND runner_device_id=?2 AND consumed_at IS NOT NULL",
                        params![digest, runner.clone()],
                    )
                    .await?;
                let produced = match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                };
                drop(rows);
                let Some(id) = produced else {
                    return Ok(Retired::Nothing);
                };
                let now = chrono::Utc::now().timestamp();
                Ok(
                    if revoke_with_reason(conn, &runner, &id, PROVISIONING_FAILED, now).await? {
                        Retired::Revoked(id)
                    } else {
                        Retired::Nothing
                    },
                )
            })
        })
        .await?;
    if retired != Retired::Nothing {
        db.remote_client_changed();
    }
    Ok(retired)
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
                            remote_public_key, credential_generation, expires_at,
                            COALESCE(remote_permitted_key_backing, 'os_backed'),
                            remote_asserted_key_backing
                     FROM executor_enrollments WHERE device_kind='remote_client'
                       AND runner_device_id=?1 AND credential_hash=?2
                       AND revoked_at IS NULL AND expires_at>?3",
                    params![runner, digest, chrono::Utc::now().timestamp()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let (Some(permitted), Some(asserted)) = (
                KeyBacking::parse(&row.text(6)?),
                KeyBacking::parse(&row.text(7)?),
            ) else {
                return Ok(None);
            };
            Ok(Some(RemoteClient {
                enrollment_id: row.text(0)?,
                principal_json: row.text(1)?,
                display_name: row.text(2)?,
                public_key: row.blob(3)?,
                generation: row.i64(4)?,
                expires_at: row.i64(5)?,
                permitted_key_backing: permitted,
                asserted_key_backing: asserted,
            }))
        })
    })
    .await
}

fn refusal_for(revocation_reason: Option<&str>) -> Refusal {
    match revocation_reason {
        Some(MISSING_FACTS_REASON) => Refusal::MissingHostFacts,
        Some(reason) if reason.starts_with(EXECUTOR_HOST_REASON) => Refusal::ExecutorHost,
        _ => Refusal::Revoked,
    }
}

pub async fn lapsed(
    db: &LocalDb,
    runner: &str,
    credential: &str,
) -> DbResult<Option<(Vec<u8>, Refusal)>> {
    let (runner, digest) = (runner.to_owned(), hash(credential));
    db.read(move |conn| {
        let (runner, digest) = (runner.clone(), digest.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT remote_public_key, revoked_at, remote_revocation_reason
                     FROM executor_enrollments
                     WHERE device_kind='remote_client' AND runner_device_id=?1
                       AND credential_hash=?2 AND (revoked_at IS NOT NULL OR expires_at<=?3)",
                    params![runner, digest, chrono::Utc::now().timestamp()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let refusal = if row.opt_i64(1)?.is_some() {
                refusal_for(row.opt_text(2)?.as_deref())
            } else {
                Refusal::Expired
            };
            Ok(Some((row.blob(0)?, refusal)))
        })
    })
    .await
}

pub async fn status(db: &LocalDb, runner: &str, enrollment_id: &str) -> DbResult<DeviceStatus> {
    let (runner, id) = (runner.to_owned(), enrollment_id.to_owned());
    db.read(move |conn| {
        let (runner, id) = (runner.clone(), id.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT enrolled_endpoint_id, expires_at,
                            COALESCE(remote_permitted_key_backing, 'os_backed')
                     FROM executor_enrollments
                     WHERE device_kind='remote_client' AND runner_device_id=?1
                       AND revoked_at IS NULL AND expires_at>?2",
                    params![runner, chrono::Utc::now().timestamp()],
                )
                .await?;
            let mut status = DeviceStatus {
                expires_at: 0,
                last_active: true,
                acts_as_desktop: false,
            };
            while let Some(row) = rows.next().await? {
                if row.text(0)? == id {
                    status.expires_at = row.i64(1)?;
                    status.acts_as_desktop =
                        KeyBacking::parse(&row.text(2)?) == Some(KeyBacking::OsBacked);
                } else {
                    status.last_active = false;
                }
            }
            Ok(status)
        })
    })
    .await
}

pub const RELEASED_BY_DEVICE: &str = "released_by_device";

pub async fn release(db: &LocalDb, runner: &str, enrollment_id: &str) -> DbResult<bool> {
    let (runner, id) = (runner.to_owned(), enrollment_id.to_owned());
    let _access = db.end_remote_client_access().await;
    let released = db
        .write(move |conn| {
            let (runner, id) = (runner.clone(), id.clone());
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                revoke_with_reason(conn, &runner, &id, RELEASED_BY_DEVICE, now).await
            })
        })
        .await?;
    if released {
        db.remote_client_changed();
    }
    Ok(released)
}

pub async fn reservations(db: &LocalDb, runner: &str) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT token_hash FROM executor_enrollment_grants
         WHERE device_kind='remote_client' AND runner_device_id=?1
           AND consumed_at IS NULL AND remote_reserved_by_machine IS NOT NULL
         ORDER BY token_hash",
        params![runner.to_owned()],
        |row| cairn_db::storage::RowExt::text(row, 0),
    )
    .await
}

pub async fn retire_reservations(db: &LocalDb, runner: &str) -> DbResult<u64> {
    let runner = runner.to_owned();
    let retired = db
        .write(move |conn| {
            let runner = runner.clone();
            Box::pin(async move { retire_reservations_conn(conn, &runner).await })
        })
        .await?;
    if retired > 0 {
        db.remote_client_changed();
    }
    Ok(retired)
}

pub async fn retire_reservations_conn(
    conn: &cairn_db::storage::TrackedConnection,
    runner: &str,
) -> DbResult<u64> {
    Ok(conn
        .execute(
            "DELETE FROM executor_enrollment_grants
             WHERE device_kind='remote_client' AND runner_device_id=?1
               AND consumed_at IS NULL AND remote_reserved_by_machine IS NOT NULL",
            params![runner.to_owned()],
        )
        .await?)
}

// WHY: the listener closes when nothing demands it, so a device this check revoked would find the
// runner unreachable and never learn why. Its enrollment keeps the listener open until it would
// have expired; the listener answers it with the reason and nothing else.
pub async fn demand_until(db: &LocalDb, runner: &str) -> DbResult<Option<i64>> {
    let runner = runner.to_owned();
    db.read(move |conn| {
        let runner = runner.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT MAX(expires_at) FROM (
                       SELECT expires_at FROM executor_enrollments
                        WHERE device_kind='remote_client' AND runner_device_id=?1
                          AND (revoked_at IS NULL OR remote_revocation_reason=?3
                               OR substr(remote_revocation_reason,1,length(?4))=?4)
                       UNION ALL
                       SELECT expires_at FROM executor_enrollment_grants
                        WHERE device_kind='remote_client' AND runner_device_id=?1 AND consumed_at IS NULL
                     ) WHERE expires_at>?2",
                    params![
                        runner,
                        chrono::Utc::now().timestamp(),
                        MISSING_FACTS_REASON,
                        EXECUTOR_HOST_REASON
                    ],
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StagedRotation {
    Replacement(String),
    NotDue,
    Revoked(HostRefusal),
}

pub async fn stage_rotation(
    db: &LocalDb,
    runner: &str,
    credential: &str,
    peer: Option<IpAddr>,
    executors: &ExecutorHosts,
) -> DbResult<StagedRotation> {
    let runner = runner.to_owned();
    let digest = hash(credential);
    let replacement = token();
    let next = hash(&replacement);
    let executors = executors.clone();
    let _access = db.end_remote_client_access().await;
    let staged = db
        .write(move |conn| {
            let (runner, digest, next) = (runner.clone(), digest.clone(), next.clone());
            let executors = executors.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let mut rows = conn
                    .query(
                        "SELECT enrolled_endpoint_id,
                                COALESCE(remote_permitted_key_backing, 'os_backed'),
                                remote_host_key_fingerprints, remote_host_identifiers, expires_at,
                                remote_peer_address
                         FROM executor_enrollments
                         WHERE device_kind='remote_client' AND runner_device_id=?1
                           AND credential_hash=?2 AND revoked_at IS NULL AND expires_at>?3",
                        params![runner.clone(), digest.clone(), now],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(StagedRotation::NotDue);
                };
                let id = row.text(0)?;
                let Some(permitted) = KeyBacking::parse(&row.text(1)?) else {
                    return Ok(StagedRotation::NotDue);
                };
                let host = HostFacts::from_stored(row.opt_text(2)?, row.opt_text(3)?);
                let expires_at = row.i64(4)?;
                let recorded = stored_peer(row.opt_text(5)?);
                drop(rows);
                let current = peer.map(|address| address.to_canonical()).or(recorded);
                if let Err(refusal) =
                    admit(&host, current, &ExecutorIndicators::default(), &executors)
                {
                    revoke_with_reason(conn, &runner, &id, &refusal.to_string(), now).await?;
                    return Ok(StagedRotation::Revoked(refusal));
                }
                if current != recorded {
                    conn.execute(
                        "UPDATE executor_enrollments SET remote_peer_address=?3
                         WHERE device_kind='remote_client' AND runner_device_id=?1
                           AND enrolled_endpoint_id=?2",
                        params![
                            runner.clone(),
                            id.clone(),
                            current.map(|address| address.to_string())
                        ],
                    )
                    .await?;
                }
                let lifetime = lifetime_seconds(permitted);
                if expires_at > now + lifetime / 2 {
                    return Ok(StagedRotation::NotDue);
                }
                conn.execute(
                    "UPDATE executor_enrollments
                     SET remote_pending_credential_hash=?3, remote_pending_expires_at=?4
                     WHERE device_kind='remote_client' AND runner_device_id=?1
                       AND enrolled_endpoint_id=?2 AND revoked_at IS NULL",
                    params![runner, id, next, now + lifetime],
                )
                .await?;
                Ok(StagedRotation::Replacement(String::new()))
            })
        })
        .await?;
    Ok(match staged {
        StagedRotation::Replacement(_) => StagedRotation::Replacement(replacement),
        StagedRotation::Revoked(refusal) => {
            db.remote_client_changed();
            StagedRotation::Revoked(refusal)
        }
        StagedRotation::NotDue => StagedRotation::NotDue,
    })
}

fn stored_peer(address: Option<String>) -> Option<IpAddr> {
    address.and_then(|address| address.parse().ok())
}

async fn revoke_with_reason(
    conn: &cairn_db::storage::TrackedConnection,
    runner: &str,
    enrollment_id: &str,
    reason: &str,
    now: i64,
) -> DbResult<bool> {
    Ok(conn
        .execute(
            "UPDATE executor_enrollments
             SET revoked_at=?3, updated_at=?3, remote_revocation_reason=?4
             WHERE device_kind='remote_client' AND runner_device_id=?1
               AND enrolled_endpoint_id=?2 AND revoked_at IS NULL",
            params![
                runner.to_owned(),
                enrollment_id.to_owned(),
                now,
                reason.to_owned()
            ],
        )
        .await?
        == 1)
}

pub async fn revoke_on_executor_hosts(
    db: &LocalDb,
    runner: &str,
    executors: &ExecutorHosts,
) -> DbResult<Vec<(String, HostRefusal)>> {
    let runner = runner.to_owned();
    let executors = executors.clone();
    let _access = db.end_remote_client_access().await;
    let revoked = db
        .write(move |conn| {
            let (runner, executors) = (runner.clone(), executors.clone());
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let mut rows = conn
                    .query(
                        "SELECT enrolled_endpoint_id, remote_host_key_fingerprints,
                                remote_host_identifiers, remote_peer_address
                         FROM executor_enrollments
                         WHERE device_kind='remote_client' AND runner_device_id=?1
                           AND revoked_at IS NULL",
                        params![runner.clone()],
                    )
                    .await?;
                let mut matched = Vec::new();
                while let Some(row) = rows.next().await? {
                    let host = HostFacts::from_stored(row.opt_text(1)?, row.opt_text(2)?);
                    let peer = stored_peer(row.opt_text(3)?);
                    if let Err(refusal) =
                        admit(&host, peer, &ExecutorIndicators::default(), &executors)
                    {
                        matched.push((row.text(0)?, refusal));
                    }
                }
                drop(rows);
                let mut revoked = Vec::new();
                for (id, refusal) in matched {
                    if revoke_with_reason(conn, &runner, &id, &refusal.to_string(), now).await? {
                        revoked.push((id, refusal));
                    }
                }
                Ok(revoked)
            })
        })
        .await?;
    if !revoked.is_empty() {
        db.remote_client_changed();
    }
    Ok(revoked)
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
    permitted_key_backing: String,
    asserted_key_backing: String,
    expires_at: i64,
    revoked_at: Option<i64>,
    revocation_reason: Option<String>,
}

pub async fn list(db: &LocalDb, runner: &str) -> DbResult<Vec<RemoteClientSummary>> {
    let runner = runner.to_owned();
    db.read(move |conn| {
        let runner = runner.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT enrolled_endpoint_id, remote_display_name, remote_public_key,
                            remote_asserted_key_backing, expires_at, revoked_at,
                            COALESCE(remote_permitted_key_backing, 'os_backed'),
                            remote_revocation_reason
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
                    permitted_key_backing: row.text(6)?,
                    asserted_key_backing: row.text(3)?,
                    expires_at: row.i64(4)?,
                    revoked_at: row.opt_i64(5)?,
                    revocation_reason: row.opt_text(7)?,
                });
            }
            Ok(devices)
        })
    })
    .await
}

pub async fn revoke(db: &LocalDb, runner: &str, enrollment_id: &str) -> Result<bool, String> {
    let _access = db.end_remote_client_access().await;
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

pub async fn unrevoked(db: &LocalDb, runner: &str) -> DbResult<Vec<(String, String)>> {
    let runner = runner.to_owned();
    db.read(move |conn| {
        let runner = runner.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT enrolled_endpoint_id, remote_display_name FROM executor_enrollments
                     WHERE device_kind='remote_client' AND runner_device_id=?1 AND revoked_at IS NULL
                     ORDER BY enrolled_endpoint_id",
                    params![runner],
                )
                .await?;
            let mut clients = Vec::new();
            while let Some(row) = rows.next().await? {
                clients.push((row.text(0)?, row.text(1)?));
            }
            Ok(clients)
        })
    })
    .await
}

pub async fn revoke_all(db: &LocalDb, runner: &str) -> Result<Vec<String>, String> {
    let runner = runner.to_owned();
    let now = chrono::Utc::now().timestamp();
    let _access = db.end_remote_client_access().await;
    let revoked = db
        .write(move |conn| {
            let runner = runner.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT enrolled_endpoint_id FROM executor_enrollments
                         WHERE device_kind='remote_client' AND runner_device_id=?1 AND revoked_at IS NULL
                         ORDER BY enrolled_endpoint_id",
                        params![runner.clone()],
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                drop(rows);
                conn.execute(
                    "UPDATE executor_enrollments SET revoked_at=?1, updated_at=?1
                     WHERE device_kind='remote_client' AND runner_device_id=?2 AND revoked_at IS NULL",
                    params![now, runner.clone()],
                )
                .await?;
                conn.execute(
                    "DELETE FROM executor_enrollment_grants
                     WHERE device_kind='remote_client' AND runner_device_id=?1 AND consumed_at IS NULL",
                    params![runner],
                )
                .await?;
                Ok(ids)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    db.remote_client_changed();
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

pub async fn is_enrolled(db: &LocalDb, runner: &str, enrollment_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt_i64(
            "SELECT 1 FROM executor_enrollments
             WHERE device_kind='remote_client' AND runner_device_id=?1 AND enrolled_endpoint_id=?2
               AND revoked_at IS NULL AND expires_at>?3",
            params![
                runner.to_owned(),
                enrollment_id.to_owned(),
                chrono::Utc::now().timestamp()
            ],
        )
        .await?
        .is_some())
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
