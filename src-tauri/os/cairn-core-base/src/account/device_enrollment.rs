use crate::storage::{DbResult, LocalDb, RowExt};
use base64::Engine;
use cairn_common::executor_protocol::{
    BoxSetupAttestation, EnrollmentRejectionReason, ExecutorEnrollmentIdentity, ExecutorIdentity,
};
use cairn_db::turso::params;
use cairn_uri::normalize_executor_name;
use rand::RngCore;
use sha2::{Digest, Sha256};

pub mod box_setup;
pub mod remote_client;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeviceKind {
    Executor,
    Companion,
    RemoteClient,
}

pub async fn token_may_open_handshake(db: &LocalDb, kind: DeviceKind, raw: &str) -> DbResult<bool> {
    let kind = kind.as_str();
    let digest = hash(raw);
    db.read(|conn| { let digest=digest.clone(); Box::pin(async move {
        let mut rows=conn.query("SELECT 1 FROM executor_enrollment_grants WHERE token_hash=?1 AND device_kind=?2 AND consumed_at IS NULL AND expires_at>?3 UNION ALL SELECT 1 FROM executor_enrollments WHERE device_kind=?2 AND (credential_hash=?1 OR previous_credential_hash=?1 OR superseded_credential_hash=?1) LIMIT 1", params![digest, kind, chrono::Utc::now().timestamp()]).await?;
        Ok(rows.next().await?.is_some())
    })}).await
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnrecognizedBearer {
    ConsumedGrant {
        consumed_at: i64,
        subject: BearerSubject,
    },
    ExpiredGrant {
        expires_at: i64,
        subject: BearerSubject,
    },
    InactiveCredential {
        revoked: bool,
        subject: BearerSubject,
    },
    Unknown,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BearerSubject {
    pub enrolled_endpoint_id: Option<String>,
    pub executor_name: Option<String>,
}

impl std::fmt::Display for BearerSubject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (&self.executor_name, &self.enrolled_endpoint_id) {
            (Some(name), Some(id)) => write!(f, "{name} ({id})"),
            (None, Some(id)) => write!(f, "{id}"),
            (Some(name), None) => write!(f, "{name}"),
            (None, None) => write!(f, "an unnamed machine"),
        }
    }
}

fn utc(timestamp: i64) -> String {
    chrono::DateTime::from_timestamp(timestamp, 0)
        .map(|at| at.to_rfc3339())
        .unwrap_or_else(|| timestamp.to_string())
}

impl std::fmt::Display for UnrecognizedBearer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConsumedGrant {
                consumed_at,
                subject,
            } => write!(
                f,
                "bearer is an enrollment grant for {subject} already spent at {}; that machine should present the credential the grant bought (restarting its daemon reloads it)",
                utc(*consumed_at)
            ),
            Self::ExpiredGrant {
                expires_at,
                subject,
            } => write!(
                f,
                "bearer is an enrollment grant for {subject} that expired unused at {}",
                utc(*expires_at)
            ),
            Self::InactiveCredential { revoked, subject } => write!(
                f,
                "bearer is a {} credential for {subject}",
                if *revoked {
                    "revoked"
                } else {
                    "expired or superseded"
                }
            ),
            Self::Unknown => {
                write!(f, "bearer matches no grant or credential this runner issued")
            }
        }
    }
}

pub async fn describe_unrecognized_bearer(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
) -> UnrecognizedBearer {
    let kind = kind.as_str();
    let digest = hash(raw);
    let now = chrono::Utc::now().timestamp();
    db.read(|conn| { let digest=digest.clone(); Box::pin(async move {
        let mut rows=conn.query("SELECT g.consumed_at,g.expires_at,g.expected_enrolled_endpoint_id,e.executor_name FROM executor_enrollment_grants g LEFT JOIN executor_enrollments e ON e.device_kind=g.device_kind AND e.enrolled_endpoint_id=g.expected_enrolled_endpoint_id WHERE g.token_hash=?1 AND g.device_kind=?2", params![digest.clone(), kind]).await?;
        if let Some(row)=rows.next().await? {
            let subject=BearerSubject{enrolled_endpoint_id:row.opt_text(2)?,executor_name:row.opt_text(3)?};
            let expires_at=row.i64(1)?;
            match row.opt_i64(0)? {
                Some(consumed_at) => return Ok(UnrecognizedBearer::ConsumedGrant{consumed_at,subject}),
                None if expires_at<=now => return Ok(UnrecognizedBearer::ExpiredGrant{expires_at,subject}),
                None => {}
            }
        }
        let mut rows=conn.query("SELECT enrolled_endpoint_id,executor_name,revoked_at FROM executor_enrollments WHERE device_kind=?2 AND (credential_hash=?1 OR previous_credential_hash=?1 OR superseded_credential_hash=?1) LIMIT 1", params![digest, kind]).await?;
        if let Some(row)=rows.next().await? {
            return Ok(UnrecognizedBearer::InactiveCredential{revoked:row.opt_i64(2)?.is_some(),subject:BearerSubject{enrolled_endpoint_id:Some(row.text(0)?),executor_name:row.opt_text(1)?}});
        }
        Ok(UnrecognizedBearer::Unknown)
    })}).await.unwrap_or(UnrecognizedBearer::Unknown)
}

pub async fn recover_binding_credential(
    db: &LocalDb,
    kind: DeviceKind,
    presented: &str,
    binding: &DeviceBinding,
    runner_device_id: &str,
) -> Result<Option<(String, RecoverySource)>, EnrollmentRejectionReason> {
    let kind = kind.as_str();
    let presented_hash = hash(presented);
    let replacement = token();
    let replacement_hash = hash(&replacement);
    let now = chrono::Utc::now().timestamp();
    let expires_at = now + CREDENTIAL_LIFETIME_SECONDS;
    let endpoint = binding.enrolled_endpoint_id.clone();
    let device = binding.device_id.clone();
    let runner = runner_device_id.to_string();
    let source = db.write(|conn| {
        let replacement_hash = replacement_hash.clone();
        let presented_hash = presented_hash.clone();
        let endpoint = endpoint.clone();
        let device = device.clone();
        let runner = runner.clone();
        Box::pin(async move {
            // WHY: SQLite SET expressions see the old row, so superseded captures the displaced predecessor.
            let changed = conn.execute("UPDATE executor_enrollments SET superseded_credential_hash=COALESCE(previous_credential_hash,superseded_credential_hash),superseded_at=CASE WHEN previous_credential_hash IS NOT NULL THEN ?3 ELSE superseded_at END,previous_credential_hash=credential_hash,previous_expires_at=expires_at,credential_hash=?1,expires_at=?2,updated_at=?3 WHERE credential_hash=?4 AND device_kind=?8 AND enrolled_endpoint_id=?5 AND device_id=?6 AND runner_device_id=?7 AND revoked_at IS NULL", params![replacement_hash.clone(),expires_at,now,presented_hash.clone(),endpoint.clone(),device.clone(),runner.clone(),kind]).await?;
            if changed == 1 {
                return Ok(Some(RecoverySource::Current));
            }
            let changed = conn.execute("UPDATE executor_enrollments SET credential_hash=?1,expires_at=?2,updated_at=?3 WHERE previous_credential_hash=?4 AND device_kind=?8 AND enrolled_endpoint_id=?5 AND device_id=?6 AND runner_device_id=?7 AND revoked_at IS NULL", params![replacement_hash,expires_at,now,presented_hash,endpoint,device,runner,kind]).await?;
            Ok((changed == 1).then_some(RecoverySource::Previous))
        })
    }).await.map_err(|_| EnrollmentRejectionReason::Unenrolled)?;
    Ok(source.map(|source| (replacement, source)))
}

impl DeviceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Executor => "executor",
            Self::Companion => "companion",
            Self::RemoteClient => "remote_client",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeviceBinding {
    pub enrolled_endpoint_id: String,
    pub device_id: String,
}

const CREDENTIAL_LIFETIME_SECONDS: i64 = 7 * 24 * 60 * 60;
const CREDENTIAL_ROTATE_BEFORE_SECONDS: i64 = CREDENTIAL_LIFETIME_SECONDS / 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoverySource {
    Current,
    Previous,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AcceptOutcome {
    Reattached,
    Enrolled(String),
    Recovered(String, RecoverySource),
}

fn hash(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}
fn token() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

pub async fn create_grant(
    db: &LocalDb,
    kind: DeviceKind,
    runner_device_id: &str,
    expected_enrolled_endpoint_id: Option<&str>,
    expected_device_id: Option<&str>,
    ttl_seconds: i64,
) -> Result<String, String> {
    create_grant_at(
        db,
        kind,
        runner_device_id,
        expected_enrolled_endpoint_id,
        expected_device_id,
        ttl_seconds,
        chrono::Utc::now().timestamp(),
    )
    .await
}

async fn create_grant_at(
    db: &LocalDb,
    kind: DeviceKind,
    runner_device_id: &str,
    expected_enrolled_endpoint_id: Option<&str>,
    expected_device_id: Option<&str>,
    ttl_seconds: i64,
    now: i64,
) -> Result<String, String> {
    let kind = kind.as_str();
    let raw = token();
    let token_hash = hash(&raw);
    let runner = runner_device_id.to_string();
    let endpoint = expected_enrolled_endpoint_id.map(str::to_owned);
    let device = expected_device_id.map(str::to_owned);
    db.write(|conn| { let token_hash=token_hash.clone(); let runner=runner.clone(); let endpoint=endpoint.clone(); let device=device.clone(); Box::pin(async move {
        conn.execute("INSERT INTO executor_enrollment_grants (token_hash,device_kind,runner_device_id,expected_enrolled_endpoint_id,expected_device_id,expires_at,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7)", params![token_hash,kind,runner,endpoint,device,now+ttl_seconds,now]).await?; Ok(())
    })}).await.map_err(|e| e.to_string())?;
    Ok(raw)
}

pub async fn token_is_known(db: &LocalDb, kind: DeviceKind, raw: &str) -> DbResult<bool> {
    token_is_known_at(db, kind, raw, chrono::Utc::now().timestamp()).await
}

async fn token_is_known_at(db: &LocalDb, kind: DeviceKind, raw: &str, now: i64) -> DbResult<bool> {
    let kind = kind.as_str();
    let digest = hash(raw);
    db.read(|conn| { let digest=digest.clone(); Box::pin(async move {
        let mut rows=conn.query("SELECT 1 FROM executor_enrollment_grants WHERE token_hash=?1 AND device_kind=?2 AND consumed_at IS NULL AND expires_at>?3 UNION ALL SELECT 1 FROM executor_enrollments WHERE device_kind=?2 AND revoked_at IS NULL AND ((credential_hash=?1 AND expires_at>?3) OR (previous_credential_hash=?1 AND previous_expires_at>?3)) LIMIT 1", params![digest, kind, now]).await?;
        Ok(rows.next().await?.is_some())
    })}).await
}

pub async fn executor_name_for_token(db: &LocalDb, kind: DeviceKind, raw: &str) -> Option<String> {
    let kind = kind.as_str();
    let digest = hash(raw);
    db.read(|conn| { let digest=digest.clone(); Box::pin(async move {
        let mut rows=conn.query("SELECT executor_name FROM executor_enrollments WHERE device_kind=?2 AND revoked_at IS NULL AND ((credential_hash=?1 AND expires_at>?3) OR (previous_credential_hash=?1 AND previous_expires_at>?3)) LIMIT 1", params![digest, kind, chrono::Utc::now().timestamp()]).await?;
        Ok(match rows.next().await? { Some(row) => row.opt_text(0)?, None => None })
    })}).await.ok().flatten()
}

pub async fn create_recovery_grant(
    db: &LocalDb,
    kind: DeviceKind,
    runner_device_id: &str,
    enrolled_endpoint_id: &str,
    device_id: &str,
    ttl_seconds: i64,
) -> Result<Option<String>, String> {
    let kind = kind.as_str();
    let raw = token();
    let token_hash = hash(&raw);
    let runner = runner_device_id.to_string();
    let endpoint = enrolled_endpoint_id.to_string();
    let device = device_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let created = db.write(|conn| {
        let token_hash = token_hash.clone();
        let runner = runner.clone();
        let endpoint = endpoint.clone();
        let device = device.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT 1 FROM executor_enrollments WHERE device_kind=?4 AND runner_device_id=?1 AND enrolled_endpoint_id=?2 AND device_id=?3 AND revoked_at IS NULL LIMIT 1",
                params![runner.clone(), endpoint.clone(), device.clone(), kind],
            ).await?;
            if rows.next().await?.is_none() {
                return Ok(false);
            }
            drop(rows);
            conn.execute(
                "INSERT INTO executor_enrollment_grants (token_hash,device_kind,runner_device_id,expected_enrolled_endpoint_id,expected_device_id,expires_at,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![token_hash, kind, runner, endpoint, device, now + ttl_seconds, now],
            ).await?;
            Ok(true)
        })
    }).await.map_err(|error| error.to_string())?;
    Ok(created.then_some(raw))
}

pub async fn accept(
    db: &LocalDb,
    kind: DeviceKind,
    bearer: &str,
    enrollment: &ExecutorEnrollmentIdentity,
    identity: &ExecutorIdentity,
    runner_device_id: &str,
) -> Result<AcceptOutcome, EnrollmentRejectionReason> {
    accept_with_recovery(
        db,
        kind,
        bearer,
        enrollment,
        identity,
        None,
        runner_device_id,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn accept_with_recovery(
    db: &LocalDb,
    kind: DeviceKind,
    bearer: &str,
    enrollment: &ExecutorEnrollmentIdentity,
    identity: &ExecutorIdentity,
    attested: Option<&BoxSetupAttestation>,
    runner_device_id: &str,
    allow_recovery: bool,
) -> Result<AcceptOutcome, EnrollmentRejectionReason> {
    match enrollment {
        ExecutorEnrollmentIdentity::Colocated { .. } => Ok(AcceptOutcome::Reattached),
        ExecutorEnrollmentIdentity::Grant {
            token,
            expected_runner_device_id,
        } => {
            if token != bearer || expected_runner_device_id != runner_device_id {
                return Err(EnrollmentRejectionReason::RunnerIdentityMismatch);
            }
            accept_grant_with_name(
                db,
                kind,
                token,
                &DeviceBinding {
                    enrolled_endpoint_id: identity.executor_id.clone(),
                    device_id: identity.device_id.clone(),
                },
                runner_device_id,
                Some(&identity.display_name),
                attested,
                chrono::Utc::now().timestamp(),
            )
            .await
            .map(AcceptOutcome::Enrolled)
        }
        ExecutorEnrollmentIdentity::Credential {
            credential,
            expected_runner_device_id,
        } => {
            if credential != bearer || expected_runner_device_id != runner_device_id {
                return Err(EnrollmentRejectionReason::RunnerIdentityMismatch);
            }
            let binding = DeviceBinding {
                enrolled_endpoint_id: identity.executor_id.clone(),
                device_id: identity.device_id.clone(),
            };
            let recovered =
                match validate_binding_credential(db, kind, credential, &binding, runner_device_id)
                    .await
                {
                    Ok(()) => None,
                    Err(EnrollmentRejectionReason::Expired) if allow_recovery => {
                        match recover_binding_credential(
                            db,
                            kind,
                            credential,
                            &binding,
                            runner_device_id,
                        )
                        .await?
                        {
                            Some(recovered) => Some(recovered),
                            None => {
                                return Err(
                                    match validate_binding_credential(
                                        db,
                                        kind,
                                        credential,
                                        &binding,
                                        runner_device_id,
                                    )
                                    .await
                                    {
                                        Err(reason) => reason,
                                        Ok(()) => EnrollmentRejectionReason::Unenrolled,
                                    },
                                );
                            }
                        }
                    }
                    Err(reason) => return Err(reason),
                };
            claim_executor_name(db, identity).await?;
            Ok(match recovered {
                Some((credential, source)) => AcceptOutcome::Recovered(credential, source),
                None => AcceptOutcome::Reattached,
            })
        }
    }
}

async fn claim_executor_name(
    db: &LocalDb,
    identity: &ExecutorIdentity,
) -> Result<(), EnrollmentRejectionReason> {
    let Some(name) = normalize_executor_name(&identity.display_name) else {
        return Err(EnrollmentRejectionReason::MalformedAdvertisement);
    };
    let endpoint = identity.executor_id.clone();
    let holder = db
        .write(|conn| {
            let name = name.clone();
            let endpoint = endpoint.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT enrolled_endpoint_id FROM executor_enrollments WHERE executor_name=?1 AND revoked_at IS NULL AND enrolled_endpoint_id<>?2",
                        params![name.clone(), endpoint.clone()],
                    )
                    .await?;
                if let Some(row) = rows.next().await? {
                    return Ok(Some(row.text(0)?));
                }
                drop(rows);
                conn.execute(
                    "UPDATE executor_enrollments SET executor_name=?1, updated_at=?3 WHERE enrolled_endpoint_id=?2 AND revoked_at IS NULL",
                    params![name, endpoint, chrono::Utc::now().timestamp()],
                )
                .await?;
                Ok(None)
            })
        })
        .await
        .map_err(|_| EnrollmentRejectionReason::Unenrolled)?;
    match holder {
        Some(holder) => Err(EnrollmentRejectionReason::NameConflict { name, holder }),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn accept_grant_with_name(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
    binding: &DeviceBinding,
    runner_device_id: &str,
    executor_display_name: Option<&str>,
    attested: Option<&BoxSetupAttestation>,
    now: i64,
) -> Result<String, EnrollmentRejectionReason> {
    let kind = kind.as_str();
    let digest = hash(raw);
    let grant_binding = db.read(|conn| { let digest=digest.clone(); Box::pin(async move {
        let mut rows=conn.query("SELECT runner_device_id,expected_enrolled_endpoint_id,expected_device_id,expires_at FROM executor_enrollment_grants WHERE token_hash=?1 AND device_kind=?2 AND consumed_at IS NULL", params![digest, kind]).await?;
        let Some(row)=rows.next().await? else { return Ok(None) };
        Ok(Some((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?, row.i64(3)?)))
    })}).await.map_err(|_| EnrollmentRejectionReason::Unenrolled)?;
    let Some((runner, endpoint, device, expires)) = grant_binding else {
        return Err(EnrollmentRejectionReason::Unenrolled);
    };
    if expires <= now {
        return Err(EnrollmentRejectionReason::Expired);
    }
    if runner != runner_device_id
        || endpoint
            .as_ref()
            .is_some_and(|v| v != &binding.enrolled_endpoint_id)
        || device.as_ref().is_some_and(|v| v != &binding.device_id)
    {
        return Err(EnrollmentRejectionReason::IdentityMismatch);
    }
    let name = match kind {
        "executor" => Some(
            normalize_executor_name(executor_display_name.unwrap_or_default())
                .ok_or(EnrollmentRejectionReason::MalformedAdvertisement)?,
        ),
        "companion" => None,
        _ => return Err(EnrollmentRejectionReason::Unenrolled),
    };
    let credential = token();
    let credential_hash = hash(&credential);
    let binding = binding.clone();
    let runner = runner_device_id.to_string();
    let credential_expires = now + CREDENTIAL_LIFETIME_SECONDS;
    let attested = attested.cloned();
    let outcome = db.write(|conn| { let digest=digest.clone(); let credential_hash=credential_hash.clone(); let binding=binding.clone(); let runner=runner.clone(); let name=name.clone(); let attested=attested.clone(); Box::pin(async move {
        if box_setup::refusal_conn(conn, &digest, kind, &binding.enrolled_endpoint_id, attested.as_ref()).await?.is_some() {
            return Ok(GrantOutcome::SetupRefused);
        }
        if let Some(name) = name.as_ref() {
            let mut rows = conn.query("SELECT enrolled_endpoint_id FROM executor_enrollments WHERE device_kind='executor' AND executor_name=?1 AND revoked_at IS NULL AND enrolled_endpoint_id<>?2", params![name.clone(), binding.enrolled_endpoint_id.clone()]).await?;
            if let Some(row) = rows.next().await? {
                return Ok(GrantOutcome::NameHeldBy(row.text(0)?));
            }
        }
        let changed = conn.execute("UPDATE executor_enrollment_grants SET consumed_at=?3 WHERE token_hash=?1 AND device_kind=?2 AND consumed_at IS NULL", params![digest,kind,now]).await?;
        if changed != 1 { return Ok(GrantOutcome::GrantLost); }
        conn.execute("INSERT INTO executor_enrollments (device_kind,enrolled_endpoint_id,device_id,runner_device_id,credential_hash,enrolled_at,expires_at,updated_at,executor_name) VALUES (?1,?2,?3,?4,?5,?6,?7,?6,?8) ON CONFLICT(device_kind,enrolled_endpoint_id) DO UPDATE SET device_id=excluded.device_id,runner_device_id=excluded.runner_device_id,credential_hash=excluded.credential_hash,enrolled_at=excluded.enrolled_at,expires_at=excluded.expires_at,revoked_at=NULL,updated_at=excluded.updated_at,executor_name=excluded.executor_name", params![kind,binding.enrolled_endpoint_id,binding.device_id,runner,credential_hash,now,credential_expires,name]).await?; Ok(GrantOutcome::Enrolled)
    })}).await.map_err(|_| EnrollmentRejectionReason::Unenrolled)?;
    match outcome {
        GrantOutcome::Enrolled => Ok(credential),
        GrantOutcome::GrantLost => Err(EnrollmentRejectionReason::Unenrolled),
        GrantOutcome::SetupRefused => Err(EnrollmentRejectionReason::IdentityMismatch),
        GrantOutcome::NameHeldBy(holder) => Err(EnrollmentRejectionReason::NameConflict {
            name: name.expect("name conflict only applies to executors"),
            holder,
        }),
    }
}

pub async fn accept_grant(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
    binding: &DeviceBinding,
    runner_device_id: &str,
) -> Result<String, EnrollmentRejectionReason> {
    accept_grant_at(
        db,
        kind,
        raw,
        binding,
        runner_device_id,
        chrono::Utc::now().timestamp(),
    )
    .await
}

async fn accept_grant_at(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
    binding: &DeviceBinding,
    runner_device_id: &str,
    now: i64,
) -> Result<String, EnrollmentRejectionReason> {
    accept_grant_with_name(db, kind, raw, binding, runner_device_id, None, None, now).await
}

enum GrantOutcome {
    Enrolled,
    GrantLost,
    SetupRefused,
    NameHeldBy(String),
}

pub(super) async fn is_revoked_current_credential(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
    identity: &ExecutorIdentity,
    runner: &str,
) -> DbResult<bool> {
    let kind = kind.as_str();
    let digest = hash(raw);
    let endpoint = identity.executor_id.clone();
    let device = identity.device_id.clone();
    let runner = runner.to_owned();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM executor_enrollments
             WHERE device_kind=?1 AND enrolled_endpoint_id=?2 AND device_id=?3
               AND runner_device_id=?4 AND credential_hash=?5 AND revoked_at IS NOT NULL",
                    params![kind, endpoint, device, runner, digest],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
}

pub async fn validate_binding_credential(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
    binding: &DeviceBinding,
    runner: &str,
) -> Result<(), EnrollmentRejectionReason> {
    validate_binding_credential_at(
        db,
        kind,
        raw,
        binding,
        runner,
        chrono::Utc::now().timestamp(),
    )
    .await
}

async fn validate_binding_credential_at(
    db: &LocalDb,
    kind: DeviceKind,
    raw: &str,
    binding: &DeviceBinding,
    runner: &str,
    now: i64,
) -> Result<(), EnrollmentRejectionReason> {
    let kind = kind.as_str();
    let digest = hash(raw);
    let endpoint = binding.enrolled_endpoint_id.clone();
    let device = binding.device_id.clone();
    let runner = runner.to_string();
    let state = db.read(|conn| Box::pin(async move {
        let mut rows=conn.query("SELECT revoked_at,credential_hash,previous_credential_hash,superseded_credential_hash,expires_at,previous_expires_at FROM executor_enrollments WHERE (credential_hash=?1 OR previous_credential_hash=?1 OR superseded_credential_hash=?1) AND device_kind=?5 AND enrolled_endpoint_id=?2 AND device_id=?3 AND runner_device_id=?4", params![digest.clone(),endpoint,device,runner,kind]).await?;
        let Some(row) = rows.next().await? else { return Ok(None) };
        let current_hash = row.text(1)?;
        let previous_hash = row.opt_text(2)?;
        let superseded_hash = row.opt_text(3)?;
        let expiry = if current_hash == digest {
            Some(row.i64(4)?)
        } else if previous_hash.as_deref() == Some(digest.as_str()) {
            row.opt_i64(5)?
        } else {
            None
        };
        Ok(Some((
            row.opt_i64(0)?,
            superseded_hash.as_deref() == Some(digest.as_str()),
            expiry,
        )))
    })).await.map_err(|_| EnrollmentRejectionReason::Unenrolled)?
        .ok_or(EnrollmentRejectionReason::IdentityMismatch)?;
    if state.0.is_some() {
        Err(EnrollmentRejectionReason::Revoked)
    } else if state.1 {
        Err(EnrollmentRejectionReason::Superseded)
    } else if state.2.is_some_and(|expires| expires <= now) {
        Err(EnrollmentRejectionReason::Expired)
    } else {
        Ok(())
    }
}

pub async fn rotate_binding_credential(
    db: &LocalDb,
    kind: DeviceKind,
    current: &str,
    binding: &DeviceBinding,
    runner_device_id: &str,
) -> Result<Option<(String, i64)>, EnrollmentRejectionReason> {
    let kind = kind.as_str();
    let current_hash = hash(current);
    let replacement = token();
    let replacement_hash = hash(&replacement);
    let now = chrono::Utc::now().timestamp();
    let expires_at = now + CREDENTIAL_LIFETIME_SECONDS;
    let rotate_by = now + CREDENTIAL_ROTATE_BEFORE_SECONDS;
    let endpoint = binding.enrolled_endpoint_id.clone();
    let device = binding.device_id.clone();
    let runner = runner_device_id.to_string();
    let changed = db.write(|conn| {
        let replacement_hash = replacement_hash.clone();
        let current_hash = current_hash.clone();
        let endpoint = endpoint.clone();
        let device = device.clone();
        let runner = runner.clone();
        Box::pin(async move {
            // WHY: SQLite SET expressions see the old row, so superseded captures the displaced predecessor.
            let changed = conn.execute("UPDATE executor_enrollments SET superseded_credential_hash=COALESCE(previous_credential_hash,superseded_credential_hash),superseded_at=CASE WHEN previous_credential_hash IS NOT NULL THEN ?3 ELSE superseded_at END,previous_credential_hash=credential_hash,previous_expires_at=expires_at,credential_hash=?1,expires_at=?2,updated_at=?3 WHERE credential_hash=?4 AND (previous_credential_hash IS NULL OR previous_expires_at<=?3) AND device_kind=?9 AND enrolled_endpoint_id=?5 AND device_id=?6 AND runner_device_id=?7 AND revoked_at IS NULL AND expires_at>?3 AND expires_at<=?8", params![replacement_hash.clone(),expires_at,now,current_hash.clone(),endpoint.clone(),device.clone(),runner.clone(),rotate_by,kind]).await?;
            if changed == 1 {
                return Ok(changed);
            }
            let recovered = conn.execute("UPDATE executor_enrollments SET credential_hash=?1,expires_at=?2,updated_at=?3 WHERE previous_credential_hash=?4 AND previous_expires_at>?3 AND device_kind=?8 AND enrolled_endpoint_id=?5 AND device_id=?6 AND runner_device_id=?7 AND revoked_at IS NULL", params![replacement_hash,expires_at,now,current_hash,endpoint,device,runner,kind]).await?;
            Ok(recovered)
        })
    }).await.map_err(|_| EnrollmentRejectionReason::Unenrolled)?;
    Ok((changed == 1).then_some((replacement, expires_at)))
}

pub async fn confirm_binding_credential(
    db: &LocalDb,
    kind: DeviceKind,
    credential: &str,
    binding: &DeviceBinding,
    runner_device_id: &str,
) -> Result<bool, String> {
    let kind = kind.as_str();
    let credential_hash = hash(credential);
    let endpoint = binding.enrolled_endpoint_id.clone();
    let device = binding.device_id.clone();
    let runner = runner_device_id.to_string();
    db.write(|conn| {
        let credential_hash = credential_hash.clone();
        let endpoint = endpoint.clone();
        let device = device.clone();
        let runner = runner.clone();
        Box::pin(async move {
            let changed = conn.execute("UPDATE executor_enrollments SET superseded_credential_hash=COALESCE(previous_credential_hash,superseded_credential_hash),superseded_at=CASE WHEN previous_credential_hash IS NOT NULL THEN unixepoch() ELSE superseded_at END,previous_credential_hash=NULL,previous_expires_at=NULL WHERE credential_hash=?1 AND device_kind=?5 AND enrolled_endpoint_id=?2 AND device_id=?3 AND runner_device_id=?4 AND revoked_at IS NULL", params![credential_hash,endpoint,device,runner,kind]).await?;
            Ok(changed == 1)
        })
    }).await.map_err(|error| error.to_string())
}

pub async fn rotate_credential(
    db: &LocalDb,
    kind: DeviceKind,
    current: &str,
    identity: &ExecutorIdentity,
    runner_device_id: &str,
) -> Result<Option<(String, i64)>, EnrollmentRejectionReason> {
    rotate_binding_credential(
        db,
        kind,
        current,
        &DeviceBinding {
            enrolled_endpoint_id: identity.executor_id.clone(),
            device_id: identity.device_id.clone(),
        },
        runner_device_id,
    )
    .await
}

pub async fn confirm_rotated_credential(
    db: &LocalDb,
    kind: DeviceKind,
    credential: &str,
    identity: &ExecutorIdentity,
    runner_device_id: &str,
) -> Result<bool, String> {
    confirm_binding_credential(
        db,
        kind,
        credential,
        &DeviceBinding {
            enrolled_endpoint_id: identity.executor_id.clone(),
            device_id: identity.device_id.clone(),
        },
        runner_device_id,
    )
    .await
}

pub async fn rename(
    db: &LocalDb,
    enrolled_endpoint_id: &str,
    new_name: &str,
) -> Result<(), String> {
    let name = normalize_executor_name(new_name)
        .ok_or_else(|| format!("{new_name:?} is not a usable executor name"))?;
    let endpoint = enrolled_endpoint_id.to_string();
    let holder = db
        .write(|conn| {
            let name = name.clone();
            let endpoint = endpoint.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT enrolled_endpoint_id FROM executor_enrollments WHERE executor_name=?1 AND revoked_at IS NULL AND enrolled_endpoint_id<>?2",
                        params![name.clone(), endpoint.clone()],
                    )
                    .await?;
                if let Some(row) = rows.next().await? {
                    return Ok(Some(row.text(0)?));
                }
                drop(rows);
                conn.execute(
                    "UPDATE executor_enrollments SET executor_name=?1, updated_at=?3 WHERE enrolled_endpoint_id=?2 AND revoked_at IS NULL",
                    params![name, endpoint, chrono::Utc::now().timestamp()],
                )
                .await?;
                Ok(None)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match holder {
        Some(holder) => Err(format!(
            "the public name {name} already addresses enrolled executor {holder}"
        )),
        None => Ok(()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevocationOutcome {
    Revoked,
    AlreadyRevoked,
    Missing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveEnrollment {
    pub device_id: String,
    pub enrolled_at: i64,
}

pub async fn live_executor_enrollment(
    db: &LocalDb,
    executor_id: &str,
    runner_device_id: &str,
) -> Result<Option<LiveEnrollment>, String> {
    db.query_opt(
        "SELECT device_id, enrolled_at FROM executor_enrollments
         WHERE device_kind='executor' AND enrolled_endpoint_id=?1
           AND runner_device_id=?2 AND revoked_at IS NULL",
        (executor_id.to_string(), runner_device_id.to_string()),
        |row| {
            Ok(LiveEnrollment {
                device_id: row.text(0)?,
                enrolled_at: row.i64(1)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn revoke(
    db: &LocalDb,
    kind: DeviceKind,
    enrolled_endpoint_id: &str,
    device_id: &str,
    runner_device_id: &str,
) -> Result<bool, String> {
    revoke_with_outcome(db, kind, enrolled_endpoint_id, device_id, runner_device_id)
        .await
        .map(|outcome| outcome == RevocationOutcome::Revoked)
}

pub async fn revoke_with_outcome(
    db: &LocalDb,
    kind: DeviceKind,
    enrolled_endpoint_id: &str,
    device_id: &str,
    runner_device_id: &str,
) -> Result<RevocationOutcome, String> {
    let kind = kind.as_str();
    let now = chrono::Utc::now().timestamp();
    let endpoint = enrolled_endpoint_id.to_string();
    let device = device_id.to_string();
    let runner = runner_device_id.to_string();
    db.write(|conn| {
        let endpoint = endpoint.clone();
        let device = device.clone();
        let runner = runner.clone();
        Box::pin(async move {
            let changed = conn.execute("UPDATE executor_enrollments SET revoked_at=?1,updated_at=?1 WHERE device_kind=?5 AND enrolled_endpoint_id=?2 AND device_id=?3 AND runner_device_id=?4 AND revoked_at IS NULL", params![now,endpoint.clone(),device.clone(),runner.clone(),kind]).await?;
            conn.execute(
                "DELETE FROM executor_enrollment_grants WHERE device_kind=?4 AND runner_device_id=?1 AND expected_enrolled_endpoint_id=?2 AND (expected_device_id=?3 OR setup_id IS NOT NULL) AND consumed_at IS NULL",
                params![runner.clone(), endpoint.clone(), device.clone(), kind],
            ).await?;
            if changed == 1 {
                return Ok(RevocationOutcome::Revoked);
            }
            let mut rows = conn.query(
                "SELECT 1 FROM executor_enrollments
                 WHERE device_kind=?1 AND enrolled_endpoint_id=?2 AND device_id=?3
                   AND runner_device_id=?4 AND revoked_at IS NOT NULL",
                params![kind, endpoint, device, runner],
            ).await?;
            if rows.next().await?.is_some() {
                Ok(RevocationOutcome::AlreadyRevoked)
            } else {
                Ok(RevocationOutcome::Missing)
            }
        })
    }).await.map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::executor_host::{ExecutorHostEvidence, ExecutorHosts, HostRefusal};
    use cairn_common::identity::KeyBacking;
    use cairn_common::remote_gui::{ExecutorIndicators, HostReport, Refusal};

    async fn db() -> LocalDb {
        let dir = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(dir.join("private.db"))
            .await
            .unwrap();
        db
    }

    #[tokio::test]
    async fn remote_client_grants_and_credentials_stay_in_their_kind_and_generation() {
        let db = db().await;
        let runner = "runner";
        let grant = "gui-grant";
        let key = b"test public key";
        let fingerprint = format!("{:x}", Sha256::digest(key));
        let now = chrono::Utc::now().timestamp();
        db.execute(
            "INSERT INTO executor_enrollment_grants
             (token_hash, device_kind, runner_device_id, expires_at, created_at, enrolling_principal, remote_display_name)
             VALUES (?1,'remote_client',?2,?3,?3,'owner','expired')",
            params![hash("expired"), runner, now - 1],
        ).await.unwrap();
        for invalid in ["missing", "expired"] {
            assert!(redeem(&db, runner, invalid, key).await.is_none());
        }
        assert!(remote_client::demand_until(&db, runner)
            .await
            .unwrap()
            .is_none());
        db.execute(
            "INSERT INTO executor_enrollment_grants
             (token_hash, device_kind, runner_device_id, expires_at, created_at,
              enrolling_principal, remote_display_name, remote_key_fingerprint,
              remote_host_identifiers)
             VALUES (?1, 'remote_client', ?2, ?3, ?4, 'human', 'tablet', ?5, json_array('tablet'))",
            params![hash(grant), runner, now + 30, now, fingerprint],
        )
        .await
        .unwrap();
        assert!(remote_client::current(&db, runner, grant)
            .await
            .unwrap()
            .is_none());
        assert!(!token_may_open_handshake(&db, DeviceKind::Executor, grant)
            .await
            .unwrap());
        assert!(redeem(&db, runner, grant, b"wrong").await.is_none());
        let executor_credential = token();
        db.execute(
            "INSERT INTO executor_enrollments
             (device_kind,enrolled_endpoint_id,device_id,runner_device_id,credential_hash,enrolled_at,updated_at,expires_at)
             VALUES ('executor','exec','exec',?1,?2,?3,?3,?4)",
            params![runner, hash(&executor_credential), now, now + 30],
        )
        .await
        .unwrap();
        assert!(
            token_may_open_handshake(&db, DeviceKind::Executor, &executor_credential)
                .await
                .unwrap()
        );
        assert!(remote_client::current(&db, runner, &executor_credential)
            .await
            .unwrap()
            .is_none());
        assert!(redeem(&db, runner, &executor_credential, key)
            .await
            .is_none());
        let (id, credential) = redeem(&db, runner, grant, key).await.unwrap();
        assert!(redeem(&db, runner, grant, key).await.is_none());
        assert!(
            !token_may_open_handshake(&db, DeviceKind::Executor, &credential)
                .await
                .unwrap()
        );
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?2
             WHERE device_kind='remote_client' AND enrolled_endpoint_id=?1",
            params![id.clone(), now + 30],
        )
        .await
        .unwrap();
        let remote_client::StagedRotation::Replacement(replacement) =
            remote_client::stage_rotation(
                &db,
                runner,
                &credential,
                None,
                &ExecutorHosts::default(),
            )
            .await
            .unwrap()
        else {
            panic!("a credential inside its rotation window stages a replacement");
        };
        assert!(remote_client::current(&db, runner, &replacement)
            .await
            .unwrap()
            .is_none());
        let (first, second) = tokio::join!(
            remote_client::confirm_rotation(&db, runner, &credential, &replacement),
            remote_client::confirm_rotation(&db, runner, &credential, &replacement),
        );
        assert_ne!(first.unwrap(), second.unwrap());
        assert!(remote_client::current(&db, runner, &credential)
            .await
            .unwrap()
            .is_none());
        let active = remote_client::current(&db, runner, &replacement)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(active.generation, 2);
        assert_eq!(active.public_key, key);
        let cutoff = remote_client::wait_until_cutoff(&db, runner, &active);
        tokio::pin!(cutoff);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut cutoff)
                .await
                .is_err()
        );
        assert!(remote_client::revoke(&db, runner, &id).await.unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut cutoff)
            .await
            .expect("revocation wakes a waiting GUI link");
        assert!(remote_client::current(&db, runner, &replacement)
            .await
            .unwrap()
            .is_none());
        assert!(remote_client::demand_until(&db, runner)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn revoking_every_remote_client_cuts_each_credential_and_drops_unspent_grants() {
        let db = db().await;
        let runner = "runner";
        let now = chrono::Utc::now().timestamp();
        for (grant, name) in [
            ("listed", "laptop"),
            ("extra", "tablet"),
            ("pending", "phone"),
        ] {
            db.execute(
                "INSERT INTO executor_enrollment_grants
                 (token_hash, device_kind, runner_device_id, expires_at, created_at,
                  enrolling_principal, remote_display_name, remote_host_identifiers)
                 VALUES (?1, 'remote_client', ?2, ?3, ?4, 'owner', ?5, json_array('tablet'))",
                params![hash(grant), runner, now + 60, now, name],
            )
            .await
            .unwrap();
        }
        let (listed, listed_credential) = redeem(&db, runner, "listed", b"key one").await.unwrap();
        let (extra, extra_credential) = redeem(&db, runner, "extra", b"key two").await.unwrap();
        let mut unrevoked: Vec<_> = remote_client::unrevoked(&db, runner)
            .await
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        unrevoked.sort();
        let mut expected = vec![listed.clone(), extra.clone()];
        expected.sort();
        assert_eq!(unrevoked, expected);

        let mut revoked = remote_client::revoke_all(&db, runner).await.unwrap();
        revoked.sort();
        assert_eq!(revoked, expected);
        for credential in [&listed_credential, &extra_credential] {
            assert!(remote_client::current(&db, runner, credential)
                .await
                .unwrap()
                .is_none());
        }
        assert!(!grant_is_unspent(&db, "pending").await);
        assert!(remote_client::unrevoked(&db, runner)
            .await
            .unwrap()
            .is_empty());
        assert!(remote_client::revoke_all(&db, runner)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_devices_access_ends_only_after_a_login_that_is_being_stored() {
        let db = db().await;
        let runner = "runner";
        for act in ["revoke", "release", "revoke all"] {
            let now = chrono::Utc::now().timestamp();
            db.execute(
                "INSERT INTO executor_enrollment_grants
                 (token_hash, device_kind, runner_device_id, expires_at, created_at,
                  enrolling_principal, remote_display_name, remote_host_identifiers)
                 VALUES (?1, 'remote_client', ?2, ?3, ?4, 'owner', 'mac', json_array('mac'))",
                params![hash(act), runner, now + 60, now],
            )
            .await
            .unwrap();
            let (id, _) = redeem(&db, runner, act, act.as_bytes()).await.unwrap();
            let storing = db.hold_remote_client_access().await;
            let ending = async {
                match act {
                    "revoke" => remote_client::revoke(&db, runner, &id).await.unwrap(),
                    "release" => remote_client::release(&db, runner, &id).await.unwrap(),
                    _ => remote_client::revoke_all(&db, runner).await.unwrap() == [id.clone()],
                }
            };
            tokio::pin!(ending);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut ending)
                    .await
                    .is_err(),
                "{act}"
            );
            assert!(remote_client::is_enrolled(&db, runner, &id).await.unwrap());
            drop(storing);
            assert!(ending.await, "{act}");
            assert!(!remote_client::is_enrolled(&db, runner, &id).await.unwrap());
        }
    }

    async fn redeem(
        db: &LocalDb,
        runner: &str,
        grant: &str,
        key: &[u8],
    ) -> Option<(String, String)> {
        redeem_as(
            db,
            runner,
            grant,
            key,
            KeyBacking::OsBacked,
            &ExecutorHosts::default(),
        )
        .await
        .ok()
    }

    async fn redeem_as(
        db: &LocalDb,
        runner: &str,
        grant: &str,
        key: &[u8],
        asserted: KeyBacking,
        executors: &ExecutorHosts,
    ) -> Result<(String, String), remote_client::Redemption> {
        let approved: Vec<Option<String>> = db
            .query_all(
                "SELECT remote_host_identifiers FROM executor_enrollment_grants WHERE token_hash=?1",
                (hash(grant),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        let machine = approved
            .into_iter()
            .flatten()
            .find_map(|json| serde_json::from_str::<Vec<String>>(&json).unwrap().pop())
            .unwrap_or_else(|| "unapproved".into());
        redeem_on(db, runner, grant, key, asserted, &machine, None, executors).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn redeem_on(
        db: &LocalDb,
        runner: &str,
        grant: &str,
        key: &[u8],
        asserted: KeyBacking,
        machine: &str,
        peer: Option<&str>,
        executors: &ExecutorHosts,
    ) -> Result<(String, String), remote_client::Redemption> {
        let host = HostReport {
            machine_id: machine.into(),
            ..Default::default()
        };
        let device = remote_client::EnrollingDevice {
            public_key: key,
            asserted,
            host: &host,
            peer: peer.map(|address| address.parse().unwrap()),
        };
        match remote_client::redeem_verified_grant(
            db,
            runner,
            grant,
            device,
            executors,
            Some("this-machine"),
        )
        .await
        .unwrap()
        {
            remote_client::Redemption::Enrolled {
                enrollment_id,
                credential,
            } => Ok((enrollment_id, credential)),
            refused => Err(refused),
        }
    }

    async fn remote_grant(db: &LocalDb, raw: &str, backing: &str, host: &str) {
        let now = chrono::Utc::now().timestamp();
        db.execute(
            "INSERT INTO executor_enrollment_grants
             (token_hash, device_kind, runner_device_id, expires_at, created_at, enrolling_principal,
              remote_display_name, remote_permitted_key_backing, remote_host_key_fingerprints,
              remote_host_identifiers)
             VALUES (?1, 'remote_client', 'runner', ?2, ?3, 'owner', 'box', ?4, ?5, ?6)",
            params![
                hash(raw),
                now + 60,
                now,
                backing,
                serde_json::json!(["SHA256:hostkey"]).to_string(),
                serde_json::json!([host]).to_string()
            ],
        )
        .await
        .unwrap();
    }

    async fn grant_is_unspent(db: &LocalDb, raw: &str) -> bool {
        db.query_all(
            "SELECT 1 FROM executor_enrollment_grants WHERE token_hash=?1 AND consumed_at IS NULL",
            (hash(raw),),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .len()
            == 1
    }

    fn executor_hosts(host: &str) -> ExecutorHosts {
        let mut hosts = ExecutorHosts::default();
        hosts.host("executor lab").add_identifier(host);
        hosts
    }

    fn named(host: &str) -> HostRefusal {
        HostRefusal::ExecutorHost(ExecutorHostEvidence::Name {
            name: host.into(),
            executor: "executor lab".into(),
        })
    }

    async fn forget_host_facts(db: &LocalDb, table: &str) {
        db.execute(
            format!(
                "UPDATE {table} SET remote_host_key_fingerprints=NULL, remote_host_identifiers=NULL
                 WHERE device_kind='remote_client'"
            ),
            (),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_file_key_redeems_at_or_above_its_grant_and_never_on_an_executor_host() {
        let db = db().await;
        let key = b"device key";
        let now = chrono::Utc::now().timestamp();
        remote_grant(&db, "os-grant", "os_backed", "tablet").await;
        assert_eq!(
            redeem_as(
                &db,
                "runner",
                "os-grant",
                key,
                KeyBacking::PrivateFile,
                &ExecutorHosts::default()
            )
            .await,
            Err(remote_client::Redemption::BackingBelowPermitted)
        );
        assert!(grant_is_unspent(&db, "os-grant").await);

        remote_grant(&db, "file-grant", "private_file", "dev@gpu-box").await;
        assert_eq!(
            redeem_as(
                &db,
                "runner",
                "file-grant",
                key,
                KeyBacking::PrivateFile,
                &executor_hosts("gpu-box")
            )
            .await,
            Err(remote_client::Redemption::Host(named("gpu-box")))
        );
        assert!(
            grant_is_unspent(&db, "file-grant").await,
            "a refused redeem consumes nothing"
        );

        let (_, credential) = redeem_as(
            &db,
            "runner",
            "file-grant",
            key,
            KeyBacking::PrivateFile,
            &executor_hosts("laptop"),
        )
        .await
        .unwrap();
        let client = remote_client::current(&db, "runner", &credential)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(client.permitted_key_backing, KeyBacking::PrivateFile);
        assert_eq!(client.asserted_key_backing, KeyBacking::PrivateFile);
        assert!(client.expires_at <= now + 3 * 24 * 60 * 60 + 5);

        remote_grant(&db, "os-key-on-file-grant", "private_file", "laptop").await;
        let (_, credential) = redeem_as(
            &db,
            "runner",
            "os-key-on-file-grant",
            key,
            KeyBacking::OsBacked,
            &ExecutorHosts::default(),
        )
        .await
        .unwrap();
        let client = remote_client::current(&db, "runner", &credential)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(client.permitted_key_backing, KeyBacking::PrivateFile);
        assert_eq!(client.asserted_key_backing, KeyBacking::OsBacked);
    }

    #[tokio::test]
    async fn file_backed_clients_keep_their_backing_on_rotation_and_lose_it_to_an_executor() {
        let db = db().await;
        let key = b"device key";
        remote_grant(&db, "grant", "private_file", "gpu-box").await;
        let (id, credential) = redeem_as(
            &db,
            "runner",
            "grant",
            key,
            KeyBacking::OsBacked,
            &ExecutorHosts::default(),
        )
        .await
        .unwrap();
        let now = chrono::Utc::now().timestamp();
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?2 WHERE enrolled_endpoint_id=?1",
            params![id.clone(), now + 60],
        )
        .await
        .unwrap();
        let remote_client::StagedRotation::Replacement(replacement) =
            remote_client::stage_rotation(
                &db,
                "runner",
                &credential,
                None,
                &ExecutorHosts::default(),
            )
            .await
            .unwrap()
        else {
            panic!("a credential inside its rotation window stages a replacement");
        };
        assert!(
            remote_client::confirm_rotation(&db, "runner", &credential, &replacement)
                .await
                .unwrap()
        );
        let rotated = remote_client::current(&db, "runner", &replacement)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rotated.permitted_key_backing, KeyBacking::PrivateFile);
        assert_eq!(rotated.asserted_key_backing, KeyBacking::OsBacked);
        assert!(rotated.expires_at <= now + 3 * 24 * 60 * 60 + 5);

        assert!(remote_client::revoke_on_executor_hosts(
            &db,
            "runner",
            &executor_hosts("elsewhere")
        )
        .await
        .unwrap()
        .is_empty());
        let cutoff = remote_client::wait_until_cutoff(&db, "runner", &rotated);
        tokio::pin!(cutoff);
        let revoked =
            remote_client::revoke_on_executor_hosts(&db, "runner", &executor_hosts("ops@GPU-Box"))
                .await
                .unwrap();
        assert_eq!(revoked.len(), 1);
        assert_eq!(revoked[0].0, id);
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut cutoff)
            .await
            .expect("an executor on the client's host cuts its live link");
        assert!(remote_client::current(&db, "runner", &replacement)
            .await
            .unwrap()
            .is_none());
        let reasons = db
            .query_all(
                "SELECT remote_revocation_reason FROM executor_enrollments WHERE enrolled_endpoint_id=?1",
                (id.clone(),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert!(reasons[0]
            .as_deref()
            .is_some_and(|reason| reason.contains("gpu-box")));
    }

    async fn reserve(db: &LocalDb, raw: &str, machine: &str) {
        remote_grant(db, raw, "os_backed", "laptop").await;
        db.execute(
            "UPDATE executor_enrollment_grants SET remote_reserved_by_machine=?2 WHERE token_hash=?1",
            params![hash(raw), machine],
        )
        .await
        .unwrap();
    }

    async fn redeem_from_laptop(
        db: &LocalDb,
        grant: &str,
        here: Option<&str>,
        executor: ExecutorIndicators,
    ) -> remote_client::Redemption {
        let host = HostReport {
            machine_id: "laptop".into(),
            executor,
            ..Default::default()
        };
        let device = remote_client::EnrollingDevice {
            public_key: b"key",
            asserted: KeyBacking::OsBacked,
            host: &host,
            peer: None,
        };
        remote_client::redeem_verified_grant(
            db,
            "runner",
            grant,
            device,
            &ExecutorHosts::default(),
            here,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_cutover_reservation_is_never_spent_on_the_machine_that_minted_it() {
        let db = db().await;
        reserve(&db, "reservation", "LAPTOP-UUID").await;
        for here in [Some("laptop-uuid"), None] {
            assert_eq!(
                redeem_from_laptop(&db, "reservation", here, Default::default()).await,
                remote_client::Redemption::Reserved,
                "no host fact matches, so only the minting machine can refuse this"
            );
            assert!(grant_is_unspent(&db, "reservation").await);
        }
        assert!(matches!(
            redeem_from_laptop(&db, "reservation", Some("box-uuid"), Default::default()).await,
            remote_client::Redemption::Enrolled { .. }
        ));
    }

    #[tokio::test]
    async fn a_leftover_state_directory_is_excused_but_never_a_working_executor() {
        let db = db().await;
        reserve(&db, "reservation", "old-host").await;
        remote_grant(&db, "ordinary", "os_backed", "laptop").await;
        let leftover = ExecutorIndicators {
            state_dir: Some("/Users/me/.cairn-exec".into()),
            ..Default::default()
        };
        for grant in ["reservation", "ordinary"] {
            for working in [
                ExecutorIndicators {
                    running: true,
                    ..leftover.clone()
                },
                ExecutorIndicators {
                    installed: Some("/usr/local/bin/cairn-exec".into()),
                    ..leftover.clone()
                },
            ] {
                assert!(matches!(
                    redeem_from_laptop(&db, grant, Some("box"), working).await,
                    remote_client::Redemption::Host(HostRefusal::ExecutorHost(_))
                ));
                assert!(grant_is_unspent(&db, grant).await);
            }
            assert!(matches!(
                redeem_from_laptop(&db, grant, Some("box"), leftover.clone()).await,
                remote_client::Redemption::Enrolled { .. }
            ));
        }
    }

    #[tokio::test]
    async fn an_abandoned_move_retires_only_its_unspent_reservation() {
        let db = db().await;
        reserve(&db, "reservation", "laptop").await;
        remote_grant(&db, "ordinary", "os_backed", "tablet").await;
        assert_eq!(
            remote_client::retire_reservations(&db, "runner")
                .await
                .unwrap(),
            1
        );
        assert!(!grant_is_unspent(&db, "reservation").await);
        assert!(grant_is_unspent(&db, "ordinary").await);
    }

    async fn revocation_reason(db: &LocalDb, id: &str) -> Option<String> {
        db.query_all(
            "SELECT remote_revocation_reason FROM executor_enrollments WHERE enrolled_endpoint_id=?1",
            (id.to_owned(),),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .remove(0)
    }

    #[tokio::test]
    async fn an_os_backed_client_with_host_facts_is_held_off_every_executor_host() {
        let db = db().await;
        remote_grant(&db, "os-grant", "os_backed", "gpu-box").await;
        assert_eq!(
            redeem_as(
                &db,
                "runner",
                "os-grant",
                b"key one",
                KeyBacking::OsBacked,
                &executor_hosts("gpu-box")
            )
            .await,
            Err(remote_client::Redemption::Host(named("gpu-box")))
        );
        assert!(grant_is_unspent(&db, "os-grant").await);

        let (rotating, credential) = redeem_as(
            &db,
            "runner",
            "os-grant",
            b"key one",
            KeyBacking::OsBacked,
            &executor_hosts("laptop"),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?2 WHERE enrolled_endpoint_id=?1",
            params![rotating.clone(), chrono::Utc::now().timestamp() + 60],
        )
        .await
        .unwrap();
        assert_eq!(
            remote_client::stage_rotation(
                &db,
                "runner",
                &credential,
                None,
                &executor_hosts("gpu-box")
            )
            .await
            .unwrap(),
            remote_client::StagedRotation::Revoked(named("gpu-box"))
        );
        assert!(remote_client::current(&db, "runner", &credential)
            .await
            .unwrap()
            .is_none());

        remote_grant(&db, "tablet-grant", "os_backed", "tablet").await;
        let (tablet, credential) = redeem_as(
            &db,
            "runner",
            "tablet-grant",
            b"key two",
            KeyBacking::OsBacked,
            &ExecutorHosts::default(),
        )
        .await
        .unwrap();
        let client = remote_client::current(&db, "runner", &credential)
            .await
            .unwrap()
            .unwrap();
        let cutoff = remote_client::wait_until_cutoff(&db, "runner", &client);
        tokio::pin!(cutoff);
        let revoked =
            remote_client::revoke_on_executor_hosts(&db, "runner", &executor_hosts("tablet"))
                .await
                .unwrap();
        assert_eq!(revoked, vec![(tablet.clone(), named("tablet"))]);
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut cutoff)
            .await
            .expect("an executor attaching on the client's host cuts its live link");
        let reason = revocation_reason(&db, &tablet).await.unwrap();
        assert!(
            reason.contains("executor host") && reason.contains("executor lab"),
            "{reason}"
        );
    }

    #[tokio::test]
    async fn a_client_without_host_facts_is_refused_everywhere_and_told_why() {
        let db = db().await;
        let nobody = ExecutorHosts::default();
        remote_grant(&db, "factless", "os_backed", "tablet").await;
        forget_host_facts(&db, "executor_enrollment_grants").await;
        assert_eq!(
            redeem_as(
                &db,
                "runner",
                "factless",
                b"key",
                KeyBacking::OsBacked,
                &nobody
            )
            .await,
            Err(remote_client::Redemption::Host(HostRefusal::MissingFacts))
        );
        assert!(grant_is_unspent(&db, "factless").await);

        let mut credentials = Vec::new();
        for grant in ["rotating", "attached"] {
            remote_grant(&db, grant, "os_backed", grant).await;
            credentials.push(
                redeem_as(
                    &db,
                    "runner",
                    grant,
                    grant.as_bytes(),
                    KeyBacking::OsBacked,
                    &nobody,
                )
                .await
                .unwrap(),
            );
        }
        forget_host_facts(&db, "executor_enrollments").await;
        db.execute("DELETE FROM executor_enrollment_grants", ())
            .await
            .unwrap();
        assert_eq!(
            remote_client::stage_rotation(&db, "runner", &credentials[0].1, None, &nobody)
                .await
                .unwrap(),
            remote_client::StagedRotation::Revoked(HostRefusal::MissingFacts)
        );
        assert_eq!(
            remote_client::revoke_on_executor_hosts(&db, "runner", &executor_hosts("gpu-box"))
                .await
                .unwrap(),
            vec![(credentials[1].0.clone(), HostRefusal::MissingFacts)]
        );
        for (_, credential) in &credentials {
            assert!(remote_client::current(&db, "runner", credential)
                .await
                .unwrap()
                .is_none());
            let (_, refusal) = remote_client::lapsed(&db, "runner", credential)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(refusal, Refusal::MissingHostFacts);
        }
        assert!(
            remote_client::demand_until(&db, "runner")
                .await
                .unwrap()
                .is_some(),
            "the listener stays open to say why the last device was refused"
        );
    }

    #[tokio::test]
    async fn facts_first_seen_at_redemption_are_kept_for_later_checks() {
        let db = db().await;
        let host = HostReport {
            machine_id: "tablet".into(),
            addresses: vec!["100.64.0.7".parse().unwrap()],
            host_key_fingerprints: vec!["SHA256:rotated".into()],
            ..Default::default()
        };
        let mut credentials = Vec::new();
        for grant in ["rotating", "attached"] {
            remote_grant(&db, grant, "os_backed", "tablet").await;
            let device = remote_client::EnrollingDevice {
                public_key: grant.as_bytes(),
                asserted: KeyBacking::OsBacked,
                host: &host,
                peer: None,
            };
            let remote_client::Redemption::Enrolled { credential, .. } =
                remote_client::redeem_verified_grant(
                    &db,
                    "runner",
                    grant,
                    device,
                    &ExecutorHosts::default(),
                    None,
                )
                .await
                .unwrap()
            else {
                panic!("an ordinary host enrolls");
            };
            credentials.push(credential);
        }
        assert!(matches!(
            remote_client::stage_rotation(
                &db,
                "runner",
                &credentials[0],
                None,
                &executor_hosts("100.64.0.7")
            )
            .await
            .unwrap(),
            remote_client::StagedRotation::Revoked(HostRefusal::ExecutorHost(_))
        ));
        let mut executors = ExecutorHosts::default();
        executors
            .host("executor lab")
            .add_host_key("SHA256:rotated");
        assert_eq!(
            remote_client::revoke_on_executor_hosts(&db, "runner", &executors)
                .await
                .unwrap()
                .len(),
            1
        );
        let approved = db
            .query_all(
                "SELECT remote_host_identifiers FROM executor_enrollment_grants",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(approved, [r#"["tablet"]"#, r#"["tablet"]"#]);
    }

    #[tokio::test]
    async fn a_code_redeems_only_on_the_machine_it_was_approved_for() {
        let db = db().await;
        let nobody = ExecutorHosts::default();
        remote_grant(&db, "grant", "os_backed", "tablet").await;
        assert_eq!(
            redeem_on(
                &db,
                "runner",
                "grant",
                b"key",
                KeyBacking::OsBacked,
                "laptop",
                None,
                &nobody
            )
            .await,
            Err(remote_client::Redemption::WrongMachine)
        );
        assert!(grant_is_unspent(&db, "grant").await);
        redeem_as(
            &db,
            "runner",
            "grant",
            b"key",
            KeyBacking::OsBacked,
            &nobody,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn the_observed_address_alone_refuses_or_revokes_only_when_it_is_a_tailscale_one() {
        let db = db().await;
        let nobody = ExecutorHosts::default();
        let (tailnet, home) = ("100.64.0.7", "192.168.1.20");
        let redeem = |grant: &'static str, peer: &'static str, executors: ExecutorHosts| {
            let db = &db;
            async move {
                redeem_on(
                    db,
                    "runner",
                    grant,
                    grant.as_bytes(),
                    KeyBacking::OsBacked,
                    grant,
                    Some(peer),
                    &executors,
                )
                .await
            }
        };
        for grant in ["refused", "attached", "moved", "at-home"] {
            remote_grant(&db, grant, "os_backed", grant).await;
        }
        assert!(matches!(
            redeem("refused", tailnet, executor_hosts(tailnet)).await,
            Err(remote_client::Redemption::Host(HostRefusal::ExecutorHost(
                ExecutorHostEvidence::ObservedAddress { .. }
            )))
        ));
        assert!(grant_is_unspent(&db, "refused").await);

        let (at_home, home_credential) = redeem("at-home", home, executor_hosts(home))
            .await
            .expect("a home address does not say which machine it is");
        assert_eq!(
            remote_client::stage_rotation(
                &db,
                "runner",
                &home_credential,
                Some(home.parse().unwrap()),
                &executor_hosts(home)
            )
            .await
            .unwrap(),
            remote_client::StagedRotation::NotDue
        );

        let (attached, _) = redeem("attached", tailnet, nobody.clone()).await.unwrap();
        let (moved, moved_credential) = redeem("moved", tailnet, nobody.clone()).await.unwrap();
        remote_client::stage_rotation(
            &db,
            "runner",
            &moved_credential,
            Some("100.64.0.8".parse().unwrap()),
            &nobody,
        )
        .await
        .unwrap();
        let mut executors = executor_hosts(tailnet);
        executors.host("executor lab").add_identifier(home);
        let revoked = remote_client::revoke_on_executor_hosts(&db, "runner", &executors)
            .await
            .unwrap();
        assert_eq!(
            revoked.into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
            [attached]
        );
        let mut left: Vec<_> = remote_client::unrevoked(&db, "runner")
            .await
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        left.sort();
        let mut expected = vec![at_home, moved];
        expected.sort();
        assert_eq!(left, expected);
    }

    #[tokio::test]
    async fn retiring_a_grant_deletes_it_unspent_or_revokes_only_the_enrollment_it_produced() {
        use remote_client::Retired;
        let db = db().await;
        remote_grant(&db, "unspent", "os_backed", "tablet").await;
        assert_eq!(
            remote_client::retire_grant(&db, "other-runner", "unspent")
                .await
                .unwrap(),
            Retired::Nothing
        );
        assert_eq!(
            remote_client::retire_grant(&db, "runner", "unspent")
                .await
                .unwrap(),
            Retired::Deleted
        );
        assert!(!grant_is_unspent(&db, "unspent").await);

        remote_grant(&db, "spent", "os_backed", "tablet").await;
        remote_grant(&db, "bystander", "os_backed", "phone").await;
        let mut enrolled = Vec::new();
        for (grant, key) in [("spent", b"key one"), ("bystander", b"key two")] {
            enrolled.push(
                redeem_as(
                    &db,
                    "runner",
                    grant,
                    key,
                    KeyBacking::OsBacked,
                    &ExecutorHosts::default(),
                )
                .await
                .unwrap(),
            );
        }
        let [(id, credential), (_, bystander)] = <[_; 2]>::try_from(enrolled).unwrap();
        let client = remote_client::current(&db, "runner", &credential)
            .await
            .unwrap()
            .unwrap();
        let cutoff = remote_client::wait_until_cutoff(&db, "runner", &client);
        tokio::pin!(cutoff);
        assert_eq!(
            remote_client::retire_grant(&db, "other-runner", "spent")
                .await
                .unwrap(),
            Retired::Nothing
        );
        assert_eq!(
            remote_client::retire_grant(&db, "runner", "spent")
                .await
                .unwrap(),
            Retired::Revoked(id.clone())
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut cutoff)
            .await
            .expect("retiring a spent grant cuts the live link of what it produced");
        assert!(remote_client::current(&db, "runner", &credential)
            .await
            .unwrap()
            .is_none());
        assert!(remote_client::current(&db, "runner", &bystander)
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            revocation_reason(&db, &id).await.as_deref(),
            Some(remote_client::PROVISIONING_FAILED)
        );
        assert_eq!(
            remote_client::retire_grant(&db, "runner", "spent")
                .await
                .unwrap(),
            Retired::Nothing
        );
    }

    fn enrolled(outcome: AcceptOutcome) -> String {
        match outcome {
            AcceptOutcome::Enrolled(credential) => credential,
            other => panic!("expected enrollment, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_refused_bearer_is_named_by_what_it_is() {
        let db = db().await;
        let grant = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("executor"),
            Some("device"),
            60,
        )
        .await
        .unwrap();
        let identity = ExecutorIdentity {
            device_id: "device".into(),
            executor_id: "executor".into(),
            display_name: "Executor".into(),
        };
        let credential = enrolled(
            accept(
                &db,
                DeviceKind::Executor,
                &grant,
                &ExecutorEnrollmentIdentity::Grant {
                    token: grant.clone(),
                    expected_runner_device_id: "runner".into(),
                },
                &identity,
                "runner",
            )
            .await
            .unwrap(),
        );

        assert!(!token_may_open_handshake(&db, DeviceKind::Executor, &grant)
            .await
            .unwrap());
        let UnrecognizedBearer::ConsumedGrant { subject, .. } =
            describe_unrecognized_bearer(&db, DeviceKind::Executor, &grant).await
        else {
            panic!("a spent grant is classified as consumed");
        };
        assert_eq!(subject.enrolled_endpoint_id.as_deref(), Some("executor"));
        assert!(subject.executor_name.is_some());

        let stale = create_grant(&db, DeviceKind::Executor, "runner", None, None, -1)
            .await
            .unwrap();
        assert!(matches!(
            describe_unrecognized_bearer(&db, DeviceKind::Executor, &stale).await,
            UnrecognizedBearer::ExpiredGrant {
                subject: BearerSubject {
                    enrolled_endpoint_id: None,
                    executor_name: None
                },
                ..
            }
        ));

        assert!(
            revoke(&db, DeviceKind::Executor, "executor", "device", "runner")
                .await
                .unwrap()
        );
        assert!(!token_is_known(&db, DeviceKind::Executor, &credential)
            .await
            .unwrap());
        assert!(matches!(
            describe_unrecognized_bearer(&db, DeviceKind::Executor, &credential).await,
            UnrecognizedBearer::InactiveCredential { revoked: true, .. }
        ));

        assert_eq!(
            describe_unrecognized_bearer(&db, DeviceKind::Executor, "never-issued").await,
            UnrecognizedBearer::Unknown
        );
        assert_eq!(
            describe_unrecognized_bearer(&db, DeviceKind::Companion, &grant).await,
            UnrecognizedBearer::Unknown
        );
    }

    #[tokio::test]
    async fn a_lapsed_credential_is_re_granted_for_an_active_enrollment() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "device".into(),
            executor_id: "executor".into(),
            display_name: "Executor".into(),
        };
        let grant = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("executor"),
            Some("device"),
            60,
        )
        .await
        .unwrap();
        let credential = enrolled(
            accept(
                &db,
                DeviceKind::Executor,
                &grant,
                &ExecutorEnrollmentIdentity::Grant {
                    token: grant.clone(),
                    expected_runner_device_id: "runner".into(),
                },
                &identity,
                "runner",
            )
            .await
            .unwrap(),
        );
        let digest = hash(&credential);
        db.execute(
            "UPDATE executor_enrollments SET expires_at=0 WHERE credential_hash=?1",
            (digest.as_str(),),
        )
        .await
        .unwrap();
        assert!(!token_is_known(&db, DeviceKind::Executor, &credential)
            .await
            .unwrap());
        let outcome = accept(
            &db,
            DeviceKind::Executor,
            &credential,
            &ExecutorEnrollmentIdentity::Credential {
                credential: credential.clone(),
                expected_runner_device_id: "runner".into(),
            },
            &identity,
            "runner",
        )
        .await
        .unwrap();
        let AcceptOutcome::Recovered(replacement, RecoverySource::Current) = outcome else {
            panic!("expected current-credential recovery, got {outcome:?}");
        };
        assert_ne!(replacement, credential);
        let rows = db.query_all(
            "SELECT credential_hash,previous_credential_hash FROM executor_enrollments WHERE enrolled_endpoint_id='executor'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        ).await.unwrap();
        assert_eq!(rows, vec![(hash(&replacement), Some(hash(&credential)))]);
    }

    async fn accept_credential(
        db: &LocalDb,
        credential: &str,
        identity: &ExecutorIdentity,
    ) -> Result<AcceptOutcome, EnrollmentRejectionReason> {
        accept(
            db,
            DeviceKind::Executor,
            credential,
            &ExecutorEnrollmentIdentity::Credential {
                credential: credential.into(),
                expected_runner_device_id: "runner".into(),
            },
            identity,
            "runner",
        )
        .await
    }

    async fn expire(db: &LocalDb, credential: &str) {
        db.execute(
            "UPDATE executor_enrollments SET expires_at=0 WHERE credential_hash=?1",
            (hash(credential),),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_lapsed_credential_is_refused_for_a_revoked_enrollment() {
        let db = db().await;
        let credential = enroll(&db, "remote-a", "fedora").await.unwrap();
        expire(&db, &credential).await;
        revoke(
            &db,
            DeviceKind::Executor,
            "remote-a",
            "remote-a-device",
            "runner",
        )
        .await
        .unwrap();

        assert_eq!(
            accept_credential(
                &db,
                &credential,
                &ExecutorIdentity {
                    device_id: "remote-a-device".into(),
                    executor_id: "remote-a".into(),
                    display_name: "fedora".into(),
                },
            )
            .await,
            Err(EnrollmentRejectionReason::Revoked)
        );
    }

    #[tokio::test]
    async fn a_reenrolled_machine_turns_its_revoked_credential_into_a_strangers() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "fedora".into(),
        };
        let removed = enroll(&db, "remote-a", "fedora").await.unwrap();
        revoke(
            &db,
            DeviceKind::Executor,
            "remote-a",
            "remote-a-device",
            "runner",
        )
        .await
        .unwrap();
        assert_eq!(
            accept_credential(&db, &removed, &identity).await,
            Err(EnrollmentRejectionReason::Revoked)
        );

        let current = enroll(&db, "remote-a", "fedora").await.unwrap();

        assert_eq!(
            accept_credential(&db, &current, &identity).await,
            Ok(AcceptOutcome::Reattached)
        );
        assert_eq!(
            accept_credential(&db, &removed, &identity).await,
            Err(EnrollmentRejectionReason::IdentityMismatch)
        );
    }

    #[tokio::test]
    async fn a_superseded_credential_is_refused_by_name() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "fedora".into(),
        };
        let original = enroll(&db, "remote-a", "fedora").await.unwrap();
        let now = chrono::Utc::now().timestamp();
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?1 WHERE credential_hash=?2",
            params![now + 60, hash(&original)],
        )
        .await
        .unwrap();
        let (current, _) =
            rotate_credential(&db, DeviceKind::Executor, &original, &identity, "runner")
                .await
                .unwrap()
                .unwrap();
        assert!(confirm_rotated_credential(
            &db,
            DeviceKind::Executor,
            &current,
            &identity,
            "runner",
        )
        .await
        .unwrap());

        assert_eq!(
            accept_credential(&db, &original, &identity).await,
            Err(EnrollmentRejectionReason::Superseded)
        );
        let slots = db
            .query_all(
                "SELECT previous_credential_hash,superseded_credential_hash,superseded_at FROM executor_enrollments WHERE enrolled_endpoint_id='remote-a'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0].0, None);
        assert_eq!(slots[0].1.as_deref(), Some(hash(&original).as_str()));
        assert!(slots[0].2.is_some());
    }

    #[tokio::test]
    async fn a_lapsed_credential_from_another_machine_is_refused() {
        let db = db().await;
        let credential = enroll(&db, "remote-a", "fedora").await.unwrap();
        expire(&db, &credential).await;
        let other = ExecutorIdentity {
            device_id: "remote-b-device".into(),
            executor_id: "remote-b".into(),
            display_name: "other".into(),
        };
        assert_eq!(
            accept_credential(&db, &credential, &other).await,
            Err(EnrollmentRejectionReason::IdentityMismatch)
        );
    }

    #[tokio::test]
    async fn a_recovery_that_was_never_acknowledged_recovers_again() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "fedora".into(),
        };
        let lapsed = enroll(&db, "remote-a", "fedora").await.unwrap();
        expire(&db, &lapsed).await;
        let AcceptOutcome::Recovered(first, RecoverySource::Current) =
            accept_credential(&db, &lapsed, &identity).await.unwrap()
        else {
            panic!("first recovery did not use the current slot");
        };
        let AcceptOutcome::Recovered(second, RecoverySource::Previous) =
            accept_credential(&db, &lapsed, &identity).await.unwrap()
        else {
            panic!("retry did not recover through the unacknowledged previous slot");
        };
        assert_ne!(first, second);
        assert!(!token_may_open_handshake(&db, DeviceKind::Executor, &first)
            .await
            .unwrap());
        assert!(token_may_open_handshake(&db, DeviceKind::Executor, &lapsed)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn an_expired_unconfirmed_previous_does_not_block_rotation() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "fedora".into(),
        };
        let original = enroll(&db, "remote-a", "fedora").await.unwrap();
        let now = chrono::Utc::now().timestamp();
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?1 WHERE credential_hash=?2",
            params![now + 60, hash(&original)],
        )
        .await
        .unwrap();
        let (current, _) =
            rotate_credential(&db, DeviceKind::Executor, &original, &identity, "runner")
                .await
                .unwrap()
                .unwrap();
        db.execute(
            "UPDATE executor_enrollments SET previous_expires_at=0,expires_at=?1 WHERE credential_hash=?2",
            params![now + 60, hash(&current)],
        )
        .await
        .unwrap();

        let (replacement, _) =
            rotate_credential(&db, DeviceKind::Executor, &current, &identity, "runner")
                .await
                .unwrap()
                .expect("an expired previous slot must not block the current credential");
        let slots = db
            .query_all(
                "SELECT credential_hash,previous_credential_hash,superseded_credential_hash FROM executor_enrollments WHERE enrolled_endpoint_id='remote-a'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            slots,
            vec![(
                hash(&replacement),
                Some(hash(&current)),
                Some(hash(&original))
            )]
        );
    }

    #[tokio::test]
    async fn acknowledging_a_credential_with_no_rotation_in_flight_is_accepted() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "fedora".into(),
        };
        let credential = enroll(&db, "remote-a", "fedora").await.unwrap();
        assert!(confirm_rotated_credential(
            &db,
            DeviceKind::Executor,
            &credential,
            &identity,
            "runner",
        )
        .await
        .unwrap());
    }

    #[tokio::test]
    async fn a_connected_machine_rotates_once_past_half_its_credential_life() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "fedora".into(),
        };
        let credential = enroll(&db, "remote-a", "fedora").await.unwrap();
        let now = chrono::Utc::now().timestamp();
        let fedora_time_to_expiry = 29 * 60 * 60;
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?1 WHERE credential_hash=?2",
            params![now + fedora_time_to_expiry, hash(&credential)],
        )
        .await
        .unwrap();
        assert!(
            rotate_credential(&db, DeviceKind::Executor, &credential, &identity, "runner",)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn rotation_is_compare_and_swap_and_loses_to_revoke() {
        let db = db().await;
        let identity = ExecutorIdentity {
            device_id: "device".into(),
            executor_id: "executor".into(),
            display_name: "Executor".into(),
        };
        let grant = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("executor"),
            Some("device"),
            60,
        )
        .await
        .unwrap();
        let credential = enrolled(
            accept(
                &db,
                DeviceKind::Executor,
                &grant,
                &ExecutorEnrollmentIdentity::Grant {
                    token: grant.clone(),
                    expected_runner_device_id: "runner".into(),
                },
                &identity,
                "runner",
            )
            .await
            .unwrap(),
        );
        let digest = hash(&credential);
        let now = chrono::Utc::now().timestamp();
        db.execute(
            "UPDATE executor_enrollments SET expires_at=?1 WHERE credential_hash=?2",
            params![now + 60, digest],
        )
        .await
        .unwrap();
        let (lost_replacement, _) =
            rotate_credential(&db, DeviceKind::Executor, &credential, &identity, "runner")
                .await
                .unwrap()
                .unwrap();
        assert!(token_is_known(&db, DeviceKind::Executor, &credential)
            .await
            .unwrap());
        let (replacement, _) =
            rotate_credential(&db, DeviceKind::Executor, &credential, &identity, "runner")
                .await
                .unwrap()
                .unwrap();
        assert_ne!(replacement, lost_replacement);
        assert!(
            !token_is_known(&db, DeviceKind::Executor, &lost_replacement)
                .await
                .unwrap()
        );
        assert!(confirm_rotated_credential(
            &db,
            DeviceKind::Executor,
            &replacement,
            &identity,
            "runner"
        )
        .await
        .unwrap());
        assert!(!token_is_known(&db, DeviceKind::Executor, &credential)
            .await
            .unwrap());
        assert!(
            rotate_credential(&db, DeviceKind::Executor, &credential, &identity, "runner")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            revoke(&db, DeviceKind::Executor, "executor", "device", "runner")
                .await
                .unwrap()
        );
        assert!(
            rotate_credential(&db, DeviceKind::Executor, &replacement, &identity, "runner")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            accept(
                &db,
                DeviceKind::Executor,
                &replacement,
                &ExecutorEnrollmentIdentity::Credential {
                    credential: replacement.clone(),
                    expected_runner_device_id: "runner".into()
                },
                &identity,
                "runner"
            )
            .await,
            Err(EnrollmentRejectionReason::Revoked)
        );
    }

    async fn enroll(
        db: &LocalDb,
        enrolled_endpoint_id: &str,
        display_name: &str,
    ) -> Result<String, EnrollmentRejectionReason> {
        let grant = create_grant(
            db,
            DeviceKind::Executor,
            "runner",
            Some(enrolled_endpoint_id),
            None,
            60,
        )
        .await
        .unwrap();
        let identity = ExecutorIdentity {
            device_id: format!("{enrolled_endpoint_id}-device"),
            executor_id: enrolled_endpoint_id.into(),
            display_name: display_name.into(),
        };
        accept(
            db,
            DeviceKind::Executor,
            &grant,
            &ExecutorEnrollmentIdentity::Grant {
                token: grant.clone(),
                expected_runner_device_id: "runner".into(),
            },
            &identity,
            "runner",
        )
        .await
        .map(enrolled)
    }

    async fn enrollment_count(db: &LocalDb, enrolled_endpoint_id: &str) -> i64 {
        let endpoint = enrolled_endpoint_id.to_string();
        db.read(|conn| {
            let endpoint = endpoint.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM executor_enrollments WHERE enrolled_endpoint_id=?1",
                        (endpoint.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .expect("COUNT always returns a row")
                    .i64(0)
            })
        })
        .await
        .unwrap()
    }

    async fn claimed_name(db: &LocalDb, enrolled_endpoint_id: &str) -> Option<String> {
        let endpoint = enrolled_endpoint_id.to_string();
        db.read(|conn| {
            let endpoint = endpoint.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT executor_name FROM executor_enrollments WHERE enrolled_endpoint_id=?1",
                        (endpoint.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                row.opt_text(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn enrollment_claims_the_normalized_public_name() {
        let db = db().await;
        enroll(&db, "remote-a", "BGLab UB").await.unwrap();
        assert_eq!(
            claimed_name(&db, "remote-a").await.as_deref(),
            Some("bglab-ub")
        );
    }

    #[tokio::test]
    async fn a_second_machine_cannot_claim_a_name_already_in_use() {
        let db = db().await;
        enroll(&db, "remote-a", "bglab-ub").await.unwrap();

        let grant = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("remote-b"),
            None,
            60,
        )
        .await
        .unwrap();
        let present = || ExecutorEnrollmentIdentity::Grant {
            token: grant.clone(),
            expected_runner_device_id: "runner".into(),
        };
        let identity = ExecutorIdentity {
            device_id: "remote-b-device".into(),
            executor_id: "remote-b".into(),
            display_name: "BGLab-UB".into(),
        };
        let rejection = accept(
            &db,
            DeviceKind::Executor,
            &grant,
            &present(),
            &identity,
            "runner",
        )
        .await
        .unwrap_err();

        assert_eq!(
            rejection,
            EnrollmentRejectionReason::NameConflict {
                name: "bglab-ub".into(),
                holder: "remote-a".into(),
            }
        );
        rejection
            .diagnostic()
            .expect("a name conflict is actionable");

        assert!(
            token_is_known(&db, DeviceKind::Executor, &grant)
                .await
                .unwrap(),
            "a refused enrollment must leave its one-time grant unspent"
        );
        assert_eq!(
            enrollment_count(&db, "remote-b").await,
            0,
            "a refused enrollment must leave no row behind"
        );

        let renamed = ExecutorIdentity {
            display_name: "bglab-mac".into(),
            ..identity
        };
        accept(
            &db,
            DeviceKind::Executor,
            &grant,
            &present(),
            &renamed,
            "runner",
        )
        .await
        .expect("the unspent grant still enrolls under a free name");
        assert_eq!(
            claimed_name(&db, "remote-b").await.as_deref(),
            Some("bglab-mac")
        );
    }

    #[tokio::test]
    async fn a_machine_keeps_and_may_move_its_own_claim() {
        let db = db().await;
        let credential = enroll(&db, "remote-a", "bglab-ub").await.unwrap();
        let identity = ExecutorIdentity {
            device_id: "remote-a-device".into(),
            executor_id: "remote-a".into(),
            display_name: "bglab-ub".into(),
        };
        accept(
            &db,
            DeviceKind::Executor,
            &credential,
            &ExecutorEnrollmentIdentity::Credential {
                credential: credential.clone(),
                expected_runner_device_id: "runner".into(),
            },
            &identity,
            "runner",
        )
        .await
        .expect("a machine reconnecting under its own name is not an impostor");

        let moved = ExecutorIdentity {
            display_name: "bglab-ubuntu".into(),
            ..identity
        };
        accept(
            &db,
            DeviceKind::Executor,
            &credential,
            &ExecutorEnrollmentIdentity::Credential {
                credential: credential.clone(),
                expected_runner_device_id: "runner".into(),
            },
            &moved,
            "runner",
        )
        .await
        .expect("a renamed machine moves its own claim");
        assert_eq!(
            claimed_name(&db, "remote-a").await.as_deref(),
            Some("bglab-ubuntu")
        );
    }

    #[tokio::test]
    async fn revocation_wins_over_an_outstanding_recovery_grant() {
        let db = db().await;
        enroll(&db, "remote-a", "bglab-ub").await.unwrap();

        assert!(create_recovery_grant(
            &db,
            DeviceKind::Executor,
            "other-runner",
            "remote-a",
            "remote-a-device",
            60,
        )
        .await
        .unwrap()
        .is_none());
        let recovery = create_recovery_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            "remote-a",
            "remote-a-device",
            60,
        )
        .await
        .unwrap()
        .expect("the active bound enrollment authorizes recovery");

        revoke(
            &db,
            DeviceKind::Executor,
            "remote-a",
            "remote-a-device",
            "runner",
        )
        .await
        .unwrap();
        assert!(
            !token_is_known(&db, DeviceKind::Executor, &recovery)
                .await
                .unwrap(),
            "revocation invalidates a recovery grant that has not been consumed"
        );
        assert!(create_recovery_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            "remote-a",
            "remote-a-device",
            60,
        )
        .await
        .unwrap()
        .is_none());
    }

    #[tokio::test]
    async fn revoking_with_no_enrollment_still_kills_an_outstanding_grant() {
        let db = db().await;
        let grant = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("executor"),
            Some("device"),
            600,
        )
        .await
        .unwrap();
        let other_device = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("executor"),
            Some("other-device"),
            600,
        )
        .await
        .unwrap();
        let other_endpoint = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("other-executor"),
            Some("device"),
            600,
        )
        .await
        .unwrap();

        assert!(
            !revoke(&db, DeviceKind::Executor, "executor", "device", "runner")
                .await
                .unwrap(),
            "no enrollment row existed to revoke"
        );
        assert!(!token_is_known(&db, DeviceKind::Executor, &grant)
            .await
            .unwrap());
        assert!(!token_may_open_handshake(&db, DeviceKind::Executor, &grant)
            .await
            .unwrap());
        let identity = ExecutorIdentity {
            device_id: "device".into(),
            executor_id: "executor".into(),
            display_name: "Executor".into(),
        };
        assert_eq!(
            accept(
                &db,
                DeviceKind::Executor,
                &grant,
                &ExecutorEnrollmentIdentity::Grant {
                    token: grant.clone(),
                    expected_runner_device_id: "runner".into(),
                },
                &identity,
                "runner",
            )
            .await,
            Err(EnrollmentRejectionReason::Unenrolled)
        );
        assert_eq!(enrollment_count(&db, "executor").await, 0);

        for untouched in [&other_device, &other_endpoint] {
            assert!(
                token_is_known(&db, DeviceKind::Executor, untouched)
                    .await
                    .unwrap(),
                "a grant bound to another device or endpoint survives"
            );
        }
    }

    #[tokio::test]
    async fn revoking_an_enrollment_releases_its_public_name() {
        let db = db().await;
        enroll(&db, "remote-a", "bglab-ub").await.unwrap();
        assert!(revoke(
            &db,
            DeviceKind::Executor,
            "remote-a",
            "remote-a-device",
            "runner"
        )
        .await
        .unwrap());
        enroll(&db, "remote-b", "bglab-ub")
            .await
            .expect("a released name is claimable");
    }

    #[tokio::test]
    async fn an_operator_rename_moves_the_claim_and_refuses_a_taken_name() {
        let db = db().await;
        enroll(&db, "remote-a", "bglab-ub").await.unwrap();
        enroll(&db, "remote-b", "bglab-mac").await.unwrap();

        rename(&db, "remote-a", "BGLab Ubuntu").await.unwrap();
        assert_eq!(
            claimed_name(&db, "remote-a").await.as_deref(),
            Some("bglab-ubuntu")
        );

        rename(&db, "remote-a", "bglab-mac").await.unwrap_err();
        assert_eq!(
            claimed_name(&db, "remote-a").await.as_deref(),
            Some("bglab-ubuntu"),
            "a refused rename leaves the previous claim intact"
        );

        assert!(rename(&db, "remote-a", "---").await.is_err());
    }

    #[tokio::test]
    async fn an_unaddressable_label_is_refused_at_enrollment() {
        let db = db().await;
        assert_eq!(
            enroll(&db, "remote-a", "   ").await.unwrap_err(),
            EnrollmentRejectionReason::MalformedAdvertisement
        );
    }

    #[tokio::test]
    async fn companion_credentials_are_kind_isolated_and_identity_neutral() {
        // WHY: A slow host must not run down the grant lifetime between test steps.
        const NOW: i64 = 1_800_000_000;
        let db = db().await;
        let binding = DeviceBinding {
            enrolled_endpoint_id: "endpoint".into(),
            device_id: "phone".into(),
        };
        let grant = create_grant_at(
            &db,
            DeviceKind::Companion,
            "runner",
            Some("endpoint"),
            Some("phone"),
            60,
            NOW,
        )
        .await
        .unwrap();

        assert!(token_is_known_at(&db, DeviceKind::Companion, &grant, NOW)
            .await
            .unwrap());
        assert!(!token_is_known_at(&db, DeviceKind::Executor, &grant, NOW)
            .await
            .unwrap());
        assert!(
            token_is_known_at(&db, DeviceKind::Companion, &grant, NOW + 59)
                .await
                .unwrap()
        );
        assert!(
            !token_is_known_at(&db, DeviceKind::Companion, &grant, NOW + 60)
                .await
                .unwrap()
        );
        let credential =
            accept_grant_at(&db, DeviceKind::Companion, &grant, &binding, "runner", NOW)
                .await
                .unwrap();
        assert!(!token_is_known_at(&db, DeviceKind::Companion, &grant, NOW)
            .await
            .unwrap());
        assert!(
            token_is_known_at(&db, DeviceKind::Companion, &credential, NOW)
                .await
                .unwrap()
        );
        assert!(
            !token_is_known_at(&db, DeviceKind::Executor, &credential, NOW)
                .await
                .unwrap()
        );
        assert!(validate_binding_credential_at(
            &db,
            DeviceKind::Companion,
            &credential,
            &binding,
            "runner",
            NOW,
        )
        .await
        .is_ok());
        assert!(validate_binding_credential_at(
            &db,
            DeviceKind::Executor,
            &credential,
            &binding,
            "runner",
            NOW,
        )
        .await
        .is_err());

        let rows = db
            .query_all(
                "SELECT executor_name FROM executor_enrollments WHERE device_kind='companion'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(rows, vec![None]);
    }

    #[tokio::test]
    async fn credential_lookup_surfaces_a_failed_read_instead_of_false() {
        let db = db().await;
        let grant = create_grant(&db, DeviceKind::Companion, "runner", None, None, 60)
            .await
            .unwrap();
        db.execute("DROP TABLE executor_enrollment_grants", ())
            .await
            .unwrap();

        for kind in [DeviceKind::Companion, DeviceKind::Executor] {
            assert!(
                token_is_known(&db, kind, &grant).await.is_err(),
                "{kind:?} lookup turned a failed read into an answer"
            );
            assert!(
                token_may_open_handshake(&db, kind, &grant).await.is_err(),
                "{kind:?} handshake lookup turned a failed read into an answer"
            );
        }
    }

    #[tokio::test]
    async fn grant_binding_rejects_identity_mismatch() {
        let db = db().await;
        let grant = create_grant(
            &db,
            DeviceKind::Executor,
            "runner",
            Some("expected"),
            None,
            60,
        )
        .await
        .unwrap();
        let identity = ExecutorIdentity {
            device_id: "device".into(),
            executor_id: "other".into(),
            display_name: "Other".into(),
        };
        assert_eq!(
            accept(
                &db,
                DeviceKind::Executor,
                &grant,
                &ExecutorEnrollmentIdentity::Grant {
                    token: grant.clone(),
                    expected_runner_device_id: "runner".into()
                },
                &identity,
                "runner"
            )
            .await,
            Err(EnrollmentRejectionReason::IdentityMismatch)
        );
    }
}
