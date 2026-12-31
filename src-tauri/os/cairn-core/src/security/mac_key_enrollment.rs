use cairn_common::identity::{
    AppearanceSnapshot, PrincipalRef, SignedCoverage, VerificationMethod, VerificationStatus,
};
use cairn_common::mac_key::{self, Challenge, Enrollment, MLDSA65_PUBLIC_KEY_LEN};
use cairn_common::mac_key_verification::{self as verifier, EnrolledMacKey};
use cairn_common::operator_act::OperatorActType;
use cairn_common::operator_floor::Evidence;
use cairn_db::storage::mac_keys::{
    self, ForcedRemoval, ForcedRemovalRequest, MacEnrollment, MacKeySummary, MacRevocation,
    NewMacKey,
};
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, Burn, CeremonyContext, CeremonyId, CeremonyPurpose, CeremonySigner,
    CeremonyState, NewCeremony, CEREMONY_LIFETIME_MS,
};
use cairn_db::storage::security_keys::{
    SecurityKeyEvent, SecurityKeyId, SecurityKeyLabel, SecurityKeyScope,
};
use cairn_db::storage::{DbError, LocalDb};
use sha2::{Digest, Sha256};

use super::local_verification::{self, CarveOut};
use super::operator_recovery;
use super::security_keys::{is_timestamp, remote_ceremony, require_device_owner};

const ENROLLMENT_DOMAIN: &[u8] = b"cairn.mac_key.enrollment.v1\0";

#[doc(hidden)]
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn put(out: &mut Sha256, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("enrollment fields are short");
    out.update(len.to_be_bytes());
    out.update(bytes);
}

fn enrollment_hash(
    scope: &SecurityKeyScope,
    record_id: &str,
    label: &str,
    ceremony: &CeremonyId,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(ENROLLMENT_DOMAIN);
    for field in [
        scope.installation_id(),
        scope.credential_scope(),
        record_id,
        label,
        ceremony.as_str(),
    ] {
        put(&mut hash, field.as_bytes());
    }
    hash.finalize().into()
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MacKeyEnrolled {
    pub key: MacKeySummary,
    pub event: SecurityKeyEvent,
}

fn vouched_by_security_key(appearance: &AppearanceSnapshot) -> bool {
    let verification = &appearance.evidence().verification;
    verification.method() == VerificationMethod::Fido2SecurityKeyUserPresence
        && matches!(
            verification.signed().map(|signed| *signed.coverage()),
            Some(SignedCoverage::OperatorAct {
                act_type: OperatorActType::MacKeyEnroll,
                ..
            })
        )
}

fn require_direct(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    evidence: Evidence,
    now: i64,
    refusal: &str,
) -> Result<(), String> {
    crate::operator_requests::validate_operator(principal, appearance)?;
    let presented = appearance.evidence();
    let verification = &presented.verification;
    if !appearance.carries_operator_verification()
        || !evidence.admits(verification.method())
        || verification.status() != VerificationStatus::Verified
        || !appearance.delegation().is_empty()
        || appearance.terminal_represented().is_some()
        || !cairn_common::identity::local_verification_is_fresh(verification.verified_at(), now)
    {
        return Err(refusal.to_string());
    }
    Ok(())
}

pub async fn prepare_enrollment(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<Challenge, String> {
    prepare_at(db, scope, label, principal, appearance, now_ms()).await
}

#[doc(hidden)]
pub async fn prepare_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> Result<Challenge, String> {
    let label = SecurityKeyLabel::new(label)
        .map_err(|_| "A key label must be 1 to 64 printable characters".to_string())?;
    let vouched = if vouched_by_security_key(appearance) {
        require_direct(
            principal,
            appearance,
            Evidence::Signature,
            now,
            "Enrolling this Mac's key needs a fresh approval in the desktop app",
        )?;
        true
    } else if is_timestamp(appearance) {
        require_device_owner(scope, principal, appearance, now)?;
        false
    } else {
        return Err(
            "Enrolling this Mac's key needs an enrolled security key's approval, or Touch ID or the Mac password when no security key is enrolled"
                .into(),
        );
    };
    let remote = remote_ceremony(appearance);
    let admission = if vouched {
        Admission::Vouched
    } else {
        Admission::DeviceOwner
    };
    issue(
        db, scope, label, admission, principal, appearance, remote, now,
    )
    .await
}

pub(super) async fn prepare_permitted(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: &str,
    enrollment_id: &str,
) -> Result<Challenge, String> {
    let label = SecurityKeyLabel::new(label)
        .map_err(|_| "A key label must be 1 to 64 printable characters".to_string())?;
    let now = now_ms();
    let permit = operator_recovery::permit(db, scope, enrollment_id, now).await?;
    let remote = Some(ceremonies::RemoteBinding {
        enrollment_id: enrollment_id.to_string(),
        text: None,
    });
    issue(
        db,
        scope,
        label,
        Admission::Permitted,
        permit.principal(),
        &permit,
        remote,
        now,
    )
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Admission {
    Vouched,
    DeviceOwner,
    Permitted,
}

#[allow(clippy::too_many_arguments)]
async fn issue(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: SecurityKeyLabel,
    admission: Admission,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    remote: Option<ceremonies::RemoteBinding>,
    now: i64,
) -> Result<Challenge, String> {
    let vouched = admission != Admission::DeviceOwner;
    let id = SecurityKeyId::mint_mac();
    let record = id
        .mac_record_id()
        .expect("a minted Mac key id has a record id")
        .to_string();
    let ceremony = CeremonyId::mint();
    let client_data_hash = enrollment_hash(scope, &record, label.as_str(), &ceremony);
    let new = NewCeremony {
        id: ceremony.clone(),
        scope: scope.clone(),
        signer: CeremonySigner::MacKey(id),
        context: CeremonyContext::MacKeyEnrollment {
            label: label.as_str().to_string(),
            vouched,
            principal: principal.clone(),
            appearance: appearance.clone(),
        },
        client_data_hash,
        remote,
        created_at_ms: now,
        expires_at_ms: now + CEREMONY_LIFETIME_MS,
    };
    let issued = new.clone();
    db.exclusive(move |conn| {
        let new = issued.clone();
        Box::pin(async move {
            let admitted = if vouched {
                match mac_keys::signers_conn(conn, &new.scope, now).await?.mac_key {
                    Some(_) => Err(
                        "This Mac already has an enrolled key; remove it before enrolling another"
                            .to_string(),
                    ),
                    None => Ok(()),
                }
            } else {
                local_verification::device_owner_admissible_conn(
                    conn,
                    &new.scope,
                    now,
                    Some(CarveOut::FirstMacKeyEnrollment),
                )
                .await?
            };
            admitted.map_err(DbError::internal)?;
            ceremonies::prepare_conn(conn, &new).await
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(Challenge {
        ceremony_id: ceremony.as_str().to_string(),
        key_id: record,
        client_data_hash,
        expires_at_ms: new.expires_at_ms,
        remote: None,
    })
}

pub async fn finish_enrollment(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    enrollment: &Enrollment,
) -> Result<MacKeyEnrolled, String> {
    finish_at(db, scope, enrollment, now_ms()).await
}

#[doc(hidden)]
pub async fn finish_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    enrollment: &Enrollment,
    now: i64,
) -> Result<MacKeyEnrolled, String> {
    let id = CeremonyId::parse(&enrollment.ceremony_id)
        .ok_or("That is not a Mac key enrollment ceremony")?;
    let finished = finish_inner(db, scope, &id, enrollment, now).await;
    if finished.is_err() {
        let _ = ceremonies::burn(db, scope, &id, Burn::Failed, now).await;
    }
    finished
}

async fn finish_inner(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    enrollment: &Enrollment,
    now: i64,
) -> Result<MacKeyEnrolled, String> {
    let closed = || "This Mac key enrollment is no longer open; start enrollment again".to_string();
    let issued = ceremonies::get(db, scope, id)
        .await
        .map_err(|error| error.to_string())?
        .filter(|ceremony| {
            ceremony.state == CeremonyState::Open
                && now < ceremony.expires_at_ms
                && ceremony.context.purpose() == CeremonyPurpose::MacKeyEnrollment
        })
        .ok_or_else(closed)?;
    let (CeremonySigner::MacKey(key_id), CeremonyContext::MacKeyEnrollment { label, vouched, .. }) =
        (&issued.signer, &issued.context)
    else {
        return Err(closed());
    };
    let record = key_id.mac_record_id().ok_or_else(closed)?;
    if enrollment.key_id != record {
        return Err("The new key names another id than the one this enrollment issued".into());
    }
    if issued.client_data_hash != enrollment_hash(scope, record, label, id) {
        return Err(closed());
    }
    let p256 = mac_key::p256_from_x963(&enrollment.public_keys.p256)
        .filter(verifier::valid_p256)
        .ok_or("The new key's P-256 public key is not a valid point")?;
    let mldsa65 = &enrollment.public_keys.mldsa65;
    if mldsa65.len() != MLDSA65_PUBLIC_KEY_LEN {
        return Err("The new key's ML-DSA-65 public key is malformed".into());
    }
    verifier::verify(
        &EnrolledMacKey {
            key_id: record,
            p256: &p256,
            mldsa65,
        },
        &enrollment.key_id,
        id.as_str(),
        &issued.client_data_hash,
        &enrollment.signatures,
    )
    .map_err(|rejected| format!("The new key did not prove possession: {rejected}"))?;
    let label = SecurityKeyLabel::new(label).map_err(|_| closed())?;
    let new = NewMacKey {
        scope: scope.clone(),
        id: key_id.clone(),
        label,
        p256,
        mldsa65: mldsa65.clone(),
        vouched: *vouched,
        created_at_ms: now,
    };
    let (scope, id, issued) = (scope.clone(), id.clone(), issued.clone());
    let public_keys = enrollment.public_keys.fingerprint();
    db.exclusive(move |conn| {
        let (scope, id, issued, new) = (scope.clone(), id.clone(), issued.clone(), new.clone());
        let public_keys = public_keys.clone();
        Box::pin(async move {
            let consumed =
                ceremonies::consume_conn(conn, &scope, &id, CeremonyPurpose::MacKeyEnrollment, now)
                    .await?;
            if consumed.context != issued.context
                || consumed.signer != issued.signer
                || consumed.client_data_hash != issued.client_data_hash
            {
                return Err(DbError::internal("the enrollment ceremony changed"));
            }
            let CeremonyContext::MacKeyEnrollment {
                principal,
                appearance,
                ..
            } = consumed.context.clone()
            else {
                return Err(DbError::internal("the enrollment ceremony changed"));
            };
            if !new.vouched {
                local_verification::device_owner_admissible_conn(
                    conn,
                    &scope,
                    now,
                    Some(CarveOut::FirstMacKeyEnrollment),
                )
                .await?
                .map_err(DbError::internal)?;
            }
            if appearance.evidence().verification.method() == VerificationMethod::HostRoot {
                let enrollment = consumed
                    .remote
                    .as_ref()
                    .map(|remote| remote.enrollment_id.clone())
                    .ok_or_else(|| DbError::internal("the enrollment ceremony changed"))?;
                operator_recovery::spend_permit_conn(
                    conn,
                    &scope,
                    &enrollment,
                    &public_keys,
                    &principal,
                    &appearance,
                    now,
                )
                .await?;
            }
            match mac_keys::insert_active_conn(conn, &new, &principal, &appearance).await? {
                MacEnrollment::Enrolled { key, event } => Ok(MacKeyEnrolled { key, event }),
                MacEnrollment::AlreadyActive => Err(DbError::internal(
                    "this Mac already has an enrolled key; remove it before enrolling another",
                )),
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

const SIGNATURE_REFUSAL: &str =
    "This needs a fresh signature by this Mac's enrolled key or an enrolled security key";

pub async fn remove(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<SecurityKeyEvent, String> {
    let now = now_ms();
    require_direct(
        principal,
        appearance,
        Evidence::Signature,
        now,
        SIGNATURE_REFUSAL,
    )?;
    let (scope, id, principal, appearance) = (
        scope.clone(),
        id.clone(),
        principal.clone(),
        appearance.clone(),
    );
    let outcome = db
        .exclusive(move |conn| {
            let (scope, id, principal, appearance) = (
                scope.clone(),
                id.clone(),
                principal.clone(),
                appearance.clone(),
            );
            Box::pin(async move {
                mac_keys::settle_due_conn(conn, &scope, now).await?;
                mac_keys::revoke_conn(conn, &scope, &id, &principal, &appearance, now).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        MacRevocation::Revoked(event) => Ok(event),
        MacRevocation::NotActive => Err("This Mac has no active key with that id".into()),
    }
}

pub async fn request_forced_removal(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<ForcedRemoval, String> {
    request_forced_removal_at(db, scope, id, principal, appearance, now_ms()).await
}

#[doc(hidden)]
pub async fn request_forced_removal_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> Result<ForcedRemoval, String> {
    if !is_timestamp(appearance) {
        return Err(
            "A forced removal is requested with Touch ID or the Mac password; with this Mac's key or a security key, remove it directly"
                .into(),
        );
    }
    require_device_owner(scope, principal, appearance, now)?;
    let (scope, id, principal, appearance) = (
        scope.clone(),
        id.clone(),
        principal.clone(),
        appearance.clone(),
    );
    let outcome = db
        .exclusive(move |conn| {
            let (scope, id, principal, appearance) = (
                scope.clone(),
                id.clone(),
                principal.clone(),
                appearance.clone(),
            );
            Box::pin(async move {
                local_verification::device_owner_admissible_conn(
                    conn,
                    &scope,
                    now,
                    Some(CarveOut::ForcedRemovalRequest),
                )
                .await?
                .map_err(DbError::internal)?;
                mac_keys::request_forced_removal_conn(
                    conn,
                    &scope,
                    &id,
                    &principal,
                    &appearance,
                    now,
                )
                .await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        ForcedRemovalRequest::Requested { removal, .. }
        | ForcedRemovalRequest::AlreadyPending(removal) => Ok(removal),
        ForcedRemovalRequest::NotActive => Err("This Mac has no active key with that id".into()),
    }
}

pub async fn cancel_forced_removal(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<SecurityKeyEvent, String> {
    let now = now_ms();
    require_direct(
        principal,
        appearance,
        Evidence::Signature,
        now,
        SIGNATURE_REFUSAL,
    )?;
    let (scope, id, principal, appearance) = (
        scope.clone(),
        id.clone(),
        principal.clone(),
        appearance.clone(),
    );
    db.exclusive(move |conn| {
        let (scope, id, principal, appearance) = (
            scope.clone(),
            id.clone(),
            principal.clone(),
            appearance.clone(),
        );
        Box::pin(async move {
            mac_keys::cancel_forced_removal_conn(conn, &scope, &id, &principal, &appearance, now)
                .await
        })
    })
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "No forced removal of this Mac's key is pending".into())
}
