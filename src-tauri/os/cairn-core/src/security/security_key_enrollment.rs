//! Enrolling a security key: three runner steps behind the trusted native
//! transport, sharing one deadline.
//!
//! 1. [`prepare_enrollment`] requires the operator's fresh, direct device-owner
//!    verification and issues a registration ceremony. Its deadline, issue
//!    plus [`CEREMONY_LIFETIME_MS`], bounds the whole enrollment.
//! 2. [`stage_registration`] takes the native makeCredential result, consumes
//!    the registration ceremony, records the key as pending, and issues a
//!    possession ceremony under the registration's original deadline, in one
//!    transaction.
//! 3. [`finish_enrollment`] verifies a user-present assertion by that key over
//!    the possession challenge, then consumes the ceremony and activates the
//!    key (journaled with the original device-owner attribution) in one
//!    transaction.
//!
//! Every failure after a ceremony is named ends that ceremony and discards its
//! pending key: an enrollment never activates on a failed, cancelled, expired
//! or replayed step, and a failed step cannot be retried. The registration is
//! the native adapter's parse and is trusted only as far as the desktop-only
//! endpoint that carries it; the runner rechecks its structure, and possession
//! is what proves the key. The attestation is captured, never verified.
//!
//! Errors name the failed check, never a credential id, key or challenge.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::security_key::{
    Assertion, Attachment, AttestationFormat, PossessionChallenge, Protocol, PublicKey,
    Registration, RegistrationChallenge, RP_ID,
};
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, Burn, Ceremony, CeremonyContext, CeremonyId, CeremonyPurpose,
    CeremonySigner, CeremonyState, NewCeremony, CEREMONY_LIFETIME_MS,
};
use cairn_db::storage::security_keys::{
    self as store, Activation, CredentialMaterial, NewSecurityKey, PendingInsert, SecurityKeyEvent,
    SecurityKeyId, SecurityKeyLabel, SecurityKeyScope, SecurityKeyState, SecurityKeySummary,
    UnverifiedAttestation,
};
use cairn_db::storage::{DbError, LocalDb};
use sha2::{Digest, Sha256};
use std::sync::Arc;

use super::security_key_verification::{self as verifier, Rejected};
use super::security_keys::require_device_owner;

const REGISTRATION_DOMAIN: &[u8] = b"cairn.security-key.enrollment.registration.v1\0";
const POSSESSION_DOMAIN: &[u8] = b"cairn.security-key.enrollment.possession.v1\0";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnrollmentError {
    /// The device-owner check was missing, stale, delegated or for another
    /// credential.
    #[error("{0}")]
    Authorization(String),
    #[error("A security key label must be 1 to 64 printable characters")]
    Label,
    #[error("This security-key enrollment step is no longer open; start enrollment again")]
    Ceremony,
    #[error("The security key's registration was refused: {0}")]
    Registration(&'static str),
    #[error("This security key is already enrolled")]
    AlreadyEnrolled,
    #[error("The security key did not prove possession: {0}")]
    Possession(Rejected),
    #[error("Security-key storage refused the enrollment: {0}")]
    Storage(String),
}

impl From<DbError> for EnrollmentError {
    fn from(error: DbError) -> Self {
        Self::Storage(error.to_string())
    }
}

/// A key the operator just enrolled, for the operator-visible notice: its
/// summary and its enrollment's journal entry, both as the activating
/// transaction left them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EnrolledKey {
    pub key: SecurityKeySummary,
    pub event: SecurityKeyEvent,
}

/// The trusted clock. Each transaction samples it inside, after admission,
/// so time spent queued for the database counts against the deadline and
/// the device-owner freshness. Tests inject one; production reads the system
/// clock.
type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

fn system_clock() -> Clock {
    Arc::new(|| chrono::Utc::now().timestamp_millis())
}

fn registration_hash(id: &CeremonyId, user_handle: &[u8; 16]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(REGISTRATION_DOMAIN);
    hash.update(id.as_str().as_bytes());
    hash.update(user_handle);
    hash.finalize().into()
}

fn possession_hash(id: &CeremonyId, key: &SecurityKeyId) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(POSSESSION_DOMAIN);
    hash.update(id.as_str().as_bytes());
    hash.update([0]);
    hash.update(key.as_str().as_bytes());
    hash.finalize().into()
}

/// The registration rules the runner can check on the native parse: CTAP2
/// over a cross-platform key, `packed` or `none` attestation, this relying
/// party, the user present, and a public key that decodes as a point of its
/// algorithm.
fn checked_registration(
    registration: &Registration,
) -> Result<(CredentialMaterial, UnverifiedAttestation), EnrollmentError> {
    let refused = EnrollmentError::Registration;
    if registration.protocol != Protocol::Ctap2 {
        return Err(refused("it did not use the native CTAP2 transport"));
    }
    if registration.attachment != Attachment::CrossPlatform {
        return Err(refused(
            "it did not come from a cross-platform security key",
        ));
    }
    let format = match registration.attestation_format {
        AttestationFormat::Packed => "packed",
        AttestationFormat::None => "none",
        AttestationFormat::FidoU2f => return Err(refused("it is a CTAP1 (U2F) registration")),
        AttestationFormat::Other => return Err(refused("its attestation format is unsupported")),
    };
    if registration.rp_id_hash[..] != Sha256::digest(RP_ID.as_bytes())[..] {
        return Err(refused("it names another relying party"));
    }
    if !registration.user_present {
        return Err(refused("the key did not report user presence"));
    }
    let point = match &registration.public_key {
        PublicKey::Es256 { x, y } => {
            let mut sec1 = [0u8; 65];
            sec1[0] = 4;
            sec1[1..33].copy_from_slice(x);
            sec1[33..].copy_from_slice(y);
            p256::ecdsa::VerifyingKey::from_sec1_bytes(&sec1).is_ok()
        }
        PublicKey::Ed25519 { x } => ed25519_dalek::VerifyingKey::from_bytes(x).is_ok(),
    };
    if !point {
        return Err(refused("its public key is not a valid point"));
    }
    let material = CredentialMaterial::new(
        registration.credential_id.clone(),
        &registration.public_key.to_cose(),
        registration.public_key.algorithm(),
    )
    .map_err(|_| refused("its credential id or public key is malformed"))?;
    let attestation = UnverifiedAttestation::new(
        format,
        registration.aaguid,
        registration.attestation_chain_sha256,
    )
    .map_err(|_| refused("its attestation format is unsupported"))?;
    Ok((material, attestation))
}

/// The ceremony, if it is still open for `purpose` and unexpired at `now`.
async fn open_ceremony(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    purpose: CeremonyPurpose,
    now: i64,
) -> Result<Ceremony, EnrollmentError> {
    match ceremonies::get(db, scope, id).await? {
        Some(ceremony)
            if ceremony.context.purpose() == purpose
                && ceremony.state == CeremonyState::Open
                && now < ceremony.expires_at_ms =>
        {
            Ok(ceremony)
        }
        _ => Err(EnrollmentError::Ceremony),
    }
}

/// Issue the registration ceremony after a fresh, direct device-owner check.
/// Issuing supersedes any open ceremony in the scope, so a pending key of an
/// earlier, unfinished enrollment can no longer activate and is discarded.
pub async fn prepare_enrollment(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<RegistrationChallenge, EnrollmentError> {
    prepare_at(db, scope, label, principal, appearance, system_clock()).await
}

async fn prepare_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    label: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    clock: Clock,
) -> Result<RegistrationChallenge, EnrollmentError> {
    require_device_owner(scope, principal, appearance, clock())
        .map_err(EnrollmentError::Authorization)?;
    let label = SecurityKeyLabel::new(label).map_err(|_| EnrollmentError::Label)?;
    let id = CeremonyId::mint();
    let user_handle: [u8; 16] = rand::random();
    let client_data_hash = registration_hash(&id, &user_handle);
    let context = CeremonyContext::EnrollmentRegistration {
        label: label.as_str().to_string(),
        principal: principal.clone(),
        appearance: appearance.clone(),
        user_handle,
    };
    let (scope_c, id_c, principal_c, appearance_c) = (
        scope.clone(),
        id.clone(),
        principal.clone(),
        appearance.clone(),
    );
    // Issue time, and so the one deadline, is read after admission, and the
    // device-owner check must still be fresh at that instant.
    let expires_at_ms = db
        .exclusive(move |conn| {
            let now = clock();
            let (scope, id, principal, appearance, context) = (
                scope_c.clone(),
                id_c.clone(),
                principal_c.clone(),
                appearance_c.clone(),
                context.clone(),
            );
            Box::pin(async move {
                require_device_owner(&scope, &principal, &appearance, now)
                    .map_err(DbError::internal)?;
                if super::security_keys::is_timestamp(&appearance) {
                    super::local_verification::device_owner_admissible_conn(
                        conn, &scope, now, None,
                    )
                    .await?
                    .map_err(DbError::internal)?;
                }
                let new = NewCeremony {
                    id,
                    scope,
                    signer: CeremonySigner::SecurityKey,
                    context,
                    client_data_hash,
                    created_at_ms: now,
                    expires_at_ms: now + CEREMONY_LIFETIME_MS,
                };
                ceremonies::prepare_conn(conn, &new).await?;
                Ok(new.expires_at_ms)
            })
        })
        .await?;
    for stale in store::registry(db, scope).await?.keys {
        if stale.state == SecurityKeyState::Pending {
            store::discard_pending(db, scope, &stale.id).await?;
        }
    }
    let exclude = store::active_keys(db, scope)
        .await?
        .into_iter()
        .map(|key| key.credential_id)
        .collect();
    Ok(RegistrationChallenge {
        ceremony_id: id.as_str().to_string(),
        client_data_hash,
        user_handle,
        exclude,
        expires_at_ms,
    })
}

/// The attribution an enrollment ceremony carries, rechecked against the
/// instant the registration was issued: the operator's device-owner
/// verification must have been fresh then, which the shared deadline bounds.
fn original_authorization(
    scope: &SecurityKeyScope,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    registration_issued_at_ms: i64,
) -> Result<(), EnrollmentError> {
    require_device_owner(scope, principal, appearance, registration_issued_at_ms)
        .map_err(EnrollmentError::Authorization)
}

/// Record the native registration as a pending key and issue its possession
/// ceremony. Any failure ends the registration ceremony.
pub async fn stage_registration(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    registration: &Registration,
) -> Result<PossessionChallenge, EnrollmentError> {
    stage_at(db, scope, id, registration, system_clock()).await
}

async fn stage_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    registration: &Registration,
    clock: Clock,
) -> Result<PossessionChallenge, EnrollmentError> {
    let staged = stage_inner(db, scope, id, registration, clock.clone()).await;
    if staged.is_err() {
        // The transaction rolled back, so the ceremony is still open unless
        // it was never open; end it so the step cannot be retried.
        let _ = ceremonies::burn(db, scope, id, Burn::Failed, clock()).await;
    }
    staged
}

async fn stage_inner(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    registration: &Registration,
    clock: Clock,
) -> Result<PossessionChallenge, EnrollmentError> {
    let issued = open_ceremony(
        db,
        scope,
        id,
        CeremonyPurpose::EnrollmentRegistration,
        clock(),
    )
    .await?;
    let CeremonyContext::EnrollmentRegistration {
        label,
        principal,
        appearance,
        ..
    } = &issued.context
    else {
        return Err(EnrollmentError::Ceremony);
    };
    original_authorization(scope, principal, appearance, issued.created_at_ms)?;
    let label = SecurityKeyLabel::new(label).map_err(|_| EnrollmentError::Label)?;
    let (material, attestation) = checked_registration(registration)?;
    if store::protected_by_credential(db, scope, &registration.credential_id)
        .await?
        .is_some()
    {
        return Err(EnrollmentError::AlreadyEnrolled);
    }
    let key = NewSecurityKey {
        scope: scope.clone(),
        label,
        material,
        registration_counter: registration.counter,
        attestation,
        created_at_ms: 0,
    };
    let possession_id = CeremonyId::mint();
    let (scope_c, id_c, issued_c, possession_c) = (
        scope.clone(),
        id.clone(),
        issued.clone(),
        possession_id.clone(),
    );
    let (expires_at_ms, client_data_hash) = db
        .exclusive(move |conn| {
            let now = clock();
            let (scope, id, issued, mut key, possession_id) = (
                scope_c.clone(),
                id_c.clone(),
                issued_c.clone(),
                key.clone(),
                possession_c.clone(),
            );
            key.created_at_ms = now;
            Box::pin(async move {
                let consumed = ceremonies::consume_conn(
                    conn,
                    &scope,
                    &id,
                    CeremonyPurpose::EnrollmentRegistration,
                    now,
                )
                .await?;
                if consumed.context != issued.context
                    || consumed.expires_at_ms != issued.expires_at_ms
                {
                    return Err(DbError::internal("the enrollment ceremony changed"));
                }
                let key_id = match store::insert_pending_conn(conn, &key).await? {
                    PendingInsert::Inserted(key_id) => key_id,
                    PendingInsert::DuplicateCredential => {
                        return Err(DbError::internal("this security key is already enrolled"))
                    }
                };
                let CeremonyContext::EnrollmentRegistration {
                    principal,
                    appearance,
                    ..
                } = consumed.context
                else {
                    return Err(DbError::internal("the enrollment ceremony changed"));
                };
                let client_data_hash = possession_hash(&possession_id, &key_id);
                ceremonies::prepare_conn(
                    conn,
                    &NewCeremony {
                        id: possession_id,
                        scope: scope.clone(),
                        signer: CeremonySigner::SecurityKey,
                        context: CeremonyContext::EnrollmentPossession {
                            key_id: key_id.as_str().to_string(),
                            principal,
                            appearance,
                        },
                        client_data_hash,
                        created_at_ms: now,
                        // The original deadline: possession never extends it.
                        expires_at_ms: consumed.expires_at_ms,
                    },
                )
                .await?;
                Ok((consumed.expires_at_ms, client_data_hash))
            })
        })
        .await?;
    Ok(PossessionChallenge {
        ceremony_id: possession_id.as_str().to_string(),
        client_data_hash,
        credential_id: registration.credential_id.clone(),
        expires_at_ms,
    })
}

/// Verify possession and activate the key. Any failure ends the possession
/// ceremony and discards the pending key.
pub async fn finish_enrollment(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    assertion: &Assertion,
) -> Result<EnrolledKey, EnrollmentError> {
    finish_at(db, scope, id, assertion, system_clock()).await
}

async fn finish_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    assertion: &Assertion,
    clock: Clock,
) -> Result<EnrolledKey, EnrollmentError> {
    let pending = pending_key_of(db, scope, id).await;
    let finished = finish_inner(db, scope, id, assertion, clock.clone()).await;
    if finished.is_err() {
        let _ = ceremonies::burn(db, scope, id, Burn::Failed, clock()).await;
        if let Some(key_id) = pending {
            let _ = store::discard_pending(db, scope, &key_id).await;
        }
    }
    finished
}

/// The pending key an open possession ceremony names.
async fn pending_key_of(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
) -> Option<SecurityKeyId> {
    match ceremonies::get(db, scope, id).await.ok()?? {
        Ceremony {
            state: CeremonyState::Open,
            context: CeremonyContext::EnrollmentPossession { key_id, .. },
            ..
        } => SecurityKeyId::parse(&key_id),
        _ => None,
    }
}

async fn finish_inner(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    assertion: &Assertion,
    clock: Clock,
) -> Result<EnrolledKey, EnrollmentError> {
    let issued = open_ceremony(
        db,
        scope,
        id,
        CeremonyPurpose::EnrollmentPossession,
        clock(),
    )
    .await?;
    let CeremonyContext::EnrollmentPossession {
        key_id,
        principal,
        appearance,
    } = &issued.context
    else {
        return Err(EnrollmentError::Ceremony);
    };
    let key_id = SecurityKeyId::parse(key_id).ok_or(EnrollmentError::Ceremony)?;
    // Possession inherits the registration's deadline, which was issue plus
    // the full lifetime; the device-owner check must have been fresh then.
    original_authorization(
        scope,
        principal,
        appearance,
        issued.expires_at_ms - CEREMONY_LIFETIME_MS,
    )?;
    if issued.client_data_hash != possession_hash(id, &key_id) {
        return Err(EnrollmentError::Ceremony);
    }
    let key = {
        let (scope, key_id) = (scope.clone(), key_id.clone());
        db.read(move |conn| {
            let (scope, key_id) = (scope.clone(), key_id.clone());
            Box::pin(async move { store::protected_conn(conn, &scope, &key_id).await })
        })
        .await?
    };
    let Some(key) = key.filter(|key| key.state == SecurityKeyState::Pending) else {
        return Err(EnrollmentError::Ceremony);
    };
    let checked = verifier::verify(
        &key.credential_id,
        &key.public_key,
        key.algorithm(),
        &issued.client_data_hash,
        assertion,
    )
    .map_err(EnrollmentError::Possession)?;
    verifier::check_counter(key.sign_count, checked.counter())
        .map_err(EnrollmentError::Possession)?;

    let (scope_c, id_c, issued_c, key_c) =
        (scope.clone(), id.clone(), issued.clone(), key_id.clone());
    db.exclusive(move |conn| {
        let now = clock();
        let (scope, id, issued, key_id) = (
            scope_c.clone(),
            id_c.clone(),
            issued_c.clone(),
            key_c.clone(),
        );
        Box::pin(async move {
            let consumed = ceremonies::consume_conn(
                conn,
                &scope,
                &id,
                CeremonyPurpose::EnrollmentPossession,
                now,
            )
            .await?;
            if consumed.context != issued.context
                || consumed.client_data_hash != issued.client_data_hash
            {
                return Err(DbError::internal("the enrollment ceremony changed"));
            }
            let CeremonyContext::EnrollmentPossession {
                principal,
                appearance,
                ..
            } = consumed.context
            else {
                return Err(DbError::internal("the enrollment ceremony changed"));
            };
            match store::activate_conn(
                conn,
                &scope,
                &key_id,
                checked.counter(),
                &principal,
                &appearance,
                now,
            )
            .await?
            {
                Activation::Activated(event) => {
                    let key = store::summary_conn(conn, &scope, &key_id)
                        .await?
                        .ok_or_else(|| DbError::internal("the enrolled key is missing"))?;
                    Ok(EnrolledKey { key, event })
                }
                Activation::NotPending => {
                    Err(DbError::internal("the security key is no longer pending"))
                }
                Activation::CounterNotAbove { .. } => Err(DbError::internal(
                    "the security-key signature counter did not advance",
                )),
            }
        })
    })
    .await
    .map_err(EnrollmentError::from)
}

/// End an enrollment at either step without its effect, discarding a pending
/// key. False when the ceremony was not an open enrollment step in the scope.
pub async fn cancel_enrollment(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
) -> Result<bool, EnrollmentError> {
    let Some(ceremony) = ceremonies::get(db, scope, id).await? else {
        return Ok(false);
    };
    let pending = match &ceremony.context {
        CeremonyContext::EnrollmentRegistration { .. } => None,
        CeremonyContext::EnrollmentPossession { key_id, .. } => SecurityKeyId::parse(key_id),
        CeremonyContext::OperatorAct { .. }
        | CeremonyContext::OperatorRequest(_)
        | CeremonyContext::SecretSlotSupply(_)
        | CeremonyContext::SecretStore(_)
        | CeremonyContext::MacKeyEnrollment { .. } => return Ok(false),
    };
    let burned = ceremonies::burn(db, scope, id, Burn::Cancelled, system_clock()()).await?;
    if burned {
        if let Some(key_id) = pending {
            store::discard_pending(db, scope, &key_id).await?;
        }
    }
    Ok(burned)
}

#[cfg(test)]
mod tests;
