//! Trusted key management. The invoke boundary proves the desktop credential;
//! these checks keep a key proof from managing its own enrollment or revocation.

use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalRef, VerificationMethod, VerificationStatus,
};
use cairn_db::storage::security_keys::{
    self as store, SecurityKeyEvent, SecurityKeyId, SecurityKeyScope,
};
use cairn_db::storage::LocalDb;

use super::local_verification;

/// Internal assertion of the Mac's own verification for managing security
/// keys, not a signature verifier: a device-owner check (only a verified
/// desktop-credential invoke may construct one, and the choke point decides
/// whether it may stand), or a signature by this Mac's enrolled key that its
/// ceremony already verified. A security key never vouches for managing
/// security keys. Both must be fresh at `now_ms`.
pub(crate) fn require_device_owner(
    scope: &SecurityKeyScope,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now_ms: i64,
) -> Result<(), String> {
    crate::operator_requests::validate_operator(principal, appearance)?;
    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    let method = verification.method();
    let credential = verification.credential_ref();
    let credential_fits = match method {
        VerificationMethod::DeviceOwnerAuthentication => {
            credential.map(|reference| reference.as_str()) == Some(scope.credential_scope())
        }
        VerificationMethod::MacSecureEnclaveUserPresence => {
            credential.is_some_and(|reference| reference.is_mac_key())
        }
        _ => false,
    };
    if evidence.transport != AppearanceTransport::AuthenticatedDesktop
        || !cairn_common::operator_floor::Evidence::DeviceOwner.admits(method)
        || verification.status() != VerificationStatus::Verified
        || !credential_fits
        || !appearance.delegation().is_empty()
        || appearance.terminal_represented().is_some()
        || !cairn_common::identity::local_verification_is_fresh(verification.verified_at(), now_ms)
    {
        return Err(
            "Security key management requires a fresh Touch ID or Mac password check, or this Mac's enrolled key, in the desktop app"
                .into(),
        );
    }
    Ok(())
}

/// Whether `appearance` is a device-owner timestamp, which the choke point
/// must also admit; a Mac key signature was verified by its ceremony.
pub(crate) fn is_timestamp(appearance: &AppearanceSnapshot) -> bool {
    appearance.evidence().verification.method() == VerificationMethod::DeviceOwnerAuthentication
}

/// Revocation needs no connected key. The transaction rechecks freshness and
/// the device-owner choke point, and journals the act alongside the state
/// transition. Answers with the removal's journal entry; a key already revoked
/// answers with the entry of the removal that revoked it.
pub async fn revoke(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<SecurityKeyEvent, String> {
    require_device_owner(
        scope,
        principal,
        appearance,
        chrono::Utc::now().timestamp_millis(),
    )?;
    if id.is_mac_key() {
        return Err("Remove this Mac's key from its own row; it is not a security key".into());
    }
    let scope = scope.clone();
    let id = id.clone();
    let principal = principal.clone();
    let appearance = appearance.clone();
    let outcome = db
        .exclusive(move |conn| {
            let (scope, id, principal, appearance) = (
                scope.clone(),
                id.clone(),
                principal.clone(),
                appearance.clone(),
            );
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp_millis();
                require_device_owner(&scope, &principal, &appearance, now)
                    .map_err(cairn_db::storage::DbError::internal)?;
                if is_timestamp(&appearance) {
                    local_verification::device_owner_admissible_conn(conn, &scope, now, None)
                        .await?
                        .map_err(cairn_db::storage::DbError::internal)?;
                }
                store::revoke_conn(conn, &scope, &id, &principal, &appearance, now).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        store::Revocation::Revoked(entry) | store::Revocation::AlreadyRevoked(entry) => Ok(entry),
        store::Revocation::NotActive => Err("No active security key matches this record".into()),
    }
}
