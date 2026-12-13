//! Trusted key management. The invoke boundary proves the desktop credential;
//! these checks keep a key proof from managing its own enrollment or revocation.

use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalRef, VerificationStatus,
};
use cairn_db::storage::security_keys::{
    self as store, SecurityKeyEvent, SecurityKeyId, SecurityKeyScope,
};
use cairn_db::storage::LocalDb;

/// Internal assertion of a native LA result, not a signature verifier. Only a
/// verified desktop-credential invoke may construct the supplied appearance.
pub(crate) fn require_device_owner(
    scope: &SecurityKeyScope,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now_ms: i64,
) -> Result<(), String> {
    crate::operator_requests::validate_operator(principal, appearance)?;
    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    if evidence.transport != AppearanceTransport::AuthenticatedDesktop
        || !cairn_common::operator_floor::Evidence::DeviceOwnerOnly.admits(verification.method())
        || verification.status() != VerificationStatus::Verified
        || verification
            .credential_ref()
            .map(|reference| reference.as_str())
            != Some(scope.credential_scope())
        || !appearance.delegation().is_empty()
        || appearance.terminal_represented().is_some()
        || !cairn_common::identity::local_verification_is_fresh(verification.verified_at(), now_ms)
    {
        return Err(
            "Security key management requires a fresh Touch ID or Mac password check in the desktop app"
                .into(),
        );
    }
    Ok(())
}

/// Revocation needs no connected key. The transaction rechecks freshness and
/// journals the direct device-owner act alongside the state transition. Answers
/// with the removal's journal entry; a key already revoked answers with the
/// entry of the removal that revoked it.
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
