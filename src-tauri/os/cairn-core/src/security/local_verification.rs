//! The device-owner choke point: whether a device-owner check (Touch ID or the
//! Mac password, reported by the desktop as a bare `verifiedAtMs` timestamp)
//! may stand as local user verification in a scope right now.
//!
//! The runner cannot verify that check; nothing comes back from
//! LocalAuthentication. Once this Mac has an enrolled Secure Enclave key
//! (`mac_keys`), its signature is the runner-verifiable form of the same
//! prompt, so the timestamp is refused for as long as that key is active,
//! with exactly two named carve-outs:
//!
//! - [`CarveOut::FirstMacKeyEnrollment`]: enrolling the first Mac key in a
//!   scope with no active Mac key and no active security key. With a
//!   security key active, the enrollment must be that key's signature
//!   instead. The enrollment is journaled as unvouched and announced.
//! - [`CarveOut::ForcedRemovalRequest`]: requesting the forced removal of a
//!   Mac key whose holder can no longer sign. It takes effect only after the
//!   runner-held cooldown (`mac_keys::FORCED_REMOVAL_COOLDOWN_MS`) and is
//!   announced; a signature cancels it.
//!
//! Nothing else admits a timestamp while a Mac key is active, including
//! during a forced-removal cooldown. Signed paths (a Mac key or a security
//! key) never consult this module, so they keep working during the
//! cooldown. Every check first settles forced removals the runner's clock
//! says are due, so a completed removal reopens the timestamp path on time.

use cairn_common::identity::{AppearanceSnapshot, VerificationMethod};
use cairn_db::storage::mac_keys::{self, ScopeSigners};
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_db::storage::{DbResult, LocalDb, TrackedConnection};

use crate::orchestrator::Orchestrator;

/// The only acts a device-owner timestamp may authorize while it would
/// otherwise be refused, or that need a narrower rule than the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CarveOut {
    FirstMacKeyEnrollment,
    ForcedRemovalRequest,
}

/// Why a timestamp is refused while this Mac's key is active.
pub const MAC_KEY_ACTIVE_REFUSAL: &str = "This Mac has an enrolled key, so Touch ID or the Mac password alone is not accepted; approve with this Mac's key or an enrolled security key";

/// The desktop operator credential's scope on this installation: the one
/// every key, ceremony and device-owner check of this runner belongs to.
pub fn operator_scope(orch: &Orchestrator) -> Result<SecurityKeyScope, String> {
    SecurityKeyScope::new(
        orch.anon_device_manager.device_id(),
        super::security_key_acts::DESKTOP_OPERATOR_CREDENTIAL_REF,
    )
    .map_err(|error| error.to_string())
}

fn decide(signers: &ScopeSigners, carve_out: Option<CarveOut>) -> Result<(), String> {
    match carve_out {
        Some(CarveOut::ForcedRemovalRequest) => Ok(()),
        Some(CarveOut::FirstMacKeyEnrollment) if signers.mac_key.is_some() => {
            Err("This Mac already has an enrolled key; remove it before enrolling another".into())
        }
        Some(CarveOut::FirstMacKeyEnrollment) if signers.security_key_active => Err(
            "A security key is enrolled, so enrolling this Mac's key needs that security key's approval, not Touch ID or the Mac password alone"
                .into(),
        ),
        Some(CarveOut::FirstMacKeyEnrollment) => Ok(()),
        None if signers.mac_key.is_some() => Err(MAC_KEY_ACTIVE_REFUSAL.into()),
        None => Ok(()),
    }
}

/// Whether a device-owner timestamp may stand in `scope` at the runner's
/// `now`, after settling due forced removals. See the module docs for the
/// two carve-outs.
pub async fn device_owner_admissible(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now: i64,
    carve_out: Option<CarveOut>,
) -> Result<(), String> {
    let signers = mac_keys::signers(db, scope, now)
        .await
        .map_err(|error| error.to_string())?;
    decide(&signers, carve_out)
}

/// [`device_owner_admissible`] inside the caller's transaction, so the check
/// and the effect it admits commit together.
pub async fn device_owner_admissible_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    now: i64,
    carve_out: Option<CarveOut>,
) -> DbResult<Result<(), String>> {
    let signers = mac_keys::signers_conn(conn, scope, now).await?;
    Ok(decide(&signers, carve_out))
}

/// The choke point applied to an appearance an effect is about to rely on:
/// a device-owner appearance must be admissible now; any other method passes
/// through untouched (a key's signature was verified by its own ceremony).
pub async fn admit_appearance(
    orch: &Orchestrator,
    appearance: &AppearanceSnapshot,
    carve_out: Option<CarveOut>,
) -> Result<(), String> {
    if appearance.evidence().verification.method() != VerificationMethod::DeviceOwnerAuthentication
    {
        return Ok(());
    }
    device_owner_admissible(
        &orch.db.local,
        &operator_scope(orch)?,
        chrono::Utc::now().timestamp_millis(),
        carve_out,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signers(mac_key: bool, security_key_active: bool) -> ScopeSigners {
        use cairn_db::storage::mac_keys::{MacEnclaveKind, MacKeySummary};
        use cairn_db::storage::security_keys::{SecurityKeyId, SecurityKeyLabel, SecurityKeyState};
        ScopeSigners {
            mac_key: mac_key.then(|| MacKeySummary {
                kind: MacEnclaveKind::MacEnclave,
                id: SecurityKeyId::mint_mac(),
                label: SecurityKeyLabel::new("This Mac").unwrap(),
                state: SecurityKeyState::Active,
                vouched: false,
                created_at_ms: 1,
                revoked_at_ms: None,
                last_used_at_ms: None,
                forced_removal: None,
            }),
            security_key_active,
        }
    }

    #[test]
    fn only_the_two_named_carve_outs_admit_a_timestamp_beside_an_active_mac_key() {
        use CarveOut::*;
        for fido in [false, true] {
            assert!(decide(&signers(false, fido), None).is_ok());
            assert_eq!(
                decide(&signers(true, fido), None),
                Err(MAC_KEY_ACTIVE_REFUSAL.into())
            );
            assert!(decide(&signers(true, fido), Some(ForcedRemovalRequest)).is_ok());
            assert!(decide(&signers(true, fido), Some(FirstMacKeyEnrollment)).is_err());
        }
        assert!(decide(&signers(false, false), Some(FirstMacKeyEnrollment)).is_ok());
        assert!(decide(&signers(false, true), Some(FirstMacKeyEnrollment)).is_err());
    }
}
