use cairn_common::installation_move::{BoxOffer, MoveBinding, SealedStore};
use cairn_secret_store::handoff::MovedStore;
use cairn_secret_store::{BackupSnapshot, EscrowStatus, SecretBackend, StoreState};

use super::secret_store::sealed;

pub fn store_has_recovery_code() -> Option<bool> {
    let store = sealed().ok()?;
    if store.state() != StoreState::Ready {
        return None;
    }
    let status = store.escrow_status().ok()?;
    Some(status.recovery_code.is_some())
}

pub fn describe_sealed_store() -> Result<SealedStore, String> {
    sealed()?
        .sealed_store()
        .map_err(|error| error.reason().to_string())
}

pub fn sealed_backup_copy() -> Result<(BackupSnapshot, EscrowStatus), String> {
    sealed()?
        .snapshot_for_backup()
        .map_err(|error| error.reason().to_string())
}

pub fn seal_approved_move(
    offer: &BoxOffer,
    approved_fingerprint: &str,
    binding: &MoveBinding,
    copied: &SealedStore,
) -> Result<MovedStore, String> {
    sealed()?
        .seal_for_move(offer, approved_fingerprint, binding, copied)
        .map_err(|refusal| refusal.to_string())
}
