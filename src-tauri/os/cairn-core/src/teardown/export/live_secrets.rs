use cairn_common::workspace_teardown::{ExportError, SecretLocator};
use cairn_secret_store::{Family, SlotMeta};

use crate::credentials::ProviderMetadata;
use crate::orchestrator::Orchestrator;

use super::scrub::ExportScrubSeed;

pub(super) async fn collect(
    orch: &Orchestrator,
    seed: ExportScrubSeed,
) -> Result<ExportScrubSeed, ExportError> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        let mut seed = seed;
        let metadata = crate::credentials::store::read_provider_metadata(orch.config_dir_path())
            .map_err(|_| ExportError::scrub())?;
        crate::callback::auth::visit_stored_operator_secret(orch.config_dir_path(), |value| {
            seed.add_credential(&SecretLocator::OperatorSecret, value)
        })?;
        crate::security::secret_store::visit_export_secrets(
            orch.config_dir_path(),
            |slot, value| seed.add_credential(&locate(metadata.as_ref(), slot), value),
        )?;
        Ok::<_, ExportError>(seed)
    })
    .await
    .map_err(|_| ExportError::scrub())?
}

// WHY: a slot keeps the label it was sealed with, so only the account row has the current name.
fn locate(metadata: Option<&ProviderMetadata>, slot: &SlotMeta) -> SecretLocator {
    let account = metadata
        .filter(|_| slot.locator.family == Family::Provider)
        .and_then(|metadata| {
            metadata
                .accounts
                .iter()
                .find(|account| account.id == slot.locator.owner)
        });
    match account {
        Some(account) => SecretLocator::ProviderAccount {
            label: account.label.clone(),
        },
        None => SecretLocator::SecretStoreSlot {
            slot: format!("{}/{}", slot.locator.owner, slot.locator.field),
        },
    }
}
