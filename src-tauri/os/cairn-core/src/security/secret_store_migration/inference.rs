use cairn_secret_store::{
    Family, LegacyEntry, LegacyRead, LegacySource, Listing, Moved, Target, Unavailable, Via,
};

use super::items::{entry_id, item_of, InstallationId, ItemRead, Items};
use crate::orchestrator::inference_keys::{label, locator, slot};
use crate::security::broker::store::from_installation;

// WHY: a source of its own: the credentials source records itself done once and never lists
// again, so a family added to it later would stay in the keychain.
pub(super) struct InferenceKeySource {
    pub(super) env: String,
    pub(super) copies: bool,
    pub(super) items: Box<dyn Items>,
    pub(super) installation_id: InstallationId,
}

impl InferenceKeySource {
    #[cfg(not(any(test, feature = "test-utils")))]
    pub(super) fn system(env: &str, copies: bool) -> Self {
        Self {
            env: env.to_string(),
            copies,
            items: Box::new(super::items::SystemItems),
            installation_id: Box::new(crate::security::broker::slot::installation_id),
        }
    }
}

impl LegacySource for InferenceKeySource {
    fn name(&self) -> &'static str {
        "inference-keychain"
    }

    fn families(&self) -> &'static [Family] {
        &[Family::Inference]
    }

    fn keeps_originals(&self) -> bool {
        self.copies
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        let Some(items) = self.items.list().map_err(Unavailable::new)? else {
            return Ok(Listing::NoStore);
        };
        let service = format!("computer.cairn.inference-deployment.{}", self.env);
        Ok(Listing::Entries(
            items
                .into_iter()
                .filter(|item| item.service == service)
                .map(|item| LegacyEntry {
                    id: entry_id(&item),
                    label: label(&item.account),
                    targets: locator(&item.account)
                        .map(Target::Slot)
                        .into_iter()
                        .collect(),
                    unresolved: None,
                })
                .collect(),
        ))
    }

    fn read(&self, entry: &LegacyEntry) -> LegacyRead {
        let item = item_of(entry);
        let provenance = match (self.installation_id)() {
            Ok(id) => from_installation(id, Via::Migration),
            Err(error) => return LegacyRead::Unavailable(error),
        };
        match self.items.read(&item) {
            ItemRead::Value(raw) => match slot(&item.account, raw, provenance) {
                Ok(write) => LegacyRead::Value {
                    slots: vec![write],
                    groups: Vec::new(),
                },
                Err(error) => LegacyRead::Unavailable(error),
            },
            ItemRead::Gone => LegacyRead::Gone,
            // WHY: Cairn minted it, so nobody could enter it again; the next start mints another.
            ItemRead::NotText => {
                LegacyRead::Discard("an inference deployment key that is not text")
            }
            ItemRead::Unavailable(reason) => LegacyRead::Unavailable(reason.to_string()),
        }
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        moved
            .iter()
            .map(|moved| self.items.delete(&item_of(&moved.entry)))
            .collect()
    }
}
