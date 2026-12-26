use std::sync::Arc;

use cairn_common::secret_store_backup_index::MAX_BACKUP_BYTES;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::escrow::EscrowRecord;
use crate::format::StoreFile;
use crate::restore::RestoreRefusal;
use crate::seal::Keys;

const MARKER: &[u8] = b"# Cairn secret store backup envelope\n";
const FORMAT: &str = "cairn-secret-store-backup";
const VERSION: u32 = 1;
const MAX_INNER_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Header {
    format: String,
    version: u32,
    pub key_id: String,
    epoch: u64,
    written_at: Option<i64>,
    pub escrow: Vec<EscrowRecord>,
}

impl Header {
    fn for_file(file: &StoreFile) -> Self {
        Self {
            format: FORMAT.into(),
            version: VERSION,
            key_id: file.key_id.clone(),
            epoch: file.epoch,
            written_at: file.written_at,
            escrow: file.escrow.clone(),
        }
    }

    fn aad(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("backup headers always serialize")
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Envelope {
    pub header: Header,
    ciphertext: String,
}

impl Envelope {
    pub fn parse(bytes: &[u8]) -> Result<Option<Self>, RestoreRefusal> {
        let Some(document) = bytes.strip_prefix(MARKER) else {
            return Ok(None);
        };
        if bytes.len() as u64 > MAX_BACKUP_BYTES {
            return Err(RestoreRefusal::Corrupt(
                "the backup envelope is too large".into(),
            ));
        }
        #[derive(Deserialize)]
        struct HeaderVersion {
            format: String,
            version: u32,
        }
        #[derive(Deserialize)]
        struct EnvelopeVersion {
            header: HeaderVersion,
        }
        let version: EnvelopeVersion = serde_json::from_slice(document)
            .map_err(|_| RestoreRefusal::Corrupt("the backup envelope does not parse".into()))?;
        if version.header.format != FORMAT {
            return Err(RestoreRefusal::NotAStore);
        }
        if version.header.version != VERSION {
            return Err(RestoreRefusal::UnknownVersion {
                version: version.header.version,
            });
        }
        serde_json::from_slice(document)
            .map(Some)
            .map_err(|_| RestoreRefusal::Corrupt("the backup envelope does not parse".into()))
    }

    pub fn open(&self, keys: &Keys) -> Result<Zeroizing<Vec<u8>>, RestoreRefusal> {
        if keys.key_id == self.header.key_id {
            if let Some(bytes) = keys.open_backup_envelope(&self.header.aad(), &self.ciphertext) {
                if bytes.len() <= MAX_INNER_BYTES {
                    return Ok(bytes);
                }
            }
        }
        Err(RestoreRefusal::Corrupt(
            "the backup envelope does not authenticate".into(),
        ))
    }

    pub fn check_inner(&self, file: &StoreFile) -> Result<(), RestoreRefusal> {
        if self.header != Header::for_file(file) {
            return Err(RestoreRefusal::Corrupt(
                "the sealed store inside the envelope does not match its header".into(),
            ));
        }
        Ok(())
    }
}

pub struct BackupSnapshot {
    bytes: Zeroizing<Vec<u8>>,
    header: Header,
    keys: Arc<Keys>,
}

impl BackupSnapshot {
    pub(crate) fn new(bytes: Vec<u8>, file: &StoreFile, keys: Arc<Keys>) -> Self {
        Self {
            bytes: Zeroizing::new(bytes),
            header: Header::for_file(file),
            keys,
        }
    }

    pub fn envelope(&self) -> Result<Vec<u8>, RestoreRefusal> {
        if self.bytes.len() > MAX_INNER_BYTES {
            return Err(RestoreRefusal::Unavailable(
                "the sealed store is too large to back up".into(),
            ));
        }
        let envelope = Envelope {
            header: self.header.clone(),
            ciphertext: self
                .keys
                .seal_backup_envelope(&self.header.aad(), &self.bytes),
        };
        let mut bytes = MARKER.to_vec();
        serde_json::to_writer(&mut bytes, &envelope).map_err(|_| {
            RestoreRefusal::Unavailable("the backup envelope could not be encoded".into())
        })?;
        if bytes.len() as u64 > MAX_BACKUP_BYTES {
            return Err(RestoreRefusal::Unavailable(
                "the backup envelope is too large".into(),
            ));
        }
        Ok(bytes)
    }

    pub fn matches_envelope(&self, bytes: &[u8]) -> bool {
        Envelope::parse(bytes)
            .ok()
            .flatten()
            .is_some_and(|envelope| {
                envelope.header == self.header
                    && envelope
                        .open(&self.keys)
                        .is_ok_and(|opened| *opened == *self.bytes)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::custody::MemoryCustody;
    use crate::restore::{open_backup, RestoreOptions, Unlock};
    use crate::restore_tests::source;
    use crate::{
        Family, Locator, Scope, SealedFileStore, SecretBackend, SlotKind, SlotValue, SlotWrite,
        DEFAULT_DEADLINE,
    };

    fn encode(envelope: &impl Serialize) -> Vec<u8> {
        let mut bytes = MARKER.to_vec();
        serde_json::to_writer(&mut bytes, envelope).unwrap();
        bytes
    }

    #[test]
    fn scheduled_backup_hides_slot_metadata_and_restores_on_a_fresh_install() {
        let (source_home, target_home) =
            (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (store, code, _) = source(source_home.path(), Arc::new(MemoryCustody::new()));
        let initial = Locator::new(Family::Mcp, Scope::Workspace, "linear", "KEY").unwrap();
        let provenance = store.lookup(&initial).unwrap().unwrap().provenance;
        let slot = |owner| {
            Locator::new(
                Family::Mcp,
                Scope::project("backup-privacy-project").unwrap(),
                owner,
                "PRIVATE_FIELD_7",
            )
            .unwrap()
        };
        let retained = slot("retained-backup-account");
        let deleted = slot("deleted-backup-account");
        for locator in [&retained, &deleted] {
            store
                .put(
                    SlotWrite {
                        locator: locator.clone(),
                        kind: SlotKind::Secret,
                        label: "backup private slot label".into(),
                        provenance: provenance.clone(),
                        audience: Some("https://backup-privacy.example.test".into()),
                        value: SlotValue::single(
                            "value",
                            Zeroizing::new("fixture-private-value".into()),
                        ),
                    },
                    &[],
                )
                .unwrap();
        }
        store.delete(&deleted, &[]).unwrap();
        let raw = store.snapshot_bytes().unwrap();
        let (snapshot, status) = store.snapshot_for_backup().unwrap();
        let envelope = snapshot.envelope().unwrap();
        assert!(snapshot.matches_envelope(&envelope));
        let retry = snapshot.envelope().unwrap();
        assert_ne!(envelope, retry);
        assert!(snapshot.matches_envelope(&retry));
        assert!(!snapshot.matches_envelope(&raw));

        for marker in [
            "dev_test",
            "backup-privacy-project",
            "retained-backup-account",
            "deleted-backup-account",
            "PRIVATE_FIELD_7",
            "backup private slot label",
            "backup-privacy.example.test",
        ] {
            assert!(
                raw.windows(marker.len())
                    .any(|slice| slice == marker.as_bytes()),
                "{marker}"
            );
            assert!(
                !envelope
                    .windows(marker.len())
                    .any(|slice| slice == marker.as_bytes()),
                "{marker}"
            );
        }
        for marker in [
            "dev_issuer_only_8f3k2q",
            "fixture-private-value",
            code.as_str(),
        ] {
            assert!(!envelope
                .windows(marker.len())
                .any(|slice| slice == marker.as_bytes()));
        }
        assert_eq!(store.snapshot_bytes().unwrap(), raw);
        assert_eq!(store.escrow_status().unwrap(), status);

        let verified = open_backup(&envelope, &Unlock::recovery_code(&code).unwrap()).unwrap();
        assert_eq!(verified.key_id(), status.key_id);
        assert_eq!(verified.epoch(), status.epoch);
        assert_eq!(verified.written_at(), status.written_at);
        let fresh = SealedFileStore::open(
            target_home.path().to_path_buf(),
            Arc::new(MemoryCustody::new()),
            DEFAULT_DEADLINE,
        );
        fresh.restore(verified, RestoreOptions::default()).unwrap();
        assert_eq!(
            fresh.lookup(&retained).unwrap().unwrap().provenance,
            provenance
        );
        assert!(fresh.lookup(&deleted).unwrap().is_none());
    }

    #[test]
    fn every_changed_header_field_and_an_authenticated_mismatched_inner_store_are_refused() {
        let home = tempfile::tempdir().unwrap();
        let (store, code, _) = source(home.path(), Arc::new(MemoryCustody::new()));
        let unlock = Unlock::recovery_code(&code).unwrap();
        let (snapshot, _) = store.snapshot_for_backup().unwrap();
        let bytes = snapshot.envelope().unwrap();
        let doc: serde_json::Value =
            serde_json::from_slice(bytes.strip_prefix(MARKER).unwrap()).unwrap();
        for (field, replacement) in [
            ("format", serde_json::json!("other-format")),
            (
                "keyId",
                serde_json::json!("k_00000000000000000000000000000000"),
            ),
            ("epoch", serde_json::json!(0)),
            ("writtenAt", serde_json::json!(1)),
            ("escrow", serde_json::json!([])),
        ] {
            let mut changed = doc.clone();
            changed["header"][field] = replacement;
            let changed = encode(&changed);
            assert!(open_backup(&changed, &unlock).is_err(), "{field}");
            assert!(!snapshot.matches_envelope(&changed), "{field}");
        }
        let mut changed_escrow = doc.clone();
        changed_escrow["header"]["escrow"][0]["issuedAt"] = serde_json::json!(1);
        assert!(matches!(
            open_backup(&encode(&changed_escrow), &unlock),
            Err(RestoreRefusal::Corrupt(_))
        ));

        let mut unknown = doc;
        unknown["header"]["version"] = serde_json::json!(99);
        let unknown = open_backup(&encode(&unknown), &unlock).unwrap_err();
        assert_eq!(unknown, RestoreRefusal::UnknownVersion { version: 99 });
        assert!(unknown.to_string().contains("Update Cairn"));

        let mut header = snapshot.header.clone();
        header.epoch += 1;
        let ciphertext = snapshot
            .keys
            .seal_backup_envelope(&header.aad(), &snapshot.bytes);
        let mismatched = encode(&Envelope { header, ciphertext });
        let refusal = open_backup(&mismatched, &unlock).unwrap_err();
        assert!(refusal.to_string().contains("does not match its header"));
        assert!(!snapshot.matches_envelope(&mismatched));
    }
}
