//! The on-disk layout of `secrets.sealed`, and the canonical encodings sealed
//! into it as associated data.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::model::{
    Family, Locator, MigrationState, Provenance, Scope, SecretRef, SlotKind, SlotMeta, SlotState,
};

pub(crate) const FORMAT: &str = "cairn-secret-store";
pub(crate) const VERSION: u32 = 1;
const HEADER: &str = "# Cairn secret store. Sealed; do not edit. Requires a Cairn build that knows format cairn-secret-store v1.\n";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct StoreFile {
    pub format: String,
    pub version: u32,
    /// Derived from the data key; names which key sealed this file.
    pub key_id: String,
    /// Bumped on every write.
    pub epoch: u64,
    #[serde(default)]
    pub migrations: BTreeMap<String, MigrationState>,
    /// Legacy entries a migration could not yet remove, by non-secret name.
    #[serde(default)]
    pub cleanup_pending: Vec<CleanupEntry>,
    /// Witness-group generations. Never deleted, so a generation is never
    /// reused for a group.
    #[serde(default)]
    pub groups: Vec<GroupRecord>,
    #[serde(default)]
    pub slots: Vec<SlotRecord>,
    /// Base64 nonce and tag over the canonical encoding of everything above.
    pub manifest: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CleanupEntry {
    pub source: String,
    pub entry: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct GroupRecord {
    pub group: String,
    pub generation: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SlotRecord {
    #[serde(rename = "ref")]
    pub slot_ref: SecretRef,
    pub family: Family,
    pub scope: Scope,
    pub owner: String,
    pub field: String,
    pub kind: SlotKind,
    pub generation: u64,
    pub state: SlotState,
    pub label: String,
    pub provenance: Provenance,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    /// Base64 nonce, ciphertext and tag. Absent for an unrecoverable slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<String>,
}

impl SlotRecord {
    pub fn locator(&self) -> Locator {
        Locator {
            family: self.family,
            scope: self.scope.clone(),
            owner: self.owner.clone(),
            field: self.field.clone(),
        }
    }

    pub fn is_at(&self, locator: &Locator) -> bool {
        self.family == locator.family
            && self.scope == locator.scope
            && self.owner == locator.owner
            && self.field == locator.field
    }

    pub fn meta(&self) -> SlotMeta {
        SlotMeta {
            slot_ref: self.slot_ref.clone(),
            locator: self.locator(),
            kind: self.kind,
            state: self.state,
            generation: self.generation,
            label: self.label.clone(),
            provenance: self.provenance.clone(),
            audience: self.audience.clone(),
        }
    }
}

impl StoreFile {
    pub fn empty(key_id: &str) -> Self {
        Self {
            format: FORMAT.into(),
            version: VERSION,
            key_id: key_id.into(),
            epoch: 0,
            migrations: BTreeMap::new(),
            cleanup_pending: Vec::new(),
            groups: Vec::new(),
            slots: Vec::new(),
            manifest: String::new(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ManifestView<'a> {
    format: &'a str,
    version: u32,
    key_id: &'a str,
    epoch: u64,
    migrations: &'a BTreeMap<String, MigrationState>,
    cleanup_pending: &'a [CleanupEntry],
    groups: &'a [GroupRecord],
    slots: &'a [SlotRecord],
}

/// The associated data the manifest tag covers: every field but the tag.
pub(crate) fn manifest_aad(file: &StoreFile) -> Vec<u8> {
    serde_json::to_vec(&ManifestView {
        format: &file.format,
        version: file.version,
        key_id: &file.key_id,
        epoch: file.epoch,
        migrations: &file.migrations,
        cleanup_pending: &file.cleanup_pending,
        groups: &file.groups,
        slots: &file.slots,
    })
    .expect("the manifest view always serializes")
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ValueAad<'a> {
    version: u32,
    key_id: &'a str,
    slot_ref: &'a str,
    family: Family,
    scope: &'a Scope,
    owner: &'a str,
    field: &'a str,
    kind: SlotKind,
    generation: u64,
}

/// The associated data one value is sealed under: the slot's identity, so a
/// ciphertext moved to another slot, or kept across a rotation, fails to open.
pub(crate) fn value_aad(key_id: &str, slot: &SlotRecord) -> Vec<u8> {
    serde_json::to_vec(&ValueAad {
        version: VERSION,
        key_id,
        slot_ref: slot.slot_ref.as_str(),
        family: slot.family,
        scope: &slot.scope,
        owner: &slot.owner,
        field: &slot.field,
        kind: slot.kind,
        generation: slot.generation,
    })
    .expect("the value associated data always serializes")
}

pub(crate) fn render(file: &StoreFile) -> Result<String, String> {
    let body = serde_yaml::to_string(file).map_err(|error| error.to_string())?;
    Ok(format!("{HEADER}{body}"))
}

/// Only the identifying fields, read leniently, so an unknown format or a
/// newer version is reported as that rather than as a parse failure.
#[derive(Deserialize)]
struct Probe {
    format: Option<String>,
    version: Option<u32>,
}

pub(crate) fn parse(text: &str) -> Result<StoreFile, String> {
    let probe: Probe =
        serde_yaml::from_str(text).map_err(|_| "it is not a secret store file".to_string())?;
    if probe.format.as_deref() != Some(FORMAT) {
        return Err("it is not a secret store file".into());
    }
    let version = probe.version.ok_or("it has no format version")?;
    if version != VERSION {
        return Err(format!(
            "it is format version {version}, which this build does not know; a newer Cairn wrote it"
        ));
    }
    // The error text of a strict parse can quote the offending line, and a
    // line can be sealed ciphertext; the detail is not worth that risk.
    let file: StoreFile =
        serde_yaml::from_str(text).map_err(|_| "its layout does not parse".to_string())?;
    check_unique(&file)?;
    Ok(file)
}

fn check_unique(file: &StoreFile) -> Result<(), String> {
    for (index, slot) in file.slots.iter().enumerate() {
        let later = &file.slots[index + 1..];
        if later.iter().any(|other| other.slot_ref == slot.slot_ref) {
            return Err("two slots share one ref".into());
        }
        if later.iter().any(|other| other.is_at(&slot.locator())) {
            return Err("two slots share one locator".into());
        }
        if slot.state == SlotState::Present && slot.sealed.is_none() {
            return Err("a present slot has no sealed value".into());
        }
    }
    Ok(())
}
