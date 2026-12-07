//! The on-disk layout of `secrets.sealed`, and the canonical encodings sealed
//! into it as associated data.
//!
//! # Versions
//!
//! v2 added the escrow records, `writtenAt` and the slot generation
//! high-water marks. A v1 file is read, verified under its own manifest view,
//! and upgraded in memory; the next write emits v2. A v1 build refuses a v2
//! file (version check, then `deny_unknown_fields`), which is intended: an old
//! build must never rewrite the file and silently drop its escrow.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::escrow::EscrowRecord;
use crate::model::{
    Family, Locator, MigrationState, Provenance, Scope, SecretRef, SlotKind, SlotMeta, SlotState,
};

pub(crate) const FORMAT: &str = "cairn-secret-store";
pub(crate) const VERSION: u32 = 2;
const V1: u32 = 1;
/// The version inside each value's associated data. Separate from the file
/// version: v2 did not change how a value is sealed, and bumping it would
/// make every value sealed under v1 unreadable.
const VALUE_AAD_VERSION: u32 = 1;
const HEADER: &str = "# Cairn secret store. Sealed; do not edit. Requires a Cairn build that knows format cairn-secret-store v2.\n";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct StoreFile {
    pub format: String,
    pub version: u32,
    /// Derived from the data key; names which key sealed this file.
    pub key_id: String,
    /// Bumped on every write.
    pub epoch: u64,
    /// Unix seconds of the last write. Absent in a file last written by v1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_at: Option<i64>,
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
    /// Copies of the data key, each wrapped for a second holder.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub escrow: Vec<EscrowRecord>,
    /// The highest generation each slot has ever had. Never deleted, so a
    /// restore can place every restored value above every generation a grant
    /// on this install could have bound.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slot_high_water: Vec<HighWater>,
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

/// One slot's highest generation, kept after the slot is deleted.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct HighWater {
    #[serde(rename = "ref")]
    pub slot_ref: SecretRef,
    pub family: Family,
    pub scope: Scope,
    pub owner: String,
    pub field: String,
    pub generation: u64,
}

impl HighWater {
    pub fn is_at(&self, locator: &Locator) -> bool {
        self.family == locator.family
            && self.scope == locator.scope
            && self.owner == locator.owner
            && self.field == locator.field
    }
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
            written_at: None,
            migrations: BTreeMap::new(),
            cleanup_pending: Vec::new(),
            groups: Vec::new(),
            slots: Vec::new(),
            escrow: Vec::new(),
            slot_high_water: Vec::new(),
            manifest: String::new(),
        }
    }

    /// Raise the high-water mark of `slot` to its generation.
    pub fn raise_high_water(&mut self, slot: &SlotRecord) {
        self.raise_mark(&HighWater {
            slot_ref: slot.slot_ref.clone(),
            family: slot.family,
            scope: slot.scope.clone(),
            owner: slot.owner.clone(),
            field: slot.field.clone(),
            generation: slot.generation,
        });
    }

    pub fn raise_mark(&mut self, raised: &HighWater) {
        match self
            .slot_high_water
            .iter_mut()
            .find(|mark| mark.slot_ref == raised.slot_ref)
        {
            Some(mark) => mark.generation = mark.generation.max(raised.generation),
            None => self.slot_high_water.push(raised.clone()),
        }
    }

    /// The highest generation this file has ever given the slot named by
    /// `slot_ref` or sitting at `locator`, present or deleted.
    pub fn highest_generation(&self, slot_ref: &SecretRef, locator: &Locator) -> u64 {
        let present = self
            .slots
            .iter()
            .filter(|slot| &slot.slot_ref == slot_ref || slot.is_at(locator))
            .map(|slot| slot.generation);
        let marks = self
            .slot_high_water
            .iter()
            .filter(|mark| &mark.slot_ref == slot_ref || mark.is_at(locator))
            .map(|mark| mark.generation);
        present.chain(marks).max().unwrap_or(0)
    }

    pub fn group_generation(&self, group: &str) -> u64 {
        self.groups
            .iter()
            .find(|record| record.group == group)
            .map_or(0, |record| record.generation)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ManifestV1<'a> {
    format: &'a str,
    version: u32,
    key_id: &'a str,
    epoch: u64,
    migrations: &'a BTreeMap<String, MigrationState>,
    cleanup_pending: &'a [CleanupEntry],
    groups: &'a [GroupRecord],
    slots: &'a [SlotRecord],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ManifestV2<'a> {
    format: &'a str,
    version: u32,
    key_id: &'a str,
    epoch: u64,
    written_at: Option<i64>,
    migrations: &'a BTreeMap<String, MigrationState>,
    cleanup_pending: &'a [CleanupEntry],
    groups: &'a [GroupRecord],
    slots: &'a [SlotRecord],
    escrow: &'a [EscrowRecord],
    slot_high_water: &'a [HighWater],
}

/// The associated data the manifest tag covers: every field but the tag, in
/// the view of the file's own version.
pub(crate) fn manifest_aad(file: &StoreFile) -> Vec<u8> {
    let encoded = if file.version == V1 {
        serde_json::to_vec(&ManifestV1 {
            format: &file.format,
            version: file.version,
            key_id: &file.key_id,
            epoch: file.epoch,
            migrations: &file.migrations,
            cleanup_pending: &file.cleanup_pending,
            groups: &file.groups,
            slots: &file.slots,
        })
    } else {
        serde_json::to_vec(&ManifestV2 {
            format: &file.format,
            version: file.version,
            key_id: &file.key_id,
            epoch: file.epoch,
            written_at: file.written_at,
            migrations: &file.migrations,
            cleanup_pending: &file.cleanup_pending,
            groups: &file.groups,
            slots: &file.slots,
            escrow: &file.escrow,
            slot_high_water: &file.slot_high_water,
        })
    };
    encoded.expect("the manifest view always serializes")
}

/// A file read at an older version becomes the current one in memory, once
/// its manifest has been checked under its own view. The next write emits it.
pub(crate) fn upgrade(file: &mut StoreFile) {
    file.version = VERSION;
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
        version: VALUE_AAD_VERSION,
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

/// Why text is not a store file this build can read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParseError {
    NotAStore,
    NoVersion,
    UnknownVersion(u32),
    Layout(&'static str),
}

impl ParseError {
    pub fn describe(&self) -> String {
        match self {
            Self::NotAStore => "it is not a secret store file".into(),
            Self::NoVersion => "it has no format version".into(),
            Self::UnknownVersion(version) => format!(
                "it is format version {version}, which this build does not know; a newer Cairn wrote it"
            ),
            Self::Layout(detail) => (*detail).into(),
        }
    }
}

pub(crate) fn parse(text: &str) -> Result<StoreFile, String> {
    parse_typed(text).map_err(|error| error.describe())
}

pub(crate) fn parse_typed(text: &str) -> Result<StoreFile, ParseError> {
    let probe: Probe = serde_yaml::from_str(text).map_err(|_| ParseError::NotAStore)?;
    if probe.format.as_deref() != Some(FORMAT) {
        return Err(ParseError::NotAStore);
    }
    let version = probe.version.ok_or(ParseError::NoVersion)?;
    if version != VERSION && version != V1 {
        return Err(ParseError::UnknownVersion(version));
    }
    // The error text of a strict parse can quote the offending line, and a
    // line can be sealed ciphertext; the detail is not worth that risk.
    let file: StoreFile =
        serde_yaml::from_str(text).map_err(|_| ParseError::Layout("its layout does not parse"))?;
    if file.version == V1
        && (file.written_at.is_some()
            || !file.escrow.is_empty()
            || !file.slot_high_water.is_empty())
    {
        return Err(ParseError::Layout("its layout does not parse"));
    }
    check_unique(&file).map_err(ParseError::Layout)?;
    Ok(file)
}

fn check_unique(file: &StoreFile) -> Result<(), &'static str> {
    for (index, slot) in file.slots.iter().enumerate() {
        let later = &file.slots[index + 1..];
        if later.iter().any(|other| other.slot_ref == slot.slot_ref) {
            return Err("two slots share one ref");
        }
        if later.iter().any(|other| other.is_at(&slot.locator())) {
            return Err("two slots share one locator");
        }
        if slot.state == SlotState::Present && slot.sealed.is_none() {
            return Err("a present slot has no sealed value");
        }
    }
    for (index, record) in file.escrow.iter().enumerate() {
        if file.escrow[index + 1..]
            .iter()
            .any(|other| other.kind() == record.kind())
        {
            return Err("two escrow records share one kind");
        }
    }
    Ok(())
}
