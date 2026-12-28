use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::escrow::EscrowRecord;
use crate::model::{
    Family, Locator, MigrationState, Provenance, Scope, SecretRef, SlotKind, SlotMeta, SlotState,
};

pub(crate) const FORMAT: &str = "cairn-secret-store";
pub(crate) const VERSION: u32 = 3;
const V2: u32 = 2;
const V1: u32 = 1;
// WHY: separate from the file version: bumping it makes every value sealed
// under v1 unreadable.
const VALUE_AAD_VERSION: u32 = 1;
const HEADER: &str = "# Cairn secret store. Sealed; do not edit. Requires a Cairn build that knows format cairn-secret-store v3.\n";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct StoreFile {
    pub format: String,
    pub version: u32,
    pub key_id: String,
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_at: Option<i64>,
    #[serde(default)]
    pub migrations: BTreeMap<String, MigrationState>,
    #[serde(default)]
    pub cleanup_pending: Vec<CleanupEntry>,
    #[serde(default)]
    pub groups: Vec<GroupRecord>,
    #[serde(default)]
    pub slots: Vec<SlotRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub escrow: Vec<EscrowRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slot_high_water: Vec<HighWater>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted: Vec<DeletedRecord>,
    pub manifest: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DeletedRecord {
    pub source: String,
    pub family: Family,
    pub scope: Scope,
    pub owner: String,
    pub field: String,
}

impl DeletedRecord {
    pub fn new(source: &str, locator: &Locator) -> Self {
        Self {
            source: source.to_string(),
            family: locator.family,
            scope: locator.scope.clone(),
            owner: locator.owner.clone(),
            field: locator.field.clone(),
        }
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<String>,
}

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
            deleted: Vec::new(),
            manifest: String::new(),
        }
    }

    pub fn has_slot(&self, locator: &Locator) -> bool {
        self.slots.iter().any(|slot| slot.is_at(locator))
    }

    pub fn group(&self, group: &str) -> Option<&GroupRecord> {
        self.groups.iter().find(|record| record.group == group)
    }

    pub fn is_deleted(&self, source: &str, locator: &Locator) -> bool {
        self.deleted.contains(&DeletedRecord::new(source, locator))
    }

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
        self.group(group).map_or(0, |record| record.generation)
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ManifestV3<'a> {
    #[serde(flatten)]
    v2: ManifestV2<'a>,
    deleted: &'a [DeletedRecord],
}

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
        let v2 = ManifestV2 {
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
        };
        if file.version == V2 {
            serde_json::to_vec(&v2)
        } else {
            serde_json::to_vec(&ManifestV3 {
                v2,
                deleted: &file.deleted,
            })
        }
    };
    encoded.expect("the manifest view always serializes")
}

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

#[derive(Deserialize)]
struct Probe {
    format: Option<String>,
    version: Option<u32>,
}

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
    if !matches!(version, V1 | V2 | VERSION) {
        return Err(ParseError::UnknownVersion(version));
    }
    // WHY: a strict parse's error can quote a line of ciphertext, so its detail is
    // discarded.
    let file: StoreFile =
        serde_yaml::from_str(text).map_err(|_| ParseError::Layout("its layout does not parse"))?;
    if file.version == V1
        && (file.written_at.is_some()
            || !file.escrow.is_empty()
            || !file.slot_high_water.is_empty())
    {
        return Err(ParseError::Layout("its layout does not parse"));
    }
    if file.version < VERSION
        && (!file.deleted.is_empty() || file.groups.iter().any(|group| group.incarnation.is_some()))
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
