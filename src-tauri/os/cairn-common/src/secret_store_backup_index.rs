use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_BACKUP_BYTES: u64 = 24 * 1024 * 1024;
pub const MAX_INDEX_BYTES: u64 = 512 * 1024;
pub const MAX_INDEX_ENTRIES: usize = 1024;
pub const INDEX_FILE_NAME: &str = "index.json";
const NAMESPACE: &str = "backups/secrets";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupIndex {
    pub entries: Vec<BackupIndexEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BackupIndexEntry {
    pub key: String,
    pub key_id: String,
    pub epoch: u64,
    pub written_at: i64,
    pub sha256: String,
    pub size: u64,
    pub recovery_code_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    #[error("the index is too large")]
    TooLarge,
    #[error("the index has too many entries")]
    TooManyEntries,
    #[error("the index is malformed")]
    Malformed,
    #[error("the index contains an invalid object key")]
    InvalidKey,
    #[error("the index contains inconsistent entry metadata")]
    InvalidEntry,
    #[error("the index contains entries outside its backup instance")]
    WrongInstance,
}

impl BackupIndex {
    pub fn parse(bytes: &[u8]) -> Result<Self, IndexError> {
        if bytes.len() as u64 > MAX_INDEX_BYTES {
            return Err(IndexError::TooLarge);
        }
        let index: Self = serde_json::from_slice(bytes).map_err(|_| IndexError::Malformed)?;
        index.validate(None)?;
        Ok(index)
    }

    pub fn validate(&self, expected_instance: Option<&str>) -> Result<(), IndexError> {
        if self.entries.len() > MAX_INDEX_ENTRIES {
            return Err(IndexError::TooManyEntries);
        }
        if expected_instance.is_some_and(|instance| !valid_instance(instance)) {
            return Err(IndexError::WrongInstance);
        }
        let mut instance = expected_instance;
        let mut writes = HashSet::new();
        for entry in &self.entries {
            let object = parse_object_key(&entry.key)?;
            if instance.get_or_insert(object.instance) != &object.instance {
                return Err(IndexError::WrongInstance);
            }
            if object.key_id != entry.key_id
                || object.epoch != entry.epoch
                || entry.written_at <= 0
                || !lower_hex(&entry.sha256, 64)
                || !(1..=MAX_BACKUP_BYTES).contains(&entry.size)
                || !valid_recovery_code_id(&entry.recovery_code_id)
                || !writes.insert((entry.key_id.as_str(), entry.epoch))
            {
                return Err(IndexError::InvalidEntry);
            }
        }
        Ok(())
    }
}

fn lower_hex(text: &str, len: usize) -> bool {
    text.len() == len
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_instance(instance: &str) -> bool {
    Uuid::parse_str(instance).is_ok_and(|id| id.hyphenated().to_string() == instance)
}

fn valid_key_id(key_id: &str) -> bool {
    key_id
        .strip_prefix("k_")
        .is_some_and(|id| lower_hex(id, 32))
}

fn valid_recovery_code_id(code_id: &str) -> bool {
    code_id.strip_prefix("R-").is_some_and(|id| {
        id.len() == 4
            && id
                .bytes()
                .all(|byte| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&byte))
    })
}

fn valid_utc(utc: &str) -> bool {
    let bytes = utc.as_bytes();
    bytes.len() == 16
        && bytes[8] == b'T'
        && bytes[15] == b'Z'
        && bytes[..8]
            .iter()
            .chain(&bytes[9..15])
            .all(u8::is_ascii_digit)
        && &bytes[4..6] >= b"01".as_slice()
        && &bytes[4..6] <= b"12".as_slice()
        && &bytes[6..8] >= b"01".as_slice()
        && &bytes[6..8] <= b"31".as_slice()
        && &bytes[9..11] <= b"23".as_slice()
        && &bytes[11..13] <= b"59".as_slice()
        && &bytes[13..15] <= b"59".as_slice()
}

struct ObjectKey<'a> {
    instance: &'a str,
    key_id: &'a str,
    epoch: u64,
}

fn parse_object_key(key: &str) -> Result<ObjectKey<'_>, IndexError> {
    let mut parts = key
        .strip_prefix(NAMESPACE)
        .and_then(|rest| rest.strip_prefix('/'))
        .ok_or(IndexError::InvalidKey)?
        .split('/');
    let instance = parts.next().ok_or(IndexError::InvalidKey)?;
    let key_id = parts.next().ok_or(IndexError::InvalidKey)?;
    let (epoch, utc) = parts
        .next()
        .and_then(|file| file.strip_suffix(".sealed"))
        .and_then(|file| file.split_once('-'))
        .ok_or(IndexError::InvalidKey)?;
    let number: u64 = epoch.parse().map_err(|_| IndexError::InvalidKey)?;
    if parts.next().is_some()
        || !valid_instance(instance)
        || !valid_key_id(key_id)
        || number.to_string() != epoch
        || !valid_utc(utc)
    {
        return Err(IndexError::InvalidKey);
    }
    Ok(ObjectKey {
        instance,
        key_id,
        epoch: number,
    })
}

pub fn object_instance(key: &str) -> Result<&str, IndexError> {
    Ok(parse_object_key(key)?.instance)
}

pub fn object_key(
    instance: &str,
    key_id: &str,
    epoch: u64,
    utc: &str,
) -> Result<String, IndexError> {
    let key = format!("{NAMESPACE}/{instance}/{key_id}/{epoch}-{utc}.sealed");
    parse_object_key(&key)?;
    Ok(key)
}

pub fn index_key(instance: &str) -> Result<String, IndexError> {
    if !valid_instance(instance) {
        return Err(IndexError::InvalidKey);
    }
    Ok(format!("{NAMESPACE}/{instance}/{INDEX_FILE_NAME}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const INSTANCE: &str = "235ee729-b70a-404d-ac3d-5c305c77b7ad";
    const OTHER: &str = "340d6150-0f8e-40db-b186-ddd770a8e692";
    const KEY: &str = "k_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    fn entry() -> BackupIndexEntry {
        BackupIndexEntry {
            key: object_key(INSTANCE, KEY, 3, "20261226T010000Z").unwrap(),
            key_id: KEY.into(),
            epoch: 3,
            written_at: 1_798_246_800,
            sha256: "a".repeat(64),
            size: 100,
            recovery_code_id: "R-7KQ2".into(),
        }
    }

    #[test]
    fn exact_wire_shape_and_instance_validation() {
        let entry = entry();
        let index = BackupIndex {
            entries: vec![entry.clone()],
        };
        let bytes = serde_json::to_vec(&index).unwrap();
        assert_eq!(BackupIndex::parse(&bytes).unwrap(), index);
        assert_eq!(index.validate(Some(OTHER)), Err(IndexError::WrongInstance));
        assert_eq!(object_instance(&entry.key).unwrap(), INSTANCE);
        assert_eq!(
            index_key(INSTANCE).unwrap(),
            format!("backups/secrets/{INSTANCE}/index.json")
        );
        let mut value = serde_json::to_value(index).unwrap();
        value["entries"][0]["principal"] = serde_json::json!("should not be present");
        assert_eq!(
            BackupIndex::parse(&serde_json::to_vec(&value).unwrap()),
            Err(IndexError::Malformed)
        );
    }

    #[test]
    fn rejects_forged_names_and_inconsistent_metadata() {
        let index_with = |entry| {
            BackupIndex {
                entries: vec![entry],
            }
            .validate(None)
        };
        for key in [
            format!("backups/secrets/{INSTANCE}/../{KEY}/3-20261226T010000Z.sealed"),
            entry().key.replace(".sealed", ".sealed\n"),
            entry().key.replacen("backups/", "/backups/", 1),
            entry().key.replace("/3-", "/03-"),
        ] {
            assert_eq!(
                index_with(BackupIndexEntry { key, ..entry() }),
                Err(IndexError::InvalidKey)
            );
        }
        assert_eq!(
            index_with(BackupIndexEntry {
                epoch: 4,
                ..entry()
            }),
            Err(IndexError::InvalidEntry)
        );
        assert_eq!(
            index_with(BackupIndexEntry {
                key_id: "k_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
                ..entry()
            }),
            Err(IndexError::InvalidEntry)
        );
    }

    #[test]
    fn rejects_excess_bytes_and_entries() {
        assert_eq!(
            BackupIndex::parse(&vec![b' '; MAX_INDEX_BYTES as usize + 1]),
            Err(IndexError::TooLarge)
        );
        let bytes = serde_json::to_vec(&BackupIndex {
            entries: vec![entry(); MAX_INDEX_ENTRIES + 1],
        })
        .unwrap();
        assert_eq!(BackupIndex::parse(&bytes), Err(IndexError::TooManyEntries));
    }
}
