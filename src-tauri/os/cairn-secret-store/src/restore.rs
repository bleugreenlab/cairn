use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use crate::backup::Envelope;
use crate::escrow::{EscrowKind, EscrowRecord, IssuedBy};
use crate::format::{self, ParseError, StoreFile};
use crate::recovery::{self, CodeError, RecoveryKey};
use crate::seal::Keys;

pub enum Unlock {
    RecoveryCode(RecoveryKey),
}

impl Unlock {
    pub fn recovery_code(text: &str) -> Result<Self, RestoreRefusal> {
        recovery::parse(text)
            .map(Self::RecoveryCode)
            .map_err(RestoreRefusal::Code)
    }

    fn kind(&self) -> EscrowKind {
        match self {
            Self::RecoveryCode(_) => EscrowKind::RecoveryCode,
        }
    }
}

pub struct VerifiedBackup {
    pub(crate) file: StoreFile,
    pub(crate) keys: Keys,
    recorded: IssuedBy,
    unlocked_by: EscrowKind,
}

impl fmt::Debug for VerifiedBackup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedBackup")
            .field("key_id", &self.file.key_id)
            .field("epoch", &self.file.epoch)
            .field("slots", &self.file.slots.len())
            .finish_non_exhaustive()
    }
}

impl VerifiedBackup {
    pub fn key_id(&self) -> &str {
        &self.file.key_id
    }

    pub fn epoch(&self) -> u64 {
        self.file.epoch
    }

    pub fn written_at(&self) -> Option<i64> {
        self.file.written_at
    }

    pub fn slot_count(&self) -> usize {
        self.file.slots.len()
    }

    pub fn unlocked_by(&self) -> EscrowKind {
        self.unlocked_by
    }

    pub fn recorded_in_backup(&self) -> &IssuedBy {
        &self.recorded
    }
}

#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    pub allow_older: bool,
    pub replace_existing: bool,
    pub grant_generations: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreKind {
    KeyInstalled,
    Resealed { under_backup_key: bool },
}

#[derive(Debug, Clone)]
pub struct RestoreOutcome {
    pub kind: RestoreKind,
    pub slots: usize,
    pub recovery_code_kept: bool,
    pub replaced: Option<PathBuf>,
    pub backup_epoch: u64,
    pub epoch: u64,
    pub recorded_in_backup: IssuedBy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreRefusal {
    NotAStore,
    UnknownVersion {
        version: u32,
    },
    Corrupt(String),
    Code(CodeError),
    NoEscrow {
        kind: EscrowKind,
    },
    CodeNotForThisBackup {
        entered: String,
        expected: String,
        issued_at: i64,
    },
    InvalidBackupIndex(String),
    Stale {
        this_epoch: u64,
        newer_epoch: u64,
        newer: String,
    },
    WouldReplace {
        count: Option<usize>,
    },
    CountersExhausted,
    Unavailable(String),
    Write(String),
}

impl RestoreRefusal {
    pub fn reason_code(&self) -> &'static str {
        match self {
            Self::NotAStore => "not_a_store",
            Self::UnknownVersion { .. } => "unknown_version",
            Self::Corrupt(_) => "corrupt",
            Self::Code(CodeError::Mistyped { .. }) => "code_mistyped",
            Self::Code(_) => "not_a_code",
            Self::NoEscrow { .. } => "no_escrow",
            Self::CodeNotForThisBackup { .. } => "code_not_for_this_backup",
            Self::InvalidBackupIndex(_) => "invalid_backup_index",
            Self::Stale { .. } => "stale",
            Self::WouldReplace { .. } => "would_replace",
            Self::CountersExhausted => "counters_exhausted",
            Self::Unavailable(_) => "unavailable",
            Self::Write(_) => "write_failed",
        }
    }
}

fn day(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|at| at.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| at.to_string())
}

impl fmt::Display for RestoreRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAStore => f.write_str("That file is not a Cairn secret store backup."),
            Self::UnknownVersion { version } => write!(
                f,
                "That backup is format version {version}, from a newer Cairn than this one. Update Cairn, then restore it."
            ),
            Self::Corrupt(detail) => write!(
                f,
                "That backup cannot be used: {detail}. Nothing was changed. Try another backup."
            ),
            Self::Code(error) => error.fmt(f),
            Self::NoEscrow { kind } => write!(
                f,
                "That backup has no {} record: it was taken before one was set up. Use a newer backup.",
                kind.label()
            ),
            Self::CodeNotForThisBackup {
                entered,
                expected,
                issued_at,
            } => write!(
                f,
                "This code ({entered}) isn't the one this backup was sealed with ({expected}, issued {}). If you issued a new code after this backup, use the older code or a newer backup.",
                day(*issued_at)
            ),
            Self::InvalidBackupIndex(error) => write!(
                f,
                "The backup index cannot be used: {error}. Nothing was changed. If the index is unrelated, move the backup file into a folder of its own and choose it there."
            ),
            Self::Stale {
                this_epoch,
                newer_epoch,
                newer,
            } => write!(
                f,
                "That backup is older than {newer} (write {this_epoch}, against {newer_epoch}). Restore the newer copy, or choose \"Restore this older backup anyway\" if the newer one is the damaged one."
            ),
            Self::WouldReplace { count: Some(count) } => write!(
                f,
                "This machine's secret store holds {count} secret{}. Restoring replaces them; the current file is kept beside the store. Confirm to replace it.",
                if *count == 1 { "" } else { "s" }
            ),
            Self::WouldReplace { count: None } => f.write_str(
                "This machine's secret store file cannot be read. Restoring replaces it; the current file is kept beside the store. Confirm to replace it.",
            ),
            Self::CountersExhausted => f.write_str(
                "The secret store's counters cannot be advanced: this machine's store file or the backup carries a generation or write count at its maximum, which only an altered file does. Nothing was changed. Move this machine's secrets.sealed aside and restore again.",
            ),
            Self::Unavailable(reason) => write!(f, "The secret store cannot be restored right now: {reason}"),
            Self::Write(reason) => write!(f, "The restored store could not be written: {reason}"),
        }
    }
}

impl std::error::Error for RestoreRefusal {}

pub fn open_backup(bytes: &[u8], unlock: &Unlock) -> Result<VerifiedBackup, RestoreRefusal> {
    let (mut file, keys) = if let Some(envelope) = Envelope::parse(bytes)? {
        let keys = unlock_keys(unlock, &envelope.header.key_id, &envelope.header.escrow)?;
        let inner = envelope.open(&keys)?;
        let file = parse_store(&inner)?;
        envelope.check_inner(&file)?;
        (file, keys)
    } else {
        let file = parse_store(bytes)?;
        let keys = unlock_keys(unlock, &file.key_id, &file.escrow)?;
        (file, keys)
    };
    verify(&keys, &file).map_err(RestoreRefusal::Corrupt)?;
    let kind = unlock.kind();
    let record = escrow_for(&file.escrow, kind)?;
    let recorded = keys
        .open_issuer(kind, record.issued_by_sealed())
        .ok_or_else(altered_escrow)?;
    format::upgrade(&mut file);
    Ok(VerifiedBackup {
        file,
        keys,
        recorded,
        unlocked_by: kind,
    })
}

fn parse_store(bytes: &[u8]) -> Result<StoreFile, RestoreRefusal> {
    let text = std::str::from_utf8(bytes).map_err(|_| RestoreRefusal::NotAStore)?;
    format::parse_typed(text).map_err(|error| match error {
        ParseError::NotAStore | ParseError::NoVersion => RestoreRefusal::NotAStore,
        ParseError::UnknownVersion(version) => RestoreRefusal::UnknownVersion { version },
        ParseError::Layout(_) => RestoreRefusal::Corrupt("it does not parse".into()),
    })
}

fn escrow_for(escrow: &[EscrowRecord], kind: EscrowKind) -> Result<&EscrowRecord, RestoreRefusal> {
    escrow
        .iter()
        .find(|record| record.kind() == kind)
        .ok_or(RestoreRefusal::NoEscrow { kind })
}

fn altered_escrow() -> RestoreRefusal {
    RestoreRefusal::Corrupt("its escrow record was altered".into())
}

fn unlock_keys(
    unlock: &Unlock,
    key_id: &str,
    escrow: &[EscrowRecord],
) -> Result<Keys, RestoreRefusal> {
    let record = escrow_for(escrow, unlock.kind())?;
    let dek = match (unlock, record) {
        (Unlock::RecoveryCode(key), EscrowRecord::RecoveryCode(record)) => {
            let entered = key.code_id();
            if entered != record.code_id {
                return Err(RestoreRefusal::CodeNotForThisBackup {
                    entered,
                    expected: record.code_id.clone(),
                    issued_at: record.issued_at,
                });
            }
            key.unwrap(&record.wrapped, key_id)
                .ok_or_else(altered_escrow)?
        }
        _ => return Err(altered_escrow()),
    };
    Ok(Keys::derive(&dek))
}

pub(crate) fn verify(keys: &Keys, file: &StoreFile) -> Result<(), String> {
    if file.key_id != keys.key_id {
        return Err("it was altered or truncated: its key id does not match its key".into());
    }
    if !keys.manifest_matches(&format::manifest_aad(file), &file.manifest) {
        return Err(
            "it was altered or truncated: its integrity manifest does not match its contents"
                .into(),
        );
    }
    for slot in &file.slots {
        if let Some(sealed) = &slot.sealed {
            keys.open_value(&format::value_aad(&keys.key_id, slot), sealed)
                .ok_or_else(|| {
                    format!(
                        "it was altered or truncated: the value of slot {} does not open",
                        slot.slot_ref
                    )
                })?;
        }
    }
    Ok(())
}

fn next(value: u64) -> Result<u64, RestoreRefusal> {
    value
        .checked_add(1)
        .ok_or(RestoreRefusal::CountersExhausted)
}

pub(crate) fn rebuild(
    backup: &VerifiedBackup,
    target: &Keys,
    local: Option<&StoreFile>,
    local_verified: bool,
    grants: &BTreeMap<String, u64>,
    now: i64,
) -> Result<StoreFile, RestoreRefusal> {
    let mut file = StoreFile::empty(&target.key_id);
    file.migrations = backup.file.migrations.clone();
    file.cleanup_pending = backup.file.cleanup_pending.clone();
    file.deleted = backup.file.deleted.clone();
    for record in local.into_iter().flat_map(|local| &local.deleted) {
        if !file.deleted.contains(record) {
            file.deleted.push(record.clone());
        }
    }
    for mark in &backup.file.slot_high_water {
        file.raise_mark(mark);
    }
    if let Some(local) = local {
        for mark in &local.slot_high_water {
            file.raise_mark(mark);
        }
        for slot in &local.slots {
            file.raise_high_water(slot);
        }
    }
    for slot in &backup.file.slots {
        let seen_here = local.map_or(0, |local| {
            local.highest_generation(&slot.slot_ref, &slot.locator())
        });
        let granted = grants.get(slot.slot_ref.as_str()).copied().unwrap_or(0);
        let mut restored = slot.clone();
        restored.generation = next(seen_here.max(granted).max(slot.generation))?;
        if let Some(sealed) = &slot.sealed {
            let plaintext = backup
                .keys
                .open_value(&format::value_aad(&backup.file.key_id, slot), sealed)
                .ok_or_else(|| {
                    RestoreRefusal::Corrupt(format!(
                        "the value of slot {} does not open",
                        slot.slot_ref
                    ))
                })?;
            restored.sealed =
                Some(target.seal_value(&format::value_aad(&target.key_id, &restored), &plaintext));
        }
        file.raise_high_water(&restored);
        file.slots.push(restored);
    }
    let mut groups: Vec<&str> = backup
        .file
        .groups
        .iter()
        .chain(local.into_iter().flat_map(|local| local.groups.iter()))
        .map(|record| record.group.as_str())
        .collect();
    groups.sort_unstable();
    groups.dedup();
    for group in groups {
        let seen = local.map_or(0, |local| local.group_generation(group));
        // WHY: with no readable local store the raised generation can be one this machine
        // already used for another value, so only a new incarnation keeps them apart.
        let carried = [local, Some(&backup.file)]
            .into_iter()
            .flatten()
            .filter_map(|file| file.group(group))
            .any(|record| record.incarnation.is_some());
        file.groups.push(format::GroupRecord {
            group: group.to_string(),
            incarnation: carried.then(|| crate::GroupGeneration::first().incarnation),
            generation: next(seen.max(backup.file.group_generation(group)))?,
        });
    }
    if target.key_id == backup.file.key_id {
        file.escrow = backup.file.escrow.clone();
        if let Some(local) = local.filter(|_| local_verified) {
            for record in &local.escrow {
                match file
                    .escrow
                    .iter_mut()
                    .find(|kept| kept.kind() == record.kind())
                {
                    Some(kept) if kept.issued_at() < record.issued_at() => *kept = record.clone(),
                    Some(_) => {}
                    None => file.escrow.push(record.clone()),
                }
            }
        }
    }
    file.epoch = next(local.map_or(0, |local| local.epoch).max(backup.file.epoch))?;
    file.written_at = Some(now);
    file.manifest = target.manifest_tag(&format::manifest_aad(&file));
    Ok(file)
}
