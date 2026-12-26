pub mod budget;
pub mod catalog;
pub mod encode;
pub mod evict;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
#[cfg(test)]
mod tests;
pub mod thread_range;
#[cfg(test)]
mod thread_range_tests;
pub mod write;

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use sha2::{Digest, Sha256};

use crate::models::Event;
use crate::storage::events::history::{EventExtras, HistoryRow};
use crate::storage::events::reconstruct::Reconstruction;
use crate::storage::events::{
    decompress, CODEC_ZSTD_V1, RECONSTRUCT_BATCH_BYTES, RECONSTRUCT_BATCH_ROWS,
};

pub const MAGIC: &[u8; 8] = b"CAIRNHP\x01";
pub const FOOTER_MAGIC: &[u8; 8] = b"CAIRNHPE";
pub const FORMAT: u32 = 1;
pub const FOOTER_LEN: usize = 40;
pub const FRAME_ROWS: usize = RECONSTRUCT_BATCH_ROWS;
pub const FRAME_RAW_BYTES: usize = RECONSTRUCT_BATCH_BYTES;

pub const TOKEN_ROLLUP_NOTE: &str = "the events section carries every token column, cost_usd, the model columns, reported_model and account_id as of pack time; once evicted these runs cannot be re-folded, so their token_rollup rows must be kept";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Section {
    Events,
    EventVibes,
    EventReadTokens,
    ToolInvocations,
    TurnEmbeddings,
}

impl Section {
    pub const ALL: [Section; 5] = [
        Section::Events,
        Section::EventVibes,
        Section::EventReadTokens,
        Section::ToolInvocations,
        Section::TurnEmbeddings,
    ];

    pub fn table(self) -> &'static str {
        match self {
            Section::Events => "events",
            Section::EventVibes => "event_vibes",
            Section::EventReadTokens => "event_read_tokens",
            Section::ToolInvocations => "tool_invocations",
            Section::TurnEmbeddings => "turn_embeddings",
        }
    }

    pub fn reason(self) -> &'static str {
        match self {
            Section::Events => "the transcript itself, reconstructed",
            Section::EventVibes => {
                "colours are not reproducible byte for byte from a fresh embedding"
            }
            Section::EventReadTokens => "the app transcript window's lean projection reads it",
            Section::ToolInvocations => "analytics rows extracted from the events",
            Section::TurnEmbeddings => "per-turn search vectors; recomputing them is a paid call",
        }
    }
}

pub const NOT_PACKED: [(&str, &str); 6] = [
    ("job_skyline_cache", "a rebuildable cache"),
    ("job_skyline_cache_chunks", "a rebuildable cache"),
    ("session_skyline_cache", "a rebuildable cache"),
    ("session_skyline_cache_chunks", "a rebuildable cache"),
    (
        "message_stream_chunks",
        "cairn/5585 evicts a terminal stream's chunks on its own",
    ),
    (
        "execution_history",
        "the git range pack is already its own store object, through execution_history.pack_hash",
    ),
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexEntry {
    pub section: Section,
    pub key: String,
    pub first_rowid: i64,
    pub rows: u32,
    pub offset: u64,
    pub len: u64,
    pub raw_len: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopeKind {
    Execution,
    ThreadRange,
}

impl ScopeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ScopeKind::Execution => "execution",
            ScopeKind::ThreadRange => "thread_range",
        }
    }

    pub fn parse(kind: &str) -> Option<ScopeKind> {
        match kind {
            "execution" => Some(ScopeKind::Execution),
            "thread_range" => Some(ScopeKind::ThreadRange),
            _ => None,
        }
    }
}

impl std::fmt::Display for ScopeKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub kind: ScopeKind,
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestJob {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestRun {
    pub id: String,
    pub job_id: Option<String>,
    pub session_ids: Vec<String>,
    pub turn_ids: Vec<String>,
    pub event_rows: u64,
    pub max_rowid: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestSession {
    pub id: String,
    pub job_id: Option<String>,
    pub event_rows: u64,
    pub max_rowid: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestTurn {
    pub id: String,
    pub job_id: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub sequence: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDecl {
    pub name: String,
    pub decl_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectionEntry {
    pub table: String,
    pub packed: bool,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<ColumnDecl>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconstructionTally {
    pub degraded: u64,
    pub undecodable: u64,
    pub unverified: u64,
    pub restored_legacy: u64,
}

impl ReconstructionTally {
    pub fn record(&mut self, outcome: Reconstruction) {
        match outcome {
            Reconstruction::Degraded => self.degraded += 1,
            Reconstruction::Undecodable => self.undecodable += 1,
            Reconstruction::Unverified => self.unverified += 1,
            Reconstruction::RestoredLegacy => self.restored_legacy += 1,
            Reconstruction::Stored | Reconstruction::Restored | Reconstruction::Withheld => {}
        }
    }

    pub fn unresolved(&self) -> u64 {
        self.degraded + self.undecodable
    }

    pub fn add(&mut self, other: &ReconstructionTally) {
        self.degraded += other.degraded;
        self.undecodable += other.undecodable;
        self.unverified += other.unverified;
        self.restored_legacy += other.restored_legacy;
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: u32,
    pub migration_high_water: Option<String>,
    pub scope: Scope,
    pub project_id: Option<String>,
    pub issue_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    pub jobs: Vec<ManifestJob>,
    pub runs: Vec<ManifestRun>,
    pub sessions: Vec<ManifestSession>,
    pub turns: Vec<ManifestTurn>,
    pub sections: Vec<SectionEntry>,
    pub token_rollup: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconstruction: Option<ReconstructionTally>,
}

impl Manifest {
    pub fn section(&self, section: Section) -> Option<&SectionEntry> {
        self.sections
            .iter()
            .find(|entry| entry.packed && entry.table == section.table())
    }

    pub fn runs_of_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> impl Iterator<Item = &'a ManifestRun> {
        self.runs
            .iter()
            .filter(move |run| run.session_ids.iter().any(|id| id == session_id))
    }

    pub fn runs_of_turn<'a>(&'a self, turn_id: &'a str) -> impl Iterator<Item = &'a ManifestRun> {
        self.runs
            .iter()
            .filter(move |run| run.turn_ids.iter().any(|id| id == turn_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PackError {
    #[error("history pack truncated")]
    Truncated,
    #[error("not a history pack (bad magic)")]
    BadMagic,
    #[error("unsupported history pack format {0}")]
    UnsupportedFormat(u32),
    #[error("history pack corrupt: {0}")]
    Corrupt(String),
    #[error("archive offline: {}", path.display())]
    Offline { path: PathBuf },
}

impl From<crate::storage::ContentStoreError> for PackError {
    fn from(error: crate::storage::ContentStoreError) -> Self {
        match error {
            crate::storage::ContentStoreError::Offline { path } => PackError::Offline { path },
            other => PackError::Corrupt(other.to_string()),
        }
    }
}

fn corrupt(what: impl std::fmt::Display) -> PackError {
    PackError::Corrupt(what.to_string())
}

pub struct HistoryPack {
    bytes: Vec<u8>,
    manifest: Manifest,
    index: Vec<IndexEntry>,
    frames_of: HashMap<(Section, String), Vec<usize>>,
}

impl std::fmt::Debug for HistoryPack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoryPack")
            .field("bytes", &self.bytes.len())
            .field("scope", &self.manifest.scope)
            .field("frames", &self.index.len())
            .finish()
    }
}

impl HistoryPack {
    pub fn open(bytes: Vec<u8>) -> Result<HistoryPack, PackError> {
        if bytes.len() < MAGIC.len() + FOOTER_LEN {
            return Err(PackError::Truncated);
        }
        if &bytes[..MAGIC.len()] != MAGIC {
            return match bytes[..MAGIC.len() - 1] == MAGIC[..MAGIC.len() - 1] {
                true => Err(PackError::UnsupportedFormat(u32::from(
                    bytes[MAGIC.len() - 1],
                ))),
                false => Err(PackError::BadMagic),
            };
        }
        let footer = &bytes[bytes.len() - FOOTER_LEN..];
        if &footer[32..] != FOOTER_MAGIC {
            return Err(PackError::Truncated);
        }
        let word = |at: usize| u64::from_le_bytes(footer[at..at + 8].try_into().unwrap());
        let (manifest_off, manifest_len) = (word(0), word(8));
        let (index_off, index_len) = (word(16), word(24));
        let body_end = (bytes.len() - FOOTER_LEN) as u64;
        let manifest_raw = frame_slice(&bytes, manifest_off, manifest_len, body_end)?;
        let index_raw = frame_slice(&bytes, index_off, index_len, body_end)?;
        let manifest: Manifest = serde_json::from_slice(&inflate(manifest_raw)?)
            .map_err(|error| corrupt(format!("manifest: {error}")))?;
        if manifest.format != FORMAT {
            return Err(PackError::UnsupportedFormat(manifest.format));
        }
        let index: Vec<IndexEntry> = serde_json::from_slice(&inflate(index_raw)?)
            .map_err(|error| corrupt(format!("index: {error}")))?;
        let frames_end = manifest_off.min(index_off);
        let mut frames_of: HashMap<(Section, String), Vec<usize>> = HashMap::new();
        for (position, entry) in index.iter().enumerate() {
            frame_slice(&bytes, entry.offset, entry.len, frames_end)?;
            frames_of
                .entry((entry.section, entry.key.clone()))
                .or_default()
                .push(position);
        }
        Ok(HistoryPack {
            bytes,
            manifest,
            index,
            frames_of,
        })
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn index(&self) -> &[IndexEntry] {
        &self.index
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn frame_raw(&self, entry: &IndexEntry) -> Result<Vec<u8>, PackError> {
        let slice = frame_slice(
            &self.bytes,
            entry.offset,
            entry.len,
            self.bytes.len() as u64,
        )?;
        let raw = inflate(slice)?;
        if raw.len() as u64 != entry.raw_len {
            return Err(corrupt(format!(
                "{:?} frame of {} inflates to {} bytes, index says {}",
                entry.section,
                entry.key,
                raw.len(),
                entry.raw_len
            )));
        }
        Ok(raw)
    }

    pub fn rows<'a>(
        &'a self,
        section: Section,
        key: &str,
    ) -> impl Iterator<Item = Result<Map<String, Json>, PackError>> + 'a {
        let positions = self
            .frames_of
            .get(&(section, key.to_string()))
            .cloned()
            .unwrap_or_default();
        positions.into_iter().flat_map(move |position| {
            let rows: Vec<Result<Map<String, Json>, PackError>> =
                match self.frame_raw(&self.index[position]) {
                    Ok(raw) => split_rows(&raw).collect(),
                    Err(error) => vec![Err(error)],
                };
            rows
        })
    }

    // WHY: a frame is skipped on the next frame's first_rowid, which is sound only
    // for a section in rowid order within a key: not event_vibes,
    // event_read_tokens or turn_embeddings.
    pub fn rows_after<'a>(
        &'a self,
        section: Section,
        key: &str,
        after_rowid: i64,
    ) -> impl Iterator<Item = Result<Map<String, Json>, PackError>> + 'a {
        let positions = self
            .frames_of
            .get(&(section, key.to_string()))
            .cloned()
            .unwrap_or_default();
        let kept: Vec<usize> = positions
            .iter()
            .enumerate()
            .filter(|(at, _)| {
                positions
                    .get(at + 1)
                    .is_none_or(|next| self.index[*next].first_rowid > after_rowid)
            })
            .map(|(_, position)| *position)
            .collect();
        kept.into_iter().flat_map(move |position| {
            let rows: Vec<Result<Map<String, Json>, PackError>> =
                match self.frame_raw(&self.index[position]) {
                    Ok(raw) => split_rows(&raw).collect(),
                    Err(error) => vec![Err(error)],
                };
            rows
        })
    }

    pub fn run_events(&self, run_id: &str) -> Result<Vec<HistoryRow>, PackError> {
        self.rows(Section::Events, run_id)
            .map(|row| decode_event_row(&row?))
            .collect()
    }

    pub fn verify(&self) -> Result<(), PackError> {
        let mut seen: BTreeMap<Section, (u64, Sha256)> = BTreeMap::new();
        for entry in &self.index {
            let raw = self.frame_raw(entry)?;
            let rows = raw.iter().filter(|byte| **byte == b'\n').count() as u64;
            if rows != u64::from(entry.rows) {
                return Err(corrupt(format!(
                    "{:?} frame of {} holds {rows} rows, index says {}",
                    entry.section, entry.key, entry.rows
                )));
            }
            let (count, hasher) = seen
                .entry(entry.section)
                .or_insert_with(|| (0, Sha256::new()));
            *count += rows;
            hasher.update(&raw);
        }
        for section in Section::ALL {
            let Some(stated) = self.manifest.section(section) else {
                if seen.contains_key(&section) {
                    return Err(corrupt(format!(
                        "{section:?} frames with no manifest section"
                    )));
                }
                continue;
            };
            let (rows, sha256) = match seen.remove(&section) {
                Some((rows, hasher)) => (rows, hex(&hasher.finalize())),
                None => (0, hex(&Sha256::digest(b""))),
            };
            if stated.rows != Some(rows) {
                return Err(corrupt(format!(
                    "{section:?} holds {rows} rows, manifest says {:?}",
                    stated.rows
                )));
            }
            if stated.sha256.as_deref() != Some(sha256.as_str()) {
                return Err(corrupt(format!(
                    "{section:?} sha256 does not match the manifest"
                )));
            }
        }
        Ok(())
    }
}

fn frame_slice(bytes: &[u8], offset: u64, len: u64, end: u64) -> Result<&[u8], PackError> {
    let stop = offset.checked_add(len).ok_or(PackError::Truncated)?;
    if (offset as usize) < MAGIC.len() || stop > end || stop > bytes.len() as u64 {
        return Err(PackError::Truncated);
    }
    Ok(&bytes[offset as usize..stop as usize])
}

fn inflate(frame: &[u8]) -> Result<Vec<u8>, PackError> {
    decompress(CODEC_ZSTD_V1, frame).map_err(corrupt)
}

fn split_rows(raw: &[u8]) -> impl Iterator<Item = Result<Map<String, Json>, PackError>> + '_ {
    raw.split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| match serde_json::from_slice::<Json>(line) {
            Ok(Json::Object(object)) => Ok(object),
            Ok(_) => Err(corrupt("a row that is not an object")),
            Err(error) => Err(corrupt(format!("row: {error}"))),
        })
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn decode_event_row(object: &Map<String, Json>) -> Result<HistoryRow, PackError> {
    let text = |name: &str| -> Result<String, PackError> {
        object
            .get(name)
            .and_then(Json::as_str)
            .map(str::to_string)
            .ok_or_else(|| corrupt(format!("event row without {name}")))
    };
    let opt_text = |name: &str| object.get(name).and_then(Json::as_str).map(str::to_string);
    let int = |name: &str| -> Result<i64, PackError> {
        object
            .get(name)
            .and_then(Json::as_i64)
            .ok_or_else(|| corrupt(format!("event row without {name}")))
    };
    let opt_int = |name: &str| object.get(name).and_then(Json::as_i64);
    let opt_i32 = |name: &str| opt_int(name).map(|value| value as i32);
    let verification = object.get("verification").and_then(Json::as_str);
    let reconstruction = object
        .get("reconstruction")
        .and_then(Json::as_str)
        .and_then(|label| encode::outcome_from_labels(label, verification))
        .ok_or_else(|| corrupt("event row without a reconstruction label"))?;
    let data_blob = match reconstruction.is_unresolved() {
        true => object
            .get("stored")
            .and_then(|stored| stored.get("data_blob"))
            .and_then(|blob| match encode::stored_value(blob, "BLOB") {
                turso::Value::Blob(bytes) => Some(bytes),
                _ => None,
            }),
        false => None,
    };
    let event = Event {
        id: text("id")?,
        run_id: text("run_id")?,
        session_id: opt_text("session_id"),
        sequence: int("sequence")? as i32,
        timestamp: int("timestamp")?,
        event_type: text("event_type")?,
        data: text("data")?,
        parent_tool_use_id: opt_text("parent_tool_use_id"),
        created_at: int("created_at")?,
        input_tokens: opt_i32("input_tokens"),
        cache_read_tokens: opt_i32("cache_read_tokens"),
        cache_create_tokens: opt_i32("cache_create_tokens"),
        output_tokens: opt_i32("output_tokens"),
        turn_id: opt_text("turn_id"),
        thinking_tokens: opt_i32("thinking_tokens"),
        storage_mode: opt_text("storage_mode"),
        content_commit: opt_text("content_commit"),
        content_render_sha: opt_text("content_render_sha"),
        data_blob,
        codec: opt_text("codec"),
        content_change_id: opt_text("content_change_id"),
        cost_usd: object.get("cost_usd").and_then(Json::as_f64),
        read_segments: None,
    };
    Ok(HistoryRow {
        event,
        rowid: int("rowid")?,
        reconstruction,
        extras: EventExtras {
            reported_model: opt_text("reported_model"),
            selected_model: opt_text("selected_model"),
            change_preview_status: opt_text("change_preview_status"),
            change_applied_at: opt_int("change_applied_at"),
            account_id: opt_text("account_id"),
        },
    })
}
