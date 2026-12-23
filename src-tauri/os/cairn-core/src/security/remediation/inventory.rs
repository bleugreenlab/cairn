use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::security::{RegistrySnapshot, SecretId, StreamingScrubber};
use cairn_db::storage::{DbResult, LocalDb, RowExt};

use super::sink::{SinkKind, ALL_SINKS};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AffectedRecord {
    pub sink: SinkKind,
    pub locator: String,
    pub occurrences: usize,
}

#[derive(Debug, Clone, Default)]
pub struct Inventory {
    pub records: Vec<AffectedRecord>,
    pub manual: Vec<(SinkKind, &'static str)>,
    pub packed_turns: HashMap<String, String>,
}

impl Inventory {
    pub fn total_occurrences(&self) -> usize {
        self.records.iter().map(|record| record.occurrences).sum()
    }

    pub fn affected_sinks(&self) -> Vec<SinkKind> {
        let mut sinks: Vec<SinkKind> = Vec::new();
        for record in &self.records {
            if !sinks.contains(&record.sink) {
                sinks.push(record.sink);
            }
        }
        sinks
    }
}

pub fn count_occurrences(snapshot: &Arc<RegistrySnapshot>, secret: &SecretId, text: &str) -> usize {
    count_occurrences_bytes(snapshot, secret, text.as_bytes())
}

pub fn count_occurrences_bytes(
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    bytes: &[u8],
) -> usize {
    if snapshot.is_empty() {
        return 0;
    }
    let mut scrubber = StreamingScrubber::with_snapshot(Arc::clone(snapshot));
    let _ = scrubber.push(bytes);
    let _ = scrubber.flush();
    occurrences_of(&scrubber, secret)
}

fn occurrences_of(scrubber: &StreamingScrubber, secret: &SecretId) -> usize {
    scrubber
        .detections()
        .entries()
        .iter()
        .filter(|detection| detection.secret_id.as_ref() == Some(secret))
        .map(|detection| detection.count)
        .sum()
}

#[derive(Debug, Clone)]
pub struct InventoryRoots {
    pub log_dir: PathBuf,
    pub scratch_root: PathBuf,
    pub build_root: Option<cairn_common::executor_paths::BuildRootDeclaration>,
}

impl InventoryRoots {
    pub fn host() -> Self {
        Self {
            log_dir: cairn_common::paths::cairn_log_dir(),
            scratch_root: cairn_common::scratch::scratch_root(),
            build_root: crate::config::settings::load_fleet(&cairn_common::paths::cairn_home())
                .colocated_build_root,
        }
    }
}

impl Default for InventoryRoots {
    fn default() -> Self {
        Self::host()
    }
}

pub async fn take_inventory(
    db: &LocalDb,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
) -> DbResult<Inventory> {
    take_inventory_in(db, snapshot, secret, &InventoryRoots::host()).await
}

pub async fn take_inventory_in(
    db: &LocalDb,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    roots: &InventoryRoots,
) -> DbResult<Inventory> {
    let mut records = Vec::new();

    let (transcripts, segments) = scan_transcript_events(db, snapshot, secret).await?;
    records.extend(transcripts);
    records.extend(scan_archival_segments(db, snapshot, secret, segments).await?);
    let (packed, packed_turns) = scan_history_packs(db, snapshot, secret).await?;
    records.extend(packed);
    for spec in SCANNED_TABLES {
        records.extend(scan_text_column(db, snapshot, secret, *spec).await?);
    }
    records.extend(scan_process_logs(snapshot, secret, &roots.log_dir));
    records.extend(scan_execution_logs(snapshot, secret, roots));

    let manual = ALL_SINKS
        .iter()
        .filter_map(|sink| match sink.reach() {
            super::sink::Reach::Manual(reason) => Some((*sink, reason)),
            super::sink::Reach::Automatic => None,
        })
        .collect();

    Ok(Inventory {
        records,
        manual,
        packed_turns,
    })
}

#[derive(Clone, Copy)]
struct TextColumns {
    sink: SinkKind,
    table: &'static str,
    id_column: &'static str,
    text_columns: &'static [&'static str],
}

const ARTIFACTS: TextColumns = TextColumns {
    sink: SinkKind::Artifact,
    table: "artifacts",
    id_column: "id",
    text_columns: &["data"],
};

const MESSAGES: TextColumns = TextColumns {
    sink: SinkKind::Message,
    table: "messages",
    id_column: "id",
    text_columns: &["content"],
};

const ISSUES: TextColumns = TextColumns {
    sink: SinkKind::IssueBody,
    table: "issues",
    id_column: "id",
    text_columns: &["title", "description"],
};

const REPL_EXCHANGES: TextColumns = TextColumns {
    sink: SinkKind::ReplExchange,
    table: "repl_exchanges",
    id_column: "id",
    text_columns: &["code", "value", "stdout", "stderr", "error", "note"],
};

const TERMINAL_TAILS: TextColumns = TextColumns {
    sink: SinkKind::TerminalTail,
    table: "job_terminals",
    id_column: "id",
    text_columns: &["output_tail", "command"],
};

const STREAM_CHUNKS: TextColumns = TextColumns {
    sink: SinkKind::StreamChunk,
    table: "message_stream_chunks",
    id_column: "id",
    text_columns: &["data"],
};

const CHECK_RESULTS: TextColumns = TextColumns {
    sink: SinkKind::CheckResultCache,
    table: "check_result_cache",
    id_column: "input_hash",
    text_columns: &["output_tail"],
};

const RUN_BATCH_PAYLOADS: TextColumns = TextColumns {
    sink: SinkKind::RunBatchPayload,
    table: "run_batch_payloads",
    id_column: "request_id",
    text_columns: &["payload_json", "patches_json"],
};

const TOOL_CALL_PAYLOADS: TextColumns = TextColumns {
    sink: SinkKind::ToolCallPayload,
    table: "tool_calls",
    id_column: "id",
    text_columns: &["payload_json"],
};

const SCANNED_TABLES: &[TextColumns] = &[
    ARTIFACTS,
    MESSAGES,
    ISSUES,
    REPL_EXCHANGES,
    TERMINAL_TAILS,
    STREAM_CHUNKS,
    CHECK_RESULTS,
    RUN_BATCH_PAYLOADS,
    TOOL_CALL_PAYLOADS,
];

async fn scan_text_column(
    db: &LocalDb,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    spec: TextColumns,
) -> DbResult<Vec<AffectedRecord>> {
    let columns = spec.text_columns.join(", ");
    let sql = format!("SELECT {}, {columns} FROM {}", spec.id_column, spec.table);
    let column_count = spec.text_columns.len();
    let snapshot = Arc::clone(snapshot);
    let secret = secret.clone();
    let sink = spec.sink;

    db.read(move |conn| {
        let snapshot = Arc::clone(&snapshot);
        let secret = secret.clone();
        let sql = sql.clone();
        Box::pin(async move {
            let mut out = Vec::new();
            let mut rows = conn.query(&sql, ()).await?;
            while let Some(row) = rows.next().await? {
                let id = row.text(0)?;
                let mut occurrences = 0;
                for index in 1..=column_count {
                    if let Some(text) = row.opt_text(index)? {
                        occurrences += count_occurrences(&snapshot, &secret, &text);
                    }
                }
                if occurrences > 0 {
                    out.push(AffectedRecord {
                        sink,
                        locator: id,
                        occurrences,
                    });
                }
            }
            DbResult::Ok(out)
        })
    })
    .await
}

async fn scan_transcript_events(
    db: &LocalDb,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
) -> DbResult<(Vec<AffectedRecord>, BTreeSet<String>)> {
    let snapshot = Arc::clone(snapshot);
    let secret = secret.clone();
    db.read(move |conn| {
        let snapshot = Arc::clone(&snapshot);
        let secret = secret.clone();
        Box::pin(async move {
            let mut out = Vec::new();
            let mut segments = BTreeSet::new();
            let mut rows = conn
                .query(
                    "SELECT id, data, data_blob, codec, storage_mode, content_commit FROM events",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let id = row.text(0)?;
                let data = row.text(1)?;
                let blobbed =
                    row.opt_text(4)?.as_deref() == Some("gitcoord") && row.opt_text(5)?.is_none();
                if blobbed {
                    segments.extend(cairn_db::storage::events::segment_hashes(&data));
                }
                let mut occurrences = count_occurrences(&snapshot, &secret, &data);
                if let Some(blob) = row.opt_blob(2)? {
                    let codec = row
                        .opt_text(3)?
                        .unwrap_or_else(|| cairn_db::storage::CODEC_NONE.to_string());
                    if let Ok(bytes) = cairn_db::storage::decompress(&codec, &blob) {
                        occurrences += count_occurrences_bytes(&snapshot, &secret, &bytes);
                    }
                }
                if occurrences > 0 {
                    out.push(AffectedRecord {
                        sink: SinkKind::TranscriptEvent,
                        locator: id,
                        occurrences,
                    });
                }
            }
            DbResult::Ok((out, segments))
        })
    })
    .await
}

const SEGMENT_PAGE_ROWS: i64 = 100;

async fn scan_archival_segments(
    db: &LocalDb,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    referenced: BTreeSet<String>,
) -> DbResult<Vec<AffectedRecord>> {
    let mut out = Vec::new();
    let segment = |hash: String, bytes: &[u8]| {
        let occurrences = count_occurrences_bytes(snapshot, secret, bytes);
        (occurrences > 0).then_some(AffectedRecord {
            sink: SinkKind::ArchivalBlob,
            locator: hash,
            occurrences,
        })
    };

    let mut in_table: HashSet<String> = HashSet::new();
    let mut after = String::new();
    loop {
        let page: Vec<(String, Option<Vec<u8>>)> = db
            .query_all(
                "SELECT hash, content FROM archival_blobs WHERE hash > ?1
                 ORDER BY hash LIMIT ?2",
                (after.clone(), SEGMENT_PAGE_ROWS),
                |row| Ok((row.text(0)?, row.opt_blob(1)?)),
            )
            .await?;
        let Some(last) = page.last().map(|(hash, _)| hash.clone()) else {
            break;
        };
        for (hash, blob) in page {
            in_table.insert(hash.clone());
            let Some(blob) = blob else {
                continue;
            };
            if let Ok(bytes) =
                cairn_db::storage::decompress(cairn_db::storage::CODEC_ZSTD_V1, &blob)
            {
                out.extend(segment(hash, &bytes));
            }
        }
        after = last;
    }

    let Some(store) = db.content_store() else {
        return Ok(out);
    };
    for hash in referenced {
        if in_table.contains(&hash) {
            continue;
        }
        match store.get(&hash).await {
            Ok(Some(bytes)) => out.extend(segment(hash, &bytes)),
            Ok(None) => {}
            Err(error) => {
                return Err(cairn_db::storage::DbError::internal(format!(
                    "archival segment {hash} could not be scanned: {error}"
                )))
            }
        }
    }
    Ok(out)
}

const PACK_PAGE_ROWS: i64 = 100;

async fn scan_history_packs(
    db: &LocalDb,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
) -> DbResult<(Vec<AffectedRecord>, HashMap<String, String>)> {
    let Some(store) = db.content_store().cloned() else {
        return Ok(Default::default());
    };
    let mut out = Vec::new();
    let mut turns = HashMap::new();
    let mut after = String::new();
    loop {
        let page: Vec<(String, String)> = db
            .query_all(
                "SELECT scope_id, content_hash FROM history_tier WHERE scope_id > ?1
                 ORDER BY scope_id LIMIT ?2",
                (after.clone(), PACK_PAGE_ROWS),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await?;
        let Some(last) = page.last().map(|(scope, _)| scope.clone()) else {
            break;
        };
        for (scope_id, hash) in page {
            let bytes = match store.get(&hash).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => {
                    log::warn!(
                        "remediation: history pack {hash} of {scope_id} is catalogued but not in the archive"
                    );
                    continue;
                }
                Err(error) => {
                    return Err(cairn_db::storage::DbError::internal(format!(
                        "history pack {hash} of {scope_id} could not be scanned: {error}"
                    )))
                }
            };
            let (snapshot, secret) = (Arc::clone(snapshot), secret.clone());
            let found = tokio::task::spawn_blocking(move || scan_pack(bytes, &snapshot, &secret))
                .await
                .map_err(|error| {
                    cairn_db::storage::DbError::internal(format!(
                        "scanning history pack {hash}: {error}"
                    ))
                })?
                .map_err(|error| {
                    cairn_db::storage::DbError::internal(format!(
                        "history pack {hash} of {scope_id} could not be scanned: {error}"
                    ))
                })?;
            out.extend(found.records);
            turns.extend(found.turns);
        }
        after = last;
    }
    Ok((out, turns))
}

struct PackScan {
    records: Vec<AffectedRecord>,
    turns: Vec<(String, String)>,
}

fn scan_pack(
    bytes: Vec<u8>,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
) -> Result<PackScan, cairn_db::storage::history_pack::PackError> {
    use cairn_db::storage::history_pack::{HistoryPack, Section};
    let pack = HistoryPack::open(bytes)?;
    let runs: Vec<String> = pack
        .manifest()
        .runs
        .iter()
        .map(|run| run.id.clone())
        .collect();
    let mut out = Vec::new();
    let mut turns = Vec::new();
    for run in runs {
        for row in pack.rows(Section::Events, &run) {
            let row = row?;
            let occurrences: usize = row
                .values()
                .map(|value| count_in_json(snapshot, secret, value))
                .sum();
            if occurrences == 0 {
                continue;
            }
            if let Some(id) = row.get("id").and_then(serde_json::Value::as_str) {
                if let Some(turn) = row.get("turn_id").and_then(serde_json::Value::as_str) {
                    turns.push((id.to_string(), turn.to_string()));
                }
                out.push(AffectedRecord {
                    sink: SinkKind::HistoryPack,
                    locator: id.to_string(),
                    occurrences,
                });
            }
        }
    }
    Ok(PackScan {
        records: out,
        turns,
    })
}

fn count_in_json(
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    value: &serde_json::Value,
) -> usize {
    match value {
        serde_json::Value::String(text) => count_occurrences(snapshot, secret, text),
        serde_json::Value::Array(items) => items
            .iter()
            .map(|item| count_in_json(snapshot, secret, item))
            .sum(),
        serde_json::Value::Object(fields) => fields
            .values()
            .map(|item| count_in_json(snapshot, secret, item))
            .sum(),
        _ => 0,
    }
}

pub fn scan_process_logs(
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    dir: &Path,
) -> Vec<AffectedRecord> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        // WHY: `.err.log` is the file the runner's service definition redirects stderr into.
        let is_log = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                (name.starts_with("cairn-") && name.ends_with(".jsonl"))
                    || name.ends_with(".err.log")
            });
        if !is_log {
            continue;
        }
        if let Some(record) = scan_file(&path, SinkKind::ProcessLog, snapshot, secret) {
            out.push(record);
        }
    }
    out.sort_by(|a, b| a.locator.cmp(&b.locator));
    out
}

fn scan_execution_logs(
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
    roots: &InventoryRoots,
) -> Vec<AffectedRecord> {
    use cairn_common::home_retention::{EXECUTION_OUTPUTS_DIR, LEGACY_TERMINAL_OUTPUT_DIR};
    let mut dirs = Vec::new();
    if let Some(home) = roots.scratch_root.parent() {
        dirs.push(home.join(EXECUTION_OUTPUTS_DIR));
        dirs.push(home.join(LEGACY_TERMINAL_OUTPUT_DIR));
    }
    if let Some(build) = &roots.build_root {
        if cairn_common::executor_paths::read_build_root_marker(&build.path)
            .is_ok_and(|id| id == build.id)
        {
            dirs.push(build.path.join(EXECUTION_OUTPUTS_DIR));
        }
    }
    if let Ok(jobs) = std::fs::read_dir(&roots.scratch_root) {
        dirs.extend(jobs.flatten().map(|job| job.path().join("terminals")));
    }
    let mut out = Vec::new();
    for dir in dirs {
        let Ok(logs) = std::fs::read_dir(&dir) else {
            continue;
        };
        for log in logs.flatten() {
            let path = log.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("log") {
                continue;
            }
            if let Some(record) = scan_file(&path, SinkKind::TerminalLog, snapshot, secret) {
                out.push(record);
            }
        }
    }
    out.sort_by(|a, b| a.locator.cmp(&b.locator));
    out
}

const FILE_SCAN_CHUNK: usize = 256 * 1024;

fn scan_file(
    path: &Path,
    sink: SinkKind,
    snapshot: &Arc<RegistrySnapshot>,
    secret: &SecretId,
) -> Option<AffectedRecord> {
    use std::io::Read;

    if snapshot.is_empty() {
        return None;
    }
    let mut file = std::fs::File::open(path).ok()?;
    let mut scrubber = StreamingScrubber::with_snapshot(Arc::clone(snapshot));
    let mut buffer = vec![0u8; FILE_SCAN_CHUNK];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                let _ = scrubber.push(&buffer[..read]);
            }
            Err(_) => return None,
        }
    }
    let _ = scrubber.flush();
    let occurrences = occurrences_of(&scrubber, secret);
    (occurrences > 0).then(|| AffectedRecord {
        sink,
        locator: display_path(path),
        occurrences,
    })
}

fn display_path(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_common::security::{SecretCategory, SecretMaterial, SecretRegistry};

    pub const VALUE: &str = "sk-live-Qa9Zm2Xp7Lr4Kt8Wd3Nv";

    pub fn registry_with(id: &str, value: &str) -> (SecretRegistry, SecretId) {
        let registry = SecretRegistry::new();
        let secret_id = SecretId::new(id);
        let guard = registry
            .register(
                secret_id.clone(),
                SecretCategory::ProviderKey,
                "test".to_string(),
                SecretMaterial::from_string(value.to_string()),
            )
            .expect("registerable");
        guard.retain_for_process();
        (registry, secret_id)
    }

    pub async fn packed_leak(db: &LocalDb, prefix: &str) -> String {
        use cairn_db::storage::history_pack::testing::{publish_for_test, seed_fixture_execution};
        let names = seed_fixture_execution(db, prefix).await;
        db.execute(
            "UPDATE events SET data = ?1 WHERE id = ?2",
            (
                serde_json::json!({"eventType": "user", "content": format!("use {VALUE} now")})
                    .to_string(),
                names.plain.clone(),
            ),
        )
        .await
        .unwrap();
        publish_for_test(db, "exec-1").await;
        names.plain
    }

    pub fn empty_roots() -> InventoryRoots {
        InventoryRoots {
            log_dir: tempfile::tempdir().unwrap().keep(),
            scratch_root: tempfile::tempdir().unwrap().keep(),
            build_root: None,
        }
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;
    use cairn_common::security::{SecretCategory, SecretMaterial, SecretRegistry};
    #[test]
    fn counting_finds_encoded_forms_too() {
        use base64::Engine;
        let (registry, secret) = registry_with("provider-key", VALUE);
        let snapshot = registry.snapshot();
        let encoded = base64::engine::general_purpose::STANDARD.encode(VALUE);
        assert!(count_occurrences(&snapshot, &secret, &encoded) > 0);
    }
    #[test]
    fn another_secrets_occurrences_are_not_attributed_to_this_one() {
        let registry = SecretRegistry::new();
        let mine = SecretId::new("mine");
        let theirs = SecretId::new("theirs");
        registry
            .register(
                mine.clone(),
                SecretCategory::ProviderKey,
                "test".to_string(),
                SecretMaterial::from_string(VALUE.to_string()),
            )
            .expect("registerable")
            .retain_for_process();
        registry
            .register(
                theirs.clone(),
                SecretCategory::ProviderKey,
                "test".to_string(),
                SecretMaterial::from_string("other-Zx91Kd73Lm52Qp".to_string()),
            )
            .expect("registerable")
            .retain_for_process();
        let snapshot = registry.snapshot();

        assert_eq!(
            count_occurrences(&snapshot, &mine, "carries other-Zx91Kd73Lm52Qp only"),
            0
        );
        assert_eq!(
            count_occurrences(&snapshot, &theirs, "carries other-Zx91Kd73Lm52Qp only"),
            1
        );
    }
    #[test]
    fn an_empty_registry_finds_nothing() {
        let registry = SecretRegistry::new();
        let snapshot = registry.snapshot();
        assert_eq!(
            count_occurrences(&snapshot, &SecretId::new("gone"), VALUE),
            0
        );
    }
    #[test]
    fn a_file_scan_reports_a_path_and_a_count_and_no_content() {
        let (registry, secret) = registry_with("provider-key", VALUE);
        let snapshot = registry.snapshot();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cairn-runner.2026-01-01.jsonl");
        std::fs::write(
            &path,
            format!("{{\"message\":\"connecting with {VALUE}\"}}\nsecond line\n"),
        )
        .unwrap();

        let record = scan_file(&path, SinkKind::ProcessLog, &snapshot, &secret).expect("a match");
        assert_eq!(record.sink, SinkKind::ProcessLog);
        assert_eq!(record.occurrences, 1);
        assert_eq!(record.locator, path.to_string_lossy());
        assert!(!record.locator.contains(VALUE));
    }
    #[tokio::test]
    async fn a_secret_in_a_store_held_segment_is_found_once_and_withheld() {
        use cairn_core_base::archival::testing::{
            archive, insert_event, load_events, migrated_test_db, seed_chain, system_prompt,
        };
        use cairn_db::storage::quarantine::{quarantine, QuarantineSet, ARCHIVAL_BLOB_SINK};

        let (registry, secret) = registry_with("prompt-key", VALUE);
        let snapshot = registry.snapshot();
        let db = migrated_test_db("remediation-store-segment.db").await;
        seed_chain(&db, "/nonexistent", false).await;
        let leaked = format!("use key {VALUE} for the provider. ").repeat(20);
        let (prompt, _) = system_prompt(&[
            ("backend_base", &"BACKEND-BASE ".repeat(200)),
            ("cairn", leaked.as_str()),
            ("dynamic", "\n\ncwd=/work"),
        ]);
        insert_event(&db, "sp", "run", 1, 1, "system:prompt", &prompt).await;
        archive(&db, None).await.unwrap();
        let hash = cairn_db::storage::content_store::content_hash(leaked.as_bytes());
        assert!(db
            .content_store()
            .unwrap()
            .get(&hash)
            .await
            .unwrap()
            .is_some());

        let roots = InventoryRoots {
            log_dir: tempfile::tempdir().unwrap().keep(),
            scratch_root: tempfile::tempdir().unwrap().keep(),
            build_root: None,
        };
        let found = take_inventory_in(&db, &snapshot, &secret, &roots)
            .await
            .unwrap();
        let segments: Vec<&AffectedRecord> = found
            .records
            .iter()
            .filter(|record| record.sink == SinkKind::ArchivalBlob)
            .collect();
        assert_eq!(segments.len(), 1, "{:?}", found.records);
        assert_eq!(segments[0].locator, hash);
        assert_eq!(segments[0].occurrences, 20);

        db.execute(
            "INSERT INTO archival_blobs(hash, content, created_at) VALUES (?1, ?2, 1)",
            (
                hash.clone(),
                cairn_db::turso::Value::Blob(
                    cairn_db::storage::compress(leaked.as_bytes()).unwrap(),
                ),
            ),
        )
        .await
        .unwrap();
        let again = take_inventory_in(&db, &snapshot, &secret, &roots)
            .await
            .unwrap();
        let count = again
            .records
            .iter()
            .filter(|record| record.sink == SinkKind::ArchivalBlob)
            .count();
        assert_eq!(count, 1, "never double-counted");

        quarantine().install_for(
            db.path(),
            QuarantineSet::from_entries([(
                ARCHIVAL_BLOB_SINK.to_string(),
                hash.clone(),
                "incident-store-segment".to_string(),
            )]),
        );
        let served = cairn_db::storage::reconstruct_events(&db, load_events(&db).await).await;
        assert!(!served[0].data.contains(VALUE), "withheld on read");
        assert!(served[0].data.contains("incident-store-segment"));
        quarantine().install_for(db.path(), QuarantineSet::from_entries(Vec::new()));
    }
    async fn outbox_ops(db: &LocalDb, source_id: &str) -> Vec<String> {
        db.query_all(
            "SELECT op FROM search_outbox WHERE source_id = ?1 ORDER BY created_at",
            (source_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }
    #[tokio::test]
    async fn a_leak_found_only_in_a_pack_loses_its_turn_vector_and_search_document() {
        use cairn_db::storage::history_pack::testing::{archive_for_test, resolve_fixture_issue};

        let (registry, secret) = registry_with("packed-only-key", VALUE);
        let snapshot = registry.snapshot();
        let db = cairn_db::storage::migrated_test_db("remediation-packed-only.db").await;
        let leaked = packed_leak(&db, "pko").await;
        resolve_fixture_issue(&db, 1).await;
        archive_for_test(&db).await;

        let found = take_inventory_in(&db, &snapshot, &secret, &empty_roots())
            .await
            .unwrap();
        let records: Vec<(SinkKind, &str)> = found
            .records
            .iter()
            .map(|record| (record.sink, record.locator.as_str()))
            .collect();
        assert_eq!(records, [(SinkKind::HistoryPack, leaked.as_str())]);
        assert_eq!(
            found.packed_turns.get(&leaked).map(String::as_str),
            Some("turn-1")
        );

        db.execute("DELETE FROM search_outbox", ()).await.unwrap();
        let rebuilt = super::super::rebuild::rebuild_derived(&db, &found).await;
        let vectors = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM turn_embeddings WHERE turn_id = 'turn-1'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(vectors, Some(0), "the vector made from the credential");
        assert_eq!(outbox_ops(&db, &leaked).await, ["delete"]);
        assert_eq!(
            rebuilt.sinks,
            [SinkKind::Embedding.as_str(), SinkKind::SearchIndex.as_str()]
        );
    }
    #[tokio::test]
    async fn a_leak_still_hot_is_reindexed_not_deleted() {
        let (registry, secret) = registry_with("packed-hot-key", VALUE);
        let snapshot = registry.snapshot();
        let db = cairn_db::storage::migrated_test_db("remediation-packed-hot.db").await;
        let leaked = packed_leak(&db, "pkh").await;

        let found = take_inventory_in(&db, &snapshot, &secret, &empty_roots())
            .await
            .unwrap();
        db.execute("DELETE FROM search_outbox", ()).await.unwrap();
        super::super::rebuild::rebuild_derived(&db, &found).await;
        assert_eq!(outbox_ops(&db, &leaked).await, ["upsert"]);
    }
    #[tokio::test]
    async fn releasing_a_quarantine_drops_the_unevicted_pack_for_a_repack() {
        use crate::security::remediation::store::{open_incident, DiscoveredVia};
        use cairn_db::storage::history_pack::catalog::tier_entry;
        use cairn_db::storage::quarantine::{quarantine_record, HISTORY_PACK_SINK};

        let db = cairn_db::storage::migrated_test_db("remediation-pack-release.db").await;
        let leaked = packed_leak(&db, "rel").await;
        let incident = open_incident(
            &db,
            "pack-key",
            None,
            DiscoveredVia::Declared,
            None,
            None,
            1,
        )
        .await
        .unwrap();

        quarantine_record(&db, HISTORY_PACK_SINK, &leaked, &incident, 1)
            .await
            .unwrap();
        assert!(
            super::super::release(&db, &incident, SinkKind::HistoryPack, &leaked, "operator")
                .await
                .unwrap()
        );
        assert_eq!(
            tier_entry(&db, "exec-1").await.unwrap(),
            None,
            "the pack was made while the event was withheld, so it must be rebuilt"
        );
        for table in ["history_tier_runs", "history_tier_sessions"] {
            assert_eq!(
                db.query_opt_i64(
                    format!("SELECT COUNT(*) FROM {table} WHERE scope_id = 'exec-1'"),
                    ()
                )
                .await
                .unwrap(),
                Some(0),
                "{table}: the dropped scope's mappings go with its row"
            );
        }

        cairn_db::storage::history_pack::testing::publish_for_test(&db, "exec-1").await;
        db.execute("UPDATE history_tier SET evicted_at = 5", ())
            .await
            .unwrap();
        quarantine_record(&db, HISTORY_PACK_SINK, &leaked, &incident, 2)
            .await
            .unwrap();
        assert!(
            super::super::release(&db, &incident, SinkKind::HistoryPack, &leaked, "operator")
                .await
                .unwrap()
        );
        assert!(tier_entry(&db, "exec-1").await.unwrap().is_some());
    }
    #[test]
    fn a_file_scan_finds_a_credential_split_across_a_read_chunk() {
        let (registry, secret) = registry_with("provider-key", VALUE);
        let snapshot = registry.snapshot();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cairn-app.2026-01-01.jsonl");

        let padding = "x".repeat(FILE_SCAN_CHUNK - (VALUE.len() / 2));
        std::fs::write(&path, format!("{padding}{VALUE} trailing")).unwrap();

        let record = scan_file(&path, SinkKind::ProcessLog, &snapshot, &secret)
            .expect("a credential spanning a chunk boundary is still found");
        assert_eq!(record.occurrences, 1);
    }
}
