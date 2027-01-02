use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use cairn_common::workspace_teardown::export::{
    ExportError, ExportReport, ExportSpec, S3ExportPointer,
};
use cairn_config::storage::{load_storage_settings, StorageBackendSettings};
use cairn_db::storage::history_pack::{HistoryPack, Section};
use rusqlite::{types::ValueRef, Connection, OpenFlags, OptionalExtension};
use serde_json::{json, Map, Value};

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::export_scrub::ExportScrub;

const FORMAT_VERSION: u32 = 1;
const RECORDS_PER_FILE: usize = 128;
const CHUNK_BYTES: usize = 4 * 1024 * 1024;
const ARCHIVE_BLOB_BYTES: u64 = 4 * 1024 * 1024;
const ARCHIVE_DECODE_BYTES: u64 = 512 * 1024 * 1024;
const ARCHIVE_TOTAL_BYTES: u64 = 256 * 1024 * 1024;

type Output<'a> = dyn FnMut(&Path, &[u8]) -> Result<(), ExportError> + 'a;

#[derive(Default)]
pub(super) struct ReadableReport {
    counts: BTreeMap<String, u64>,
    artifacts: Vec<PathBuf>,
    omissions: BTreeSet<String>,
    pointers: BTreeMap<String, BTreeSet<String>>,
}

impl ReadableReport {
    pub(super) fn record_sqlite_projection(
        &mut self,
        workspace_rows: u64,
        thread_rows: u64,
        thread_stores: u64,
    ) {
        self.counts.insert("workspaceRows".into(), workspace_rows);
        self.counts.insert("threadRows".into(), thread_rows);
        self.counts.insert("threadStores".into(), thread_stores);
    }
}

struct Archive {
    home: PathBuf,
    managed_relative: Option<PathBuf>,
    s3: bool,
    budget: u64,
    decode_budget: u64,
}

impl Archive {
    fn load(
        orch: &Orchestrator,
        report: &mut ReadableReport,
        scrub: &ExportScrub,
    ) -> Result<Self, ExportError> {
        let home = orch
            .config_dir
            .as_path()
            .canonicalize()
            .map_err(|_| ExportError::Capture)?;
        let configured = cairn_config::settings::load_archive_settings(orch.config_dir.as_path())
            .root(orch.config_dir.as_path());
        let root = configured.canonicalize().unwrap_or_else(|_| {
            configured
                .strip_prefix(orch.config_dir.as_path())
                .map_or_else(|_| configured.clone(), |relative| home.join(relative))
        });
        let managed_relative = root
            .strip_prefix(&home)
            .ok()
            .filter(|path| !path.as_os_str().is_empty())
            .map(Path::to_path_buf);
        if managed_relative.is_none() {
            report.omissions.insert(format!(
                "External archive payload omitted: {}",
                scrub.text(root.to_string_lossy().into_owned())
            ));
        }
        let storage =
            load_storage_settings(orch.config_dir.as_path()).map_err(|_| ExportError::Capture)?;
        let s3 = matches!(storage.backend, StorageBackendSettings::S3 { .. });
        if s3 {
            report.omissions.insert(
                "S3 archive payload omitted; remote object availability was not checked.".into(),
            );
        }
        Ok(Self {
            home,
            managed_relative,
            s3,
            budget: ARCHIVE_TOTAL_BYTES,
            decode_budget: ARCHIVE_DECODE_BYTES,
        })
    }

    fn record_pointer(
        &self,
        report: &mut ReadableReport,
        hash: &str,
        record: String,
        scrub: &ExportScrub,
    ) {
        if self.s3 && valid_hash(hash) && scrub.is_unchanged(hash) {
            report
                .pointers
                .entry(format!("sha256:{hash}"))
                .or_default()
                .insert(scrub.text(record));
        }
    }

    fn read_segment(&mut self, hash: &str) -> Option<String> {
        String::from_utf8(
            self.read_object(hash, cairn_db::storage::quarantine::ARCHIVAL_BLOB_SINK)?,
        )
        .ok()
    }

    fn read_object(&mut self, hash: &str, sink: &str) -> Option<Vec<u8>> {
        if !valid_hash(hash)
            || self.budget == 0
            || cairn_db::storage::quarantine::quarantine()
                .snapshot()
                .withheld_by(sink, hash)
                .is_some()
        {
            return None;
        }
        let limit = ARCHIVE_BLOB_BYTES.min(self.budget);
        let bytes = read_local(&self.home, self.managed_relative.as_deref()?, hash, limit)?;
        self.budget = self.budget.saturating_sub(bytes.len() as u64);
        (cairn_db::storage::content_store::content_hash(&bytes) == hash).then_some(bytes)
    }
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(unix)]
fn read_local(home: &Path, root: &Path, hash: &str, limit: u64) -> Option<Vec<u8>> {
    use rustix::fs::{open, openat, Mode, OFlags};
    use std::io::Read;

    let directory = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut fd = open("/", directory, Mode::empty()).ok()?;
    for component in home.components() {
        match component {
            Component::RootDir => {}
            Component::Normal(part) => fd = openat(&fd, part, directory, Mode::empty()).ok()?,
            _ => return None,
        }
    }
    for component in root.join("objects").join(&hash[..2]).components() {
        let Component::Normal(part) = component else {
            return None;
        };
        fd = openat(&fd, part, directory, Mode::empty()).ok()?;
    }
    let fd = openat(
        fd,
        hash,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .ok()?;
    let file = std::fs::File::from(fd);
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() > limit {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= limit).then_some(bytes)
}

#[cfg(not(unix))]
fn read_local(_: &Path, _: &Path, _: &str, _: u64) -> Option<Vec<u8>> {
    None
}

fn path_text(path: &Path) -> Result<String, ExportError> {
    let mut components = Vec::new();
    for component in path.components() {
        let Component::Normal(name) = component else {
            return Err(ExportError::scrub());
        };
        components.push(name.to_str().ok_or(ExportError::scrub())?);
    }
    if components.is_empty() {
        return Err(ExportError::scrub());
    }
    Ok(components.join("/"))
}

fn projected_value(value: ValueRef<'_>) -> Result<Value, ExportError> {
    match value {
        ValueRef::Null => Ok(Value::Null),
        ValueRef::Integer(value) => Ok(value.into()),
        ValueRef::Real(value) => serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or(ExportError::UnsupportedSchema),
        ValueRef::Text(value) => std::str::from_utf8(value)
            .map(|s| Value::String(s.to_owned()))
            .map_err(|_| ExportError::scrub()),
        ValueRef::Blob(_) => Err(ExportError::UnsupportedSchema),
    }
}

struct Renderer<'a, 'output> {
    report: ReadableReport,
    archive: Archive,
    scrub: &'a ExportScrub,
    output: &'a mut Output<'output>,
    readable: bool,
}

impl Renderer<'_, '_> {
    fn write_chunk(
        &mut self,
        family: &str,
        source: &str,
        slug: &str,
        chunk: usize,
        records: &[Value],
    ) -> Result<(), ExportError> {
        if !self.readable {
            return Ok(());
        }
        let base = format!("readable/{family}/{slug}-{chunk:06}");
        let document = self.scrub.checked_json(json!({"version": FORMAT_VERSION, "family": family, "source": source, "records": records}))?;
        let markdown = markdown_document(family, &document, self.scrub)?;
        for (ext, data) in [("json", document), ("md", markdown)] {
            let path = PathBuf::from(format!("{base}.{ext}"));
            if !self.scrub.is_unchanged(&path_text(&path)?) {
                return Err(ExportError::scrub());
            }
            (self.output)(&path, data.as_bytes())?;
            self.report.artifacts.push(path);
        }
        Ok(())
    }

    fn rows(
        &mut self,
        conn: &Connection,
        table: &str,
        family: &str,
        source: &str,
        slug: &str,
    ) -> Result<(), ExportError> {
        let mut statement = conn
            .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
            .map_err(|_| ExportError::Verify)?;
        let names: Vec<_> = statement
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut rows = statement.query([]).map_err(|_| ExportError::Verify)?;
        let mut records = Vec::new();
        let mut bytes = 0;
        let mut chunk = 0;
        let mut count = 0;
        while let Some(row) = rows.next().map_err(|_| ExportError::Verify)? {
            let mut record = Map::new();
            for (index, name) in names.iter().enumerate() {
                record.insert(
                    name.clone(),
                    projected_value(row.get_ref(index).map_err(|_| ExportError::Verify)?)?,
                );
            }
            if table == "events" {
                self.transcript(conn, &mut record)?;
            }
            if self.readable {
                let record = self.scrub.json(Value::Object(record));
                bytes += record.to_string().len();
                records.push(record);
                if records.len() == RECORDS_PER_FILE || bytes >= CHUNK_BYTES {
                    self.write_chunk(family, source, slug, chunk, &records)?;
                    records.clear();
                    bytes = 0;
                    chunk += 1;
                }
            }
            count += 1;
        }
        if chunk == 0 || !records.is_empty() {
            self.write_chunk(family, source, slug, chunk, &records)?;
        }
        *self.report.counts.entry(family.to_owned()).or_default() += count;
        Ok(())
    }

    fn transcript(
        &mut self,
        conn: &Connection,
        record: &mut Map<String, Value>,
    ) -> Result<(), ExportError> {
        let Some(raw) = record.get("data").and_then(Value::as_str) else {
            return Ok(());
        };
        let Ok(data) = serde_json::from_str::<Value>(raw) else {
            return Ok(());
        };
        if record.get("storage_mode").and_then(Value::as_str) == Some("gitcoord")
            && record.get("content_commit").is_none_or(Value::is_null)
        {
            let id = record.get("id").and_then(Value::as_str).unwrap_or_default();
            let mut segments = Map::new();
            let quarantine = cairn_db::storage::quarantine::quarantine().snapshot();
            for hash in cairn_db::storage::events::reconstruct::segment_hashes(raw) {
                self.archive.record_pointer(
                    &mut self.report,
                    &hash,
                    format!("event:{id}"),
                    self.scrub,
                );
                if self.readable {
                    let payload = if !valid_hash(&hash)
                        || quarantine
                            .withheld_by(cairn_db::storage::quarantine::ARCHIVAL_BLOB_SINK, &hash)
                            .is_some()
                    {
                        None
                    } else {
                        conn.prepare_cached(
                            "SELECT content FROM archival_blobs WHERE hash = ?1 LIMIT 1",
                        )
                        .and_then(|mut statement| {
                            statement
                                .query_row([&hash], |row| row.get::<_, Option<String>>(0))
                                .optional()
                        })
                        .map_err(|_| ExportError::Verify)?
                        .flatten()
                        .or_else(|| self.archive.read_segment(&hash))
                    };
                    if let Some(payload) = payload {
                        segments.insert(hash, Value::String(payload));
                    } else {
                        self.report.omissions.insert("Some transcript archive segments were unavailable, withheld, or over the local read budget.".into());
                    }
                }
            }
            if !segments.is_empty() {
                record.insert("localArchiveSegments".into(), Value::Object(segments));
            }
        } else if record
            .get("storage_mode")
            .and_then(Value::as_str)
            .is_some_and(|mode| mode != "full")
        {
            self.report.omissions.insert("Transcript entries with unresolved archive coordinates include their projected database metadata.".into());
        }
        record.insert("data".into(), data);
        Ok(())
    }

    fn history_packs(&mut self, conn: &Connection) -> Result<(), ExportError> {
        let mut stmt = conn
            .prepare(
                "SELECT scope_id, content_hash, evicted_at FROM history_tier ORDER BY scope_id",
            )
            .map_err(|_| ExportError::Verify)?;
        let mut rows = stmt.query([]).map_err(|_| ExportError::Verify)?;
        let mut ordinal = 0;
        while let Some(row) = rows.next().map_err(|_| ExportError::Verify)? {
            let scope = row.get::<_, String>(0).map_err(|_| ExportError::Verify)?;
            let hash = row.get::<_, String>(1).map_err(|_| ExportError::Verify)?;
            let evicted = row
                .get::<_, Option<i64>>(2)
                .map_err(|_| ExportError::Verify)?
                .is_some();
            self.archive.record_pointer(
                &mut self.report,
                &hash,
                format!("history:{scope}"),
                self.scrub,
            );
            if self.readable && evicted {
                if let Some(pack) = self
                    .archive
                    .read_object(&hash, cairn_db::storage::quarantine::HISTORY_PACK_SINK)
                    .and_then(|bytes| HistoryPack::open(bytes).ok())
                {
                    let required = pack
                        .index()
                        .iter()
                        .filter(|entry| entry.section == Section::Events)
                        .try_fold(0_u64, |total, entry| total.checked_add(entry.raw_len));
                    if let Some(required) = required.filter(|n| *n <= self.archive.decode_budget) {
                        self.archive.decode_budget -= required;
                        self.pack_events(&pack, &scope, ordinal)?;
                        ordinal += 1;
                        continue;
                    }
                }
                self.report.omissions.insert("Some evicted transcript packs were unavailable, withheld, or over the local read budget.".into());
            }
        }
        Ok(())
    }

    fn pack_events(
        &mut self,
        pack: &HistoryPack,
        scope: &str,
        ordinal: usize,
    ) -> Result<(), ExportError> {
        use cairn_db::storage::quarantine::{quarantine, TRANSCRIPT_EVENT_SINK};
        let quarantine = quarantine().snapshot();
        let mut records = Vec::new();
        let mut bytes = 0;
        let mut chunk = 0;
        let slug = format!("archive-{ordinal:06}");
        let keys: BTreeSet<_> = pack
            .index()
            .iter()
            .filter(|entry| entry.section == Section::Events)
            .map(|entry| entry.key.as_str())
            .collect();
        for key in keys {
            for row in pack.rows(Section::Events, key) {
                let mut row = row.map_err(|_| ExportError::Verify)?;
                let id = row
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or(ExportError::Verify)?;
                if quarantine.withheld_by(TRANSCRIPT_EVENT_SINK, id).is_some() {
                    row.insert(
                        "data".into(),
                        Value::String("[withheld: disclosure quarantine]".into()),
                    );
                }
                row.retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "id" | "run_id"
                            | "session_id"
                            | "sequence"
                            | "timestamp"
                            | "event_type"
                            | "data"
                            | "parent_tool_use_id"
                            | "turn_id"
                            | "created_at"
                            | "reconstruction"
                    )
                });
                if let Some(raw) = row.get("data").and_then(Value::as_str) {
                    if let Ok(data) = serde_json::from_str(raw) {
                        row.insert("data".into(), data);
                    }
                }
                let value = self.scrub.json(Value::Object(row));
                bytes += value.to_string().len();
                records.push(value);
                *self.report.counts.entry("transcripts".into()).or_default() += 1;
                if records.len() == RECORDS_PER_FILE || bytes >= CHUNK_BYTES {
                    self.write_chunk("transcripts", scope, &slug, chunk, &records)?;
                    records.clear();
                    bytes = 0;
                    chunk += 1;
                }
            }
        }
        if !records.is_empty() {
            self.write_chunk("transcripts", scope, &slug, chunk, &records)?;
        }
        Ok(())
    }

    fn pack_pointers(&mut self, conn: &Connection) -> Result<(), ExportError> {
        if !self.archive.s3 {
            return Ok(());
        }
        let mut stmt = conn.prepare("SELECT execution_id, pack_hash FROM execution_history WHERE pack_hash IS NOT NULL ORDER BY execution_id").map_err(|_| ExportError::Verify)?;
        let mut rows = stmt.query([]).map_err(|_| ExportError::Verify)?;
        while let Some(row) = rows.next().map_err(|_| ExportError::Verify)? {
            let id = row.get::<_, String>(0).map_err(|_| ExportError::Verify)?;
            let hash = row.get::<_, String>(1).map_err(|_| ExportError::Verify)?;
            self.archive.record_pointer(
                &mut self.report,
                &hash,
                format!("execution:{id}"),
                self.scrub,
            );
        }
        Ok(())
    }
}

pub(super) fn render(
    orch: &Orchestrator,
    spec: &ExportSpec,
    files: &[(PathBuf, PathBuf)],
    scrub: &ExportScrub,
    output: &mut Output<'_>,
) -> Result<ReadableReport, ExportError> {
    let mut report = ReadableReport::default();
    let archive = Archive::load(orch, &mut report, scrub)?;
    let mut renderer = Renderer {
        report,
        archive,
        scrub,
        output,
        readable: spec.json_markdown,
    };
    for (position, (relative, actual)) in files.iter().enumerate() {
        let conn = Connection::open_with_flags(actual, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| ExportError::Verify)?;
        if relative != Path::new(super::layout::MAIN_DB) {
            if spec.json_markdown {
                let source = path_text(relative)?;
                let slug = format!("store-{position:06}");
                for table in ["intent", "journal", "headlines"] {
                    if conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)", [table], |r| r.get::<_, bool>(0)).map_err(|_| ExportError::Verify)? {
                        renderer.rows(&conn, table, &format!("thread-{table}"), &source, &slug)?;
                    }
                }
            }
        } else {
            for (table, family) in [
                ("threads", "threads"),
                ("issues", "issues"),
                ("messages", "messages"),
                ("tenets", "tenets"),
                ("events", "transcripts"),
            ] {
                if spec.json_markdown || table == "events" {
                    renderer.rows(&conn, table, family, "workspace", "workspace")?;
                }
            }
            renderer.pack_pointers(&conn)?;
            renderer.history_packs(&conn)?;
        }
    }
    if spec.json_markdown {
        let mut skills = orch
            .list_skill_configs(None, None)
            .map_err(|_| ExportError::Capture)?;
        skills.sort_by(|a, b| {
            (&a.workspace_id, &a.project_id, &a.id).cmp(&(&b.workspace_id, &b.project_id, &b.id))
        });
        renderer
            .report
            .counts
            .insert("skills".into(), skills.len() as u64);
        for (chunk, skills) in skills.chunks(RECORDS_PER_FILE).enumerate() {
            let records = skills
                .iter()
                .map(|skill| serde_json::to_value(skill).map_err(|_| ExportError::scrub()))
                .collect::<Result<Vec<_>, _>>()?;
            renderer.write_chunk("skills", "workspace", "workspace", chunk, &records)?;
        }
    }
    renderer.report.omissions.insert(
        "Execution pack payloads and unreconstructed transcript coordinates are not included."
            .into(),
    );
    Ok(renderer.report)
}

fn markdown_document(title: &str, json: &str, scrub: &ExportScrub) -> Result<String, ExportError> {
    let fence = "`".repeat(
        1 + json
            .split(|ch| ch != '`')
            .map(str::len)
            .max()
            .unwrap_or_default()
            .max(2),
    );
    scrub.check_rendered(format!("# {title}\n\n{fence}json\n{json}\n{fence}\n"))
}

pub(super) fn manifest(
    spec: &ExportSpec,
    sqlite_paths: Vec<PathBuf>,
    readable: ReadableReport,
    scrub: &ExportScrub,
    output: &mut Output<'_>,
) -> Result<ExportReport, ExportError> {
    let mut inventory = Vec::new();
    let manifest_json = PathBuf::from("manifest.json");
    let manifest_markdown = spec.json_markdown.then(|| PathBuf::from("manifest.md"));
    for path in sqlite_paths
        .iter()
        .chain(readable.artifacts.iter())
        .chain([&manifest_json])
        .chain(manifest_markdown.iter())
    {
        let path = path_text(path)?;
        if !scrub.is_unchanged(&path) {
            return Err(ExportError::scrub());
        }
        inventory.push(path);
    }
    let redaction_notes = vec![
        "Credential fields are excluded and known secret forms are scrubbed from free-form data."
            .to_owned(),
        "Unknown historical secrets cannot be proven absent by pattern matching.".to_owned(),
    ];
    let mut omissions = readable.omissions;
    omissions.insert("Opaque binary cells are exported as null.".to_owned());
    omissions.insert("Unrecognized Git remote formats are exported as null.".to_owned());
    let omission_notes: Vec<_> = omissions.into_iter().collect();
    let s3_pointers = readable
        .pointers
        .keys()
        .map(|locator| S3ExportPointer {
            locator: locator.clone(),
        })
        .collect();
    let document = scrub.checked_json(json!({
        "version": FORMAT_VERSION,
        "exportedAt": chrono::Utc::now().to_rfc3339(),
        "formats": { "sqlite": spec.sqlite, "jsonMarkdown": spec.json_markdown },
        "artifacts": inventory,
        "counts": readable.counts,
        "redactionNotes": redaction_notes,
        "redactionMatches": scrub.replacements(),
        "omissions": omission_notes,
        "s3Pointers": readable.pointers.into_iter().map(|(locator, records)| json!({
            "locator": locator, "records": records, "availability": "unverified", "payload": "omitted"
        })).collect::<Vec<_>>(),
    }))?;
    if let Some(path) = &manifest_markdown {
        let markdown = markdown_document("Workspace export manifest", &document, scrub)?;
        output(path, markdown.as_bytes())?;
    }
    output(&manifest_json, document.as_bytes())?;
    Ok(ExportReport {
        canonical_folder: spec.destination.clone(),
        sqlite_paths,
        manifest_json,
        manifest_markdown,
        counts: readable.counts,
        redaction_notes,
        omission_notes,
        s3_pointers,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use cairn_core::security::export_scrub::ExportScrubSeed;

    #[test]
    fn transcript_payload_comes_from_the_managed_archive_without_following_links() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path().canonicalize().unwrap();
        let secret = "export-segment-test-QvhT2c7";
        let payload = format!("ordinary transcript text with {secret}");
        let hash = cairn_db::storage::content_store::content_hash(payload.as_bytes());
        let dir = home.join("archive/objects").join(&hash[..2]);
        std::fs::create_dir_all(&dir).unwrap();
        let object = dir.join(&hash);
        let target = home.join("unmanaged").join(&hash);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, &payload).unwrap();
        std::os::unix::fs::symlink(&target, &object).unwrap();
        let mut archive = Archive {
            home,
            managed_relative: Some(PathBuf::from("archive")),
            s3: true,
            budget: ARCHIVE_TOTAL_BYTES,
            decode_budget: ARCHIVE_DECODE_BYTES,
        };
        assert!(archive.read_segment(&hash).is_none());

        std::fs::remove_file(&object).unwrap();
        std::fs::write(&object, &payload).unwrap();
        let mut seed = ExportScrubSeed::default();
        seed.add_sensitive(secret.as_bytes()).unwrap();
        let scrub = seed.finish().unwrap();
        let mut output = |_: &Path, _: &[u8]| Ok(());
        let mut renderer = Renderer {
            report: ReadableReport::default(),
            archive,
            scrub: &scrub,
            output: &mut output,
            readable: true,
        };
        let mut record = Map::new();
        record.insert("id".into(), Value::String(format!("event-{secret}")));
        record.insert("storage_mode".into(), Value::String("gitcoord".into()));
        record.insert(
            "data".into(),
            Value::String(json!({"segments": [{"hash": hash}]}).to_string()),
        );
        let conn = Connection::open_in_memory().unwrap();
        conn.execute("CREATE TABLE archival_blobs (hash TEXT, content TEXT)", [])
            .unwrap();
        renderer.transcript(&conn, &mut record).unwrap();
        let safe = scrub.checked_json(Value::Object(record)).unwrap();
        assert!(safe.contains("ordinary transcript text with [REDACTED]"));
        assert!(!safe.contains(secret));
        assert_eq!(
            renderer.report.pointers[&format!("sha256:{hash}")],
            BTreeSet::from(["event:event-[REDACTED]".to_owned()]),
        );
        conn.execute(
            "INSERT INTO archival_blobs VALUES (?1, 'projected segment wins')",
            [&hash],
        )
        .unwrap();
        let mut db_record = Map::from_iter([
            ("storage_mode".into(), Value::String("gitcoord".into())),
            (
                "data".into(),
                Value::String(json!({"segments": [{"hash": hash}]}).to_string()),
            ),
        ]);
        renderer.transcript(&conn, &mut db_record).unwrap();
        assert_eq!(
            db_record["localArchiveSegments"][&hash],
            "projected segment wins"
        );
    }
}
