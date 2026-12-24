use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::Duration,
};

use cairn_common::workspace_teardown::export::{ExportError, SecretLocator};
use cairn_core_base::threads::store;
use cairn_db::{
    storage::{snapshot::SnapshotError, LocalDb, MaintenanceRead, TrackedConnection},
    turso::{Builder, Connection, Value},
};
use tokio::sync::mpsc;

use super::{
    export_failure,
    schema::{inventory, quote, thread_inventory, Disposition, Table},
    scrub::{ExportScrub, ExportScrubSeed},
};

enum Source {
    Tracked(TrackedConnection),
    Existing {
        conn: Connection,
        _open_guard: Arc<tokio::sync::MutexGuard<'static, ()>>,
    },
}

impl Source {
    fn conn(&self) -> &Connection {
        match self {
            Self::Tracked(conn) => conn,
            Self::Existing { conn, .. } => conn,
        }
    }
}

pub(super) struct CapturedDb {
    source: Arc<Source>,
    tables: Vec<Table>,
    main: bool,
}

pub(super) struct CapturedThread {
    pub project_key: Option<String>,
    pub thread_id: String,
    pub db: CapturedDb,
}

impl CapturedDb {
    async fn begin(source: Source, main: bool, begin: &str) -> Result<Self, ExportError> {
        source
            .conn()
            .execute(begin, ())
            .await
            .map_err(|_| export_failure("begin_snapshot", ExportError::Capture))?;
        let tables = inventory(source.conn(), main)
            .await
            .map_err(|error| export_failure("inventory_database_schema", error))?;
        Ok(Self {
            source: Arc::new(source),
            tables,
            main,
        })
    }
}

async fn tracked(db: &LocalDb, main: bool) -> Result<CapturedDb, ExportError> {
    let conn = db
        .connect_maintenance(MaintenanceRead::BackupSnapshot)
        .await
        .map_err(|_| export_failure("connect_snapshot", ExportError::Capture))?;
    CapturedDb::begin(Source::Tracked(conn), main, db.concurrent_begin()).await
}

pub(super) async fn capture_main(db: &LocalDb, raw_dir: &Path) -> Result<CapturedDb, ExportError> {
    let path = raw_dir.join("workspace-source.db");
    match db.clone_snapshot(&path, Duration::from_secs(3)).await {
        Ok(_) => {
            let snapshot = LocalDb::open(&path)
                .await
                .map_err(|_| export_failure("open_cloned_snapshot", ExportError::Capture))?;
            tracked(&snapshot, true).await
        }
        Err(SnapshotError::Unsupported(_)) => tracked(db, true).await,
        Err(error) => {
            let cause = match error {
                SnapshotError::Unsupported(_) => "unsupported",
                SnapshotError::DeadlineExceeded { .. } => "deadline_exceeded",
                SnapshotError::DestinationExists(_) => "destination_exists",
                SnapshotError::Clone(_) => "clone",
                SnapshotError::Db(_) => "database",
            };
            tracing::warn!(
                stage = "clone_workspace_snapshot",
                cause,
                "workspace export failed"
            );
            Err(ExportError::Capture)
        }
    }
}

pub(super) async fn collect_stored_jwts(
    db: &CapturedDb,
    seed: &mut ExportScrubSeed,
) -> Result<(), ExportError> {
    use cairn_core_base::account::jwt::decrypt_jwt_from_storage;
    use zeroize::Zeroizing;

    let mut rows = db
        .source
        .conn()
        .query(
            "SELECT CASE WHEN length(jwt_encrypted) <= 131072
                         THEN jwt_encrypted ELSE '' END
             FROM account WHERE jwt_encrypted IS NOT NULL
             UNION ALL
             SELECT CASE WHEN length(jwt_encrypted) <= 131072
                         THEN jwt_encrypted ELSE '' END
             FROM anon_device WHERE jwt_encrypted IS NOT NULL
             LIMIT 4097",
            (),
        )
        .await
        .map_err(|_| export_failure("query_stored_credentials", ExportError::scrub()))?;
    let read_error = |_| export_failure("read_stored_credentials", ExportError::scrub());
    let mut count = 0;
    while let Some(row) = rows.next().await.map_err(read_error)? {
        count += 1;
        if count > 4096 {
            return Err(export_failure(
                "stored_credentials_limit",
                ExportError::scrub(),
            ));
        }
        let encrypted: String = row.get(0).map_err(read_error)?;
        let jwt = Zeroizing::new(
            decrypt_jwt_from_storage(&encrypted)
                .map_err(|_| export_failure("decrypt_stored_credential", ExportError::scrub()))?,
        );
        seed.add_credential(&SecretLocator::StoredAccountToken, jwt.as_bytes())
            .map_err(|error| export_failure("register_stored_credential_for_scrub", error))?;
    }
    Ok(())
}

pub(super) async fn capture_threads(
    main: &CapturedDb,
    home: &Path,
) -> Result<Vec<CapturedThread>, ExportError> {
    let mut registered: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut recorded = Vec::new();
    let mut rows = main
        .source
        .conn()
        .query(
            "SELECT t.id, p.key,
                    EXISTS (SELECT 1 FROM thread_intent i WHERE i.thread_id = t.id AND i.id = 1)
               FROM threads t LEFT JOIN projects p ON p.id = t.project_id",
            (),
        )
        .await
        .map_err(|_| export_failure("query_registered_threads", ExportError::Capture))?;
    let read_error = |_| export_failure("read_registered_threads", ExportError::Capture);
    while let Some(row) = rows.next().await.map_err(read_error)? {
        let id: String = row.get(0).map_err(read_error)?;
        let key: Option<String> = row.get(1).map_err(read_error)?;
        if row.get::<i64>(2).map_err(read_error)? != 0 {
            recorded.push(id.clone());
        }
        if registered.insert(id, key).is_some() {
            return Err(export_failure(
                "duplicate_registered_thread",
                ExportError::Capture,
            ));
        }
    }
    drop(rows);
    let mut result = Vec::with_capacity(recorded.len());
    for thread_id in &recorded {
        result.push(CapturedThread {
            project_key: registered.get(thread_id).cloned().flatten(),
            db: CapturedDb {
                source: Arc::clone(&main.source),
                tables: thread_inventory(main.source.conn(), thread_id)
                    .await
                    .map_err(|error| export_failure("inventory_recorded_thread_schema", error))?,
                main: false,
            },
            thread_id: thread_id.clone(),
        });
    }
    let existing = store::existing_stores(home).await.map_err(|error| {
        tracing::warn!(stage = "discover_thread_stores", kind = ?error.kind(), "workspace export failed");
        ExportError::Capture
    })?;
    // WHY: Turso shares the opened file by identity, so first normal opens
    // must wait for any read-only engine instance to close.
    let gate = Arc::new(store::lock_store_opens().await);
    for store in existing {
        if recorded.contains(&store.thread_id) {
            continue;
        }
        let db = if let Some(open) = store::open_cached_path(&store.path).await {
            tracked(&open, false).await?
        } else {
            let path = store
                .path
                .to_str()
                .ok_or_else(|| export_failure("decode_thread_store_path", ExportError::Capture))?;
            let db = Builder::new_local(path)
                .read_only(true)
                .build()
                .await
                .map_err(|_| export_failure("open_legacy_thread_store", ExportError::Capture))?;
            let conn = db
                .connect()
                .map_err(|_| export_failure("connect_legacy_thread_store", ExportError::Capture))?;
            CapturedDb::begin(
                Source::Existing {
                    conn,
                    _open_guard: Arc::clone(&gate),
                },
                false,
                "BEGIN",
            )
            .await?
        };
        result.push(CapturedThread {
            project_key: registered.remove(&store.thread_id).flatten(),
            thread_id: store.thread_id,
            db,
        });
    }
    Ok(result)
}

const MAX_ROW_BYTES: usize = 8 * 1024 * 1024;

fn select_values(table: &Table, columns: &[(&str, Disposition)]) -> String {
    let columns = columns
        .iter()
        .map(|(name, _)| quote(name))
        .collect::<Vec<_>>();
    let size = columns
        .iter()
        .map(|name| format!("coalesce(length(CAST({name} AS BLOB)),0)"))
        .collect::<Vec<_>>()
        .join("+");
    let oversized = format!("({size})>{MAX_ROW_BYTES}");
    let guarded = columns
        .iter()
        .map(|name| format!("CASE WHEN {oversized} THEN NULL ELSE {name} END"))
        .collect::<Vec<_>>()
        .join(",");
    let owner = table
        .thread
        .as_ref()
        .map(|id| format!(" WHERE thread_id = '{}'", id.replace('\'', "''")))
        .unwrap_or_default();
    format!(
        "SELECT {oversized},{guarded} FROM {}{owner}",
        quote(&table.engine)
    )
}

fn columns(table: &Table, include: impl Fn(Disposition) -> bool) -> Vec<(&str, Disposition)> {
    table
        .columns
        .iter()
        .filter(|(_, class)| include(*class))
        .map(|(name, class)| (name.as_str(), *class))
        .collect()
}

pub(super) async fn collect_sensitive(
    db: &CapturedDb,
    seed: &mut ExportScrubSeed,
) -> Result<(), ExportError> {
    for table in &db.tables {
        let columns = columns(table, |class| class == Disposition::Sensitive);
        if columns.is_empty() {
            continue;
        }
        let mut rows = db
            .source
            .conn()
            .query(&select_values(table, &columns), ())
            .await
            .map_err(|_| ExportError::Capture)?;
        while let Some(row) = rows.next().await.map_err(|_| ExportError::Capture)? {
            if row.get::<i64>(0).map_err(|_| ExportError::Capture)? != 0 {
                return Err(ExportError::Capture);
            }
            for i in 1..=columns.len() {
                let value = row.get_value(i).map_err(|_| ExportError::Capture)?;
                let bytes = match &value {
                    Value::Text(text) => text.as_bytes(),
                    Value::Blob(bytes) => bytes,
                    _ => continue,
                };
                seed.add_sensitive(bytes)
                    .map_err(|_| ExportError::scrub())?;
            }
        }
    }
    Ok(())
}

fn project_value(value: Value, class: Disposition, scrub: &ExportScrub) -> rusqlite::types::Value {
    use rusqlite::types::Value as Out;
    if class == Disposition::GitRemote {
        return match value {
            Value::Text(text) => project_git_remote(&text)
                .map(|remote| Out::Text(scrub.text(remote)))
                .unwrap_or(Out::Null),
            _ => Out::Null,
        };
    }
    match value {
        Value::Null | Value::Blob(_) => Out::Null,
        Value::Integer(n) => Out::Integer(n),
        Value::Real(n) => Out::Real(n),
        Value::Text(text) if class == Disposition::Principal => {
            project_typed::<cairn_common::identity::PrincipalRef>(&text, scrub)
        }
        Value::Text(text) if class == Disposition::Appearance => project_appearance(&text, scrub),
        Value::Text(text) if class == Disposition::AuditAppearance => {
            project_typed::<AuditAppearance>(&text, scrub)
        }
        Value::Text(text)
            if matches!(class, Disposition::Json | Disposition::TranscriptRemainder) =>
        {
            Out::Text(
                serde_json::from_str(&text)
                    .map(|json| scrub.json(json).to_string())
                    .unwrap_or_else(|_| scrub.text(text)),
            )
        }
        Value::Text(text) => Out::Text(scrub.text(text)),
    }
}

fn project_git_remote(text: &str) -> Option<String> {
    let mut remote = url::Url::parse(text).ok()?;
    if !matches!(remote.scheme(), "https" | "http" | "ssh" | "git") || remote.host().is_none() {
        return None;
    }
    remote.set_password(None).ok()?;
    remote.set_username("").ok()?;
    remote.set_query(None);
    remote.set_fragment(None);
    Some(remote.into())
}

fn project_typed<T: serde::de::DeserializeOwned + serde::Serialize>(
    text: &str,
    scrub: &ExportScrub,
) -> rusqlite::types::Value {
    match serde_json::from_str::<T>(text)
        .ok()
        .and_then(|typed| serde_json::to_value(typed).ok())
    {
        Some(value) => rusqlite::types::Value::Text(scrub.json(value).to_string()),
        None => rusqlite::types::Value::Null,
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
struct AuditAppearance {
    transport: cairn_common::identity::AppearanceTransport,
    verification: AuditVerification,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct AuditVerification {
    method: cairn_common::identity::VerificationMethod,
    credential_ref: Option<cairn_common::identity::CredentialRef>,
    verified_at: i64,
}

fn project_appearance(text: &str, scrub: &ExportScrub) -> rusqlite::types::Value {
    use cairn_common::identity::{AppearanceEvidence, AppearanceSnapshot};
    use serde_json::json;

    fn evidence(value: &AppearanceEvidence) -> serde_json::Value {
        let v = &value.verification;
        json!({
            "transport": value.transport,
            "address": value.address,
            "verification": {
                "method": v.method(),
                "status": v.status(),
                "issuer": v.issuer(),
                "subject": v.subject(),
                "credential_ref": v.credential_ref(),
                "strength": v.strength(),
                "verified_at": v.verified_at(),
                "algorithms": v.algorithms(),
                "key_backing": v.key_backing(),
            },
            "at": value.at,
            "sequence": value.sequence,
        })
    }

    let Ok(snapshot) = serde_json::from_str::<AppearanceSnapshot>(text) else {
        return rusqlite::types::Value::Null;
    };
    let mut projected = evidence(snapshot.evidence());
    projected["principal"] = json!(snapshot.principal());
    projected["terminal_represented"] = json!(snapshot.terminal_represented());
    projected["delegation"] = json!(snapshot
        .delegation()
        .iter()
        .map(|hop| json!({
            "acting": hop.acting,
            "represented": hop.represented,
            "evidence": evidence(&hop.evidence),
            "asserted_by": hop.asserted_by,
            "asserted_at": hop.asserted_at,
        }))
        .collect::<Vec<_>>());
    rusqlite::types::Value::Text(scrub.json(projected).to_string())
}

enum WriteOp {
    Table { create: String, insert: String },
    Row(Vec<rusqlite::types::Value>),
    Finish,
}

pub(super) async fn project(
    db: &CapturedDb,
    path: &Path,
    scrub: &ExportScrub,
) -> Result<u64, ExportError> {
    let (sender, receiver) = mpsc::channel(2);
    let output = path.to_path_buf();
    let writer = tokio::task::spawn_blocking(move || write_database(&output, receiver));
    let mut streamed = stream_rows(db, scrub, &sender).await;
    if streamed.is_ok() && sender.send(WriteOp::Finish).await.is_err() {
        streamed = Err(ExportError::Write);
    }
    drop(sender);
    let written = writer.await.map_err(|_| ExportError::Write)?;
    match streamed {
        Err(ExportError::Write) => written.and(Err(ExportError::Write)),
        Err(other) => Err(other),
        Ok(()) => written,
    }
}

fn safe_identifier(
    name: &str,
    seen: &mut BTreeSet<String>,
    scrub: &ExportScrub,
) -> Result<String, ExportError> {
    let name = scrub.text(name.to_owned());
    if name.is_empty() || name.contains('\0') || !seen.insert(name.to_ascii_lowercase()) {
        return Err(ExportError::UnsupportedSchema);
    }
    Ok(quote(&name))
}

async fn stream_rows(
    db: &CapturedDb,
    scrub: &ExportScrub,
    sender: &mpsc::Sender<WriteOp>,
) -> Result<(), ExportError> {
    let mut seen_tables = BTreeSet::new();
    for table in &db.tables {
        let columns = columns(table, |class| {
            matches!(
                class,
                Disposition::Value
                    | Disposition::Json
                    | Disposition::Principal
                    | Disposition::Appearance
                    | Disposition::AuditAppearance
                    | Disposition::CompressedText
                    | Disposition::GitRemote
                    | Disposition::TranscriptRemainder
            )
        });
        if columns.is_empty() {
            continue;
        }
        let dest_table = safe_identifier(&table.name, &mut seen_tables, scrub)?;
        let mut seen_columns = BTreeSet::new();
        let dest_columns = columns
            .iter()
            .map(|(column, class)| {
                let name = if *class == Disposition::TranscriptRemainder {
                    "local_remainder"
                } else {
                    column
                };
                safe_identifier(name, &mut seen_columns, scrub)
            })
            .collect::<Result<Vec<_>, _>>()?
            .join(",");
        let args = vec!["?"; columns.len()].join(",");
        sender
            .send(WriteOp::Table {
                create: format!("CREATE TABLE {dest_table} ({dest_columns})"),
                insert: format!("INSERT INTO {dest_table} VALUES ({args})"),
            })
            .await
            .map_err(|_| ExportError::Write)?;
        let quarantine = cairn_db::storage::quarantine::quarantine().snapshot();
        let mut rows = db
            .source
            .conn()
            .query(&select_values(table, &columns), ())
            .await
            .map_err(|_| ExportError::Capture)?;
        while let Some(row) = rows.next().await.map_err(|_| ExportError::Capture)? {
            if row.get::<i64>(0).map_err(|_| ExportError::Capture)? != 0 {
                return Err(ExportError::Capture);
            }
            let mut raw = (1..=columns.len())
                .map(|i| row.get_value(i).map_err(|_| ExportError::Capture))
                .collect::<Result<Vec<_>, _>>()?;
            if db.main {
                let index = |name: &str| {
                    columns
                        .iter()
                        .position(|(column, _)| *column == name)
                        .ok_or(ExportError::UnsupportedSchema)
                };
                match table.name.as_str() {
                    "events" => project_event(&mut raw, index, &quarantine)?,
                    "archival_blobs" => {
                        let content = index("content")?;
                        let Value::Text(hash) = &raw[index("hash")?] else {
                            return Err(ExportError::Capture);
                        };
                        raw[content] = if quarantine
                            .withheld_by(cairn_db::storage::quarantine::ARCHIVAL_BLOB_SINK, hash)
                            .is_some()
                        {
                            Value::Null
                        } else {
                            decode_text(cairn_codec::codec::CODEC_ZSTD_V1, &raw[content])?
                        };
                    }
                    _ => {}
                }
            }
            let values = raw
                .into_iter()
                .zip(&columns)
                .map(|(value, (_, class))| project_value(value, *class, scrub))
                .collect();
            sender
                .send(WriteOp::Row(values))
                .await
                .map_err(|_| ExportError::Write)?;
        }
    }
    Ok(())
}

fn decode_text(codec: &str, value: &Value) -> Result<Value, ExportError> {
    let Value::Blob(blob) = value else {
        return Err(ExportError::Capture);
    };
    let bytes = cairn_codec::codec::decompress_bounded(codec, blob, MAX_ROW_BYTES)
        .map_err(|_| ExportError::Capture)?;
    Ok(Value::Text(
        String::from_utf8(bytes).map_err(|_| ExportError::Capture)?,
    ))
}

fn project_event(
    raw: &mut [Value],
    index: impl Fn(&str) -> Result<usize, ExportError>,
    quarantine: &cairn_db::storage::quarantine::QuarantineSet,
) -> Result<(), ExportError> {
    let Value::Text(id) = &raw[index("id")?] else {
        return Err(ExportError::Capture);
    };
    let blob = index("data_blob")?;
    let mode = index("storage_mode")?;
    let codec = index("codec")?;
    let data = index("data")?;
    if quarantine
        .withheld_by(cairn_db::storage::quarantine::TRANSCRIPT_EVENT_SINK, id)
        .is_some()
    {
        raw[data] = Value::Text(String::from("[Transcript content withheld]"));
        for name in [
            "storage_mode",
            "content_commit",
            "content_render_sha",
            "codec",
            "data_blob",
        ] {
            raw[index(name)?] = Value::Null;
        }
    } else if matches!(&raw[mode], Value::Text(mode) if mode == "zstd" || mode == "gitcoord") {
        let is_zstd = matches!(&raw[mode], Value::Text(mode) if mode == "zstd");
        if is_zstd || matches!(&raw[blob], Value::Blob(_)) {
            let Value::Text(codec_name) = &raw[codec] else {
                return Err(ExportError::Capture);
            };
            let decoded = decode_text(codec_name, &raw[blob])?;
            raw[codec] = Value::Null;
            if is_zstd {
                raw[data] = decoded;
                raw[mode] = Value::Text("full".into());
                raw[blob] = Value::Null;
            } else {
                raw[blob] = decoded;
            }
        }
    }
    Ok(())
}

fn write_database(path: &Path, mut receiver: mpsc::Receiver<WriteOp>) -> Result<u64, ExportError> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|_| ExportError::Write)?;
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(|_| ExportError::Write)?;
    let mode: String = conn
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .map_err(|_| ExportError::Write)?;
    if mode != "delete" {
        return Err(ExportError::Verify);
    }
    conn.execute_batch("PRAGMA cache_size=-8192; PRAGMA temp_store=MEMORY; BEGIN")
        .map_err(|_| ExportError::Write)?;
    let mut insert = None;
    let mut count = 0u64;
    loop {
        match receiver.blocking_recv().ok_or(ExportError::Write)? {
            WriteOp::Finish => break,
            WriteOp::Table {
                create,
                insert: sql,
            } => {
                drop(insert.take());
                conn.execute_batch(&create)
                    .map_err(|_| ExportError::Write)?;
                insert = Some(conn.prepare(&sql).map_err(|_| ExportError::Write)?);
            }
            WriteOp::Row(values) => {
                insert
                    .as_mut()
                    .ok_or(ExportError::Write)?
                    .execute(rusqlite::params_from_iter(values))
                    .map_err(|_| ExportError::Write)?;
                count += 1;
            }
        }
    }
    drop(insert);
    conn.execute_batch("COMMIT")
        .map_err(|_| ExportError::Write)?;
    conn.close().map_err(|_| ExportError::Verify)?;
    let read =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| ExportError::Verify)?;
    let check: String = read
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .map_err(|_| ExportError::Verify)?;
    let mode: String = read
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .map_err(|_| ExportError::Verify)?;
    read.close().map_err(|_| ExportError::Verify)?;
    for suffix in ["-wal", "-shm", "-log", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        match std::path::PathBuf::from(sidecar).symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(ExportError::Verify),
        }
    }
    if check != "ok" || mode != "delete" {
        return Err(ExportError::Verify);
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.sync_all())
        .map_err(|_| ExportError::Write)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unopened_thread_store_exports_rows_without_live_migrations_or_schema_sql() {
        let home = tempfile::tempdir().unwrap();
        let thread_root = cairn_common::paths::thread_db_dir_in(home.path());
        std::fs::create_dir_all(&thread_root).unwrap();
        let source_path = thread_root.join("orphan.db");
        let source = LocalDb::open_unsynced_for_test(&source_path).await.unwrap();
        let secret = "test-thread-export-secret-N8Mkq2";
        source
            .execute_batch(&format!(
                "CREATE TABLE notebook (body TEXT DEFAULT '{secret}', binary BLOB);
             INSERT INTO notebook(binary) VALUES (X'101112');
             CREATE VIEW presentation AS SELECT '{secret}';"
            ))
            .await
            .unwrap();
        drop(source);

        let stores = store::existing_stores(home.path()).await.unwrap();
        assert_eq!(stores.len(), 1);
        assert_eq!(stores[0].thread_id, "orphan");
        let source = Builder::new_local(source_path.to_str().unwrap())
            .read_only(true)
            .build()
            .await
            .unwrap();
        let reader = source.connect().unwrap();
        drop(source);
        let gate = Arc::new(store::lock_store_opens().await);
        let captured = CapturedDb::begin(
            Source::Existing {
                conn: reader,
                _open_guard: gate,
            },
            false,
            "BEGIN",
        )
        .await
        .unwrap();
        assert!(captured.tables.iter().any(|table| table.name == "notebook"));
        assert!(!captured
            .tables
            .iter()
            .any(|table| table.name == "cairn_schema_migrations"));
        let mut seed = ExportScrubSeed::default();
        seed.add_sensitive(secret.as_bytes()).unwrap();
        let scrub = seed.finish().unwrap();
        let output = home.path().join("projection.db");
        assert_eq!(project(&captured, &output, &scrub).await.unwrap(), 1);

        let projected = rusqlite::Connection::open_with_flags(
            &output,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let (body, binary): (String, Option<Vec<u8>>) = projected
            .query_row("SELECT body, binary FROM notebook", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        assert!(!body.contains(secret));
        assert_eq!(binary, None);
        let schema: String = projected
            .query_row("SELECT sql FROM sqlite_schema", [], |row| row.get(0))
            .unwrap();
        assert_eq!(schema, r#"CREATE TABLE "notebook" ("body","binary")"#);
        assert!(!std::fs::read(output)
            .unwrap()
            .windows(secret.len())
            .any(|part| part == secret.as_bytes()));
    }
}
