use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

use serde::Serialize;
use sha2::{Digest, Sha256};

use super::local_db::require_db_path;
use crate::storage::census::quote_identifier as quote;
use crate::storage::retention::audit_tables;
use crate::storage::{
    db_set_paths, db_set_size, DbError, DbResult, DrainBudget, LocalDb, MigrationRunner, RowExt,
    TrackedConnection, TURSO_MIGRATIONS,
};
use crate::turso::Value;

pub const PAGE_ROWS: usize = 2_000;
pub const PAGE_BYTES: usize = 8 * 1024 * 1024;
// WHY: measured on the production clone: larger folds cost more than
// proportionally, and a 256 MiB fold outran the 20 s checkpoint bound.
pub const DEFAULT_FOLD_BYTES: u64 = 16 * 1024 * 1024;
const SOURCE_LOG_LIMIT: u64 = 16 * 1024 * 1024;
const UNREADABLE_READINGS: u32 = 3;
const SEQUENCE_BACKING_PREFIX: &str = "__turso_internal_seq_";
const MVCC_META_TABLE: &str = "__turso_internal_mvcc_meta";
const AUTOINCREMENT_SEQUENCE_PREFIX: &str = "__turso_internal_autoincrement_";
const MIGRATION_LEDGER: &str = "cairn_schema_migrations";
const REPLAY_ORDER: [&str; 4] = ["table", "index", "view", "trigger"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReclaimLimits {
    pub cap_bytes: u64,
    pub fold_bytes: u64,
    pub page_rows: usize,
    pub page_bytes: usize,
    pub stop_after_bytes: Option<u64>,
}

impl ReclaimLimits {
    pub const fn with_cap(cap_bytes: u64) -> Self {
        Self {
            cap_bytes,
            fold_bytes: DEFAULT_FOLD_BYTES,
            page_rows: PAGE_ROWS,
            page_bytes: PAGE_BYTES,
            stop_after_bytes: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ReclaimError {
    #[error("reclaim refused: {0}")]
    Refused(String),
    #[error(
        "resident memory reached {resident} bytes, past the {cap} byte cap, after copying \
         {rows} rows; the copy stopped and its destination was removed"
    )]
    MemoryCap { resident: u64, cap: u64, rows: u64 },
    #[error(
        "resident memory could not be read {0} times in a row, so the cap could not be \
         enforced; the copy stopped and its destination was removed"
    )]
    MemoryUnreadable(u32),
    #[error("folding the logical log of {path} failed: {error}")]
    Fold { path: String, error: String },
    #[error(
        "the source's schema cannot be replayed into an empty database, so no row was \
         copied: {}",
        .0.join("; ")
    )]
    Schema(Vec<String>),
    #[error(transparent)]
    Db(#[from] DbError),
}

impl From<turso::Error> for ReclaimError {
    fn from(error: turso::Error) -> Self {
        Self::Db(error.into())
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TableCopy {
    pub table: String,
    pub rows: u64,
    pub bytes: u64,
    pub pages: u64,
    pub ms: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct FoldRecord {
    pub after_bytes: u64,
    pub log_bytes_before: u64,
    pub log_bytes_after: u64,
    pub ms: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CopyPhases {
    pub source_fold_ms: u64,
    pub schema_check_ms: u64,
    pub schema_ms: u64,
    pub rows_ms: u64,
    pub finish_ms: u64,
    pub final_fold_ms: u64,
    pub total_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CopyReport {
    pub limits: ReclaimLimits,
    pub source_page_size: i64,
    pub dest_page_size: i64,
    pub source_fold: FoldRecord,
    pub tables: Vec<TableCopy>,
    pub folds: Vec<FoldRecord>,
    pub rows: u64,
    pub bytes: u64,
    pub sequences_raised: Vec<(String, i64)>,
    pub peak_resident_bytes: u64,
    pub readings: u64,
    pub partial: bool,
    pub rehearsal: bool,
    pub schema_duplicates: Vec<SchemaDuplicate>,
    pub schema_rows_dropped: usize,
    pub source_set_bytes: u64,
    pub dest_set_bytes: u64,
    pub phases: CopyPhases,
}

#[derive(Debug)]
pub enum CopyProgress<'a> {
    Table(&'a TableCopy),
    Fold(&'a FoldRecord),
}

pub async fn copy_compacted(
    source: &Path,
    dest: &Path,
    limits: ReclaimLimits,
    observe: impl FnMut(CopyProgress<'_>),
) -> Result<CopyReport, ReclaimError> {
    copy_with_reader(
        source,
        dest,
        limits,
        &cairn_common::memory::own_resident_bytes,
        observe,
    )
    .await
}

pub async fn copy_selected(
    source: &Path,
    dest: &Path,
    limits: ReclaimLimits,
    carries: &(dyn Fn(&str) -> bool + Send + Sync),
    observe: impl FnMut(CopyProgress<'_>),
) -> Result<CopyReport, ReclaimError> {
    run_copy(
        source,
        dest,
        limits,
        Mode::Copy,
        Some(carries),
        &cairn_common::memory::own_resident_bytes,
        observe,
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Copy,
    Rehearse,
}

#[derive(Debug, Clone, Serialize)]
pub struct Rehearsal {
    pub copy: CopyReport,
    pub verification: Verification,
}

pub async fn rehearse(
    source: &Path,
    dest: &Path,
    limits: ReclaimLimits,
) -> Result<Rehearsal, ReclaimError> {
    rehearse_with_reader(
        source,
        dest,
        limits,
        &cairn_common::memory::own_resident_bytes,
    )
    .await
}

async fn rehearse_with_reader(
    source: &Path,
    dest: &Path,
    limits: ReclaimLimits,
    read_memory: &(dyn Fn() -> Option<u64> + Send + Sync),
) -> Result<Rehearsal, ReclaimError> {
    let limits = ReclaimLimits {
        stop_after_bytes: None,
        ..limits
    };
    let copy = run_copy(
        source,
        dest,
        limits,
        Mode::Rehearse,
        None,
        read_memory,
        |_| {},
    )
    .await?;
    let verification = verify_in(source, dest, Mode::Rehearse).await;
    for member in db_set_paths(dest) {
        let _ = std::fs::remove_file(member);
    }
    Ok(Rehearsal {
        copy,
        verification: verification?,
    })
}

async fn copy_with_reader(
    source: &Path,
    dest: &Path,
    limits: ReclaimLimits,
    read_memory: &(dyn Fn() -> Option<u64> + Send + Sync),
    observe: impl FnMut(CopyProgress<'_>),
) -> Result<CopyReport, ReclaimError> {
    run_copy(source, dest, limits, Mode::Copy, None, read_memory, observe).await
}

type Carries<'a> = Option<&'a (dyn Fn(&str) -> bool + Send + Sync)>;

async fn run_copy(
    source: &Path,
    dest: &Path,
    limits: ReclaimLimits,
    mode: Mode,
    carries: Carries<'_>,
    read_memory: &(dyn Fn() -> Option<u64> + Send + Sync),
    mut observe: impl FnMut(CopyProgress<'_>),
) -> Result<CopyReport, ReclaimError> {
    require_db_path(dest)?;
    let occupied: Vec<String> = db_set_paths(dest)
        .iter()
        .filter(|member| member.exists())
        .map(|member| member.display().to_string())
        .collect();
    if !occupied.is_empty() {
        return Err(ReclaimError::Refused(format!(
            "the destination set already exists: {}",
            occupied.join(", ")
        )));
    }
    let mut guard = MemoryGuard::new(limits.cap_bytes, read_memory);
    guard.check(0)?;
    let result = copy_into(
        source,
        dest,
        limits,
        mode,
        carries,
        &mut guard,
        &mut observe,
    )
    .await;
    match result {
        Ok(mut report) => {
            report.peak_resident_bytes = guard.peak;
            report.readings = guard.readings;
            report.dest_set_bytes = db_set_size(dest);
            Ok(report)
        }
        Err(error) => {
            for member in db_set_paths(dest) {
                let _ = std::fs::remove_file(member);
            }
            Err(error)
        }
    }
}

async fn copy_into(
    source_path: &Path,
    dest_path: &Path,
    limits: ReclaimLimits,
    mode: Mode,
    carries: Carries<'_>,
    guard: &mut MemoryGuard<'_>,
    observe: &mut impl FnMut(CopyProgress<'_>),
) -> Result<CopyReport, ReclaimError> {
    let started = Instant::now();
    let mut phases = CopyPhases::default();

    let source = open_store(source_path).await?;
    let source_fold = fold(&source, 0).await?;
    if source_fold.log_bytes_after > SOURCE_LOG_LIMIT {
        return Err(ReclaimError::Refused(format!(
            "the source's logical log is still {} bytes after folding; a copy needs it \
             under {SOURCE_LOG_LIMIT}",
            source_fold.log_bytes_after
        )));
    }
    phases.source_fold_ms = source_fold.ms;
    let source_page_size = scalar(&source, "PRAGMA page_size").await?.unwrap_or(0);
    let (entries, schema_duplicates) = read_schema(&source).await?;
    refuse_unknown_schema(&source).await?;
    phases.schema_check_ms = check_replay(&entries, dest_path).await?;

    let schema_started = Instant::now();
    let dest = open_store(dest_path).await?;
    let mut dest_page_size = scalar(&dest, "PRAGMA page_size").await?.unwrap_or(0);
    if source_page_size > 0 && dest_page_size != source_page_size {
        dest.consume_query(&format!("PRAGMA page_size = {source_page_size}"))
            .await?;
        dest_page_size = scalar(&dest, "PRAGMA page_size").await?.unwrap_or(0);
    }
    let mut writer = Writer::default();
    for kind in ["table", "index"] {
        for entry in entries.iter().filter(|entry| entry.kind == kind) {
            if let Some(sql) = &entry.sql {
                writer.get(&dest).await?.execute(sql, ()).await?;
            }
        }
    }
    phases.schema_ms = millis(schema_started);

    let rows_started = Instant::now();
    let mut tables = Vec::new();
    let mut folds = Vec::new();
    let (mut rows, mut bytes) = (0u64, 0u64);
    let mut partial = false;
    let copied = |entry: &&SchemaEntry| {
        entry.kind == "table"
            && (mode == Mode::Copy || entry.name == MIGRATION_LEDGER)
            && carries.is_none_or(|carries| carries(&entry.name))
    };
    'tables: for entry in entries.iter().filter(copied) {
        let table_started = Instant::now();
        let shape = TableShape::read(&source, &entry.name).await?;
        let insert = shape.insert_sql();
        let mut copy = TableCopy {
            table: entry.name.clone(),
            ..TableCopy::default()
        };
        let mut after = None;
        loop {
            let page = read_page(&source, &shape, after, limits).await?;
            let Some(&(last, _)) = page.rows.last() else {
                break;
            };
            after = Some(last);
            copy.rows += page.rows.len() as u64;
            copy.bytes += page.bytes;
            copy.pages += 1;
            rows += page.rows.len() as u64;
            bytes += page.bytes;
            let conn = writer.get(&dest).await?;
            write_page(
                conn,
                dest.concurrent_begin(),
                &insert,
                shape.rowid_alias,
                page.rows,
            )
            .await?;
            guard.check(rows)?;
            if dest.logical_log_bytes() >= limits.fold_bytes {
                // WHY: a fold drains the connection gate, so no copy connection may stay open.
                writer.release();
                let record = fold(&dest, bytes).await?;
                observe(CopyProgress::Fold(&record));
                folds.push(record);
                guard.check(rows)?;
            }
            if limits.stop_after_bytes.is_some_and(|stop| bytes >= stop) {
                partial = true;
                copy.ms = millis(table_started);
                observe(CopyProgress::Table(&copy));
                tables.push(copy);
                break 'tables;
            }
        }
        copy.ms = millis(table_started);
        observe(CopyProgress::Table(&copy));
        tables.push(copy);
    }
    phases.rows_ms = millis(rows_started);

    let finish_started = Instant::now();
    let mut sequences_raised = Vec::new();
    if !partial {
        sequences_raised = raise_sequences(&source, &dest, &mut writer).await?;
        for kind in ["view", "trigger"] {
            for entry in entries.iter().filter(|entry| entry.kind == kind) {
                if let Some(sql) = &entry.sql {
                    writer.get(&dest).await?.execute(sql, ()).await?;
                }
            }
        }
    }
    phases.finish_ms = millis(finish_started);

    writer.release();
    let final_fold = fold(&dest, bytes).await?;
    phases.final_fold_ms = final_fold.ms;
    folds.push(final_fold);
    phases.total_ms = millis(started);
    drop(dest);
    drop(source);

    Ok(CopyReport {
        limits,
        source_page_size,
        dest_page_size,
        source_fold,
        tables,
        folds,
        rows,
        bytes,
        sequences_raised,
        peak_resident_bytes: 0,
        readings: 0,
        partial,
        rehearsal: mode == Mode::Rehearse,
        schema_rows_dropped: schema_duplicates
            .iter()
            .map(|duplicate| duplicate.dropped_rowids.len())
            .sum(),
        schema_duplicates,
        source_set_bytes: db_set_size(source_path),
        dest_set_bytes: 0,
        phases,
    })
}

#[derive(Default)]
struct Writer {
    conn: Option<TrackedConnection>,
}

impl Writer {
    async fn get(&mut self, db: &LocalDb) -> DbResult<&TrackedConnection> {
        if self.conn.is_none() {
            let conn = db.connect().await?;
            // WHY: tables fill in an order that ignores their references, and the pragma
            // is a no-op inside a transaction, so the writer holds an unpooled connection.
            conn.execute("PRAGMA foreign_keys = OFF", ()).await?;
            self.conn = Some(conn);
        }
        Ok(self.conn.as_ref().expect("set above"))
    }

    fn release(&mut self) {
        self.conn = None;
    }
}

struct MemoryGuard<'a> {
    cap: u64,
    read: &'a (dyn Fn() -> Option<u64> + Send + Sync),
    peak: u64,
    readings: u64,
    unreadable: u32,
}

impl<'a> MemoryGuard<'a> {
    fn new(cap: u64, read: &'a (dyn Fn() -> Option<u64> + Send + Sync)) -> Self {
        Self {
            cap,
            read,
            peak: 0,
            readings: 0,
            unreadable: 0,
        }
    }

    fn check(&mut self, rows: u64) -> Result<(), ReclaimError> {
        self.readings += 1;
        let Some(resident) = (self.read)() else {
            self.unreadable += 1;
            if self.unreadable >= UNREADABLE_READINGS || self.readings == 1 {
                return Err(ReclaimError::MemoryUnreadable(self.unreadable));
            }
            return Ok(());
        };
        self.unreadable = 0;
        self.peak = self.peak.max(resident);
        if resident > self.cap {
            return Err(ReclaimError::MemoryCap {
                resident,
                cap: self.cap,
                rows,
            });
        }
        Ok(())
    }
}

async fn fold(db: &LocalDb, after_bytes: u64) -> Result<FoldRecord, ReclaimError> {
    let report = db
        .checkpoint(
            3,
            Duration::from_millis(100),
            DrainBudget::fixed(Duration::from_millis(250)),
        )
        .await?;
    if let Some(error) = report.error {
        return Err(ReclaimError::Fold {
            path: db.path().display().to_string(),
            error,
        });
    }
    Ok(FoldRecord {
        after_bytes,
        log_bytes_before: report.log_bytes_before,
        log_bytes_after: report.log_bytes_after,
        ms: report.duration.as_millis() as u64,
    })
}

fn millis(since: Instant) -> u64 {
    since.elapsed().as_millis() as u64
}

async fn scalar(db: &LocalDb, sql: &str) -> DbResult<Option<i64>> {
    db.query_opt(sql.to_string(), (), |row| row.i64(0)).await
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct SchemaEntry {
    pub kind: String,
    pub name: String,
    pub table: String,
    pub sql: Option<String>,
}

fn engine_owned(name: &str) -> bool {
    name.starts_with("sqlite_") || name.starts_with("__turso")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SchemaDuplicate {
    pub kind: String,
    pub name: String,
    pub kept_rowid: i64,
    pub dropped_rowids: Vec<i64>,
    pub texts_differ: bool,
}

async fn read_schema(db: &LocalDb) -> DbResult<(Vec<SchemaEntry>, Vec<SchemaDuplicate>)> {
    let rows = db
        .query_all(
            "SELECT rowid, type, name, tbl_name, sql FROM sqlite_master ORDER BY rowid",
            (),
            |row| {
                Ok((
                    row.i64(0)?,
                    SchemaEntry {
                        kind: row.text(1)?,
                        name: row.text(2)?,
                        table: row.text(3)?,
                        sql: row.opt_text(4)?,
                    },
                ))
            },
        )
        .await?;
    Ok(dedupe(
        rows.into_iter()
            .filter(|(_, entry)| !engine_owned(&entry.name))
            .collect(),
    ))
}

fn schema_key(entry: &SchemaEntry) -> (String, String) {
    (entry.kind.clone(), entry.name.clone())
}

// WHY: the pinned engine has let sqlite_master list one trigger twice, and
// replaying both rows fails on the second CREATE.
fn dedupe(rows: Vec<(i64, SchemaEntry)>) -> (Vec<SchemaEntry>, Vec<SchemaDuplicate>) {
    let last: BTreeMap<(String, String), usize> = rows
        .iter()
        .enumerate()
        .map(|(idx, (_, entry))| (schema_key(entry), idx))
        .collect();
    let mut duplicates: BTreeMap<(String, String), SchemaDuplicate> = BTreeMap::new();
    for (idx, (rowid, entry)) in rows.iter().enumerate() {
        let key = schema_key(entry);
        let kept = last[&key];
        if idx == kept {
            continue;
        }
        let (kept_rowid, kept_entry) = &rows[kept];
        let duplicate = duplicates.entry(key).or_insert_with(|| SchemaDuplicate {
            kind: entry.kind.clone(),
            name: entry.name.clone(),
            kept_rowid: *kept_rowid,
            dropped_rowids: Vec::new(),
            texts_differ: false,
        });
        duplicate.dropped_rowids.push(*rowid);
        duplicate.texts_differ |= !same_definition(entry, kept_entry);
    }
    let entries = rows
        .into_iter()
        .enumerate()
        .filter(|(idx, (_, entry))| last[&schema_key(entry)] == *idx)
        .map(|(_, (_, entry))| entry)
        .collect();
    (entries, duplicates.into_values().collect())
}

async fn open_store(path: &Path) -> DbResult<LocalDb> {
    #[cfg(test)]
    return LocalDb::open_unsynced_for_test(path).await;
    #[cfg(not(test))]
    LocalDb::open(path).await
}

async fn check_replay(entries: &[SchemaEntry], dest: &Path) -> Result<u64, ReclaimError> {
    let started = Instant::now();
    let dir = dest
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let scratch = tempfile::Builder::new()
        .prefix(".reclaim-schema-check-")
        .tempdir_in(dir)
        .map_err(|error| {
            ReclaimError::Refused(format!(
                "could not create the schema check's scratch directory in {}: {error}",
                dir.display()
            ))
        })?;
    let db = LocalDb::open_scratch(scratch.path().join("schema-check.db")).await?;
    let mut writer = Writer::default();
    let mut problems = Vec::new();
    for kind in REPLAY_ORDER {
        for entry in entries.iter().filter(|entry| entry.kind == kind) {
            if let Some(sql) = &entry.sql {
                if let Err(error) = writer.get(&db).await?.execute(sql, ()).await {
                    problems.push(format!("{} {}: {error}", entry.kind, entry.name));
                }
            }
        }
    }
    writer.release();
    if problems.is_empty() {
        let (replayed, duplicates) = read_schema(&db).await?;
        problems = schema_differences(entries, &replayed);
        problems.extend(duplicates.iter().map(listed_twice));
    }
    drop(db);
    drop(scratch);
    if problems.is_empty() {
        Ok(millis(started))
    } else {
        Err(ReclaimError::Schema(problems))
    }
}

fn listed_twice(duplicate: &SchemaDuplicate) -> String {
    format!(
        "the copy lists {} {} {} times",
        duplicate.kind,
        duplicate.name,
        duplicate.dropped_rowids.len() + 1
    )
}

async fn refuse_unknown_schema(db: &LocalDb) -> Result<(), ReclaimError> {
    let rows = db
        .query_all("SELECT type, name, sql FROM sqlite_master", (), |row| {
            Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?))
        })
        .await?;
    let unknown: Vec<String> = rows
        .into_iter()
        .filter(|(kind, name, sql)| {
            let recreated = kind == "table"
                && (name.starts_with(SEQUENCE_BACKING_PREFIX) || name == MVCC_META_TABLE);
            let internal = name.starts_with("__turso") && !recreated;
            let virtual_table = sql.as_deref().is_some_and(|sql| {
                sql.trim_start()
                    .to_ascii_uppercase()
                    .starts_with("CREATE VIRTUAL")
            });
            internal || virtual_table
        })
        .map(|(kind, name, _)| format!("{kind} {name}"))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(ReclaimError::Refused(format!(
        "the source holds schema this copy does not carry: {}",
        unknown.join(", ")
    )))
}

struct TableShape {
    name: String,
    columns: Vec<String>,
    rowid_alias: bool,
    rowid_column: String,
}

impl TableShape {
    async fn read(db: &LocalDb, table: &str) -> DbResult<Self> {
        let sql = format!(
            "SELECT name, type, pk FROM pragma_table_info('{}')",
            table.replace('\'', "''")
        );
        let columns = db
            .query_all(sql, (), |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?.unwrap_or_default(),
                    row.i64(2)?,
                ))
            })
            .await?;
        let keys: Vec<&(String, String, i64)> =
            columns.iter().filter(|(_, _, pk)| *pk > 0).collect();
        let key = keys
            .first()
            .filter(|key| keys.len() == 1 && key.1.eq_ignore_ascii_case("INTEGER"));
        let rowid_alias = key.is_some();
        if columns.is_empty() {
            return Err(DbError::internal(format!("table {table} has no columns")));
        }
        let rowid_column = ["rowid", "_rowid_", "oid"]
            .into_iter()
            .find(|candidate| {
                !columns
                    .iter()
                    .any(|(name, _, _)| name.eq_ignore_ascii_case(candidate))
            })
            .map(str::to_owned)
            .or_else(|| key.map(|key| quote(&key.0)))
            .ok_or_else(|| DbError::internal(format!("table {table} has no addressable rowid")))?;
        Ok(Self {
            name: table.to_string(),
            columns: columns.into_iter().map(|(name, _, _)| name).collect(),
            rowid_alias,
            rowid_column,
        })
    }

    fn column_list(&self) -> String {
        self.columns
            .iter()
            .map(|column| quote(column))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn select_sql(&self, after: bool) -> String {
        let rowid = &self.rowid_column;
        let filter = if after {
            format!("WHERE {rowid} > ?")
        } else {
            String::new()
        };
        format!(
            "SELECT {rowid}, {} FROM {} {filter} ORDER BY {rowid} LIMIT ?",
            self.column_list(),
            quote(&self.name),
        )
    }

    fn insert_sql(&self) -> String {
        let (names, count) = if self.rowid_alias {
            (self.column_list(), self.columns.len())
        } else {
            (
                format!("{}, {}", self.rowid_column, self.column_list()),
                self.columns.len() + 1,
            )
        };
        format!(
            "INSERT INTO {}({names}) VALUES ({})",
            quote(&self.name),
            vec!["?"; count].join(", ")
        )
    }
}

struct Page {
    rows: Vec<(i64, Vec<Value>)>,
    bytes: u64,
}

fn value_bytes(value: &Value) -> u64 {
    match value {
        Value::Text(text) => text.len() as u64,
        Value::Blob(blob) => blob.len() as u64,
        _ => 8,
    }
}

async fn read_page(
    db: &LocalDb,
    shape: &TableShape,
    after: Option<i64>,
    limits: ReclaimLimits,
) -> DbResult<Page> {
    let sql = shape.select_sql(after.is_some());
    let mut params = Vec::with_capacity(2);
    if let Some(after) = after {
        params.push(Value::Integer(after));
    }
    params.push(Value::Integer(limits.page_rows as i64));
    let page_bytes = limits.page_bytes as u64;
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, params).await?;
            let mut page = Page {
                rows: Vec::new(),
                bytes: 0,
            };
            while let Some(row) = rows.next().await? {
                let rowid = match row.get_value(0)? {
                    Value::Integer(rowid) => rowid,
                    other => {
                        return Err(DbError::internal(format!("rowid read as {other:?}")));
                    }
                };
                let mut values = Vec::with_capacity(row.column_count().saturating_sub(1));
                for idx in 1..row.column_count() {
                    let value = row.get_value(idx)?;
                    page.bytes += value_bytes(&value);
                    values.push(value);
                }
                page.rows.push((rowid, values));
                if page.bytes >= page_bytes {
                    break;
                }
            }
            Ok(page)
        })
    })
    .await
}

async fn write_page(
    conn: &TrackedConnection,
    begin: &str,
    insert: &str,
    rowid_alias: bool,
    rows: Vec<(i64, Vec<Value>)>,
) -> DbResult<()> {
    conn.execute(begin, ()).await?;
    let written: DbResult<()> = async {
        let mut statement = conn.prepare(insert).await?;
        for (rowid, values) in rows {
            let params = if rowid_alias {
                values
            } else {
                let mut params = Vec::with_capacity(values.len() + 1);
                params.push(Value::Integer(rowid));
                params.extend(values);
                params
            };
            statement.execute(params).await?;
        }
        drop(statement);
        conn.execute("COMMIT", ()).await?;
        Ok(())
    }
    .await;
    if written.is_err() {
        let _ = conn.execute("ROLLBACK", ()).await;
    }
    written
}

async fn sequences(db: &LocalDb) -> DbResult<BTreeMap<String, i64>> {
    let exists = db
        .query_opt(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
            (),
            |row| row.i64(0),
        )
        .await?
        .is_some();
    if !exists {
        return Ok(BTreeMap::new());
    }
    Ok(db
        .query_all("SELECT name, seq FROM sqlite_sequence", (), |row| {
            Ok((row.text(0)?, row.i64(1)?))
        })
        .await?
        .into_iter()
        .collect())
}

async fn raise_sequences(
    source: &LocalDb,
    dest: &LocalDb,
    writer: &mut Writer,
) -> DbResult<Vec<(String, i64)>> {
    let wanted = sequences(source).await?;
    let have = sequences(dest).await?;
    let mut raised = Vec::new();
    for (table, seq) in wanted {
        if have.get(&table).is_some_and(|current| *current >= seq) {
            continue;
        }
        // WHY: on the pinned engine sqlite_sequence only mirrors the implicit sequence
        // and would be overwritten, so the counter is raised with setval.
        let name = format!("{AUTOINCREMENT_SEQUENCE_PREFIX}{table}").replace('\'', "''");
        let conn = writer.get(dest).await?;
        let mut rows = conn
            .query(format!("SELECT setval('{name}', {seq})"), ())
            .await?;
        while rows.next().await?.is_some() {}
        drop(rows);
        raised.push((table, seq));
    }
    Ok(raised)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TableDigest {
    pub table: String,
    pub source_rows: u64,
    pub dest_rows: u64,
    pub source_max_rowid: Option<i64>,
    pub dest_max_rowid: Option<i64>,
    pub source_sha256: String,
    pub dest_sha256: String,
}

impl TableDigest {
    pub fn matches(&self) -> bool {
        self.source_rows == self.dest_rows
            && self.source_max_rowid == self.dest_max_rowid
            && self.source_sha256 == self.dest_sha256
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ForeignKeyCheck {
    Same { violations: usize },
    Different { source: usize, dest: usize },
    Unsupported { error: String },
    NotRun,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct VerifyPhases {
    pub schema_ms: u64,
    pub digest_ms: u64,
    pub integrity_check_ms: u64,
    pub foreign_key_check_ms: u64,
    pub migrations_ms: u64,
    pub retention_audit_ms: u64,
    pub total_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Verification {
    pub rehearsal: bool,
    pub source_schema_duplicates: Vec<SchemaDuplicate>,
    pub schema_differences: Vec<String>,
    pub sequence_differences: Vec<String>,
    pub tables: Vec<TableDigest>,
    pub integrity_check: Vec<String>,
    pub foreign_key_check: ForeignKeyCheck,
    pub source_pending_migrations: Vec<String>,
    pub migrations_applied: Vec<String>,
    pub migration_error: Option<String>,
    pub unruled_tables: Vec<String>,
    pub phases: VerifyPhases,
}

impl Verification {
    pub fn failures(&self) -> Vec<String> {
        let mut failures = Vec::new();
        if !self.schema_differences.is_empty() {
            failures.push(format!(
                "schema differs: {}",
                self.schema_differences.join("; ")
            ));
        }
        if !self.sequence_differences.is_empty() {
            failures.push(format!(
                "AUTOINCREMENT counters differ: {}",
                self.sequence_differences.join("; ")
            ));
        }
        for table in self.tables.iter().filter(|table| !table.matches()) {
            failures.push(format!(
                "{}: {} rows (max rowid {:?}) in the source, {} (max rowid {:?}) in the copy, \
                 digests {}",
                table.table,
                table.source_rows,
                table.source_max_rowid,
                table.dest_rows,
                table.dest_max_rowid,
                if table.source_sha256 == table.dest_sha256 {
                    "equal"
                } else {
                    "differ"
                }
            ));
        }
        if self.integrity_check != ["ok"] {
            failures.push(format!(
                "integrity_check: {}",
                self.integrity_check.join("; ")
            ));
        }
        if let ForeignKeyCheck::Different { source, dest } = &self.foreign_key_check {
            failures.push(format!(
                "foreign_key_check: {source} violations in the source, {dest} in the copy"
            ));
        }
        if let Some(error) = &self.migration_error {
            failures.push(format!("the migration runner failed on the copy: {error}"));
        } else if self.migrations_applied != self.source_pending_migrations {
            failures.push(format!(
                "the migration runner applied {:?} to the copy, where the source was missing {:?}",
                self.migrations_applied, self.source_pending_migrations
            ));
        }
        failures
    }

    pub fn passed(&self) -> bool {
        self.failures().is_empty()
    }
}

pub async fn verify(source_path: &Path, dest_path: &Path) -> Result<Verification, ReclaimError> {
    verify_in(source_path, dest_path, Mode::Copy).await
}

async fn verify_in(
    source_path: &Path,
    dest_path: &Path,
    mode: Mode,
) -> Result<Verification, ReclaimError> {
    let started = Instant::now();
    let mut phases = VerifyPhases::default();
    let source = open_store(source_path).await?;
    let dest = open_store(dest_path).await?;

    let phase = Instant::now();
    let (source_schema, source_schema_duplicates) = read_schema(&source).await?;
    let (dest_schema, dest_duplicates) = read_schema(&dest).await?;
    let mut schema_differences = schema_differences(&source_schema, &dest_schema);
    schema_differences.extend(dest_duplicates.iter().map(listed_twice));
    let sequence_differences = differences(
        &sequences(&source).await?.into_iter().collect::<Vec<_>>(),
        &sequences(&dest).await?.into_iter().collect::<Vec<_>>(),
        |(table, seq)| format!("{table} = {seq}"),
    );
    phases.schema_ms = millis(phase);

    let phase = Instant::now();
    let mut tables = Vec::new();
    let digested = |entry: &&SchemaEntry| entry.kind == "table" && mode == Mode::Copy;
    for entry in source_schema.iter().filter(digested) {
        let shape = TableShape::read(&source, &entry.name).await?;
        let limits = ReclaimLimits::with_cap(u64::MAX);
        let ((source_rows, source_max_rowid, source_sha256), dest_digest) = tokio::try_join!(
            digest(&source, &shape, limits),
            digest(&dest, &shape, limits)
        )?;
        let (dest_rows, dest_max_rowid, dest_sha256) = dest_digest;
        tables.push(TableDigest {
            table: entry.name.clone(),
            source_rows,
            dest_rows,
            source_max_rowid,
            dest_max_rowid,
            source_sha256,
            dest_sha256,
        });
    }
    phases.digest_ms = millis(phase);

    let phase = Instant::now();
    let integrity_check = pragma_rows(&dest, "PRAGMA integrity_check").await?;
    phases.integrity_check_ms = millis(phase);

    let phase = Instant::now();
    let foreign_key_check = match mode {
        Mode::Rehearse => ForeignKeyCheck::NotRun,
        Mode::Copy => foreign_key_check(&source, &dest).await,
    };
    phases.foreign_key_check_ms = millis(phase);

    let phase = Instant::now();
    let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
    let source_pending_migrations = runner.pending(&source).await?;
    let (migrations_applied, migration_error) = match runner.run(&dest).await {
        Ok(applied) => (applied, None),
        Err(error) => (Vec::new(), Some(error.to_string())),
    };
    phases.migrations_ms = millis(phase);

    let phase = Instant::now();
    let unruled_tables = audit_tables(&dest).await?.unruled;
    phases.retention_audit_ms = millis(phase);
    phases.total_ms = millis(started);

    Ok(Verification {
        rehearsal: mode == Mode::Rehearse,
        source_schema_duplicates,
        schema_differences,
        sequence_differences,
        tables,
        integrity_check,
        foreign_key_check,
        source_pending_migrations,
        migrations_applied,
        migration_error,
        unruled_tables,
        phases,
    })
}

async fn foreign_key_check(source: &LocalDb, dest: &LocalDb) -> ForeignKeyCheck {
    match (
        pragma_rows(source, "PRAGMA foreign_key_check").await,
        pragma_rows(dest, "PRAGMA foreign_key_check").await,
    ) {
        (Ok(mut source), Ok(mut dest)) => {
            source.sort();
            dest.sort();
            if source == dest {
                ForeignKeyCheck::Same {
                    violations: source.len(),
                }
            } else {
                ForeignKeyCheck::Different {
                    source: source.len(),
                    dest: dest.len(),
                }
            }
        }
        (Err(error), _) | (_, Err(error)) => ForeignKeyCheck::Unsupported {
            error: error.to_string(),
        },
    }
}

// WHY: the engine stores its own rendering of a CREATE statement, which differs
// from the text executed only in whitespace outside quotes.
pub(crate) fn normalized_sql(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut quote: Option<char> = None;
    for ch in sql.chars() {
        if let Some(open) = quote {
            out.push(ch);
            if ch == open {
                quote = None;
            }
            continue;
        }
        if ch.is_whitespace() {
            continue;
        }
        if matches!(ch, '\'' | '"' | '`' | '[') {
            quote = Some(if ch == '[' { ']' } else { ch });
        }
        out.push(ch);
    }
    out
}

fn same_definition(a: &SchemaEntry, b: &SchemaEntry) -> bool {
    a.table == b.table
        && a.sql.as_deref().map(normalized_sql) == b.sql.as_deref().map(normalized_sql)
}

fn schema_differences(source: &[SchemaEntry], dest: &[SchemaEntry]) -> Vec<String> {
    let source: BTreeMap<(String, String), &SchemaEntry> = source
        .iter()
        .map(|entry| (schema_key(entry), entry))
        .collect();
    let dest: BTreeMap<(String, String), &SchemaEntry> = dest
        .iter()
        .map(|entry| (schema_key(entry), entry))
        .collect();
    let mut out = Vec::new();
    for ((kind, name), entry) in &source {
        match dest.get(&(kind.clone(), name.clone())) {
            None => out.push(format!("only in the source: {kind} {name}")),
            Some(copy) if !same_definition(entry, copy) => out.push(format!(
                "{kind} {name} differs: the source has {:?} on {}, the copy {:?} on {}",
                entry.sql, entry.table, copy.sql, copy.table
            )),
            Some(_) => {}
        }
    }
    for (kind, name) in dest.keys() {
        if !source.contains_key(&(kind.clone(), name.clone())) {
            out.push(format!("only in the copy: {kind} {name}"));
        }
    }
    out
}

fn differences<T: Ord + Clone>(
    source: &[T],
    dest: &[T],
    label: impl Fn(&T) -> String,
) -> Vec<String> {
    let source: BTreeSet<&T> = source.iter().collect();
    let dest: BTreeSet<&T> = dest.iter().collect();
    let mut out: Vec<String> = source
        .difference(&dest)
        .map(|entry| format!("only in the source: {}", label(entry)))
        .collect();
    out.extend(
        dest.difference(&source)
            .map(|entry| format!("only in the copy: {}", label(entry))),
    );
    out
}

async fn digest(
    db: &LocalDb,
    shape: &TableShape,
    limits: ReclaimLimits,
) -> DbResult<(u64, Option<i64>, String)> {
    let mut hasher = Sha256::new();
    let mut rows = 0u64;
    let mut after = None;
    loop {
        let page = read_page(db, shape, after, limits).await?;
        let Some(&(last, _)) = page.rows.last() else {
            break;
        };
        after = Some(last);
        rows += page.rows.len() as u64;
        for (rowid, values) in &page.rows {
            hasher.update(rowid.to_le_bytes());
            for value in values {
                hash_value(&mut hasher, value);
            }
        }
    }
    Ok((rows, after, format!("{:x}", hasher.finalize())))
}

fn hash_value(hasher: &mut Sha256, value: &Value) {
    match value {
        Value::Null => hasher.update([0u8]),
        Value::Integer(integer) => {
            hasher.update([1u8]);
            hasher.update(integer.to_le_bytes());
        }
        Value::Real(real) => {
            hasher.update([2u8]);
            hasher.update(real.to_bits().to_le_bytes());
        }
        Value::Text(text) => {
            hasher.update([3u8]);
            hasher.update((text.len() as u64).to_le_bytes());
            hasher.update(text.as_bytes());
        }
        Value::Blob(blob) => {
            hasher.update([4u8]);
            hasher.update((blob.len() as u64).to_le_bytes());
            hasher.update(blob);
        }
    }
}

async fn pragma_rows(db: &LocalDb, sql: &str) -> DbResult<Vec<String>> {
    // WHY: a whole-file pragma outlasts the pooled read bound on a large database.
    let conn = db.connect().await?;
    let mut rows = conn.query(sql, ()).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let mut fields = Vec::with_capacity(row.column_count());
        for idx in 0..row.column_count() {
            fields.push(match row.get_value(idx)? {
                Value::Null => "NULL".to_string(),
                Value::Integer(integer) => integer.to_string(),
                Value::Real(real) => real.to_string(),
                Value::Text(text) => text,
                Value::Blob(blob) => format!("<blob {} B>", blob.len()),
            });
        }
        out.push(fields.join("|"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
