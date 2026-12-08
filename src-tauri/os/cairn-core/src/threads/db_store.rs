//! Durable, app-hosted SQL storage owned by threads.

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::UNIX_EPOCH,
};

use tokio::sync::RwLock;

use crate::{
    resource_support::{
        sql_policy,
        sql_schema::{quote_identifier, CATALOG_TABLE_PREDICATE, USER_TABLE_PREDICATE},
    },
    storage::{db_set_paths, LocalDb, MigrationRunner, RowExt},
};

static CACHE: OnceLock<RwLock<HashMap<PathBuf, Arc<LocalDb>>>> = OnceLock::new();
/// Stores whose rulings the boot import has turned into tenets this process.
/// Thread migration 0002 drops `_cairn_rulings`; a store still holding rows
/// that are not in this set keeps 0002 pending, so a failed or skipped import
/// never destroys a ruling it did not copy.
static IMPORTED: OnceLock<std::sync::RwLock<HashSet<PathBuf>>> = OnceLock::new();
#[cfg(any(test, feature = "test-utils"))]
static TEST_PATHS: OnceLock<std::sync::Mutex<HashMap<String, PathBuf>>> = OnceLock::new();

pub(crate) fn store_path(thread_id: &str) -> PathBuf {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(path) = TEST_PATHS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .ok()
        .and_then(|paths| paths.get(thread_id).cloned())
    {
        return path;
    }
    cairn_common::paths::thread_db_path(thread_id)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn use_test_path(thread_id: &str, path: PathBuf) {
    TEST_PATHS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .unwrap()
        .insert(thread_id.to_string(), path);
}

fn cache() -> &'static RwLock<HashMap<PathBuf, Arc<LocalDb>>> {
    CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// What a structured statement does to one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowAction {
    Insert,
    Upsert,
    Update,
    Delete,
}

impl RowAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Upsert => "upsert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// How a structured statement's row is addressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowKey {
    /// The caller names the key (an update or delete by URI).
    Known(String),
    /// An insert whose statement ends in `RETURNING <pk>`; the first value of
    /// its first returned row is the key, generated or not.
    Returned,
    /// The table has no single-column primary key, so the row has no URI.
    Unaddressed,
    /// A collection patch or delete scoped by `where=`: any number of rows,
    /// none named, and matching none is an answer (a count of 0), not a
    /// refusal.
    Matched,
}

/// The row (or, for [`RowKey::Matched`], the rows) a structured statement
/// touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowTarget {
    pub table: String,
    pub action: RowAction,
    pub key: RowKey,
    /// The row's index in a bulk append's `rows`, which a failure names.
    pub position: Option<usize>,
}

/// One statement of a thread-database write, with its bound values. A
/// statement with a `row` is a structured row write; one without is SQL the
/// caller supplied.
#[derive(Debug, Clone)]
pub struct WriteStatement {
    pub sql: String,
    pub params: Vec<cairn_db::turso::Value>,
    pub row: Option<RowTarget>,
}

/// The grant and writer recorded atomically with each structured statement.
#[derive(Debug, Clone)]
pub struct GrantAttribution {
    pub grant_id: String,
    pub issue: String,
    pub node: String,
    pub run_id: Option<String>,
}

/// Whose store a write lands in, named both ways: by id for the store and by
/// project and name for the URIs and events it reports.
#[derive(Debug, Clone)]
pub struct WriteScope {
    pub thread_id: String,
    pub project_id: String,
    /// The canonical project slug, as it appears in `cairn://p/<project>`.
    pub project: String,
    pub thread_name: String,
    pub attribution: Option<GrantAttribution>,
}

impl WriteScope {
    /// `cairn://p/<project>/<thread>/db`.
    pub fn db_root(&self) -> String {
        format!(
            "{}/db",
            cairn_uri::build_thread_uri(
                &self.project,
                &cairn_uri::ThreadHome::top(&self.thread_name)
            )
        )
    }
}

/// One table-level effect of a committed write, as its `db-change` reports it.
/// `table` is `None` when a SQL statement could not be attributed, which a
/// consumer reads as "any table in this thread".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChange {
    pub table: Option<String>,
    pub action: &'static str,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOutcome {
    pub changed: u64,
    /// What the write's `db-change` events announced. A single-row structured
    /// write: one entry naming the row. Several structured rows of one table
    /// and action (a bulk append), a `where=`-scoped write, and SQL: one entry
    /// per distinct (table, action), without a row.
    pub changes: Vec<RowChange>,
    /// Each structured statement's row URI, in statement order; `None` for a
    /// row without one (a keyless table's, or a `where=`-scoped write's).
    pub rows: Vec<Option<String>>,
}

/// The `table` every thread-database `db-change` carries. It is a pseudo-table
/// on purpose: the app's invalidators key on real table names, and a thread
/// table called `issues` must never trip the issue list's.
pub const THREAD_DB_CHANGE_TABLE: &str = "thread_db";

/// The single write path into a thread's database. Structured row writes and
/// SQL writes alike are policed here, statement by statement, run as one
/// transaction, and announced after commit: one `db-change` per effect, a
/// wake notice naming the rows the write could name, and the search outbox
/// entries (in `outbox`, the main database) that bring the index current.
pub async fn apply_write(
    scope: &WriteScope,
    statements: Vec<WriteStatement>,
    emitter: &dyn crate::services::EventEmitter,
    outbox: &LocalDb,
) -> Result<WriteOutcome, String> {
    police(&statements)?;
    let db = open(&scope.thread_id).await?;
    let changes_schema = statements.iter().any(|statement| {
        matches!(
            sql_policy::sql_tokens(&statement.sql)
                .first()
                .map(String::as_str),
            Some("CREATE" | "DROP" | "ALTER")
        )
    });
    // Turso requires schema changes to run outside its concurrent transaction
    // mode. The resource still owns transaction control: callers cannot submit
    // BEGIN/COMMIT, and a mixed DDL/DML batch remains one atomic transaction.
    let failure: FailureSlot = Arc::default();
    let executed = if changes_schema {
        let statements = statements.clone();
        let failure = failure.clone();
        let attribution = scope.attribution.clone();
        db.exclusive(move |conn| {
            Box::pin(execute_statements(
                conn,
                statements.clone(),
                failure.clone(),
                attribution.clone(),
            ))
        })
        .await
    } else {
        let statements = statements.clone();
        let failure = failure.clone();
        let attribution = scope.attribution.clone();
        db.write(move |conn| {
            Box::pin(execute_statements(
                conn,
                statements.clone(),
                failure.clone(),
                attribution.clone(),
            ))
        })
        .await
    };
    let executed = match executed {
        Ok(executed) => executed,
        Err(error) => {
            let failed = failure
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            return Err(match failed {
                Some(failed) => {
                    explain_failure(&db, scope, &statements[failed.index], &failed).await
                }
                None => sanitize_error(error),
            });
        }
    };

    // Structured writes name their rows. SQL names at most a table, and DDL
    // can reshape anything, so those resync what they may have touched.
    let mut indexing = super::search_rows::RowIndexing::default();
    if changes_schema {
        indexing.thread(&scope.thread_id);
    }
    for (statement, result) in statements.iter().zip(&executed.per_statement) {
        match &statement.row {
            Some(target) => match (&target.key, &result.returned_key) {
                (RowKey::Known(key), _) | (RowKey::Returned, Some(key)) => indexing.row(
                    &scope.thread_id,
                    &target.table,
                    key,
                    target.action == RowAction::Delete,
                ),
                (RowKey::Matched, _) => indexing.table(&scope.thread_id, &target.table),
                _ => {}
            },
            None => match sql_policy::statement_target(&statement.sql) {
                Some((table, _)) => indexing.table(&scope.thread_id, &table),
                None if is_read_statement(&statement.sql) => {}
                None => indexing.thread(&scope.thread_id),
            },
        }
    }
    indexing.enqueue(outbox).await;

    let root = scope.db_root();
    // Rows of one (table, action) written by several structured statements (a
    // bulk append) announce once, for the table: a page re-reads a table, not
    // a row, and a thousand events would each re-read it.
    let structured_rows = |table: &str, action: RowAction| {
        statements
            .iter()
            .filter_map(|statement| statement.row.as_ref())
            .filter(|target| target.table == table && target.action == action)
            .count()
    };
    let mut changes: Vec<RowChange> = Vec::new();
    let mut rows: Vec<Option<String>> = Vec::new();
    for (statement, result) in statements.iter().zip(&executed.per_statement) {
        let change = match &statement.row {
            Some(target) => {
                let key = match (&target.key, &result.returned_key) {
                    (RowKey::Known(key), _) => Some(key.clone()),
                    (RowKey::Returned, Some(key)) => Some(key.clone()),
                    _ => None,
                };
                let uri = key.map(|key| cairn_uri::build_db_row_uri(&root, &target.table, &key));
                // A structured update or delete of one named row that matched
                // nothing changed nothing; it is refused rather than reported
                // or announced. A `where=`-scoped one reports its count.
                if result.changed == 0
                    && target.action != RowAction::Insert
                    && target.key != RowKey::Matched
                {
                    return Err(format!(
                        "No row at {}",
                        uri.unwrap_or_else(|| cairn_uri::build_db_table_uri(&root, &target.table))
                    ));
                }
                rows.push(uri.clone());
                RowChange {
                    table: Some(target.table.clone()),
                    action: target.action.as_str(),
                    uri: uri.filter(|_| structured_rows(&target.table, target.action) == 1),
                }
            }
            None => match sql_policy::statement_target(&statement.sql) {
                Some((table, action)) => RowChange {
                    table: Some(table),
                    action,
                    uri: None,
                },
                None if is_read_statement(&statement.sql) => continue,
                None => RowChange {
                    table: None,
                    action: "update",
                    uri: None,
                },
            },
        };
        if !changes.iter().any(|seen| {
            seen.table == change.table && seen.action == change.action && seen.uri == change.uri
        }) {
            changes.push(change);
        }
    }

    for change in &changes {
        let _ = emitter.emit(
            "db-change",
            serde_json::json!({
                "table": THREAD_DB_CHANGE_TABLE,
                "action": change.action,
                "projectId": scope.project_id,
                "threadId": scope.thread_id,
                "name": scope.thread_name,
                "dbTable": change.table,
                "rowUri": change.uri,
            }),
        );
    }
    // The merged headlines read every thread's `headlines` table, so a write
    // that could have touched it (or SQL that could not be attributed) moves
    // the project's merged view too.
    if changes.iter().any(|change| {
        change
            .table
            .as_deref()
            .is_none_or(|table| table == "headlines")
    }) {
        let _ = emitter.emit(
            "db-change",
            serde_json::json!({
                "table": super::headlines::HEADLINES_PROJECTION,
                "action": "update",
                "projectId": scope.project_id,
                "threadId": scope.thread_id,
            }),
        );
        // An insert, renewal or retirement can move the thread's earliest
        // live `until`, which the expiry announcement is armed on.
        super::headlines::rearm_thread(&scope.thread_id, &scope.project_id).await;
    }
    let row_uris: Vec<String> = rows.iter().flatten().cloned().collect();
    crate::orchestrator::wakes::conditions::notify_thread_db_written(&scope.thread_id, &row_uris);
    Ok(WriteOutcome {
        changed: executed.changed,
        changes,
        rows,
    })
}

/// A statement that writes nothing a consumer could observe, so it earns no
/// `db-change`: a SELECT or EXPLAIN carried in a write batch, or a schema
/// PRAGMA (the policy admits only read-only ones).
fn is_read_statement(sql: &str) -> bool {
    matches!(
        sql_policy::sql_tokens(sql).first().map(String::as_str),
        Some("SELECT" | "EXPLAIN" | "PRAGMA")
    )
}

/// Run the write policy over every statement of a write: the check
/// [`apply_write`] makes before it opens a transaction, exposed so a dry run
/// refuses exactly what the real write would.
pub fn police(statements: &[WriteStatement]) -> Result<(), String> {
    if statements.is_empty() {
        return Err("SQL write is empty".to_string());
    }
    statements
        .iter()
        .enumerate()
        .try_for_each(|(index, statement)| {
            validate_write_statement(&statement.sql)?;
            check_parameter_count(index, statements.len(), statement)
        })
}

/// Refuse a statement whose values do not match its placeholders. Turso binds
/// a missing value as NULL, so `UPDATE t SET why = ? WHERE id = ?` sent with one
/// value would compare `id = NULL`, change nothing, and report success.
fn check_parameter_count(
    index: usize,
    statement_count: usize,
    statement: &WriteStatement,
) -> Result<(), String> {
    let placeholders = sql_policy::parameter_count(&statement.sql);
    let given = statement.params.len();
    if placeholders == given {
        return Ok(());
    }
    let plural = |count: usize, one: &str, many: &str| {
        format!("{count} {}", if count == 1 { one } else { many })
    };
    let example = if statement_count == 1 {
        "params:[\"x\", 206]"
    } else {
        "one array per statement, params:[[\"x\", 206], [...]]"
    };
    Err(format!(
        "statement {} has {} but {} given in params; pass one value per placeholder, in order ({example})",
        index + 1,
        plural(placeholders, "parameter placeholder", "parameter placeholders"),
        plural(given, "value was", "values were"),
    ))
}

/// Mint the database that belongs to a newly-created thread and install every
/// current app-owned migration before its session can observe the thread.
pub(crate) async fn initialize_for_creation(
    thread_id: &str,
    main_db_path: &Path,
) -> Result<PathBuf, String> {
    validate_thread_id(thread_id)?;
    #[cfg(test)]
    use_test_path(
        thread_id,
        main_db_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("thread-databases")
            .join(format!("{thread_id}.db")),
    );
    #[cfg(not(test))]
    let _ = main_db_path;
    let path = store_path(thread_id);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(sanitize_error)?;
    }
    open_path(path.clone()).await?;
    Ok(path)
}

struct StatementResult {
    changed: u64,
    /// The key a `RETURNING` insert reported, as URI segment text.
    returned_key: Option<String>,
}

struct Executed {
    changed: u64,
    per_statement: Vec<StatementResult>,
}

/// The statement an attempt failed at, and the engine's words, kept apart from
/// the `DbError` the transaction rolls back on so the reply can be written
/// once the schema can be read again.
struct StatementFailure {
    index: usize,
    position: Option<usize>,
    error: String,
}

impl StatementFailure {
    /// `rows[N] failed` for a bulk append's row, `statement N failed` otherwise.
    fn label(&self) -> String {
        match self.position {
            Some(position) => format!("rows[{position}] failed"),
            None => format!("statement {} failed", self.index + 1),
        }
    }
}

type FailureSlot = Arc<std::sync::Mutex<Option<StatementFailure>>>;

async fn execute_statements(
    conn: &cairn_db::storage::TrackedConnection,
    statements: Vec<WriteStatement>,
    failure: FailureSlot,
    attribution: Option<GrantAttribution>,
) -> crate::storage::DbResult<Executed> {
    let record = |failed: Option<StatementFailure>| {
        *failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = failed;
    };
    // A retried attempt starts clean, so only the last attempt's failure is
    // reported.
    record(None);
    let mut executed = Executed {
        changed: 0,
        per_statement: Vec::with_capacity(statements.len()),
    };
    for (index, statement) in statements.into_iter().enumerate() {
        let position = statement.row.as_ref().and_then(|target| target.position);
        let failed = |error: cairn_db::turso::Error| {
            let failed = StatementFailure {
                index,
                position,
                error: error.to_string(),
            };
            let message = format!("{}: {}", failed.label(), failed.error);
            record(Some(failed));
            crate::storage::DbError::Row(message)
        };
        let returning = statement
            .row
            .as_ref()
            .is_some_and(|target| target.key == RowKey::Returned);
        let result = if returning {
            let mut rows = conn
                .query(&statement.sql, statement.params)
                .await
                .map_err(failed)?;
            let mut changed = 0;
            let mut returned_key = None;
            while let Some(row) = rows.next().await.map_err(failed)? {
                if returned_key.is_none() {
                    returned_key = crate::resource_support::sql_rows::pk_segment(
                        &row.get_value(0).map_err(failed)?,
                    );
                }
                changed += 1;
            }
            StatementResult {
                changed,
                returned_key,
            }
        } else {
            StatementResult {
                changed: conn
                    .execute(&statement.sql, statement.params)
                    .await
                    .map_err(failed)?,
                returned_key: None,
            }
        };
        if let (Some(attribution), Some(target)) = (&attribution, &statement.row) {
            let key = match (&target.key, &result.returned_key) {
                (RowKey::Known(key), _) | (RowKey::Returned, Some(key)) => Some(key.clone()),
                _ => None,
            };
            // One record per statement, including each row of a bulk append.
            // This insert is deliberately absent from the public write outcome.
            conn.execute(
                "INSERT INTO _cairn_grant_writes
                 (grant_id, issue, node, run_id, table_name, action, row_key, changed)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                cairn_db::turso::params![
                    attribution.grant_id.clone(),
                    attribution.issue.clone(),
                    attribution.node.clone(),
                    attribution.run_id.clone(),
                    target.table.clone(),
                    target.action.as_str(),
                    key,
                    result.changed as i64
                ],
            )
            .await?;
        }
        executed.changed += result.changed;
        executed.per_statement.push(result);
    }
    Ok(executed)
}

/// The refusal for a statement the engine failed: where it failed, what to
/// fix when the schema can say, and the engine's own words. The fix is
/// derived from the live schema after the failure, never predicted from the
/// statement's text.
async fn explain_failure(
    db: &LocalDb,
    scope: &WriteScope,
    statement: &WriteStatement,
    failure: &StatementFailure,
) -> String {
    let engine = sanitize_error(&failure.error);
    match failure_fix(db, scope, statement, &engine).await {
        Some(fix) => format!("{}: {fix} (the database said: {engine})", failure.label()),
        None => format!("{}: {engine}", failure.label()),
    }
}

async fn failure_fix(
    db: &LocalDb,
    scope: &WriteScope,
    statement: &WriteStatement,
    engine: &str,
) -> Option<String> {
    use crate::resource_support::sql_rows as db_rows;
    let target = || {
        statement
            .row
            .as_ref()
            .map(|target| target.table.clone())
            .or_else(|| sql_policy::statement_target(&statement.sql).map(|(table, _)| table))
    };
    if let Some((table, column)) = missing_column(engine) {
        let shape = db_rows::load_shape(db, &table.or_else(target)?)
            .await
            .ok()??;
        // `no such column` may name another table's column in an expression;
        // the hint is given only when this table really lacks it.
        return shape
            .column(&column)
            .is_none()
            .then(|| db_rows::no_column(&shape, &column));
    }
    if let Some(table) = missing_table(engine) {
        let tables = db
            .query_all(
                format!(
                    "SELECT name FROM sqlite_schema WHERE {CATALOG_TABLE_PREDICATE} ORDER BY name"
                ),
                (),
                |row| row.text(0),
            )
            .await
            .ok()?;
        return Some(db_rows::no_table_among(&scope.db_root(), &table, &tables));
    }
    if engine.contains("malformed JSON") {
        let shape = db_rows::load_shape(db, &target()?).await.ok()??;
        return db_rows::malformed_json_hint(&shape);
    }
    if engine.contains(CHECK_FAILED) {
        return check_failure_fix(engine, target().as_deref());
    }
    None
}

/// The identifier that starts `text`, unquoted.
fn leading_identifier(text: &str) -> Option<String> {
    let word: String = text
        .trim_start()
        .chars()
        .take_while(|ch| !ch.is_whitespace() && !matches!(ch, ',' | ';' | '(' | ')'))
        .collect();
    let word = word.trim_matches(|ch| matches!(ch, '"' | '`' | '\'' | '[' | ']'));
    (!word.is_empty()).then(|| word.to_string())
}

/// `(table, column)` from the engine's `table T has no column named C` or
/// `no such column: [T.]C`; the table is `None` when the message names none.
fn missing_column(engine: &str) -> Option<(Option<String>, String)> {
    const NAMED: &str = " has no column named ";
    if let Some(at) = engine.find(NAMED) {
        let column = leading_identifier(&engine[at + NAMED.len()..])?;
        let table = engine[..at]
            .rfind("table ")
            .and_then(|start| leading_identifier(&engine[start + "table ".len()..at]));
        return Some((table, column));
    }
    const NO_SUCH: &str = "no such column: ";
    let at = engine.find(NO_SUCH)?;
    let named = leading_identifier(&engine[at + NO_SUCH.len()..])?;
    Some(match named.rsplit_once('.') {
        Some((table, column)) => (Some(table.to_string()), column.to_string()),
        None => (None, named),
    })
}

/// The table the engine's `no such table: T` names, without a `main.` schema.
fn missing_table(engine: &str) -> Option<String> {
    const NO_SUCH: &str = "no such table: ";
    let at = engine.find(NO_SUCH)?;
    let named = leading_identifier(&engine[at + NO_SUCH.len()..])?;
    Some(match named.split_once('.') {
        Some((schema, table)) if schema.eq_ignore_ascii_case("main") => table.to_string(),
        _ => named,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadDbCensus {
    pub tables: Vec<(String, i64)>,
    pub bytes: u64,
    pub last_write: Option<i64>,
}

pub async fn open(thread_id: &str) -> Result<Arc<LocalDb>, String> {
    validate_thread_id(thread_id)?;
    let path = store_path(thread_id);
    let dir = path
        .parent()
        .ok_or("Invalid thread database path")?
        .to_path_buf();
    std::fs::create_dir_all(&dir).map_err(sanitize_error)?;
    let ignore = dir.join(".gitignore");
    if !ignore.exists() {
        std::fs::write(&ignore, "*\n").map_err(sanitize_error)?;
    }

    open_path(path).await
}

pub async fn open_existing(thread_id: &str) -> Result<Option<Arc<LocalDb>>, String> {
    validate_thread_id(thread_id)?;
    let path = store_path(thread_id);
    if !path.is_file() {
        return Ok(None);
    }
    open_path(path).await.map(Some)
}

/// A thread's store if this process has already opened it, without opening
/// one: a first open replays the store's log, which a read on a request path
/// must never pay (`headlines::warm_stores` pays it at boot).
pub(crate) async fn open_cached(thread_id: &str) -> Option<Arc<LocalDb>> {
    validate_thread_id(thread_id).ok()?;
    cache().read().await.get(&store_path(thread_id)).cloned()
}

pub async fn open_path(path: PathBuf) -> Result<Arc<LocalDb>, String> {
    if let Some(db) = cache().read().await.get(&path).cloned() {
        return Ok(db);
    }
    // A first open creates the file and runs its migrations. Two of those
    // racing on one path would each open the file and each apply 0001, so
    // first opens are serialized and the cache re-checked under the lock.
    static OPENING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _opening = OPENING.lock().await;
    if let Some(db) = cache().read().await.get(&path).cloned() {
        return Ok(db);
    }
    // Every thread migration is known here, including one the guard below may
    // hold back, so only a store a newer build migrated is refused.
    let db = Arc::new(
        LocalDb::open_lineage(&path, super::db_schema::THREAD_MIGRATIONS)
            .await
            .map_err(sanitize_error)?,
    );
    let claimed = claim_app_table_names(&db).await.map_err(sanitize_error)?;
    let migrations: Vec<_> = match unimported_rulings(&db, &path)
        .await
        .map_err(sanitize_error)?
    {
        Some(count) => {
            tracing::warn!(
                path = %sanitize_error(path.display()),
                count,
                "thread store still holds {count} rulings not yet imported as tenets; thread migration 0002 left pending"
            );
            super::db_schema::THREAD_MIGRATIONS
                .iter()
                .filter(|migration| migration.version() != super::db_schema::RULINGS_TO_TENETS)
                .cloned()
                .collect()
        }
        None => super::db_schema::THREAD_MIGRATIONS.to_vec(),
    };
    MigrationRunner::new(migrations)
        .run(&db)
        .await
        .map_err(sanitize_error)?;
    for claim in &claimed {
        db.execute(
            "INSERT INTO journal(kind, note, refs) VALUES ('event', ?1, ?2)",
            cairn_db::turso::params![claim.notice(), THREAD_DB_SKILL_REFS],
        )
        .await
        .map_err(sanitize_error)?;
    }
    let mut cache = cache().write().await;
    Ok(cache.entry(path).or_insert(db).clone())
}

const THREAD_DB_SKILL_REFS: &str = "[\"cairn://skills/thread-db\"]";

/// A thread's own table that held an app-known name, moved aside so the
/// starter record could take the name.
struct ClaimedName {
    name: &'static str,
    moved_to: String,
    /// The thread's own indexes and triggers that moved with it, as
    /// `index `x``: what a service query or trigger body breaks on.
    objects: Vec<String>,
}

impl ClaimedName {
    fn notice(&self) -> String {
        let carried = if self.objects.is_empty() {
            String::new()
        } else {
            format!(", and its {} moved with it", self.objects.join(", "))
        };
        format!(
            "Cairn's starter record claimed `{name}`; this thread's own table of that name is now `{moved}`, rows unchanged{carried}. Update any query, service or prompt that names it.",
            name = self.name,
            moved = self.moved_to,
        )
    }
}

/// Before the migration that introduces an app-known table runs, move a
/// thread's own table of that name to `<name>_own` (`_own_2`, … when that is
/// taken). Rows, indexes and triggers go with it. Each name is keyed to its own
/// migration: once that migration is applied the name is Cairn's and is never
/// touched again, so a rename happens at most once per name, and a name a
/// later migration introduces is still claimed on a store that ran the earlier
/// ones.
async fn claim_app_table_names(db: &LocalDb) -> crate::storage::DbResult<Vec<ClaimedName>> {
    async fn named(db: &LocalDb, name: &str, table_only: bool) -> crate::storage::DbResult<bool> {
        let sql = if table_only {
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1"
        } else {
            "SELECT 1 FROM sqlite_schema WHERE name = ?1"
        };
        Ok(db
            .query_opt_i64(sql, cairn_db::turso::params![name.to_string()])
            .await?
            .is_some())
    }
    let applied: HashSet<String> = if named(db, "cairn_schema_migrations", true).await? {
        db.query_all("SELECT version FROM cairn_schema_migrations", (), |row| {
            row.text(0)
        })
        .await?
        .into_iter()
        .collect()
    } else {
        HashSet::new()
    };
    let mut claimed = Vec::new();
    for table in super::db_schema::APP_TABLES {
        let name = table.name;
        if applied.contains(table.since) || !named(db, name, true).await? {
            continue;
        }
        let mut moved_to = format!("{name}_own");
        let mut suffix = 2;
        while named(db, &moved_to, false).await? {
            moved_to = format!("{name}_own_{suffix}");
            suffix += 1;
        }
        let objects = db
            .query_all(
                "SELECT type, name FROM sqlite_schema
                 WHERE tbl_name = ?1 AND type IN ('index', 'trigger') AND sql IS NOT NULL
                 ORDER BY type, name",
                cairn_db::turso::params![name.to_string()],
                |row| Ok(format!("{} `{}`", row.text(0)?, row.text(1)?)),
            )
            .await?;
        db.execute_batch(&format!(
            "ALTER TABLE {} RENAME TO {}",
            quote_identifier(name),
            quote_identifier(&moved_to)
        ))
        .await?;
        tracing::warn!(
            table = name,
            moved_to = %moved_to,
            "thread store held its own table under an app-known name; renamed it for the starter record"
        );
        claimed.push(ClaimedName {
            name,
            moved_to,
            objects,
        });
    }
    Ok(claimed)
}

fn imported() -> &'static std::sync::RwLock<HashSet<PathBuf>> {
    IMPORTED.get_or_init(|| std::sync::RwLock::new(HashSet::new()))
}

/// Record that the store at `path` has had its rulings imported as tenets, so
/// its next open may apply thread migration 0002. A store already open in this
/// process keeps the schema it opened with until the next process.
pub(crate) fn mark_rulings_imported(path: &Path) {
    imported()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(path.to_path_buf());
}

fn rulings_imported(path: &Path) -> bool {
    imported()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains(path)
}

/// How many rulings the store at `path` holds that thread migration 0002 would
/// destroy uncopied: `Some(n)` while 0002 is unapplied, `_cairn_rulings` has
/// rows, and this process has not imported them; `None` when 0002 may run.
async fn unimported_rulings(db: &LocalDb, path: &Path) -> crate::storage::DbResult<Option<i64>> {
    if rulings_imported(path) {
        return Ok(None);
    }
    let state = read_legacy_state(db, false).await?;
    Ok((!state.rulings_dropped && state.ruling_count > 0).then_some(state.ruling_count))
}

/// One row of a pre-tenet thread's `_cairn_rulings`, as the importer reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LegacyRulingRow {
    pub id: i64,
    pub slug: String,
    pub text: String,
    pub status: String,
    pub rationale: String,
    pub provenance: String,
    pub created_at: i64,
    pub updated_at: i64,
}

/// What a thread store holds that bears on the ruling import.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LegacyStore {
    /// `_cairn_rulings` still exists.
    pub rulings_table: bool,
    pub ruling_count: i64,
    /// Every ruling row, oldest id first. Empty unless asked for.
    pub rulings: Vec<LegacyRulingRow>,
    /// A pre-cutover arc import copied the arc's embedded rulings into
    /// `_cairn_rulings`. A marker written after the cutover copied only open
    /// questions and does not count.
    pub arc_rulings_copied: bool,
    /// Thread migration 0002 has run.
    pub rulings_dropped: bool,
}

async fn read_legacy_state(db: &LocalDb, with_rows: bool) -> crate::storage::DbResult<LegacyStore> {
    db.read(move |conn| {
        Box::pin(async move {
            async fn table_exists(
                conn: &cairn_db::storage::TrackedConnection,
                name: &str,
            ) -> crate::storage::DbResult<bool> {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
                        [name],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            }
            let mut state = LegacyStore::default();
            if table_exists(conn, "cairn_schema_migrations").await? {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM cairn_schema_migrations WHERE version = ?1",
                        [super::db_schema::RULINGS_TO_TENETS],
                    )
                    .await?;
                state.rulings_dropped = rows.next().await?.is_some();
            }
            if table_exists(conn, "_cairn_arc_imports").await? {
                // Before thread migration 0003 the column does not exist, and
                // every marker is a pre-cutover one that copied rulings.
                let mut columns = conn
                    .query(
                        "SELECT 1 FROM pragma_table_info('_cairn_arc_imports') WHERE name = 'rulings_copied'",
                        (),
                    )
                    .await?;
                let scoped = columns.next().await?.is_some();
                drop(columns);
                let sql = if scoped {
                    "SELECT rulings_copied FROM _cairn_arc_imports WHERE id = 1"
                } else {
                    "SELECT 1 FROM _cairn_arc_imports WHERE id = 1"
                };
                let mut rows = conn.query(sql, ()).await?;
                state.arc_rulings_copied = match rows.next().await? {
                    Some(row) => row.get::<i64>(0)? != 0,
                    None => false,
                };
            }
            state.rulings_table = table_exists(conn, "_cairn_rulings").await?;
            if !state.rulings_table {
                return Ok(state);
            }
            let mut rows = conn.query("SELECT COUNT(*) FROM _cairn_rulings", ()).await?;
            state.ruling_count = match rows.next().await? {
                Some(row) => row.get(0)?,
                None => 0,
            };
            drop(rows);
            if with_rows {
                let mut rows = conn
                    .query(
                        "SELECT id, slug, text, status, rationale, provenance, created_at, updated_at
                         FROM _cairn_rulings ORDER BY id",
                        (),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    state.rulings.push(LegacyRulingRow {
                        id: row.get(0)?,
                        slug: row.get(1)?,
                        text: row.get(2)?,
                        status: row.get(3)?,
                        rationale: row.get(4)?,
                        provenance: row.get(5)?,
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    });
                }
            }
            Ok(state)
        })
    })
    .await
}

/// Read what the thread store at `path` holds for the ruling import, without
/// creating, migrating, or caching it. `None` when no store file exists.
///
/// A store already open in this process is read through its cached handle;
/// otherwise the file is opened raw and the handle dropped before returning,
/// so the guarded open in [`open_path`] is still the first to cache it.
pub(crate) async fn inspect_legacy(path: &Path) -> Result<Option<LegacyStore>, String> {
    if !path.is_file() {
        return Ok(None);
    }
    let cached = cache().read().await.get(path).cloned();
    let db = match cached {
        Some(db) => db,
        None => Arc::new(LocalDb::open(path).await.map_err(sanitize_error)?),
    };
    let state = read_legacy_state(&db, true).await.map_err(sanitize_error)?;
    drop(db);
    Ok(Some(state))
}

/// Stage a thread store at the app schema as of `through` (inclusive),
/// uncached, the way an older build left it on disk.
#[cfg(any(test, feature = "test-utils"))]
pub async fn stage_store_for_test(path: &Path, through: &str) -> LocalDb {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let db = LocalDb::open(path).await.unwrap();
    let migrations: Vec<_> = super::db_schema::THREAD_MIGRATIONS
        .iter()
        .filter(|migration| migration.version() <= through)
        .cloned()
        .collect();
    MigrationRunner::new(migrations).run(&db).await.unwrap();
    db
}

pub async fn census(thread_id: &str) -> Option<ThreadDbCensus> {
    let db = open_existing(thread_id).await.ok().flatten()?;
    let tables = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT name FROM sqlite_schema WHERE {USER_TABLE_PREDICATE} ORDER BY name"
                        ),
                        (),
                    )
                    .await?;
                let mut names = Vec::new();
                while let Some(row) = rows.next().await? {
                    names.push(row.get::<String>(0)?);
                }
                let mut tables = Vec::with_capacity(names.len());
                for name in names {
                    let sql = format!("SELECT COUNT(*) FROM {}", quote_identifier(&name));
                    let mut count_rows = conn.query(&sql, ()).await?;
                    let count = count_rows.next().await?.expect("COUNT always returns a row").get(0)?;
                    tables.push((name, count));
                }
                Ok(tables)
            })
        })
        .await
        .ok()?;
    let metadata = std::fs::metadata(db.path()).ok()?;
    Some(ThreadDbCensus {
        tables,
        bytes: metadata.len(),
        last_write: metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs() as i64),
    })
}

pub async fn remove(thread_id: &str) -> Result<(), String> {
    validate_thread_id(thread_id)?;
    let path = store_path(thread_id);
    remove_path(&path).await
}

pub(crate) async fn remove_path(path: &Path) -> Result<(), String> {
    cache().write().await.remove(path);
    for candidate in sidecar_paths(path) {
        match std::fs::remove_file(&candidate) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(sanitize_error(error)),
        }
    }
    Ok(())
}

fn sidecar_paths(path: &Path) -> [PathBuf; 4] {
    let [main, wal, log] = db_set_paths(path);
    let mut shm = path.as_os_str().to_owned();
    shm.push("-shm");
    [main, wal, log, PathBuf::from(shm)]
}

/// Split SQL a caller supplied into statements, refusing an empty write. The
/// per-statement policy runs inside [`apply_write`] (and [`police`]).
pub fn split_write_sql(sql: &str) -> Result<Vec<String>, String> {
    let statements = sql_policy::split_statements(sql);
    if statements.is_empty() {
        return Err("SQL write is empty".to_string());
    }
    Ok(statements)
}

/// The write policy for one statement, whoever composed it. Identifiers are
/// matched in every SQLite quoting form, so a generated statement (which
/// always quotes) is held to the same rule as hand-written SQL.
fn validate_write_statement(statement: &str) -> Result<(), String> {
    // Before the app-contract DDL check, so `DROP TABLE _cairn_rulings` is told
    // where rulings went rather than that the table's shape is Cairn's.
    sql_policy::refuse_retired_rulings(statement)?;
    let identifiers = sql_policy::sql_identifiers(statement);
    let tokens = sql_policy::sql_tokens(statement);
    let first = tokens
        .first()
        .map(String::as_str)
        .ok_or_else(|| "SQL write is empty".to_string())?;
    match first {
        "ATTACH" | "DETACH" => return Err("A thread's store is confined to its own file; ATTACH and DETACH would reach another database".to_string()),
        "VACUUM" => return Err("VACUUM is not permitted because VACUUM INTO can write an arbitrary path".to_string()),
        "PRAGMA" => sql_policy::validate_schema_pragma(&tokens)?,
        "SELECT" | "WITH" | "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "CREATE"
        | "DROP" | "ALTER" | "ANALYZE" | "REINDEX" | "EXPLAIN" => {}
        other => return Err(format!("Unsupported SQL statement '{other}' for a thread database write")),
    }
    if matches!(first, "CREATE" | "DROP" | "ALTER") {
        let prefixed = identifiers
            .into_iter()
            .find(|identifier| identifier.to_ascii_lowercase().starts_with("_cairn_"));
        // The friendly names are matched only where a statement reshapes them,
        // never as any word: a column called `intent` is the thread's business.
        let known = || {
            ddl_reshaped_names(statement).into_iter().find(|name| {
                name.eq_ignore_ascii_case("cairn_schema_migrations")
                    || super::db_schema::is_app_table(name)
            })
        };
        if let Some(identifier) = prefixed.or_else(known) {
            return Err(format!(
                "`{identifier}` is app-contract schema — INSERT, UPDATE, and DELETE its rows, but its shape is Cairn's"
            ));
        }
    }
    Ok(())
}

/// The names a CREATE, DROP or ALTER statement reshapes: the table, view,
/// index or trigger it names; the table an index or trigger is created ON; and
/// the name an ALTER renames to. A schema-qualified `main.x` contributes both
/// words, which is harmless to a membership test.
fn ddl_reshaped_names(statement: &str) -> Vec<String> {
    let words = sql_policy::sql_identifiers(statement);
    let upper = |index: usize| words.get(index).map(|word| word.to_ascii_uppercase());
    let is = |index: usize, expected: &str| upper(index).as_deref() == Some(expected);
    let qualified = |index: usize| -> Vec<String> {
        let mut names: Vec<String> = words.get(index).cloned().into_iter().collect();
        if matches!(upper(index).as_deref(), Some("MAIN" | "TEMP")) {
            names.extend(words.get(index + 1).cloned());
        }
        names
    };
    let mut names = Vec::new();
    let mut index = 1;
    while matches!(
        upper(index).as_deref(),
        Some("TEMP" | "TEMPORARY" | "UNIQUE" | "VIRTUAL")
    ) {
        index += 1;
    }
    let object = upper(index);
    if matches!(
        object.as_deref(),
        Some("TABLE" | "VIEW" | "INDEX" | "TRIGGER")
    ) {
        index += 1;
        if is(index, "IF") {
            index += if is(index + 1, "NOT") { 3 } else { 2 };
        }
        names.extend(qualified(index));
        if matches!(object.as_deref(), Some("INDEX" | "TRIGGER")) && is(0, "CREATE") {
            if let Some(on) = (index + 1..words.len()).find(|&at| is(at, "ON")) {
                names.extend(qualified(on + 1));
            }
        }
    }
    if is(0, "ALTER") {
        if let Some(rename) = (1..words.len()).find(|&at| is(at, "RENAME") && is(at + 1, "TO")) {
            names.extend(qualified(rename + 2));
        }
    }
    names
}

/// [`split_write_sql`] then the per-statement policy: the whole check on SQL
/// text, for tests and callers that hold no statements yet.
#[cfg(test)]
fn validate_write_sql(sql: &str) -> Result<Vec<String>, String> {
    let statements = split_write_sql(sql)?;
    statements
        .iter()
        .try_for_each(|statement| validate_write_statement(statement))?;
    Ok(statements)
}

/// The starter tables' CHECK rules, as `(table, SQL the engine reports, what
/// the rule asks of a row)`. The engine names a broken CHECK by its
/// expression, which tells a writer the rule but not the column's allowed
/// values or what to do instead. A rule is explained only for a statement on
/// its own table: a thread's own table may carry a CHECK that reads alike and
/// means something else, and that is said as the expression it is.
const STARTER_CHECKS: &[(&str, &str, &str)] = &[
    (
        "journal",
        "resolution IS NULL OR kind IN",
        "`journal.resolution` is set only on an open kind (watch, question, queue); record the outcome of any other kind as a new journal row",
    ),
    (
        "journal",
        "resolved_at IS NULL OR kind IN",
        "`journal.resolved_at` is set only on an open kind (watch, question, queue); record the outcome of any other kind as a new journal row",
    ),
    (
        "journal",
        "kind IN",
        "`journal.kind` is one of event, decision, lesson, practice, reference, watch, question, queue",
    ),
    (
        "journal",
        "length(trim(note))",
        "`journal.note` is non-empty text",
    ),
    (
        "journal",
        "json_valid(refs)",
        "`journal.refs` is a JSON array of URIs, like [\"cairn://p/cairn/1\"]",
    ),
    (
        "headlines",
        "length(trim(line))",
        "`headlines.line` is 1 to 250 characters (a structured append or patch shortens a longer one for you)",
    ),
    (
        "headlines",
        "ref LIKE",
        "`headlines.ref` starts with cairn:// or https://",
    ),
    (
        "headlines",
        "until >= ts",
        "`headlines.until` is no earlier than the row's `ts`",
    ),
    (
        "intent",
        "id = 1",
        "`intent` holds exactly one row, id 1: patch cairn:~/db/intent/1 rather than appending",
    ),
];

const CHECK_FAILED: &str = "CHECK constraint failed: ";

/// The fix for a row the engine refused for a broken CHECK on `table`, said as
/// the column, the rule and its allowed values when it is a starter table's
/// rule, and as the table's own expression otherwise. `None` for any other
/// failure. The write is one transaction, so nothing of it was applied.
fn check_failure_fix(engine: &str, table: Option<&str>) -> Option<String> {
    let at = engine.find(CHECK_FAILED)?;
    let expression = engine[at + CHECK_FAILED.len()..].trim();
    let expression = expression.strip_suffix("(19)").unwrap_or(expression).trim();
    let rule = STARTER_CHECKS
        .iter()
        .find(|(starter, sql, _)| {
            table.is_some_and(|table| table.eq_ignore_ascii_case(starter))
                && expression.contains(sql)
        })
        .map(|(_, _, rule)| (*rule).to_string())
        .unwrap_or_else(|| format!("the table's CHECK rule `{expression}` holds for every row"));
    Some(format!(
        "the row breaks a rule of its table: {rule}. Nothing in this write was applied"
    ))
}

pub fn sanitize_error(error: impl std::fmt::Display) -> String {
    let mut message = error.to_string();
    let mut sensitive = vec![cairn_common::paths::thread_db_dir()];
    if let Some(home) = cairn_common::paths::os_home_dir() {
        sensitive.push(home);
    }
    sensitive.sort_by_key(|path| std::cmp::Reverse(path.as_os_str().len()));
    for path in sensitive {
        let path = path.to_string_lossy();
        if !path.is_empty() {
            message = message.replace(path.as_ref(), "<redacted>");
        }
    }
    message
}

pub(crate) fn is_valid_thread_id(thread_id: &str) -> bool {
    validate_thread_id(thread_id).is_ok()
}

fn validate_thread_id(thread_id: &str) -> Result<(), String> {
    if !thread_id.is_empty()
        && thread_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '~' | '.' | '-'))
    {
        Ok(())
    } else {
        Err("Invalid thread identifier".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_policy_confines_the_database_file() {
        for sql in ["ATTACH 'other.db' AS other", "DETACH other"] {
            assert!(validate_write_sql(sql)
                .unwrap_err()
                .contains("confined to its own file"));
        }
        assert!(validate_write_sql("VACUUM INTO '/tmp/export.db'")
            .unwrap_err()
            .contains("arbitrary path"));
        assert!(validate_write_sql("PRAGMA journal_mode=delete")
            .unwrap_err()
            .contains("schema PRAGMAs"));
    }

    #[test]
    fn write_policy_protects_app_contract_ddl_in_every_identifier_form() {
        for sql in [
            "DROP TABLE _cairn_open_questions",
            "DROP TABLE \"_cairn_open_questions\"",
            "ALTER TABLE `_cairn_open_questions` ADD COLUMN extra TEXT",
            "CREATE INDEX [_cairn_private] ON x(id)",
        ] {
            validate_write_sql(sql).unwrap_err();
        }

        for sql in [
            "INSERT INTO _cairn_open_questions(question) VALUES ('x')",
            "UPDATE \"_cairn_open_questions\" SET question = 'x'",
            "DELETE FROM [_cairn_open_questions]",
        ] {
            assert!(validate_write_sql(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn write_policy_protects_the_starter_record_and_the_ledger_by_name() {
        for sql in [
            "DROP TABLE journal",
            "DROP TABLE IF EXISTS \"intent\"",
            "ALTER TABLE journal ADD COLUMN extra TEXT",
            "ALTER TABLE notes RENAME TO journal",
            "CREATE TABLE IF NOT EXISTS Intent(id INTEGER)",
            "CREATE VIEW journal AS SELECT 1",
            "CREATE INDEX mine ON journal(note)",
            "CREATE TRIGGER mine AFTER INSERT ON main.intent BEGIN SELECT 1; END",
            "DROP TABLE cairn_schema_migrations",
            "DROP TRIGGER _cairn_journal_resolve",
        ] {
            validate_write_statement(sql).unwrap_err();
        }
        // One statement each: a trigger body's `;` is the splitter's concern,
        // not this policy's.
        for sql in [
            "INSERT INTO journal(kind, note) VALUES ('event', 'x')",
            "UPDATE intent SET working = 'x' WHERE id = 1",
            "CREATE TABLE tasks(id INTEGER PRIMARY KEY, intent TEXT, journal TEXT)",
            "CREATE TABLE journal_notes(id INTEGER)",
            "CREATE TABLE digest AS SELECT note FROM journal",
            "CREATE TRIGGER mine AFTER INSERT ON notes BEGIN INSERT INTO journal(kind, note) VALUES ('event', NEW.body); END",
            "ALTER TABLE notes RENAME COLUMN body TO note",
        ] {
            assert!(validate_write_statement(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn write_policy_points_retired_ruling_sql_at_tenets() {
        for sql in [
            "INSERT INTO _cairn_rulings(slug) VALUES ('x')",
            "UPDATE \"_cairn_rulings\" SET slug = 'x'",
            "DELETE FROM [_CAIRN_RULINGS]",
            "DROP TABLE _cairn_rulings",
        ] {
            let error = validate_write_sql(sql).unwrap_err();
            assert!(
                error.contains(sql_policy::RULINGS_ARE_TENETS),
                "{sql}: {error}"
            );
        }
        // A string literal that merely mentions the table is data, not a reference.
        assert!(validate_write_sql("INSERT INTO notes(body) VALUES ('_cairn_rulings')").is_ok());
    }

    async fn insert_legacy_ruling(db: &LocalDb, slug: &str) {
        db.execute_script(format!(
            "INSERT INTO _cairn_rulings(slug,text,status,rationale,provenance)
             VALUES ('{slug}','A ruling','accepted','Because','[\"cairn://p/cairn/1\"]')"
        ))
        .await
        .unwrap();
    }

    async fn applied_versions(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT version FROM cairn_schema_migrations ORDER BY version",
            (),
            |row| crate::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap()
    }

    /// Every registered thread migration's version, in order, less `held`. The
    /// guard tests compare against this rather than a literal list so a new
    /// thread migration does not read as a guard regression.
    fn every_version_but(held: &[&str]) -> Vec<String> {
        crate::threads::db_schema::THREAD_MIGRATIONS
            .iter()
            .map(|migration| migration.version())
            .filter(|version| !held.contains(version))
            .map(str::to_owned)
            .collect()
    }

    #[tokio::test]
    async fn guard_holds_0002_on_a_store_with_unimported_rulings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("held.db");
        let staged = stage_store_for_test(&path, "0001").await;
        insert_legacy_ruling(&staged, "kept-ruling").await;
        drop(staged);

        let db = open_path(path.clone()).await.unwrap();
        // Only 0002 is held; the migrations after it still apply.
        assert_eq!(
            applied_versions(&db).await,
            every_version_but(&[crate::threads::db_schema::RULINGS_TO_TENETS])
        );
        let state = inspect_legacy(&path).await.unwrap().unwrap();
        assert!(state.rulings_table && !state.rulings_dropped);
        assert_eq!(state.rulings.len(), 1);
        assert_eq!(state.rulings[0].slug, "kept-ruling");
    }

    #[tokio::test]
    async fn guard_applies_0002_once_the_store_is_marked_imported() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("imported.db");
        let staged = stage_store_for_test(&path, "0001").await;
        insert_legacy_ruling(&staged, "imported-ruling").await;
        drop(staged);

        mark_rulings_imported(&path);
        let db = open_path(path.clone()).await.unwrap();
        assert_eq!(applied_versions(&db).await, every_version_but(&[]));
        let state = inspect_legacy(&path).await.unwrap().unwrap();
        assert!(!state.rulings_table && state.rulings_dropped);
    }

    #[tokio::test]
    async fn guard_applies_0002_to_an_empty_rulings_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.db");
        drop(stage_store_for_test(&path, "0001").await);

        let db = open_path(path).await.unwrap();
        assert_eq!(applied_versions(&db).await, every_version_but(&[]));
    }

    #[tokio::test]
    async fn a_pre_cutover_marker_vouches_for_copied_rulings_and_a_new_one_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old-marker.db");
        let staged = stage_store_for_test(&old, "0001").await;
        staged
            .execute_script("INSERT INTO _cairn_arc_imports(id) VALUES (1)")
            .await
            .unwrap();
        drop(staged);
        assert!(
            inspect_legacy(&old)
                .await
                .unwrap()
                .unwrap()
                .arc_rulings_copied
        );
        // 0003 keeps an existing marker's meaning.
        drop(open_path(old.clone()).await.unwrap());
        assert!(
            inspect_legacy(&old)
                .await
                .unwrap()
                .unwrap()
                .arc_rulings_copied
        );

        let new = dir.path().join("new-marker.db");
        let db = open_path(new.clone()).await.unwrap();
        db.execute_script("INSERT INTO _cairn_arc_imports(id, rulings_copied) VALUES (1, 0)")
            .await
            .unwrap();
        assert!(
            !inspect_legacy(&new)
                .await
                .unwrap()
                .unwrap()
                .arc_rulings_copied
        );
    }

    #[tokio::test]
    async fn the_starter_record_holds_one_intent_row_and_a_kinded_journal() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_path(dir.path().join("record.db")).await.unwrap();
        let stamp = || async {
            db.query_opt_text("SELECT updated_at FROM intent WHERE id = 1", ())
                .await
                .unwrap()
        };
        assert_eq!(stamp().await, None, "an unwritten intent row is unstamped");
        db.execute(
            "UPDATE intent SET current_intent = 'Ship it' WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        assert!(stamp().await.is_some_and(|at| at.ends_with('Z')));
        assert!(db
            .execute("DELETE FROM intent WHERE id = 1", ())
            .await
            .unwrap_err()
            .to_string()
            .contains("intent is one row"));
        assert!(db
            .execute("INSERT INTO intent(id) VALUES (2)", ())
            .await
            .is_err());

        assert!(db
            .execute("INSERT INTO journal(kind, note) VALUES ('ruling', 'x')", ())
            .await
            .is_err());
        assert!(db
            .execute(
                "INSERT INTO journal(kind, note, resolution) VALUES ('event', 'x', 'done')",
                ()
            )
            .await
            .is_err());
        assert!(db
            .execute(
                "INSERT INTO journal(kind, note, refs) VALUES ('event', 'x', 'a b')",
                ()
            )
            .await
            .is_err());
        db.execute(
            "INSERT INTO journal(kind, note) VALUES ('watch', 'Lease renewal')",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE journal SET resolution = 'Renewed' WHERE kind = 'watch'",
            (),
        )
        .await
        .unwrap();
        let (ts, refs, resolved_at) = db
            .query_one(
                "SELECT ts, refs, resolved_at FROM journal WHERE kind = 'watch'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.get::<Option<String>>(2)?)),
            )
            .await
            .unwrap();
        assert!(ts.ends_with('Z'));
        assert_eq!(refs, "[]");
        assert!(
            resolved_at.is_some(),
            "patching a resolution stamps its time"
        );
    }

    #[tokio::test]
    async fn the_starter_record_folds_in_open_questions_and_moves_a_colliding_table_aside() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("collide.db");
        let staged = stage_store_for_test(&path, "0004").await;
        staged
            .execute_script(
                "INSERT INTO _cairn_open_questions(question, provenance, created_at)
                 VALUES ('Who owns aliases?', '[\"cairn://p/cairn/1\"]', 1762387200);
                 INSERT INTO _cairn_open_questions(question) VALUES ('Second?');",
            )
            .await
            .unwrap();
        staged
            .execute_batch(
                "CREATE TABLE journal(id INTEGER PRIMARY KEY, at TEXT NOT NULL, entry TEXT NOT NULL);
                 CREATE INDEX journal_at ON journal(at);
                 CREATE TABLE journal_own(id INTEGER);",
            )
            .await
            .unwrap();
        staged
            .execute_script("INSERT INTO journal(at, entry) VALUES ('11-05', 'mine')")
            .await
            .unwrap();
        drop(staged);

        let db = open_path(path.clone()).await.unwrap();
        let questions = db
            .query_all(
                "SELECT ts, note, refs FROM journal WHERE kind = 'question' ORDER BY id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(questions.len(), 2);
        assert_eq!(
            questions[0],
            (
                "2025-11-06T00:00:00Z".to_string(),
                "Who owns aliases?".to_string(),
                "[\"cairn://p/cairn/1\"]".to_string()
            )
        );
        assert_eq!(questions[1].2, "[]");
        assert_eq!(
            db.query_opt_text("SELECT entry FROM journal_own_2", ())
                .await
                .unwrap()
                .as_deref(),
            Some("mine"),
            "`journal_own` was taken, so the thread's table moved to `journal_own_2`"
        );
        let notices = db
            .query_all("SELECT note FROM journal WHERE kind = 'event'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name = '_cairn_open_questions'",
                ()
            )
            .await
            .unwrap(),
            Some(0)
        );

        // A second open, as the next process makes it, changes nothing.
        drop(db);
        cache().write().await.remove(&path);
        let again = open_path(path).await.unwrap();
        assert_eq!(
            again
                .query_opt_i64("SELECT COUNT(*) FROM journal", ())
                .await
                .unwrap(),
            Some(3)
        );
    }

    #[tokio::test]
    async fn a_store_past_the_starter_record_still_has_its_own_headlines_moved_aside() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("headlines-collide.db");
        let staged = stage_store_for_test(&path, crate::threads::db_schema::THREAD_RECORD).await;
        staged
            .execute_batch(
                "CREATE TABLE headlines(id INTEGER PRIMARY KEY, line TEXT, link TEXT, created_at TEXT, retired_at TEXT);
                 CREATE TABLE headline_cursor(id INTEGER);",
            )
            .await
            .unwrap();
        staged
            .execute_script(
                "INSERT INTO headlines(line, link) VALUES ('Mine', 'cairn://p/cairn/1');
                 INSERT INTO journal(kind, note) VALUES ('decision', 'Kept');",
            )
            .await
            .unwrap();
        drop(staged);

        let db = open_path(path.clone()).await.unwrap();
        assert_eq!(applied_versions(&db).await, every_version_but(&[]));
        assert_eq!(
            db.query_opt_text("SELECT line FROM headlines_own", ())
                .await
                .unwrap()
                .as_deref(),
            Some("Mine")
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM headlines", ())
                .await
                .unwrap(),
            Some(0),
            "the starter `headlines` took the name"
        );
        let notices = db
            .query_all("SELECT note FROM journal WHERE kind = 'event'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(notices.len(), 1, "{notices:?}");
        // `intent` and `journal` were Cairn's already and stay put.
        assert_eq!(
            db.query_opt_text("SELECT note FROM journal WHERE kind = 'decision'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("Kept")
        );

        drop(db);
        cache().write().await.remove(&path);
        let again = open_path(path).await.unwrap();
        assert_eq!(
            again
                .query_opt_i64("SELECT COUNT(*) FROM journal WHERE kind = 'event'", ())
                .await
                .unwrap(),
            Some(1),
            "a second open claims nothing"
        );
    }

    #[tokio::test]
    async fn headlines_are_capped_bounded_and_canonically_linked() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_path(dir.path().join("headlines.db")).await.unwrap();
        let insert = |line: String, link: &str| {
            let db = db.clone();
            let link = link.to_string();
            async move {
                db.execute(
                    "INSERT INTO headlines(line, ref) VALUES (?1, ?2)",
                    cairn_db::turso::params![line, link],
                )
                .await
                .map_err(|error| error.to_string())
            }
        };
        insert("x".repeat(251), "cairn://p/cairn/1")
            .await
            .unwrap_err();
        assert!(insert("   ".into(), "cairn://p/cairn/1").await.is_err());
        for relative in ["cairn:~/db/journal/1", "cairn:@/issues", "6768"] {
            insert("Line".into(), relative).await.unwrap_err();
        }
        insert("x".repeat(250), "https://example.com")
            .await
            .unwrap();
        for n in 2..=10 {
            insert(format!("Line {n}"), "cairn://p/cairn/1")
                .await
                .unwrap();
        }
        insert("Eleventh".into(), "cairn://p/cairn/1")
            .await
            .unwrap_err();

        // Rows are addressed by line: a refused insert may still spend an id.
        db.execute(
            "UPDATE headlines SET until = '2099-11-11 08:00:00' WHERE line = 'Line 2'",
            (),
        )
        .await
        .unwrap_err()
        .to_string();
        db.execute(
            "UPDATE headlines SET ref = 'cairn:~/db' WHERE line = 'Line 2'",
            (),
        )
        .await
        .unwrap_err()
        .to_string();

        // Retiring one is a patch of `until`, and makes room.
        let retired = db
            .execute(
                "UPDATE headlines SET until = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE line = 'Line 2'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(retired, 1);
        insert("Eleventh".into(), "cairn://p/cairn/1")
            .await
            .unwrap();
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM headlines", ())
                .await
                .unwrap(),
            Some(11),
            "a retired line is kept"
        );
    }

    #[tokio::test]
    async fn inspecting_a_missing_store_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.db");
        assert_eq!(inspect_legacy(&path).await.unwrap(), None);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn opening_a_preexisting_store_installs_app_schema_and_hides_it_from_census() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thread.db");
        let preexisting = LocalDb::open(&path).await.unwrap();
        preexisting
            .execute_batch(
                "CREATE TABLE xcairn_notes(id INTEGER); INSERT INTO xcairn_notes VALUES (1)",
            )
            .await
            .unwrap();
        drop(preexisting);

        let thread_id = "census-preexisting";
        use_test_path(thread_id, path.clone());
        let db = open_path(path).await.unwrap();
        let names = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name",
                            (),
                        )
                        .await?;
                    let mut names = Vec::new();
                    while let Some(row) = rows.next().await? {
                        names.push(row.get::<String>(0)?);
                    }
                    Ok(names)
                })
            })
            .await
            .unwrap();
        assert!(!names.iter().any(|name| name == "_cairn_rulings"));
        assert!(!names.iter().any(|name| name == "_cairn_open_questions"));
        assert!(names.iter().any(|name| name == "intent"));
        assert!(names.iter().any(|name| name == "journal"));
        assert!(names.iter().any(|name| name == "headlines"));
        assert!(names.iter().any(|name| name == "_cairn_grant_writes"));
        assert!(names.iter().any(|name| name == "cairn_schema_migrations"));
        assert!(names
            .iter()
            .any(|name| name == "__turso_internal_mvcc_meta"));

        let census = census(thread_id).await.unwrap();
        assert_eq!(census.tables, [("xcairn_notes".to_string(), 1)]);
    }

    #[tokio::test]
    async fn granted_statements_attribute_bulk_upserts_and_roll_back_with_their_audit() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_path(dir.path().join("grants.db")).await.unwrap();
        db.execute("CREATE TABLE board(id INTEGER PRIMARY KEY, note TEXT)", ())
            .await
            .unwrap();
        let attribution = GrantAttribution {
            grant_id: "grant".into(),
            issue: "cairn://p/p/1".into(),
            node: "cairn://p/p/1/1/builder".into(),
            run_id: Some("run".into()),
        };
        let statement = |id, action, suffix: &str| WriteStatement {
            sql: format!("INSERT INTO board VALUES ({id}, 'note') {suffix} RETURNING id"),
            params: vec![],
            row: Some(RowTarget {
                table: "board".into(),
                action,
                key: RowKey::Returned,
                position: Some(id as usize),
            }),
        };
        let apply = |statements: Vec<WriteStatement>, attribution: Option<GrantAttribution>| {
            let db = db.clone();
            async move {
                db.write(move |conn| {
                    Box::pin(execute_statements(
                        conn,
                        statements.clone(),
                        Arc::default(),
                        attribution.clone(),
                    ))
                })
                .await
            }
        };
        let bulk = apply(
            vec![
                statement(1, RowAction::Insert, ""),
                statement(2, RowAction::Insert, ""),
            ],
            Some(attribution.clone()),
        )
        .await
        .unwrap();
        assert_eq!(bulk.changed, 2);
        assert_eq!(bulk.per_statement.len(), 2);
        apply(
            vec![statement(
                1,
                RowAction::Upsert,
                "ON CONFLICT(id) DO UPDATE SET note = 'updated'",
            )],
            Some(attribution.clone()),
        )
        .await
        .unwrap();
        let records = db.query_all(
            "SELECT grant_id, issue, node, run_id, table_name, action, row_key, changed FROM _cairn_grant_writes ORDER BY id",
            (), |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.text(4)?, row.text(5)?, row.text(6)?, row.i64(7)?))
        ).await.unwrap();
        assert_eq!(records.len(), 3);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record.0, attribution.grant_id);
            assert_eq!(record.1, attribution.issue);
            assert_eq!(record.2, attribution.node);
            assert_eq!(record.3, "run");
            assert_eq!(record.4, "board");
            assert_eq!(record.5, if index == 2 { "upsert" } else { "insert" });
            assert_eq!(record.6, if index == 1 { "2" } else { "1" });
            assert_eq!(record.7, 1);
        }
        // A later failed row rolls back both earlier rows and their records.
        assert!(apply(
            vec![
                statement(3, RowAction::Insert, ""),
                statement(1, RowAction::Insert, "")
            ],
            Some(attribution.clone())
        )
        .await
        .is_err());
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM board", ())
                .await
                .unwrap(),
            Some(2)
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM _cairn_grant_writes", ())
                .await
                .unwrap(),
            Some(3)
        );
        apply(vec![statement(4, RowAction::Insert, "")], None)
            .await
            .unwrap();
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM _cairn_grant_writes", ())
                .await
                .unwrap(),
            Some(3)
        );
        // An audit failure must also prevent the user's row from committing.
        db.execute_script("CREATE TRIGGER reject_audit BEFORE INSERT ON _cairn_grant_writes BEGIN SELECT RAISE(ABORT, 'audit unavailable'); END").await.unwrap();
        assert!(
            apply(vec![statement(5, RowAction::Insert, "")], Some(attribution))
                .await
                .is_err()
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM board WHERE id = 5", ())
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[test]
    fn errors_hide_database_and_os_home_paths() {
        let raw = format!(
            "failed at {}/x.db and {}",
            cairn_common::paths::thread_db_dir().display(),
            cairn_common::paths::os_home_dir().unwrap().display()
        );
        let sanitized = sanitize_error(raw);
        assert!(!sanitized.contains(
            &cairn_common::paths::thread_db_dir()
                .to_string_lossy()
                .to_string()
        ));
        assert!(!sanitized.contains(
            &cairn_common::paths::os_home_dir()
                .unwrap()
                .to_string_lossy()
                .to_string()
        ));
    }
}
