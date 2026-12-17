//! Durable, app-hosted SQL storage owned by threads.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::resource_support::sql_policy;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::threads::db_schema::CATALOG_TABLE_PREDICATE;
#[cfg(test)]
use cairn_core_base::threads::store::use_test_path;
use cairn_core_base::threads::store::{
    open, open_path, sanitize_error, store_path, validate_thread_id,
};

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
    /// The thread's home, for addresses and messages.
    pub home: cairn_uri::ThreadHome,
    pub attribution: Option<GrantAttribution>,
}

impl WriteScope {
    /// `cairn://p/<project>/<thread>/db`.
    pub fn db_root(&self) -> String {
        format!(
            "{}/db",
            cairn_uri::build_thread_uri(&self.project, &self.home)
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
    emitter: &dyn cairn_core_base::services::EventEmitter,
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
                "name": scope.home.path(),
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
) -> cairn_core_base::storage::DbResult<Executed> {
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
            cairn_core_base::storage::DbError::Row(message)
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
                    || cairn_core_base::threads::db_schema::is_app_table(name)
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
pub(super) fn check_failure_fix(engine: &str, table: Option<&str>) -> Option<String> {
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
}
