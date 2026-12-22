use std::sync::Arc;

use super::namespace::{self, SqlScope, SqlSource, Statement};
use crate::resource_support::sql_policy;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_core_base::threads::db_schema::CATALOG_TABLE_PREDICATE;
use cairn_core_base::threads::store::sanitize_error;

#[derive(Clone)]
pub struct ThreadStore {
    pub thread_id: String,
    pub db: Arc<LocalDb>,
}

impl ThreadStore {
    pub async fn open(db: &Arc<LocalDb>, thread_id: &str) -> Result<Self, String> {
        require_record(db, thread_id).await?;
        Ok(Self {
            thread_id: thread_id.to_string(),
            db: db.clone(),
        })
    }

    pub async fn query_all<T: Send + 'static>(
        &self,
        sql: impl Into<String>,
        params: impl cairn_db::turso::IntoParams + Send + 'static,
        map: impl Fn(&cairn_db::turso::Row) -> DbResult<T> + Send + Sync + 'static,
    ) -> DbResult<Vec<T>> {
        namespace::query_all(self, sql, params, map).await
    }
}

impl SqlSource for ThreadStore {
    fn local(&self) -> &LocalDb {
        &self.db
    }

    fn scope(&self) -> SqlScope {
        SqlScope::Thread(self.thread_id.clone())
    }
}

// WHY: birth and the store import both write the intent row, so a thread without one still has
// its record in a file. An empty record served in its place would take new rows whose ids collide
// with the file's when the import is retried.
pub async fn require_record(db: &LocalDb, thread_id: &str) -> Result<(), String> {
    let moved = db
        .query_opt_i64(
            "SELECT 1 FROM thread_intent WHERE thread_id = ?1 AND id = 1",
            (thread_id.to_string(),),
        )
        .await
        .map_err(sanitize_error)?
        .is_some();
    if moved {
        return Ok(());
    }
    Err(match super::store_import::held_reason(thread_id) {
        Some(reason) => format!(
            "this thread's record has not been moved into the database yet: {reason}. Its file is untouched, and the next start of Cairn tries again"
        ),
        None => "this thread has no record in the database: it does not exist, or its record has not been moved in yet".to_string(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadCensus {
    pub tables: Vec<(String, i64)>,
    pub last_write: Option<i64>,
}

pub async fn census(db: &LocalDb, thread_id: &str) -> DbResult<ThreadCensus> {
    let owner = thread_id.to_string();
    let made = db
        .query_all(
            "SELECT n, name FROM thread_objects WHERE thread_id = ?1 AND kind = 'table' ORDER BY name",
            (owner.clone(),),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await?;
    let mut tables = Vec::with_capacity(made.len());
    for (n, name) in made {
        let table = cairn_db::storage::retention::thread_object_name(n);
        let rows = db
            .query_opt_i64(format!("SELECT COUNT(*) FROM {table}"), ())
            .await?;
        tables.push((name, rows.unwrap_or(0)));
    }
    let mut newest: Option<String> = None;
    for sql in [
        "SELECT updated_at FROM thread_intent WHERE thread_id = ?1 AND id = 1",
        "SELECT MAX(ts) FROM thread_journal WHERE thread_id = ?1",
        "SELECT MAX(ts) FROM thread_headlines WHERE thread_id = ?1",
        "SELECT MAX(ts) FROM thread_grant_writes WHERE thread_id = ?1",
    ] {
        newest = newest.max(db.query_opt_text(sql, (owner.clone(),)).await?);
    }
    Ok(ThreadCensus {
        tables,
        last_write: newest
            .and_then(|at| chrono::DateTime::parse_from_rfc3339(&at).ok())
            .map(|at| at.timestamp()),
    })
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowKey {
    Known(String),
    Returned,
    Unaddressed,
    Matched,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowTarget {
    pub table: String,
    pub action: RowAction,
    pub key: RowKey,
    pub position: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct WriteStatement {
    pub sql: String,
    pub params: Vec<cairn_db::turso::Value>,
    pub row: Option<RowTarget>,
}

#[derive(Debug, Clone)]
pub struct GrantAttribution {
    pub grant_id: String,
    pub issue: String,
    pub node: String,
    pub run_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WriteScope {
    pub thread_id: String,
    pub project_id: String,
    pub project: String,
    pub home: cairn_uri::ThreadHome,
    pub attribution: Option<GrantAttribution>,
}

impl WriteScope {
    pub fn db_root(&self) -> String {
        format!(
            "{}/db",
            cairn_uri::build_thread_uri(&self.project, &self.home)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChange {
    pub table: Option<String>,
    pub action: &'static str,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOutcome {
    pub changed: u64,
    pub changes: Vec<RowChange>,
    pub rows: Vec<Option<String>>,
}

pub const THREAD_DB_CHANGE_TABLE: &str = "thread_db";

pub async fn apply_write(
    scope: &WriteScope,
    statements: Vec<WriteStatement>,
    emitter: &dyn cairn_core_base::services::EventEmitter,
    db: &Arc<LocalDb>,
) -> Result<WriteOutcome, String> {
    police(&statements)?;
    let store = ThreadStore::open(db, &scope.thread_id).await?;
    let mut parsed = Vec::with_capacity(statements.len());
    for (index, statement) in statements.iter().enumerate() {
        let resolved =
            Statement::parse(&statement.sql, statement.params.clone()).map_err(|error| {
                let failed = StatementFailure {
                    index,
                    position: statement.row.as_ref().and_then(|target| target.position),
                    error: error.to_string(),
                };
                format!("{}: {}", failed.label(), sanitize_error(&failed.error))
            })?;
        parsed.push((resolved, statement.clone()));
    }
    let schema_statements = parsed
        .iter()
        .filter(|(statement, _)| statement.is_schema_change())
        .count();
    let failure: FailureSlot = Arc::default();
    let batch = Arc::new(WriteBatch {
        thread_id: scope.thread_id.clone(),
        statements: parsed,
        attribution: scope.attribution.clone(),
        reindex_thread: schema_statements > 0,
    });
    let slot = failure.clone();
    let executed = namespace::transact(db, &scope.thread_id, schema_statements, move |conn| {
        let (batch, failure) = (batch.clone(), slot.clone());
        Box::pin(async move { execute_statements(conn, &batch, &failure).await })
    })
    .await;
    let executed = match executed {
        Ok(executed) => executed,
        Err(DbError::SchemaChangeBudgetExceeded) => {
            return Err("this schema change took longer than the 2 seconds one may hold the database for, so nothing was applied. Create the table in one write and fill it in a second".to_string())
        }
        Err(error) => {
            let failed = failure
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            return Err(match failed {
                Some(failed) => {
                    explain_failure(&store, scope, &statements[failed.index], &failed).await
                }
                None => sanitize_error(error),
            });
        }
    };

    let root = scope.db_root();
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
        super::headlines::rearm_thread(db, &scope.thread_id, &scope.project_id).await;
    }
    let row_uris: Vec<String> = rows.iter().flatten().cloned().collect();
    crate::orchestrator::wakes::conditions::notify_thread_db_written(&scope.thread_id, &row_uris);
    Ok(WriteOutcome {
        changed: executed.changed,
        changes,
        rows,
    })
}

fn is_read_statement(sql: &str) -> bool {
    matches!(
        sql_policy::sql_tokens(sql).first().map(String::as_str),
        Some("SELECT" | "EXPLAIN" | "PRAGMA")
    )
}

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

struct StatementResult {
    changed: u64,
    returned_key: Option<String>,
}

struct Executed {
    changed: u64,
    per_statement: Vec<StatementResult>,
}

struct StatementFailure {
    index: usize,
    position: Option<usize>,
    error: String,
}

impl StatementFailure {
    fn label(&self) -> String {
        match self.position {
            Some(position) => format!("rows[{position}] failed"),
            None => format!("statement {} failed", self.index + 1),
        }
    }
}

type FailureSlot = Arc<std::sync::Mutex<Option<StatementFailure>>>;

struct WriteBatch {
    thread_id: String,
    statements: Vec<(Statement, WriteStatement)>,
    attribution: Option<GrantAttribution>,
    reindex_thread: bool,
}

impl WriteBatch {
    fn indexing(&self, executed: &Executed) -> super::search_rows::RowIndexing {
        let mut indexing = super::search_rows::RowIndexing::default();
        if self.reindex_thread {
            indexing.thread(&self.thread_id);
        }
        for ((_, statement), result) in self.statements.iter().zip(&executed.per_statement) {
            match &statement.row {
                Some(target) => match (&target.key, &result.returned_key) {
                    (RowKey::Known(key), _) | (RowKey::Returned, Some(key)) => indexing.row(
                        &self.thread_id,
                        &target.table,
                        key,
                        target.action == RowAction::Delete,
                    ),
                    (RowKey::Matched, _) => indexing.table(&self.thread_id, &target.table),
                    _ => {}
                },
                None => match sql_policy::statement_target(&statement.sql) {
                    Some((table, _)) => indexing.table(&self.thread_id, &table),
                    None if is_read_statement(&statement.sql) => {}
                    None => indexing.thread(&self.thread_id),
                },
            }
        }
        indexing
    }
}

async fn execute_statements(
    conn: &cairn_db::storage::TrackedConnection,
    batch: &WriteBatch,
    failure: &FailureSlot,
) -> DbResult<Executed> {
    let record = |failed: Option<StatementFailure>| {
        *failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = failed;
    };
    record(None);
    let mut executed = Executed {
        changed: 0,
        per_statement: Vec::with_capacity(batch.statements.len()),
    };
    for (index, (resolved, statement)) in batch.statements.iter().enumerate() {
        let position = statement.row.as_ref().and_then(|target| target.position);
        let result = match resolved.execute(conn, &batch.thread_id).await {
            Ok(result) => result,
            // WHY: a conflict with another writer is retried only while it keeps its own type.
            Err(error) if error.is_transient() => return Err(error),
            Err(error) => {
                let failed = StatementFailure {
                    index,
                    position,
                    error: error.to_string(),
                };
                let message = format!("{}: {}", failed.label(), failed.error);
                record(Some(failed));
                return Err(DbError::Row(message));
            }
        };
        let returned_key = statement
            .row
            .as_ref()
            .filter(|target| target.key == RowKey::Returned)
            .and_then(|_| result.rows.first()?.first())
            .and_then(crate::resource_support::sql_rows::pk_segment);
        let result = StatementResult {
            changed: result.changed,
            returned_key,
        };
        if let (Some(attribution), Some(target)) = (&batch.attribution, &statement.row) {
            let key = match (&target.key, &result.returned_key) {
                (RowKey::Known(key), _) | (RowKey::Returned, Some(key)) => Some(key.clone()),
                _ => None,
            };
            conn.execute(
                "INSERT INTO thread_grant_writes
                 (thread_id, id, grant_id, issue, node, run_id, table_name, action, row_key, changed)
                 VALUES (?1,
                         (SELECT COALESCE(MAX(id), 0) + 1 FROM thread_grant_writes WHERE thread_id = ?1),
                         ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                cairn_db::turso::params![
                    batch.thread_id.as_str(),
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
    batch.indexing(&executed).enqueue_conn(conn).await?;
    Ok(executed)
}

async fn explain_failure(
    db: &ThreadStore,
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
    db: &ThreadStore,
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

fn leading_identifier(text: &str) -> Option<String> {
    let word: String = text
        .trim_start()
        .chars()
        .take_while(|ch| !ch.is_whitespace() && !matches!(ch, ',' | ';' | '(' | ')'))
        .collect();
    let word = word.trim_matches(|ch| matches!(ch, '"' | '`' | '\'' | '[' | ']'));
    (!word.is_empty()).then(|| word.to_string())
}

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

fn missing_table(engine: &str) -> Option<String> {
    const NO_SUCH: &str = "no such table: ";
    let at = engine.find(NO_SUCH)?;
    let named = leading_identifier(&engine[at + NO_SUCH.len()..])?;
    Some(match named.split_once('.') {
        Some((schema, table)) if schema.eq_ignore_ascii_case("main") => table.to_string(),
        _ => named,
    })
}

pub fn split_write_sql(sql: &str) -> Result<Vec<String>, String> {
    let statements = sql_policy::split_statements(sql);
    if statements.is_empty() {
        return Err("SQL write is empty".to_string());
    }
    Ok(statements)
}

fn validate_write_statement(statement: &str) -> Result<(), String> {
    sql_policy::refuse_retired_rulings(statement)?;
    let identifiers = sql_policy::sql_identifiers(statement);
    let tokens = sql_policy::sql_tokens(statement);
    let first = tokens
        .first()
        .map(String::as_str)
        .ok_or_else(|| "SQL write is empty".to_string())?;
    match first {
        "ATTACH" | "DETACH" => return Err("A thread's database holds only its own tables; ATTACH and DETACH would reach another database".to_string()),
        "VACUUM" => return Err("VACUUM is not permitted because VACUUM INTO can write an arbitrary path".to_string()),
        "PRAGMA" => sql_policy::validate_schema_pragma(&tokens)?,
        "ANALYZE" | "REINDEX" => return Err(format!("{first} is not available to a thread database: it would run over Cairn's own tables and every other thread's")),
        "SELECT" | "WITH" | "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "CREATE"
        | "DROP" | "ALTER" | "EXPLAIN" => {}
        other => return Err(format!("Unsupported SQL statement '{other}' for a thread database write")),
    }
    if matches!(first, "CREATE" | "DROP" | "ALTER") {
        let prefixed = identifiers
            .into_iter()
            .find(|identifier| identifier.to_ascii_lowercase().starts_with("_cairn_"));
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

#[cfg(test)]
fn validate_write_sql(sql: &str) -> Result<Vec<String>, String> {
    let statements = split_write_sql(sql)?;
    statements
        .iter()
        .try_for_each(|statement| validate_write_statement(statement))?;
    Ok(statements)
}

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
                .contains("holds only its own tables"));
        }
        for sql in ["ANALYZE", "REINDEX notes"] {
            assert!(validate_write_sql(sql)
                .unwrap_err()
                .contains("every other thread's"));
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
        assert!(validate_write_sql("INSERT INTO notes(body) VALUES ('_cairn_rulings')").is_ok());
    }

    #[tokio::test]
    async fn granted_statements_attribute_bulk_upserts_and_roll_back_with_their_audit() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("grants.db").await);
        let store = crate::threads::testing::seed_record(&db, "owner").await;
        store
            .execute("CREATE TABLE board(id INTEGER PRIMARY KEY, note TEXT)", ())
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
                let batch = Arc::new(WriteBatch {
                    thread_id: "owner".into(),
                    statements: statements
                        .into_iter()
                        .map(|statement| {
                            let parsed =
                                Statement::parse(&statement.sql, statement.params.clone()).unwrap();
                            (parsed, statement)
                        })
                        .collect(),
                    attribution,
                    reindex_thread: false,
                });
                db.write(move |conn| {
                    let batch = batch.clone();
                    Box::pin(async move { execute_statements(conn, &batch, &Arc::default()).await })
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
        let records = store.query_all(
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
            store
                .query_opt_i64("SELECT COUNT(*) FROM board", ())
                .await
                .unwrap(),
            Some(2)
        );
        assert_eq!(
            store
                .query_opt_i64("SELECT COUNT(*) FROM _cairn_grant_writes", ())
                .await
                .unwrap(),
            Some(3)
        );
        apply(vec![statement(4, RowAction::Insert, "")], None)
            .await
            .unwrap();
        assert_eq!(
            store
                .query_opt_i64("SELECT COUNT(*) FROM _cairn_grant_writes", ())
                .await
                .unwrap(),
            Some(3)
        );
        db.execute_batch("CREATE TRIGGER reject_audit BEFORE INSERT ON thread_grant_writes BEGIN SELECT RAISE(ABORT, 'audit unavailable'); END").await.unwrap();
        assert!(
            apply(vec![statement(5, RowAction::Insert, "")], Some(attribution))
                .await
                .is_err()
        );
        assert_eq!(
            store
                .query_opt_i64("SELECT COUNT(*) FROM board WHERE id = 5", ())
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn concurrent_writers_take_distinct_ids_and_share_one_headline_cap() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("concurrent-writers.db").await);
        let store = crate::threads::testing::seed_record(&db, "owner").await;
        let emitter = cairn_core_base::services::testing::CapturingEmitter::default();
        let write = |table: &'static str, granted: bool| {
            let (db, emitter) = (db.clone(), &emitter);
            async move {
                let columns = match table {
                    "journal" => "(kind, note) VALUES ('event', 'x')",
                    _ => "(line, ref) VALUES ('x', 'cairn://p/p/1')",
                };
                let scope = WriteScope {
                    thread_id: "owner".into(),
                    project_id: "record-project".into(),
                    project: "records".into(),
                    home: cairn_uri::ThreadHome::top("owner"),
                    attribution: granted.then(|| GrantAttribution {
                        grant_id: "g".into(),
                        issue: "i".into(),
                        node: "n".into(),
                        run_id: None,
                    }),
                };
                apply_write(
                    &scope,
                    vec![WriteStatement {
                        sql: format!("INSERT INTO {table} {columns} RETURNING id"),
                        params: vec![],
                        row: Some(RowTarget {
                            table: table.into(),
                            action: RowAction::Insert,
                            key: RowKey::Returned,
                            position: None,
                        }),
                    }],
                    emitter,
                    &db,
                )
                .await
            }
        };
        let journal =
            futures_util::future::join_all((0..8).map(|n| write("journal", n % 2 == 0))).await;
        for outcome in journal {
            outcome.unwrap();
        }
        let headlines =
            futures_util::future::join_all((0..12).map(|_| write("headlines", false))).await;
        assert_eq!(
            headlines.iter().filter(|outcome| outcome.is_ok()).count(),
            10
        );
        for (sql, expected) in [
            ("SELECT count(DISTINCT id) FROM journal WHERE id <= 8", 8),
            (
                "SELECT count(DISTINCT id) FROM _cairn_grant_writes WHERE id <= 4",
                4,
            ),
            ("SELECT count(*) FROM headlines", 10),
        ] {
            assert_eq!(
                store.query_opt_i64(sql, ()).await.unwrap(),
                Some(expected),
                "{sql}"
            );
        }
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(DISTINCT source_id) FROM search_outbox WHERE content_type = 'thread_row'",
                (),
            )
            .await
            .unwrap(),
            Some(18)
        );
    }

    #[tokio::test]
    async fn only_a_change_to_the_quoted_text_dates_it_and_the_date_stays_hidden() {
        const OLD: &str = "2020-01-01T00:00:00Z";
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("text-written.db").await);
        let store = crate::threads::testing::seed_record(&db, "owner").await;
        store
            .execute_script(
                "INSERT INTO journal(kind, note) VALUES ('watch', 'first');
                 INSERT INTO headlines(line, ref) VALUES ('first', 'https://example.org');",
            )
            .await
            .unwrap();
        let stamps = |table: &'static str| {
            let db = db.clone();
            async move {
                db.query_one(
                    format!(
                        "SELECT text_written_at FROM {table} WHERE thread_id = 'owner' AND id = 1"
                    ),
                    (),
                    |row| row.opt_text(0),
                )
                .await
                .unwrap()
            }
        };
        for (table, sql, dates_text) in [
            (
                "thread_intent",
                "UPDATE intent SET working = 'busy' WHERE id = 1",
                false,
            ),
            (
                "thread_intent",
                "UPDATE intent SET current_intent = current_intent WHERE id = 1",
                false,
            ),
            (
                "thread_intent",
                "UPDATE intent SET current_intent = 'Go' WHERE id = 1",
                true,
            ),
            (
                "thread_journal",
                "UPDATE journal SET note = 'first', refs = '[\"x\"]' WHERE id = 1",
                false,
            ),
            (
                "thread_journal",
                "UPDATE journal SET resolution = 'done' WHERE id = 1",
                false,
            ),
            (
                "thread_journal",
                "UPDATE journal SET note = 'second' WHERE id = 1",
                true,
            ),
            (
                "thread_journal",
                "UPDATE journal SET kind = 'queue' WHERE id = 1",
                true,
            ),
            (
                "thread_journal",
                "INSERT INTO journal(id, kind, note) VALUES (1, 'queue', 'third')
                 ON CONFLICT(id) DO UPDATE SET note = excluded.note",
                true,
            ),
            (
                "thread_headlines",
                "UPDATE headlines SET until = '2099-01-01T00:00:00Z' WHERE id = 1",
                false,
            ),
            (
                "thread_headlines",
                "UPDATE headlines SET line = 'second' WHERE id = 1",
                true,
            ),
        ] {
            db.execute(
                format!("UPDATE {table} SET text_written_at = '{OLD}' WHERE thread_id = 'owner'"),
                (),
            )
            .await
            .unwrap();
            assert_eq!(store.execute(sql, ()).await.unwrap(), 1, "{sql}");
            assert_eq!(
                stamps(table).await.as_deref() != Some(OLD),
                dates_text,
                "{sql}"
            );
        }

        store
            .execute(
                "UPDATE intent SET current_intent = 'Stay', updated_at = '2021-01-01T00:00:00Z' WHERE id = 1",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .query_opt_text("SELECT updated_at FROM intent", ())
                .await
                .unwrap()
                .as_deref(),
            Some("2021-01-01T00:00:00Z"),
            "dating the text keeps a row time the writer set"
        );
        store
            .execute("UPDATE intent SET working = 'later' WHERE id = 1", ())
            .await
            .unwrap();
        assert_ne!(
            store
                .query_opt_text("SELECT updated_at FROM intent", ())
                .await
                .unwrap()
                .as_deref(),
            Some("2021-01-01T00:00:00Z")
        );
        for (table, columns) in [("intent", 4), ("journal", 7), ("headlines", 5)] {
            let width = store
                .query_all(format!("SELECT * FROM {table}"), (), |row| {
                    Ok(row.column_count())
                })
                .await
                .unwrap();
            assert_eq!(width, [columns], "{table}");
            let shape = crate::resource_support::sql_rows::load_shape(&store, table)
                .await
                .unwrap()
                .unwrap();
            assert!(shape.column("text_written_at").is_none(), "{table}");
        }
    }

    #[tokio::test]
    async fn explain_and_schema_references_name_only_the_threads_own_objects() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("explain-thread.db").await);
        let store = crate::threads::testing::seed_record(&db, "owner").await;
        store
            .execute_script(
                "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT UNIQUE);
                 CREATE TABLE marks(id INTEGER PRIMARY KEY, note INTEGER REFERENCES notes(id));",
            )
            .await
            .unwrap();
        for sql in [
            "EXPLAIN QUERY PLAN SELECT * FROM notes JOIN journal ON journal.id = notes.id WHERE body = 'x'",
            "EXPLAIN SELECT note FROM journal",
        ] {
            let plan = store
                .query_all(sql, (), |row| {
                    (0..row.column_count())
                        .map(|index| Ok(format!("{:?}", row.get_value(index)?)))
                        .collect::<DbResult<Vec<_>>>()
                })
                .await
                .unwrap()
                .concat()
                .join(" ");
            assert!(!plan.is_empty(), "{sql}");
            assert!(
                !plan.contains("thread_obj") && !plan.contains("thread_journal"),
                "{plan}"
            );
        }
        let tables = crate::resource_support::sql_schema::schema_projection(&store)
            .await
            .unwrap();
        let marks = tables.iter().find(|table| table.name == "marks").unwrap();
        assert_eq!(marks.references[0].outgoing(), "(note) -> notes(id)");
        assert!(tables
            .iter()
            .all(|table| table.references.iter().all(|key| key.to_table != "threads")));
    }
}
