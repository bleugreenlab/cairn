use cairn_db::storage::{DbError, DbResult, TrackedConnection};
use cairn_db::turso::params;

mod catalog;
#[cfg(test)]
mod corpus;
mod insert_expand;
#[cfg(all(test, feature = "test-utils"))]
mod replay;
mod resolve;
pub(super) mod restore;
mod scope;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing;
mod verify;

pub use scope::{query_all, SqlScope, SqlSource};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum ObjectKind {
    Table,
    Index,
    Trigger,
    View,
}

impl ObjectKind {
    pub(super) fn from_schema(value: &str) -> DbResult<Self> {
        match value {
            "table" => Ok(Self::Table),
            "index" => Ok(Self::Index),
            "trigger" => Ok(Self::Trigger),
            "view" => Ok(Self::View),
            _ => Err(DbError::internal("invalid thread object kind in registry")),
        }
    }

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Index => "index",
            Self::Trigger => "trigger",
            Self::View => "view",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Object {
    pub(super) n: i64,
    pub(super) name: String,
    pub(super) kind: ObjectKind,
    pub(super) of_table: Option<i64>,
}

impl Object {
    pub(super) fn physical_name(&self) -> String {
        cairn_db::storage::retention::thread_object_name(self.n)
    }
}

async fn load_objects(conn: &TrackedConnection, thread_id: &str) -> DbResult<Vec<Object>> {
    let mut rows = conn
        .query(
            "SELECT n, name, kind, of_table FROM thread_objects WHERE thread_id = ?1 ORDER BY n",
            params![thread_id],
        )
        .await?;
    let mut objects = Vec::new();
    while let Some(row) = rows.next().await? {
        let n = row.get(0)?;
        if n <= 0 {
            return Err(DbError::internal(
                "invalid thread object number in registry",
            ));
        }
        objects.push(Object {
            n,
            name: row.get(1)?,
            kind: ObjectKind::from_schema(&row.get::<String>(2)?)?,
            of_table: row.get(3)?,
        });
    }
    Ok(objects)
}

async fn allocate_object(
    conn: &TrackedConnection,
    thread_id: &str,
    name: &str,
    kind: ObjectKind,
    of_table: Option<i64>,
) -> DbResult<Object> {
    let mut rows = conn
        .query(
            "INSERT INTO thread_objects(thread_id, name, kind, of_table)
             VALUES (?1, ?2, ?3, ?4) RETURNING n",
            params![thread_id, name, kind.as_str(), of_table],
        )
        .await?;
    let n = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal("thread object allocation did not return a number"))?
        .get(0)?;
    if rows.next().await?.is_some() || n <= 0 {
        return Err(DbError::internal("invalid thread object allocation result"));
    }
    Ok(Object {
        n,
        name: name.to_owned(),
        kind,
        of_table,
    })
}

async fn retire_object(conn: &TrackedConnection, thread_id: &str, object: &Object) -> DbResult<()> {
    conn.execute(
        "DELETE FROM thread_objects WHERE thread_id = ?1 AND (n = ?2 OR of_table = ?2)",
        params![thread_id, object.n],
    )
    .await?;
    Ok(())
}

async fn rename_object(
    conn: &TrackedConnection,
    thread_id: &str,
    object: &Object,
    new_name: &str,
) -> DbResult<()> {
    conn.execute(
        "UPDATE thread_objects SET name = ?3 WHERE thread_id = ?1 AND n = ?2",
        params![thread_id, object.n, new_name],
    )
    .await?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[doc(hidden)]
pub enum Starter {
    Intent,
    Journal,
    Headlines,
    GrantWrites,
}

impl Starter {
    #[doc(hidden)]
    pub const ALL: [Self; 4] = [
        Self::Intent,
        Self::Journal,
        Self::Headlines,
        Self::GrantWrites,
    ];

    pub(super) fn from_logical(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|starter| starter.logical().eq_ignore_ascii_case(name))
    }

    fn from_physical(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|starter| starter.physical().eq_ignore_ascii_case(name))
    }

    pub(super) const fn logical(self) -> &'static str {
        match self {
            Self::Intent => "intent",
            Self::Journal => "journal",
            Self::Headlines => "headlines",
            Self::GrantWrites => "_cairn_grant_writes",
        }
    }

    #[doc(hidden)]
    pub const fn physical(self) -> &'static str {
        match self {
            Self::Intent => "thread_intent",
            Self::Journal => "thread_journal",
            Self::Headlines => "thread_headlines",
            Self::GrantWrites => "thread_grant_writes",
        }
    }

    #[doc(hidden)]
    pub const fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Intent => &["id", "current_intent", "working", "updated_at"],
            Self::Journal => &[
                "id",
                "ts",
                "kind",
                "note",
                "refs",
                "resolution",
                "resolved_at",
            ],
            Self::Headlines => &["id", "ts", "line", "ref", "until"],
            Self::GrantWrites => &[
                "id",
                "ts",
                "grant_id",
                "issue",
                "node",
                "run_id",
                "table_name",
                "action",
                "row_key",
                "changed",
            ],
        }
    }

    const fn writable(self) -> bool {
        !matches!(self, Self::GrantWrites)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    Read,
    Write,
    Schema,
    GeneratedInsert { source_slots: usize },
}

fn sql_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sql_text(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn pure_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "abs"
            | "char"
            | "coalesce"
            | "concat"
            | "concat_ws"
            | "format"
            | "glob"
            | "if"
            | "ifnull"
            | "iif"
            | "instr"
            | "like"
            | "upper"
            | "lower"
            | "random"
            | "randomblob"
            | "trim"
            | "ltrim"
            | "rtrim"
            | "round"
            | "length"
            | "octet_length"
            | "min"
            | "max"
            | "nullif"
            | "sign"
            | "substr"
            | "substring"
            | "soundex"
            | "subtype"
            | "typeof"
            | "unicode"
            | "unistr"
            | "unistr_quote"
            | "quote"
            | "hex"
            | "unhex"
            | "get_byte"
            | "set_byte"
            | "zeroblob"
            | "replace"
            | "printf"
            | "likely"
            | "likelihood"
            | "unlikely"
            | "string_reverse"
            | "gcd"
            | "lcm"
            | "repeat"
            | "lpad"
            | "rpad"
            | "date"
            | "time"
            | "datetime"
            | "julianday"
            | "unixepoch"
            | "strftime"
            | "timediff"
            | "sqlite_version"
            | "sqlite_source_id"
            | "turso_version"
            | "json"
            | "jsonb"
            | "json_array"
            | "jsonb_array"
            | "json_array_length"
            | "json_extract"
            | "jsonb_extract"
            | "json_object"
            | "jsonb_object"
            | "json_type"
            | "json_error_position"
            | "json_valid"
            | "json_patch"
            | "jsonb_patch"
            | "json_remove"
            | "jsonb_remove"
            | "json_replace"
            | "jsonb_replace"
            | "json_insert"
            | "jsonb_insert"
            | "json_pretty"
            | "json_set"
            | "jsonb_set"
            | "json_quote"
            | "avg"
            | "count"
            | "group_concat"
            | "string_agg"
            | "sum"
            | "total"
            | "json_group_array"
            | "jsonb_group_array"
            | "json_group_object"
            | "jsonb_group_object"
            | "row_number"
            | "rank"
            | "dense_rank"
            | "percent_rank"
            | "cume_dist"
            | "ntile"
            | "lag"
            | "lead"
            | "first_value"
            | "last_value"
            | "nth_value"
            | "acos"
            | "acosh"
            | "asin"
            | "asinh"
            | "atan"
            | "atan2"
            | "atanh"
            | "ceil"
            | "ceiling"
            | "cos"
            | "cosh"
            | "degrees"
            | "exp"
            | "floor"
            | "ln"
            | "log"
            | "log10"
            | "log2"
            | "mod"
            | "pi"
            | "pow"
            | "power"
            | "radians"
            | "sin"
            | "sinh"
            | "sqrt"
            | "tan"
            | "tanh"
            | "trunc"
    )
}

// WHY: a write runs against the physical starter table, not a projection of its logical columns,
// so both the resolver and the verifier refuse these by name.
#[doc(hidden)]
pub fn hidden_column(name: &str) -> bool {
    ["thread_id", "text_written_at"]
        .iter()
        .any(|hidden| hidden.eq_ignore_ascii_case(name))
}

fn rowid_name(name: &str) -> bool {
    ["rowid", "_rowid_", "oid"]
        .iter()
        .any(|alias| alias.eq_ignore_ascii_case(name))
}

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use cairn_db::storage::{LocalDb, TrackedRows};
use cairn_db::turso::Value;
use futures_util::future::BoxFuture;
use turso_ast::{Cmd, Stmt};
use turso_parser::parser::Parser;

const SCHEMA_BUDGET: Duration = Duration::from_secs(2);
const DDL_WINDOW: Duration = Duration::from_secs(60);
const DDL_LIMIT: usize = 32;

type DdlWindows = HashMap<(PathBuf, String), VecDeque<(Instant, usize)>>;

static DDL_ADMISSION: LazyLock<Mutex<DdlWindows>> = LazyLock::new(Mutex::default);

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct StatementResult {
    #[doc(hidden)]
    pub columns: Vec<String>,
    #[doc(hidden)]
    pub rows: Vec<Vec<Value>>,
    pub(super) changed: u64,
}

pub(super) async fn transact<T: Send>(
    db: &LocalDb,
    thread_id: &str,
    schema_statements: usize,
    operation: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
) -> DbResult<T> {
    match NonZeroUsize::new(schema_statements) {
        Some(count) => {
            admit_ddl(db, thread_id, count.get())?;
            db.schema_change(count, operation, SCHEMA_BUDGET).await
        }
        None => db.write(operation).await,
    }
}

fn admit_ddl(db: &LocalDb, thread_id: &str, count: usize) -> DbResult<()> {
    let mut windows = DDL_ADMISSION
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = Instant::now();
    windows.retain(|_, entries| {
        while entries
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= DDL_WINDOW)
        {
            entries.pop_front();
        }
        !entries.is_empty()
    });
    let entries = windows
        .entry((db.path().to_path_buf(), thread_id.to_owned()))
        .or_default();
    let used: usize = entries.iter().map(|(_, count)| count).sum();
    if count > DDL_LIMIT - used {
        return Err(DbError::internal(format!(
            "thread schema changes are limited to {DDL_LIMIT} statements per minute"
        )));
    }
    entries.push_back((now, count));
    Ok(())
}

#[derive(Clone, Debug)]
pub(super) struct Statement {
    command: Cmd,
    params: Vec<Value>,
}

impl Statement {
    pub(super) fn parse(sql: &str, params: Vec<Value>) -> DbResult<Self> {
        let mut batch = parse_batch(sql, vec![params])?;
        batch.pop().ok_or_else(|| DbError::internal("SQL is empty"))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn parse_script(sql: &str) -> DbResult<Vec<Self>> {
        let mut parser = Parser::new(sql.as_bytes());
        let mut count = 0;
        while parser
            .next_cmd()
            .map_err(|error| DbError::internal(error.to_string()))?
            .is_some()
        {
            count += 1;
        }
        parse_batch(sql, vec![Vec::new(); count])
    }

    pub(super) fn is_schema_change(&self) -> bool {
        matches!(&self.command, Cmd::Stmt(stmt) if is_ddl(stmt))
    }

    pub(super) async fn execute(
        &self,
        conn: &TrackedConnection,
        thread_id: &str,
    ) -> DbResult<StatementResult> {
        execute_one(conn, thread_id, &self.command, &self.params, Mode::Write).await
    }
}

fn parse_batch(sql: &str, params: Vec<Vec<Value>>) -> DbResult<Vec<Statement>> {
    crate::resource_support::sql_policy::refuse_retired_rulings(sql).map_err(DbError::internal)?;
    let mut statements = Vec::new();
    let mut end = 0;
    let mut parser = Parser::new(sql.as_bytes());
    while let Some(command) = parser
        .next_cmd()
        .map_err(|error| DbError::internal(error.to_string()))?
    {
        let start = end;
        end = parser.offset();
        let source = sql
            .get(start..end)
            .ok_or_else(|| DbError::internal("invalid SQL statement boundary"))?;
        let count = crate::resource_support::sql_policy::parameter_count(source);
        statements.push((command, count));
    }
    if statements.is_empty() {
        return Err(DbError::internal("SQL is empty"));
    }
    if statements.len() != params.len() {
        return Err(DbError::internal(format!(
            "{} SQL statements, {} parameter sets supplied",
            statements.len(),
            params.len()
        )));
    }
    statements
        .into_iter()
        .zip(params)
        .enumerate()
        .map(|(index, ((command, count), params))| {
            if count != params.len() {
                return Err(DbError::internal(format!(
                    "statement {} has {count} bind slots, {} values supplied",
                    index + 1,
                    params.len()
                )));
            }
            Ok(Statement { command, params })
        })
        .collect()
}

fn is_ddl(stmt: &Stmt) -> bool {
    matches!(
        stmt,
        Stmt::CreateTable { .. }
            | Stmt::CreateIndex { .. }
            | Stmt::CreateTrigger { .. }
            | Stmt::CreateView { .. }
            | Stmt::AlterTable(_)
            | Stmt::DropTable { .. }
            | Stmt::DropIndex { .. }
            | Stmt::DropTrigger { .. }
            | Stmt::DropView { .. }
    )
}

async fn execute_one(
    conn: &TrackedConnection,
    tenant: &str,
    command: &Cmd,
    params: &[Value],
    mode: Mode,
) -> DbResult<StatementResult> {
    let objects = load_objects(conn, tenant).await?;
    execute_in_snapshot(conn, tenant, &objects, command, params, mode)
        .await
        .map_err(|error| logical_error(error, &objects, starter_target(command)))
}

fn starter_target(command: &Cmd) -> Option<Starter> {
    let Cmd::Stmt(stmt) = command else {
        return None;
    };
    match stmt {
        Stmt::Insert { tbl_name, .. } | Stmt::Delete { tbl_name, .. } => {
            Starter::from_logical(tbl_name.name.as_str())
        }
        Stmt::Update(update) => Starter::from_logical(update.tbl_name.name.as_str()),
        _ => None,
    }
}

async fn execute_in_snapshot(
    conn: &TrackedConnection,
    tenant: &str,
    objects: &[Object],
    command: &Cmd,
    params: &[Value],
    mode: Mode,
) -> DbResult<StatementResult> {
    let Cmd::Stmt(stmt) = command else {
        let mut rows = explain(conn, tenant, objects, command, params.to_vec(), mode).await?;
        let mut result = StatementResult {
            columns: rows.column_names(),
            ..StatementResult::default()
        };
        while let Some(row) = rows.next().await? {
            result.rows.push(row_values(&row)?);
        }
        return Ok(result);
    };
    if is_ddl(stmt) {
        if mode != Mode::Write || !params.is_empty() {
            return Err(DbError::internal(
                "thread schema changes do not take bind parameters",
            ));
        }
        let changed = resolve::ddl::execute(conn, stmt.clone(), tenant, objects).await?;
        return Ok(StatementResult {
            changed,
            ..StatementResult::default()
        });
    }
    let (stmt, expanded, run_mode) = resolve_statement(conn, tenant, objects, stmt, mode).await?;
    if expanded {
        let expanded = insert_expand::execute(conn, stmt, tenant, objects, params).await?;
        return Ok(StatementResult {
            columns: expanded.columns,
            rows: expanded.rows,
            changed: expanded.changed,
        });
    }
    run_verified(conn, stmt, params, run_mode, tenant, objects).await
}

async fn resolve_statement(
    conn: &TrackedConnection,
    tenant: &str,
    objects: &[Object],
    stmt: &Stmt,
    mode: Mode,
) -> DbResult<(Stmt, bool, Mode)> {
    if let Stmt::Pragma { name, body } = stmt {
        let argument = pragma_argument(name, body.as_ref())?;
        let pragma = pragma_by_name(name.name.as_str(), argument.as_deref())?;
        let select = catalog::pragma(conn, objects, pragma).await?;
        return Ok((Stmt::Select(select), false, Mode::Read));
    }

    use resolve::CatalogKind;
    let mut sources = resolve::CatalogSources::default();
    loop {
        let mut candidate = stmt.clone();
        let missing = std::cell::Cell::new(None);
        let attempt = resolve_regular(
            &mut candidate,
            mode,
            &resolve::Resolver {
                tenant,
                objects,
                catalog: Some(&sources),
                missing_catalog: Some(&missing),
                reverse: false,
                persistent: false,
            },
        );
        match missing.get() {
            Some(CatalogKind::Schema) => {
                sources.schema = Some(
                    catalog::schema(conn, objects, &|object, cmd| {
                        resolve::ddl::logical_schema(object, cmd, objects, tenant)
                    })
                    .await?,
                );
            }
            Some(CatalogKind::Sequence) => {
                sources.sequence = Some(catalog::sequence(conn, objects).await?);
            }
            None => {
                let (expanded, run_mode) = attempt?;
                return Ok((candidate, expanded, run_mode));
            }
        }
    }
}

// WHY: the engine's plan names physical objects, so the rows are renamed and served again as
// literals, which leaves every caller one kind of row stream.
async fn explain(
    conn: &TrackedConnection,
    tenant: &str,
    objects: &[Object],
    command: &Cmd,
    params: Vec<Value>,
    mode: Mode,
) -> DbResult<TrackedRows> {
    let (Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. } | Cmd::Stmt(stmt)) = command;
    if is_ddl(stmt) {
        return Err(DbError::internal(
            "EXPLAIN is not available for a thread schema change",
        ));
    }
    let (stmt, expanded, run_mode) = resolve_statement(conn, tenant, objects, stmt, mode).await?;
    if expanded {
        return Err(DbError::internal(
            "EXPLAIN is not available for an INSERT into a starter record: Cairn runs it as several statements",
        ));
    }
    let sql = render_sql(&Cmd::Stmt(stmt.clone()))?;
    verify::verify(&sql, run_mode, tenant, objects)?;
    let command = match command {
        Cmd::ExplainQueryPlan { format, .. } => Cmd::ExplainQueryPlan {
            stmt,
            format: *format,
        },
        _ => Cmd::Explain(stmt),
    };
    let mut rows = conn.query(render_sql(&command)?, params).await?;
    let columns = rows.column_names();
    let mut plan = Vec::new();
    while let Some(row) = rows.next().await? {
        let mut values = row_values(&row)?;
        for value in &mut values {
            if let Value::Text(text) = value {
                *text = logical_names(text, objects);
            }
        }
        plan.push(values);
    }
    drop(rows);
    let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
    let select = catalog::project(&columns, plan)?;
    Ok(conn
        .query(render_sql(&Cmd::Stmt(Stmt::Select(select)))?, ())
        .await?)
}

fn row_values(row: &cairn_db::turso::Row) -> DbResult<Vec<Value>> {
    (0..row.column_count())
        .map(|index| Ok(row.get_value(index)?))
        .collect()
}

fn resolve_regular(
    stmt: &mut Stmt,
    mode: Mode,
    resolver: &resolve::Resolver<'_>,
) -> DbResult<(bool, Mode)> {
    match stmt {
        Stmt::Select(select) => resolver.read(select).map(|()| (false, Mode::Read)),
        _ if mode != Mode::Write => Err(DbError::internal(
            "this thread SQL entry point is read-only",
        )),
        Stmt::Attach { .. } | Stmt::Detach { .. } => Err(DbError::internal(
            "A thread's store is confined to its namespace; ATTACH and DETACH would reach another database",
        )),
        Stmt::Vacuum { .. } => Err(DbError::internal(
            "VACUUM is not permitted because VACUUM INTO can write an arbitrary path",
        )),
        _ => resolver.write(stmt).map(|expanded| (expanded, Mode::Write)),
    }
}

fn render_sql(command: &Cmd) -> DbResult<String> {
    turso_parser::render_with_implicit_spelling(command)
        .ok_or_else(|| DbError::internal("could not preserve thread SQL when rendering it"))
}

async fn run_verified(
    conn: &TrackedConnection,
    stmt: Stmt,
    params: &[Value],
    mode: Mode,
    tenant: &str,
    objects: &[Object],
) -> DbResult<StatementResult> {
    let sql = render_sql(&Cmd::Stmt(stmt))?;
    let verified = verify::verify(&sql, mode, tenant, objects)?;
    let mut statement = conn.prepare(verified.as_str()).await?;
    let columns = statement.column_names();
    let mut result = StatementResult {
        columns,
        ..StatementResult::default()
    };
    if mode == Mode::Write && result.columns.is_empty() {
        result.changed = statement.execute(params.to_vec()).await?;
    } else {
        let mut rows = statement.query(params.to_vec()).await?;
        while let Some(row) = rows.next().await? {
            result.rows.push(row_values(&row)?);
        }
        if mode == Mode::Write {
            result.changed = result.rows.len() as u64;
        }
    }
    Ok(result)
}

fn pragma_argument(
    name: &turso_ast::QualifiedName,
    body: Option<&turso_ast::PragmaBody>,
) -> DbResult<Option<String>> {
    use turso_ast::{Expr, Literal, PragmaBody};

    let refuse = || DbError::internal("only read-only schema PRAGMAs are supported for thread SQL");
    if name
        .namespace
        .as_ref()
        .is_some_and(|schema| !schema.as_str().eq_ignore_ascii_case("main"))
    {
        return Err(refuse());
    }
    match body {
        None => Ok(None),
        Some(PragmaBody::Call(expr)) => match expr.as_ref() {
            Expr::Id(name) | Expr::Name(name) => Ok(Some(name.as_str().into())),
            Expr::Literal(Literal::String(text)) => text
                .strip_prefix('\'')
                .and_then(|sql| sql.strip_suffix('\''))
                .map(|value| Some(value.replace("''", "'")))
                .ok_or_else(refuse),
            _ => Err(refuse()),
        },
        Some(PragmaBody::Equals(_)) => Err(refuse()),
    }
}

fn pragma_by_name<'a>(name: &str, argument: Option<&'a str>) -> DbResult<catalog::ReadPragma<'a>> {
    use catalog::ReadPragma;
    let pragma = match (name.to_ascii_lowercase().as_str(), argument) {
        ("table_list", arg) => ReadPragma::TableList(arg),
        ("table_info", Some(arg)) => ReadPragma::TableInfo(arg),
        ("index_list", Some(arg)) => ReadPragma::IndexList(arg),
        ("index_info", Some(arg)) => ReadPragma::IndexInfo(arg),
        _ => {
            return Err(DbError::internal(
                "only read-only schema PRAGMAs are supported for thread SQL",
            ))
        }
    };
    Ok(pragma)
}

fn logical_names(text: &str, objects: &[Object]) -> String {
    static PHYSICAL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)\b(sqlite_autoindex_)?(thread_obj_[0-9]+|thread_intent|thread_journal|thread_headlines|thread_grant_writes)(_[0-9]+)?\b",
        )
        .unwrap()
    });
    PHYSICAL
        .replace_all(text, |token: &regex::Captures<'_>| {
            let physical = &token[2];
            let logical = match Starter::from_physical(physical) {
                Some(starter) => starter.logical(),
                None => objects
                    .iter()
                    .find(|object| object.physical_name().eq_ignore_ascii_case(physical))
                    .map_or("thread object", |object| object.name.as_str()),
            };
            let around = |group| token.get(group).map_or("", |part| part.as_str());
            format!("{}{logical}{}", around(1), around(3))
        })
        .into_owned()
}

fn logical_error(error: DbError, objects: &[Object], starter: Option<Starter>) -> DbError {
    if error.is_transient() || !matches!(error, DbError::Turso(_)) {
        return error;
    }
    let logical = logical_names(&error.to_string(), objects);
    if let Some(starter) = starter {
        let name = starter.logical();
        let composite = format!("UNIQUE constraint failed: {name}.thread_id, {name}.id");
        if logical.contains(&composite) {
            let legacy = format!("UNIQUE constraint failed: {name}.id");
            return DbError::internal(logical.replacen(&composite, &legacy, 1));
        }
    }
    DbError::internal(logical)
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    #[test]
    fn bind_slots_restart_per_statement_and_ignore_quoted_text() {
        let sql = "SELECT ?3, ?, ':x'; SELECT :repeat, :repeat, ?;";
        let nulls = |n| vec![Value::Null; n];
        assert!(parse_batch(sql, vec![nulls(4), nulls(2)]).is_ok());
        let error = parse_batch(sql, vec![nulls(4), nulls(1)]).unwrap_err();
        assert!(error.to_string().contains("statement 2 has 2 bind slots"));
    }
}
