//! Thread-local SQL over the shared database. No production resource reaches
//! this boundary until the file-backed thread stores have been migrated.

use cairn_db::storage::{DbError, DbResult, TrackedConnection};
use cairn_db::turso::params;

mod catalog;
#[cfg(test)]
mod corpus;
mod insert_expand;
mod resolve;
#[cfg(all(test, feature = "test-utils"))]
mod tests;
mod verify;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObjectKind {
    Table,
    Index,
    Trigger,
    View,
}

impl ObjectKind {
    fn from_schema(value: &str) -> DbResult<Self> {
        match value {
            "table" => Ok(Self::Table),
            "index" => Ok(Self::Index),
            "trigger" => Ok(Self::Trigger),
            "view" => Ok(Self::View),
            _ => Err(DbError::internal("invalid thread object kind in registry")),
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Index => "index",
            Self::Trigger => "trigger",
            Self::View => "view",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Object {
    n: i64,
    name: String,
    kind: ObjectKind,
    of_table: Option<i64>,
}

impl Object {
    fn physical_name(&self) -> String {
        format!("thread_obj_{}", self.n)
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
    // DROP TABLE removes its indexes and triggers; DROP VIEW removes its
    // INSTEAD OF triggers. A view which merely reads the target is not attached.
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
enum Starter {
    Intent,
    Journal,
    Headlines,
    GrantWrites,
}

impl Starter {
    const ALL: [Self; 4] = [
        Self::Intent,
        Self::Journal,
        Self::Headlines,
        Self::GrantWrites,
    ];

    fn from_logical(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|starter| starter.logical().eq_ignore_ascii_case(name))
    }

    fn from_physical(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|starter| starter.physical().eq_ignore_ascii_case(name))
    }

    const fn logical(self) -> &'static str {
        match self {
            Self::Intent => "intent",
            Self::Journal => "journal",
            Self::Headlines => "headlines",
            Self::GrantWrites => "_cairn_grant_writes",
        }
    }

    const fn physical(self) -> &'static str {
        match self {
            Self::Intent => "thread_intent",
            Self::Journal => "thread_journal",
            Self::Headlines => "thread_headlines",
            Self::GrantWrites => "thread_grant_writes",
        }
    }

    const fn columns(self) -> &'static [&'static str] {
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

/// Share the set of admitted capabilities, not decisions about which AST
/// nodes use them. Neither walker may route a caller-defined function into
/// the common database connection.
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

fn rowid_name(name: &str) -> bool {
    ["rowid", "_rowid_", "oid"]
        .iter()
        .any(|alias| alias.eq_ignore_ascii_case(name))
}

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use cairn_db::storage::LocalDb;
use cairn_db::turso::Value;
use turso_ast::{Cmd, Stmt};
use turso_parser::parser::Parser;

const SCHEMA_BUDGET: Duration = Duration::from_secs(2);
const DDL_WINDOW: Duration = Duration::from_secs(60);
const DDL_LIMIT: usize = 32;

/// Entry point for trusted hosts that have already selected a thread owner.
/// Keep one of these with the shared app database handle so DDL admission is
/// not reset when another resource for the same thread is opened.
pub struct ThreadSql<'a> {
    db: &'a LocalDb,
    ddl: Mutex<HashMap<String, VecDeque<(Instant, usize)>>>,
}

#[derive(Debug, Default)]
pub struct StatementResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub changed: u64,
}

pub struct ThreadReader<'scope, 'db> {
    namespace: &'scope ThreadSql<'db>,
    owner: &'scope str,
}

pub struct ThreadWriter<'scope, 'db> {
    namespace: &'scope ThreadSql<'db>,
    owner: &'scope str,
}

impl ThreadReader<'_, '_> {
    pub async fn execute(&self, sql: &str, params: Vec<Value>) -> Result<StatementResult, String> {
        self.namespace.read(self.owner, sql, params).await
    }
}

impl ThreadWriter<'_, '_> {
    pub async fn execute(
        &self,
        sql: &str,
        params: Vec<Vec<Value>>,
    ) -> Result<Vec<StatementResult>, String> {
        self.namespace.write(self.owner, sql, params).await
    }
}

impl<'a> ThreadSql<'a> {
    pub fn new(db: &'a LocalDb) -> Self {
        Self {
            db,
            ddl: Mutex::default(),
        }
    }

    /// Bind an authority already resolved by the caller to a thread owner.
    pub fn reader<'scope>(&'scope self, owner: &'scope str) -> ThreadReader<'scope, 'a> {
        ThreadReader {
            namespace: self,
            owner,
        }
    }

    pub fn writer<'scope>(&'scope self, owner: &'scope str) -> ThreadWriter<'scope, 'a> {
        ThreadWriter {
            namespace: self,
            owner,
        }
    }

    /// Reads run on the same snapshot as registry and catalog resolution.
    async fn read(
        &self,
        thread_id: &str,
        sql: &str,
        params: Vec<Value>,
    ) -> Result<StatementResult, String> {
        let mut batch = parse_batch(sql, vec![params]).map_err(public_error)?;
        let (stmt, params) = batch.pop().expect("a single parsed statement");
        if !matches!(stmt, Stmt::Select(_) | Stmt::Pragma { .. }) {
            return Err("this thread SQL entry point is read-only".into());
        }
        let tenant = thread_id.to_owned();
        self.db
            .read(move |conn| {
                Box::pin(async move { execute_one(conn, &tenant, stmt, &params, Mode::Read).await })
            })
            .await
            .map_err(public_error)
    }

    /// Each parameter vector belongs to one parsed statement. Any refusal or
    /// engine error rolls back the whole batch, including registry allocation.
    async fn write(
        &self,
        thread_id: &str,
        sql: &str,
        params: Vec<Vec<Value>>,
    ) -> Result<Vec<StatementResult>, String> {
        let batch = parse_batch(sql, params).map_err(public_error)?;
        let ddl = NonZeroUsize::new(batch.iter().filter(|(stmt, _)| is_ddl(stmt)).count());
        if let Some(ddl) = ddl {
            self.admit_ddl(thread_id, ddl.get()).map_err(public_error)?;
        }
        let tenant = thread_id.to_owned();
        let result = match ddl {
            Some(count) => {
                self.db
                    .schema_change(
                        count,
                        move |conn| execute_batch(conn, tenant.clone(), batch.clone()),
                        SCHEMA_BUDGET,
                    )
                    .await
            }
            None => {
                self.db
                    .write(move |conn| execute_batch(conn, tenant.clone(), batch.clone()))
                    .await
            }
        };
        result.map_err(public_error)
    }

    fn admit_ddl(&self, thread_id: &str, count: usize) -> DbResult<()> {
        let mut windows = self
            .ddl
            .lock()
            .map_err(|_| DbError::internal("thread DDL admission is unavailable"))?;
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
        let entries = windows.entry(thread_id.to_owned()).or_default();
        let used: usize = entries.iter().map(|(_, count)| count).sum();
        if count > DDL_LIMIT - used {
            return Err(DbError::internal(
                "thread schema changes are limited to 32 statements per minute",
            ));
        }
        entries.push_back((now, count));
        Ok(())
    }
}

type Batch = Vec<(Stmt, Vec<Value>)>;

fn parse_batch(sql: &str, params: Vec<Vec<Value>>) -> DbResult<Batch> {
    // Retired-ruling guidance is a refusal only, not an admission check.
    crate::resource_support::sql_policy::refuse_retired_rulings(sql).map_err(DbError::internal)?;
    let mut statements = Vec::new();
    let mut end = 0;
    let mut parser = Parser::new(sql.as_bytes());
    while let Some(command) = parser
        .next_cmd()
        .map_err(|error| DbError::internal(error.to_string()))?
    {
        match command {
            Cmd::Stmt(stmt) => {
                let start = end;
                end = parser.offset();
                let source = sql
                    .get(start..end)
                    .ok_or_else(|| DbError::internal("invalid SQL statement boundary"))?;
                let count = crate::resource_support::sql_policy::parameter_count(source);
                statements.push((stmt, count));
            }
            Cmd::Explain(_) | Cmd::ExplainQueryPlan { .. } => {
                return Err(DbError::internal("EXPLAIN is not available for thread SQL"));
            }
        }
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
        .map(|(index, ((stmt, count), params))| {
            if count != params.len() {
                return Err(DbError::internal(format!(
                    "statement {} has {count} bind slots, {} values supplied",
                    index + 1,
                    params.len()
                )));
            }
            Ok((stmt, params))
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

fn execute_batch<'a>(
    conn: &'a TrackedConnection,
    tenant: String,
    batch: Batch,
) -> futures_util::future::BoxFuture<'a, DbResult<Vec<StatementResult>>> {
    Box::pin(async move {
        let mut results = Vec::with_capacity(batch.len());
        for (stmt, params) in batch {
            results.push(execute_one(conn, &tenant, stmt, &params, Mode::Write).await?);
        }
        Ok(results)
    })
}

fn public_error(error: DbError) -> String {
    cairn_core_base::threads::store::sanitize_error(error)
}

async fn execute_one(
    conn: &TrackedConnection,
    tenant: &str,
    mut stmt: Stmt,
    params: &[Value],
    mode: Mode,
) -> DbResult<StatementResult> {
    let objects = load_objects(conn, tenant).await?;
    let starter = match &stmt {
        Stmt::Insert { tbl_name, .. } | Stmt::Delete { tbl_name, .. } => {
            Starter::from_logical(tbl_name.name.as_str())
        }
        Stmt::Update(update) => Starter::from_logical(update.tbl_name.name.as_str()),
        _ => None,
    };
    execute_in_snapshot(conn, tenant, &objects, &mut stmt, params, mode)
        .await
        .map_err(|error| map_error(error, &objects, starter))
}

async fn execute_in_snapshot(
    conn: &TrackedConnection,
    tenant: &str,
    objects: &[Object],
    stmt: &mut Stmt,
    params: &[Value],
    mode: Mode,
) -> DbResult<StatementResult> {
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

    if let Stmt::Pragma { name, body } = stmt {
        let argument = pragma_argument(name, body.as_ref())?;
        let pragma = pragma_by_name(name.name.as_str(), argument.as_deref())?;
        *stmt = Stmt::Select(catalog::pragma(conn, objects, pragma).await?);
        return run_verified(conn, stmt.clone(), params, Mode::Read, tenant, objects).await;
    }

    use resolve::CatalogKind;
    let mut sources = resolve::CatalogSources::default();
    let (stmt, expanded, run_mode) = loop {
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
                break (candidate, expanded, run_mode);
            }
        }
    };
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
            result.rows.push(
                (0..row.column_count())
                    .map(|column| row.get_value(column))
                    .collect::<Result<Vec<_>, _>>()?,
            );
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

fn map_error(error: DbError, objects: &[Object], starter: Option<Starter>) -> DbError {
    if error.is_transient() || !matches!(error, DbError::Turso(_)) {
        return error;
    }
    static PHYSICAL: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)\b(?:thread_obj_[0-9]+|thread_intent|thread_journal|thread_headlines|thread_grant_writes)\b").unwrap()
    });
    let message = error.to_string();
    let logical = PHYSICAL.replace_all(&message, |token: &regex::Captures<'_>| {
        let physical = &token[0];
        if let Some(starter) = Starter::from_physical(physical) {
            return starter.logical().to_owned();
        }
        objects
            .iter()
            .find(|object| object.physical_name().eq_ignore_ascii_case(physical))
            .map_or_else(|| "thread object".into(), |object| object.name.clone())
    });
    if let Some(fix) = super::db_store::check_failure_fix(&logical, starter.map(Starter::logical)) {
        return DbError::internal(fix);
    }
    if let Some(starter) = starter {
        let name = starter.logical();
        let composite = format!("UNIQUE constraint failed: {name}.thread_id, {name}.id");
        if logical.contains(&composite) {
            let legacy = format!("UNIQUE constraint failed: {name}.id");
            return DbError::internal(logical.replacen(&composite, &legacy, 1));
        }
    }
    DbError::internal(logical.into_owned())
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
