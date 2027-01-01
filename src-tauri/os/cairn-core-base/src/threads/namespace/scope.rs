use std::sync::Arc;

use cairn_db::turso::params::{IntoParams, Params};

use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlScope {
    App,
    Thread(String),
}

pub trait SqlSource: Send + Sync {
    fn local(&self) -> &LocalDb;
    fn scope(&self) -> SqlScope;
}

impl SqlSource for LocalDb {
    fn local(&self) -> &LocalDb {
        self
    }

    fn scope(&self) -> SqlScope {
        SqlScope::App
    }
}

impl SqlSource for Arc<LocalDb> {
    fn local(&self) -> &LocalDb {
        self
    }

    fn scope(&self) -> SqlScope {
        SqlScope::App
    }
}

pub async fn query_all<T: Send + 'static>(
    source: &dyn SqlSource,
    sql: impl Into<String>,
    params: impl IntoParams + Send + 'static,
    map: impl Fn(&cairn_db::turso::Row) -> DbResult<T> + Send + Sync + 'static,
) -> DbResult<Vec<T>> {
    let scope = source.scope();
    if scope == SqlScope::App {
        return source.local().query_all(sql, params, map).await;
    }
    let sql = sql.into();
    let params = params.into_params()?;
    source
        .local()
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = scope.query(conn, &sql, params).await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push(map(&row)?);
                }
                Ok(found)
            })
        })
        .await
}

impl SqlScope {
    #[track_caller]
    pub fn query<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        sql: impl AsRef<str>,
        params: impl IntoParams,
    ) -> BoxFuture<'a, DbResult<TrackedRows>> {
        let sql = sql.as_ref().to_owned();
        let params = params.into_params();
        match self {
            Self::App => match params {
                Ok(params) => {
                    let rows = conn.query(sql, params);
                    Box::pin(async move { Ok(rows.await?) })
                }
                Err(error) => Box::pin(async move { Err(error.into()) }),
            },
            Self::Thread(thread_id) => {
                Box::pin(async move { read(conn, thread_id, &sql, params?).await })
            }
        }
    }

    #[track_caller]
    pub fn foreign_key_list<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        table: &str,
    ) -> BoxFuture<'a, DbResult<TrackedRows>> {
        match self {
            Self::App => self.query(
                conn,
                format!("PRAGMA foreign_key_list({})", sql_identifier(table)),
                (),
            ),
            Self::Thread(thread_id) => {
                let table = table.to_owned();
                Box::pin(async move {
                    let objects = load_objects(conn, thread_id).await?;
                    let select = catalog::foreign_key_list(conn, &objects, &table).await?;
                    let sql = render_sql(&Cmd::Stmt(Stmt::Select(select)))?;
                    Ok(conn.query(sql, ()).await?)
                })
            }
        }
    }
}

async fn read(
    conn: &TrackedConnection,
    thread_id: &str,
    sql: &str,
    params: Params,
) -> DbResult<TrackedRows> {
    conn.exempt_from_plan_audit();
    crate::resource_support::sql_policy::refuse_retired_rulings(sql).map_err(DbError::internal)?;
    let mut parser = Parser::new(sql.as_bytes());
    let command = parser
        .next_cmd()
        .map_err(|error| DbError::internal(error.to_string()))?
        .ok_or_else(|| DbError::internal("SQL is empty"))?;
    if parser
        .next_cmd()
        .map_err(|error| DbError::internal(error.to_string()))?
        .is_some()
    {
        return Err(DbError::internal(
            "SQL query must contain exactly one statement",
        ));
    }
    let objects = load_objects(conn, thread_id).await?;
    let read = async {
        let Cmd::Stmt(stmt) = &command else {
            let params = positional(params)?;
            return explain(conn, thread_id, &objects, &command, params, Mode::Read).await;
        };
        let (stmt, _, _) = resolve_statement(conn, thread_id, &objects, stmt, Mode::Read).await?;
        let sql = render_sql(&Cmd::Stmt(stmt))?;
        let verified = verify::verify(&sql, Mode::Read, thread_id, &objects)?;
        Ok(conn.query(verified.as_str(), params).await?)
    };
    read.await
        .map_err(|error| logical_error(error, &objects, None))
}

fn positional(params: Params) -> DbResult<Vec<Value>> {
    match params {
        Params::None => Ok(Vec::new()),
        Params::Positional(values) => Ok(values),
        Params::Named(_) => Err(DbError::internal("EXPLAIN takes positional parameters")),
    }
}
