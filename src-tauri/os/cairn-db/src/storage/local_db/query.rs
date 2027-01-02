use std::panic::Location;
use std::time::Instant;

use tokio::time::timeout;
use turso::params::{IntoParams, Params};
use turso::Row;

use crate::storage::{DbError, DbResult, RowExt};

use super::commit::{may_commit, watched_commit};
use super::connection::query_with;
use super::holder::{DbCall, Holder, HolderKind};
use super::{Caller, LocalDb};

#[derive(Clone, Copy, PartialEq, Eq)]
enum RowsWanted {
    All,
    First,
}

impl LocalDb {
    #[track_caller]
    pub fn query_all<T, F>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: F,
    ) -> DbCall<'_, Vec<T>>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let caller = Location::caller();
        let sql = sql.into();
        let params = params.into_params();
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            let mut out = Vec::new();
            {
                let out = &mut out;
                let mut on_row = move |row: &Row| -> DbResult<()> {
                    out.push(map(row)?);
                    Ok(())
                };
                self.select(caller, &holder, &sql, params, RowsWanted::All, &mut on_row)
                    .await?;
            }
            Ok(out)
        })
    }

    #[track_caller]
    pub fn query_opt<T, F>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: F,
    ) -> DbCall<'_, Option<T>>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.select_first(
            Location::caller(),
            sql.into(),
            params.into_params(),
            map,
            Ok,
        )
    }

    fn select_first<T, U, F>(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
        map: F,
        finish: fn(Option<T>) -> DbResult<U>,
    ) -> DbCall<'_, U>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
        U: Send + 'static,
    {
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            let mut first = None;
            {
                let first = &mut first;
                let mut on_row = move |row: &Row| -> DbResult<()> {
                    *first = Some(map(row)?);
                    Ok(())
                };
                self.select(
                    caller,
                    &holder,
                    &sql,
                    params,
                    RowsWanted::First,
                    &mut on_row,
                )
                .await?;
            }
            finish(first)
        })
    }

    async fn select(
        &self,
        caller: Caller,
        holder: &Holder,
        sql: &str,
        params: turso::Result<Params>,
        wanted: RowsWanted,
        on_row: &mut (dyn FnMut(&Row) -> DbResult<()> + Send),
    ) -> DbResult<()> {
        let started = Instant::now();
        let outcome = timeout(self.parked_read_limit(holder), async {
            let conn = self
                .checkout(caller, HolderKind::PooledRead, holder)
                .await?;
            let result: DbResult<()> = async {
                if let Some(audit) = conn.plan_audit(caller, sql) {
                    audit.await;
                }
                #[cfg(any(test, feature = "test-utils"))]
                self.gate.count_read_statement();
                let watch = may_commit(sql);
                let mut rows = query_with(&conn, sql, params).await?;
                loop {
                    let next = if watch {
                        watched_commit(rows.next(), &conn.slot).await?
                    } else {
                        rows.next().await?
                    };
                    let Some(row) = next else {
                        break;
                    };
                    on_row(&row)?;
                    if wanted == RowsWanted::First {
                        break;
                    }
                }
                Ok(())
            }
            .await;
            if result.is_ok() {
                self.release(conn);
            }
            result
        })
        .await;
        self.bounded_read_result(caller, holder, started, outcome)
    }

    #[track_caller]
    pub fn query_opt_text(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbCall<'_, Option<String>> {
        self.query_opt_text_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn query_opt_text_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, Option<String>> {
        self.select_first(
            caller,
            sql,
            params,
            |row| row.opt_text(0),
            |value| Ok(value.flatten()),
        )
    }

    #[track_caller]
    pub fn query_opt_i64(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbCall<'_, Option<i64>> {
        self.query_opt_i64_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn query_opt_i64_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, Option<i64>> {
        self.select_first(
            caller,
            sql,
            params,
            |row| row.opt_i64(0),
            |value| Ok(value.flatten()),
        )
    }

    #[track_caller]
    pub fn query_text(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbCall<'_, Option<String>> {
        self.query_text_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn query_text_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, Option<String>> {
        self.select_first(caller, sql, params, |row| row.text(0), Ok)
    }

    #[track_caller]
    pub fn query_one<T, F>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: F,
    ) -> DbCall<'_, T>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.select_first(
            Location::caller(),
            sql.into(),
            params.into_params(),
            map,
            |row| row.ok_or_else(|| DbError::Row("query_one returned no rows".to_string())),
        )
    }
}
