use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures_util::future::BoxFuture;
use futures_util::FutureExt;

use crate::storage::blocking::panic_message;
use crate::storage::{DbError, DbResult};

use super::commit::{is_commit, watched_commit};
use super::connection::TrackedConnection;

pub(super) struct TxAttempt {
    pub(super) result: DbResult<()>,
    pub(super) reusable: bool,
}

// WHY: dyn so the engines compile once; docs/measurements/check-compile-memory-2026-12.md
pub(super) trait TxBody: Send {
    fn run<'a>(&'a mut self, conn: &'a TrackedConnection) -> BoxFuture<'a, DbResult<()>>;

    fn discard(&mut self);
}

pub(super) struct TxValue<F, T> {
    f: F,
    pub(super) value: Option<T>,
}

impl<F, T> TxValue<F, T>
where
    F: for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    pub(super) fn new(f: F) -> Self {
        Self { f, value: None }
    }
}

impl<F, T> TxBody for TxValue<F, T>
where
    F: for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    fn run<'a>(&'a mut self, conn: &'a TrackedConnection) -> BoxFuture<'a, DbResult<()>> {
        let running = (self.f)(conn);
        let value = &mut self.value;
        Box::pin(async move {
            *value = Some(running.await?);
            Ok(())
        })
    }

    fn discard(&mut self) {
        self.value = None;
    }
}

pub(super) struct TxOnce<F, T> {
    f: Option<F>,
    pub(super) value: Option<T>,
}

impl<F, T> TxOnce<F, T>
where
    F: for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    pub(super) fn new(f: F) -> Self {
        Self {
            f: Some(f),
            value: None,
        }
    }
}

impl<F, T> TxBody for TxOnce<F, T>
where
    F: for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    fn run<'a>(&'a mut self, conn: &'a TrackedConnection) -> BoxFuture<'a, DbResult<()>> {
        let Some(f) = self.f.take() else {
            return Box::pin(std::future::ready(Err(DbError::internal(
                "a single-attempt transaction body ran twice",
            ))));
        };
        let running = f(conn);
        let value = &mut self.value;
        Box::pin(async move {
            *value = Some(running.await?);
            Ok(())
        })
    }

    fn discard(&mut self) {
        self.value = None;
    }
}

pub(super) fn produced<T>(value: Option<T>) -> DbResult<T> {
    value.ok_or_else(|| DbError::internal("transaction succeeded without producing a value"))
}

async fn end_tx(conn: &TrackedConnection, sql: &'static str) -> DbResult<()> {
    let ending = async {
        if is_commit(sql) {
            watched_commit(conn.conn.execute(sql, ()), &conn.slot).await
        } else {
            conn.conn.execute(sql, ()).await
        }
    };
    match AssertUnwindSafe(ending).catch_unwind().await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(error.into()),
        Err(payload) => {
            let message = panic_message(&*payload);
            log::error!(
                "{sql} panicked inside the database engine ({message}); retiring this connection"
            );
            Err(DbError::internal(format!(
                "{sql} panicked inside the database engine: {message}"
            )))
        }
    }
}

pub(super) async fn within_schema_budget<T>(
    deadline: Option<tokio::time::Instant>,
    work: impl Future<Output = DbResult<T>>,
) -> DbResult<T> {
    match deadline {
        Some(deadline) if tokio::time::Instant::now() >= deadline => {
            Err(DbError::SchemaChangeBudgetExceeded)
        }
        Some(deadline) => tokio::time::timeout_at(deadline, work)
            .await
            .map_err(|_| DbError::SchemaChangeBudgetExceeded)?,
        None => work.await,
    }
}

pub(super) async fn run_tx(
    conn: &TrackedConnection,
    begin_sql: &str,
    body: &mut dyn TxBody,
    deadline: Option<tokio::time::Instant>,
) -> TxAttempt {
    conn.take_commit_callbacks();
    if let Err(error) = within_schema_budget(deadline, async {
        conn.conn.execute(begin_sql, ()).await?;
        Ok(())
    })
    .await
    {
        return TxAttempt {
            result: Err(error),
            reusable: false,
        };
    }

    let result = within_schema_budget(deadline, async {
        body.run(conn).await?;
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Err(DbError::SchemaChangeBudgetExceeded);
        }
        Ok(())
    })
    .await;
    match result {
        Ok(()) => match end_tx(conn, "COMMIT").await {
            Ok(()) => {
                conn.take_commit_callbacks().fire(&conn.route);
                TxAttempt {
                    result: Ok(()),
                    reusable: true,
                }
            }
            Err(error) => {
                conn.take_commit_callbacks();
                let reusable = end_tx(conn, "ROLLBACK").await.is_ok();
                body.discard();
                TxAttempt {
                    result: Err(error),
                    reusable,
                }
            }
        },
        Err(error) => {
            conn.take_commit_callbacks();
            let reusable = end_tx(conn, "ROLLBACK").await.is_ok();
            body.discard();
            TxAttempt {
                result: Err(error),
                reusable,
            }
        }
    }
}

pub(super) async fn run_read_tx(
    conn: &TrackedConnection,
    begin_sql: &str,
    body: &mut dyn TxBody,
) -> TxAttempt {
    if let Err(error) = conn.conn.execute(begin_sql, ()).await {
        return TxAttempt {
            result: Err(error.into()),
            reusable: false,
        };
    }

    match body.run(conn).await {
        Ok(()) => {
            let outcome = end_tx(conn, "ROLLBACK").await;
            if let Err(error) = &outcome {
                log::warn!(
                    "read transaction completed but its ROLLBACK failed ({error}); returning the value and retiring this connection"
                );
            }
            TxAttempt {
                result: Ok(()),
                reusable: outcome.is_ok(),
            }
        }
        Err(error) => {
            let reusable = end_tx(conn, "ROLLBACK").await.is_ok();
            TxAttempt {
                result: Err(error),
                reusable,
            }
        }
    }
}
