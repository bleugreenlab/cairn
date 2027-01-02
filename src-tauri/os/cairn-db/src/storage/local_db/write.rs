use std::num::NonZeroUsize;
use std::panic::Location;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use tokio::time::sleep;
use turso::params::{IntoParams, Params};

use crate::storage::plan_audit::{self};
use crate::storage::{DbError, DbResult};

use super::commit::{may_commit, watched_commit};
use super::connection::{consume_on_tracked, execute_with, TrackedConnection};
use super::gate::{inside_pooled_write, INSIDE_POOLED_WRITE};
use super::holder::{DbCall, Holder, HolderKind};
use super::transaction::{produced, run_tx, within_schema_budget, TxBody, TxValue};
use super::{Caller, LocalDb};

pub(super) const MAX_SCHEMA_CHANGE_BUDGET: Duration = Duration::from_secs(2);

const CONTENTION_ATTEMPT_THRESHOLD: usize = 1;
const CONTENTION_BACKOFF_THRESHOLD: Duration = Duration::from_millis(10);

#[derive(serde::Serialize)]
struct TransactionContentionEvent<'a> {
    event: &'static str,
    duration_us: u128,
    attempts: usize,
    backoff_us: u128,
    mode: &'a str,
}

fn transaction_contention_event(
    attempts: usize,
    backoff_slept: Duration,
    elapsed: Duration,
    begin_sql: &str,
) -> Option<TransactionContentionEvent<'_>> {
    if attempts <= CONTENTION_ATTEMPT_THRESHOLD && backoff_slept < CONTENTION_BACKOFF_THRESHOLD {
        return None;
    }

    Some(TransactionContentionEvent {
        event: "db_transaction_contention",
        duration_us: elapsed.as_micros(),
        attempts,
        backoff_us: backoff_slept.as_micros(),
        mode: if begin_sql == "BEGIN CONCURRENT" {
            "concurrent"
        } else {
            "exclusive"
        },
    })
}

fn emit_transaction_contention(
    attempts: usize,
    backoff_slept: Duration,
    elapsed: Duration,
    begin_sql: &str,
) {
    let Some(event) = transaction_contention_event(attempts, backoff_slept, elapsed, begin_sql)
    else {
        return;
    };
    match serde_json::to_string(&event) {
        Ok(encoded) => log::info!(target: "cairn.resume_timing", "{encoded}"),
        Err(error) => {
            log::warn!(target: "cairn.resume_timing", "timing event serialization failed: {error}")
        }
    }
}

#[derive(Clone, Copy)]
enum WriteMode {
    Concurrent,
    Exclusive,
}

impl LocalDb {
    #[track_caller]
    pub fn write<'s, T: Send + 's>(
        &'s self,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        self.pooled_write(Location::caller(), WriteMode::Concurrent, f)
    }

    #[track_caller]
    pub fn exclusive<'s, T: Send + 's>(
        &'s self,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        self.pooled_write(Location::caller(), WriteMode::Exclusive, f)
    }

    #[track_caller]
    pub fn schema_change<'s, T: Send + 's>(
        &'s self,
        statements: NonZeroUsize,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
        budget: Duration,
    ) -> DbCall<'s, T> {
        let caller = Location::caller();
        let holder = Holder::new(caller, None);
        DbCall::new(holder.clone(), move || async move {
            // WHY: the schema lock may be awaiting this very write, so waiting here can deadlock.
            if inside_pooled_write() {
                return Err(DbError::internal(
                    "schema_change cannot run inside a pooled write",
                ));
            }
            let deadline = tokio::time::Instant::now() + budget.min(MAX_SCHEMA_CHANGE_BUDGET);
            let _permit = within_schema_budget(Some(deadline), async {
                Ok(self.schema_change_lock.lock().await)
            })
            .await?;
            let mut body = TxValue::new(f);
            self.transaction_with_begin(
                caller,
                &holder,
                "BEGIN IMMEDIATE",
                &mut body,
                Some(deadline),
            )
            .await?;
            self.unfolded_schema_statements
                .fetch_add(statements.get(), Ordering::Relaxed);
            produced(body.value)
        })
    }

    fn pooled_write<'s, T: Send + 's>(
        &'s self,
        caller: Caller,
        mode: WriteMode,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        let holder = Holder::new(caller, None);
        DbCall::new(holder.clone(), move || async move {
            let mut body = TxValue::new(f);
            self.write_transaction(caller, &holder, mode, &mut body)
                .await?;
            produced(body.value)
        })
    }

    async fn write_transaction(
        &self,
        caller: Caller,
        holder: &Holder,
        mode: WriteMode,
        body: &mut dyn TxBody,
    ) -> DbResult<()> {
        let begin_sql = match mode {
            WriteMode::Concurrent => {
                #[cfg(any(test, feature = "test-utils"))]
                self.write_transaction_count.fetch_add(1, Ordering::Relaxed);
                self.concurrent_begin()
            }
            WriteMode::Exclusive => "BEGIN IMMEDIATE",
        };
        self.transaction_with_begin(caller, holder, begin_sql, body, None)
            .await
    }

    #[track_caller]
    pub fn execute(&self, sql: impl Into<String>, params: impl IntoParams) -> DbCall<'_, u64> {
        self.execute_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn execute_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, u64> {
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            #[cfg(any(test, feature = "test-utils"))]
            refuse_pooled_foreign_keys_pragma(&sql)?;
            let params = params?;
            let watch = may_commit(&sql);
            let mut body = TxValue::new(move |conn: &TrackedConnection| {
                let sql = sql.clone();
                let params = params.clone();
                Box::pin(async move {
                    if let Some(audit) = conn.plan_audit(caller, &sql) {
                        audit.await;
                    }
                    #[cfg(any(test, feature = "test-utils"))]
                    conn.slot
                        .gate
                        .statement_count
                        .fetch_add(1, Ordering::Relaxed);
                    let running = execute_with(conn, &sql, Ok(params));
                    let changed = if watch {
                        watched_commit(running, &conn.slot).await?
                    } else {
                        running.await?
                    };
                    Ok(changed)
                })
            });
            self.write_transaction(caller, &holder, WriteMode::Concurrent, &mut body)
                .await?;
            produced(body.value)
        })
    }

    #[track_caller]
    pub fn execute_script(&self, sql: impl Into<String>) -> DbCall<'_, ()> {
        self.execute_script_at(Location::caller(), sql.into())
    }

    #[inline(never)]
    fn execute_script_at(&self, caller: Caller, sql: String) -> DbCall<'_, ()> {
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            #[cfg(any(test, feature = "test-utils"))]
            refuse_pooled_foreign_keys_pragma(&sql)?;
            let schema_change = plan_audit::is_schema_change(&sql);
            let mut body = TxValue::new(move |conn: &TrackedConnection| {
                let sql = sql.clone();
                Box::pin(async move {
                    #[cfg(any(test, feature = "test-utils"))]
                    conn.slot
                        .gate
                        .statement_count
                        .fetch_add(1, Ordering::Relaxed);
                    if schema_change {
                        conn.slot.begin_schema_change();
                    }
                    watched_commit(conn.conn.execute_batch(&sql), &conn.slot).await?;
                    Ok(())
                })
            });
            self.write_transaction(caller, &holder, WriteMode::Concurrent, &mut body)
                .await?;
            if schema_change {
                self.gate.plan_audit.schema_changed();
            }
            Ok(())
        })
    }

    async fn transaction_with_begin(
        &self,
        caller: Caller,
        holder: &Holder,
        begin_sql: &str,
        body: &mut dyn TxBody,
        deadline: Option<tokio::time::Instant>,
    ) -> DbResult<()> {
        let started_at = Instant::now();
        let mut backoff = self.retry.initial_backoff;
        let mut last_retryable = None;
        let mut backoff_slept = Duration::ZERO;

        for attempt in 1..=self.retry.max_attempts {
            let conn = within_schema_budget(
                deadline,
                self.checkout(caller, HolderKind::PooledWrite, holder),
            )
            .await?;
            #[cfg(any(test, feature = "test-utils"))]
            self.write_attempt_count.fetch_add(1, Ordering::Relaxed);
            let outcome = INSIDE_POOLED_WRITE
                .scope((), run_tx(&conn, begin_sql, &mut *body, deadline))
                .await;
            if outcome.reusable {
                self.release(conn);
            }
            match outcome.result {
                Ok(()) => {
                    emit_transaction_contention(
                        attempt,
                        backoff_slept,
                        started_at.elapsed(),
                        begin_sql,
                    );
                    self.record_mutation();
                    return Ok(());
                }
                Err(error) if error.is_retryable() && attempt < self.retry.max_attempts => {
                    last_retryable = Some(error);
                    let jitter = Duration::from_millis(rand::random::<u64>() % 5);
                    let sleep_started = Instant::now();
                    within_schema_budget(deadline, async {
                        sleep(backoff + jitter).await;
                        Ok(())
                    })
                    .await?;
                    backoff_slept += sleep_started.elapsed();
                    backoff = (backoff * 2).min(self.retry.max_backoff);
                }
                Err(error) if error.is_retryable() => {
                    emit_transaction_contention(
                        attempt,
                        backoff_slept,
                        started_at.elapsed(),
                        begin_sql,
                    );
                    return Err(DbError::RetryExhausted {
                        attempts: attempt,
                        elapsed: started_at.elapsed(),
                        source: Box::new(error),
                    });
                }
                Err(error) => return Err(error),
            }
        }

        Err(DbError::RetryExhausted {
            attempts: self.retry.max_attempts,
            elapsed: started_at.elapsed(),
            source: Box::new(
                last_retryable.unwrap_or_else(|| DbError::internal("transaction retry exhausted")),
            ),
        })
    }

    #[track_caller]
    pub fn execute_batch<'s>(&'s self, sql: &'s str) -> DbCall<'s, ()> {
        let caller = Location::caller();
        let holder = Holder::new(caller, Some(sql));
        DbCall::new(holder.clone(), move || async move {
            #[cfg(any(test, feature = "test-utils"))]
            refuse_pooled_foreign_keys_pragma(sql)?;
            let conn = self
                .checkout(caller, HolderKind::PooledWrite, &holder)
                .await?;
            #[cfg(any(test, feature = "test-utils"))]
            self.gate.statement_count.fetch_add(1, Ordering::Relaxed);
            let schema_change = plan_audit::is_schema_change(sql);
            if schema_change {
                conn.slot.begin_schema_change();
            }
            let result = watched_commit(conn.conn.execute_batch(sql), &conn.slot).await;
            if result.is_ok() {
                self.release(conn);
                self.record_mutation();
                if schema_change {
                    self.gate.plan_audit.schema_changed();
                }
            }
            Ok(result?)
        })
    }

    #[track_caller]
    pub fn consume_query<'s>(&'s self, sql: &'s str) -> DbCall<'s, ()> {
        let caller = Location::caller();
        let holder = Holder::new(caller, Some(sql));
        DbCall::new(holder.clone(), move || async move {
            let conn = self
                .checkout(caller, HolderKind::PooledWrite, &holder)
                .await?;
            if let Some(audit) = conn.plan_audit(caller, sql) {
                audit.await;
            }
            let result = consume_on_tracked(&conn, sql).await;
            if result.is_ok() {
                self.release(conn);
            }
            result
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
fn refuse_pooled_foreign_keys_pragma(sql: &str) -> DbResult<()> {
    if sets_foreign_keys(sql) {
        return Err(DbError::internal(
            "PRAGMA foreign_keys may not be set through a pooled write helper: the pooled \
             connection would keep the setting for whichever write checks it out next. Seed \
             rows that satisfy the foreign keys, or do the writes on a dedicated \
             LocalDb::connect() connection, which is never pooled.",
        ));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
fn sets_foreign_keys(sql: &str) -> bool {
    let compact: String = sql
        .chars()
        .filter(|c| !c.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect();
    compact.match_indices("foreign_keys").any(|(at, name)| {
        let assigns = matches!(compact[at + name.len()..].chars().next(), Some('=' | '('));
        let before = &compact[..at];
        let pragma = before.rfind("pragma").is_some_and(|start| {
            let schema = &before[start + "pragma".len()..];
            schema.is_empty()
                || schema.strip_suffix('.').is_some_and(|schema| {
                    !schema.is_empty()
                        && schema.chars().all(|c| {
                            c.is_alphanumeric() || matches!(c, '_' | '"' | '`' | '[' | ']')
                        })
                })
        });
        assigns && pragma
    })
}
