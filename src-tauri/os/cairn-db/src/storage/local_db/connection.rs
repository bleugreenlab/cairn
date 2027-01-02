use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use turso::params::{IntoParams, Params};
use turso::{Connection, Row};

use crate::storage::compiled_statements::{ConnectionStatements, StatementKind};
use crate::storage::plan_audit::{self};
use crate::storage::DbResult;

use super::commit::{may_commit, watched_commit, watched_commit_parts};
use super::gate::{ConnectionGate, ConnectionSlot};
use super::holder::{Holder, InFlight};
use super::pool::IdleConnection;
use super::{Caller, Captures};

pub struct TrackedConnection {
    pub(super) conn: Connection,
    statements: ConnectionStatements,
    pub(super) slot: ConnectionSlot,
    pub(super) folds_at_checkout: u64,
    commit_callbacks: std::sync::Mutex<Vec<fn()>>,
    commit_announcements: std::sync::Mutex<Vec<(&'static str, String)>>,
    commit_db_changes: std::sync::Mutex<Vec<serde_json::Value>>,
    pub(super) route: Arc<crate::stored_status::AnnouncementRoute>,
}

pub(super) struct CommitHints {
    callbacks: Vec<fn()>,
    announcements: Vec<(&'static str, String)>,
    db_changes: Vec<serde_json::Value>,
}

impl CommitHints {
    pub(super) fn fire(self, route: &crate::stored_status::AnnouncementRoute) {
        for callback in self.callbacks {
            callback();
        }
        for (projection, project_id) in self.announcements {
            route.deliver(projection, &project_id);
        }
        for payload in self.db_changes {
            route.deliver_db_change(payload);
        }
    }
}

impl TrackedConnection {
    pub(super) fn new(
        idle: IdleConnection,
        slot: ConnectionSlot,
        route: Arc<crate::stored_status::AnnouncementRoute>,
    ) -> Self {
        let IdleConnection { conn, statements } = idle;
        Self {
            conn,
            statements,
            slot,
            folds_at_checkout: 0,
            commit_callbacks: std::sync::Mutex::new(Vec::new()),
            commit_announcements: std::sync::Mutex::new(Vec::new()),
            commit_db_changes: std::sync::Mutex::new(Vec::new()),
            route,
        }
    }

    async fn compile(&self, sql: &str) -> turso::Result<turso::Statement> {
        let kind = StatementKind::of(sql);
        if kind == StatementKind::SchemaChange {
            self.slot.begin_schema_change();
        }
        self.statements
            .compile(&self.conn, &self.slot.gate.statements, kind, sql)
            .await
    }

    pub fn on_commit(&self, callback: fn()) {
        self.commit_callbacks.lock().unwrap().push(callback);
    }

    pub fn announce_on_commit(&self, projection: &'static str, project_id: &str) {
        let mut pending = self.commit_announcements.lock().unwrap();
        if !pending
            .iter()
            .any(|(name, id)| *name == projection && id == project_id)
        {
            pending.push((projection, project_id.to_string()));
        }
    }

    pub fn db_change_on_commit(&self, payload: serde_json::Value) {
        let mut pending = self.commit_db_changes.lock().unwrap();
        if !pending.contains(&payload) {
            pending.push(payload);
        }
    }

    pub(super) fn take_commit_callbacks(&self) -> CommitHints {
        CommitHints {
            callbacks: std::mem::take(&mut *self.commit_callbacks.lock().unwrap()),
            announcements: std::mem::take(&mut *self.commit_announcements.lock().unwrap()),
            db_changes: std::mem::take(&mut *self.commit_db_changes.lock().unwrap()),
        }
    }

    #[track_caller]
    pub fn query(
        &self,
        sql: impl AsRef<str>,
        params: impl IntoParams,
    ) -> impl Future<Output = turso::Result<TrackedRows>> + Captures<&'_ ()> {
        self.query_at(Location::caller(), sql.as_ref(), params.into_params())
    }

    fn query_at(
        &self,
        at: Caller,
        sql: &str,
        params: turso::Result<Params>,
    ) -> impl Future<Output = turso::Result<TrackedRows>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot.gate.count_read_statement();
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let audit = self.plan_audit(at, sql);
        let in_flight = self.slot.holder.start_statement();
        let watch = may_commit(sql).then(|| RowCommitWatch {
            gate: Arc::clone(&self.slot.gate),
            holder: self.slot.holder.clone(),
        });
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if let Some(audit) = audit {
                audit.await;
            }
            let rows = query_with(self, &sql, params).await?;
            Ok(TrackedRows {
                rows,
                _in_flight: in_flight,
                watch,
            })
        }
    }

    #[track_caller]
    pub fn execute(
        &self,
        sql: impl AsRef<str>,
        params: impl IntoParams,
    ) -> impl Future<Output = turso::Result<u64>> + Captures<&'_ ()> {
        self.execute_at(Location::caller(), sql.as_ref(), params.into_params())
    }

    fn execute_at(
        &self,
        at: Caller,
        sql: &str,
        params: turso::Result<Params>,
    ) -> impl Future<Output = turso::Result<u64>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot
            .gate
            .statement_count
            .fetch_add(1, Ordering::Relaxed);
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let audit = self.plan_audit(at, sql);
        let in_flight = self.slot.holder.start_statement();
        let watch = may_commit(sql);
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if let Some(audit) = audit {
                audit.await;
            }
            let running = execute_with(self, &sql, params);
            let changed = if watch {
                watched_commit(running, &self.slot).await
            } else {
                running.await
            };
            drop(in_flight);
            changed
        }
    }

    #[track_caller]
    pub fn prepare(
        &self,
        sql: impl AsRef<str>,
    ) -> impl Future<Output = turso::Result<turso::Statement>> + Captures<&'_ ()> {
        self.prepare_at(Location::caller(), sql.as_ref())
    }

    fn prepare_at(
        &self,
        at: Caller,
        sql: &str,
    ) -> impl Future<Output = turso::Result<turso::Statement>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot.gate.count_read_statement();
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let audit = self.plan_audit(at, sql);
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if let Some(audit) = audit {
                audit.await;
            }
            self.compile(&sql).await
        }
    }

    #[track_caller]
    pub fn execute_batch(
        &self,
        sql: impl AsRef<str>,
    ) -> impl Future<Output = turso::Result<()>> + Captures<&'_ ()> {
        self.execute_batch_at(Location::caller(), sql.as_ref())
    }

    fn execute_batch_at(
        &self,
        at: Caller,
        sql: &str,
    ) -> impl Future<Output = turso::Result<()>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot
            .gate
            .statement_count
            .fetch_add(1, Ordering::Relaxed);
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let schema_change = plan_audit::is_schema_change(sql);
        let in_flight = self.slot.holder.start_statement();
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if schema_change {
                self.slot.begin_schema_change();
            }
            let ran = watched_commit(self.conn.execute_batch(&sql), &self.slot).await;
            drop(in_flight);
            if schema_change && ran.is_ok() {
                self.slot.gate.plan_audit.schema_changed();
            }
            ran
        }
    }

    fn protected_refusal(&self, sql: &str) -> Option<turso::Error> {
        if !self.slot.holder.is_ad_hoc() {
            return None;
        }
        crate::storage::names_protected_table(sql).map(|table| {
            turso::Error::Error(format!(
                "`{table}` is protected: {}; no ad hoc read may reach it",
                crate::storage::protected_table_reason(table)
            ))
        })
    }

    pub fn exempt_from_plan_audit(&self) {
        self.slot
            .holder
            .0
            .plan_audit_exempt
            .store(true, Ordering::Relaxed);
    }

    pub(super) fn plan_audit(&self, at: Caller, sql: &str) -> Option<BoxFuture<'_, ()>> {
        if self.slot.holder.plan_audit_exempt() {
            return None;
        }
        let sighting = self.slot.gate.plan_audit.first_sighting(at, sql)?;
        Some(Box::pin(
            self.slot.gate.plan_audit.run(&self.conn, sighting),
        ))
    }

    pub(super) fn into_connection(self) -> IdleConnection {
        let Self {
            conn,
            statements,
            slot,
            ..
        } = self;
        drop(slot);
        IdleConnection { conn, statements }
    }
}

impl Deref for TrackedConnection {
    type Target = Connection;

    #[track_caller]
    fn deref(&self) -> &Connection {
        self.slot.holder.set_raw_site(Location::caller());
        &self.conn
    }
}

pub(super) struct RowCommitWatch {
    gate: Arc<ConnectionGate>,
    holder: Holder,
}

pub struct TrackedRows {
    rows: turso::Rows,
    _in_flight: InFlight,
    pub(super) watch: Option<RowCommitWatch>,
}

impl TrackedRows {
    pub async fn next(&mut self) -> turso::Result<Option<Row>> {
        if let Some(watch) = &self.watch {
            watched_commit_parts(self.rows.next(), &watch.holder, &watch.gate).await
        } else {
            self.rows.next().await
        }
    }
}

impl Deref for TrackedRows {
    type Target = turso::Rows;

    fn deref(&self) -> &turso::Rows {
        &self.rows
    }
}

impl DerefMut for TrackedRows {
    fn deref_mut(&mut self) -> &mut turso::Rows {
        &mut self.rows
    }
}

impl std::fmt::Debug for TrackedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TrackedRows")
    }
}

impl std::fmt::Debug for TrackedConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TrackedConnection")
    }
}

pub(super) async fn consume_on_tracked(conn: &TrackedConnection, sql: &str) -> DbResult<()> {
    let watch = may_commit(sql);
    let mut rows = conn.compile(sql).await?.query(()).await?;
    loop {
        let next = if watch {
            watched_commit(rows.next(), &conn.slot).await?
        } else {
            rows.next().await?
        };
        if next.is_none() {
            break;
        }
    }
    Ok(())
}

pub(super) async fn query_with(
    conn: &TrackedConnection,
    sql: &str,
    params: turso::Result<Params>,
) -> turso::Result<turso::Rows> {
    match params {
        Ok(params) => conn.compile(sql).await?.query(params).await,
        Err(error) => {
            conn.conn.prepare(sql).await?;
            Err(error)
        }
    }
}

pub(super) async fn execute_with(
    conn: &TrackedConnection,
    sql: &str,
    params: turso::Result<Params>,
) -> turso::Result<u64> {
    match params {
        Ok(params) => conn.compile(sql).await?.execute(params).await,
        Err(error) => {
            conn.conn.prepare(sql).await?;
            Err(error)
        }
    }
}
