#[cfg(any(test, feature = "test-utils"))]
use std::future::Future;
use std::panic::Location;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Arc;
use std::sync::MutexGuard;
use std::time::Duration;

use turso::Connection;

use crate::storage::compiled_statements::{ConnectionStatements, StatementCounts};
use crate::storage::DbResult;

use super::connection::TrackedConnection;
use super::gate::{inside_pooled_write, ConnectionSlot};
#[cfg(any(test, feature = "test-utils"))]
use super::gate::{OwnReadTally, OwnReads, OWN_READS};
use super::holder::{DbCall, Holder, HolderKind, MaintenanceRead};
use super::{Caller, LocalDb};

pub(super) const MAX_IDLE_CONNECTIONS: usize = 8;

pub(super) const PAGE_CACHE_KIB: i64 = 32 * 1024;

// WHY: a connection's gate slot frees before it reaches the pool, and a fold can run past a
// holder that outlasts the drain, so an empty drain does not prove every connection is home.
// `folds` is compared under the pool lock to keep one checked out before a fold from returning.
#[derive(Default)]
pub(super) struct IdlePool {
    pub(super) connections: Vec<IdleConnection>,
    folds: u64,
}

pub(super) struct IdleConnection {
    pub(super) conn: Connection,
    pub(super) statements: ConnectionStatements,
}

impl IdlePool {
    pub(super) fn retire(&mut self) -> Vec<IdleConnection> {
        self.folds += 1;
        std::mem::take(&mut self.connections)
    }
}

impl LocalDb {
    #[track_caller]
    pub fn connect(&self) -> DbCall<'_, TrackedConnection> {
        let caller = Location::caller();
        self.connect_as(caller, Holder::new(caller, None))
    }

    #[track_caller]
    pub fn connect_maintenance(&self, read: MaintenanceRead) -> DbCall<'_, TrackedConnection> {
        let caller = Location::caller();
        self.connect_as(caller, Holder::maintenance(caller, read))
    }

    fn connect_as(&self, caller: Caller, holder: Holder) -> DbCall<'_, TrackedConnection> {
        DbCall::new(holder.clone(), move || async move {
            let slot = self
                .gate
                .admit(caller, HolderKind::Connect, holder.clone())
                .await;
            let conn = self.open_idle_connection().await?;
            holder.arm(conn.conn.clone());
            Ok(TrackedConnection::new(
                conn,
                slot,
                self.announcements.clone(),
            ))
        })
    }

    async fn open_idle_connection(&self) -> DbResult<IdleConnection> {
        let statements = ConnectionStatements::new(&self.gate.statements);
        Ok(IdleConnection {
            conn: self.open_connection(PAGE_CACHE_KIB).await?,
            statements,
        })
    }

    pub(super) async fn open_connection(&self, page_cache_kib: i64) -> DbResult<Connection> {
        #[cfg(test)]
        self.connections_created.fetch_add(1, Ordering::Relaxed);
        let conn = self.database.connect()?;
        conn.busy_timeout(self.retry.busy_timeout)?;
        conn.execute("PRAGMA foreign_keys = ON", ()).await?;
        conn.execute(&format!("PRAGMA cache_size = -{page_cache_kib}"), ())
            .await?;
        // WHY: the engine honours `synchronous` per connection, not per database.
        if self.synchronous_off {
            conn.execute("PRAGMA synchronous = OFF", ()).await?;
        }
        Ok(conn)
    }

    pub(super) async fn checkout(
        &self,
        caller: Caller,
        kind: HolderKind,
        holder: &Holder,
    ) -> DbResult<TrackedConnection> {
        let write_permit = if kind == HolderKind::PooledWrite && !inside_pooled_write() {
            Some(self.gate.write_slot(caller).await)
        } else {
            None
        };
        let mut slot = self.gate.admit(caller, kind, holder.clone()).await;
        slot.write_permit = write_permit;
        self.attach(slot, kind, holder).await
    }

    pub(super) async fn attach(
        &self,
        slot: ConnectionSlot,
        kind: HolderKind,
        holder: &Holder,
    ) -> DbResult<TrackedConnection> {
        let (pooled, folds) = {
            let mut idle = self.lock_idle();
            (idle.connections.pop(), idle.folds)
        };
        let idle = match pooled {
            Some(mut idle) => {
                idle.statements
                    .refresh(&idle.conn, &self.gate.statements)
                    .await?;
                idle
            }
            None => self.open_idle_connection().await?,
        };
        let conn = &idle.conn;
        if kind == HolderKind::PooledRead {
            #[cfg(any(test, feature = "test-utils"))]
            self.gate.count_read_checkout();
            conn.set_query_timeout(self.read_bound_for(holder))?;
            holder.arm(conn.clone());
        } else {
            conn.set_query_timeout(Duration::ZERO)?;
        }
        let mut tracked = TrackedConnection::new(idle, slot, self.announcements.clone());
        tracked.folds_at_checkout = folds;
        Ok(tracked)
    }

    // WHY: the gate count settles in the slot's Drop, since a retired connection never gets here.
    pub(super) fn release(&self, conn: TrackedConnection) {
        let folds_at_checkout = conn.folds_at_checkout;
        self.repool(conn.into_connection(), folds_at_checkout);
    }

    pub(super) fn repool(&self, conn: IdleConnection, folds_at_checkout: u64) {
        let unwanted = {
            let mut idle = self.lock_idle();
            if idle.folds == folds_at_checkout && idle.connections.len() < MAX_IDLE_CONNECTIONS {
                idle.connections.push(conn);
                None
            } else {
                Some(conn)
            }
        };
        // WHY: freeing a full page cache takes milliseconds, so it happens outside the pool lock.
        drop(unwanted);
    }

    pub fn statement_counts(&self) -> StatementCounts {
        self.gate.statements.counts()
    }

    pub(super) fn lock_idle(&self) -> MutexGuard<'_, IdlePool> {
        self.idle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_transaction_count(&self) -> usize {
        self.read_transaction_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn statement_count(&self) -> usize {
        self.gate.statement_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_checkout_count(&self) -> usize {
        self.gate.read_checkout_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_statement_count(&self) -> usize {
        self.gate.read_statement_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn own_reads<T>(&self, body: impl Future<Output = T>) -> (T, OwnReads) {
        let tally = Arc::new(OwnReadTally {
            gate: Arc::as_ptr(&self.gate) as usize,
            statements: AtomicUsize::new(0),
            checkouts: AtomicUsize::new(0),
        });
        let out = OWN_READS.scope(tally.clone(), body).await;
        let reads = OwnReads {
            statements: tally.statements.load(Ordering::Relaxed),
            checkouts: tally.checkouts.load(Ordering::Relaxed),
        };
        (out, reads)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_transaction_count(&self) -> usize {
        self.write_transaction_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_attempt_count(&self) -> usize {
        self.write_attempt_count.load(Ordering::Relaxed)
    }
}
