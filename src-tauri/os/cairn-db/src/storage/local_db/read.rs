use std::panic::Location;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use tokio::time::error::Elapsed;
use tokio::time::timeout;

use crate::storage::{DbError, DbResult};

use super::checkpoint::report::DrainBudget;
use super::connection::TrackedConnection;
use super::gate::ConnectionSlot;
use super::holder::{
    AdHoc, AdHocRead, DbCall, Holder, HolderKind, MaintenanceRetry, OnBehalfOf, Site,
};
use super::transaction::{produced, run_read_tx, TxBody, TxOnce, TxValue};
use super::{Caller, LocalDb};

pub const READ_STATEMENT_BOUND: Duration = Duration::from_secs(600);

const PARKED_READ_SLACK: Duration = Duration::from_secs(5);

pub const SLOW_AD_HOC_READ: Duration = DrainBudget::PRODUCTION.ceiling;

pub const AD_HOC_REOPEN_WAIT: Duration = Duration::from_secs(60);

impl LocalDb {
    #[cfg(test)]
    pub(crate) fn with_read_bound(mut self, bound: Duration) -> Self {
        self.read_bound = bound;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_reopen_wait(mut self, wait: Duration) -> Self {
        self.reopen_wait = wait;
        self
    }

    pub(super) fn parked_read_limit(&self, holder: &Holder) -> Duration {
        self.read_bound_for(holder) + PARKED_READ_SLACK
    }

    pub(super) fn read_bound_for(&self, holder: &Holder) -> Duration {
        holder
            .0
            .ad_hoc
            .as_ref()
            .map_or(self.read_bound, |read| read.bound.min(self.read_bound))
    }

    pub(super) fn bounded_read_result<T>(
        &self,
        caller: Caller,
        holder: &Holder,
        started: Instant,
        outcome: Result<DbResult<T>, Elapsed>,
    ) -> DbResult<T> {
        match outcome {
            Ok(Err(error)) if error.is_interrupt() && holder.interrupted_for_maintenance() => {
                return Err(self.maintenance_interruption(caller, holder, started));
            }
            Ok(Err(error)) if error.is_interrupt() => {}
            Ok(result) => return result,
            Err(_elapsed) => {}
        }
        let error = DbError::ReadBoundExceeded {
            caller,
            bound: self.read_bound_for(holder),
            elapsed: started.elapsed(),
            statement: holder.statement(),
        };
        log::warn!("{error}{}", OnBehalfOf(holder.on_behalf_of()));
        Err(error)
    }

    fn maintenance_interruption(
        &self,
        caller: Caller,
        holder: &Holder,
        started: Instant,
    ) -> DbError {
        let error = DbError::ReadInterruptedForMaintenance {
            caller,
            elapsed: started.elapsed(),
            statement: holder.statement(),
            attempts: 1,
            still_closed_after: None,
        };
        log::info!("{error}{}", OnBehalfOf(holder.on_behalf_of()));
        error
    }

    #[track_caller]
    pub fn read<'s, T: Send + 's>(
        &'s self,
        f: impl for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        let caller = Location::caller();
        self.pooled_read(caller, Holder::new(caller, None), f)
    }

    #[track_caller]
    pub fn read_ad_hoc<'s, T: Send + 's>(
        &'s self,
        read: AdHocRead,
        f: impl for<'a> Fn(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + Sync + 's,
    ) -> DbCall<'s, AdHoc<T>> {
        let caller = Location::caller();
        let holder = Holder::ad_hoc(caller, read.clone());
        DbCall::new(holder.clone(), move || async move {
            let mut body = TxValue::new(&f);
            let timing = self
                .ad_hoc_transaction(caller, holder, read, &mut body)
                .await?;
            Ok(AdHoc {
                value: produced(body.value)?,
                elapsed: timing.elapsed,
                retried: timing.retried,
            })
        })
    }

    async fn ad_hoc_transaction(
        &self,
        caller: Caller,
        first: Holder,
        read: AdHocRead,
        body: &mut dyn TxBody,
    ) -> DbResult<AdHoc<()>> {
        let started = Instant::now();
        let statement = match self.read_transaction(caller, &first, body, None).await {
            Ok(()) => return Ok(self.finish_ad_hoc(caller, &first, started, None)),
            Err(DbError::ReadInterruptedForMaintenance { statement, .. }) => statement,
            Err(error) => return Err(error),
        };
        let interrupted_after = started.elapsed();
        let retry = Holder::ad_hoc(caller, read);
        let admission_deadline = Instant::now() + self.reopen_wait;
        let admission = async {
            let protection = timeout(self.reopen_wait, self.ad_hoc_retry_window.read())
                .await
                .ok()?;
            let slot = self
                .gate
                .admit_within(
                    caller,
                    HolderKind::PooledRead,
                    retry.clone(),
                    admission_deadline.saturating_duration_since(Instant::now()),
                )
                .await?;
            Some((protection, slot))
        };
        let Some((_protection, slot)) = admission.await else {
            let error = DbError::ReadInterruptedForMaintenance {
                caller,
                elapsed: started.elapsed(),
                statement,
                attempts: 1,
                still_closed_after: Some(self.reopen_wait),
            };
            log::warn!("{error}{}", OnBehalfOf(first.on_behalf_of()));
            return Err(error);
        };
        let added = started.elapsed();
        match self
            .read_transaction(caller, &retry, body, Some(slot))
            .await
        {
            Ok(()) => Ok(self.finish_ad_hoc(
                caller,
                &retry,
                started,
                Some(MaintenanceRetry {
                    interrupted_after,
                    added,
                }),
            )),
            Err(DbError::ReadInterruptedForMaintenance { statement, .. }) => {
                let error = DbError::ReadInterruptedForMaintenance {
                    caller,
                    elapsed: started.elapsed(),
                    statement,
                    attempts: 2,
                    still_closed_after: None,
                };
                log::warn!("{error}{}", OnBehalfOf(retry.on_behalf_of()));
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn finish_ad_hoc(
        &self,
        caller: Caller,
        holder: &Holder,
        started: Instant,
        retried: Option<MaintenanceRetry>,
    ) -> AdHoc<()> {
        let elapsed = started.elapsed();
        if elapsed >= SLOW_AD_HOC_READ {
            log::info!(
                "ad hoc read took {} ms at {}{}",
                elapsed.as_millis(),
                Site(caller),
                OnBehalfOf(holder.on_behalf_of()),
            );
        }
        AdHoc {
            value: (),
            elapsed,
            retried,
        }
    }

    fn pooled_read<'s, T: Send + 's>(
        &'s self,
        caller: Caller,
        holder: Holder,
        f: impl for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        DbCall::new(holder.clone(), move || async move {
            let mut body = TxOnce::new(f);
            self.read_transaction(caller, &holder, &mut body, None)
                .await?;
            produced(body.value)
        })
    }

    async fn read_transaction(
        &self,
        caller: Caller,
        holder: &Holder,
        body: &mut dyn TxBody,
        admitted: Option<ConnectionSlot>,
    ) -> DbResult<()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.read_transaction_count.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let attempt = async {
            let conn = match admitted {
                Some(slot) => self.attach(slot, HolderKind::PooledRead, holder).await?,
                None => {
                    self.checkout(caller, HolderKind::PooledRead, holder)
                        .await?
                }
            };
            let attempt = run_read_tx(&conn, self.concurrent_begin(), body).await;
            // WHY: a marked connection is retired too: its interrupt may land as the read finishes.
            let interrupted = attempt.result.as_ref().is_err_and(DbError::is_interrupt);
            let marked = holder.settle_maintenance();
            if attempt.reusable && !interrupted && !marked {
                self.release(conn);
            }
            attempt.result
        };
        let attempt = async {
            if !holder.is_ad_hoc() {
                return attempt.await;
            }
            tokio::select! {
                biased;
                result = attempt => result,
                () = holder.marked() => Err(self.maintenance_interruption(caller, holder, started)),
            }
        };
        let outcome = timeout(self.parked_read_limit(holder), attempt).await;
        self.bounded_read_result(caller, holder, started, outcome)
    }
}
