use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use cairn_platform::runtime_regions;
use cairn_platform::stack::off_frame;
use futures_util::future::BoxFuture;
use tokio::sync::Notify;
use turso::Connection;

use crate::storage::DbResult;

use super::Caller;

const MAINTENANCE_OPEN: u8 = 0;
const MAINTENANCE_MARKED: u8 = 1;
const MAINTENANCE_SETTLED: u8 = 2;

const SQL_HEAD_CHARS: usize = 80;

pub(super) const STATEMENT_REGION: &str = "db.statement";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolderKind {
    PooledRead,
    PooledWrite,
    Connect,
}

impl HolderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PooledRead => "pooled_read",
            Self::PooledWrite => "pooled_write",
            Self::Connect => "connect",
        }
    }
}

impl std::fmt::Display for HolderKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::PooledRead => "pooled read",
            Self::PooledWrite => "pooled write",
            Self::Connect => "connect",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceRead {
    IntegritySweep,
    BackupSnapshot,
    SnapshotSplit,
}

impl std::fmt::Display for MaintenanceRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::IntegritySweep => "integrity sweep",
            Self::BackupSnapshot => "backup snapshot",
            Self::SnapshotSplit => "snapshot clone split",
        })
    }
}

pub(crate) struct Site(pub(crate) Caller);

impl std::fmt::Display for Site {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.0.file(), self.0.line())
    }
}

pub(super) struct OnBehalfOf(pub(super) Option<Arc<str>>);

impl std::fmt::Display for OnBehalfOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(who) => write!(f, " (for {who})"),
            None => Ok(()),
        }
    }
}

fn statement_label(at: Caller, sql: Option<&str>) -> Arc<str> {
    use std::fmt::Write as _;
    let mut label = String::with_capacity(at.file().len() + 8 + SQL_HEAD_CHARS);
    let _ = write!(label, "{}:{}", at.file(), at.line());
    if let Some(sql) = sql {
        label.push(' ');
        let mut taken = 0;
        let mut gap = false;
        for ch in sql.trim().chars() {
            if taken >= SQL_HEAD_CHARS {
                break;
            }
            if ch.is_whitespace() {
                gap = true;
                continue;
            }
            if gap {
                label.push(' ');
                taken += 1;
                gap = false;
            }
            label.push(ch);
            taken += 1;
        }
    }
    Arc::from(label)
}

fn raw_statement_label(at: Caller) -> Arc<str> {
    Arc::from(format!(
        "{}:{} (raw connection; sql not captured)",
        at.file(),
        at.line()
    ))
}

#[derive(Clone)]
pub(super) struct Holder(pub(super) Arc<HolderShared>);

pub(super) struct HolderShared {
    state: Mutex<HolderState>,
    in_flight: AtomicUsize,
    pub(super) commit_pending_since: Mutex<Option<Instant>>,
    pub(super) plan_audit_exempt: AtomicBool,
    pub(super) ad_hoc: Option<AdHocRead>,
    maintenance: Option<MaintenanceRead>,
    maintenance_mark: AtomicU8,
    marked: Notify,
}

struct HolderState {
    statement: Arc<str>,
    raw_site: Option<Caller>,
    handle: Option<Connection>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HolderActivity {
    pub executing: bool,
    pub in_transaction: Option<bool>,
}

impl Holder {
    pub(super) fn new(caller: Caller, sql: Option<&str>) -> Self {
        Self::build(caller, sql, None, None)
    }

    pub(super) fn ad_hoc(caller: Caller, read: AdHocRead) -> Self {
        Self::build(caller, None, Some(read), None)
    }

    pub(super) fn maintenance(caller: Caller, read: MaintenanceRead) -> Self {
        Self::build(caller, None, None, Some(read))
    }

    fn build(
        caller: Caller,
        sql: Option<&str>,
        ad_hoc: Option<AdHocRead>,
        maintenance: Option<MaintenanceRead>,
    ) -> Self {
        Self(Arc::new(HolderShared {
            state: Mutex::new(HolderState {
                statement: statement_label(caller, sql),
                raw_site: None,
                handle: None,
            }),
            in_flight: AtomicUsize::new(0),
            commit_pending_since: Mutex::new(None),
            plan_audit_exempt: AtomicBool::new(false),
            ad_hoc,
            maintenance,
            maintenance_mark: AtomicU8::new(MAINTENANCE_OPEN),
            marked: Notify::new(),
        }))
    }

    pub(super) fn mark_for_maintenance(&self) -> bool {
        let marked = self
            .0
            .maintenance_mark
            .compare_exchange(
                MAINTENANCE_OPEN,
                MAINTENANCE_MARKED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok();
        if marked {
            self.0.marked.notify_waiters();
        }
        marked
    }

    pub(super) async fn marked(&self) {
        loop {
            let marked = self.0.marked.notified();
            tokio::pin!(marked);
            marked.as_mut().enable();
            if self.interrupted_for_maintenance() {
                return;
            }
            marked.await;
        }
    }

    pub(super) fn settle_maintenance(&self) -> bool {
        self.0
            .maintenance_mark
            .compare_exchange(
                MAINTENANCE_OPEN,
                MAINTENANCE_SETTLED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err_and(|mark| mark == MAINTENANCE_MARKED)
    }

    pub(super) fn interrupted_for_maintenance(&self) -> bool {
        self.0.maintenance_mark.load(Ordering::SeqCst) == MAINTENANCE_MARKED
    }

    pub(super) fn on_behalf_of(&self) -> Option<Arc<str>> {
        self.0.ad_hoc.as_ref()?.on_behalf_of.clone()
    }

    pub(super) fn maintenance_read(&self) -> Option<MaintenanceRead> {
        self.0.maintenance
    }

    fn lock(&self) -> MutexGuard<'_, HolderState> {
        self.0
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn set_statement(&self, at: Caller, sql: &str) {
        let label = statement_label(at, Some(sql));
        {
            let mut state = self.lock();
            state.statement = label.clone();
            state.raw_site = None;
        }
        runtime_regions::set_innermost_detail(STATEMENT_REGION, label);
    }

    pub(super) fn set_raw_site(&self, at: Caller) {
        let label = {
            let mut state = self.lock();
            if state.raw_site.is_some_and(|site| site == at) {
                return;
            }
            let label = raw_statement_label(at);
            state.raw_site = Some(at);
            state.statement = label.clone();
            label
        };
        runtime_regions::set_innermost_detail(STATEMENT_REGION, label);
        crate::storage::plan_audit::record_raw_site(at);
    }

    pub(super) fn statement(&self) -> Arc<str> {
        self.lock().statement.clone()
    }

    pub(super) fn plan_audit_exempt(&self) -> bool {
        self.0.plan_audit_exempt.load(Ordering::Relaxed)
    }

    pub(super) fn is_ad_hoc(&self) -> bool {
        self.0.ad_hoc.is_some()
    }

    pub(super) fn start_statement(&self) -> InFlight {
        self.0.in_flight.fetch_add(1, Ordering::Relaxed);
        InFlight(self.clone())
    }

    pub(super) fn activity(&self) -> HolderActivity {
        let executing = self.0.in_flight.load(Ordering::Relaxed) > 0;
        let in_transaction = self
            .lock()
            .handle
            .as_ref()
            .and_then(|conn| conn.is_autocommit().ok())
            .map(|autocommit| !autocommit);
        HolderActivity {
            executing,
            in_transaction,
        }
    }

    pub(super) fn arm(&self, conn: Connection) {
        self.lock().handle = Some(conn);
    }

    pub(super) fn disarm(&self) {
        let handle = self.lock().handle.take();
        drop(handle);
    }

    pub(super) fn interrupt(&self) -> bool {
        self.lock()
            .handle
            .as_ref()
            .is_some_and(|conn| conn.interrupt().is_ok())
    }
}

pub(super) struct InFlight(Holder);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0 .0.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for Holder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Holder").field(&self.statement()).finish()
    }
}

#[must_use = "a database call does nothing unless awaited"]
pub struct DbCall<'s, T> {
    pub(super) holder: Holder,
    body: BoxFuture<'s, DbResult<T>>,
}

impl<'s, T> DbCall<'s, T> {
    pub(super) fn new<Fut>(holder: Holder, make: impl FnOnce() -> Fut) -> Self
    where
        Fut: Future<Output = DbResult<T>> + Send + 's,
    {
        Self {
            holder,
            body: off_frame(make),
        }
    }
}

impl<T> Future for DbCall<'_, T> {
    type Output = DbResult<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _region = runtime_regions::enter_with(STATEMENT_REGION, self.holder.statement());
        self.body.as_mut().poll(cx)
    }
}

#[derive(Debug, Clone)]
pub struct OverdueHolder {
    pub caller: Caller,
    pub kind: HolderKind,
    pub age: Duration,
    pub statement: Arc<str>,
    pub activity: HolderActivity,
    pub on_behalf_of: Option<Arc<str>>,
    pub maintenance: Option<MaintenanceRead>,
}

#[derive(Debug, Clone)]
pub struct AdHocRead {
    pub bound: Duration,
    pub on_behalf_of: Option<Arc<str>>,
}

#[derive(Debug, Clone)]
pub struct AdHoc<T> {
    pub value: T,
    pub elapsed: Duration,
    pub retried: Option<MaintenanceRetry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceRetry {
    pub interrupted_after: Duration,
    pub added: Duration,
}

impl OverdueHolder {
    pub fn describe(&self) -> String {
        if self.kind != HolderKind::Connect {
            return self.statement.to_string();
        }
        match self.activity {
            HolderActivity {
                executing: true, ..
            } => format!("executing {}", self.statement),
            HolderActivity {
                in_transaction: Some(true),
                ..
            } => format!(
                "parked in an open transaction since {}; a parked connect holder cannot be cut \
                 and ends only when its owner drops it",
                self.statement
            ),
            HolderActivity {
                in_transaction: Some(false),
                ..
            } => format!("no transaction open (last: {})", self.statement),
            HolderActivity {
                in_transaction: None,
                ..
            } => self.statement.to_string(),
        }
    }
}
