//! Sidebar and queue status, stored where it changes.
//!
//! Every value here is a column (or a row) written by the site whose action
//! changed it, inside that action's transaction, with the explicit value the
//! action caused. A setter writes only its own column, only on change, and
//! reads no other fact to decide what to write. Where a reader shows a
//! combination of facts ("awaiting input beats running"), the combination is
//! a `const` SQL fragment over columns of one row, defined beside the setters.
//!
//! Each setter returns [`StatusWritten`], which callers propagate or consume,
//! and announces the projection it moved on commit
//! ([`crate::storage::TrackedConnection::announce_on_commit`]), so a reader
//! refetches exactly when a stored answer changed. There is no cache in front
//! of these reads and no periodic recompute behind them.
//!
//! Source scans in cairn-core's `source_structure` tests hold every writer of
//! a fact's inputs to calling its setter, and keep the setters the only
//! writers of these columns.

pub mod jobs;
pub mod notifications;
pub mod parent_wakes;
pub mod threads;

use std::sync::{Arc, PoisonError, RwLock};

pub mod executions;

/// Whether a setter changed what it stores.
#[must_use = "a stored-status write reports whether it changed the answer; propagate or consume it"]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatusWritten {
    pub changed: bool,
}

impl StatusWritten {
    pub const UNCHANGED: Self = Self { changed: false };

    pub fn from_rows(rows: u64) -> Self {
        Self { changed: rows > 0 }
    }

    pub fn changed(self) -> bool {
        self.changed
    }

    /// Both writes, folded: changed if either changed.
    pub fn merge(self, other: Self) -> Self {
        Self {
            changed: self.changed || other.changed,
        }
    }
}

/// The projection names a stored-status change is announced under. They are
/// the names the frontend's invalidation table already maps to its queries.
pub mod projection {
    pub const OPERATOR_NOTIFICATIONS: &str = "operator_notifications";
    pub const THREAD_STATUS: &str = "thread_status";
    pub const ISSUE_STATUS: &str = "issue_status";
    pub const ISSUE_LIST: &str = "issue_list";
}

/// What a committed announcement does: the host emits the projection's change
/// frame for the project.
pub type AnnouncementHook = Arc<dyn Fn(&str, &str) + Send + Sync>;

/// Where one database's committed announcements go. Each database carries its
/// own, so a process hosting several hosts (as a test binary does) delivers a
/// change only to the host that owns the database it was written in. Until a
/// host routes it (a tool, a bare test database), announcements are dropped.
#[derive(Default)]
pub struct AnnouncementRoute(RwLock<Option<AnnouncementHook>>);

impl AnnouncementRoute {
    /// Send this database's announcements to `hook` from now on; the latest
    /// routing wins.
    pub fn set(&self, hook: AnnouncementHook) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Some(hook);
    }

    /// The hook announcements currently go to, so a database opened beside
    /// this one can be routed to the same host.
    pub fn hook(&self) -> Option<AnnouncementHook> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn deliver(&self, projection: &str, project_id: &str) {
        DELIVERED.with(|delivered| {
            delivered
                .borrow_mut()
                .push((projection.to_string(), project_id.to_string()))
        });
        if let Some(hook) = self.hook() {
            hook(projection, project_id);
        }
    }
}

thread_local! {
    static DELIVERED: std::cell::RefCell<Vec<(String, String)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Every `(projection, project)` this thread's commits announced, drained. A
/// test reads it around a write to prove the writer announced, and that a
/// rolled-back write did not.
pub fn take_delivered_on_this_thread() -> Vec<(String, String)> {
    DELIVERED.with(|delivered| std::mem::take(&mut *delivered.borrow_mut()))
}
