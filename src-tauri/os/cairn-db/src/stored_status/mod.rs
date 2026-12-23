pub mod jobs;
pub mod notifications;
pub mod parent_wakes;
pub mod threads;

use std::sync::{Arc, PoisonError, RwLock};

pub mod executions;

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

    pub fn merge(self, other: Self) -> Self {
        Self {
            changed: self.changed || other.changed,
        }
    }
}

// WHY: these names are the keys of the frontend's invalidation table.
pub mod projection {
    pub const OPERATOR_NOTIFICATIONS: &str = "operator_notifications";
    pub const THREAD_STATUS: &str = "thread_status";
    pub const ISSUE_STATUS: &str = "issue_status";
    pub const ISSUE_LIST: &str = "issue_list";
}

pub type AnnouncementHook = Arc<dyn Fn(&str, &str) + Send + Sync>;

#[derive(Default)]
pub struct AnnouncementRoute(RwLock<Option<AnnouncementHook>>);

impl AnnouncementRoute {
    pub fn set(&self, hook: AnnouncementHook) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Some(hook);
    }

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

pub fn take_delivered_on_this_thread() -> Vec<(String, String)> {
    DELIVERED.with(|delivered| std::mem::take(&mut *delivered.borrow_mut()))
}
