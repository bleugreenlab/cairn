//! The one readiness authority for a host's startup recovery.
//!
//! A runner bounce leaves the previous generation's streams, outbox, runs, and
//! waits for recovery to reconcile, and the agent callback gateway (`/api/mcp`)
//! refuses every call until that finishes. A turn that reaches a provider
//! process inside that window has no working verb, `waitFor` included, so every
//! cold agent launch is held in durable admission until the same latch opens.
//! The transport's 503 hold and the admission promoters read this one object,
//! so the two can never disagree about whether a turn could be served.
//!
//! The latch only ever moves from pending to ready, once per process. Hosts that
//! run no startup recovery (every test fixture, inert hosts) build it ready.

use std::sync::{Arc, Condvar, Mutex};
use tokio::sync::watch;

#[derive(Clone)]
pub struct StartupReadiness {
    inner: Arc<Inner>,
}

struct Inner {
    ready: watch::Sender<bool>,
    workspace_store_failure: std::sync::OnceLock<String>,
    /// Blocking-pool waiters (admission promotion runs off the async runtime,
    /// sometimes on a thread with no runtime at all) park here rather than on
    /// the watch channel.
    blocking: Mutex<()>,
    opened: Condvar,
}

impl Default for StartupReadiness {
    fn default() -> Self {
        Self::ready()
    }
}

impl std::fmt::Debug for StartupReadiness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartupReadiness")
            .field("ready", &self.is_ready())
            .finish()
    }
}

impl StartupReadiness {
    fn with(ready: bool) -> Self {
        Self {
            inner: Arc::new(Inner {
                ready: watch::Sender::new(ready),
                workspace_store_failure: std::sync::OnceLock::new(),
                blocking: Mutex::new(()),
                opened: Condvar::new(),
            }),
        }
    }

    /// A latch for a host whose startup recovery has not finished.
    pub fn pending() -> Self {
        Self::with(false)
    }

    /// A latch for a host with no startup recovery to wait on.
    pub fn ready() -> Self {
        Self::with(true)
    }

    /// Open the latch. Returns `true` only for the call that opened it.
    pub fn mark_ready(&self) -> bool {
        let opened = !self.inner.ready.send_replace(true);
        // Taking the lock orders this wake after any blocking waiter's check of
        // the flag, so a waiter that read `false` is already parked on the
        // condvar and receives it.
        drop(
            self.inner
                .blocking
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        self.inner.opened.notify_all();
        opened
    }

    pub fn record_workspace_store_failure(&self, failure: String) {
        let _ = self.inner.workspace_store_failure.set(failure);
    }

    pub(crate) fn workspace_store_failure(&self, project_id: &str) -> Option<&str> {
        if project_id != "workspace" {
            return None;
        }
        self.inner.workspace_store_failure.get().map(String::as_str)
    }

    pub fn is_ready(&self) -> bool {
        *self.inner.ready.borrow()
    }

    /// Resolve once the latch is open.
    pub async fn wait_ready(&self) {
        let mut receiver = self.inner.ready.subscribe();
        // The sender lives in `inner`, which `self` keeps alive, so the channel
        // cannot close under this wait.
        let _ = receiver.wait_for(|ready| *ready).await;
    }

    /// Block the calling thread until the latch is open. For the blocking pool
    /// and plain OS threads only, never an async worker.
    pub fn wait_ready_blocking(&self) {
        let mut guard = self
            .inner
            .blocking
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !self.is_ready() {
            guard = self
                .inner
                .opened
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn marking_ready_opens_the_latch_once_for_every_clone() {
        let latch = StartupReadiness::pending();
        let clone = latch.clone();
        assert!(clone.mark_ready());
        assert!(latch.is_ready());
        assert!(!latch.mark_ready(), "only the opening call reports it");
    }

    #[tokio::test]
    async fn waiters_resolve_whether_they_subscribed_before_or_after_the_flip() {
        let latch = StartupReadiness::pending();
        let early = cairn_common::task::spawn({
            let latch = latch.clone();
            async move { latch.wait_ready().await }
        });
        tokio::task::yield_now().await;
        assert!(!early.is_finished());
        latch.mark_ready();
        tokio::time::timeout(Duration::from_secs(5), early)
            .await
            .expect("an early waiter resolves on the flip")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), latch.wait_ready())
            .await
            .expect("a late waiter resolves at once");
    }

    #[test]
    fn a_blocking_waiter_wakes_on_the_flip() {
        let latch = StartupReadiness::pending();
        let (tx, rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn({
            let latch = latch.clone();
            move || {
                latch.wait_ready_blocking();
                tx.send(()).unwrap();
            }
        });
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        latch.mark_ready();
        rx.recv_timeout(Duration::from_secs(5))
            .expect("the blocking waiter wakes");
        waiter.join().unwrap();
        latch.wait_ready_blocking();
    }
}
