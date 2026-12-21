use std::sync::{Arc, Condvar, Mutex};
use tokio::sync::watch;

#[derive(Clone)]
pub struct StartupReadiness {
    inner: Arc<Inner>,
}

struct Inner {
    ready: watch::Sender<bool>,
    workspace_store_failure: std::sync::OnceLock<String>,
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

    pub fn pending() -> Self {
        Self::with(false)
    }

    pub fn ready() -> Self {
        Self::with(true)
    }

    pub fn mark_ready(&self) -> bool {
        let opened = !self.inner.ready.send_replace(true);
        // WHY: taking the lock orders this wake after any blocking waiter's check of
        // the flag, so a waiter that read `false` is already parked on the condvar.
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

    pub async fn wait_ready(&self) {
        let mut receiver = self.inner.ready.subscribe();
        let _ = receiver.wait_for(|ready| *ready).await;
    }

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
