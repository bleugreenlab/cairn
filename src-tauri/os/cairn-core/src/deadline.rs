//! One absolute budget shared across async bounds and synchronous provider guards.
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

#[derive(Debug, thiserror::Error)]
#[error("deadline elapsed")]
pub struct Elapsed;

#[derive(Clone)]
pub struct Deadline {
    pub at: Instant,
    source: Source,
}
#[derive(Clone)]
enum Source {
    Clock,
    Injected {
        state: Arc<InjectedExpiry>,
        remaining: Duration,
    },
}
struct InjectedExpiry {
    fired: AtomicBool,
    notify: tokio::sync::Notify,
}
/// Fires every bound derived from one injected deadline.
pub struct DeadlineTrigger(Arc<InjectedExpiry>);
impl DeadlineTrigger {
    pub fn fire(self) {
        self.0.fired.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
    }
}
impl From<Instant> for Deadline {
    fn from(at: Instant) -> Self {
        Self {
            at,
            source: Source::Clock,
        }
    }
}
impl Deadline {
    pub fn injected(at: Instant, remaining: Duration) -> (Self, DeadlineTrigger) {
        let state = Arc::new(InjectedExpiry {
            fired: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        });
        (
            Self {
                at,
                source: Source::Injected {
                    state: state.clone(),
                    remaining,
                },
            },
            DeadlineTrigger(state),
        )
    }
    /// Clock bounds cannot extend the budget. Injected bounds fire together and
    /// retain their provider clamp, without reintroducing a wall-clock expiry.
    pub fn earlier(&self, at: Instant) -> Self {
        Self {
            at: match self.source {
                Source::Clock => self.at.min(at),
                Source::Injected { .. } => self.at,
            },
            source: self.source.clone(),
        }
    }
    pub fn expired(&self) -> bool {
        match &self.source {
            Source::Clock => Instant::now() >= self.at,
            Source::Injected { state, .. } => state.fired.load(Ordering::SeqCst),
        }
    }
    pub fn remaining(&self) -> Option<Duration> {
        match &self.source {
            Source::Clock => self
                .at
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero()),
            Source::Injected { state, remaining } => {
                (!state.fired.load(Ordering::SeqCst)).then_some(*remaining)
            }
        }
    }
    async fn elapsed(self) {
        match self.source {
            Source::Clock => tokio::time::sleep_until(self.at.into()).await,
            Source::Injected { state, .. } => {
                let notified = state.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !state.fired.load(Ordering::SeqCst) {
                    notified.await;
                }
            }
        }
    }
    pub fn timeout<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = Result<F::Output, Elapsed>> {
        let deadline = self.clone();
        // Box before the async frame so large write futures aren't captured twice.
        let mut future = Box::pin(future);
        async move {
            // Like Tokio's timeout, poll the operation before checking expiry.
            tokio::select! {
                biased;
                result = &mut future => Ok(result),
                _ = deadline.elapsed() => Err(Elapsed),
            }
        }
    }
}
