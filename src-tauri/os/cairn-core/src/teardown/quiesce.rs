use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const QUIESCE_REFUSAL: &str = "Cairn is being reset by its operator";
pub const MOVE_REFUSAL: &str = "This Cairn is quiet while its installation moves to another machine. Finish the move or abandon it to use Cairn here again";

type ReopenHook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub struct QuiesceGate {
    closed: AtomicBool,
    sealed: AtomicBool,
    moving: AtomicBool,
    in_flight: AtomicUsize,
    idle: tokio::sync::Notify,
}

pub struct InFlight {
    gate: Arc<QuiesceGate>,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.gate.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.gate.idle.notify_waiters();
        }
    }
}

impl QuiesceGate {
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn is_sealed(&self) -> bool {
        self.sealed.load(Ordering::Acquire)
    }

    pub fn is_moving(&self) -> bool {
        self.moving.load(Ordering::Acquire)
    }

    pub fn refusal(&self) -> &'static str {
        if self.is_moving() {
            MOVE_REFUSAL
        } else {
            QUIESCE_REFUSAL
        }
    }

    pub fn refuse(&self) -> Result<(), &'static str> {
        if self.is_closed() {
            Err(self.refusal())
        } else {
            Ok(())
        }
    }

    pub fn admit(self: &Arc<Self>) -> Option<InFlight> {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        let admitted = InFlight { gate: self.clone() };
        if self.is_closed() {
            return None;
        }
        Some(admitted)
    }

    pub fn close(self: &Arc<Self>) -> Option<QuiesceGuard> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(QuiesceGuard {
            gate: self.clone(),
            committed: false,
            reopen: Mutex::new(Vec::new()),
        })
    }

    pub fn seal(&self) {
        self.closed.store(true, Ordering::Release);
        self.sealed.store(true, Ordering::Release);
    }

    pub fn seal_as_moving(&self) {
        self.moving.store(true, Ordering::Release);
        self.seal();
    }

    pub async fn drain(&self, bound: Duration) -> bool {
        tokio::time::timeout(bound, async {
            loop {
                let idle = self.idle.notified();
                if self.in_flight.load(Ordering::Acquire) == 0 {
                    return;
                }
                idle.await;
            }
        })
        .await
        .is_ok()
    }
}

pub struct QuiesceGuard {
    gate: Arc<QuiesceGate>,
    committed: bool,
    reopen: Mutex<Vec<ReopenHook>>,
}

impl QuiesceGuard {
    pub fn on_reopen(&self, hook: impl FnOnce() + Send + 'static) {
        self.reopen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Box::new(hook));
    }

    pub fn commit(mut self) {
        self.committed = true;
        self.gate.seal();
    }
}

impl Drop for QuiesceGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let hooks = std::mem::take(
            &mut *self
                .reopen
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for hook in hooks.into_iter().rev() {
            hook();
        }
        self.gate.closed.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_dropped_guard_reopens_and_a_committed_one_seals() {
        let gate = Arc::new(QuiesceGate::default());
        let reopened = Arc::new(AtomicBool::new(false));
        {
            let guard = gate.close().unwrap();
            assert!(gate.close().is_none());
            let flag = reopened.clone();
            guard.on_reopen(move || flag.store(true, Ordering::SeqCst));
            assert!(gate.admit().is_none());
            assert_eq!(gate.refuse(), Err(QUIESCE_REFUSAL));
        }
        assert!(reopened.load(Ordering::SeqCst));
        assert!(gate.admit().is_some());
        gate.close().unwrap().commit();
        assert!(gate.is_sealed() && gate.admit().is_none());
    }

    #[test]
    fn a_gate_sealed_for_a_move_says_so() {
        let gate = Arc::new(QuiesceGate::default());
        gate.seal_as_moving();
        assert!(gate.is_sealed() && gate.is_moving());
        assert_eq!(gate.refuse(), Err(MOVE_REFUSAL));
        assert!(gate.admit().is_none());
    }

    #[tokio::test]
    async fn drain_waits_for_admitted_work_and_is_bounded() {
        let gate = Arc::new(QuiesceGate::default());
        let pass = gate.admit().unwrap();
        let _guard = gate.close().unwrap();
        assert!(!gate.drain(Duration::from_millis(20)).await);
        let waiter = {
            let gate = gate.clone();
            cairn_common::task::spawn(async move { gate.drain(Duration::from_secs(5)).await })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(pass);
        assert!(waiter.await.unwrap());
    }
}
