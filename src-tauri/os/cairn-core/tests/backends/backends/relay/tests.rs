use cairn_core::internal::backends::relay::*;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

#[test]
fn a_failed_wait_is_told_apart_by_cancel_then_budget() {
    let mut heard = |_: &str| {};
    let cancel = Arc::new(AtomicBool::new(false));
    let wait = RelayWait {
        budget: Duration::from_secs(60),
        cancel: cancel.clone(),
        waiting: &mut heard,
    };
    let now = Instant::now();
    assert!(matches!(
        RelayRefusal::of_wait("did not load".into(), &wait, now),
        RelayRefusal::Unavailable(_)
    ));
    let long_ago = now - Duration::from_secs(61);
    assert!(matches!(
        RelayRefusal::of_wait("stays queued".into(), &wait, long_ago),
        RelayRefusal::WaitExpired(_)
    ));
    cancel.store(true, Ordering::Relaxed);
    assert!(matches!(
        RelayRefusal::of_wait("stopped waiting".into(), &wait, long_ago),
        RelayRefusal::Cancelled(_)
    ));
}
