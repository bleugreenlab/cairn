use cairn_core::internal::orchestrator::startup_readiness::StartupReadiness;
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
