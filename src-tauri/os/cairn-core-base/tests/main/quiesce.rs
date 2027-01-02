use cairn_core_base::quiesce::{QuiesceGate, MOVE_REFUSAL, QUIESCE_REFUSAL};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
