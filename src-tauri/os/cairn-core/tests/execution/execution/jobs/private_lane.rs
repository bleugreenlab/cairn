use cairn_core::execution::jobs::PrivateLaneLedger;

#[test]
fn concurrent_triggers_on_a_lane_run_one_pass_and_exactly_one_more() {
    let flight = PrivateLaneLedger::default();
    let mut pass = flight
        .enter_pass("w", "lane")
        .expect("the first trigger runs");
    for _ in 0..10 {
        assert!(flight.enter_pass("w", "lane").is_none());
    }
    let other = flight
        .enter_pass("w", "other")
        .expect("lanes are independent");
    let call = flight
        .enter_pass("calls", "lane")
        .expect("workspaces are independent");
    drop((other, call));
    assert!(
        pass.again_for_test(),
        "triggers during the pass earn one more run"
    );
    assert!(!pass.again_for_test(), "and only one");
    assert!(
        flight.enter_pass("w", "lane").is_some(),
        "the ended pass freed the lane"
    );
}

#[test]
fn a_dropped_pass_frees_its_lane() {
    let flight = PrivateLaneLedger::default();
    let pass = flight.enter_pass("w", "lane").unwrap();
    assert!(flight.enter_pass("w", "lane").is_none());
    drop(pass);
    assert!(flight.enter_pass("w", "lane").is_some());
}

#[test]
fn a_trigger_racing_the_end_of_a_pass_is_never_lost() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    for _ in 0..2_000 {
        let flight = Arc::new(PrivateLaneLedger::default());
        let served = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(2));
        let mut pass = flight.enter_pass("w", "lane").unwrap();
        let trigger = {
            let (flight, served, barrier) = (flight.clone(), served.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                if let Some(mut own) = flight.enter_pass("w", "lane") {
                    served.fetch_add(1, Ordering::SeqCst);
                    while own.again_for_test() {}
                }
            })
        };
        barrier.wait();
        while pass.again_for_test() {
            served.fetch_add(1, Ordering::SeqCst);
        }
        trigger.join().unwrap();
        assert_eq!(
            served.load(Ordering::SeqCst),
            1,
            "the trigger was served once"
        );
    }
}
