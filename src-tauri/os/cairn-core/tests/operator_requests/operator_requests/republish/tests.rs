use cairn_core::operator_requests::republish::*;
use std::time::Duration;
use tokio::time::Instant;

#[test]
fn a_burst_runs_the_leading_signal_and_one_trailing_run() {
    let start = Instant::now();
    let mut coalescer = Coalescer::default();
    let mut runs = Vec::new();
    for flap in 0..50u64 {
        let at = start + Duration::from_millis(flap * 20);
        if coalescer.signal("r", at) {
            runs.push(at);
        }
        runs.extend(coalescer.take_due(at).into_iter().map(|_| at));
    }
    let last_flap = start + Duration::from_millis(49 * 20);
    assert_eq!(
        runs,
        vec![start],
        "only the leading flap ran inside the burst"
    );
    let due = coalescer.next_due().expect("a trailing run is due");
    assert_eq!(due, start + INTERVAL);
    assert!(due > last_flap);
    assert_eq!(coalescer.take_due(due), vec!["r".to_string()]);
    runs.push(due);
    assert!(runs.len() <= 2);
    assert_eq!(runs.iter().filter(|at| **at > last_flap).count(), 1);
    assert_eq!(coalescer.next_due(), None);
    assert!(coalescer.take_due(due + INTERVAL).is_empty());
    assert!(coalescer.signal("r", due + INTERVAL * 2));
}
