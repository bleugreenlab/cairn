use cairn_core::runs::batches::occupancy::testing::*;
use cairn_core::runs::batches::occupancy::*;
use std::time::Duration;

fn tenant(claim: HomeClaim) -> Tenancy {
    match claim {
        HomeClaim::Tenant(tenancy) => tenancy,
        other => panic!("expected the home, got {other:?}"),
    }
}

#[tokio::test]
async fn an_occupied_home_sends_a_commitless_batch_elsewhere_and_holds_a_committing_one() {
    let first = tenant(claim("job-rule", "batch-1", "cairn:~/batches/1", true));
    first.located("bgsrv-mac");
    let expected = Occupant {
        request_id: "batch-1".into(),
        handle: "cairn:~/batches/1".into(),
        executor_id: Some("bgsrv-mac".into()),
    };
    match claim("job-rule", "batch-2", "cairn:~/batches/2", false) {
        HomeClaim::Elsewhere(occupant) => assert_eq!(occupant, expected),
        other => panic!("a commitless batch never waits: {other:?}"),
    }
    match claim("job-rule", "batch-3", "cairn:~/batches/3", true) {
        HomeClaim::Wait(occupant) => assert_eq!(occupant, expected),
        other => panic!("a committing batch waits for the tree: {other:?}"),
    }
    let other_job = tenant(claim("job-other", "batch-x", "cairn:~/batches/x", true));

    let waiter = cairn_common::task::spawn(async {
        loop {
            match claim("job-rule", "batch-3", "cairn:~/batches/3", true) {
                HomeClaim::Tenant(tenancy) => return tenancy,
                _ => vacancy("job-rule", "batch-3", Duration::from_secs(30)).await,
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "it waits while batch 1 runs");
    drop(first);
    let third = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("the waiter is woken when the home is vacated")
        .unwrap();
    assert_eq!(occupant("job-rule").unwrap().request_id, "batch-3");
    drop(third);
    assert_eq!(occupant("job-rule"), None);
    drop(other_job);
}

#[test]
fn only_a_deferred_matching_tenancy_runs_its_release_callback() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let calls = Arc::new(AtomicUsize::new(0));
    let mark = calls.clone();
    let tenancy = tenant(claim("job-refresh", "batch-1", "cairn:~/batches/1", false))
        .refresh_on_release(move || {
            mark.fetch_add(1, Ordering::SeqCst);
        });
    assert_eq!(
        defer_terminal_refresh("job-refresh").unwrap().request_id,
        "batch-1"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(tenancy);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(defer_terminal_refresh("job-refresh").is_none());

    let mark = calls.clone();
    let tenancy = tenant(claim("job-refresh", "batch-2", "cairn:~/batches/2", false))
        .refresh_on_release(move || {
            mark.fetch_add(1, Ordering::SeqCst);
        });
    drop(tenancy);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "no deferred lease, no refresh"
    );
}

#[test]
fn a_stale_tenancy_does_not_vacate_another_batchs_home() {
    let first = tenant(claim("job-stale", "batch-1", "cairn:~/batches/1", false))
        .refresh_on_release(|| panic!("a stale tenancy must not refresh"));
    defer_terminal_refresh("job-stale");
    set_occupant(
        "job-stale",
        Occupant {
            request_id: "batch-2".into(),
            handle: "cairn:~/batches/2".into(),
            executor_id: None,
        },
    );
    drop(first);
    assert_eq!(occupant("job-stale").unwrap().request_id, "batch-2");
    forget("job-stale");
}

#[test]
fn a_terminal_refusal_names_the_busy_batch_by_its_number() {
    let occupant = Occupant {
        request_id: "5f0c2a8e-9d1b-4c3e-8a7f-1b2c3d4e5f60".into(),
        handle: "cairn:~/batches/2".into(),
        executor_id: None,
    };
    let text = terminal_refusal("dev", &occupant);
    assert!(text.contains("running batch `cairn:~/batches/2`"), "{text}");
    assert!(!text.contains(&occupant.request_id), "{text}");
}
