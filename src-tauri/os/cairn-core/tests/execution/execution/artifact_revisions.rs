use std::time::{Duration, Instant};

use cairn_core::execution::artifact_revisions::testing::{note_write, take_if_settled};
use cairn_core::execution::artifact_revisions::{
    fenced, ArtifactKey, RevisionDeliveries, MAX_COALESCE,
};

fn key() -> ArtifactKey {
    ArtifactKey {
        producer_job_id: "j-planner".to_string(),
        output_name: "plan".to_string(),
    }
}

#[test]
fn a_burst_of_writes_settles_once_after_the_last_goes_quiet() {
    let deliveries = RevisionDeliveries::new(Duration::from_secs(15));
    let t0 = Instant::now();
    assert!(note_write(&deliveries, &key(), "thread", t0));
    for offset in [3, 6, 9, 12] {
        assert!(
            !note_write(
                &deliveries,
                &key(),
                "thread",
                t0 + Duration::from_secs(offset)
            ),
            "a write inside an open burst starts no second waiter"
        );
    }
    assert_eq!(
        take_if_settled(&deliveries, &key(), t0 + Duration::from_secs(15)),
        Err(Duration::from_secs(12))
    );
    assert_eq!(
        take_if_settled(&deliveries, &key(), t0 + Duration::from_secs(27)),
        Ok(vec!["thread".to_string()])
    );
    assert!(note_write(
        &deliveries,
        &key(),
        "thread",
        t0 + Duration::from_secs(40)
    ));
}

#[test]
fn a_burst_that_never_goes_quiet_still_settles_at_the_cap() {
    let deliveries = RevisionDeliveries::new(Duration::from_secs(15));
    let t0 = Instant::now();
    note_write(&deliveries, &key(), "a", t0);
    let mut t = t0;
    while t < t0 + MAX_COALESCE {
        t += Duration::from_secs(10);
        note_write(&deliveries, &key(), "b", t);
    }
    assert_eq!(
        take_if_settled(&deliveries, &key(), t0 + MAX_COALESCE),
        Ok(vec!["a".to_string(), "b".to_string()])
    );
}

#[test]
fn a_fence_outlasts_any_fence_inside_the_body() {
    let body = "before\n````rust\ncode\n````\nafter";
    let fenced = fenced("diff", body);
    assert!(fenced.starts_with("`````diff\n"), "{fenced}");
}
