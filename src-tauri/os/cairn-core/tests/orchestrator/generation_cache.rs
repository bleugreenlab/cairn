use cairn_core::internal::orchestrator::generation_cache::*;
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::services::EventEmitter;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Barrier;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_burst_computes_once() {
    let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
    let computations = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(16));

    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = cache.clone();
        let computations = computations.clone();
        let barrier = barrier.clone();
        readers.push(cairn_common::task::spawn(async move {
            barrier.wait().await;
            cache
                .get_or_compute("k", || {
                    let computations = computations.clone();
                    async move {
                        computations.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        Some(7u64)
                    }
                })
                .await
        }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Some(7));
    }

    assert_eq!(computations.load(Ordering::SeqCst), 1);
    let counters = cache.counters();
    assert_eq!(counters.misses, 1, "exactly one reader did the work");
    assert_eq!(
        counters.hits + counters.coalesced,
        15,
        "every other reader was served without computing"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_warm_read_computes_nothing() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    let computations = AtomicUsize::new(0);
    let compute = || async {
        computations.fetch_add(1, Ordering::SeqCst);
        Some(1u64)
    };

    assert_eq!(cache.get_or_compute("k", compute).await, Some(1));
    for _ in 0..10 {
        assert_eq!(cache.get_or_compute("k", compute).await, Some(1));
    }
    assert_eq!(computations.load(Ordering::SeqCst), 1);
    assert_eq!(cache.counters().hits, 10);
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_computation_is_retried_rather_than_cached() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    let attempts = AtomicUsize::new(0);
    let compute = || async {
        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
        if attempt == 0 {
            None
        } else {
            Some(5u64)
        }
    };

    assert_eq!(cache.get_or_compute("k", compute).await, None);
    assert_eq!(cache.get_or_compute("k", compute).await, Some(5));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_burst_of_explicit_refreshes_computes_once() {
    let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
    let computations = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(16));

    let demanded_at = Instant::now();
    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = cache.clone();
        let computations = computations.clone();
        let barrier = barrier.clone();
        readers.push(cairn_common::task::spawn(async move {
            barrier.wait().await;
            cache
                .refresh_or_compute("k", demanded_at, || {
                    computations.fetch_add(1, Ordering::SeqCst);
                    async { Some(1u64) }
                })
                .await
        }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Some(1));
    }

    assert_eq!(
        computations.load(Ordering::SeqCst),
        1,
        "one cold explicit burst must compute once"
    );
    let counters = cache.counters();
    assert_eq!(counters.misses, 1);
    assert_eq!(counters.hits + counters.coalesced, 15);
    assert_eq!(counters.invalidated_during_compute, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_refresh_demands_advances_the_generation_once() {
    let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
    let computations = Arc::new(AtomicUsize::new(0));

    cache
        .get_or_compute("k", || async { Some(1u64) })
        .await
        .unwrap();
    let warm_generation = cache.generation("k");

    let demanded_at = Instant::now();
    let barrier = Arc::new(Barrier::new(16));
    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = cache.clone();
        let computations = computations.clone();
        let barrier = barrier.clone();
        readers.push(cairn_common::task::spawn(async move {
            barrier.wait().await;
            cache
                .refresh_or_compute("k", demanded_at, || {
                    let computations = computations.clone();
                    async move {
                        computations.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        Some(2u64)
                    }
                })
                .await
        }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Some(2));
    }

    assert_eq!(
        computations.load(Ordering::SeqCst),
        1,
        "sixteen simultaneous refresh demands must produce one refresh"
    );
    assert_eq!(
        cache.generation("k"),
        warm_generation + 1,
        "one caller wins the advance; the rest join the flight it created"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_reads_compute_once_per_window() {
    let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
    let computations = Arc::new(AtomicUsize::new(0));
    let window = Duration::from_millis(200);
    let burst = move |cache: Arc<GenerationCache<u64>>, computations: Arc<AtomicUsize>| async move {
        let barrier = Arc::new(Barrier::new(16));
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let computations = computations.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                cache
                    .get_or_compute_within("k", window, || {
                        let computations = computations.clone();
                        async move {
                            let n = computations.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            Some(n as u64)
                        }
                    })
                    .await
            }));
        }
        let mut values = Vec::new();
        for reader in readers {
            values.push(reader.await.unwrap());
        }
        values
    };

    let first = burst(cache.clone(), computations.clone()).await;
    assert!(first.iter().all(|value| *value == Some(0)));
    assert_eq!(
        computations.load(Ordering::SeqCst),
        1,
        "one computation for the burst"
    );

    let inside = burst(cache.clone(), computations.clone()).await;
    assert!(
        inside.iter().all(|value| *value == Some(0)),
        "inside the window: hits"
    );
    assert_eq!(computations.load(Ordering::SeqCst), 1);

    tokio::time::sleep(window + Duration::from_millis(20)).await;
    let after = burst(cache.clone(), computations.clone()).await;
    assert!(
        after.iter().all(|value| *value == Some(1)),
        "past the window: fresh"
    );
    assert_eq!(
        computations.load(Ordering::SeqCst),
        2,
        "an expired window costs one recomputation, not one per observer"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_reads_honor_invalidation() {
    let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
    let value = Arc::new(AtomicU64::new(1));
    let entered = Arc::new(Barrier::new(2));
    let window = Duration::from_secs(60);

    let reader = {
        let cache = cache.clone();
        let value = value.clone();
        let entered = entered.clone();
        cairn_common::task::spawn(async move {
            cache
                .get_or_compute_within("k", window, || {
                    let value = value.clone();
                    let entered = entered.clone();
                    async move {
                        let observed = value.load(Ordering::SeqCst);
                        if observed == 1 {
                            entered.wait().await;
                            tokio::time::sleep(Duration::from_millis(30)).await;
                        }
                        Some(observed)
                    }
                })
                .await
        })
    };
    entered.wait().await;
    value.store(2, Ordering::SeqCst);
    cache.invalidate("k", "test");
    assert_eq!(
        reader.await.unwrap(),
        Some(2),
        "the stale flight is not published"
    );
    assert_eq!(cache.counters().invalidated_during_compute, 1);

    value.store(3, Ordering::SeqCst);
    cache.invalidate("k", "settlement");
    let read = cache
        .get_or_compute_within("k", window, || {
            let value = value.clone();
            async move { Some(value.load(Ordering::SeqCst)) }
        })
        .await;
    assert_eq!(
        read,
        Some(3),
        "an invalidation does not wait out the window"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_demand_is_answered_by_whatever_settled_after_it_was_made() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    let computations = AtomicUsize::new(0);

    cache
        .get_or_compute("k", || async { Some(1u64) })
        .await
        .unwrap();
    let refresh = || async {
        let earlier = computations.fetch_add(1, Ordering::SeqCst) as u64;
        Some(2 + earlier)
    };

    let burst = Instant::now();
    assert_eq!(cache.refresh_or_compute("k", burst, refresh).await, Some(2));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        cache.refresh_or_compute("k", burst, refresh).await,
        Some(2),
        "a late member of the burst consumes the burst's refresh"
    );
    assert_eq!(computations.load(Ordering::SeqCst), 1);

    let later = Instant::now();
    assert_eq!(
        cache.refresh_or_compute("k", later, refresh).await,
        Some(3),
        "a demand made after the refresh settled starts a distinct refresh"
    );
    assert_eq!(computations.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_at_freshness_rollover_recomputes_once() {
    let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
    let computations = Arc::new(AtomicUsize::new(0));

    cache
        .get_or_compute("k", || async { Some(1u64) })
        .await
        .unwrap();
    let warm_generation = cache.generation("k");

    let barrier = Arc::new(Barrier::new(16));
    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = cache.clone();
        let computations = computations.clone();
        let barrier = barrier.clone();
        readers.push(cairn_common::task::spawn(async move {
            barrier.wait().await;
            cache.invalidate_stale("k", "freshness-window-elapsed", |value| *value == 1);
            cache
                .get_or_compute("k", || {
                    let computations = computations.clone();
                    async move {
                        computations.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        Some(2u64)
                    }
                })
                .await
        }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Some(2));
    }

    assert_eq!(
        computations.load(Ordering::SeqCst),
        1,
        "a window elapsing must cost one recomputation, not one per reader"
    );
    assert_eq!(cache.generation("k"), warm_generation + 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_computed_line_breaks_its_invalidations_down_by_reason() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    let compute = || async { Some(1u64) };
    cache.get_or_compute("k", compute).await;
    for reason in ["project-check-result", "project-check-result", "settlement"] {
        cache.invalidate("k", reason);
    }
    cache.invalidate("other", "settlement");
    let reasons = cache.state.lock().unwrap().invalidations_since_compute["k"].clone();
    assert_eq!(
        invalidation_breakdown(&reasons),
        "invalidations=3 reasons=project-check-result:2,settlement:1"
    );
    assert_eq!(
        invalidation_breakdown(&BTreeMap::new()),
        "invalidations=0 reasons=none"
    );

    cache.get_or_compute("k", compute).await;
    assert_eq!(cache.counters().misses, 2);
    let state = cache.state.lock().unwrap();
    assert!(!state.invalidations_since_compute.contains_key("k"));
    assert_eq!(state.invalidations_since_compute["other"]["settlement"], 1);
}

#[tokio::test(flavor = "current_thread")]
async fn idle_keys_are_evicted_unless_a_reader_holds_them() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    let computations = AtomicUsize::new(0);
    let compute = || async {
        computations.fetch_add(1, Ordering::SeqCst);
        Some(1u64)
    };
    cache.get_or_compute("cold", compute).await;
    cache.get_or_compute("held", compute).await;
    let held_generation = cache.generation("held");
    let held_cell = cache
        .state
        .lock()
        .unwrap()
        .cells
        .get(&("held".to_string(), held_generation))
        .cloned()
        .unwrap();

    cache.sweep_at(Instant::now());
    assert_ne!(cache.generation("cold"), 0, "recently read keys stay");

    let later = Instant::now() + IDLE_EVICTION + Duration::from_secs(1);
    cache.sweep_at(later);
    assert_eq!(cache.generation("cold"), 0, "the idle key is gone");
    assert_eq!(
        cache.generation("held"),
        held_generation,
        "a held key stays"
    );

    drop(held_cell);
    cache.sweep_at(later);
    assert_eq!(cache.generation("held"), 0);

    assert_eq!(cache.get_or_compute("held", compute).await, Some(1));
    assert_ne!(cache.generation("held"), held_generation);
    assert_eq!(computations.load(Ordering::SeqCst), 3);
}

#[tokio::test(flavor = "current_thread")]
async fn a_fresh_value_is_not_invalidated_by_the_freshness_check() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    cache
        .get_or_compute("k", || async { Some(1u64) })
        .await
        .unwrap();
    let generation = cache.generation("k");

    assert!(!cache.invalidate_stale("k", "test", |_| false));
    assert_eq!(cache.generation("k"), generation);
    assert!(!cache.invalidate_stale("other", "test", |_| true));
}

#[tokio::test(flavor = "current_thread")]
async fn invalidation_is_scoped_to_its_key() {
    let cache: GenerationCache<u64> = GenerationCache::new("test");
    let computations = AtomicUsize::new(0);
    let compute = || async {
        computations.fetch_add(1, Ordering::SeqCst);
        Some(1u64)
    };

    cache.get_or_compute("a", compute).await;
    cache.get_or_compute("b", compute).await;
    assert_eq!(computations.load(Ordering::SeqCst), 2);

    cache.invalidate("a", "test");
    cache.get_or_compute("b", compute).await;
    assert_eq!(
        computations.load(Ordering::SeqCst),
        2,
        "the untouched key stayed warm"
    );
    cache.get_or_compute("a", compute).await;
    assert_eq!(computations.load(Ordering::SeqCst), 3);
}

#[test]
fn invalidations_within_an_interval_are_one_summary() {
    let mut tally = ActivityTally::default();
    let start = Instant::now();
    for n in 0..1_000u32 {
        let at = start + Duration::from_millis(u64::from(n) * 50);
        assert_eq!(
            tally.record(
                Activity::Invalidated {
                    key: "job",
                    reason: "pending-delivery-input",
                    table: Some("messages"),
                },
                at,
            ),
            None,
            "invalidation {n} is inside the interval"
        );
    }
    tally.record(Activity::Rebuilt, start + Duration::from_secs(10));
    let summary = tally
        .record(
            Activity::Invalidated {
                key: "other",
                reason: "pending-delivery-carrier",
                table: None,
            },
            start + ACTIVITY_SUMMARY_INTERVAL,
        )
        .expect("the first activity past the interval closes it");
    assert_eq!(
        summary,
        "interval_s=60 invalidations=1001 keys=2 \
             by_reason=pending-delivery-carrier:1,pending-delivery-input:1000 \
             by_table=messages:1000 reads=none rebuilds=1"
    );
    assert_eq!(
        tally.record(Activity::Read("hit"), start + ACTIVITY_SUMMARY_INTERVAL),
        None,
        "and the next activity opens a fresh window"
    );
}

#[test]
fn the_summary_tallies_tables_and_reads() {
    let mut tally = ActivityTally::default();
    let start = Instant::now();
    tally.record(
        Activity::Invalidated {
            key: "proj",
            reason: "notification-input",
            table: Some("turns"),
        },
        start,
    );
    for served in [
        READ_SERVED_CLEAN,
        READ_SERVED_CLEAN,
        READ_SERVED_DIRTY,
        READ_WAITED,
    ] {
        tally.record(Activity::Read(served), start);
    }
    let summary = tally
        .record(Activity::Rebuilt, start + ACTIVITY_SUMMARY_INTERVAL)
        .unwrap();
    assert_eq!(
        summary,
        "interval_s=60 invalidations=1 keys=1 by_reason=notification-input:1 \
             by_table=turns:1 \
             reads=served-clean:2,served-dirty:1,waited:1 rebuilds=1"
    );
}

#[tokio::test(start_paused = true)]
async fn cadenced_reads_are_counted_by_how_they_were_served() {
    let c = cadenced(Duration::from_secs(30));
    c.cache.get("k").await.unwrap();
    c.cache.get("k").await.unwrap();
    c.cache.get("k").await.unwrap();
    c.cache.invalidate("k", "test");
    c.cache.get("k").await.unwrap();
    assert_eq!(
        c.cache.activity_reads(),
        BTreeMap::from([
            (READ_SERVED_CLEAN, 2),
            (READ_SERVED_DIRTY, 1),
            (READ_WAITED, 1),
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalidating_a_key_n_times_logs_at_most_one_summary() {
    let c = cadenced(Duration::from_secs(1));
    c.cache.get("k").await.unwrap();
    for _ in 0..500 {
        c.cache.invalidate("k", "test");
    }
    assert!(
        c.cache.activity_summaries() <= 1,
        "500 invalidations wrote {} summaries",
        c.cache.activity_summaries()
    );
    assert_eq!(
        c.cache.generation("k"),
        500,
        "every invalidation still counted"
    );
}

#[tokio::test(start_paused = true)]
async fn quiet_slots_are_forgotten_only_after_their_announcement() {
    let c = cadenced(Duration::from_secs(1));
    c.cache.get("quiet").await.unwrap();
    c.cache.settle("quiet").await;
    tokio::time::sleep(EVICTION_HORIZON + Duration::from_secs(1)).await;
    c.cache.get("recent").await.unwrap();
    c.cache.settle("recent").await;
    let announced = c.announced.lock().unwrap().len();

    c.cache.invalidate_matching("test", |_| true);
    assert_eq!(
        c.cache.slot_count(),
        2,
        "the quiet slot is owed its announcement"
    );
    assert_eq!(
        c.announced.lock().unwrap()[announced..],
        ["test:quiet".to_string()]
    );

    c.cache.invalidate_matching("test", |_| true);
    assert_eq!(c.cache.slot_count(), 1, "announced and unread: forgotten");
    assert_eq!(c.cache.generation("quiet"), 0);
    c.cache.settle("recent").await;
    assert_eq!(c.cache.published("recent"), Some(1), "the read slot stays");

    c.value.store(2, Ordering::SeqCst);
    assert_eq!(
        c.cache.get("quiet").await,
        Ok(2),
        "a returning reader waits on a fresh build"
    );
}

struct Cadenced {
    cache: Arc<CadencedCache<u64>>,
    value: Arc<AtomicU64>,
    delay: Arc<AtomicU64>,
    announced: Arc<Mutex<Vec<String>>>,
}

fn cadenced(floor: Duration) -> Cadenced {
    let value = Arc::new(AtomicU64::new(1));
    let delay = Arc::new(AtomicU64::new(0));
    let announced = Arc::new(Mutex::new(Vec::new()));
    let cache = CadencedCache::new(
        "test",
        floor,
        rebuild_with({
            let value = value.clone();
            let delay = delay.clone();
            move |_key| {
                let observed = value.load(Ordering::SeqCst);
                let delay = Duration::from_millis(delay.load(Ordering::SeqCst));
                async move {
                    tokio::time::sleep(delay).await;
                    Ok(observed)
                }
            }
        }),
        recording(&announced, "test"),
    );
    Cadenced {
        cache,
        value,
        delay,
        announced,
    }
}

fn recording(log: &Arc<Mutex<Vec<String>>>, projection: &'static str) -> Announce {
    let log = log.clone();
    Arc::new(move |key: &str| log.lock().unwrap().push(format!("{projection}:{key}")))
}

#[tokio::test(start_paused = true)]
async fn a_write_stream_rebuilds_at_most_once_per_floor() {
    let floor = Duration::from_secs(2);
    let c = cadenced(floor);
    c.cache.get("k").await.unwrap();

    for n in 0..100u64 {
        c.value.store(n, Ordering::SeqCst);
        c.cache.invalidate("k", "test");
        tokio::time::sleep(Duration::from_millis(100)).await;
        c.cache.get("k").await.unwrap();
    }
    c.cache.settle("k").await;

    let rebuilds = c.cache.rebuilds();
    assert!(
        rebuilds <= 1 + 10 / 2 + 1,
        "one cold build plus at most one per floor, got {rebuilds}"
    );
    assert_eq!(
        c.cache.published("k"),
        Some(99),
        "and the last write is what ends up published"
    );
}

#[tokio::test(start_paused = true)]
async fn readers_during_a_rebuild_are_served_the_last_snapshot_at_once() {
    let floor = Duration::from_secs(2);
    let c = cadenced(floor);
    c.cache.get("k").await.unwrap();
    tokio::time::sleep(floor).await;

    c.delay.store(1_000, Ordering::SeqCst);
    c.value.store(2, Ordering::SeqCst);
    c.cache.invalidate("k", "test");
    tokio::task::yield_now().await;

    let started = tokio::time::Instant::now();
    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = c.cache.clone();
        readers.push(cairn_common::task::spawn(
            async move { cache.get("k").await },
        ));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Ok(1));
    }
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "no reader waited for the rebuild in flight"
    );

    c.cache.settle("k").await;
    assert_eq!(
        c.cache.rebuilds(),
        2,
        "the readers started no rebuild of their own"
    );
    assert_eq!(c.cache.published("k"), Some(2));
}

#[tokio::test(start_paused = true)]
async fn cold_readers_share_one_rebuild() {
    let c = cadenced(Duration::from_secs(2));
    c.delay.store(500, Ordering::SeqCst);
    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = c.cache.clone();
        readers.push(cairn_common::task::spawn(
            async move { cache.get("k").await },
        ));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Ok(1));
    }
    assert_eq!(c.cache.rebuilds(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_rebuild_that_spans_an_invalidation_is_published_and_followed() {
    let floor = Duration::from_secs(2);
    let c = cadenced(floor);
    c.cache.get("k").await.unwrap();
    tokio::time::sleep(floor).await;

    c.delay.store(1_000, Ordering::SeqCst);
    c.value.store(2, Ordering::SeqCst);
    c.cache.invalidate("k", "test");
    tokio::time::sleep(Duration::from_millis(500)).await;
    c.value.store(3, Ordering::SeqCst);
    c.cache.invalidate("k", "test");

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        c.cache.published("k"),
        Some(2),
        "the overtaken rebuild is published rather than retried"
    );
    let first_publish = tokio::time::Instant::now();

    c.cache.settle("k").await;
    assert_eq!(c.cache.published("k"), Some(3));
    assert_eq!(c.cache.rebuilds(), 3);
    assert!(first_publish.elapsed() <= floor + Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn only_a_changed_value_is_announced() {
    let c = cadenced(Duration::from_secs(2));
    c.cache.get("k").await.unwrap();
    assert_eq!(
        *c.announced.lock().unwrap(),
        vec!["test:k".to_string()],
        "the first value published is a change"
    );
    c.announced.lock().unwrap().clear();

    c.cache.invalidate("k", "test");
    c.cache.settle("k").await;
    assert_eq!(c.cache.rebuilds(), 2);
    assert!(c.announced.lock().unwrap().is_empty());

    c.value.store(2, Ordering::SeqCst);
    c.cache.invalidate("k", "test");
    c.cache.settle("k").await;
    assert_eq!(*c.announced.lock().unwrap(), vec!["test:k".to_string()]);
}

#[tokio::test(start_paused = true)]
async fn an_unread_key_is_not_rebuilt_and_announces_once_that_it_went_stale() {
    let c = cadenced(Duration::from_secs(2));
    c.cache.get("k").await.unwrap();
    c.announced.lock().unwrap().clear();
    tokio::time::sleep(READ_HORIZON + Duration::from_secs(1)).await;

    c.value.store(2, Ordering::SeqCst);
    for _ in 0..3 {
        c.cache.invalidate("k", "test");
    }
    c.cache.settle("k").await;
    assert_eq!(c.cache.rebuilds(), 1, "nothing rebuilt for nobody");
    assert_eq!(*c.announced.lock().unwrap(), vec!["test:k".to_string()]);

    c.delay.store(5_000, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    assert_eq!(c.cache.get("k").await, Ok(1), "served what is published");
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "without waiting a census"
    );
    c.cache.settle("k").await;
    assert_eq!(c.cache.published("k"), Some(2));
    assert_eq!(c.cache.rebuilds(), 2);
    assert_eq!(
        *c.announced.lock().unwrap(),
        vec!["test:k".to_string(), "test:k".to_string()],
        "once for going stale, once for the fresh answer"
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_rebuild_waits_its_own_duration_before_the_next() {
    let c = cadenced(Duration::from_secs(1));
    c.delay.store(4_000, Ordering::SeqCst);
    c.cache.get("k").await.unwrap();

    c.cache.invalidate("k", "test");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(c.cache.rebuilds(), 1, "not yet: the last rebuild took 4 s");
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(c.cache.rebuilds(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_from_a_thread_with_no_runtime_is_rebuilt_and_announced() {
    let c = cadenced(Duration::from_millis(10));
    c.cache.get("k").await.unwrap();
    c.cache.settle("k").await;
    c.announced.lock().unwrap().clear();

    c.value.store(2, Ordering::SeqCst);
    let cache = c.cache.clone();
    std::thread::spawn(move || cache.invalidate("k", "reader-thread"))
        .join()
        .unwrap();
    c.cache.settle("k").await;

    assert_eq!(c.cache.published("k"), Some(2));
    assert_eq!(*c.announced.lock().unwrap(), vec!["test:k".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_inside_a_short_lived_runtime_does_not_wedge_the_key() {
    let c = cadenced(Duration::from_millis(10));
    c.cache.get("k").await.unwrap();
    c.cache.settle("k").await;

    c.value.store(2, Ordering::SeqCst);
    let cache = c.cache.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async { cache.invalidate("k", "bridged-write") });
    })
    .join()
    .unwrap();
    c.cache.settle("k").await;
    assert_eq!(c.cache.published("k"), Some(2));

    c.value.store(3, Ordering::SeqCst);
    c.cache.invalidate("k", "later");
    c.cache.settle("k").await;
    assert_eq!(c.cache.published("k"), Some(3));
}

#[tokio::test(start_paused = true)]
async fn a_panicking_rebuild_hands_the_key_back() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let cache: Arc<CadencedCache<u64>> = CadencedCache::new(
        "test",
        Duration::from_secs(2),
        rebuild_with({
            let attempts = attempts.clone();
            move |_key| {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    assert!(attempt > 0, "the first rebuild panics");
                    Ok(5)
                }
            }
        }),
        Arc::new(|_key: &str| {}),
    );
    let first = cache.get("k").await;
    assert!(
        first.is_err(),
        "the waiting reader is released, got {first:?}"
    );
    assert_eq!(cache.get("k").await, Ok(5));
}

#[tokio::test(start_paused = true)]
async fn invalidate_now_skips_the_floor() {
    let c = cadenced(Duration::from_secs(30));
    c.cache.get("k").await.unwrap();
    c.cache.invalidate("k", "test");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(c.cache.rebuilds(), 1, "the write waits out the floor");

    c.value.store(2, Ordering::SeqCst);
    c.cache.invalidate_now("k", "thread-read-position");
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(c.cache.rebuilds(), 2);
    assert_eq!(c.cache.published("k"), Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_failed_rebuild_reaches_its_readers_and_is_not_published() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let cache: Arc<CadencedCache<u64>> = CadencedCache::new(
        "test",
        Duration::from_secs(2),
        rebuild_with({
            let attempts = attempts.clone();
            move |_key| {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    if attempt == 0 {
                        Err("transient".to_string())
                    } else {
                        Ok(5)
                    }
                }
            }
        }),
        Arc::new(|_key: &str| {}),
    );
    assert_eq!(cache.get("k").await, Err("transient".to_string()));
    assert_eq!(cache.published("k"), None);
    assert_eq!(cache.get("k").await, Ok(5));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_waiting_rebuild_does_not_keep_the_cache_alive() {
    let c = cadenced(Duration::from_secs(30));
    c.cache.get("k").await.unwrap();
    c.cache.invalidate("k", "test");
    let weak = Arc::downgrade(&c.cache);
    drop(c);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(weak.upgrade().is_none());
}

struct Sidebar {
    emitter: ProjectionInvalidatingEmitter,
    frames: Arc<CapturingEmitter>,
    pending: Arc<PendingDeliveriesCache>,
}

fn sidebar(floor: Duration) -> Sidebar {
    let announced = Arc::new(Mutex::new(Vec::new()));
    let pending = PendingDeliveriesCache::new(
        "test-pending",
        floor,
        rebuild_with(|_key| async { Ok(Arc::default()) }),
        recording(&announced, "pending_deliveries"),
    );
    let frames = Arc::new(CapturingEmitter::new());
    let emitter =
        ProjectionInvalidatingEmitter::new(frames.clone(), pending.clone(), Arc::default());
    Sidebar {
        emitter,
        frames,
        pending,
    }
}

impl Sidebar {
    fn emit(&self, payload: Value) {
        self.emitter.emit("db-change", payload).unwrap();
    }

    fn announcements(&self) -> Vec<String> {
        self.frames
            .events_named("db-change")
            .into_iter()
            .filter(|frame| frame["action"] == "published")
            .map(|frame| {
                format!(
                    "{}:{}",
                    frame["table"].as_str().unwrap_or_default(),
                    frame["projectId"].as_str().unwrap_or_default()
                )
            })
            .collect()
    }
}

#[tokio::test(start_paused = true)]
async fn a_delayed_invalidation_dirties_its_key_when_it_comes_due() {
    let s = sidebar(PENDING_DELIVERIES_FLOOR);
    s.pending.get("job").await.unwrap();
    let before = s.pending.generation("job");
    s.pending
        .invalidate_after("job", Duration::from_secs(31), "notice-expiry");

    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(s.pending.generation("job"), before, "not yet due");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(s.pending.generation("job"), before + 1);
    assert_eq!(s.pending.generation("other"), 0, "only the asking key");
}

#[tokio::test(start_paused = true)]
async fn every_pending_delivery_input_dirties_every_read_list() {
    let s = sidebar(PENDING_DELIVERIES_FLOOR);
    s.pending.get("job-a").await.unwrap();
    s.pending.get("job-b").await.unwrap();

    let (a, b) = (s.pending.generation("job-a"), s.pending.generation("job-b"));
    for frame in [
        serde_json::json!({"table": "pending_deliveries", "action": "published", "jobId": "job-a"}),
        serde_json::json!({"table": "session_positions", "projectId": "proj"}),
    ] {
        s.emit(frame);
    }
    assert_eq!(
        (s.pending.generation("job-a"), s.pending.generation("job-b")),
        (a, b)
    );
}

#[tokio::test(start_paused = true)]
async fn an_event_dirties_only_its_own_jobs_pending_list() {
    let s = sidebar(PENDING_DELIVERIES_FLOOR);
    s.pending.get("job-a").await.unwrap();
    s.pending.get("job-b").await.unwrap();
    let (a, b) = (s.pending.generation("job-a"), s.pending.generation("job-b"));

    s.emit(events_frame("proj", "job-a"));
    assert_eq!(s.pending.generation("job-a"), a + 1);
    assert_eq!(s.pending.generation("job-b"), b, "another job's event");

    s.emit(events_frame("proj", "job-unread"));
    assert!(
        s.pending.published("job-unread").is_none() && s.pending.generation("job-unread") == 0,
        "a list nobody asked for is not created by a write"
    );

    s.emit(serde_json::json!({"table": "events", "action": "insert"}));
    assert_eq!(
        s.pending.generation("job-b"),
        b + 1,
        "an event that names no job could be anyone's"
    );
}

fn events_frame(project: &str, job: &str) -> Value {
    serde_json::json!({
        "table": "events",
        "action": "insert",
        "projectId": project,
        "jobId": job,
    })
}

#[test]
fn only_a_stored_rows_frame_announces_its_rollup() {
    let announced = |frame: Value| {
        let s = sidebar(STATUS_ROLLUP_FLOOR);
        s.emit(frame);
        s.announcements()
    };
    for table in ["issues", "executions", "merge_requests"] {
        assert_eq!(
            announced(serde_json::json!({"table": table, "projectId": "proj"})),
            vec!["issue_status:proj".to_string()],
            "{table}"
        );
        assert!(
            announced(serde_json::json!({"table": table})).is_empty(),
            "{table} unscoped names no project"
        );
    }
    for table in [
        "events",
        "turns",
        "jobs",
        "prompts",
        "permission_requests",
        "runs",
        "threads",
        "tenets",
        "artifacts",
        "action_runs",
    ] {
        assert!(
            announced(serde_json::json!({"table": table, "projectId": "proj"})).is_empty(),
            "{table}"
        );
    }
    assert!(
        announced(
            serde_json::json!({"table": "issue_status", "action": "published", "projectId": "proj"})
        )
        .iter()
        .all(|frame| frame == "issue_status:proj"),
        "an announcement is passed on, not answered with another"
    );
}
