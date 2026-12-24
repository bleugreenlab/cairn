use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_core::internal::orchestrator::{store_lock::*, Orchestrator};

async fn orch_with_config(db_name: &str, config_dir: std::path::PathBuf) -> Orchestrator {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    let db = cairn_core_base::storage::migrated_test_db(db_name).await;
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    cairn_core::internal::orchestrator::Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn store_lock_timeout_names_current_holder() {
    let root = tempfile::TempDir::new().unwrap();
    let orch = orch_with_config("store_lock_holder", root.path().to_path_buf()).await;
    let store = root.path().join("store");
    let _holder = orch
        .hold_jj_store_lock_on_another_task(
            &store,
            StoreLockClass::Foreground,
            "sibling reconcile (external advance on main)",
        )
        .await;

    let error = acquire_store_lock(
        &orch,
        Some(&store),
        StoreLockClass::Foreground,
        "test waiter",
        Duration::from_millis(10),
    )
    .await
    .err()
    .expect("waiter times out");

    assert!(
        error.contains("sibling reconcile (external advance on main)"),
        "{error}"
    );
}

pub fn trace() -> JjStoreOperationTrace {
    JjStoreOperationTrace {
        operation: Arc::from("op"),
        store: Arc::from("store"),
        correlation_id: Arc::from("id"),
        metrics: Arc::default(),
        hold: Arc::new(Mutex::new(HoldLedger {
            acquired_at: Instant::now(),
            released: false,
            phases: Vec::new(),
        })),
    }
}

#[test]
fn the_ledger_records_phases_begun_inside_the_hold_only() {
    let trace = trace();
    drop(trace.phase("inside"));
    let open = trace.phase("spans release");
    trace.hold.lock().unwrap().released = true;
    drop(trace.phase("after release"));
    drop(open);

    let phases = trace.hold.lock().unwrap().phases.clone();
    let names: Vec<_> = phases.iter().map(|phase| phase.name.as_ref()).collect();
    assert_eq!(names, ["inside", "spans release"]);
    assert!(phases.iter().all(|phase| phase.duration.is_some()));
}

#[test]
fn a_blocking_phase_carries_the_packed_refs_patience_spent_inside_it() {
    let trace = trace();
    let temp = tempfile::tempdir().unwrap();
    trace.blocking_phase("export", || {
        let mut attempts = 0;
        cairn_vcs::jj::with_packed_refs_patience(
            cairn_vcs::jj::PackedRefs::Checkout(temp.path()),
            "unit test",
            || {
                attempts += 1;
                if attempts < 2 {
                    return Err(
                        "The lock for the packed-ref file could not be obtained".to_string()
                    );
                }
                Ok(())
            },
        )
        .unwrap();
    });
    let phases = trace.hold.lock().unwrap().phases.clone();
    assert_eq!(phases.len(), 1);
    assert!(
        phases[0].packed_refs >= Duration::from_millis(200),
        "one lost attempt sleeps a retry delay: {:?}",
        phases[0].packed_refs
    );
    assert!(cairn_vcs::jj::take_packed_refs_waited().is_zero());
}

#[test]
fn a_phase_measured_elsewhere_is_entered_at_its_own_offset() {
    let trace = trace();
    let acquired_at = trace.hold.lock().unwrap().acquired_at;
    trace.record_phase(
        "export",
        acquired_at + Duration::from_millis(300),
        Duration::from_millis(1_200),
        Duration::from_millis(400),
    );
    let phases = trace.hold.lock().unwrap().phases.clone();
    assert_eq!(
        phases,
        [HoldPhase {
            name: Arc::from("export"),
            start: Duration::from_millis(300),
            duration: Some(Duration::from_millis(1_200)),
            packed_refs: Duration::from_millis(400),
        }]
    );
}

fn ago(seconds: u64) -> Instant {
    Instant::now()
        .checked_sub(Duration::from_secs(seconds))
        .unwrap()
}

#[test]
fn foreground_is_served_before_an_older_background_waiter() {
    let now = Instant::now();
    let queue = [
        (StoreLockClass::Background, ago(10)),
        (StoreLockClass::Foreground, ago(2)),
        (StoreLockClass::Foreground, ago(1)),
    ];
    assert_eq!(next_in_service(queue.into_iter(), now), Some(1));
}

#[test]
fn a_background_waiter_queued_past_the_bound_competes_as_foreground_by_age() {
    let now = Instant::now();
    let queue = [
        (StoreLockClass::Foreground, ago(5)),
        (StoreLockClass::Background, ago(31)),
    ];
    assert_eq!(
        next_in_service(queue.into_iter(), now),
        Some(1),
        "aged upkeep is older than the foreground waiter, so it goes first"
    );
    let queue = [
        (StoreLockClass::Background, ago(40)),
        (StoreLockClass::Foreground, ago(60)),
    ];
    assert_eq!(next_in_service(queue.into_iter(), now), Some(1));
    assert_eq!(next_in_service(std::iter::empty(), now), None);
}

async fn poll_once<F: std::future::Future + Unpin>(future: &mut F) -> Option<F::Output> {
    tokio::time::timeout(Duration::ZERO, future).await.ok()
}

#[tokio::test]
async fn release_hands_the_lock_to_foreground_ahead_of_queued_background() {
    let lock = PriorityLock::new();
    let holder = lock.clone().acquire(StoreLockClass::Background).await;
    let mut background = Box::pin(lock.clone().acquire(StoreLockClass::Background));
    assert!(poll_once(&mut background).await.is_none());
    let mut foreground = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
    assert!(poll_once(&mut foreground).await.is_none());

    drop(holder);
    let foreground_guard = poll_once(&mut foreground)
        .await
        .expect("foreground was handed the lock");
    assert!(
        poll_once(&mut background).await.is_none(),
        "background still waits"
    );
    drop(foreground_guard);
    assert!(poll_once(&mut background).await.is_some());
}

#[tokio::test]
async fn a_waiter_dropped_after_its_handoff_passes_the_lock_on() {
    let lock = PriorityLock::new();
    let holder = lock.clone().acquire(StoreLockClass::Foreground).await;
    let mut first = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
    assert!(poll_once(&mut first).await.is_none());
    let mut second = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
    assert!(poll_once(&mut second).await.is_none());

    drop(holder);
    drop(first);
    assert!(
        poll_once(&mut second).await.is_some(),
        "the dropped owner's handoff reaches the next waiter"
    );
}

#[tokio::test]
async fn a_waiter_dropped_while_queued_is_never_handed_the_lock() {
    let lock = PriorityLock::new();
    let holder = lock.clone().acquire(StoreLockClass::Foreground).await;
    let mut cancelled = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
    assert!(poll_once(&mut cancelled).await.is_none());
    drop(cancelled);
    assert!(lock.state.lock().unwrap().queue.is_empty());
    drop(holder);
    assert!(lock.state.lock().unwrap().owner.is_none());
    assert!(poll_once(&mut Box::pin(
        lock.clone().acquire(StoreLockClass::Background)
    ))
    .await
    .is_some());
}

#[test]
fn status_lists_waiters_in_service_order_and_names_the_holder() {
    let now = Instant::now();
    let entry = |id, operation: &str, class, seconds| WaiterEntry {
        id,
        operation: operation.to_string(),
        class,
        since: now.checked_sub(Duration::from_secs(seconds)).unwrap(),
        since_unix_ms: 0,
    };
    let mut metrics = JjStoreLockMetrics::default();
    metrics.waiters.extend([
        entry(1, "sibling reconcile", StoreLockClass::Background, 20),
        entry(
            2,
            "branch preparation for job j",
            StoreLockClass::Foreground,
            3,
        ),
        entry(
            3,
            "logical write transaction",
            StoreLockClass::Foreground,
            8,
        ),
    ]);
    metrics.current_operation = Some("run commit barrier publication".to_string());
    metrics.held_since = now.checked_sub(Duration::from_secs(12));
    let status = metrics.status(now);
    let order: Vec<_> = status
        .waiters
        .iter()
        .map(|waiter| waiter.operation.as_str())
        .collect();
    assert_eq!(
        order,
        [
            "logical write transaction",
            "branch preparation for job j",
            "sibling reconcile"
        ]
    );
}

#[test]
fn the_ledger_is_bounded() {
    let trace = trace();
    for _ in 0..(HOLD_LEDGER_CAPACITY + 10) {
        drop(trace.phase("loop"));
    }
    assert_eq!(
        trace.hold.lock().unwrap().phases.len(),
        HOLD_LEDGER_CAPACITY
    );
}
