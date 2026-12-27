use std::collections::HashSet;
use std::time::{Duration, Instant};

use cairn_session::backends::codex::pool::Liveness;
use serde_json::json;

use crate::env::{record_probe as record, Check};
use crate::harness::Harness;

const SHARD_BOUNDARY: usize = 64;
const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(250);
const UNLOAD_WINDOW: Duration = Duration::from_secs(90);

fn load_threads() -> usize {
    match std::env::var("CAIRN_CODEX_POOL_LOAD") {
        Ok(value) => value
            .parse()
            .expect("CAIRN_CODEX_POOL_LOAD must be an integer"),
        Err(std::env::VarError::NotPresent) => 100,
        Err(error) => panic!("could not read CAIRN_CODEX_POOL_LOAD: {error}"),
    }
}

#[test]
fn pool_load_crosses_the_ordinary_shard_boundary() {
    let count = load_threads();
    assert!(
        count > SHARD_BOUNDARY,
        "CAIRN_CODEX_POOL_LOAD must cross K=64"
    );
    let harness = Harness::new();
    let (mcp, shim_log) = harness.env.logged_fixture("real-pool-load");
    let shims_before = shim_log.named("start").len();

    let mut threads = Vec::with_capacity(count);
    let mut open_ms = Vec::with_capacity(count);
    let mut ids = HashSet::with_capacity(count);
    for _ in 0..SHARD_BOUNDARY {
        let started = Instant::now();
        let thread = harness.start("contract-load", Some(&mcp));
        open_ms.push(started.elapsed().as_millis());
        assert!(
            ids.insert(thread.attachment.thread_id().to_owned()),
            "reused a live thread ID"
        );
        threads.push(thread);
    }
    let snapshot = harness.pool.snapshot();
    let [first] = snapshot.servers.as_slice() else {
        panic!("the first 64 attachments did not share exactly one shard: {snapshot:?}");
    };
    assert_eq!(first.sessions, SHARD_BOUNDARY);
    let shims_at_boundary = shim_log.named("start").len();

    let mut shims_at_crossing = None;
    for i in SHARD_BOUNDARY..count {
        let started = Instant::now();
        let thread = harness.start("contract-load", Some(&mcp));
        open_ms.push(started.elapsed().as_millis());
        if i == SHARD_BOUNDARY {
            assert_ne!(
                thread.attachment.server().id(),
                first.server_id,
                "thread 65 entered the full shard"
            );
            shims_at_crossing = Some(shim_log.named("start").len());
        }
        assert!(
            ids.insert(thread.attachment.thread_id().to_owned()),
            "reused a live thread ID"
        );
        threads.push(thread);
    }
    let snapshot = harness.pool.snapshot();
    let mut occupancy: Vec<_> = snapshot
        .servers
        .iter()
        .map(|server| server.sessions)
        .collect();
    occupancy.sort_unstable_by(|a, b| b.cmp(a));
    let expected: Vec<_> = (0..count)
        .step_by(SHARD_BOUNDARY)
        .map(|i| (count - i).min(SHARD_BOUNDARY))
        .collect();
    assert_eq!(
        occupancy, expected,
        "load must fill each shard before opening another"
    );
    assert!(threads.iter().all(|thread| thread.attachment.is_current()));

    let shims_started = shim_log.named("start").len();
    record(
        "real_pool_load",
        json!({
            "threads": count,
            "shardBoundary": SHARD_BOUNDARY,
            "threadsPerShard": occupancy,
            "openMs": open_ms,
            "shimsBefore": shims_before,
            "shimsAtBoundary": shims_at_boundary,
            "shimsAtCrossing": shims_at_crossing,
            "shimsStarted": shims_started,
            "shimsStartedPerThread": shims_started as f64 / count as f64,
            "liveShimsAfter": shim_log.live_pids().len(),
        }),
    );
    harness.env.no_egress(Check("real_pool_load")).unwrap();
}

#[test]
fn pool_release_observes_loaded_list_absence() {
    let harness = Harness::new();
    let (mcp, _) = harness.env.logged_fixture("real-pool-unload");
    let mut thread = harness.start("contract-unload", Some(&mcp));
    thread.run("Reply briefly for the pool unload contract check.");
    let server = thread.attachment.server();
    let thread_id = thread.attachment.thread_id();
    let initial = server.check_health();
    assert!(
        matches!(initial, Liveness::Responsive { ref loaded } if loaded.iter().any(|id| id == thread_id)),
        "before release, pool health must observe the thread as loaded: {initial:?}",
    );

    let release_requested = Instant::now();
    thread.attachment.release();
    let settled = server.settle_releases(Duration::from_secs(30));
    let snapshot = harness.pool.snapshot();
    let awaiting_unload = snapshot.servers.iter().any(|shard| {
        shard.server_id == server.id()
            && shard
                .awaiting_unload
                .iter()
                .any(|entry| entry.thread_id == thread_id)
    });
    let unsubscribe_confirmed_by = Instant::now();
    let mut probes = 0;
    let mut responsive = 0;
    let mut first_absent = None;
    let mut last_present = None;
    let mut lost = false;
    while settled && awaiting_unload && unsubscribe_confirmed_by.elapsed() < UNLOAD_WINDOW {
        let probe_requested = Instant::now();
        probes += 1;
        match server.check_health() {
            Liveness::Responsive { loaded } => {
                responsive += 1;
                if !loaded.iter().any(|id| id == thread_id) {
                    first_absent = Some(Instant::now());
                    break;
                }
                last_present = Some(probe_requested);
            }
            Liveness::Lost => {
                lost = true;
                break;
            }
            Liveness::Suspect { .. } => {}
        }
        std::thread::sleep(HEALTH_POLL_INTERVAL);
    }
    record(
        "real_pool_release_to_unload",
        json!({
            "serverId": server.id(),
            "releaseSettled": settled,
            "awaitingUnloadAfterRelease": awaiting_unload,
            "unsubscribeAckEarliestMsSinceReleaseRequest": 0,
            "unsubscribeAckLatestMsSinceReleaseRequest": (settled && awaiting_unload)
                .then(|| unsubscribe_confirmed_by.duration_since(release_requested).as_millis()),
            "lastPresentProbeStartMsSinceReleaseRequest": last_present
                .map(|at| at.duration_since(release_requested).as_millis()),
            "firstAbsentProbeEndMsSinceReleaseRequest": first_absent
                .map(|at| at.duration_since(release_requested).as_millis()),
            "unsubscribeToUnloadLowerBoundMs": last_present
                .map(|at| at.duration_since(unsubscribe_confirmed_by).as_millis()),
            "unsubscribeToUnloadUpperBoundMs": first_absent
                .map(|at| at.duration_since(release_requested).as_millis()),
            "observationWindowMs": UNLOAD_WINDOW.as_millis(),
            "observedForMs": unsubscribe_confirmed_by.elapsed().as_millis(),
            "probes": probes,
            "responsiveProbes": responsive,
            "lost": lost,
        }),
    );
    assert!(
        settled && awaiting_unload,
        "first-pass release did not acknowledge unsubscribe: {snapshot:?}",
    );
    assert!(
        !lost,
        "releasing an ordinary thread made the pool lose its server"
    );
    assert!(
        !thread.attachment.is_current(),
        "released attachment is still current"
    );
    harness
        .env
        .no_egress(Check("real_pool_release_to_unload"))
        .unwrap();
}
