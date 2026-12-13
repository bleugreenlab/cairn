use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::*;
use crate::previews::seed::{SEED_DB, SEED_MANIFEST};

const BUILD: &str = "build-main";
const HIGH: f64 = 0.95;
const LOW: f64 = 0.25;
const MINUTE: u64 = 60 * 1000;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

/// Noon UTC, clear of the log rotation margin.
fn noon() -> u64 {
    chrono::DateTime::parse_from_rfc3339("2026-12-11T12:00:00Z")
        .unwrap()
        .timestamp_millis() as u64
}

fn manifest(build_id: Option<&str>, built_at: u64, bytes: u64) -> SeedManifest {
    SeedManifest {
        built_at_unix_ms: built_at,
        source: "clone".into(),
        tables: vec![("vibe_axes".into(), 1)],
        rows: 10,
        bytes,
        dest_bytes: bytes,
        copy_ms: 1_000,
        peak_resident_bytes: 0,
        build_id: build_id.map(str::to_string),
        source_commit: None,
        load_start: Some([1.0, 1.0, 1.0]),
        load_end: Some([2.0, 2.0, 2.0]),
    }
}

fn write_seed(dir: &Path, manifest: &SeedManifest) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join(SEED_DB), "db").unwrap();
    std::fs::write(
        dir.join(SEED_MANIFEST),
        serde_json::to_vec(manifest).unwrap(),
    )
    .unwrap();
}

fn limits() -> serde_json::Value {
    json!({ "windowMs": 900_000, "reserveMs": 60_000, "freeBytes": 60.0 * GIB, "writeHeadroomBytes": GIB })
}

/// What the fixture window does when asked to run.
#[derive(Clone)]
enum Window {
    Completes,
    Report(serde_json::Value),
    /// A deadline abort, after writing this much copy progress.
    DeadlineAfter(SeedProgress),
    /// The copier finishes a whole seed, then the window aborts on a later
    /// check.
    OutputThenAbort,
}

struct Harness {
    root: tempfile::TempDir,
    now: Arc<AtomicU64>,
    utilizations: Arc<Mutex<VecDeque<f64>>>,
    cpu_reads: Arc<AtomicUsize>,
    spawns: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<RunnerEvent>>>,
    window: Arc<Mutex<Window>>,
    state: SeedRefreshState,
    memory: RefreshMemory,
    deps: RefreshDeps,
}

impl Harness {
    fn new(check_every: Duration) -> Self {
        let root = tempfile::tempdir().unwrap();
        let now = Arc::new(AtomicU64::new(noon()));
        let utilizations = Arc::new(Mutex::new(VecDeque::new()));
        let cpu_reads = Arc::new(AtomicUsize::new(0));
        let spawns = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        let window = Arc::new(Mutex::new(Window::Completes));
        let state = SeedRefreshState::default();
        state.enable(RefreshHost {
            bun: "bun".into(),
            copier: "cairn-orch".into(),
            build_id: BUILD.into(),
            cairn_home: "/home".into(),
            log_dir: "/logs".into(),
        });
        let reports = root.path().join("reports");
        std::fs::create_dir_all(&reports).unwrap();
        let deps = RefreshDeps {
            build_id: BUILD.into(),
            check_every,
            now_ms: {
                let now = now.clone();
                Box::new(move || now.load(Ordering::SeqCst))
            },
            admission: {
                let (utilizations, reads) = (utilizations.clone(), cpu_reads.clone());
                Box::new(move || {
                    reads.fetch_add(1, Ordering::SeqCst);
                    let utilization = utilizations.lock().unwrap().pop_front().unwrap_or(LOW);
                    Box::pin(std::future::ready(
                        crate::pressure::load_admission::LoadAdmission::measured_for_test(
                            utilization,
                        ),
                    ))
                })
            },
            previews_root: {
                let path = root.path().to_path_buf();
                Box::new(move || Ok(path.clone()))
            },
            run_window: {
                let (spawns, window, now) = (spawns.clone(), window.clone(), now.clone());
                Box::new(move |plan: WindowPlan| {
                    let n = spawns.fetch_add(1, Ordering::SeqCst);
                    let report = reports.join(format!("{n}.json"));
                    let body = match window.lock().unwrap().clone() {
                        Window::Completes => {
                            write_seed(
                                &plan.out,
                                &manifest(Some(BUILD), now.load(Ordering::SeqCst), 4_000),
                            );
                            json!({ "status": "completed", "cloneStartUtc": "t", "limits": limits() })
                        }
                        Window::Report(body) => body,
                        Window::OutputThenAbort => {
                            write_seed(
                                &plan.out,
                                &manifest(Some(BUILD), now.load(Ordering::SeqCst), 4_000),
                            );
                            json!({
                                "status": "aborted",
                                "cloneStartUtc": "t",
                                "cloneCreatedUtc": "t",
                                "abortReason": "overlapping checkpoint unresolved after deletion",
                                "limits": limits(),
                            })
                        }
                        Window::DeadlineAfter(progress) => {
                            std::fs::create_dir_all(plan.out.parent().unwrap()).unwrap();
                            std::fs::write(
                                progress_path(&plan.out),
                                serde_json::to_vec(&progress).unwrap(),
                            )
                            .unwrap();
                            json!({
                                "status": "aborted",
                                "cloneStartUtc": "t",
                                "abortReason": "consumer deadline reserve reached",
                                "limits": limits(),
                            })
                        }
                    };
                    std::fs::write(&report, serde_json::to_vec(&body).unwrap()).unwrap();
                    Box::pin(async move { WindowRun::Report(report) })
                })
            },
            record: {
                let events = events.clone();
                Box::new(move |event| events.lock().unwrap().push(event))
            },
        };
        Self {
            root,
            now,
            utilizations,
            cpu_reads,
            spawns,
            events,
            window,
            state,
            memory: RefreshMemory::default(),
            deps,
        }
    }

    fn seeds(&self) -> PathBuf {
        self.root.path().join("seeds")
    }

    async fn check(&mut self) -> CheckOutcome {
        check_once(&mut self.deps, &self.state, &mut self.memory).await
    }

    fn advance(&self, ms: u64) {
        self.now.fetch_add(ms, Ordering::SeqCst);
    }

    fn kinds(&self) -> Vec<RunnerEventKind> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .map(|event| event.kind)
            .collect()
    }
}

#[test]
fn the_owed_rule() {
    let now = noon();
    assert_eq!(
        seed_refresh_owed(None, BUILD, now),
        Some(OwedBecause::NoSeed)
    );
    assert_eq!(
        seed_refresh_owed(Some(&manifest(Some("older"), now, 1)), BUILD, now),
        Some(OwedBecause::OtherBuild)
    );
    assert_eq!(
        seed_refresh_owed(Some(&manifest(None, now, 1)), BUILD, now),
        Some(OwedBecause::OtherBuild),
        "a seed made before seeds named their build is owed a refresh"
    );
    let hour = 60 * MINUTE;
    assert_eq!(
        seed_refresh_owed(Some(&manifest(Some(BUILD), now - 23 * hour, 1)), BUILD, now),
        None
    );
    assert_eq!(
        seed_refresh_owed(Some(&manifest(Some(BUILD), now - 25 * hour, 1)), BUILD, now),
        Some(OwedBecause::Stale)
    );
}

#[test]
fn the_log_rotation_margin_brackets_utc_midnight() {
    let midnight = noon() + 12 * 60 * MINUTE;
    assert!(near_log_rotation(midnight - 19 * MINUTE));
    assert!(near_log_rotation(midnight + 19 * MINUTE));
    assert!(!near_log_rotation(midnight - 21 * MINUTE));
    assert!(!near_log_rotation(midnight + 21 * MINUTE));
    assert!(!near_log_rotation(noon()));
}

#[tokio::test]
async fn a_loaded_host_postpones_the_refresh_until_it_cools() {
    let mut h = Harness::new(SEED_CPU_CHECK);
    write_seed(
        &h.seeds().join("old"),
        &manifest(Some("older"), noon() - MINUTE, 1),
    );
    h.utilizations.lock().unwrap().extend([HIGH, HIGH, LOW]);

    for _ in 0..2 {
        let outcome = h.check().await;
        assert!(
            matches!(&outcome, CheckOutcome::Postponed(reason) if reason == "CPU aggregate 95.0% (maintenance bars: aggregate and P when measured 90%); aggregate saturated"),
            "{outcome:?}"
        );
        let status = h.state.status().unwrap();
        assert_eq!(status.owed_because, Some(OwedBecause::OtherBuild));
        assert_eq!(
            status.postponed.as_deref(),
            Some("CPU aggregate 95.0% (maintenance bars: aggregate and P when measured 90%); aggregate saturated")
        );
        h.advance(5 * MINUTE);
    }
    assert_eq!(h.spawns.load(Ordering::SeqCst), 0);
    assert_eq!(h.check().await, CheckOutcome::Refreshed);
    assert_eq!(h.spawns.load(Ordering::SeqCst), 1, "exactly one attempt");
    assert_eq!(h.kinds(), vec![RunnerEventKind::PreviewSeedRefreshed]);
    let event = h.events.lock().unwrap()[0].clone();
    assert_eq!(event.detail["copy_budget_ms"], 840_000);
    assert_eq!(event.detail["load_start"], json!([1.0, 1.0, 1.0]));
    let status = h.state.status().unwrap();
    assert_eq!(status.postponed, None);
    assert_eq!(
        status.last_attempt.map(|attempt| attempt.outcome),
        Some(AttemptOutcome::Refreshed)
    );

    h.advance(5 * MINUTE);
    let reads = h.cpu_reads.load(Ordering::SeqCst);
    assert_eq!(h.check().await, CheckOutcome::NotOwed);
    assert_eq!(h.cpu_reads.load(Ordering::SeqCst), reads);
    assert_eq!(h.state.status().unwrap().owed_because, None);
}

#[tokio::test]
async fn a_free_space_refusal_is_a_postponement_naming_the_floor() {
    let mut h = Harness::new(SEED_CPU_CHECK);
    *h.window.lock().unwrap() = Window::Report(json!({
        "status": "aborted",
        "abortReason": "free-space gate refused (write headroom exhausted)",
        "samples": [{ "load": [1.0, 1.0, 1.0], "freeBytes": 58.9 * GIB }],
        "limits": limits(),
    }));
    let outcome = h.check().await;
    assert_eq!(
        outcome,
        CheckOutcome::Postponed("free space 58.9 GiB below the 60 GiB floor".into())
    );
    assert!(h.kinds().is_empty(), "a postponement records no failure");
    let status = h.state.status().unwrap();
    assert_eq!(status.owed_because, Some(OwedBecause::NoSeed));
    assert_eq!(
        status.last_attempt.map(|attempt| attempt.outcome),
        Some(AttemptOutcome::Postponed)
    );
    // Retried at the next check, with no backoff.
    h.advance(5 * MINUTE);
    h.check().await;
    assert_eq!(h.spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn another_abort_fails_and_waits_an_hour() {
    let mut h = Harness::new(SEED_CPU_CHECK);
    *h.window.lock().unwrap() = Window::Report(json!({
        "status": "aborted",
        "cloneStartUtc": "t",
        "abortReason": "checkpoint total budget exhausted",
        "limits": limits(),
    }));
    assert!(matches!(h.check().await, CheckOutcome::Failed(_)));
    assert_eq!(h.kinds(), vec![RunnerEventKind::PreviewSeedFailed]);
    assert_eq!(h.events.lock().unwrap()[0].detail["cause"], json!("window"));
    h.advance(5 * MINUTE);
    assert_eq!(h.check().await, CheckOutcome::BackingOff);
    h.advance(30 * MINUTE);
    assert_eq!(h.check().await, CheckOutcome::BackingOff);
    assert_eq!(h.spawns.load(Ordering::SeqCst), 1);
    h.advance(30 * MINUTE);
    h.check().await;
    assert_eq!(h.spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_deadline_abort_reports_how_much_was_copied() {
    let mut h = Harness::new(SEED_CPU_CHECK);
    write_seed(
        &h.seeds().join("old"),
        &manifest(Some("older"), noon() - MINUTE, 1_000),
    );
    *h.window.lock().unwrap() = Window::DeadlineAfter(SeedProgress {
        tables_done: 12,
        rows: 5,
        bytes: 250,
        elapsed_ms: 830_000,
    });
    let outcome = h.check().await;
    assert!(
        matches!(&outcome, CheckOutcome::Failed(summary) if summary.starts_with("budget, 25% copied")),
        "{outcome:?}"
    );
    let event = h.events.lock().unwrap()[0].clone();
    assert_eq!(event.kind, RunnerEventKind::PreviewSeedFailed);
    assert_eq!(event.detail["cause"], json!("budget"));
    assert_eq!(event.detail["copied_percent"], json!(25));
    assert_eq!(event.detail["progress"]["tables_done"], json!(12));
    assert_eq!(event.detail["reference"]["bytes"], json!(1_000));
    let pending = h.root.path().join(PENDING_DIR);
    assert_eq!(
        std::fs::read_dir(&pending).unwrap().count(),
        0,
        "the progress file and the unpromoted output are removed"
    );
}

/// The copier publishes before the window's last checks; a window that then
/// aborts must not leave a seed anything selects, before or after a restart.
#[tokio::test]
async fn a_complete_output_from_an_aborted_window_is_never_a_seed() {
    let mut h = Harness::new(SEED_CPU_CHECK);
    let previous = h.seeds().join("previous");
    write_seed(&previous, &manifest(Some("older"), noon() - MINUTE, 1));
    *h.window.lock().unwrap() = Window::OutputThenAbort;
    assert!(matches!(h.check().await, CheckOutcome::Failed(_)));
    let (newest, _) = newest_seed(h.root.path()).unwrap();
    assert_eq!(newest, previous, "the previous seed stays selected");
    assert_eq!(std::fs::read_dir(h.seeds()).unwrap().count(), 1);
    h.advance(5 * MINUTE);
    assert_eq!(h.check().await, CheckOutcome::BackingOff);
    assert_eq!(
        h.state.status().unwrap().owed_because,
        Some(OwedBecause::OtherBuild)
    );
    // A restarted runner derives the debt from disk alone.
    h.memory = RefreshMemory::default();
    *h.window.lock().unwrap() = Window::Completes;
    assert_eq!(h.check().await, CheckOutcome::Refreshed);
    assert_eq!(h.spawns.load(Ordering::SeqCst), 2);
}

#[test]
fn only_structured_cpu_aborts_before_clone_creation_postpone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("report.json");
    let reason = "CPU gate refused: aggregate 75.0%, P 100.0% (bar 90%)";
    let outcome = |code: Option<&str>, clone_created: bool| {
        let report = json!({
            "status": "aborted",
            "abortCode": code,
            "abortReason": reason,
            "cloneCreatedUtc": clone_created.then_some("t"),
        });
        std::fs::write(&path, report.to_string()).unwrap();
        classify(WindowRun::Report(path.clone()), dir.path())
    };
    for code in ["cpu_performance", "cpu_aggregate", "cpu_unavailable"] {
        assert!(
            matches!(outcome(Some(code), false), Classified::Postponed(text) if text == reason)
        );
        assert!(
            matches!(outcome(Some(code), true), Classified::Failed { reason: text, .. } if text == reason)
        );
    }
    assert!(
        matches!(outcome(None, false), Classified::Failed { reason: text, .. } if text == reason)
    );
}

/// The arming sample adds the write headroom before any clone exists: a
/// refusal there is a postponement at the 61 GiB floor, while the same
/// refusal once the clone exists is a failure.
#[tokio::test]
async fn an_arming_free_space_refusal_postpones_and_a_mid_copy_one_fails() {
    let refusal = |created: bool| {
        let mut report = json!({
            "status": "aborted",
            "cloneStartUtc": "t",
            "abortReason": "free-space gate refused (write headroom exhausted)",
            "samples": [
                { "load": [1.0, 1.0, 1.0], "freeBytes": 60.5 * GIB, "writing": false },
                { "load": [1.0, 1.0, 1.0], "freeBytes": 60.5 * GIB, "writing": true },
            ],
            "limits": limits(),
        });
        if created {
            report["cloneCreatedUtc"] = json!("t");
        }
        report
    };
    let mut h = Harness::new(SEED_CPU_CHECK);
    *h.window.lock().unwrap() = Window::Report(refusal(false));
    assert_eq!(
        h.check().await,
        CheckOutcome::Postponed("free space 60.5 GiB below the 61 GiB floor".into())
    );
    assert!(h.kinds().is_empty());
    h.advance(5 * MINUTE);
    *h.window.lock().unwrap() = Window::Report(refusal(true));
    assert!(matches!(h.check().await, CheckOutcome::Failed(_)));
    assert_eq!(h.kinds(), vec![RunnerEventKind::PreviewSeedFailed]);
}

#[tokio::test]
async fn nothing_owed_reads_no_cpu_and_spawns_nothing() {
    let mut h = Harness::new(SEED_CPU_CHECK);
    write_seed(
        &h.seeds().join("current"),
        &manifest(Some(BUILD), noon() - MINUTE, 1),
    );
    assert_eq!(h.check().await, CheckOutcome::NotOwed);
    assert_eq!(h.cpu_reads.load(Ordering::SeqCst), 0);
    assert_eq!(h.spawns.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn shutdown_ends_a_postponement_promptly() {
    let h = Harness::new(Duration::from_secs(3600));
    h.utilizations.lock().unwrap().extend([HIGH; 8]);
    let (tx, mut shutdown) = watch::channel(false);
    let Harness { deps, state, .. } = h;
    let wait = refresh_when_host_allows(deps, &state, &mut shutdown);
    let mut wait = std::pin::pin!(wait);
    tokio::select! {
        _ = &mut wait => panic!("a loaded host must not end the loop"),
        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
    }
    assert!(state.status().unwrap().postponed.is_some());
    tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("shutdown must end the loop");
}

#[test]
fn pruning_keeps_the_newest_two_and_only_dead_staging() {
    let dir = tempfile::tempdir().unwrap();
    let seeds = dir.path();
    // Directory names sort opposite to build time: the manifest decides.
    for (name, at) in [("c", 1), ("b", 2), ("a", 3)] {
        write_seed(&seeds.join(name), &manifest(Some(BUILD), at, 1));
    }
    let dead = seeds.join(".staging-x-4194999");
    let live = seeds.join(format!(".staging-y-{}", std::process::id()));
    std::fs::create_dir_all(&dead).unwrap();
    std::fs::create_dir_all(&live).unwrap();
    let mut removed = prune_seeds(seeds);
    removed.sort();
    assert_eq!(removed, vec![dead.clone(), seeds.join("c")]);
    assert!(seeds.join("a").exists() && seeds.join("b").exists());
    assert!(live.exists(), "a live copier's staging is never removed");
}
