//! The merge queue's supervisor over a real project and store: it starts one
//! driver for a project that may run the queue, waits on what the project
//! lacks, and picks up a change of configuration or a stopped driver on its
//! next pass. Each test calls `Supervisor::scan` itself rather than waiting
//! out the scan interval.

use std::time::Duration;

use tokio::sync::watch;

use super::*;
use cairn_core::internal::orchestrator::merge_queue::ports::MissingPort;
use cairn_core::internal::orchestrator::merge_queue::supervisor::{self, Supervisor};

fn queue_config(block: &str) -> String {
    let config = CONFIG.replacen("mergeQueue:\n  enabled: true\n", block, 1);
    assert_ne!(config, CONFIG);
    config
}

fn enabled() -> String {
    queue_config("mergeQueue:\n  enabled: true\n  noticeThread: devops\n  heartbeat: 1s\n")
}

fn disabled() -> String {
    queue_config("mergeQueue:\n  enabled: false\n  noticeThread: devops\n  heartbeat: 1s\n")
}

fn absent() -> String {
    queue_config("")
}

/// Move `main` to a commit carrying `config`, as a landing would.
fn advance_main(fx: &MergeFixture, config: &str) -> String {
    let next = head_on(fx, &base(fx), &[(".cairn/config.yaml", config)]);
    git(fx._proj.path(), &["update-ref", "refs/heads/main", &next]);
    cairn_core::internal::jj::ensure_project_store(&fx.jj, &fx.store, fx._proj.path()).unwrap();
    assert_eq!(base(fx), next, "the store follows main");
    next
}

async fn until_running(fx: &MergeFixture, running: bool) {
    for _ in 0..300 {
        if fx.orch.merge_queue_driver_running(PROJECT) == running {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the driver never became running={running}");
}

fn live() -> (watch::Sender<bool>, watch::Receiver<bool>) {
    watch::channel(false)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn absent_or_disabled_projects_start_no_driver() {
    let Some(bin) = jj_bin() else { return };
    for config in [absent(), disabled()] {
        let (fx, _scripted) = fixture_with(&bin, &config).await;
        let (_tx, rx) = live();
        let mut supervisor = Supervisor::default();
        for _ in 0..2 {
            let report = supervisor.scan(&fx.orch, &rx).await;
            assert!(report.started.is_empty(), "{report:?}");
            assert!(report.blocked.is_empty(), "{report:?}");
            assert!(report.unreadable.is_empty(), "{report:?}");
        }
        assert!(!fx.orch.merge_queue_driver_running(PROJECT));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_eligible_project_starts_one_driver_across_scans() {
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture_with(&bin, &enabled()).await;
    let (_tx, rx) = live();
    let mut supervisor = Supervisor::default();
    assert_eq!(supervisor.scan(&fx.orch, &rx).await.started, vec![PROJECT]);
    until_running(&fx, true).await;
    for _ in 0..2 {
        let report = supervisor.scan(&fx.orch, &rx).await;
        assert!(report.started.is_empty(), "{report:?}");
        assert_eq!(report.running, vec![PROJECT]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_project_starts_once_the_backstop_wires() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture_with(&bin, &enabled()).await;
    scripted.with(|script| script.backstop_wired = false);
    let (_tx, rx) = live();
    let mut supervisor = Supervisor::default();
    let report = supervisor.scan(&fx.orch, &rx).await;
    assert_eq!(
        report.blocked,
        vec![(PROJECT.to_string(), vec![MissingPort::Backstop])]
    );
    assert!(report.started.is_empty());
    assert!(!fx.orch.merge_queue_driver_running(PROJECT));

    scripted.with(|script| script.backstop_wired = true);
    assert_eq!(supervisor.scan(&fx.orch, &rx).await.started, vec![PROJECT]);
    until_running(&fx, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_project_starts_once_main_enables_the_queue() {
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture_with(&bin, &disabled()).await;
    let (_tx, rx) = live();
    let mut supervisor = Supervisor::default();
    assert!(supervisor.scan(&fx.orch, &rx).await.started.is_empty());

    advance_main(&fx, &enabled());
    assert_eq!(supervisor.scan(&fx.orch, &rx).await.started, vec![PROJECT]);
    until_running(&fx, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_driver_that_exits_is_restarted() {
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture_with(&bin, &enabled()).await;
    let (_tx, rx) = live();
    let mut supervisor = Supervisor::default();
    assert_eq!(supervisor.scan(&fx.orch, &rx).await.started, vec![PROJECT]);
    until_running(&fx, true).await;

    // The driver's own heartbeat sees the queue disabled and stops.
    advance_main(&fx, &disabled());
    until_running(&fx, false).await;
    let report = supervisor.scan(&fx.orch, &rx).await;
    assert!(
        report.started.is_empty() && report.running.is_empty(),
        "{report:?}"
    );

    advance_main(&fx, &enabled());
    assert_eq!(supervisor.scan(&fx.orch, &rx).await.started, vec![PROJECT]);
    until_running(&fx, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_config_that_does_not_load_starts_nothing() {
    let Some(bin) = jj_bin() else { return };
    let config = enabled().replacen("heartbeat: 1s", "heartbeet: 1s", 1);
    let (fx, _scripted) = fixture_with(&bin, &config).await;
    let (_tx, rx) = live();
    let mut supervisor = Supervisor::default();
    let report = supervisor.scan(&fx.orch, &rx).await;
    let [(project, error)] = report.unreadable.as_slice() else {
        panic!("{report:?}");
    };
    assert_eq!(project, PROJECT);
    assert!(error.contains("heartbeet"), "{error}");
    assert!(report.started.is_empty());
    assert!(!fx.orch.merge_queue_driver_running(PROJECT));
}

/// Git failing to read the config at the tip is retried at the same tip, so
/// a repository that recovers starts its driver without main moving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_config_git_could_not_read_is_read_again_at_the_same_tip() {
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture_with(&bin, &enabled()).await;
    let blob = git_stdout(fx._proj.path(), &["rev-parse", "main:.cairn/config.yaml"]);
    let object = fx
        ._proj
        .path()
        .join(".git/objects")
        .join(&blob[..2])
        .join(&blob[2..]);
    let aside = fx._proj.path().join("config-blob-aside");
    std::fs::rename(&object, &aside).expect("the config blob is a loose object");

    let (_tx, rx) = live();
    let mut supervisor = Supervisor::default();
    let report = supervisor.scan(&fx.orch, &rx).await;
    assert_eq!(report.unreadable.len(), 1, "{report:?}");
    assert!(report.started.is_empty());

    std::fs::rename(&aside, &object).unwrap();
    assert_eq!(supervisor.scan(&fx.orch, &rx).await.started, vec![PROJECT]);
    until_running(&fx, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn shutdown_stops_the_supervisor_and_its_drivers() {
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture_with(&bin, &enabled()).await;
    let (tx, rx) = live();
    let handle = cairn_common::task::spawn(supervisor::run(
        fx.orch.clone(),
        rx,
        Duration::from_millis(50),
    ));
    until_running(&fx, true).await;
    tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("the supervisor stops")
        .unwrap();
    assert!(!fx.orch.merge_queue_driver_running(PROJECT));
}
