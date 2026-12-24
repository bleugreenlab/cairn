use cairn_common::task::spawn_onto;
use std::sync::mpsc;
use std::time::Duration;

fn must_not_fail() -> impl FnOnce() + Send + 'static {
    || panic!("on_spawn_failure must not fire when a runtime is available")
}

#[test]
fn runs_without_any_runtime() {
    assert!(
        tokio::runtime::Handle::try_current().is_err(),
        "a plain #[test] must have no ambient runtime to exercise the detached-thread path"
    );
    let (tx, rx) = mpsc::channel();
    spawn_onto(
        None,
        async move {
            tx.send(()).unwrap();
        },
        must_not_fail(),
    );
    rx.recv_timeout(Duration::from_secs(5))
        .expect("detached task should complete without any runtime");
}

async fn spawns_a_child_that_reports_later(report: mpsc::Sender<()>) {
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = report.send(());
    });
}

#[test]
fn what_a_detached_task_spawns_outlives_it_on_a_lasting_runtime() {
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn({
        let host = host.handle().clone();
        move || {
            spawn_onto(
                Some(&host),
                spawns_a_child_that_reports_later(tx),
                must_not_fail(),
            )
        }
    })
    .join()
    .unwrap();
    rx.recv_timeout(Duration::from_secs(5))
        .expect("the child must finish after its parent returned");
}

#[test]
fn what_a_detached_task_spawns_dies_with_a_runtime_built_for_it() {
    let (tx, rx) = mpsc::channel();
    spawn_onto(None, spawns_a_child_that_reports_later(tx), must_not_fail());
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "the child is dropped, and its sender with it, when the parent's runtime drops"
    );
}
