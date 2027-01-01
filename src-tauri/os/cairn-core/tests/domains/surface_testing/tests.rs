use cairn_core::internal::orchestrator::Orchestrator;
use std::panic::AssertUnwindSafe;
use std::process::Output;
use std::sync::Arc;
use std::time::Duration;

use cairn_core::execution::delegation::runtime::spawn::journal_replay_testing;
use cairn_core::surface_testing::TRIPWIRE_EXIT_CODE;

const CHILD: &str = "CAIRN_TEST_TRIPWIRE_CHILD";
const REACHED: &str = "without installing its host";

async fn orch_with_db() -> Orchestrator {
    let (orch, _) = journal_replay_testing::orch_with_db().await;
    crate::common::unit_test_defaults(&orch);
    orch
}

fn in_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

async fn run_child(test: &str) -> Output {
    let module = module_path!().split_once("::").unwrap().1;
    let test = format!("{module}::{test}");
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .kill_on_drop(true)
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
        .env(CHILD, "1");
    tokio::time::timeout(Duration::from_secs(60), command.output())
        .await
        .expect("child test process hung")
        .unwrap()
}

fn assert_tripped(child: &Output, surface: &str, method: &str) {
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert_eq!(
        child.status.code(),
        Some(TRIPWIRE_EXIT_CODE),
        "the reach did not fail the child test:\n{stderr}"
    );
    assert!(
        stderr.contains(&format!(
            "reached the {surface} surface ({method}) {REACHED}"
        )),
        "the child's stderr does not name the reach:\n{stderr}"
    );
    assert!(
        stderr.contains("stack backtrace:"),
        "the report carries no backtrace:\n{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resource_reach_from_a_spawned_task_fails_the_test() {
    if in_child() {
        let orch = Arc::new(orch_with_db().await);
        let task = cairn_common::task::spawn(async move {
            orch.resources().references_block(&orch, "x").await
        });
        let _ = task.await;
        return;
    }
    let child = run_child("a_resource_reach_from_a_spawned_task_fails_the_test").await;
    assert_tripped(&child, "resource", "references_block");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_callback_reach_from_a_std_thread_fails_the_test() {
    if in_child() {
        let orch = Arc::new(orch_with_db().await);
        let thread = std::thread::spawn(move || {
            drop(orch.callbacks().stop_terminal_by_session(&orch, "session"));
        });
        let _ = thread.join();
        return;
    }
    let child = run_child("a_callback_reach_from_a_std_thread_fails_the_test").await;
    assert_tripped(&child, "callback", "stop_terminal_by_session");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_reach_under_catch_unwind_fails_the_test() {
    if in_child() {
        let orch = orch_with_db().await;
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
            drop(orch.pr().observe_external_resolutions(&orch, "p", "branch"));
        }));
        return;
    }
    let child = run_child("a_pull_request_reach_under_catch_unwind_fails_the_test").await;
    assert_tripped(&child, "pull-request", "observe_external_resolutions");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_test_that_never_reaches_a_surface_passes() {
    if in_child() {
        let orch = Arc::new(orch_with_db().await);
        let in_task = orch.clone();
        cairn_common::task::spawn(async move { drop(in_task) })
            .await
            .unwrap();
        std::thread::spawn(move || drop(orch)).join().unwrap();
        return;
    }
    let child = run_child("a_test_that_never_reaches_a_surface_passes").await;
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "the child test failed:\n{stderr}");
    assert!(!stderr.contains(REACHED), "{stderr}");
}
