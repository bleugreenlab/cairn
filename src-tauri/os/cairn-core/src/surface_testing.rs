//! The surface hosts a test builds its orchestrator with.
//!
//! The resource, callback and pull-request surfaces live above the engine, in
//! cairn-resources, cairn-mcp and cairn-pr. A test binary [`install_surface_ports`]
//! the real hosts it exercises before any test runs; every slot it leaves
//! uninstalled is a tripwire that ends the test process the moment any method
//! is called. A panic would not do: most orchestrator work runs off the test
//! thread, where tokio turns a panic into a `JoinError` a detached handle
//! drops, a `std::thread` dies without failing anything, and a `catch_unwind`
//! supervisor swallows it. Ending the process fails the test from any thread or
//! task, because nextest runs each test in its own process.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use futures_util::future::BoxFuture;

use crate::callback::{
    dispatch_types::DispatchOutput, port::CallbackPort, types::McpCallbackRequest,
};
use crate::execution::terminal_refs::StopOutcome;
use crate::merge_requests::{
    port::PrPort,
    resolution::{MergePrecondition, PrResolutionAttribution},
};
use crate::models::{ActionRun, PrCache};
use crate::orchestrator::Orchestrator;
use crate::resource_support::testing::ResourceTripwire;
use crate::security::ObservedSafe;
use crate::surface_ports::SurfacePorts;
use crate::transitions::Resolution;
use cairn_core_base::storage::LocalDb;

static INSTALLED: OnceLock<SurfacePorts> = OnceLock::new();

pub fn install_surface_ports(ports: SurfacePorts) {
    assert!(
        INSTALLED.set(ports).is_ok(),
        "surface hosts installed twice"
    );
}

pub fn surface_ports() -> SurfacePorts {
    INSTALLED.get().cloned().unwrap_or_else(tripwires)
}

pub fn tripwires() -> SurfacePorts {
    SurfacePorts {
        resources: Arc::new(ResourceTripwire),
        callbacks: Arc::new(CallbackTripwire),
        pr: Arc::new(PrTripwire),
    }
}

/// The exit status of a test process that reached an uninstalled surface.
pub(crate) const TRIPWIRE_EXIT_CODE: i32 = 86;

/// Report a reach of an uninstalled `surface` host on stderr and end the process.
///
/// The report is written straight to the stderr descriptor, not through
/// `eprintln!`, whose output libtest captures and would lose when the process
/// ends. Off the test thread the backtrace is the only pointer back to the
/// production call site. The process exits rather than aborts so that no core
/// dump is written per tripped test.
///
/// Under nextest this fails exactly the test that reached the surface. Under a
/// plain `cargo test`, where one process runs many tests, it ends the whole
/// binary's run, with the report as its last output.
pub(crate) fn tripped(surface: &str, method: &str) -> ! {
    use std::io::Write;
    let report = format!(
        "this test reached the {surface} surface ({method}) without installing its host\n\
         reached from thread '{}'\n\
         stack backtrace:\n{}\n",
        std::thread::current().name().unwrap_or("<unnamed>"),
        std::backtrace::Backtrace::force_capture(),
    );
    {
        let mut stderr = std::io::stderr().lock();
        let _ = stderr.write_all(report.as_bytes());
        let _ = stderr.flush();
    }
    std::process::exit(TRIPWIRE_EXIT_CODE)
}

struct CallbackTripwire;
struct PrTripwire;

impl CallbackPort for CallbackTripwire {
    fn dispatch_tool<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, ObservedSafe<DispatchOutput>> {
        tripped("callback", "dispatch_tool")
    }

    fn replay_approved_callback<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        tripped("callback", "replay_approved_callback")
    }

    fn read_for_page_owner<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        tripped("callback", "read_for_page_owner")
    }

    fn write_gated_rows<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        tripped("callback", "write_gated_rows")
    }

    fn stop_terminal_for_resolution<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Resolution,
    ) -> BoxFuture<'a, Result<StopOutcome, String>> {
        tripped("callback", "stop_terminal_for_resolution")
    }

    fn finalize_exited_terminal_capture<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        tripped("callback", "finalize_exited_terminal_capture")
    }

    fn ensure_discord_thread_surface<'a>(
        &'a self,
        _: &'a LocalDb,
        _: u64,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("callback", "ensure_discord_thread_surface")
    }

    fn stop_terminal_by_session<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<StopOutcome, String>> {
        tripped("callback", "stop_terminal_by_session")
    }
}

impl PrPort for PrTripwire {
    fn handle_pr_node<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a ActionRun,
        _: HashMap<String, serde_json::Value>,
    ) -> BoxFuture<'a, Result<crate::merge_requests::port::PrOpened, String>> {
        tripped("pull-request", "handle_pr_node")
    }

    fn open_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a str,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a str,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<crate::merge_requests::port::PrOpened, String>> {
        tripped("pull-request", "open_pr_for_job")
    }

    fn refresh_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<PrCache, String>> {
        tripped("pull-request", "refresh_pr_for_job")
    }

    fn merge_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Option<String>,
        _: Option<PrResolutionAttribution>,
        _: Option<MergePrecondition>,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("pull-request", "merge_pr_for_job")
    }

    fn close_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Option<PrResolutionAttribution>,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("pull-request", "close_pr_for_job")
    }

    fn pr_publish_input_revision<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a ActionRun,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        tripped("pull-request", "pr_publish_input_revision")
    }

    fn observe_external_resolutions<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, ()> {
        tripped("pull-request", "observe_external_resolutions")
    }
}

#[cfg(test)]
mod tests {
    //! Each test re-runs itself in a child process, where the scenario runs
    //! and may end the process; the parent judges the child's outcome. This
    //! binary installs no host, so every surface is a tripwire, and each test
    //! reaches a different surface by a different escape route.

    use std::panic::AssertUnwindSafe;
    use std::process::Output;
    use std::sync::Arc;
    use std::time::Duration;

    use super::TRIPWIRE_EXIT_CODE;
    use crate::execution::delegation::runtime::spawn::journal_replay_testing::orch_with_db;

    const CHILD: &str = "CAIRN_TEST_TRIPWIRE_CHILD";
    const REACHED: &str = "without installing its host";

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
            let orch = Arc::new(orch_with_db().await.0);
            let task = cairn_common::task::spawn(async move {
                orch.resources().references_block(&orch, "x").await
            });
            // A swallowed JoinError, as a detached or ignored handle leaves it.
            let _ = task.await;
            return;
        }
        let child = run_child("a_resource_reach_from_a_spawned_task_fails_the_test").await;
        assert_tripped(&child, "resource", "references_block");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_callback_reach_from_a_std_thread_fails_the_test() {
        if in_child() {
            let orch = Arc::new(orch_with_db().await.0);
            let thread = std::thread::spawn(move || {
                // The call itself reaches the surface; its future is never polled.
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
            let orch = orch_with_db().await.0;
            // A supervisor that swallows a panic cannot swallow the reach.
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
            let orch = Arc::new(orch_with_db().await.0);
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
}
