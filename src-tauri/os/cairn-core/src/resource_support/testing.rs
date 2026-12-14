//! The resource port a test builds its orchestrator with.
//!
//! The resource surface lives above the engine, in cairn-resources, so a
//! cairn-core test cannot reach it. In a cairn-core test binary [`port`] is a
//! tripwire that ends the test process the moment any method is called: a test
//! that trips it exercises the resource surface and belongs in cairn-resources.
//! A panic would not do: most orchestrator work runs off the test thread, where
//! tokio turns a panic into a `JoinError` a detached handle drops, a
//! `std::thread` dies without failing anything, and a `catch_unwind`
//! supervisor swallows it. Ending the process fails the test from any thread or
//! task, because nextest runs each test in its own process. The cairn-resources
//! test binaries [`install`] the real port before any test runs, so the
//! cairn-core fixtures they share serve the surface instead.

use std::sync::{Arc, OnceLock};

use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use cairn_platform::stack::BoxFuture;

use super::blocking::{BlockingGroupOutcome, BlockingKind};
use super::channels::ConversationRow;
use super::port::{NormalizedPayloads, ResourcePort};
use super::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationResult, ResourceTargetHash, SeedPolicy, ThreadSeed,
};
use crate::authorization::prepare::Prepared;
use crate::config::pack;
use crate::db_records::DbJob;
use crate::execution::jobs::liveness::WorkObserver;
use crate::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use crate::orchestrator::{JjStoreGuard, Orchestrator};
use crate::storage::{AdHocRead, DbResult, LocalDb};

static INSTALLED: OnceLock<Arc<dyn ResourcePort>> = OnceLock::new();

/// Serve every orchestrator this test binary builds with `port`. Called once,
/// before any test runs, by a binary that links the real surface; a later
/// call is ignored.
pub fn install(port: Arc<dyn ResourcePort>) {
    let _ = INSTALLED.set(port);
}

/// The resource port a test passes to the orchestrator builder: the one its
/// binary installed, or the tripwire.
pub fn port() -> Arc<dyn ResourcePort> {
    INSTALLED
        .get()
        .cloned()
        .unwrap_or_else(|| Arc::new(Tripwire))
}

struct Tripwire;

/// The exit status of a test process that reached the resource surface.
const TRIPWIRE_EXIT_CODE: i32 = 86;

/// Report the reach on stderr and end the process.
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
fn tripped(method: &str) -> ! {
    use std::io::Write;
    let report = format!(
        "this cairn-core test reached the resource surface ({method}); it belongs in cairn-resources\n\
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

impl ResourcePort for Tripwire {
    fn read_resource<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a str,
    ) -> BoxFuture<'a, String> {
        tripped("read_resource")
    }
    fn produce_resource<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a str,
    ) -> BoxFuture<'a, RenderedResource> {
        tripped("produce_resource")
    }
    fn read_statuses<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a [&'a str],
    ) -> BoxFuture<'a, Vec<Result<String, String>>> {
        tripped("read_statuses")
    }
    fn normalize_payloads<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a mut [ChangeItem],
    ) -> BoxFuture<'a, NormalizedPayloads> {
        tripped("normalize_payloads")
    }
    fn dispatch_change<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: usize,
        _: &'a ChangeItem,
        _: bool,
        _: Option<&'a JjStoreGuard>,
    ) -> BoxFuture<'a, ResourceMutationResult<ResourceAppliedChange>> {
        tripped("dispatch_change")
    }
    fn hash_target<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a ChangeItem,
    ) -> BoxFuture<'a, Result<ResourceTargetHash, String>> {
        tripped("hash_target")
    }
    fn project_write_crossing<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a ChangeItem,
    ) -> BoxFuture<'a, Option<ProjectCrossing>> {
        tripped("project_write_crossing")
    }
    fn run_blocking_group<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a [ChangeItem],
        _: &'a [usize],
        _: BlockingKind,
    ) -> BoxFuture<'a, BlockingGroupOutcome> {
        tripped("run_blocking_group")
    }
    fn item_authorities<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a ChangeItem,
    ) -> BoxFuture<'a, Vec<Prepared>> {
        tripped("item_authorities")
    }
    fn asking_thread_id<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, Option<String>> {
        tripped("asking_thread_id")
    }
    fn references_block<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Option<String>> {
        tripped("references_block")
    }
    fn resolve_reference<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Option<ReferenceEntry>> {
        tripped("resolve_reference")
    }
    fn run_condition_sql<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
    ) -> BoxFuture<'a, DbResult<(String, usize, Option<usize>)>> {
        tripped("run_condition_sql")
    }
    fn agent_sql_read<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a [QueryParam],
    ) -> BoxFuture<'a, AdHocRead> {
        tripped("agent_sql_read")
    }
    fn open_thread_store<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, Result<Option<Arc<LocalDb>>, String>> {
        tripped("open_thread_store")
    }
    fn configured_conversations<'a>(
        &'a self,
        _: &'a Orchestrator,
    ) -> BoxFuture<'a, Vec<ConversationRow>> {
        tripped("configured_conversations")
    }
    fn operator_read<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("operator_read")
    }
    fn operator_write<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: ChangeMode,
        _: Option<serde_json::Value>,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("operator_write")
    }
    fn compose_node_seed<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DbJob,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>> {
        tripped("compose_node_seed")
    }
    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: i64,
        _: SeedPolicy,
        _: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>> {
        tripped("compose_thread_seed_with_policy")
    }
    fn compose_replacement_seed<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DbJob,
        _: &'a crate::resource_support::values::ReplacementCut,
        _: i64,
        _: SeedPolicy,
        _: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("compose_replacement_seed")
    }
    fn reseed_verbatim_baseline_bytes<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>> {
        tripped("reseed_verbatim_baseline_bytes")
    }
    fn era_source_digest<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: i64,
        _: i64,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("era_source_digest")
    }
    fn question_view<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: QuestionRef<'a>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>> {
        tripped("question_view")
    }
    fn install_library_entry(
        &self,
        _: &Orchestrator,
        _: &pack::library::LibrarySource,
        _: &pack::library::VerifiedIndex,
        _: &str,
        _: Option<&pack::PackLock>,
    ) -> Result<PackMutationResult, String> {
        tripped("install_library_entry")
    }
}

#[cfg(test)]
mod tests {
    //! Each test re-runs itself in a child process, where the scenario runs
    //! and may end the process; the parent judges the child's outcome.

    use std::process::Output;
    use std::sync::Arc;
    use std::time::Duration;

    use super::{port, TRIPWIRE_EXIT_CODE};
    use crate::execution::delegation::runtime::spawn::journal_replay_testing::orch_with_db;

    const CHILD: &str = "CAIRN_TEST_TRIPWIRE_CHILD";
    const REACHED: &str = "reached the resource surface";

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

    fn assert_tripped(child: &Output, method: &str) {
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert_eq!(
            child.status.code(),
            Some(TRIPWIRE_EXIT_CODE),
            "the reach did not fail the child test:\n{stderr}"
        );
        assert!(
            stderr.contains(&format!("{REACHED} ({method})")),
            "the child's stderr does not name the reach:\n{stderr}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reach_from_a_spawned_task_fails_the_test() {
        if in_child() {
            let orch = Arc::new(orch_with_db().await.0);
            let task = cairn_common::task::spawn(async move {
                let port = port();
                port.references_block(&orch, "x").await
            });
            // A swallowed JoinError, as a detached or ignored handle leaves it.
            let _ = task.await;
            return;
        }
        let child = run_child("a_reach_from_a_spawned_task_fails_the_test").await;
        assert_tripped(&child, "references_block");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reach_from_a_std_thread_fails_the_test() {
        if in_child() {
            let orch = Arc::new(orch_with_db().await.0);
            let thread = std::thread::spawn(move || {
                // The call itself reaches the surface; its future is never polled.
                drop(port().references_block(&orch, "x"));
            });
            let _ = thread.join();
            return;
        }
        let child = run_child("a_reach_from_a_std_thread_fails_the_test").await;
        assert_tripped(&child, "references_block");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_test_that_never_reaches_the_surface_passes() {
        if in_child() {
            let orch = Arc::new(orch_with_db().await.0);
            let in_task = orch.clone();
            cairn_common::task::spawn(async move { drop(in_task) })
                .await
                .unwrap();
            std::thread::spawn(move || drop(orch)).join().unwrap();
            return;
        }
        let child = run_child("a_test_that_never_reaches_the_surface_passes").await;
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert!(child.status.success(), "the child test failed:\n{stderr}");
        assert!(!stderr.contains(REACHED), "{stderr}");
    }
}
