use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use futures_util::future::BoxFuture;

use crate::address_read::SearchSnapshot;
use crate::callback::{
    dispatch_types::DispatchOutput, port::CallbackPort, types::McpCallbackRequest,
};
use crate::execution::checkpoints::ConfirmError;
use crate::execution::filing::{ExecutionFiling, StartedExecution};
use crate::execution::recipe::LaunchIntent;
use crate::execution::terminal_refs::StopOutcome;
use crate::inference_port::{InferencePort, SavedProfile};
use crate::merge_requests::port::{PrOpened, PrPort};
use crate::models::{ActionRun, PrCache};
use crate::models::{BranchTarget, Continuity};
use crate::orchestrator::Orchestrator;
use crate::publication_port::{PublicationPort, StartRequest};
use crate::resource_support::testing::ResourceTripwire;
use crate::routes::TriggerClause;
use crate::search_port::{IssueMatches, SearchPort};
use crate::security::ObservedSafe;
use crate::surface_ports::SurfacePorts;
use crate::transitions::Resolution;
use crate::upstream::{
    CheckedContribution, ContributionRef, CutOntoRef, CutSourceRef, ResolvedCut, UpstreamPort,
};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    ActorFacts, ContributionAct, ContributionDraft, FiledOperatorRequest, RequestAcceptance,
};
use cairn_common::upstream_base::UpstreamBase;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::merge_requests::resolution::{MergePrecondition, PrResolutionAttribution};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::requests::SettlementOutcome;
use cairn_fleet::models::{records::Heads, DeploymentControl};
use cairn_inference::control::Request;
use cairn_inference::DeploymentId;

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
        inference: Arc::new(InferenceTripwire),
        pr: Arc::new(PrTripwire),
        publications: Arc::new(PublicationTripwire),
        search: Arc::new(SearchTripwire),
        upstream: Arc::new(UpstreamTripwire),
    }
}

pub(crate) const TRIPWIRE_EXIT_CODE: i32 = 86;

// WHY: a panic off the test thread is swallowed (a dropped tokio JoinError, a
// dying std::thread, a catch_unwind supervisor), so a tripwire ends the process,
// which nextest scopes to one test. The report bypasses `eprintln!`, which libtest
// captures and loses at exit, and the process exits rather than aborts so no
// core dump is written per tripped test.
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
struct InferenceTripwire;
struct PrTripwire;
struct PublicationTripwire;
struct SearchTripwire;
struct UpstreamTripwire;

impl UpstreamPort for UpstreamTripwire {
    fn start(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    fn check<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Option<i32>,
        _: &'a ContributionRef,
        _: Option<BranchTarget>,
        _: Option<&'a Continuity>,
    ) -> BoxFuture<'a, Result<CheckedContribution, String>> {
        tripped("upstream", "check")
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_cut<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a [CutSourceRef],
        _: Option<&'a CutOntoRef>,
        _: Option<BranchTarget>,
        _: Option<&'a Continuity>,
        _: bool,
    ) -> BoxFuture<'a, Result<ResolvedCut, String>> {
        tripped("upstream", "resolve_cut")
    }

    #[allow(clippy::too_many_arguments)]
    fn file<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a CallbackRequest,
        _: &'a str,
        _: i32,
        _: CheckedContribution,
        _: ExecutionFiling,
        _: Option<Continuity>,
        _: LaunchIntent,
        _: Vec<TriggerClause>,
    ) -> BoxFuture<'a, Result<StartedExecution, String>> {
        tripped("upstream", "file")
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_step<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a str,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a str,
        _: &'a UpstreamBase,
        _: &'a str,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>> {
        tripped("upstream", "publish_step")
    }

    fn rearm_step<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("upstream", "rearm_step")
    }

    fn freeze<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a CallbackRequest,
        _: bool,
        _: Option<ContributionAct>,
        _: Option<&'a ContributionDraft>,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("upstream", "freeze")
    }

    fn filing_facts<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Option<&'a ContributionDraft>,
    ) -> BoxFuture<'a, Result<ActorFacts, String>> {
        tripped("upstream", "filing_facts")
    }

    fn record_draft<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a FiledOperatorRequest,
        _: &'a ContributionDraft,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("upstream", "record_draft")
    }

    fn refuse_unready(&self, _: &RequestAcceptance) -> Result<(), String> {
        tripped("upstream", "refuse_unready")
    }

    fn request_settled<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: SettlementOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn requested_check<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a str,
        _: &'a str,
        _: Option<&'a ConfigRevision>,
    ) -> BoxFuture<'a, Result<(String, ConfigRevision), String>> {
        tripped("upstream", "requested_check")
    }
}

impl InferencePort for InferenceTripwire {
    fn start_control(&self, _: &Orchestrator) {}

    fn start_recovery(&self, _: &Orchestrator) {}

    fn job_ended(&self, _: &Orchestrator, _: &str) {}

    fn operator_stopped(&self, _: &Orchestrator, _: &str) {}

    fn issue_resolved<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn admit_launch<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn mark_run<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(async { Ok(None) })
    }

    fn before_confirm<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<SavedProfile>, ConfirmError>> {
        Box::pin(async { Ok(None) })
    }

    fn after_confirm<'a>(&'a self, _: &'a Orchestrator, _: &'a SavedProfile) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn control(&self) -> &dyn DeploymentControl {
        self
    }
}

impl DeploymentControl for InferenceTripwire {
    fn request<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a dyn Heads,
        _: &'a str,
        _: Request,
        _: i64,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("inference", "request")
    }

    fn launch<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a dyn Heads,
        _: &'a DeploymentId,
        _: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("inference", "launch")
    }

    fn note_waiting<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DeploymentId,
        _: String,
        _: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("inference", "note_waiting")
    }

    fn note_withheld<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DeploymentId,
        _: String,
        _: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("inference", "note_withheld")
    }

    fn refuse<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DeploymentId,
        _: String,
        _: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        tripped("inference", "refuse")
    }
}

impl PublicationPort for PublicationTripwire {
    fn boot<'a>(&'a self, _: &'a Orchestrator) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn note_base_advance(&self, _: &Orchestrator, _: &str) {}

    fn start<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: StartRequest,
    ) -> BoxFuture<'a, Result<cairn_db::storage::publications::Started, String>> {
        tripped("publication", "start")
    }

    fn started_by<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<cairn_db::storage::publications::Started>, String>> {
        tripped("publication", "started_by")
    }
}

impl SearchPort for SearchTripwire {
    fn reserve_records(&self, _: &Orchestrator) {}

    fn start<'a>(&'a self, _: &'a Orchestrator) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn note_base_advance(&self, _: &Orchestrator, _: &str, _: &str, _: &str) {}

    fn issue_matches(
        &self,
        _: &cairn_db::storage::SearchIndex,
        _: &str,
        _: &[String],
        _: Option<i64>,
        _: Vec<String>,
        _: usize,
    ) -> Result<IssueMatches, String> {
        tripped("search", "issue_matches")
    }

    fn stored_snapshot<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: i64,
    ) -> BoxFuture<'a, Result<Option<SearchSnapshot>, String>> {
        tripped("search", "stored_snapshot")
    }
}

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

#[derive(Default)]
#[doc(hidden)]
pub struct OutsideResolutionReads {
    reads: std::sync::Mutex<Vec<(String, String)>>,
}

impl OutsideResolutionReads {
    #[doc(hidden)]
    pub fn surface_ports(self: &Arc<Self>) -> SurfacePorts {
        SurfacePorts {
            pr: self.clone(),
            ..surface_ports()
        }
    }

    #[doc(hidden)]
    pub async fn expect_read(&self, project_id: &str, branch: &str) {
        let wanted = (project_id.to_string(), branch.to_string());
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if self.reads.lock().unwrap().contains(&wanted) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the sync never asked for outside resolutions on {wanted:?}; it asked for {:?}",
                self.reads.lock().unwrap()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

impl PrPort for OutsideResolutionReads {
    fn handle_pr_node<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a ActionRun,
        _: HashMap<String, serde_json::Value>,
    ) -> BoxFuture<'a, Result<PrOpened, String>> {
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
    ) -> BoxFuture<'a, Result<PrOpened, String>> {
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
        project_id: &'a str,
        branch: &'a str,
    ) -> BoxFuture<'a, ()> {
        self.reads
            .lock()
            .unwrap()
            .push((project_id.to_string(), branch.to_string()));
        Box::pin(async {})
    }
}

pub async fn sparks_db(name: &str) -> cairn_core_base::storage::LocalDb {
    crate::security::secret_store::open_for_test();
    cairn_fleet::models::records::testing::seeded_sparks_db(name).await
}

#[cfg(test)]
mod tests {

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
