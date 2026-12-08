//! Single merged integration-test binary for cairn-core.
//!
//! Each module below was previously its own top-level `tests/*.rs` file and
//! therefore its own integration-test crate — 49 separate link steps per
//! build. Merging them into one binary cuts that to a single link. Test
//! names gain the module prefix (e.g. `todos::create_and_list`); nextest
//! substring filters keep matching, and `--test main` selects the binary.

#[cfg(not(feature = "test-utils"))]
compile_error!(
    "cairn-core's tests need `--features test-utils`; `bun run test:rust -p cairn-core` adds it"
);

mod common;

/// What this binary's fixtures answer resources through: nothing. A cairn-core
/// test that reaches the resource surface panics naming where it belongs.
pub fn resource_port(
) -> std::sync::Arc<dyn cairn_core::internal::resource_support::port::ResourcePort> {
    cairn_core::internal::resource_support::testing::port()
}

/// The tests `test_litter` runs in a child: this one serves the executor
/// callback socket.
#[cfg(unix)]
pub const LITTER_PROBES: &[&str] = &["effects_checkpoint_loop::rerun_rejects_non_checkpoint"];

// Seal this binary away from every live Cairn home before any test runs (see
// `cairn_common::test_seal`), handing the provisioned `tursodb` across first,
// because the seal moves the homes its cache is found under.
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        // The embedded executor relaunches this binary as its authenticated
        // helper. Dispatch before the seal changes the workload's environment.
        #[cfg(unix)]
        if let Some(exit) = cairn_exec::launch_broker::dispatch_helper() {
            std::process::exit(if exit == std::process::ExitCode::SUCCESS { 0 } else { 1 });
        }
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}

mod account;
mod accumulator;
mod action_runs;
mod artifact_seen;
#[cfg(unix)]
mod batch_relay_reconnect;
mod concurrent_job_launch;
mod condition;
mod config_scope;
mod continue_job_queue;
mod coordinator_attention;
mod coordinator_attention_fixtures;
mod disclosure_remediation;
mod effects_checkpoint;
mod effects_checkpoint_loop;
mod embeddings_db;
mod execution_dag;
mod execution_job_creation;
mod execution_lock;
mod execution_supersession;
mod execution_supersession_fixtures;
mod executor_offer_lifecycle;
mod github_credentials;
mod issue_channel_delivery;
mod issue_outcome;
mod issue_status_resolution;
mod issues;
mod job_continue_recovery;
mod repeat_reads;
// Linux-only: it pins the feature choice behind the Linux Secret Service
// backend, and no other platform's keychain has a runtime to nest inside.
#[cfg(target_os = "linux")]
mod keychain_runtime;
mod lane_capabilities;
#[cfg(unix)]
mod launch_credentials;
mod lifecycle_stop;
mod mcp_node_question_answer;
mod mcp_node_question_answer_fixtures;
mod mcp_run_execution;
mod mcp_run_execution_fixtures;
mod node_scratch_acceptance_fixtures;
mod pr_actions;
mod pr_actions_fixtures;
mod project_prs;
mod projects;
mod prompt_resume_event;
mod provider_limit_holds;
mod question_late_answer_resume;
mod question_late_answer_resume_fixtures;
mod queued_direct_messages;
mod queued_direct_messages_fixtures;
mod read_fence_grep_parity;
mod run_fence_suspend_resume;
mod runs;
mod runtime;
mod secret_crossings;
mod secret_crossings_fixtures;
mod source_structure;
mod stale_run_reaper;
mod synthetic_continuation_event;
mod tenet_ruling_import;
mod tenet_ruling_import_fixtures;
#[cfg(unix)]
mod test_litter;
mod thread_dormancy;
mod todos;
mod transitions;
mod watch_attention;
