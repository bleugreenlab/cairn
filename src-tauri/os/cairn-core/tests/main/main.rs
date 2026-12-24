#[cfg(not(feature = "test-utils"))]
compile_error!(
    "cairn-core's tests need `--features test-utils`; `bun run test:rust -p cairn-core` adds it"
);

mod common;

#[cfg(unix)]
pub const LITTER_PROBES: &[&str] = &["effects_checkpoint_loop::rerun_rejects_non_checkpoint"];

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        // WHY: the embedded executor relaunches this binary as its helper, which must
        // dispatch before the seal changes the workload's environment.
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
mod fleet;
mod github_credentials;
mod issue_channel_delivery;
mod issue_outcome;
mod issue_status_resolution;
mod issues;
mod job_continue_recovery;
mod judgment;
// WHY: only the Linux Secret Service keychain backend has a runtime to nest inside.
#[cfg(target_os = "linux")]
mod keychain_runtime;
mod lane_capabilities;
mod lifecycle_stop;
mod mcp_node_question_answer;
mod mcp_node_question_answer_fixtures;
mod mcp_run_execution;
mod mcp_run_execution_fixtures;
mod operator_requests;
mod project_prs;
mod projects;
mod prompt_resume_event;
mod provider_limit_holds;
mod question_late_answer_resume;
mod question_late_answer_resume_fixtures;
mod queued_direct_messages;
mod queued_direct_messages_fixtures;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod rebuilds;
mod routes;
mod runs;
mod runtime;
mod search;
mod secret_crossings;
mod secret_crossings_fixtures;
mod security;
mod stale_run_reaper;
mod synthetic_continuation_event;
mod tenet_ruling_import;
mod tenet_ruling_import_fixtures;
mod tenets;
#[cfg(unix)]
mod test_litter;
mod thread_dormancy;
mod threads;
mod todos;
mod transitions;
mod watch_attention;
mod watch_attention_fixtures;
mod web_providers;

mod authorization;
mod embeddings;
mod messages;
mod publications;

mod backends;
