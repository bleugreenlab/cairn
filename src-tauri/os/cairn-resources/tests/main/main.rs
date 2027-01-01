// WHY: common, test_litter and the *_fixtures modules are compiled into cairn-core's test binary
// too, which cannot reach cairn-mcp's callback surface; fixtures that need it live in
// callback_fixtures.
#[path = "../../../cairn-core/tests/main/common/mod.rs"]
mod common;

#[cfg(unix)]
pub const LITTER_PROBES: &[&str] =
    &["mcp_file_changes::change_rejects_malformed_diff_before_apply"];

#[cfg(unix)]
#[path = "../../../cairn-core/tests/main/test_litter.rs"]
mod test_litter;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        // WHY: the embedded executor relaunches this binary as its helper, and dispatching after
        // the seal would change the workload's environment.
        #[cfg(unix)]
        if let Some(exit) = cairn_exec::launch_broker::dispatch_helper() {
            std::process::exit(if exit == std::process::ExitCode::SUCCESS { 0 } else { 1 });
        }
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        cairn_core::surface_testing::install_surface_ports(cairn_resources::testing::test_surface_ports());
    }
}

mod artifact_confirm_authority;
mod artifact_revision_delivery;
// WHY: this needs cairn_exec, a dev-dependency cairn-core cannot expose through test-utils.
#[path = "../../../cairn-core/tests/domains/attached_executor.rs"]
mod attached_executor;
mod authority_protected_document;
#[cfg(unix)]
mod batch_relay_reconnect;
mod call_shapes;
mod callback_fixtures;
mod client_revocation;
mod coordinator_attention;
#[path = "../../../cairn-core/tests/main/coordinator_attention_fixtures.rs"]
mod coordinator_attention_fixtures;
mod ctx_self_lifecycle;
mod execution_supersession;
#[path = "../../../cairn-core/tests/main/execution_supersession_fixtures.rs"]
mod execution_supersession_fixtures;
mod fenced_command_direct_run;
mod from_core;
mod grant_revocation;
mod installation_read;
#[cfg(unix)]
mod launch_credentials;
mod library_layer_writes;
mod mcp_attachment_resources;
mod mcp_config_resources;
mod mcp_file_changes;
mod mcp_issue_resources;
mod mcp_node_permission_answer;
mod mcp_node_question_answer;
#[path = "../../../cairn-core/tests/main/mcp_node_question_answer_fixtures.rs"]
mod mcp_node_question_answer_fixtures;
mod mcp_openrouter_suspend;
mod mcp_pr_action_dispatch;
mod mcp_registry_fence;
mod mcp_run_execution;
#[path = "../../../cairn-core/tests/main/mcp_run_execution_fixtures.rs"]
mod mcp_run_execution_fixtures;
mod mcp_skill_resources;
mod multi_recipient_messages;
mod node_scratch_acceptance;
mod node_scratch_acceptance_fixtures;
mod node_scratch_write;
mod operator_compact;
#[cfg(unix)]
mod pictures_mid_turn;
mod placed_mcp_stdio;
mod pr_actions;
#[path = "../../../cairn-pr/tests/main/pr_actions_fixtures.rs"]
mod pr_actions_fixtures;
mod question_late_answer_resume;
#[path = "../../../cairn-core/tests/main/question_late_answer_resume_fixtures.rs"]
mod question_late_answer_resume_fixtures;
mod queued_direct_messages;
#[path = "../../../cairn-core/tests/main/queued_direct_messages_fixtures.rs"]
mod queued_direct_messages_fixtures;
mod read_fence_grep_parity;
mod recorded_calls;
mod relay_only_refusals;
mod repeat_reads;
mod run_fence_suspend_resume;
mod run_fence_suspend_resume_fixtures;
mod run_ownership_fence;
mod scoped_tool_resources;
mod scoped_tool_runs;
mod secret_crossings;
#[path = "../../../cairn-core/tests/main/secret_crossings_fixtures.rs"]
mod secret_crossings_fixtures;
mod stack_headroom;
mod submission_lifecycle;
mod tenet_ruling_import;
#[path = "../../../cairn-core/tests/main/tenet_ruling_import_fixtures.rs"]
mod tenet_ruling_import_fixtures;
mod terminal_exit_wakes;
mod thread_address_migration;
mod thread_buckets;
mod thread_db_grants;
mod thread_db_resources;
mod thread_db_rows;
mod thread_record_lifecycle;
mod thread_task_resources;
mod without_colocated_executor;
mod write_home_relative_batch;
