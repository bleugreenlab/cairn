//! cairn-resources' integration-test binary: tests that drive the engine through
//! the tool surface and so reach the resource surface. They shared cairn-core's
//! `tests/main` binary until that surface left cairn-core, and still share its
//! fixtures: `common`, `test_litter` and the `*_fixtures` modules are compiled
//! into both binaries, each binary supplying the resource port its fixtures
//! build orchestrators with.

#[path = "../../../cairn-core/tests/main/common/mod.rs"]
mod common;

/// What this binary's fixtures answer resources through: the real surface.
pub fn resource_port(
) -> std::sync::Arc<dyn cairn_core::internal::resource_support::port::ResourcePort> {
    std::sync::Arc::new(cairn_resources::ResourcesHost)
}

/// The tests `test_litter` runs in a child: this one provisions a project
/// repository for a file change.
#[cfg(unix)]
pub const LITTER_PROBES: &[&str] =
    &["mcp_file_changes::change_rejects_malformed_diff_before_apply"];

#[cfg(unix)]
#[path = "../../../cairn-core/tests/main/test_litter.rs"]
mod test_litter;

// Seal this binary away from every live Cairn home before any test runs (see
// `cairn_common::test_seal`).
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
        // cairn-core's test-utils fixtures build their orchestrators with
        // `resource_support::testing::port()`; here that is the real surface.
        cairn_core::internal::resource_support::testing::install(std::sync::Arc::new(
            cairn_resources::ResourcesHost,
        ));
    }
}

mod artifact_confirm_authority;
mod artifact_revision_delivery;
mod authority_protected_document;
mod coordinator_attention;
#[path = "../../../cairn-core/tests/main/coordinator_attention_fixtures.rs"]
mod coordinator_attention_fixtures;
mod ctx_self_lifecycle;
mod execution_supersession;
#[path = "../../../cairn-core/tests/main/execution_supersession_fixtures.rs"]
mod execution_supersession_fixtures;
mod from_core;
mod grant_revocation;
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
#[path = "../../../cairn-core/tests/main/node_scratch_acceptance_fixtures.rs"]
mod node_scratch_acceptance_fixtures;
mod node_scratch_write;
mod operator_compact;
mod pr_actions;
#[path = "../../../cairn-core/tests/main/pr_actions_fixtures.rs"]
mod pr_actions_fixtures;
mod question_late_answer_resume;
#[path = "../../../cairn-core/tests/main/question_late_answer_resume_fixtures.rs"]
mod question_late_answer_resume_fixtures;
mod queued_direct_messages;
#[path = "../../../cairn-core/tests/main/queued_direct_messages_fixtures.rs"]
mod queued_direct_messages_fixtures;
mod run_ownership_fence;
mod secret_crossings;
#[path = "../../../cairn-core/tests/main/secret_crossings_fixtures.rs"]
mod secret_crossings_fixtures;
mod stack_headroom;
mod tenet_ruling_import;
#[path = "../../../cairn-core/tests/main/tenet_ruling_import_fixtures.rs"]
mod tenet_ruling_import_fixtures;
mod terminal_exit_wakes;
mod thread_db_grants;
mod thread_db_resources;
mod thread_db_rows;
mod thread_record_lifecycle;
mod thread_task_resources;
mod write_home_relative_batch;
