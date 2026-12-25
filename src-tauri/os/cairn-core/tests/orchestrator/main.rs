#[cfg(not(feature = "test-utils"))]
compile_error!(
    "cairn-core's tests need `--features test-utils`; `bun run test:rust -p cairn-core` adds it"
);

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

mod attention_delivery;
mod base_advance;
mod base_advance_tests;
mod base_branch_sync_tests;
mod branch_reservation_tests;
mod build_services;
mod conflict_session;
mod core_tests;
mod decide;
mod detach_tests;
mod generation_cache;
mod identity;
mod inference_control;
mod inference_generate;
mod inference_overview;
mod inference_verify;
mod launch_coverage_tests;
mod lifecycle;
mod metrics_tests;
mod notice_tests;
mod project_write_guard_tests;
mod provider_limits;
mod publication_tests;
mod real_store_collision_tests;
mod replay_cost_tests;
mod retirement_tests;
mod session_declarative_owner_prompt_tests;
mod session_recorded_prompt_tests;
mod session_skill_catalog_prompt_tests;
mod session_tests;
mod store_lock;
mod upstream_merge_tests;
mod wakes_tests;
