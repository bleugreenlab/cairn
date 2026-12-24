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

mod base_advance;
mod base_branch_sync_tests;
mod detach_tests;
mod lifecycle;
mod metrics_tests;
mod notice_tests;
mod project_write_guard_tests;
mod publication_tests;
mod replay_cost_tests;
mod retirement_tests;
mod upstream_merge_tests;
