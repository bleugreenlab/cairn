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

// WHY: the library opens test admission and runs turn-end work inline only under `cfg(test)`,
// which this binary's build of it does not have.
#[cfg(test)]
fn unit_defaults(orch: &cairn_core::internal::orchestrator::Orchestrator) {
    orch.fleet.enter_test_admission();
    orch.turn_end_tails.set_inline(true);
}

// WHY: source audits exempt helper functions only in modules declared test-only.
#[cfg(test)]
mod fleet;
