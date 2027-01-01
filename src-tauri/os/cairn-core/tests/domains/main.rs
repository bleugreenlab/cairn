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
        if let Some(code) = cairn_core::backup::compact_helper::dispatch() {
            std::process::exit(code);
        }
    }
}

mod action_configs;
mod address_read;
mod agent_process;
mod approvals_client;
mod artifacts;
mod attached_executor;
mod authorization;
mod backup;
mod buckets;
mod build_center;
// WHY: source audits exempt credential unwrapping only in modules declared test-only.
#[cfg(test)]
mod callback;
mod common;
mod companion_projection;
mod config;
mod dev_instances;
mod effects;
mod ended_jobs;
mod gateway;
mod ingress;
mod issues;
mod judgment_host;
mod messages;
mod node_scratch;
mod notifications;
mod notify;
mod object_storage;
mod previews;
mod project_services;
mod projects;
#[cfg(target_os = "macos")]
mod rebuilds;
mod references;
mod resource_notices;
mod responses;
mod routes;
mod runtime;
mod runtime_admission;
mod scratch;
mod sessions;
mod skills;
mod startup;
mod storage_settings;
mod surface_testing;
mod system_prompt;
mod teardown;
mod tenets;
mod threads;
mod todos;
mod tools;
mod transcripts;
mod updates;
mod upstream;
mod vcs_maintenance;
mod web_providers;
mod workspace;
