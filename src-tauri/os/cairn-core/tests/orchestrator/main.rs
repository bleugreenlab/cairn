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

mod agent_summary;
mod agents;
mod attention_delivery;
mod base_advance;
mod base_advance_tests;
mod base_branch_sync_tests;
mod branch_reservation_tests;
mod build_services;
mod catalog_discovery;
mod catch_up;
mod complete;
mod config_resource;
mod conflict_session;
mod core_tests;
mod decide;
mod decide_adapters;
mod detach_tests;
mod embed;
mod generation_cache;
mod host_network;
mod identity;
mod image;
mod inference;
mod inference_catalog;
mod inference_control;
mod inference_generate;
mod inference_import;
mod inference_models;
mod inference_options;
mod inference_overview;
mod inference_route;
mod inference_run;
mod inference_verify;
mod inference_wording;
mod integrity_sweep;
mod landing;
mod launch_coverage_tests;
mod lifecycle;
mod metrics_tests;
mod model_defaults;
mod model_selection;
mod models;
mod models_aliases;
mod notice_tests;
mod parent_wake;
mod pipe_floor;
mod project_write_guard_tests;
mod provider_limits;
mod provider_pool;
mod publication_tests;
mod real_store_collision_tests;
mod replay_base;
mod replay_cost_tests;
mod retirement_tests;
mod roadmaps_tests;
mod runner_storage;
mod served_api;
mod session_declarative_owner_prompt_tests;
mod session_recorded_prompt_tests;
mod session_skill_catalog_prompt_tests;
mod session_tests;
mod speak;
mod store_lock;
mod unlanded_default;
mod upstream_merge_tests;
mod upstream_sync;
mod usage_readings;
mod wakes;
mod wakes_tests;
mod weight_peers;
mod workflow_configs;
mod workflow_host;
