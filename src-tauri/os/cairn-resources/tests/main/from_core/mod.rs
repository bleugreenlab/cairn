//! Core unit tests that observe cairn-core through the resource surface. They
//! lived beside the code they exercise until the surface left cairn-core; each
//! module is named for the core module it tests. They reach this crate's
//! internals through `cairn_resources::testing`.

mod attention_delivery;
mod base_advance_dismissal;
mod check_requests;
mod codex_runtime;
mod db_browser;
mod delegation_return_followup;
mod delegation_spawn;
mod delegation_task_stop;
mod durable_suspend;
mod execution_queue;
mod filing;
mod fleet_models;
mod gate_cancellation;
mod jobs_lifecycle;
mod lifecycle_handoff_followup;
mod lifecycle_reseed_fallback;
mod lifecycle_warm_completion;
mod mcp_authority;
mod messages_replacement_lifecycle;
mod orchestrator_complete;
mod orchestrator_decide;
mod orchestrator_inference_run;
mod orchestrator_model_defaults;
mod orchestrator_model_selection;
mod orchestrator_typesafe;
mod orchestrator_usage_refresh;
mod pages;
mod pr_seal;
mod project_services_thread_db;
mod projects_default_branch;
mod read_batch;
mod recipe_resolution;
mod routes_dispatcher;
mod routes_feedback;
mod routes_worker;
mod routes_worker_ambient;
mod routes_worker_post_relevance;
mod routes_worker_posts;
mod run_adopted;
mod run_beside_write;
mod run_detached;
mod run_host_batch;
mod run_slot_publication;
mod runs_restart_resume;
mod security_inventory;
mod tenets;
mod tenets_gate;
mod wakes_conditions;
mod wakes_measures;
mod wakes_metrics;
mod web_providers;
mod workspace_bundle;
