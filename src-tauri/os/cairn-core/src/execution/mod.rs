//! Execution engine — DAG advancement, job lifecycle, recipe execution.
//!
//! This module contains all business logic for executing recipes:
//! - DAG node/edge management and job creation
//! - Execution advancement (determining which jobs are ready)
//! - Condition evaluation for conditional edges
//! - Checkpoint approval/rejection
//! - Job lifecycle (start, continue, complete)
//! - Recipe execution startup
//!
//! All functions take `&Orchestrator` instead of framework-specific handles.
//! Host layers (Tauri, cairn-server) provide thin wrappers.

pub mod accumulator;
pub mod actions;
pub mod advancement;
pub mod approvals;
pub mod artifact_reads;
pub mod artifact_revisions;
pub mod branch_target;
pub mod cache;
pub(crate) mod cached_result_slimming;
pub mod canonical;
pub mod check_evidence;
pub mod check_identity;
pub mod check_parsers;
pub(crate) mod check_pass_backlog;
pub mod check_placement;
pub mod checkpoint_runs;
pub mod checkpoints;
pub mod checks;
pub mod checks_base;
pub(crate) mod checks_base_compile;
pub mod checks_main;
pub mod checks_settlement;
pub mod checks_status;
pub mod checks_turn_end;
pub mod conditions;
pub mod continuity;
pub mod contribution_branch;
pub mod creation;
pub mod dag;
pub mod dead_air;
pub mod delegation;
pub mod dispatch;
pub mod filing;
pub mod gates;
pub mod handoff_followup;
pub(crate) mod impact_slice;
pub mod inputs;
pub mod jobs;
pub mod lane_breaker;
pub(crate) mod lane_claims;
pub(crate) mod late_write_checks;
pub mod launch_preview;
pub(crate) mod lint_baseline;
pub mod main_incidents_store;
pub mod missing_output;
pub mod model_selection;
pub(crate) mod operator_command_handoff;
pub mod operator_compact;
pub mod pacing;
pub mod placement;
pub mod platform_gaps;
pub mod provider_change;
pub mod queries;
pub mod queue;
pub mod recipe;
pub mod recipe_resolution;
pub mod repl;
pub mod report_resolution;
pub mod resolution_cleanups;
pub(crate) mod review_rounds;
pub(crate) mod review_verdict_delivery;
pub mod review_verdicts;
pub mod scheduler;
pub mod seeding;
pub mod selection;
pub(crate) mod skill_prompt_sharing;
pub mod snapshot_edit;
pub mod step_behavior;
pub mod teardown;
pub mod terminal_recovery_clock;
pub mod terminal_refs;
pub mod terminal_slug;
pub mod triggers;
pub(crate) mod wire;

/// Resolver key for auto-started DAG jobs and cold resumes. Defined in
/// `models::execution`; re-exported here so existing `crate::execution::Initiator`
/// callers (and the `cairn_core::internal::execution::Initiator` seam) keep
/// resolving.
pub use crate::models::Initiator;
