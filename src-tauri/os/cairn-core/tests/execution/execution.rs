mod actions;
mod advancement;
mod approvals;
mod artifact_reads;
mod artifact_revisions;
mod batched_merge;
mod checks;
mod checks_base;
mod checks_main;
mod checks_status;
mod checks_turn_end;
mod continuity;
mod delegation;
mod execution_outputs;
mod filing;
mod gates;
mod impact_slice;
mod jobs;
mod lane_claims;
mod launch_preview;
mod main_incidents_store;
mod missing_output;
mod operator_command_handoff;
mod operator_compact;
mod pacing;
mod placement;
mod primer;
mod queue;
mod recipe;
mod report_resolution;
mod resolution_cleanups;
mod review_rounds;
mod review_verdict_delivery;
mod review_verdicts;
mod scheduler;
mod seeding;
mod snapshot_edit;
mod teardown;
mod terminal_recovery_clock;
mod terminal_refs;
mod checks_base_compile {
    mod evaluator;
}
mod model_selection {
    mod tests;
}

// WHY: the library's own test build opens fleet test admission, which arms the stranded-queue
// assertion, and runs turn-end tails inline. Both follow `cfg(test)`, which this binary lacks.
pub(crate) fn armed(
    orch: cairn_core::internal::orchestrator::Orchestrator,
) -> cairn_core::internal::orchestrator::Orchestrator {
    arm(&orch);
    orch
}

pub(crate) fn arm(orch: &cairn_core::internal::orchestrator::Orchestrator) {
    orch.fleet.enter_test_admission();
    orch.turn_end_tails.set_inline(true);
}
