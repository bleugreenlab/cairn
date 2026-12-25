mod advancement;
mod checks;
mod checks_base;
mod checks_main;
mod checks_status;
mod checks_turn_end;
mod delegation;
mod gates;
mod jobs;
mod main_incidents_store;
mod pacing;
mod placement;
mod queue;
mod recipe;
mod report_resolution;
mod resolution_cleanups;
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
