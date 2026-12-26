use cairn_core::internal::orchestrator::Orchestrator;

// WHY: the library defaults to these only under its own `cfg(test)`, which an integration binary
// does not set.
pub fn unit_test_defaults(orch: &Orchestrator) {
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
}
