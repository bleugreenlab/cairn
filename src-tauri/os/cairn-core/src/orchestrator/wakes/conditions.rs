use crate::orchestrator::Orchestrator;
pub use cairn_attention::wakes::conditions::*;
pub fn install_evaluator(orch: Orchestrator) {
    cairn_attention::wakes::conditions::install_evaluator(crate::attention_host::runtime(&orch))
}
pub async fn evaluate_thread_conditions(
    orch: &Orchestrator,
    thread_id: &str,
) -> Result<Vec<(String, ConditionOutcome, bool)>, String> {
    cairn_attention::wakes::conditions::evaluate_thread_conditions(
        &crate::attention_host::runtime(orch),
        thread_id,
    )
    .await
}
