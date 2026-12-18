use super::types::WorkflowEffect;
use crate::orchestrator::Orchestrator;
pub use cairn_workflow::effects::run::EffectLoopReport;

pub async fn execute_effects(
    orch: &Orchestrator,
    effects: Vec<WorkflowEffect>,
) -> Result<EffectLoopReport, String> {
    let result = cairn_workflow::effects::run::execute_effects(
        &crate::workflow_host::runtime(orch),
        effects,
    )
    .await;
    crate::execution::advancement::settle_advance(orch, result).await
}

pub async fn execute_chain(
    orch: &Orchestrator,
    effects: Vec<WorkflowEffect>,
) -> Result<(), cairn_workflow::effects::dispatch::ChainFailure> {
    let result = cairn_workflow::effects::run::execute_effects(
        &crate::workflow_host::runtime(orch),
        effects,
    )
    .await;
    crate::execution::advancement::settle_advance_chain(orch, result)
        .await
        .map(|_| ())
}
