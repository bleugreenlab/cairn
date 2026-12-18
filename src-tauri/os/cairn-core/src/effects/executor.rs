use cairn_platform::stack::BoxFuture;

use super::types::EffectResult;
use crate::orchestrator::Orchestrator;
pub use cairn_workflow::runtime::Workload;

pub trait EffectExecutor: Send + Sync {
    // WHY: An accepted action owns a durable dispatch claim; return ActionFailed, not retry debt.
    fn execute<'a>(
        &'a self,
        orch: &'a Orchestrator,
        workload: Workload,
    ) -> BoxFuture<'a, Result<Option<EffectResult>, String>>;
}
