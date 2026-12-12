//! Host-specific effect executor trait.
//!
//! Only receives effects that require host resources: process spawning,
//! filesystem operations, external commands, LLM calls.
//!
//! Core-internal effects (AdvanceDag, EmitLifecycleMessage,
//! StoreConditionEvaluation, etc.) are handled by the effect loop directly
//! and never reach this trait.

use cairn_platform::stack::BoxFuture;

use super::types::EffectResult;
use crate::orchestrator::Orchestrator;
pub use cairn_workflow::runtime::Workload;

/// Host-specific effect executor.
///
/// Implemented by each host (Tauri desktop app, cairn-server) to handle
/// effects that cross the host boundary: process spawning, worktree creation,
/// shell command execution, LLM condition evaluation.
///
/// The effect loop calls `execute` for each host effect. The executor returns
/// `Some(result)` if the effect produces a result that feeds back into the
/// core reducer, or `None` for fire-and-forget effects like `StartAgentJobs`.
pub trait EffectExecutor: Send + Sync {
    /// Execute a host-crossing effect.
    ///
    /// Returns `Some(result)` if the effect produces feedback for the core
    /// reducer. Returns `None` for fire-and-forget effects.
    /// Once an action workload is accepted, report failures as `ActionFailed`:
    /// its durable dispatch is already claimed and cannot be retried as a new action.
    fn execute<'a>(
        &'a self,
        orch: &'a Orchestrator,
        workload: Workload,
    ) -> BoxFuture<'a, Result<Option<EffectResult>, String>>;
}
