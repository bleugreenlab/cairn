//! Effect result reducer.
//!
//! Processes `EffectResult` values returned by the host `WorkflowHost`
//! and produces follow-on `WorkflowEffect`s that feed back into the
//! effect loop.

use super::types::{EffectResult, WorkflowEffect};

/// Process an effect result from the host, produce follow-on effects.
///
/// This is the feedback path: host executor completes an effect and returns
/// an `EffectResult`, which this function maps to zero or more new effects
/// that re-enter the effect loop.
pub fn reduce_effect_result(result: EffectResult) -> Vec<WorkflowEffect> {
    match result {
        EffectResult::CheckpointComplete { job_id, passed, .. } => {
            if passed {
                // Pass: confirm the artifact -> projection derives Complete.
                vec![WorkflowEffect::ApplyCheckpointApproval { job_id }]
            } else {
                // Fail: block the checkpoint job (resumable halt). No DAG-level
                // rejection/branching — the run can be re-tried after a fix.
                vec![WorkflowEffect::BlockCheckpointJob { job_id }]
            }
        }
        EffectResult::ConditionEvaluated {
            execution_id,
            node_id,
            verdict,
        } => {
            vec![WorkflowEffect::StoreConditionEvaluation {
                execution_id,
                node_id,
                verdict,
            }]
        }
        EffectResult::WorktreeFailed { job_id, error } => {
            vec![WorkflowEffect::MarkJobFailed { job_id, error }]
        }
        EffectResult::ActionComplete { execution_id } => {
            vec![WorkflowEffect::AdvanceDag {
                execution_id,
                outbox_entry_id: None,
            }]
        }
        EffectResult::ActionFailed {
            action_run_id,
            execution_id,
            error,
        } => {
            vec![
                WorkflowEffect::MarkActionRunFailed {
                    action_run_id,
                    execution_id: execution_id.clone(),
                    error,
                },
                WorkflowEffect::AdvanceDag {
                    execution_id,
                    outbox_entry_id: None,
                },
            ]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_pass_produces_approval() {
        let effects = reduce_effect_result(EffectResult::CheckpointComplete {
            job_id: "j1".into(),
            passed: true,
            error: None,
        });
        assert_eq!(effects.len(), 1);
        assert!(matches!(
            &effects[0],
            WorkflowEffect::ApplyCheckpointApproval { job_id } if job_id == "j1"
        ));
    }

    #[test]
    fn checkpoint_fail_produces_block() {
        let effects = reduce_effect_result(EffectResult::CheckpointComplete {
            job_id: "j1".into(),
            passed: false,
            error: Some("test failed".into()),
        });
        assert_eq!(effects.len(), 1);
        assert!(matches!(
            &effects[0],
            WorkflowEffect::BlockCheckpointJob { job_id } if job_id == "j1"
        ));
    }
}
