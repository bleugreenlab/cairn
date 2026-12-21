// WHY: a preview batch carries no build-service client env (docs/previews.md). It is withheld here,
// not by `cairn_fleet::preparation::takes_build_service_env`, because a preview's dependency fetch
// runs as ordinary branch code with nothing on the batch to mark it a preview's.

use cairn_common::executor_protocol::{CellOutcome, CellRequest, ProcessBatch};

use super::{output_guard, Fleet, RunnerCallbackContext, RunnerContextEntry};
use crate::orchestrator::Orchestrator;

impl Fleet {
    pub(crate) fn preview_batch_claimed(&self, identity: &(String, String)) -> bool {
        self.queue.claimed_binding_of(identity).is_some()
    }

    pub(crate) async fn submit_preview_batch(
        &self,
        orch: &Orchestrator,
        mut request: CellRequest,
        mut batch: ProcessBatch,
    ) -> CellOutcome {
        let runner_context_id = uuid::Uuid::new_v4().to_string();
        let output = output_guard::RelayedOutput::shared();
        self.runner_contexts.lock().unwrap().insert(
            runner_context_id.clone(),
            RunnerContextEntry::new(
                &runner_context_id,
                &format!("{}:{}", request.request_id, request.attempt_id),
                RunnerCallbackContext {
                    request: None,
                    run_context: None,
                    check_status_board: None,
                    run_batch_request_id: None,
                    live_checkout: false,
                    executor_binding: None,
                    output: output.clone(),
                },
            ),
        );
        batch.runner_context_id = Some(runner_context_id.clone());
        request.required_peer_features = batch.required_peer_features();
        request.fenced_spawn = batch.spawns_fenced();
        let outcome = match self
            .prepare_execution(orch.residency_ports().as_ref(), &mut request)
            .await
        {
            Ok(mut prepared) => {
                prepared.cell_client_env.clear();
                self.execute_prepared(orch, request, Some(batch), prepared)
                    .await
            }
            Err(outcome) => outcome,
        };
        output_guard::flush_batch_output(orch, &output, None);
        self.settle_runner_context(&runner_context_id);
        outcome
    }
}
