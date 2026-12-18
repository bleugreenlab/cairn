//! A branch preview's one-off batches (`docs/previews.md`): a runner build, a
//! dependency install. Each is an ordinary counted command under `local`'s
//! admission and compile slot, pinned to the colocated executor, and submitted
//! the way an operator act is: a runner context of its own for the batch's
//! output, settled when the outcome arrives.
//!
//! A preview batch carries no build-service client env: its builds compile
//! directly. A preview's target lives under `{buildRoot}/previews`, which is no
//! routed build-service root, so the cache wrapper would compile directly
//! anyway; and the confined steps cannot even read the wrapper, so naming it as
//! `RUSTC_WRAPPER` would fail the build before rustc ran. It is withheld here,
//! not by the batch rule an operator act's goes through
//! (`cairn_fleet::preparation::takes_build_service_env`), because a preview's dependency fetch
//! runs as ordinary branch code with nothing on the batch to mark it a
//! preview's.

use cairn_common::executor_protocol::{CellOutcome, CellRequest, ProcessBatch};

use super::{output_guard, Fleet, RunnerCallbackContext, RunnerContextEntry};
use crate::orchestrator::Orchestrator;

impl Fleet {
    pub(crate) fn preview_batch_claimed(&self, identity: &(String, String)) -> bool {
        self.queue.claimed_binding_of(identity).is_some()
    }

    /// Run `batch` once as `request`. The request's peer features are taken
    /// from the batch, so a preview-mode batch is never offered to an executor
    /// that cannot confine it.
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
