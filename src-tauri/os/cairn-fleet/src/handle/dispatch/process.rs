use crate::callback_sink::{RunnerCallbackContext, RunnerContextEntry};
use crate::execution_lifetime::CancelCause;
use crate::execution_lifetime::{
    CommandExecutionObserver, CommandGrantObserver, GrantRecord, LeftRunningAttempt,
};
use crate::handle::*;
use crate::handle::{output_guard, Fleet, RequestIdentity};
use crate::host::{DeclaredCheckPolicy, FleetHost, GrantBinding};
use crate::placement_state::CheckDispatchPhase;
use crate::preparation::ProcessBatchSubmission;
use crate::preparation::{batch_sandbox_mode, runs_in_live_checkout};
#[cfg(any(test, feature = "test-utils"))]
use cairn_common::executor_protocol::ProcessBatch;
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorMessage, ProcessSandboxMode,
};
use std::sync::Arc;

pub trait DispatchFleetExt {
    fn handle_executor_message(
        &self,
        executor_id: &str,
        generation: u64,
        message: ExecutorMessage,
    ) -> bool;
    fn queued_request_account(&self, request_id: &str) -> Option<CheckDispatchPhase>;
    fn is_request_in_flight(&self, request_id: &str) -> bool;
    #[cfg(any(test, feature = "test-utils"))]
    fn was_retired_for_test(&self, request_id: &str) -> bool;
    fn submit(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
    ) -> impl std::future::Future<Output = CellOutcome> + Send;
    fn submit_process_batch(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: ProcessBatchSubmission<'_>,
        stop: &PlacementStop,
        binding: Option<&dyn GrantBinding>,
    ) -> impl std::future::Future<Output = ExecutedRequest> + Send;
    #[cfg(any(test, feature = "test-utils"))]
    fn submit_bound_for_test(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: ProcessBatch,
        binding: &dyn GrantBinding,
    ) -> impl std::future::Future<Output = ExecutedRequest> + Send;
    fn workspace_teardown_attempts_remain(&self, executor_id: &str) -> bool;
    fn cancel_workspace_teardown_attempts(&self, executor_id: &str, generation: u64);
}

impl DispatchFleetExt for Fleet {
    fn handle_executor_message(
        &self,
        executor_id: &str,
        generation: u64,
        message: ExecutorMessage,
    ) -> bool {
        FleetRuntime::handle_executor_message_with_host(
            self,
            &crate::handle::health::executor_ingress(self),
            executor_id,
            generation,
            message,
        )
    }

    fn queued_request_account(&self, request_id: &str) -> Option<CheckDispatchPhase> {
        let identity = self.queue.attempt_identity_of(request_id)?;
        match self.request_dispatch_phase(&identity)? {
            phase @ CheckDispatchPhase::Placing { .. } => Some(phase),
            _ => None,
        }
    }

    fn is_request_in_flight(&self, request_id: &str) -> bool {
        self.in_flight
            .lock()
            .unwrap()
            .subscriber_keys
            .keys()
            .any(|(id, _)| id == request_id)
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn was_retired_for_test(&self, request_id: &str) -> bool {
        self.cancelled_leaders
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| id == request_id)
    }

    async fn submit(&self, orch: &dyn FleetHost, request: CellRequest) -> CellOutcome {
        self.submit_execution(orch, request, None).await
    }

    async fn submit_process_batch(
        &self,
        orch: &dyn FleetHost,
        mut request: CellRequest,
        batch: ProcessBatchSubmission<'_>,
        stop: &PlacementStop,
        binding: Option<&dyn GrantBinding>,
    ) -> ExecutedRequest {
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let cancelled = || CellOutcome::Cancelled {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
        };
        let runner_context_id = uuid::Uuid::new_v4().to_string();
        let output = output_guard::RelayedOutput::shared();
        let capture = output_guard::BatchCapture::shared(
            &identity.0,
            identity.1.clone(),
            &batch.tool_use_id,
            &batch.output_owners,
        );
        output.lock().unwrap().capture = capture.clone();
        let run_context = batch.run_context.clone();
        self.runner_contexts.lock().unwrap().insert(
            runner_context_id.clone(),
            RunnerContextEntry::new(
                &runner_context_id,
                &format!("{}:{}", request.request_id, request.attempt_id),
                RunnerCallbackContext {
                    request: Some({
                        let mut origin = batch.request.clone();
                        origin.tool_use_id = Some(batch.tool_use_id.clone());
                        origin
                    }),
                    run_context: batch.run_context.clone(),
                    check_status_board: None,
                    run_batch_request_id: Some(request.request_id.clone()),
                    live_checkout: runs_in_live_checkout(&request.repository),
                    executor_binding: None,
                    output: output.clone(),
                },
            ),
        );
        let page_call = request
            .executor
            .as_ref()
            .and_then(|selector| selector.containment.as_ref())
            .is_some_and(cairn_common::executor_protocol::WorkloadEnvelope::is_page_call);
        let sandbox_mode = if page_call {
            ProcessSandboxMode::PageCall
        } else {
            let resolved = stop.until(orch.run_reach(&batch.request)).await;
            let Some(resolved) = resolved else {
                self.settle_runner_context(&runner_context_id);
                return cancelled().into();
            };
            let requires_relay_edge = request
                .executor
                .as_ref()
                .and_then(|selector| selector.containment.as_ref())
                .is_some_and(cairn_common::executor_protocol::WorkloadEnvelope::is_relay_only);
            let resolved = resolved.and_then(|reach| {
                if reach.as_ref().is_some_and(|reach| reach.is_relay_only())
                    && !requires_relay_edge {
                    return Err("this run is relay-only, and its batch was placed without requiring a machine that can hold it to Cairn's relay".to_string());
                }
                Ok(reach)
            });
            let reach = match resolved {
                Ok(reach) => reach,
                Err(diagnostic) => {
                    self.end_runner_context(&runner_context_id);
                    return CellOutcome::Unavailable {
                        reason: CellUnavailableReason::RunnerContext,
                        diagnostic,
                    }
                    .into();
                }
            };
            batch_sandbox_mode(reach, &request.repository)
        };
        let declared_checks = match batch.run_context.as_ref() {
            Some(run_context) if !page_call && !runs_in_live_checkout(&request.repository) => Some(
                orch.declared_checks(&run_context.project_id, &batch.request.cwd)
                    .await,
            ),
            _ => None,
        };
        let narrow_declaration = declared_checks
            .as_deref()
            .and_then(DeclaredCheckPolicy::narrow_memory_class);
        let wait_horizon = batch.wait_horizon;
        let compile_closures = batch.compile_closures;
        let node_scratch = batch.node_scratch;
        let mut batch = match (batch.serialize)(
            &request.env,
            runner_context_id.clone(),
            sandbox_mode,
            declared_checks.as_deref(),
            request
                .executor
                .as_ref()
                .and_then(|selector| selector.containment.clone()),
        ) {
            Ok(batch) => batch,
            Err(diagnostic) => {
                self.end_runner_context(&runner_context_id);
                return CellOutcome::Unavailable {
                    reason: CellUnavailableReason::Spawn,
                    diagnostic,
                }
                .into();
            }
        };
        batch.node_scratch = node_scratch.map(|mut grant| {
            grant.holder_address = cairn_uri::parse_uri(&grant.owner_uri).and_then(|owner| {
                owner.project_key().map(|project| {
                    cairn_uri::build_project_request_uri(project, &request.request_id)
                })
            });
            grant
        });
        request.fenced_spawn = batch.spawns_fenced();
        let executed = match stop
            .until(self.prepare_execution(orch.residency(), &mut request))
            .await
        {
            Some(Ok(mut prepared)) => {
                prepared.wait_horizon = wait_horizon;
                if let Some(declaration) = narrow_declaration.as_ref() {
                    prepared.batch_compile_closures = (compile_closures)(
                        orch.jj_environment(),
                        prepared.source_store.as_deref(),
                        &request.base_commit,
                        &batch.items,
                        declaration,
                    )
                    .await;
                }
                self.execute_prepared_accounted(
                    orch,
                    request,
                    Some(batch),
                    prepared,
                    Some(stop),
                    binding,
                )
                .await
            }
            Some(Err(outcome)) => outcome.into(),
            None => cancelled().into(),
        };
        self.settle_runner_context(&runner_context_id);
        if let Some(capture) = capture {
            capture.lock().await.drain(orch, &executed.outcome).await;
        }
        output_guard::flush_batch_output(orch, &output, run_context.as_ref());
        executed
    }

    // WHY: mutating write checks cannot coalesce per item: the executor returns a single
    // end-of-batch delta and every item must observe earlier mutations.
    #[cfg(any(test, feature = "test-utils"))]
    async fn submit_bound_for_test(
        &self,
        orch: &dyn FleetHost,
        mut request: CellRequest,
        batch: ProcessBatch,
        binding: &dyn GrantBinding,
    ) -> ExecutedRequest {
        let prepared = match self.prepare_execution(orch.residency(), &mut request).await {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome.into(),
        };
        self.execute_prepared_accounted(orch, request, Some(batch), prepared, None, Some(binding))
            .await
    }

    fn workspace_teardown_attempts_remain(&self, executor_id: &str) -> bool {
        !self.queue.identities_bound_to(executor_id).is_empty()
            || self
                .lock_connections()
                .get(executor_id)
                .and_then(|entry| entry.posted_account.as_ref())
                .is_some_and(|account| {
                    account
                        .granted_attempts
                        .iter()
                        .any(|attempt| !account.unacknowledged_results.contains(attempt))
                })
    }

    fn cancel_workspace_teardown_attempts(&self, executor_id: &str, generation: u64) {
        for identity in self.queue.identities_bound_to(executor_id) {
            if self
                .queue
                .binding_of(&identity)
                .is_some_and(|(id, bound)| id == executor_id && bound == generation)
            {
                self.retire_item(&identity, CancelCause::RunnerStopping);
            }
        }
    }
}

use crate::execution_lifetime::ExecutedRequest;

use crate::execution_lifetime::PlacementStop;

impl CommandGrantObserver for FleetHooks<'_> {
    fn purpose_dispatched(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        generation: u64,
        at: u64,
    ) {
        self.purposes
            .lock()
            .unwrap()
            .dispatched(key, executor_id, generation, at);
    }

    fn home_granted(&self, job_id: &str, request_id: &str) {
        self.note_home_granted(job_id, request_id);
    }

    fn grant_not_delivered(&self, key: &RequestIdentity) {
        self.settle_check_claim(
            key,
            "cancelled",
            "the executor grant was not delivered".into(),
            true,
        );
    }

    fn record_output_dispatch<'a>(
        &'a self,
        db: &'a cairn_core_base::storage::LocalDb,
        request_id: &'a str,
        granted_at: i64,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(async move {
            if record_first_output_dispatch(db, request_id, granted_at)
                .await
                .is_err()
            {
                log::warn!("Could not record first process output dispatch");
            }
        })
    }
}

impl CommandExecutionObserver for FleetHooks<'_> {
    fn claim_check_at_grant<'a>(
        &'a self,
        key: &'a RequestIdentity,
        selected: &'a crate::handle::SelectedExecutor,
        at: u64,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(self.as_ref().claim_check_at_grant(key, selected, at))
    }
    fn grant_retired(&self, key: &RequestIdentity) {
        self.settle_check_claim(
            key,
            "cancelled",
            "stopped before the executor grant".into(),
            true,
        );
    }
    fn operator_grant_record(&self, key: &RequestIdentity) -> Option<GrantRecord> {
        self.as_ref().operator_grant_record(key)
    }
    fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.as_ref().grant_mark_gate()
    }
    fn operator_act_granted(&self, key: &RequestIdentity, generation: u64) {
        self.as_ref().operator_act_granted(key, generation);
    }
    fn retire_attempt_publication(&self, request_id: &str, attempt_id: &str) {
        self.as_ref()
            .retire_attempt_publication(request_id, attempt_id);
    }
    fn left_running_attempt(&self, key: &RequestIdentity) -> Option<LeftRunningAttempt> {
        self.as_ref().left_running_attempt(key)
    }
}

async fn record_first_output_dispatch(
    db: &cairn_core_base::storage::LocalDb,
    id: &str,
    granted_at_unix_ms: i64,
) -> cairn_core_base::storage::DbResult<()> {
    db.execute(
        "UPDATE run_batch_requests SET first_process_dispatch_ms = ?2
         WHERE request_id = ?1 AND output_binding_complete IS NOT NULL
           AND first_process_dispatch_ms IS NULL",
        cairn_db::turso::params![id, granted_at_unix_ms],
    )
    .await?;
    Ok(())
}
