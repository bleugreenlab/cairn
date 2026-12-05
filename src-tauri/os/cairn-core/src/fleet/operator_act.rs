//! The fleet's operator-act path: how an accepted `fenced_command` reaches one
//! executor. It is an ordinary counted command under the same admission,
//! brakes and placement journal as any batch, differing only in what an
//! agent's batch can never ask for: a pin to the accepted machine, no path
//! fence, and a value only the request consumer can build.

use cairn_common::executor_protocol::{
    CellCommandClass, CellOutcome, CellRequest, ExecutorSelector, PlacementMobility,
    PlacementWorkClass, ProcessBatch, ProcessBatchExecution, ProcessBatchItem, ProcessEnvironment,
    ProcessSandboxMode, RepositoryLocator,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use cairn_common::wire_vocabulary::CellPriority;

use super::{output_guard, unix_time_ms, Fleet, RunnerCallbackContext, RunnerContextEntry};
use crate::operator_requests::fenced_command::{credential_floor_envelope, OperatorAct};
use crate::orchestrator::Orchestrator;

/// The cell request an act becomes. Pinned to the accepted executor id, never
/// selected by name, so a rename cannot retarget it; a machine that cannot
/// serve refuses it by name rather than spilling it elsewhere.
fn operator_act_request(act: &OperatorAct) -> CellRequest {
    let frozen = act.act();
    let now = unix_time_ms();
    CellRequest {
        request_id: act.cell_request_id().to_string(),
        attempt_id: act.cell_attempt_id().to_string(),
        project_id: frozen.project_id.clone(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: frozen.project_id.clone(),
            repository_id: frozen.project_id.clone(),
            absolute_path: act.repository().to_string(),
        },
        base_commit: act.base_commit().to_string(),
        publication: None,
        // Set from the batch by `operator_act_submission`.
        required_peer_features: Vec::new(),
        command_class: CellCommandClass::classify(&frozen.command),
        placement_work_class: PlacementWorkClass::AgentSessions,
        command: frozen.command.clone(),
        owner: None,
        cwd: frozen.cwd.clone(),
        env: vec![("CAIRN_WORKTREE_BRANCH".into(), frozen.branch.clone())],
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: now.saturating_add(u64::from(RUN_BATCH_CEILING_MS)),
        waiting_since_unix_ms: now,
        timeout_ms: frozen.timeout_ms,
        // Tracked changes are discarded with the cell, unless the act is a
        // declared `lands` act, whose changes come back to be sealed and
        // landed by its consumer.
        mutation_policy: act.mutation_policy(),
        requesting_job_id: None,
        affinity_key: None,
        // Placement may only choose a machine whose credential floor is
        // measured refused, and the executor re-reads that evidence at spawn.
        executor: Some(ExecutorSelector {
            containment: Some(credential_floor_envelope()),
            ..ExecutorSelector::default()
        }),
        pinned_executor_id: Some(frozen.executor_id.clone()),
        placement_mobility: PlacementMobility::PinnedOrColocated,
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        home_affinity: None,
    }
}

/// What an operator act's command runs under. Bash, not the operator's login
/// shell: agents write and test bash syntax through `run`, and a fish or zsh
/// login shell would read it differently. The login shell supplies only the
/// environment.
pub(crate) const OPERATOR_ACT_INTERPRETER: &str = "/bin/bash";

/// The confinement an operator act runs under: outside the path fence, but
/// still unable to read Cairn's operator credential. The card's facts and the
/// run's report state it from here rather than inferring it.
pub(crate) const OPERATOR_ACT_SANDBOX: ProcessSandboxMode = ProcessSandboxMode::CredentialFloor;

/// One `bash -c` item carrying the exact accepted bytes, outside the path
/// fence but under the operator-credential floor, in the operator's login-shell
/// environment.
fn operator_act_batch(act: &OperatorAct, runner_context_id: String) -> ProcessBatch {
    let frozen = act.act();
    ProcessBatch {
        files: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: OPERATOR_ACT_SANDBOX,
        containment: Some(credential_floor_envelope()),
        timeout_bases: Vec::new(),
        items: vec![ProcessBatchItem {
            header: "fenced_command".into(),
            stream_id: format!("{}:item-0", act.cell_request_id()),
            execution: ProcessBatchExecution::Direct,
            program: OPERATOR_ACT_INTERPRETER.into(),
            args: vec!["-c".into(), frozen.command.clone()],
            env: Vec::new(),
            stdin: None,
            // A declared bound, honoured as one; no stall stop is derived.
            timeout_ms: frozen.timeout_ms,
            silence_bound_ms: 0,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            sandbox_mode: None,
            environment: ProcessEnvironment::OperatorLoginShell,
        }],
        runtime_packages: Vec::new(),
        runner_context_id: Some(runner_context_id),
        execution_residency: None,
        node_scratch: act.node_scratch().cloned(),
    }
}

/// The cell request and batch an act becomes, built together so the request
/// requires every peer feature its batch carries: placement then refuses an
/// executor too old to run the act as accepted (in the login-shell
/// environment) rather than letting it drop the field and run it otherwise.
pub(super) fn operator_act_submission(
    act: &OperatorAct,
    runner_context_id: String,
) -> (CellRequest, ProcessBatch) {
    let batch = operator_act_batch(act, runner_context_id);
    let mut request = operator_act_request(act);
    request.required_peer_features = batch.required_peer_features();
    (request, batch)
}

impl Fleet {
    /// Run the act once. Returns the cell request as placement prepared it,
    /// which a returned delta is sealed against, with the outcome.
    pub(crate) async fn submit_operator_act(
        &self,
        orch: &Orchestrator,
        act: &OperatorAct,
    ) -> (CellRequest, CellOutcome) {
        let runner_context_id = uuid::Uuid::new_v4().to_string();
        let output = output_guard::RelayedOutput::shared();
        self.runner_contexts.lock().unwrap().insert(
            runner_context_id.clone(),
            RunnerContextEntry::new(
                &runner_context_id,
                &format!("{}:{}", act.cell_request_id(), act.cell_attempt_id()),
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
        let (mut request, batch) = operator_act_submission(act, runner_context_id.clone());
        let outcome = match self.prepare_execution(orch, &mut request).await {
            Ok(prepared) => {
                self.execute_prepared(orch, request.clone(), Some(batch), prepared)
                    .await
            }
            Err(outcome) => outcome,
        };
        output_guard::flush_batch_output(orch, &output, None);
        self.settle_runner_context(&runner_context_id);
        (request, outcome)
    }
}
