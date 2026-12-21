//! The fleet's operator-act path: how an accepted `fenced_command` reaches one
//! executor. It is an ordinary counted command under the same admission,
//! brakes and placement journal as any batch, differing only in what an
//! agent's batch can never ask for: a pin to the accepted machine, no path
//! fence, and a value only the request consumer can build.

use cairn_common::executor_protocol::{
    CellCommandClass, CellOutcome, CellRequest, ExecutorSelector, PlacementMobility,
    PlacementWorkClass, ProcessBatch, ProcessBatchExecution, ProcessBatchItem, ProcessEnvironment,
    ProcessSandboxMode, RepositoryLocator, OPERATOR_ACT_STOP_GRACE_MS,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use cairn_common::wire_vocabulary::CellPriority;

use super::{output_guard, Fleet, RunnerCallbackContext, RunnerContextEntry};
use crate::operator_requests::fenced_command::{credential_floor_envelope, OperatorAct};
use crate::orchestrator::Orchestrator;
use cairn_fleet::unix_time_ms;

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
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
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
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
    }
}

/// What an operator act's command runs under. Bash, not the operator's login
/// shell: agents write and test bash syntax through `run`, and a fish or zsh
/// login shell would read it differently. The login shell supplies only the
/// environment.
pub(crate) const OPERATOR_ACT_INTERPRETER: &str = "/bin/bash";

/// One `bash -c` item carrying the exact accepted bytes, outside the path
/// fence, in the operator's login-shell environment, under the act's own
/// confinement ([`OperatorAct::sandbox`]): the operator-credential floor, or
/// no sandbox at all.
fn operator_act_batch(act: &OperatorAct, runner_context_id: String) -> ProcessBatch {
    let frozen = act.act();
    let sandbox_mode = act.sandbox();
    ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode,
        // The executor binds a batch's envelope to the policy it applies, and
        // the floor's evidence does not describe a spawn with no profile, so
        // an unsandboxed act carries none. The cell request still selects a
        // machine by the floor (`operator_act_request`).
        containment: (sandbox_mode != ProcessSandboxMode::OperatorUnsandboxed)
            .then(credential_floor_envelope),
        timeout_bases: Vec::new(),
        items: vec![ProcessBatchItem {
            files: Vec::new(),
            // Every stop Cairn makes of the act, its own shutdown included,
            // leaves the command's exit handlers this long to run.
            stop_grace_ms: Some(OPERATOR_ACT_STOP_GRACE_MS),
            stated_admission: None,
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
/// executor too old to run the act as accepted (with its stop grace, and a
/// record of any stop Cairn makes) rather than letting it drop the field and
/// run it otherwise.
pub(super) fn operator_act_submission(
    act: &OperatorAct,
    runner_context_id: String,
) -> (CellRequest, ProcessBatch) {
    let batch = operator_act_batch(act, runner_context_id);
    let mut request = operator_act_request(act);
    request.required_peer_features = batch.required_peer_features();
    (request, batch)
}

pub(super) async fn attribute_operator_act_request(
    db: &cairn_db::storage::LocalDb,
    act: &OperatorAct,
    request: &mut CellRequest,
) {
    if let Some(job_id) = cairn_fleet::leases::job_for_node_uri(db, &act.act().node).await {
        request.owner = Some(cairn_common::executor_protocol::CellOwnerRef {
            project_id: request.project_id.clone(),
            job_id: Some(job_id.clone()),
            ..Default::default()
        });
        request.requesting_job_id = Some(job_id);
    }
}

impl Fleet {
    /// Run the act once. Returns the cell request as placement prepared it,
    /// which a returned delta is sealed against, with the outcome.
    pub(crate) async fn submit_operator_act(
        &self,
        orch: &Orchestrator,
        act: &OperatorAct,
    ) -> (CellRequest, CellOutcome) {
        let key = (
            act.cell_request_id().to_string(),
            act.cell_attempt_id().to_string(),
        );
        // Held until this submission ends, so a waiting relaunch counts the
        // act from now, through placement and the run.
        let _admitted = match self
            .await_relaunch_hold(&act.act().executor_id, act.grant_record(), &key)
            .await
        {
            Ok(admitted) => admitted,
            Err(stopped) => return (operator_act_request(act), *stopped),
        };
        self.register_operator_act(act);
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
        attribute_operator_act_request(&orch.db.local, act, &mut request).await;
        let key = (request.request_id.clone(), request.attempt_id.clone());
        self.note_operator_grant_record(&key, act.grant_record().clone());
        let outcome = match self
            .prepare_execution(orch.residency_ports().as_ref(), &mut request)
            .await
        {
            Ok(prepared) => {
                self.execute_prepared(orch, request.clone(), Some(batch), prepared)
                    .await
            }
            Err(outcome) => outcome,
        };
        self.forget_operator_grant_record(&key);
        let outcome = self.await_operator_act_cell(&key, outcome).await;
        self.record_ungranted_operator_outcome(&key, &outcome);
        output_guard::flush_batch_output(orch, &output, None);
        self.settle_runner_context(&runner_context_id);
        (request, outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::PolicyMode;
    use cairn_common::requests::{FencedCommandAct, FencedCommandSandbox};

    fn act(sandbox: Option<FencedCommandSandbox>) -> FencedCommandAct {
        FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "log show --last 5m".into(),
            timeout_ms: 90_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox,
            declaration: None,
        }
    }

    /// An act with no sandbox carries no containment envelope in its batch,
    /// because the floor's evidence does not describe a spawn with no
    /// profile, while its cell request still places it only where the floor
    /// is measured refused. Every act carries the operator stop grace and so
    /// needs an executor that honours it, keeps the act's whole timeout, and
    /// passes both the dispatch-side and the executor-side envelope relation.
    #[test]
    fn an_unsandboxed_act_is_placed_by_the_floor_but_carries_no_envelope() {
        let unsandboxed = OperatorAct::for_test(act(Some(FencedCommandSandbox::Unsandboxed)));
        let (request, batch) = operator_act_submission(&unsandboxed, "context".into());
        assert_eq!(batch.sandbox_mode, ProcessSandboxMode::OperatorUnsandboxed);
        assert_eq!(batch.containment, None);
        let selector = request.executor.as_ref().unwrap();
        assert_eq!(selector.containment, Some(credential_floor_envelope()));
        assert!(request.required_peer_features.is_empty());
        assert_eq!(
            request.required_peer_features,
            batch.required_peer_features()
        );
        assert_eq!(
            batch.items[0].stop_grace_ms,
            Some(OPERATOR_ACT_STOP_GRACE_MS)
        );
        assert_eq!(batch.items[0].timeout_ms, 90_000);
        assert_eq!(request.timeout_ms, 90_000);
        assert_eq!(batch.items[0].sandbox_mode, None);
        assert_eq!(
            batch.items[0].effective_sandbox_mode(batch.sandbox_mode),
            Ok(ProcessSandboxMode::OperatorUnsandboxed)
        );
        // The placement selector still describes how the work runs.
        assert!(selector
            .containment
            .as_ref()
            .unwrap()
            .matches_policy_mode(PolicyMode::of(batch.sandbox_mode))
            .is_ok());

        let floored = OperatorAct::for_test(act(None));
        let (request, batch) = operator_act_submission(&floored, "context".into());
        assert_eq!(batch.sandbox_mode, ProcessSandboxMode::CredentialFloor);
        assert_eq!(batch.containment, Some(credential_floor_envelope()));
        assert!(batch
            .containment
            .as_ref()
            .unwrap()
            .matches_policy_mode(PolicyMode::of(batch.sandbox_mode))
            .is_ok());
        assert!(request.required_peer_features.is_empty());
    }
}
