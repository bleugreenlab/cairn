use crate::execution::advancement::run_advancement_db;
use crate::{
    models::{JobStatus, TriggerEvent},
    orchestrator::Orchestrator,
};
use cairn_core_base::storage::LocalDb;
use cairn_workflow::runtime::BoxFuture;
use cairn_workflow::{
    advancement::RecomputeOutcome,
    conditions::ExecutedCheckpoint,
    effects::types::{EffectResult, JobEvent},
    runtime::{
        DecisionRequest, ParentResume, WorkflowHost, WorkflowOwner, WorkflowRuntime, Workload,
    },
};
use std::{collections::HashSet, path::Path, sync::Arc};

pub fn runtime(orch: &Orchestrator) -> WorkflowRuntime {
    WorkflowRuntime::new(
        Arc::new(CoreWorkflowHost(orch.clone())),
        orch.db.local.clone(),
        orch.services.emitter.clone(),
        orch.effect_tx.clone(),
        orch.effect_permits.clone(),
        orch.execution_sweeps.clone(),
    )
}

// WHY: the attention creator rechecks identity under its push write transaction, so startup replay
// can race safely with live resolution emitters.
pub async fn rearm_failed_resolutions_on_startup(orch: &Orchestrator) -> usize {
    let attention = crate::attention_host::runtime(orch);
    let mut created = 0;
    for db in orch.db.all_dbs().await {
        match cairn_attention::delivery::rearm_failed_resolutions(&attention, &db).await {
            Ok(count) => created += count,
            Err(error) => log::warn!("failed resolution startup re-arm: {error}"),
        }
    }
    created
}

struct CoreWorkflowHost(Orchestrator);

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn host_for_test(orch: &Orchestrator) -> impl WorkflowHost {
    CoreWorkflowHost(orch.clone())
}

async fn execution_project(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_opt_text(
        "SELECT project_id FROM executions WHERE id = ?1",
        (execution_id.to_string(),),
    )
    .await
    .map_err(|error| format!("failed to read execution {execution_id}: {error}"))
}

impl WorkflowHost for CoreWorkflowHost {
    fn database(&self, owner: WorkflowOwner<'_>) -> Result<Arc<LocalDb>, String> {
        cairn_core_base::storage::run_db_blocking(|| async {
            match owner {
                WorkflowOwner::Execution(id) => {
                    cairn_core_base::routing::owning_db_for_execution(&self.0.db, id).await
                }
                WorkflowOwner::Job(id) => {
                    cairn_core_base::routing::owning_db_for_job(&self.0.db, id).await
                }
                WorkflowOwner::ActionRun(id) => {
                    cairn_core_base::routing::owning_db_for_action_run(&self.0.db, id).await
                }
                WorkflowOwner::Issue(id) => {
                    cairn_core_base::issues::queries::owning_db_for_issue(&self.0.db, id).await
                }
            }
            .map_err(|error| error.to_string())
        })
    }
    fn databases<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>> {
        Box::pin(self.0.db.all_dbs())
    }
    fn claimed_launch_job_ids(&self) -> HashSet<String> {
        self.0.claimed_launch_job_ids()
    }
    fn project_default_branches(
        &self,
    ) -> Arc<dyn cairn_workflow::advancement::ProjectDefaultBranches> {
        crate::execution::creation::project_default_branches(&self.0.config_dir)
    }
    fn project_library_roots(
        &self,
        db: &LocalDb,
        project_id: &str,
    ) -> Result<cairn_config::library::LibraryRoots, String> {
        cairn_core_base::library_roots::load_blocking(db, &self.0.config_dir, Some(project_id))
    }
    fn resolve_coordinate(&self, repository: &Path, branch: &str) -> Result<String, String> {
        let span = tracing::info_span!(
            target: "profiler",
            "workflow_resolve_coordinate",
            repository_ms = tracing::field::Empty,
            resolve_ms = tracing::field::Empty,
        );
        let _entered = span.enter();
        let elapsed_ms = |since: std::time::Instant| {
            u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
        };
        let jj_binary_path = self.0.jj_binary_path.clone();
        let config_dir = self.0.config_dir.clone();
        let project_repo = repository.to_path_buf();
        let started = std::time::Instant::now();
        let coordinate_repository = run_advancement_db(async move {
            tokio::task::spawn_blocking(move || {
                let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
                cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
            })
            .await
            .map_err(|error| format!("checkpoint coordinate repository task failed: {error}"))?
        });
        span.record("repository_ms", elapsed_ms(started));
        let coordinate_repository = coordinate_repository?;
        let branch = branch.to_owned();
        let resolving = std::time::Instant::now();
        let coordinate = run_advancement_db(async move {
            cairn_vcs::resolve_coordinate(&coordinate_repository, &branch)
                .await
                .map_err(|error| format!("Checkpoint branch '{branch}' is unresolvable: {error}"))
        });
        span.record("resolve_ms", elapsed_ms(resolving));
        coordinate
    }
    fn job_head(&self, job_id: &str) -> Result<String, String> {
        crate::execution::cache::get_job_logical_head_sha(&self.0, job_id)
    }
    fn pr_publish_input_revision<'a>(
        &'a self,
        action_run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(async move {
            let action =
                crate::execution::actions::get_action_run_for_orchestrator(&self.0, action_run_id)
                    .await?;
            self.0
                .pr()
                .pr_publish_input_revision(&self.0, &action)
                .await
        })
    }
    fn decide<'a>(
        &'a self,
        request: DecisionRequest,
    ) -> BoxFuture<'a, Result<crate::models::decision::Decision, String>> {
        Box::pin(async move {
            let project_id = execution_project(&self.0, &request.execution_id).await?;
            self.0
                .decide(project_id.as_deref(), &request.decision, request.input)
                .await
                .map_err(|error| {
                    format!(
                        "Decision node '{}' could not be answered: {error}",
                        request.node_name
                    )
                })
        })
    }
    fn lifecycle_message(&self, job_id: &str, run_id: Option<&str>, event: JobEvent) {
        crate::messages::system::emit_job_event(&self.0, job_id, run_id, event);
    }
    fn projection_changed(&self, execution_id: &str, outcome: &RecomputeOutcome) {
        publish_projection(&self.0, execution_id, outcome);
    }
    fn execution_swept(&self, execution_id: &str) {
        let orch = self.0.clone();
        let execution_id = execution_id.to_string();
        self.0.spawn_detached(async move {
            if let Err(error) =
                crate::execution::report_resolution::drain(&orch, &execution_id).await
            {
                log::warn!("Resolving the report of execution {execution_id} done failed: {error}");
            }
        });
    }
    fn action_run_stopped(&self, action_run_id: &str) {
        let orch = self.0.clone();
        let action_run_id = action_run_id.to_string();
        self.0.spawn_detached(async move {
            crate::execution::actions::action_run_stopped(&orch, &action_run_id).await;
        });
    }
    fn condition_evaluated(
        &self,
        execution_id: &str,
        node_id: &str,
        issue_id: Option<&str>,
        outcome: crate::models::ConditionOutcome,
    ) {
        // WHY: no job turn or lifecycle message announces a blocked condition, so its attention
        // item is emitted here at the boundary.
        if outcome == crate::models::ConditionOutcome::Blocked {
            if let (Some(issue_id), Ok(handle)) = (issue_id, tokio::runtime::Handle::try_current())
            {
                let orch = self.0.clone();
                let issue_id = issue_id.to_string();
                cairn_common::task::spawn_on(&handle, async move {
                    orch.wake_for_issue(&issue_id).await
                });
            }
        }
        let condition_ref = format!("{execution_id}/{node_id}");
        let fact_kind = match outcome {
            crate::models::ConditionOutcome::Routed => "evaluated",
            crate::models::ConditionOutcome::Blocked => "blocked",
        };
        if let Err(error) = crate::orchestrator::wakes::route_condition_event(
            &self.0,
            &condition_ref,
            fact_kind,
            None,
        ) {
            log::warn!("failed to route condition wake for {condition_ref}: {error}");
        }
    }
    fn continue_job(&self, job_id: &str, message: &str) -> Result<(), String> {
        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::System,
            &self.0,
            job_id,
            Some(crate::execution::jobs::ResumeMessage::cairn(message)),
            None,
            None,
        )
        .map(|_| ())
    }
    fn resume_parent(&self, job_id: &str, mode: ParentResume) -> Result<(), String> {
        match mode {
            ParentResume::Live => {
                crate::execution::delegation::resume_suspended_parent_after_task_completion(
                    &self.0, job_id,
                )
            }
            ParentResume::Repair => {
                crate::execution::delegation::resume_parked_parent_after_repair(&self.0, job_id)
            }
        }
    }
    fn run_error(&self, run_id: &str, error: &str) {
        crate::orchestrator::session::insert_error_event(&self.0, run_id, None, error);
    }
    fn checkpoint<'a>(
        &'a self,
        job_id: &'a str,
        node_name: &'a str,
        command: &'a str,
    ) -> BoxFuture<'a, Result<ExecutedCheckpoint, String>> {
        Box::pin(
            crate::execution::conditions::execute_programmatic_checkpoint(
                &self.0, job_id, node_name, command,
            ),
        )
    }
    fn execution_snapshot_guard<'a>(
        &'a self,
        execution_id: &'a str,
    ) -> BoxFuture<'a, Box<dyn std::any::Any + Send>> {
        Box::pin(async move {
            let guard: Box<dyn std::any::Any + Send> =
                Box::new(self.0.execution_lock(execution_id).lock_owned().await);
            guard
        })
    }
    fn execute<'a>(
        &'a self,
        workload: Workload,
    ) -> BoxFuture<'a, Result<Option<EffectResult>, String>> {
        Box::pin(async move {
            if let Some(executor) = self.0.executor.get() {
                executor.execute(&self.0, workload).await
            } else {
                log::error!("No executor configured — cannot execute {workload:?}");
                Ok(None)
            }
        })
    }
}

fn publish_projection(orch: &Orchestrator, execution_id: &str, outcome: &RecomputeOutcome) {
    for change in &outcome.changes {
        if change.to.is_terminal() || change.to == JobStatus::Idle {
            orch.pr().merge_inputs_changed(orch, &change.job_id);
        }
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::job_db_change_ids(
                "update",
                &change.job_id,
                change.issue_id.as_deref(),
                None,
                Some(execution_id),
                change.parent_job_id.as_deref(),
                change.parent_tool_use_id.as_deref(),
                &change.project_id,
            ),
        );
    }
    let project_id = outcome.project_id.as_deref().or_else(|| {
        outcome
            .changes
            .first()
            .map(|change| change.project_id.as_str())
    });
    match project_id {
        Some(project_id) => {
            let issue_id = outcome.issue_id.as_deref();
            let _ = orch.services.emitter.emit(
                "db-change",
                crate::notify::execution_db_change_ids(
                    "update",
                    execution_id,
                    issue_id,
                    project_id,
                ),
            );
            if let Some(issue_id) = issue_id {
                let _ = orch.services.emitter.emit(
                    "db-change",
                    crate::notify::issue_db_change_ids("update", issue_id, Some(project_id)),
                );
            }
        }
        None => log::warn!(
            "execution {execution_id} recomputed with no project placement; not announced"
        ),
    }

    // WHY: a job settling onto a merged or closed issue moved for no fact of its own and the
    // resolution already announced itself, so it gets only the db-change above; otherwise boot
    // repair would announce a completion for every job it settles.
    let changes: Vec<&cairn_workflow::advancement::JobStatusChange> = outcome
        .changes
        .iter()
        .filter(|change| change.is_announced())
        .collect();

    // WHY: fact sites carry their own typed events; recompute announces only a terminal flip its
    // own transaction made, since recovery can touch old terminal issues without resolving them
    // again.
    for issue_id in &outcome.newly_terminal_issue_ids {
        let dbs = orch.db.clone();
        let issue_id_owned = issue_id.clone();
        let lookup = run_advancement_db(async move {
            let db = cairn_core_base::issues::queries::owning_db_for_issue(&dbs, &issue_id_owned)
                .await
                .map_err(|e| e.to_string())?;
            crate::orchestrator::attention::read_issue_for_attention(&db, &issue_id_owned).await
        });
        if let Ok(ctx) = lookup {
            // WHY: the issue may have reopened since the transaction committed.
            if ctx.status.is_terminal() {
                orch.emit_attention_event(crate::orchestrator::AttentionEvent {
                    issue_id: issue_id.clone(),
                    issue_uri: ctx.issue_uri(),
                    fact: crate::orchestrator::AttentionFact::Resolved {
                        final_status: ctx.status.clone(),
                        settlement: None,
                    },
                    attention: ctx.attention,
                    status: ctx.status,
                    updated_at: ctx.updated_at,
                    route_provenance: None,
                });
            }
        }
    }

    for change in &changes {
        match change.to {
            JobStatus::Complete => {
                crate::messages::system::emit_job_event(
                    orch,
                    &change.job_id,
                    None,
                    crate::messages::system::JobEvent::Completed,
                );
            }
            JobStatus::Failed => {
                crate::messages::system::emit_job_event(
                    orch,
                    &change.job_id,
                    None,
                    crate::messages::system::JobEvent::Failed,
                );
            }
            JobStatus::Blocked => {
                if let Some(reason) = &change.blocked_reason {
                    log::info!(
                        "Job {} blocked without lifecycle message: {}",
                        &change.job_id[..change.job_id.len().min(8)],
                        reason
                    );
                }
                if change.emits_blocked_lifecycle_message() {
                    crate::messages::system::emit_job_event(
                        orch,
                        &change.job_id,
                        None,
                        crate::messages::system::JobEvent::Blocked { reason: None },
                    );
                }
            }
            _ => {}
        }
        if change.fires_job_ended() {
            let _ = orch.trigger_events.send(TriggerEvent::JobEnded {
                job_id: change.job_id.clone(),
            });
        }
    }

    // WHY: a job stopping is the edge that usually fires last for a build child, and the only
    // covering edge for a plan gate, which has no PR and no turn-end check cadence; action runs are
    // covered by `execution::actions::action_run_stopped`. The evaluator is gated and deduped, so
    // re-evaluation is idempotent.
    let review_issue_ids: std::collections::HashSet<String> = changes
        .iter()
        .filter(|change| change.settles_for_review())
        .filter_map(|change| change.issue_id.clone())
        .collect();
    for issue_id in review_issue_ids {
        let orch_for_review = orch.clone();
        orch.spawn_detached(async move {
            crate::orchestrator::lifecycle::evaluate_review_readiness(&orch_for_review, &issue_id)
                .await;
        });
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn publish_projection(orch: &Orchestrator, execution_id: &str, outcome: &RecomputeOutcome) {
        super::publish_projection(orch, execution_id, outcome)
    }
}
