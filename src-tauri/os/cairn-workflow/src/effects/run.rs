use super::reduce::reduce_effect_result;
use super::types::{EffectResult, WorkflowEffect};
use crate::advancement::AdvanceError;
use crate::runtime::{WorkflowOwner, WorkflowRuntime, Workload};

#[derive(Debug, Default)]
pub struct EffectLoopReport {
    pub effects_executed: usize,
}

#[tracing::instrument(
    target = "profiler",
    name = "effect_loop",
    skip_all,
    fields(
        effects = effects.len(),
        attempted = tracing::field::Empty,
        kinds = tracing::field::Empty,
        slowest_kind = tracing::field::Empty,
        slowest_ms = tracing::field::Empty,
    )
)]
pub async fn execute_effects(
    runtime: &WorkflowRuntime,
    mut effects: Vec<WorkflowEffect>,
) -> Result<EffectLoopReport, AdvanceError> {
    let mut report = EffectLoopReport::default();
    let mut acks = Vec::new();
    let mut attribution = EffectLoopAttribution::new(tracing::Span::current());

    while !effects.is_empty() {
        let mut batch = std::mem::take(&mut effects).into_iter();
        while let Some(effect) = batch.next() {
            log::debug!("Executing effect: {:?}", effect);
            let retry_effect = effect.clone();
            let started = std::time::Instant::now();
            let result = execute_effect(runtime, effect, &mut effects, &mut acks).await;
            let elapsed = started.elapsed();
            attribution.observe(retry_effect.kind(), elapsed);
            if elapsed >= SLOW_EFFECT {
                log::info!(
                    "effect {} took {}ms: {retry_effect:?}",
                    retry_effect.kind(),
                    elapsed.as_millis()
                );
            }
            match result {
                Ok(true) => report.effects_executed += 1,
                Ok(false) => {}
                Err(mut error) => {
                    if !matches!(retry_effect, WorkflowEffect::StartAgentJobs { .. }) {
                        error.unexecuted.push(retry_effect);
                    }
                    for unexecuted in batch.chain(effects.drain(..)) {
                        match unexecuted {
                            WorkflowEffect::StartAgentJobs { jobs, .. } => {
                                error.claimed_agent_jobs.extend(jobs);
                            }
                            other => error.unexecuted.push(other),
                        }
                    }
                    error.unacked_outbox_ids.extend(acks);
                    return Err(error);
                }
            }
        }
    }

    for (index, id) in acks.iter().enumerate() {
        let started = std::time::Instant::now();
        let acked = mark_outbox_done(runtime, id).await;
        attribution.observe(OUTBOX_ACK, started.elapsed());
        if let Err(message) = acked {
            return Err(AdvanceError {
                message,
                claimed_agent_jobs: Vec::new(),
                unexecuted: Vec::new(),
                unacked_outbox_ids: acks[index..].to_vec(),
            });
        }
    }
    Ok(report)
}

const SLOW_EFFECT: std::time::Duration = std::time::Duration::from_secs(1);

const OUTBOX_ACK: &str = "OutboxAck";

struct EffectLoopAttribution {
    span: tracing::Span,
    kinds: Vec<(&'static str, usize)>,
    attempted: usize,
    slowest: Option<(&'static str, std::time::Duration)>,
}

impl EffectLoopAttribution {
    fn new(span: tracing::Span) -> Self {
        Self {
            span,
            kinds: Vec::new(),
            attempted: 0,
            slowest: None,
        }
    }

    fn observe(&mut self, kind: &'static str, elapsed: std::time::Duration) {
        if kind != OUTBOX_ACK {
            self.attempted += 1;
        }
        match self.kinds.iter_mut().find(|(seen, _)| *seen == kind) {
            Some((_, count)) => *count += 1,
            None => self.kinds.push((kind, 1)),
        }
        if self.slowest.is_none_or(|(_, slowest)| elapsed > slowest) {
            self.slowest = Some((kind, elapsed));
        }
    }

    fn kinds_field(&self) -> String {
        self.kinds
            .iter()
            .map(|(kind, count)| format!("{kind}={count}"))
            .collect::<Vec<_>>()
            .join(",")
    }
}

impl Drop for EffectLoopAttribution {
    fn drop(&mut self) {
        self.span.record("attempted", self.attempted as u64);
        if self.kinds.is_empty() {
            return;
        }
        self.span.record("kinds", self.kinds_field().as_str());
        if let Some((kind, elapsed)) = self.slowest {
            self.span.record("slowest_kind", kind);
            self.span.record(
                "slowest_ms",
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            );
        }
    }
}

async fn execute_effect(
    runtime: &WorkflowRuntime,
    effect: WorkflowEffect,
    effects: &mut Vec<WorkflowEffect>,
    acks: &mut Vec<String>,
) -> Result<bool, AdvanceError> {
    match effect {
        WorkflowEffect::AdvanceDag {
            execution_id,
            outbox_entry_id,
        } => {
            if let Some(entry_id) = outbox_entry_id {
                acks.push(entry_id);
            }
            let (agent_jobs, new_effects) =
                crate::effects::dag::reduce_dag(runtime, &execution_id).await?;
            if !agent_jobs.is_empty() {
                effects.push(WorkflowEffect::StartAgentJobs {
                    jobs: agent_jobs,
                    cause: super::types::WakeCause::System,
                });
            }
            effects.extend(new_effects);
        }

        WorkflowEffect::EmitLifecycleMessage {
            job_id,
            run_id,
            event,
        } => {
            runtime
                .host
                .lifecycle_message(&job_id, run_id.as_deref(), event);
        }

        WorkflowEffect::StoreConditionEvaluation {
            execution_id,
            node_id,
            verdict,
        } => {
            if record_condition_verdict(runtime, &execution_id, &node_id, &verdict)
                .await?
                .advances()
            {
                effects.push(WorkflowEffect::AdvanceDag {
                    execution_id,
                    outbox_entry_id: None,
                });
            }
        }

        WorkflowEffect::EvaluateCondition {
            execution_id,
            node_id,
            node_name,
            ..
        } => {
            let verdict = evaluate_condition(runtime, &execution_id, &node_id, &node_name).await?;
            effects.extend(reduce_effect_result(EffectResult::ConditionEvaluated {
                execution_id,
                node_id,
                verdict,
            }));
        }

        WorkflowEffect::ApplyCheckpointApproval { job_id } => {
            let new_effects = crate::effects::checkpoint::approve_job_pure(runtime, &job_id)?;
            effects.extend(new_effects);
        }

        WorkflowEffect::BlockCheckpointJob { job_id } => {
            crate::advancement::block_job(runtime, &job_id)?;
            if let Err(e) =
                crate::advancement::wake_upstream_after_checkpoint_failure(runtime, &job_id)
            {
                log::warn!(
                    "Failed to wake upstream after checkpoint {} failed: {}",
                    &job_id[..job_id.len().min(8)],
                    e
                );
            }
        }

        WorkflowEffect::RunCheckpointCommand {
            job_id,
            node_name,
            command,
            cached_pass,
            ..
        } => {
            let result = run_checkpoint(runtime, &job_id, &node_name, &command, cached_pass).await;
            effects.extend(reduce_effect_result(result));
        }

        WorkflowEffect::MarkJobFailed { job_id, error } => {
            crate::advancement::mark_job_failed(runtime, &job_id, &error)?;
        }

        WorkflowEffect::MarkActionRunFailed {
            action_run_id,
            error,
            ..
        } => {
            crate::advancement::mark_action_run_failed(runtime, &action_run_id, &error)?;
        }

        WorkflowEffect::StartAgentJobs { jobs, cause } => {
            if let Err(message) = runtime
                .host
                .execute(Workload::AgentJobs {
                    jobs: jobs.clone(),
                    cause,
                    credential_prompt_allowed: true,
                })
                .await
            {
                return Err(AdvanceError {
                    message,
                    claimed_agent_jobs: jobs,
                    unexecuted: Vec::new(),
                    unacked_outbox_ids: Vec::new(),
                });
            }
        }
        WorkflowEffect::ExecuteAction {
            action_run_id,
            execution_id,
            node_id,
            ctx,
        } => {
            let node = load_action_node(runtime, &action_run_id, &execution_id).await?;
            if !crate::pr_publish_attempts::claim_dispatch(runtime, &action_run_id).await? {
                return Ok(false);
            }
            let action = Workload::Action {
                action_run_id,
                execution_id,
                node_id,
                ctx,
                node: Box::new(node),
            };
            match runtime.effect_tx.clone() {
                Some(queue) => detach_action(runtime.clone(), queue, action),
                None => {
                    if let Some(result) = run_claimed_action(runtime, action).await {
                        effects.extend(reduce_effect_result(result));
                    }
                }
            }
        }
    }
    Ok(true)
}

async fn run_claimed_action(runtime: &WorkflowRuntime, action: Workload) -> Option<EffectResult> {
    let Workload::Action {
        ref action_run_id,
        ref execution_id,
        ..
    } = action
    else {
        unreachable!("run_claimed_action takes an action workload");
    };
    let (action_run_id, execution_id) = (action_run_id.clone(), execution_id.clone());
    let _permit = runtime
        .permits
        .action
        .acquire()
        .await
        .expect("effect semaphore remains open");
    match runtime.host.execute(action).await {
        Ok(result) => result,
        Err(error) => Some(EffectResult::ActionFailed {
            action_run_id,
            execution_id,
            error,
        }),
    }
}

fn detach_action(
    runtime: WorkflowRuntime,
    queue: tokio::sync::mpsc::UnboundedSender<WorkflowEffect>,
    action: Workload,
) {
    cairn_common::task::spawn(async move {
        let started = std::time::Instant::now();
        let action_run_id = match &action {
            Workload::Action { action_run_id, .. } => action_run_id.clone(),
            Workload::AgentJobs { .. } => unreachable!("detach_action takes an action workload"),
        };
        let result = run_claimed_action(&runtime, action).await;
        let elapsed = started.elapsed();
        if elapsed >= SLOW_EFFECT {
            log::info!(
                "detached action {action_run_id} took {}ms",
                elapsed.as_millis()
            );
        }
        if let Some(result) = result {
            requeue_follow_ons(&runtime, &queue, reduce_effect_result(result)).await;
        }
    });
}

async fn requeue_follow_ons(
    runtime: &WorkflowRuntime,
    queue: &tokio::sync::mpsc::UnboundedSender<WorkflowEffect>,
    follow_ons: Vec<WorkflowEffect>,
) {
    for effect in follow_ons {
        let effect = match effect {
            WorkflowEffect::AdvanceDag {
                execution_id,
                outbox_entry_id: None,
            } => match runtime.enqueue_advance(&execution_id).await {
                Ok(_) => continue,
                Err(error) => {
                    log::warn!(
                        "Could not persist the advance after an action in {execution_id}; sending it unpersisted: {error}"
                    );
                    WorkflowEffect::AdvanceDag {
                        execution_id,
                        outbox_entry_id: None,
                    }
                }
            },
            other => other,
        };
        if let Err(unsent) = queue.send(effect) {
            log::warn!(
                "Effect queue closed before an action's follow-on was delivered: {:?}",
                unsent.0
            );
        }
    }
}

pub async fn run_checkpoint(
    runtime: &WorkflowRuntime,
    job_id: &str,
    node_name: &str,
    command: &str,
    cached_pass: bool,
) -> EffectResult {
    if cached_pass {
        log::info!(
            "Programmatic checkpoint '{}' using cached pass, auto-approving",
            node_name
        );
        return EffectResult::CheckpointComplete {
            job_id: job_id.to_string(),
            passed: true,
            error: None,
        };
    }

    let checkpoint_result = {
        let _permit = runtime
            .permits
            .checkpoint
            .acquire()
            .await
            .expect("effect semaphore remains open");
        runtime.host.checkpoint(job_id, node_name, command).await
    };
    let (commit_sha, output) = match checkpoint_result {
        Ok(result) => (Some(result.coordinate), result.output),
        Err(e) => {
            log::error!("Programmatic checkpoint '{}' error: {}", node_name, e);
            (
                None,
                crate::conditions::CheckpointRunOutput {
                    passed: false,
                    exit_code: -1,
                    stdout: String::new(),
                    stderr: e,
                },
            )
        }
    };

    if let Err(e) = crate::checkpoint_runs::record_checkpoint_run(
        runtime,
        job_id,
        command,
        commit_sha.as_deref(),
        &output,
    ) {
        log::warn!("Failed to record checkpoint run for '{}': {}", node_name, e);
    }

    if output.passed {
        log::info!(
            "Programmatic checkpoint '{}' passed, auto-approving",
            node_name
        );
    } else {
        log::info!(
            "Programmatic checkpoint '{}' failed (exit {}), blocking",
            node_name,
            output.exit_code
        );
    }

    EffectResult::CheckpointComplete {
        job_id: job_id.to_string(),
        passed: output.passed,
        error: if output.passed {
            None
        } else {
            Some(format!(
                "Programmatic check failed (exit {}): {}",
                output.exit_code, command
            ))
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordedVerdict {
    Routed,
    Blocked,
    Refused,
}

impl RecordedVerdict {
    pub(crate) fn advances(self) -> bool {
        self == RecordedVerdict::Routed
    }
}

pub(crate) async fn record_condition_verdict(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    node_id: &str,
    verdict: &crate::conditions::ConditionVerdict,
) -> Result<RecordedVerdict, String> {
    let db = runtime.database(WorkflowOwner::Execution(execution_id))?;
    let stored = crate::conditions::store_condition_evaluation(
        &db,
        execution_id,
        node_id,
        verdict,
        &*runtime.emitter,
    )
    .await?;
    if !stored.accepted {
        log::info!(
            "Condition node '{node_id}' verdict not recorded: already routed, or execution {execution_id} is no longer live"
        );
        return Ok(RecordedVerdict::Refused);
    }
    runtime.host.condition_evaluated(
        execution_id,
        node_id,
        stored.issue_id.as_deref(),
        verdict.outcome(),
    );
    Ok(match verdict {
        crate::conditions::ConditionVerdict::Routed { .. } => RecordedVerdict::Routed,
        crate::conditions::ConditionVerdict::Blocked { .. } => RecordedVerdict::Blocked,
    })
}

pub(crate) async fn evaluate_condition(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    node_id: &str,
    node_name: &str,
) -> Result<crate::conditions::ConditionVerdict, String> {
    use crate::conditions::ConditionVerdict;

    let db = runtime
        .database(WorkflowOwner::Execution(execution_id))
        .map_err(|error| {
            format!("Failed to resolve owning database for condition node '{node_name}': {error}")
        })?;

    let verdict = match crate::conditions::load_condition_node(&db, execution_id, node_id).await {
        Err(error) => ConditionVerdict::Blocked {
            reason: format!("Failed to load condition node: {error}"),
            decision: None,
        },
        Ok(node) => {
            match crate::conditions::gather_condition_context(&db, execution_id, node_id).await {
                Err(error) => ConditionVerdict::Blocked {
                    reason: format!("Failed to gather condition context: {error}"),
                    decision: None,
                },
                Ok(context) => {
                    let _permit = runtime
                        .permits
                        .condition
                        .acquire()
                        .await
                        .expect("effect semaphore remains open");
                    crate::conditions::evaluate_condition_node(
                        runtime.host.as_ref(),
                        execution_id,
                        &node,
                        &context,
                    )
                    .await
                }
            }
        }
    };

    match &verdict {
        ConditionVerdict::Routed { port, .. } => {
            log::info!("Condition node '{node_name}' evaluated to port '{port}'");
        }
        ConditionVerdict::Blocked { reason, .. } => {
            log::warn!("Condition node '{node_name}' blocked, routed nowhere: {reason}");
        }
    }
    Ok(verdict)
}

async fn mark_outbox_done(runtime: &WorkflowRuntime, id: &str) -> Result<(), String> {
    let id = id.to_string();
    let now = chrono::Utc::now().timestamp() as i32;
    runtime
        .private_db
        .write(|conn| {
            let id = id.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE effect_outbox
                     SET state = 'done',
                         updated_at = ?1
                     WHERE id = ?2",
                    (now, id.as_str()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| format!("Failed to mark outbox entry done: {error}"))
}

pub async fn load_action_node(
    runtime: &WorkflowRuntime,
    action_run_id: &str,
    execution_id: &str,
) -> Result<crate::models::RecipeNode, String> {
    let db = runtime.database(WorkflowOwner::Execution(execution_id))?;
    let node_id = db
        .query_text(
            "SELECT recipe_node_id FROM action_runs WHERE id = ?1",
            (action_run_id.to_owned(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Action run {action_run_id} not found"))?;
    let execution_id = execution_id.to_owned();
    let snapshot = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                crate::advancement::load_execution_snapshot_conn(conn, &execution_id).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    snapshot
        .recipe
        .nodes
        .into_iter()
        .find(|node| node.id == node_id)
        .ok_or_else(|| format!("Node {node_id} not found in snapshot"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn effect_loop_attribution_counts_each_kind_and_keeps_the_slowest() {
        let mut attribution = EffectLoopAttribution::new(tracing::Span::none());
        attribution.observe("AdvanceDag", Duration::from_millis(3));
        attribution.observe("RunCheckpointCommand", Duration::from_millis(10_500));
        attribution.observe("AdvanceDag", Duration::from_millis(2));
        attribution.observe(OUTBOX_ACK, Duration::from_millis(1));

        assert_eq!(
            attribution.kinds_field(),
            "AdvanceDag=2,RunCheckpointCommand=1,OutboxAck=1"
        );
        assert_eq!(attribution.attempted, 3, "an outbox ack is not an effect");
        assert_eq!(
            attribution.slowest,
            Some(("RunCheckpointCommand", Duration::from_millis(10_500)))
        );
    }
}
