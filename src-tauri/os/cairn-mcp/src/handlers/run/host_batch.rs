#[cfg(any(test, feature = "test-utils"))]
use super::budget::answer_reserve;
use super::budget::{CallDeadlines, RUN_BATCH_CEILING};
use super::placement::abandoned_batch_text;
use super::process::run_one;
#[cfg(any(test, feature = "test-utils"))]
use super::serve::answer_call;
use cairn_common::run_contract::run_item_stream_id;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::bounds::RUN_ITEM_CEILING_WHY;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::output::run_envelope;
use cairn_core::internal::runs::batches::records::{BatchResidence, RunBatchSettlement};
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::runs::batches::settlement::BatchAnswer;
use cairn_core::internal::runs::batches::settlement::{
    settle_run_batch, settled_envelope, SettledRunBatch,
};
use cairn_core::internal::runs::batches::types::{ItemOutcome, RunSpec};
use cairn_core::internal::runs::batches::{detached, BatchControl};
use cairn_core::responses::{Interruption, InvocationInterrupt};
use cairn_platform::stack::off_frame;

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub struct HostBatch {
    pub(super) request: McpCallbackRequest,
    pub(super) sent_payload: serde_json::Value,
    pub(super) cwd: String,
    pub(super) tool_use_id: String,
    pub(super) run_context: Option<cairn_core_base::run_context::RunContext>,
    pub(super) resolved: Vec<(String, Result<RunSpec, String>)>,
    pub(super) sequential: bool,
    pub(super) stop_on_error: bool,
}

impl HostBatch {
    pub(super) fn may_outlive_grace(&self) -> bool {
        self.resolved.iter().any(|(_, spec)| match spec {
            Ok(RunSpec::ResponseCall { .. } | RunSpec::McpCall(_)) => true,
            Ok(RunSpec::ModelDoor { door, .. }) => door.outlives_grace(),
            _ => false,
        })
    }

    pub(super) fn background(&self) -> Background {
        let mut background = Background::Never;
        for (_, spec) in &self.resolved {
            let (asked, timeout, unasked_goes) = match spec {
                Ok(RunSpec::McpCall(call)) => (call.background, call.timeout, true),
                Ok(RunSpec::ResponseCall {
                    background,
                    timeout,
                    ..
                }) => (*background, *timeout, false),
                _ => continue,
            };
            match asked {
                Some(true) => return Background::Now,
                None if unasked_goes && timeout.is_none() => {
                    background = Background::PastWindow;
                }
                _ => {}
            }
        }
        background
    }
}

pub(super) const BACKGROUND_REQUESTED: &str = "an item in it asked for `background: true`";

pub(super) const UNDECLARED_PAST_WINDOW: &str = "an MCP-tool call in it declared no `timeout` and was still running when this call's 120-second window closed";

pub(super) async fn run_host_items(
    orch: &Orchestrator,
    batch: HostBatch,
    interrupt: Option<&InvocationInterrupt>,
    batch_request_id: Option<&str>,
) -> Vec<ItemOutcome> {
    let HostBatch {
        request,
        sent_payload,
        cwd,
        tool_use_id,
        run_context,
        resolved,
        sequential,
        stop_on_error,
    } = batch;
    if sequential {
        let mut outcomes: Vec<ItemOutcome> = Vec::with_capacity(resolved.len());
        for (index, (header, spec)) in resolved.into_iter().enumerate() {
            if interrupt.is_some_and(|interrupt| interrupt.fired().is_some()) {
                break;
            }
            let stream_id = run_item_stream_id(&tool_use_id, index);
            if let Some(request_id) = batch_request_id {
                detached::note_item_started(request_id, index);
            }
            let outcome = off_frame(|| {
                run_one(
                    orch,
                    &request,
                    &sent_payload,
                    &cwd,
                    &stream_id,
                    run_context.as_ref(),
                    batch_request_id,
                    header,
                    spec,
                    interrupt,
                )
            })
            .await;
            if let Some(request_id) = batch_request_id {
                // WHY: a suspension re-runs the whole call, so it counts as finished.
                detached::note_item_finished(
                    request_id,
                    index,
                    outcome.succeeded || outcome.suspended,
                );
            }
            let stop = outcome.suspended || (!outcome.succeeded && stop_on_error);
            outcomes.push(outcome);
            if stop {
                break;
            }
        }
        return outcomes;
    }
    // WHY: each item task is wrapped in `AbortOnDrop`: a bare spawned task would outlive a
    // cancelled call and keep its process group running.
    let mut handles = Vec::with_capacity(resolved.len());
    for (index, (header, spec)) in resolved.into_iter().enumerate() {
        let orch = orch.clone();
        let cwd = cwd.clone();
        let stream_id = run_item_stream_id(&tool_use_id, index);
        let run_context = run_context.clone();
        let request = request.clone();
        let sent_payload = sent_payload.clone();
        let interrupt = interrupt.cloned();
        let batch_request_id = batch_request_id.map(str::to_owned);
        handles.push(AbortOnDrop(cairn_common::task::spawn(async move {
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_started(request_id, index);
            }
            let outcome = run_one(
                &orch,
                &request,
                &sent_payload,
                &cwd,
                &stream_id,
                run_context.as_ref(),
                batch_request_id.as_deref(),
                header,
                spec,
                interrupt.as_ref(),
            )
            .await;
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_finished(request_id, index, outcome.succeeded);
            }
            outcome
        })));
    }
    let mut outcomes = Vec::with_capacity(handles.len());
    for handle in &mut handles {
        match (&mut handle.0).await {
            Ok(outcome) => outcomes.push(outcome),
            Err(e) => outcomes.push(ItemOutcome::failed(
                "<item>".to_string(),
                format!("Failed to join run task: {e}"),
            )),
        }
    }
    outcomes
}

async fn settle_host_batch(
    orch: &Orchestrator,
    settlement: &RunBatchSettlement,
    outcomes: Vec<ItemOutcome>,
) -> SettledRunBatch {
    settle_run_batch(
        orch,
        settlement,
        BatchResidence::Home,
        outcomes,
        None,
        None,
        None,
        None,
        None,
    )
    .await
}

fn joined_host_outcomes(
    joined: Result<Vec<ItemOutcome>, tokio::task::JoinError>,
) -> Vec<ItemOutcome> {
    joined.unwrap_or_else(|error| {
        vec![ItemOutcome::failed(
            "<batch>".to_string(),
            format!("Failed to join run task: {error}"),
        )]
    })
}

pub(super) async fn run_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
    suspendable: bool,
) -> String {
    let background = batch.background();
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: true,
        may_park: suspendable,
        verdict_only: settlement.verdict_only,
        background,
    });
    if control.facts().background == Background::Now {
        control.backgrounded.notify_one();
    }
    control.phase_done("prepare");
    let (interrupter, interrupt) = cairn_core::responses::interruption();
    control.set_interrupter(interrupter);
    control.prepared_for_steering.notify_one();
    let (task_orch, request_id) = (orch.clone(), control.request_id.clone());
    let mut handle = cairn_common::task::spawn(async move {
        run_host_items(&task_orch, batch, Some(&interrupt), Some(&request_id)).await
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let joined = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => joined,
        Err(_) => {
            control.interrupt(Interruption::Capped {
                limit: RUN_BATCH_CEILING,
                name: "run batch ceiling",
                why: RUN_ITEM_CEILING_WHY,
            });
            handle.await
        }
    };
    control.phase_done("place+run");
    if !control.begin_settling() {
        return run_envelope(abandoned_batch_text(), Vec::new());
    }
    let mut settled =
        off_frame(|| settle_host_batch(orch, &settlement, joined_host_outcomes(joined))).await;
    if let Some(note) = control.late_cancel_note() {
        settled.text.push_str(&format!("\n\nNote: {note}."));
    }
    control.phase_done("settle");
    let verdict = match control.cancelled() {
        Some(_) if settled.verdict != detached::SUCCEEDED_VERDICT => "it was cancelled".to_string(),
        _ => settled.verdict.clone(),
    };
    control.set_verdict(verdict);
    settled_envelope(settled)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn run_suspendable_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
) -> String {
    run_host_batch_declaring(orch, settlement, batch, grace, None).await
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn run_host_batch_declaring(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
    need: Option<std::time::Duration>,
) -> String {
    let request = settlement.request.clone();
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        grace,
        answer_reserve(),
        cairn_common::callback_contract::LEGACY_RUN_ANSWER_BOUND,
        need,
    );
    let control = BatchControl::new(settlement.commit_msg.is_some());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (task_orch, task_control) = (orch.clone(), control.clone());
    control.set_items(
        batch
            .resolved
            .iter()
            .map(|(header, _)| header.clone())
            .collect(),
    );
    let live = detached::LiveBatch::claim(&control);
    cairn_common::task::spawn(async move {
        let _live = live;
        let envelope = run_host_batch(
            &task_orch,
            settlement,
            batch,
            &task_control,
            deadlines,
            true,
        )
        .await;
        let _ = tx.send(BatchAnswer::from_envelope(envelope));
    });
    answer_call(orch, &request, deadlines, control, rx).await
}
