use super::budget::{append_timeout_summary, timeout_summary, CallDeadlines};
use super::classes::drop_classes_that_do_not_raise;
use super::correlation::{correlate_batch_call, reissue_refusal};
use super::entry::{
    refuse_malformed_items, refuse_retired_surface_targets, suspending_bucket_refusal, wait_item,
    NestedCall,
};
use super::prepare::prepare_and_run_batch;
use super::serve::answer_call;
use super::tools;
use cairn_core::internal::callback::answer_timeline;
use cairn_core::internal::callback::answer_timeline::AnswerOutcome;
use cairn_core::internal::callback::types::{parse_payload, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::output::{run_envelope, run_input_refusal};
use cairn_core::internal::runs::batches::records::envelope_reports_run_failure;
use cairn_core::internal::runs::batches::settlement::BatchAnswer;
use cairn_core::internal::runs::batches::types::RunPayload;
use cairn_core::internal::runs::batches::{detached, ledger, BatchControl};
use cairn_core::responses::Interruption;
use cairn_db::storage::tool_calls::Caller;

pub(super) async fn handle_normalized_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
    line: &mut Option<cairn_common::read::BatchHandle>,
    nested: Option<&NestedCall>,
) -> String {
    let arrival = tokio::time::Instant::now();
    if let Some(refusal) = cairn_common::call_shape::unread_string("run", &request.payload) {
        return run_input_refusal(refusal);
    }
    let mut payload: RunPayload = match parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return run_input_refusal(error),
    };
    if let Err(error) = refuse_malformed_items(&payload) {
        return run_input_refusal(error);
    }
    if let Some(run_id) = request
        .run_id
        .as_deref()
        .filter(|_| payload.commit_msg.is_some())
    {
        match cairn_core::execution::jobs::run_is_read_only(orch, run_id).await {
            Ok(false) => {}
            Ok(true) => {
                return run_input_refusal(
                    "This agent is read-only and cannot run with commit_msg.".into(),
                );
            }
            Err(error) => {
                return run_input_refusal(format!(
                    "Cannot verify the agent's authority to commit: {error}"
                ));
            }
        }
    }
    let (mut rerun, recorded_call) = match nested {
        Some(_) => (None, None),
        None => (
            crate::dispatch::replay::take(),
            cairn_core::internal::callback::calls::current(),
        ),
    };
    if let Some(rerun) = &mut rerun {
        adjustments.append(&mut rerun.adjustments);
        for (item, snapshot) in payload.commands.iter_mut().zip(rerun.snapshots.drain(..)) {
            item.scoped_tool = snapshot;
        }
    }
    if let Err(error) =
        tools::expand(orch, request, &mut payload, rerun.is_some(), adjustments).await
    {
        return run_input_refusal(error);
    }
    if let Some(refusal) = suspending_bucket_refusal(&payload) {
        return run_input_refusal(refusal.into());
    }
    // WHY: the transcript holds the call as the agent sent it, so everything that finds the
    // call there, or tells it from its source, compares that form.
    let as_sent = rerun.as_ref().map(|rerun| McpCallbackRequest {
        payload: rerun.sent.clone(),
        ..request.clone()
    });
    let request = as_sent.as_ref().unwrap_or(request);
    if payload
        .commands
        .iter()
        .any(|item| item.scoped_tool.is_some())
    {
        let mut effective = serde_json::to_value(&payload).expect("run payload serializes");
        drop_classes_that_do_not_raise(&mut effective, adjustments);
        payload =
            serde_json::from_value(effective).expect("admission preserves the run payload shape");
    }
    for (i, item) in payload.commands.iter_mut().enumerate() {
        match cairn_common::run_contract::validate_run_pins(
            item.pinned_metrics.as_deref(),
            item.wait_for.is_some(),
            item.repl.is_some(),
            item.command.is_some() || item.code.is_some(),
            item.target.as_deref(),
        )
        .map_err(|error| format!("commands[{i}].pinned_metrics: {error}"))
        {
            Ok(pins) => item.pinned_metrics = pins,
            Err(error) => return run_input_refusal(error),
        }
    }

    if payload.commands.is_empty() {
        return run_input_refusal(
            "Invalid payload: `commands` must contain at least one item".to_string(),
        );
    }

    if let Err(error) = refuse_retired_surface_targets(orch, request, &payload).await {
        return run_envelope(error, Vec::new());
    }

    let commit_present = payload.commit_msg.is_some();

    let (service_branch, page_call) = match orch.project_services.runs.for_request(request) {
        Some(service) => {
            if commit_present {
                return run_input_refusal(format!(
                    "service `{}` cannot commit: a service's run batches are verdict-only",
                    service.service
                ));
            }
            let page_call = service.is_page_call();
            (Some(service.default_branch), page_call)
        }
        None => (None, false),
    };

    if page_call {
        if let Some((i, _)) = payload
            .commands
            .iter()
            .enumerate()
            .find(|(_, item)| item.pinned_metrics.is_some())
        {
            return run_input_refusal(format!(
                "commands[{i}].pinned_metrics: page calls do not report batch progress"
            ));
        }
    }

    // WHY: asked before the waitFor and workflow arms, which durably suspend the caller; the gate
    // is `commit_posture_refusal`, shared with the write verb.
    if commit_present {
        if let Some(refusal) =
            cairn_core::internal::callback::commit_admission::commit_posture_refusal(
                &orch.db, request,
            )
            .await
        {
            return run_envelope(refusal, Vec::new());
        }
    }

    if let Some(run_id) = request.run_id.as_deref() {
        if let Err(refusal) = cairn_core::execution::queue::batched::refuse_batch_without_a_turn(
            &orch.db.local,
            run_id,
        )
        .await
        {
            return run_envelope(refusal, Vec::new());
        }
    }

    if let Some(wait) = wait_item(&payload) {
        let text = match wait {
            Ok(wait) => {
                crate::handlers::owned_wait::handle_owned_wait(orch, request, wait, adjustments)
                    .await
            }
            Err(refusal) => refusal.to_string(),
        };
        return run_envelope(text, Vec::new());
    }

    if let Some((project, workflow_id)) =
        crate::handlers::workflows::detect_workflow_target(&payload.commands)
    {
        if payload.commands.len() != 1 {
            return run_envelope(
                "A workflow run target must be the only item in its batch (it suspends the caller)."
                    .to_string(),
                Vec::new(),
            );
        }
        let result = crate::handlers::workflows::invoke_workflow(
            orch,
            request,
            project,
            workflow_id,
            &payload.commands[0],
        )
        .await;
        return run_envelope(result, Vec::new());
    }

    let correlated = match nested {
        Some(_) => None,
        None => correlate_batch_call(orch, request).await,
    };
    let inferred_tool_use = correlated.is_some();
    let request = correlated.as_ref().unwrap_or(request);
    let scoped = payload
        .commands
        .iter()
        .any(|item| item.scoped_tool.is_some());
    let expanded = (rerun.is_some() || scoped).then(|| {
        let mut projected = payload.clone();
        for item in &mut projected.commands {
            if let Some(snapshot) = item.scoped_tool.take() {
                item.command = None;
                item.code = None;
                item.target = Some(snapshot.uri);
            }
        }
        let mut runs = serde_json::to_value(&projected).expect("run payload serializes");
        if let (Some(origin), Some(fields)) = (
            request
                .payload
                .get(cairn_common::protocol::CALLBACK_ORIGIN_KEY),
            runs.as_object_mut(),
        ) {
            fields.insert(
                cairn_common::protocol::CALLBACK_ORIGIN_KEY.to_string(),
                origin.clone(),
            );
        }
        runs
    });
    let inline = nested.and_then(|nested| nested.inline);
    let deadlines = match inline {
        Some(inline) => CallDeadlines::inline_child(arrival, inline.deadline()),
        None => CallDeadlines::for_batch(arrival, request, expanded.as_ref()),
    };
    // WHY: a cell's child has no transport to retry a lost answer, and a cell that repeats a
    // batch means to.
    if inline.is_none() {
        if let Some(refusal) = reissue_refusal(orch, request).await {
            answer_timeline::set_outcome(AnswerOutcome::Refused);
            return run_envelope(refusal.to_string(), Vec::new());
        }
    }
    let control = BatchControl::new(commit_present);
    if let Some(nested) = nested {
        let _ = control.nested.set(nested.answer);
        let mark = nested.mark.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(mark) = mark {
            let _ = control.inline_child.set(mark);
        }
    }
    if !adjustments.is_empty() {
        let _ = control
            .call_notes
            .set(adjustments.iter().map(ToString::to_string).collect());
    }
    let execution_request = match expanded {
        Some(runs) => {
            let mut execution = request.clone();
            execution.payload = runs.clone();
            let _ = control.expanded.set(runs);
            let _ = control.call.set(request.payload.clone());
            execution
        }
        None => request.clone(),
    };
    let mut input = request.payload.clone();
    if let Some(fields) = input.as_object_mut() {
        fields.remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);
    }
    let recorded_call = match recorded_call {
        Some(call) => Some(call),
        None => {
            let caller = match nested {
                Some(nested) if nested.inline.is_some() => Caller::Cell,
                Some(_) => Caller::Model,
                None if request.is_model_facing() => Caller::Model,
                None => Caller::Script,
            };
            cairn_core::internal::callback::calls::open_run(orch, request, input.clone(), caller)
                .await
        }
    };
    control
        .ledger
        .open(
            orch,
            request,
            &control.request_id,
            commit_present,
            control.arrived_ms,
            ledger::Recorded {
                call_number: recorded_call.as_ref().map(|call| call.number),
                ..ledger::Recorded::of(
                    &payload,
                    &input,
                    rerun
                        .as_ref()
                        .map(|rerun| (rerun.source_batch.as_deref(), rerun.patches.as_slice())),
                )
            },
        )
        .await;
    if let Some(nested) = nested {
        let _ = nested.handle.set(control.handle());
    }
    if control.ledger.number().is_some() {
        if let Some(call) = &recorded_call {
            call.link_batch(&control.request_id).await;
        }
        *line = Some(cairn_common::read::BatchHandle {
            uri: control.handle(),
            rerun_of: rerun.as_ref().map(|rerun| rerun.source_uri.clone()),
            patches: rerun.as_ref().map_or(0, |rerun| rerun.patches.len()),
        });
    }
    // WHY: a service call's batches end with the call (`project_services::end_run`).
    let held_run = request.run_id.clone().filter(|_| service_branch.is_some());
    if let Some(run_id) = held_run.as_deref() {
        if !orch
            .project_services
            .runs
            .hold_batch(run_id, &control.request_id, control.clone())
        {
            control.interrupt(Interruption::Cancelled("the call ended".into()));
            control.stop(orch);
        }
    }
    let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
    let (task_orch, task_request, task_control) =
        (orch.clone(), execution_request, control.clone());
    let task_adjustments = adjustments.clone();
    let summary = timeout_summary(&payload);
    let resume_summary = summary.clone();
    log::info!(
        "run batch {} starts for run {}",
        control.request_id,
        request.run_id.as_deref().unwrap_or("(none)")
    );
    let live = detached::LiveBatch::claim(&control);
    // WHY: deferred before the batch task spawns, so the fleet cannot acknowledge a result before
    // its answer is sent.
    let result_ack = orch.fleet.defer_result_ack(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let envelope = prepare_and_run_batch(
            &task_orch,
            &task_request,
            inferred_tool_use,
            payload,
            service_branch,
            page_call,
            commit_present,
            &task_control,
            deadlines,
        )
        .await;
        if let Some(run_id) = held_run.as_deref() {
            let text = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&envelope)
                .map_or_else(|_| envelope.clone(), |parsed| parsed.text);
            let refusal = envelope_reports_run_failure(&text).then(|| text.trim().to_string());
            task_orch.project_services.runs.release_batch(
                run_id,
                &task_control.request_id,
                refusal,
            );
        }
        let envelope = append_timeout_summary(envelope, &resume_summary);
        let mut answer = BatchAnswer::from_envelope(envelope);
        if let Some(call) = &recorded_call {
            call.settle_from(&answer.envelope).await;
        }
        // WHY: durable delivery bypasses `handle_run`'s wrapper, so this path applies the notes.
        if !answer.item_suspended {
            answer.resume_text =
                cairn_common::adjustment::with_summary(answer.resume_text, &task_adjustments);
            cairn_common::read::append_run_timeout(
                &mut answer.resume_text,
                (!resume_summary.is_empty()).then_some(resume_summary.as_str()),
            );
        }
        answer._result_ack = Some(result_ack);
        if let Err(answer) = answer_tx.send(answer) {
            log::warn!(
                "run answer lost; batch {} settled: {}",
                task_control.request_id,
                answer.summary()
            );
        }
    });
    let reply = answer_call(orch, request, deadlines, control.clone(), answer_rx).await;
    if control
        .answered_detached
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        *line = None;
    }
    if let Some(nested) = nested {
        if control
            .answered_detached
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let _ = nested.detached.set(control.handle());
        }
    }
    append_timeout_summary(reply, &summary)
}
