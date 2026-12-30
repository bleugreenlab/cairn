use super::attempts::{BatchAttempts, PlacedBatch};
use super::budget::CallDeadlines;
use super::call_answer::CallAnswer;
use super::correlation::batch_label;
use super::durable::{
    cannot_resume_in_place, establish_durable_record, known_own_call, record_detached,
    transcript_records_call, ArmGate, Arming, Durable,
};
use super::entry::{background_reason, unresumable_reason};
use super::selector;
use cairn_core::internal::callback::answer_timeline;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::NestedAnswer;
use cairn_core::internal::runs::batches::open_calls::{pending_steer_at_open, SetAside};
use cairn_core::internal::runs::batches::records::RunBatchSettlement;
use cairn_core::internal::runs::batches::settlement::{
    placement_task_failure, settle_routed_run_batch, unexecuted_failure, BatchAnswer,
    PlacementNotes, SettledRunBatch,
};
use cairn_core::internal::runs::batches::BatchControl;
use cairn_platform::stack::off_frame;

const PENDING_STEER_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

pub async fn answer_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadlines: CallDeadlines,
    control: std::sync::Arc<BatchControl>,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) -> String {
    let mut call = CallAnswer {
        orch: orch.clone(),
        request: request.clone(),
        control,
        deadlines,
        rx: Some(rx),
        held: None,
        arming: None,
        detached: None,
        never_parks: false,
        turn_id: request
            .run_id
            .as_deref()
            .and_then(|run_id| orch.process_state.get_current_turn_id(run_id)),
        answered: false,
    };
    let control = call.control.clone();
    let turn_id = call.turn_id.clone();
    let register = async {
        let Some(run_id) = request.run_id.as_deref() else {
            return;
        };
        if control.nested.get().is_some() || !request.is_model_facing() {
            return;
        }
        if !known_own_call(orch, request) && !transcript_records_call(orch, request, turn_id).await
        {
            return;
        }
        control.prepared_for_steering.notified().await;
        orch.steerable_calls().open(
            run_id,
            request.tool_use_id.clone(),
            batch_label(control.runs(&request.payload)),
            &control,
        );
        let window_ends = tokio::time::Instant::now() + PENDING_STEER_WINDOW;
        if pending_steer_at_open(orch, run_id).await.is_none() {
            return;
        }
        #[cfg(test)]
        control.pending_steer_window.send_replace(Some(window_ends));
        tokio::time::sleep_until(window_ends).await;
        // WHY: a sibling call's tool boundary may have delivered the message during the window.
        if let Some(message) = pending_steer_at_open(orch, run_id).await {
            control.steer_unless_set_aside(&SetAside::Message(message));
        }
    };
    let mut answer = std::pin::pin!(serve_batch_call(&mut call, orch, request, deadlines));
    tokio::select! {
        biased;
        reply = &mut answer => reply,
        () = register => answer.await,
    }
}

async fn serve_batch_call(
    call: &mut CallAnswer,
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadlines: CallDeadlines,
) -> String {
    let first = if deadlines.holds_past_grace() {
        deadlines.grace
    } else {
        deadlines.work
    };
    enum FirstWait {
        Waited(Option<Box<BatchAnswer>>),
        Background,
        Steered,
    }
    let control = call.control.clone();
    // WHY: a nested run filed without waiting is promised a handle, so its prepared signal
    // outranks a ready result.
    let handle_first = control.nested.get() == Some(&NestedAnswer::HandleAtOnce);
    loop {
        let waited = if handle_first {
            tokio::select! {
                biased;
                () = control.backgrounded.notified() => FirstWait::Background,
                answer = call.wait_until(first) => FirstWait::Waited(answer.map(Box::new)),
                () = control.steered.notified() => FirstWait::Steered,
            }
        } else {
            tokio::select! {
                biased;
                answer = call.wait_until(first) => FirstWait::Waited(answer.map(Box::new)),
                () = control.backgrounded.notified() => FirstWait::Background,
                () = control.steered.notified() => FirstWait::Steered,
            }
        };
        match waited {
            FirstWait::Waited(Some(answer)) => return call.answer(*answer).await,
            FirstWait::Waited(None) => break,
            FirstWait::Background => {
                let reason = background_reason(&control);
                return call.detach(reason).await;
            }
            FirstWait::Steered => {
                if let Some(reply) = call.detach_for_message().await {
                    return reply;
                }
            }
        }
    }
    call.never_parks = control.nested.get().is_some()
        || !request.is_model_facing()
        || cannot_resume_in_place(orch, request).await;
    let unresumable = unresumable_reason(&control, request);
    if deadlines.holds_past_grace() && call.control.facts().may_park && call.never_parks {
        match tokio::time::timeout_at(
            deadlines.work,
            record_detached(orch, request, &call.control, unresumable),
        )
        .await
        {
            Ok(Ok(record)) => call.detached = Some(record),
            Ok(Err(error)) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: {error}",
                call.control.request_id
            ),
            Err(_) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: its write outlived the work window",
                call.control.request_id
            ),
        }
        match call.wait_steerable(deadlines.work).await {
            Ok(Some(answer)) => return call.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
    } else if deadlines.holds_past_grace() && call.control.facts().may_park {
        // WHY: arming waits on the project store lock, so it runs on its own task while the call
        // keeps watching.
        let started = std::time::Instant::now();
        let gate = std::sync::Arc::new(ArmGate::default());
        let task = cairn_common::task::spawn({
            let (orch, request, control, gate) = (
                orch.clone(),
                request.clone(),
                call.control.clone(),
                gate.clone(),
            );
            async move {
                establish_durable_record(
                    &orch,
                    &request,
                    &control,
                    Durable::Hold,
                    deadlines.work,
                    Some(&gate),
                )
                .await
            }
        });
        call.arming = Some(Arming { gate, task });
        let answer = call.race_arming(deadlines.work).await;
        answer_timeline::record_phase("hold", started.elapsed());
        match answer {
            Ok(Some(answer)) => return call.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
    }
    call.park(request).await
}

pub(super) async fn settle_joined_batch(
    orch: &Orchestrator,
    handle: &str,
    settlement: &RunBatchSettlement,
    control: &BatchControl,
    joined: Result<BatchAttempts, tokio::task::JoinError>,
    ceiling: Option<String>,
) -> SettledRunBatch {
    let BatchAttempts {
        placed,
        grant_without_result,
    } = match joined {
        Ok(attempts) => attempts,
        Err(error) => {
            let failure = placement_task_failure(&error);
            return SettledRunBatch::failure(failure.text(), failure.status());
        }
    };
    let commits = settlement.commit_msg.is_some();
    let refused = |detail: String| {
        let detail = match settlement.scratch_affinity.as_deref() {
            Some(note) => format!("{detail}\n\n{note}"),
            None => detail,
        };
        let detail = cairn_core::internal::fleet::placement_default::with_default_suffix(
            settlement.node_default.as_ref(),
            detail,
        );
        let failure = unexecuted_failure(handle, detail, grant_without_result.clone(), commits);
        SettledRunBatch::failure(failure.text(), failure.status())
    };
    let mut settled = match placed {
        PlacedBatch::Cell(outcome, residence, notes) => {
            let notes = PlacementNotes {
                scratch_affinity: settlement.scratch_affinity.clone(),
                ..*notes
            };
            off_frame(|| {
                settle_routed_run_batch(
                    orch,
                    handle,
                    settlement,
                    residence,
                    *outcome,
                    grant_without_result.clone(),
                    ceiling,
                    notes,
                    Some(&control.ledger),
                )
            })
            .await
        }
        PlacedBatch::Refused(refusal) => refused(format!("{refusal}.")),
        PlacedBatch::NoEnvironment(diagnostic) => refused(no_environment_detail(&diagnostic)),
        PlacedBatch::NoRoom(detail) => refused(detail),
    };
    if !settled.suspended {
        settled.text = selector::with_clear_notice(
            settlement.default_clear_notice.as_deref(),
            std::mem::take(&mut settled.text),
        );
    }
    settled
}

fn no_environment_detail(diagnostic: &str) -> String {
    match diagnostic.find(cairn_fleet::eligibility::PROJECT_CONFIG_REFUSAL) {
        Some(start) => format!("{}.", &diagnostic[start..]),
        None => format!("this job's environment could not be reached ({diagnostic})."),
    }
}
