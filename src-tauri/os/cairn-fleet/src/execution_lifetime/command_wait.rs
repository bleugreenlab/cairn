use super::{
    describe_runner_stop, grant_left_without_result, withdraw_claim, AboveMemoryCeiling,
    CellAccount, CellPlacement, ClaimedAttemptWatch, ClaimedWait, CompletionObservation,
    EntryDropGuard, ExecutedRequest, ExecutorPlatform, GrantWithoutResult, LeftRunningAttempt,
    PlacementStop, WithdrawalCause, CLAIMED_ATTEMPT_POLL_MS,
};
use crate::connection::SelectedExecutor;
use crate::placement_record::executor_unavailable;
use crate::runtime::FleetRuntime;
use crate::{compact_duration, queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellOutcome, CellUnavailableReason, ClaimedAttemptAccount, ExecutorMessage,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

impl<H> FleetRuntime<H> {
    pub async fn await_claimed_result(
        &self,
        key: &RequestIdentity,
        granted_at_unix_ms: u64,
        mut rx: oneshot::Receiver<CellOutcome>,
    ) -> ClaimedWait {
        if self.owns_operator_act(key) {
            return match rx.await {
                Ok(outcome) => ClaimedWait::Answered(Box::new(outcome)),
                Err(_) => ClaimedWait::ChannelClosed,
            };
        }
        let mut watch = ClaimedAttemptWatch::granted_at(granted_at_unix_ms);
        loop {
            let bound_ms = self.claimed_attempt_silence.get();
            let now = unix_time_ms();
            let silence = self
                .claimed_attempt_account(key, now)
                .and_then(|account| watch.observe(account, now, bound_ms));
            if let Some(silence) = silence {
                // WHY: A result that lands between the silence read and verdict must win.
                return match rx.try_recv() {
                    Ok(outcome) => ClaimedWait::Answered(Box::new(outcome)),
                    Err(oneshot::error::TryRecvError::Closed) => ClaimedWait::ChannelClosed,
                    Err(oneshot::error::TryRecvError::Empty) => ClaimedWait::Silent(silence),
                };
            }
            let poll = Duration::from_millis((bound_ms / 8).clamp(10, CLAIMED_ATTEMPT_POLL_MS));
            tokio::select! {
                biased;
                result = &mut rx => {
                    return match result {
                        Ok(outcome) => ClaimedWait::Answered(Box::new(outcome)),
                        Err(_) => ClaimedWait::ChannelClosed,
                    };
                }
                _ = tokio::time::sleep(poll) => {}
            }
        }
    }

    pub async fn send_command_grant(
        &self,
        orch: &dyn crate::host::FleetHost,
        object_plane: &Arc<cairn_core_base::object_plane::ObjectPlaneState>,
        selected: &SelectedExecutor,
        admission_request: &cairn_common::executor_protocol::CellRequest,
        mut message: ExecutorMessage,
    ) -> Result<(), Box<crate::runtime::AdmissionSendError>> {
        let context = match &message {
            ExecutorMessage::Granted { batch, .. } => batch
                .as_ref()
                .and_then(|batch| batch.runner_context_id.as_deref()),
            _ => unreachable!("command admission requires a grant"),
        };
        let capture = context.and_then(|id| {
            self.runner_contexts
                .lock()
                .unwrap()
                .get(id)
                .and_then(|entry| entry.context.output.lock().unwrap().capture.clone())
        });
        // WHY: An executor may return output before the grant sender observes success.
        let mut capture_gate = match &capture {
            Some(capture) => Some(capture.lock().await),
            None => None,
        };
        if let Some(gate) = &mut capture_gate {
            gate.prepare_grant(orch).await;
        }
        let object_route =
            self.attach_object_route(orch.residency(), admission_request, selected, &mut message);
        let admission = self.send_new_admission(
            selected,
            admission_request,
            crate::admission_policy::resident_work(admission_request, &selected.executor_id),
            message,
        );
        let sent = admission.is_ok();
        if let Some(gate) = &mut capture_gate {
            gate.granted = sent;
            if !sent {
                gate.discard_unsent_grant(orch).await;
            }
        }
        drop(capture_gate);
        if let (true, Some(route)) = (sent, object_route) {
            route.delivered(object_plane);
        }
        admission
    }
}

impl<H> FleetRuntime<H> {
    pub async fn retired_or_stopped(&self, key: &RequestIdentity, stop: Option<&PlacementStop>) {
        tokio::select! {
            () = self.retired(key) => {}
            () = async {
                match stop {
                    Some(stop) => stop.stopped().await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }

    pub async fn retired(&self, key: &RequestIdentity) {
        loop {
            let notified = self.retirements.notified();
            if self.cancelled_leaders.lock().unwrap().remove(key) {
                return;
            }
            notified.await;
        }
    }

    pub fn stopped_outcome(
        &self,
        stopped_at: u64,
        identity: &RequestIdentity,
        granted_to: Option<&str>,
    ) -> CellOutcome {
        let phase = self.withdrawal_phase(identity, granted_to);
        crate::placement_record::runner_stopping(
            stopped_at,
            format!(
                "this runner began shutting down at {} while this request was {phase}; it was withdrawn, and neither the machine nor the work is implicated",
                describe_runner_stop(stopped_at)
            ),
        )
    }
}

impl<H> FleetRuntime<H> {
    pub(super) fn command_enqueue_refusal(
        &self,
        key: &RequestIdentity,
        stop: Option<&PlacementStop>,
    ) -> Option<CellOutcome> {
        if let Some(stopped_at) = self.runner_stop.at() {
            return Some(self.stopped_outcome(stopped_at, key, None));
        }
        if self.cancelled_leaders.lock().unwrap().remove(key)
            || stop.is_some_and(PlacementStop::is_stopped)
        {
            self.preparing_leaders.lock().unwrap().remove(key);
            return Some(CellOutcome::Cancelled {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
            });
        }
        None
    }

    pub fn enqueue_command(
        &self,
        request: &cairn_common::executor_protocol::CellRequest,
        batch: Option<&cairn_common::executor_protocol::ProcessBatch>,
        snapshot: crate::coalescing::SeatSnapshot,
        wait_horizon: Option<crate::placement_record::WaitHorizon>,
    ) -> Option<(queue::EntryId, oneshot::Receiver<CellOutcome>)> {
        use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
        let enqueued = self
            .queue
            .enqueue_with_horizon(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: request.priority == CellPriority::AgentInteractive,
                    execution_residency: batch.and_then(|batch| batch.execution_residency.clone()),
                    hosted_work: None,
                    seat: snapshot.seat,
                },
                unix_time_ms(),
                wait_horizon,
                snapshot.subscribers,
            )
            .ok()?;
        self.preparing_leaders
            .lock()
            .unwrap()
            .remove(&(request.request_id.clone(), request.attempt_id.clone()));
        Some(enqueued)
    }
}

pub struct PreflightedCommand {
    pub placement: CellPlacement,
    pub admission_request: cairn_common::executor_protocol::CellRequest,
    pub message: ExecutorMessage,
}

impl<H> EntryDropGuard<'_, H> {
    pub fn preflight_command(
        &mut self,
        key: &RequestIdentity,
        selected: &SelectedExecutor,
        executor_config: cairn_common::executor_protocol::ExecutorConfig,
        request: cairn_common::executor_protocol::CellRequest,
        mut batch: Option<cairn_common::executor_protocol::ProcessBatch>,
    ) -> Result<PreflightedCommand, Box<CellOutcome>> {
        use crate::eligibility::{cross_verdict_target, native_verdict_platform};
        let verdict_target = if native_verdict_platform(
            &request.verdict_platforms,
            &selected.capabilities.os,
            &selected.capabilities.arch,
        ) {
            None
        } else {
            match (
                cross_verdict_target(
                    &request.verdict_platforms,
                    &request.cross_verdict_targets,
                    &selected.capabilities,
                ),
                batch.as_mut().filter(|batch| !batch.items.is_empty()),
            ) {
                (Some(target), Some(batch)) => {
                    for item in &mut batch.items {
                        item.verdict_target = Some(target.clone());
                    }
                    Some(target.clone())
                }
                _ => {
                    withdraw_claim(selected, &self.entry_id);
                    self.runtime
                        .queue
                        .take(key, queue::TerminalState::Cancelled, unix_time_ms());
                    self.disarm();
                    return Err(Box::new(executor_unavailable(
                        "selected executor cannot stamp the required cross verdict target".into(),
                    )));
                }
            }
        };
        self.runtime
            .queue
            .record_placed_protocol(key, selected.peer_protocol.version());
        let placement = CellPlacement {
            executor_id: selected.executor_id.clone(),
            generation: selected.generation,
            name: self.runtime.executor_name_for_text(&selected.executor_id),
            platform: Some(ExecutorPlatform::advertised(&selected.capabilities)),
            verdict_target,
        };
        let admission_request = request.clone();
        let message = ExecutorMessage::Granted {
            entry_id: self.entry_id.clone(),
            config: executor_config,
            request,
            batch,
            object_routes: Vec::new(),
        };
        if let Err(diagnostic) = crate::admission_policy::validate_launch_frame(&message) {
            withdraw_claim(selected, &self.entry_id);
            self.runtime
                .queue
                .take(key, queue::TerminalState::Cancelled, unix_time_ms());
            self.disarm();
            return Err(Box::new(CellOutcome::Unavailable {
                reason: CellUnavailableReason::AdmissionRejected {
                    reason:
                        cairn_common::executor_protocol::AdmissionRejectionReason::RequestTooLarge,
                },
                diagnostic,
            }));
        }
        Ok(PreflightedCommand {
            placement,
            admission_request,
            message,
        })
    }
}

pub struct CommandWaitOutcome {
    pub outcome: CellOutcome,
    pub ended_by_runner: bool,
    pub abandoned_grant: Option<String>,
}

impl<H> EntryDropGuard<'_, H> {
    pub async fn wait_for_command_result(
        &mut self,
        key: &RequestIdentity,
        granted_at_unix_ms: u64,
        rx: oneshot::Receiver<CellOutcome>,
        placement: &mut CellPlacement,
        binding: Option<&dyn crate::host::GrantBinding>,
    ) -> CommandWaitOutcome {
        let waited = tokio::select! {
            biased;
            waited = async { self.runtime.await_claimed_result(key, granted_at_unix_ms, rx).await } => Ok(waited),
            stopped_at = self.runtime.runner_stop.stopped() => Err(stopped_at),
        };
        // WHY: A reconnect can carry a claim to a later link generation before it answers.
        if let Some((executor_id, generation)) = self
            .runtime
            .queue
            .take_settled_binding(key)
            .or_else(|| self.runtime.queue.binding_of(key))
        {
            if executor_id == placement.executor_id {
                placement.generation = generation;
            }
        }
        let (outcome, ended_by_runner, abandoned_grant) = match waited {
            Ok(ClaimedWait::Answered(outcome)) => {
                let abandoned = match &*outcome {
                    CellOutcome::Unavailable {
                        reason: CellUnavailableReason::RunnerStopping { stopped_at_unix_ms },
                        ..
                    } => Some(format!(
                        "this runner began shutting down at {}",
                        describe_runner_stop(*stopped_at_unix_ms)
                    )),
                    _ => None,
                };
                (*outcome, false, abandoned)
            }
            Ok(ClaimedWait::ChannelClosed) => (
                executor_unavailable(format!(
                    "executor {} (generation {}): result channel closed",
                    placement.executor_id, placement.generation
                )),
                false,
                Some("its result channel closed before the machine answered".to_string()),
            ),
            Err(stopped_at) => {
                self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                (
                    self.runtime
                        .stopped_outcome(stopped_at, key, Some(&placement.executor_id)),
                    true,
                    Some(format!(
                        "this runner began shutting down at {}",
                        describe_runner_stop(stopped_at)
                    )),
                )
            }
            Ok(ClaimedWait::Silent(silence)) => {
                let executor_name = self.runtime.executor_name_for_text(&placement.executor_id);
                log::warn!(
                    "no confirmed progress for request {} attempt {} on {executor_name} for {}ms ({:?}, last progress {:?}); ending the wait",
                    key.0,
                    key.1,
                    silence.quiet_ms,
                    silence.final_account,
                    silence.last_progress,
                );
                let quiet = compact_duration(silence.quiet_ms);
                let abandoned = match silence.final_account {
                    ClaimedAttemptAccount::ClaimBindingMissing => {
                        format!("the queue had no claim binding after {quiet} without progress")
                    }
                    _ => format!("{executor_name} gave no account of it for {quiet}"),
                };
                self.cause = Some(WithdrawalCause::ClaimedAttemptSilent(abandoned.clone()));
                (silence.outcome(key, executor_name), true, Some(abandoned))
            }
        };
        // WHY: A runner-ended wait does not prove the machine released its execution hold.
        if !ended_by_runner && abandoned_grant.is_none() {
            if let Some(control) = binding {
                control.record_release(match &outcome {
                    CellOutcome::Completed { metadata, .. } => {
                        crate::resource_profiles::alone_waited_ms(metadata)
                    }
                    _ => None,
                });
            }
        }
        CommandWaitOutcome {
            outcome,
            ended_by_runner,
            abandoned_grant,
        }
    }
}

pub struct CommandSettlement<'a> {
    pub outcome: CellOutcome,
    pub ended_by_runner: bool,
    pub abandoned_grant: Option<String>,
    pub placement: CellPlacement,
    pub claimed_above_ceiling: Option<AboveMemoryCeiling>,
    pub granted_at_unix_ms: u64,
    pub stated_admission: Option<&'a crate::resource_profiles::StatedBatchAdmission>,
}

impl<H> EntryDropGuard<'_, H> {
    pub async fn finish_command(
        &mut self,
        settlement: CommandSettlement<'_>,
        observation: CompletionObservation<'_>,
        left_running_attempt: impl FnOnce() -> Option<LeftRunningAttempt>,
    ) -> ExecutedRequest {
        let CommandSettlement {
            outcome,
            ended_by_runner,
            abandoned_grant,
            placement,
            claimed_above_ceiling,
            granted_at_unix_ms,
            stated_admission,
        } = settlement;
        let selected = observation.selected;
        let request = observation.request;
        let grant_without_result =
            grant_left_without_result(&outcome).then(|| GrantWithoutResult {
                executor_name: self.runtime.executor_name_for_text(&selected.executor_id),
                granted_at_unix_ms,
                connection_drops: self
                    .runtime
                    .queue
                    .with_entry(
                        &self.entry_id,
                        queue::QueueEntry::connection_drops_since_claim,
                    )
                    .flatten(),
            });
        let (left_running, pace, admission_note) = if ended_by_runner {
            (left_running_attempt(), None, None)
        } else {
            let pace = self
                .runtime
                .learn_command_completion(observation, &outcome)
                .await;
            let admission_note = match &outcome {
                CellOutcome::Completed { metadata, .. } => {
                    crate::resource_profiles::admission_feedback(
                        stated_admission,
                        request.command_class,
                        &request.resource_reservation,
                        metadata,
                        &self.runtime.executor_name_for_text(&selected.executor_id),
                        granted_at_unix_ms.saturating_sub(request.waiting_since_unix_ms),
                    )
                }
                _ => None,
            };
            self.disarm();
            (None, pace, admission_note)
        };
        ExecutedRequest {
            outcome,
            grant_without_result,
            grant_binding_retry: None,
            abandoned_grant,
            above_ceiling: claimed_above_ceiling,
            account: CellAccount {
                left_running,
                cancel_cause: None,
                placement: Some(placement),
            },
            pace,
            admission_note,
        }
    }
}
