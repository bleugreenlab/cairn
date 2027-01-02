use super::command_claim::CommandAttempt;
use super::{
    grant_binding_failure, withdraw_claim, CellPlacement, CommandExecutionObserver, EntryDropGuard,
    ExecutedRequest, PlacementStop,
};
use crate::connection::SelectedExecutor;
use crate::host::GrantBindingError;
use crate::placement_dispatch::{PendingSharedGrant, PlacementJoinHost};
use crate::placement_record::executor_unavailable;
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorMessage, ProcessBatch,
    RepositoryLocator, ResidencyHolder,
};
use cairn_core_base::node_scratch::plane::AcceptedScratchAccess;
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
mod tests;

// WHY: Object authority opens only after durable grant preparation, immediately before the grant is sent.
pub fn authorize_command_objects(
    object_plane: &cairn_core_base::object_plane::ObjectPlaneState,
    selected: &SelectedExecutor,
    request: &cairn_common::executor_protocol::CellRequest,
    batch: Option<&cairn_common::executor_protocol::ProcessBatch>,
) -> Option<String> {
    if matches!(request.repository, RepositoryLocator::ManagedObjects { .. }) {
        object_plane.authorize_request(request, &selected.executor_id, selected.generation);
    }
    if let Some(grant) = batch.and_then(|batch| batch.node_scratch.as_ref()) {
        object_plane.scratch.authorize(
            &selected.executor_id,
            selected.generation,
            &grant.scratch_id,
        );
    }
    match batch
        .and_then(|batch| batch.execution_residency.as_ref())
        .map(|fence| &fence.holder)
    {
        Some(ResidencyHolder::Job { job_id }) => Some(job_id.clone()),
        _ => None,
    }
}

pub(super) fn authorize_accepted_command_scratch(
    object_plane: &cairn_core_base::object_plane::ObjectPlaneState,
    selected: &SelectedExecutor,
    batch: Option<&ProcessBatch>,
    marker: Option<&GrantMarker>,
) -> Result<Option<AcceptedScratchAccess>, Box<crate::runtime::AdmissionSendError>> {
    let Some(grant) = batch.and_then(|batch| batch.node_scratch.as_ref()) else {
        return Ok(None);
    };
    let Some(selector) = &grant.accepted_snapshot else {
        return Ok(None);
    };
    let access = marker
        .filter(|marker| {
            marker.attempt_id == selector.attempt_id && marker.claim_id == selector.claim_id
        })
        .and_then(|_| {
            object_plane.scratch.authorize_accepted_snapshot(
                &selected.executor_id,
                selected.generation,
                &grant.scratch_id,
                selector,
            )
        });
    access.map(Some).ok_or_else(|| {
        let diagnostic = "the accepted scratch selector has no matching dispatch grant".to_owned();
        Box::new(crate::runtime::AdmissionSendError {
            invalid_launch: false,
            no_room: false,
            blockers: Vec::new(),
            reason: cairn_common::executor_protocol::PlacementRejectionReason::Declined {
                reason: cairn_common::executor_protocol::DeclineReason::Constraint,
                detail: Some(diagnostic.clone()),
                declined_at_unix_ms: unix_time_ms(),
            },
            diagnostic,
        })
    })
}

pub fn revoke_command_objects(
    object_plane: &cairn_core_base::object_plane::ObjectPlaneState,
    selected: &SelectedExecutor,
    key: &RequestIdentity,
    generation: u64,
) {
    object_plane.revoke_request(&key.0, &key.1, &selected.executor_id, generation);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantRecord {
    RecordBeforeSend(GrantMarker),
    AlreadyGranted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantMarker {
    pub attempt_id: String,
    pub claim_id: String,
}

pub const GRANT_MARK_BUDGET: Duration = Duration::from_secs(5);
pub const STOPPING_MARK_FENCE: Duration = Duration::from_secs(1);

impl<H> FleetRuntime<H> {
    pub async fn take_back_operator_grant<F>(
        &self,
        host: &dyn crate::host::FleetHost,
        marker: &GrantMarker,
        marked_at: i64,
        unfinished_write: Option<F>,
    ) where
        F: std::future::Future + Unpin,
    {
        if let Some(write) = unfinished_write {
            let _ = self.bounded_cleanup(write).await;
        }
        let clear =
            host.clear_unsent_operator_grant(&marker.attempt_id, &marker.claim_id, marked_at);
        let cleared = self
            .bounded_cleanup(clear)
            .await
            .unwrap_or_else(|| Err("the write did not finish within its bound".into()));
        if let Err(error) = cleared {
            log::warn!(
                "request attempt {}'s grant record could not be taken back ({error}); it reads as possibly started and will not be carried",
                marker.attempt_id
            );
        }
    }

    pub async fn bounded_cleanup<F: std::future::Future>(&self, work: F) -> Option<F::Output> {
        tokio::pin!(work);
        if self.runner_stop.at().is_none() {
            tokio::select! {
                biased;
                output = &mut work => return Some(output),
                _ = self.runner_stop.stopped() => {}
                () = tokio::time::sleep(GRANT_MARK_BUDGET) => return None,
            }
        }
        tokio::time::timeout(STOPPING_MARK_FENCE, work).await.ok()
    }
}

impl<'a, H> EntryDropGuard<'a, H> {
    // WHY: Record before sending so an unmarked durable operator attempt can be carried safely.
    pub(super) async fn record_command_grant(
        &mut self,
        orch: &dyn crate::host::FleetHost,
        attempt: &CommandAttempt<'_, impl PlacementJoinHost>,
        request: &CellRequest,
        selected: &SelectedExecutor,
        observer: &impl CommandExecutionObserver,
        shared_grant: PendingSharedGrant<'a, H>,
    ) -> Result<(PendingSharedGrant<'a, H>, Option<(GrantMarker, i64)>), Box<ExecutedRequest>> {
        let &CommandAttempt {
            key,
            stop,
            binding,
            join_host,
            ..
        } = attempt;
        let runtime = self.runtime;
        let entry_id = self.entry_id.clone();
        let mut grant_mark = None;
        let grant_record = observer.operator_grant_record(key);
        if grant_record.is_none()
            && cairn_common::requests::fenced_command_attempt(&key.0).is_some()
        {
            withdraw_claim(selected, &entry_id);
            runtime
                .queue
                .take(key, queue::TerminalState::Cancelled, unix_time_ms());
            self.disarm();
            if let Some(control) = binding.as_ref() {
                if let Err(error) = control.discard_ungranted().await {
                    return Err(Box::new(grant_binding_failure(
                        GrantBindingError::Permanent(error),
                    )));
                }
            }
            return Err(Box::new(executor_unavailable(
                "a fenced_command cell reached its grant with no grant-record policy; it was refused, not sent unrecorded".into(),
            )
            .into()));
        }
        if let Some(GrantRecord::RecordBeforeSend(marker)) = grant_record {
            let marked_at = chrono::Utc::now().timestamp_millis();
            let horizon = std::time::Duration::from_millis(
                request.wait_horizon_unix_ms.saturating_sub(unix_time_ms()),
            );
            let mut write_finished = false;
            let gate = observer.grant_mark_gate();
            let write_marker = marker.clone();
            let mut write = Box::pin(async move {
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                orch.record_operator_grant(
                    &write_marker.attempt_id,
                    &write_marker.claim_id,
                    marked_at,
                )
                .await
            });
            let marked: Result<(), ExecutedRequest> = tokio::select! {
                biased;
                stopped_at = runtime.runner_stop.stopped() => {
                    Err(runtime.stopped_outcome(stopped_at, key, None).into())
                }
                () = runtime.retired_or_stopped(key, stop) => {
                    Err(CellOutcome::Cancelled {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                    }.into())
                }
                () = tokio::time::sleep(horizon) => {
                    Err(runtime.refuse_at_horizon(
                        request, Some(&entry_id), Vec::new(), || join_host.refusal_policy(request),
                    ).into())
                }
                () = tokio::time::sleep(GRANT_MARK_BUDGET) => {
                    Err(executor_unavailable(format!(
                        "recording request attempt {}'s grant exceeded {} seconds; nothing was sent",
                        marker.attempt_id,
                        GRANT_MARK_BUDGET.as_secs(),
                    )).into())
                }
                result = &mut write => {
                    write_finished = true;
                    result.map_err(|error| executor_unavailable(format!(
                        "request attempt {}'s grant could not be recorded, so nothing was sent: {error}",
                        marker.attempt_id,
                    )).into())
                }
            };
            if let Err(executed) = marked {
                withdraw_claim(selected, &entry_id);
                runtime
                    .queue
                    .take(key, queue::TerminalState::Cancelled, unix_time_ms());
                self.disarm();
                drop(shared_grant);
                runtime
                    .take_back_operator_grant(
                        orch,
                        &marker,
                        marked_at,
                        (!write_finished).then_some(write),
                    )
                    .await;
                if let Some(control) = binding.as_ref() {
                    if let Err(error) = control.discard_ungranted().await {
                        return Err(Box::new(grant_binding_failure(
                            GrantBindingError::Permanent(error),
                        )));
                    }
                }
                return Err(Box::new(executed));
            }
            drop(write);
            grant_mark = Some((marker, marked_at));
        }
        Ok((shared_grant, grant_mark))
    }
}

pub trait CommandGrantObserver: Sync {
    fn home_granted(&self, job_id: &str, request_id: &str);
    fn grant_not_delivered(&self, key: &RequestIdentity);
    fn purpose_dispatched(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        generation: u64,
        at: u64,
    );
    fn record_output_dispatch<'a>(
        &'a self,
        db: &'a cairn_core_base::storage::LocalDb,
        request_id: &'a str,
        granted_at: i64,
    ) -> futures_util::future::BoxFuture<'a, ()>;
}

pub(super) struct CommandScratchAccess<'a, H> {
    runtime: &'a FleetRuntime<H>,
    key: RequestIdentity,
}

impl<H> Drop for CommandScratchAccess<'_, H> {
    fn drop(&mut self) {
        self.runtime
            .accepted_scratch_accesses
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}

pub struct CommandGrantDelivery<'a, 'runtime, H> {
    pub key: &'a RequestIdentity,
    pub db: &'a cairn_core_base::storage::LocalDb,
    pub object_plane: &'a Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    pub selected: &'a SelectedExecutor,
    pub admission_request: &'a cairn_common::executor_protocol::CellRequest,
    pub message: ExecutorMessage,
    pub placement: CellPlacement,
    pub granted_at_unix_ms: u64,
    pub stop: Option<&'a PlacementStop>,
    pub binding: Option<&'a dyn crate::host::GrantBinding>,
    pub grant_mark: Option<(GrantMarker, i64)>,
    pub shared_grant: PendingSharedGrant<'runtime, H>,
}

impl<'runtime, H> EntryDropGuard<'runtime, H> {
    pub(super) async fn deliver_command_grant(
        &mut self,
        orch: &dyn crate::host::FleetHost,
        observer: &dyn CommandGrantObserver,
        delivery: CommandGrantDelivery<'_, 'runtime, H>,
    ) -> Result<(CellPlacement, Option<CommandScratchAccess<'runtime, H>>), Box<ExecutedRequest>>
    {
        let CommandGrantDelivery {
            key,
            db,
            object_plane,
            selected,
            admission_request,
            message,
            placement,
            granted_at_unix_ms,
            stop,
            binding,
            grant_mark,
            mut shared_grant,
        } = delivery;
        let runtime = self.runtime;
        let entry_id = self.entry_id.clone();
        let (home_job, access) = match &message {
            ExecutorMessage::Granted { request, batch, .. } => (
                authorize_command_objects(object_plane, selected, request, batch.as_ref()),
                authorize_accepted_command_scratch(
                    object_plane,
                    selected,
                    batch.as_ref(),
                    grant_mark.as_ref().map(|(marker, _)| marker),
                ),
            ),
            _ => unreachable!("the preflighted grant is immutable"),
        };
        let (scratch_access, admission) = match access {
            Ok(access) => {
                let access = access.map(|access| {
                    runtime
                        .accepted_scratch_accesses
                        .lock()
                        .unwrap()
                        .insert(key.clone(), access);
                    CommandScratchAccess {
                        runtime,
                        key: key.clone(),
                    }
                });
                let sent = runtime
                    .send_command_grant(orch, object_plane, selected, admission_request, message)
                    .await;
                (access, sent)
            }
            Err(refusal) => (None, Err(refusal)),
        };
        let sent = admission.is_ok();
        if sent {
            if let Some(control) = binding.as_ref() {
                control.accept_grant();
            }
            if let Some(job_id) = &home_job {
                observer.home_granted(job_id, &key.0);
            }
            shared_grant.delivered();
            self.granted_to = Some(selected.executor_id.clone());
            observer.purpose_dispatched(
                key,
                &selected.executor_id,
                selected.generation,
                granted_at_unix_ms,
            );
            if binding.is_some() {
                observer
                    .record_output_dispatch(db, &key.0, granted_at_unix_ms as i64)
                    .await;
            }
        }
        let cancelled_before_correlation = runtime.cancelled_leaders.lock().unwrap().remove(key)
            || stop.is_some_and(PlacementStop::is_stopped);
        if cancelled_before_correlation && sent {
            let _ = runtime.send_to(
                &selected.executor_id,
                selected.generation,
                ExecutorMessage::Cancel {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                },
            );
        }
        if !sent {
            drop(scratch_access);
            if let Some((marker, marked_at)) = &grant_mark {
                runtime
                    .take_back_operator_grant(
                        orch,
                        marker,
                        *marked_at,
                        None::<std::future::Ready<()>>,
                    )
                    .await;
            }
            let refusal = admission.expect_err("an unsent grant has an admission error");
            observer.grant_not_delivered(key);
            withdraw_claim(selected, &entry_id);
            runtime
                .queue
                .take(key, queue::TerminalState::Cancelled, unix_time_ms());
            revoke_command_objects(object_plane, selected, key, selected.generation);
            self.disarm();
            if let Some(control) = binding.as_ref() {
                if let Err(error) = control.discard_ungranted().await {
                    return Err(Box::new(grant_binding_failure(
                        GrantBindingError::Permanent(error),
                    )));
                }
            }
            let mut executed: ExecutedRequest = unsent_grant_outcome(*refusal).into();
            executed.account.placement = Some(placement);
            return Err(Box::new(executed));
        }
        Ok((placement, scratch_access))
    }
}

pub(super) fn unsent_grant_outcome(refusal: crate::runtime::AdmissionSendError) -> CellOutcome {
    use cairn_common::executor_protocol::AdmissionRejectionReason;

    let reason = if refusal.invalid_launch {
        AdmissionRejectionReason::RequestTooLarge
    } else if refusal.no_room {
        AdmissionRejectionReason::QueueFull
    } else {
        return executor_unavailable(refusal.diagnostic);
    };
    CellOutcome::Unavailable {
        reason: CellUnavailableReason::AdmissionRejected { reason },
        diagnostic: refusal.diagnostic,
    }
}
