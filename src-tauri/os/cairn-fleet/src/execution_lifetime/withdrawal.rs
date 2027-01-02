use super::{describe_runner_stop, CancelCause, Preemption};
use crate::connection::SelectedExecutor;
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::ExecutorMessage;
use std::sync::Arc;
use tokio::sync::oneshot;

pub trait WithdrawalHost: Send + Sync {
    fn keeps_withdrawn_attempt(
        &self,
        identity: &RequestIdentity,
        granted_to: Option<&str>,
        claimed_by: Option<(&str, u64)>,
        stopped_at: Option<u64>,
    ) -> bool;
}
pub struct EntryDropGuard<'a, H> {
    pub runtime: &'a FleetRuntime<H>,
    pub host: &'a dyn WithdrawalHost,
    pub request_id: String,
    pub attempt_id: String,
    pub entry_id: String,
    pub granted_to: Option<String>,
    pub cause: Option<WithdrawalCause>,
    pub armed: bool,
}
pub enum WithdrawalCause {
    RunnerStopped(u64),
    ClaimedAttemptSilent(String),
}
pub fn withdraw_claim(selected: &SelectedExecutor, entry_id: &str) {
    let _ = selected.sender.send(ExecutorMessage::Lost {
        entry_id: entry_id.to_owned(),
    });
}

impl<H> EntryDropGuard<'_, H> {
    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<H> Drop for EntryDropGuard<'_, H> {
    fn drop(&mut self) {
        // WHY: a residency acquisition retries unplaced under one deterministic
        // request id, so forgetting on every drop restates every rejection on
        // every retry; the reporter prunes idle keys itself.
        if self.granted_to.is_some() {
            let request_id = &self.request_id;
            self.runtime
                .placement_rejection_log
                .lock()
                .unwrap()
                .forget(|(rejected, _)| rejected == request_id);
        }
        if !self.armed {
            return;
        }
        let identity = (self.request_id.clone(), self.attempt_id.clone());
        let claimed_by = self.runtime.queue.claimed_binding_of(&identity);
        let phase = self
            .runtime
            .withdrawal_phase(&identity, self.granted_to.as_deref());
        let stopped_at = match &self.cause {
            Some(WithdrawalCause::RunnerStopped(at)) => Some(*at),
            Some(WithdrawalCause::ClaimedAttemptSilent(_)) => None,
            None => self.runtime.runner_stop.at(),
        };
        let cause = match (&self.cause, stopped_at) {
            (Some(WithdrawalCause::ClaimedAttemptSilent(progress_gap)), _) => format!(
                "withdrawn: {progress_gap}, so the runner stopped waiting while it was {phase}"
            ),
            (_, Some(stopped_at)) => format!(
                "withdrawn: this runner began shutting down at {} while the request was {phase}",
                describe_runner_stop(stopped_at)
            ),
            (_, None) => format!(
                "withdrawn: the caller awaiting this request went away while it was {phase}"
            ),
        };
        self.runtime
            .queue
            .withdraw(&identity, cause, unix_time_ms());
        if self.host.keeps_withdrawn_attempt(
            &identity,
            self.granted_to.as_deref(),
            claimed_by
                .as_ref()
                .map(|(id, generation)| (id.as_str(), *generation)),
            stopped_at,
        ) {
            return;
        }
        if let Some((executor_id, generation)) = claimed_by {
            let message = if self.granted_to.as_deref() == Some(executor_id.as_str()) {
                ExecutorMessage::Cancel {
                    request_id: self.request_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                }
            } else {
                ExecutorMessage::Lost {
                    entry_id: self.entry_id.clone(),
                }
            };
            let _ = self.runtime.send_to(&executor_id, generation, message);
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn withdrawal_phase(&self, identity: &RequestIdentity, granted_to: Option<&str>) -> String {
        let state = self
            .queue
            .with_entry_by_identity(identity, |entry| entry.state.clone());
        match state {
            None => "not held in the queue".to_string(),
            Some(queue::EntryState::Queued) => "waiting to be placed".to_string(),
            Some(queue::EntryState::Offered { executor_id, .. }) => {
                format!("offered to {}", self.executor_name_for_text(&executor_id))
            }
            Some(queue::EntryState::Claimed { executor_id, .. }) => {
                let name = self.executor_name_for_text(&executor_id);
                if granted_to == Some(executor_id.as_str()) {
                    format!("running on {name}")
                } else {
                    format!("claimed by {name}")
                }
            }
        }
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn preempt_execution(
        self: &Arc<Self>,
        request: RequestIdentity,
        preemption: Preemption,
    ) -> bool {
        if self.queue.binding_of(&request).is_none() {
            return false;
        }
        log::info!(
            "inference: preempting request {} attempt {}: {}",
            request.0,
            request.1,
            preemption.sentence()
        );
        self.retire_item(&request, CancelCause::Preempted(Arc::new(preemption)));
        true
    }
}

struct QueuedCheckWithdrawal<'a, H: Send + 'static> {
    fleet: &'a FleetRuntime<H>,
    entry_id: queue::EntryId,
}

impl<H: Send + 'static> Drop for QueuedCheckWithdrawal<'_, H> {
    fn drop(&mut self) {
        if let Some((executor, generation, verdict)) = self
            .fleet
            .queue
            .finish_queued_withdrawal(&self.entry_id, unix_time_ms())
        {
            self.fleet
                .answer_claim(&self.entry_id, &executor, generation, verdict, |machines| {
                    self.fleet.note_dispatch_room_refusals(machines)
                });
        }
    }
}

struct QueuedHoldDelivery<'a, H: Send + 'static> {
    fleet: &'a FleetRuntime<H>,
    subscriber: RequestIdentity,
    key: crate::coalescing::CoalescingKey,
    original: Option<oneshot::Sender<crate::coalescing::CoalescedDelivery<H>>>,
    deferred: Option<oneshot::Receiver<crate::coalescing::CoalescedDelivery<H>>>,
}

impl<H: Send + 'static> QueuedHoldDelivery<'_, H> {
    fn settle(mut self, line: String) {
        if let Some(original) = self.original.take() {
            let _ = original.send(Err(crate::coalescing::CoalescedWaitError::Held(line)));
        }
    }
}

impl<H: Send + 'static> Drop for QueuedHoldDelivery<'_, H> {
    fn drop(&mut self) {
        let Some(original) = self.original.take() else {
            return;
        };
        {
            let mut registry = self.fleet.in_flight.lock().unwrap();
            if registry.subscriber_keys.get(&self.subscriber) == Some(&self.key) {
                if let Some(waiter) = registry
                    .by_key
                    .get_mut(&self.key)
                    .and_then(|execution| execution.subscribers.get_mut(&self.subscriber))
                {
                    waiter.waiter = original;
                    return;
                }
            }
        }
        if let Some(deferred) = self.deferred.take() {
            self.fleet.spawn_placement_task(async move {
                if let Ok(delivery) = deferred.await {
                    let _ = original.send(delivery);
                }
            });
        }
    }
}

enum QueuedCheckWithdrawalTarget {
    Request(String, CancelCause, bool),
    Hold {
        consumer: &'static str,
        consumer_ref: String,
        check_name: String,
        line: String,
    },
    MainCadence(RequestIdentity),
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub async fn withdraw_queued_main_cadence(
        self: &Arc<Self>,
        purpose: &crate::purpose::PurposeKey,
        check_name: &str,
    ) -> Result<bool, String> {
        // WHY: The withdrawal outlives a caller that stops waiting, so it names the subscriber
        // pending now; by purpose alone, a late one would withdraw the lane's successor.
        let subscribers =
            self.check_subscribers("main_cadence", purpose.as_str(), Some(check_name));
        let pending = {
            let registry = self.in_flight.lock().unwrap();
            let mut pending = subscribers
                .into_iter()
                .filter(|subscriber| registry.subscriber_keys.contains_key(subscriber));
            match (pending.next(), pending.next()) {
                (Some(subscriber), None) => subscriber,
                _ => return Ok(false),
            }
        };
        self.settle_queued_check_withdrawal(
            QueuedCheckWithdrawalTarget::MainCadence(pending),
            std::future::ready(Ok(true)),
        )
        .await
    }

    pub async fn hold_queued_check(
        self: &Arc<Self>,
        consumer: &'static str,
        consumer_ref: &str,
        check_name: &str,
        line: String,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        self.settle_queued_check_withdrawal(
            QueuedCheckWithdrawalTarget::Hold {
                consumer,
                consumer_ref: consumer_ref.into(),
                check_name: check_name.into(),
                line,
            },
            persist,
        )
        .await
    }

    pub async fn withdraw_queued_check_request(
        self: &Arc<Self>,
        row_id: &str,
        cause: CancelCause,
        allow_unsubmitted: bool,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        self.settle_queued_check_withdrawal(
            QueuedCheckWithdrawalTarget::Request(row_id.into(), cause, allow_unsubmitted),
            persist,
        )
        .await
    }

    async fn settle_queued_check_withdrawal(
        self: &Arc<Self>,
        target: QueuedCheckWithdrawalTarget,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        let fleet = self.clone();
        let (send, receive) = oneshot::channel();
        self.spawn_placement_task(async move {
            let result = fleet.withdraw_queued_check_consumer(target, persist).await;
            let _ = send.send(result);
        });
        receive
            .await
            .map_err(|_| "fleet queued check withdrawal ended without a decision".to_string())?
    }

    async fn withdraw_queued_check_consumer(
        self: &Arc<Self>,
        target: QueuedCheckWithdrawalTarget,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send,
    ) -> Result<bool, String> {
        let gate = self.check_adoption_mutation();
        let _adoption = gate.lock().await;
        use crate::coalescing::CoalescedWaitError;
        let cadence = matches!(&target, QueuedCheckWithdrawalTarget::MainCadence(_));
        let (subscribers, outcome) = match target {
            QueuedCheckWithdrawalTarget::Request(row_id, cause, allow_unsubmitted) => {
                let subscribers = self.requested_subscribers(&row_id);
                if allow_unsubmitted && subscribers.is_empty() {
                    return persist.await;
                }
                (subscribers, CoalescedWaitError::Cancelled(cause))
            }
            QueuedCheckWithdrawalTarget::Hold {
                consumer,
                consumer_ref,
                check_name,
                line,
            } => (
                self.check_subscribers(consumer, &consumer_ref, Some(&check_name)),
                CoalescedWaitError::Held(line),
            ),
            QueuedCheckWithdrawalTarget::MainCadence(subscriber) => (
                vec![subscriber],
                CoalescedWaitError::Cancelled(CancelCause::Superseded),
            ),
        };
        let held = matches!(&outcome, CoalescedWaitError::Held(_));
        let (subscriber, leader, reservation, hold_delivery) = {
            let mut registry = self.in_flight.lock().unwrap();
            let mut candidates = subscribers.iter().filter_map(|subscriber| {
                let key = registry.subscriber_keys.get(subscriber)?;
                Some((subscriber, key))
            });
            let Some((subscriber, key)) = candidates.next() else {
                return Ok(false);
            };
            if candidates.next().is_some() {
                return Ok(false);
            }
            let key = key.clone();
            let Some(waiter) = registry
                .by_key
                .get_mut(&key)
                .and_then(|execution| execution.subscribers.get_mut(subscriber))
            else {
                return Ok(false);
            };
            let Some(entry_id) = self.queue.reserve_queued_withdrawal(&key.leader) else {
                return Ok(false);
            };
            // WHY: Physical completion can remove this execution during persistence, but only
            // the hold decision owns delivery to this subscriber until persistence settles.
            let hold_delivery = held.then(|| {
                let (send, receive) = oneshot::channel();
                let original = std::mem::replace(&mut waiter.waiter, send);
                QueuedHoldDelivery {
                    fleet: self,
                    subscriber: subscriber.clone(),
                    key: key.clone(),
                    original: Some(original),
                    deferred: Some(receive),
                }
            });
            (
                subscriber.clone(),
                key.leader.clone(),
                QueuedCheckWithdrawal {
                    fleet: self,
                    entry_id,
                },
                hold_delivery,
            )
        };
        if !persist.await? {
            return Ok(false);
        }
        let evidence = match &outcome {
            CoalescedWaitError::Held(line) => line.as_str(),
            _ => "superseded before any machine claimed it",
        };
        self.retire_queued_adoption_consumer(&subscriber, evidence);
        if cadence {
            // WHY: The successor's admission retires whatever run still holds the purpose, claimed
            // or not, so a run other consumers keep must stop holding it before the waiter wakes.
            self.settle_leader_purpose(&leader, None);
        }
        let detail = match &outcome {
            CoalescedWaitError::Held(line) => line.clone(),
            _ => "withdrawn before any machine claimed it".into(),
        };
        let remove_placement = || {
            self.queue.withdraw(&leader, detail.clone(), unix_time_ms());
            if held {
                self.withdraw_dispatcher(&reservation.entry_id, |rooms| {
                    self.note_dispatch_room_refusals(rooms)
                });
            }
        };
        let retired = match self.detach_coalesced_waiter(&subscriber, Some(outcome)) {
            crate::coalescing::Detachment::Retired { .. } => true,
            crate::coalescing::Detachment::Released { .. } => false,
            crate::coalescing::Detachment::Unknown => !self
                .in_flight
                .lock()
                .unwrap()
                .by_key
                .iter()
                .any(|(key, execution)| key.leader == leader && !execution.subscribers.is_empty()),
        };
        if retired {
            remove_placement();
        }
        drop(reservation);
        if let Some(delivery) = hold_delivery {
            delivery.settle(detail);
        }
        Ok(true)
    }
}
