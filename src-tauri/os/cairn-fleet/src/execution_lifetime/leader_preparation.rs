use crate::connection::link_deadline_evidence;
use crate::placement_state::{CheckDispatchDecline, CheckDispatchPhase};
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    ExecutorSubstrateEvidence, ExecutorSubstrateState, EXECUTOR_PROGRESS_FRESHNESS_MS,
};

#[derive(Clone, Copy)]
pub struct LeaderPreparation {
    pub since_unix_ms: u64,
    pub last_progress_unix_ms: u64,
}

impl<H> FleetRuntime<H> {
    pub(crate) fn request_dispatch_state(
        &self,
        identity: &RequestIdentity,
    ) -> Option<(CheckDispatchPhase, Option<String>)> {
        let queued = self.queue.with_entry_by_identity(identity, |entry| {
            (
                entry.state.clone(),
                entry.queued_at_unix_ms(),
                (entry.id.clone(), entry.declined.clone()),
                entry
                    .request
                    .owner
                    .as_ref()
                    .and_then(crate::occupancy::describe_owner),
            )
        });
        let (phase, owner) = match queued {
            Some((
                queue::EntryState::Claimed {
                    executor_id,
                    at_unix_ms,
                    generation,
                },
                _,
                _,
                owner,
            )) => (
                CheckDispatchPhase::Running {
                    executor_name: self.executor_name_for_text(&executor_id),
                    slot: self
                        .connections
                        .lock()
                        .get(&executor_id)
                        .filter(|entry| entry.generation == generation)
                        .and_then(|entry| {
                            entry
                                .snapshot
                                .executing_requests
                                .iter()
                                .find(|execution| {
                                    execution.request_id == identity.0
                                        && execution.attempt_id == identity.1
                                        && execution.adopted.is_none()
                                })
                                .map(|execution| execution.cell_id.clone())
                        }),
                    since_unix_ms: at_unix_ms,
                },
                owner,
            ),
            Some((state, since_unix_ms, (entry_id, raw_declines), owner)) => {
                let now = unix_time_ms();
                let placement =
                    self.placement_account(&entry_id, &raw_declines, state.executor_id(), now);
                let takes_room_on = self.room_taken_first_on(identity, now, || {
                    self.purposes.lock().unwrap().main_cadence_holders()
                });
                let turn = (!takes_room_on.is_empty())
                    .then(|| crate::eligibility::describe_room_taken_first(&takes_room_on));
                let mut declines: Vec<_> = raw_declines
                    .into_iter()
                    .map(|(executor_id, decline)| {
                        CheckDispatchDecline::from_entry(
                            &self.executor_name_for_text(&executor_id),
                            &decline,
                        )
                    })
                    .collect();
                declines.sort_by(|a, b| {
                    b.at_unix_ms
                        .cmp(&a.at_unix_ms)
                        .then_with(|| a.executor_name.cmp(&b.executor_name))
                });
                (
                    CheckDispatchPhase::Placing {
                        since_unix_ms,
                        declines,
                        placement,
                        turn,
                    },
                    owner,
                )
            }
            None => {
                let preparing = self
                    .preparing_leaders
                    .lock()
                    .unwrap()
                    .get(identity)
                    .copied()?;
                let since_unix_ms = preparing.since_unix_ms;
                let phase = match self.run_ahead_of(identity) {
                    Some(ahead) => CheckDispatchPhase::AwaitingWithdrawnRun {
                        since_unix_ms,
                        executor_name: self
                            .queue
                            .claimed_binding_of(&ahead)
                            .map(|(executor_id, _)| self.executor_name_for_text(&executor_id)),
                    },
                    None => CheckDispatchPhase::Preparing { since_unix_ms },
                };
                (phase, None)
            }
        };
        Some((phase, owner))
    }
}

impl<H> FleetRuntime<H> {
    pub fn leader_substrate_hold(
        &self,
        leader: &RequestIdentity,
    ) -> Option<ExecutorSubstrateEvidence> {
        let owner = self.queue.binding_of(leader);
        if let Some((executor_id, generation)) = owner {
            if let Some(hold) =
                self.request_substrate_hold(&executor_id, generation, &leader.0, &leader.1)
            {
                return Some(hold);
            }
        }
        if let Some(preparing) = self
            .preparing_leaders
            .lock()
            .unwrap()
            .get(leader)
            .copied()
            .filter(|preparing| {
                unix_time_ms().saturating_sub(preparing.last_progress_unix_ms)
                    <= EXECUTOR_PROGRESS_FRESHNESS_MS
            })
        {
            return Some(ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::DispatchPreparing,
                preparing.since_unix_ms,
                preparing.last_progress_unix_ms,
            ));
        }
        self.colocated_substrate().filter(|evidence| {
            unix_time_ms().saturating_sub(evidence.last_progress_unix_ms)
                <= EXECUTOR_PROGRESS_FRESHNESS_MS
        })
    }

    pub fn leader_deadline_evidence(
        &self,
        leader: Option<&RequestIdentity>,
    ) -> ExecutorSubstrateEvidence {
        let Some(leader) = leader else {
            let now = unix_time_ms();
            return ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::ConnectedStalled,
                now,
                now,
            );
        };
        let owner = self.queue.binding_of(leader);
        let Some((executor_id, generation)) = owner else {
            return self.colocated_substrate().map_or_else(
                || {
                    let now = unix_time_ms();
                    ExecutorSubstrateEvidence::without_queue(
                        ExecutorSubstrateState::ConnectedStalled,
                        now,
                        now,
                    )
                },
                |evidence| {
                    crate::connection::substrate_deadline_evidence(
                        unix_time_ms(),
                        evidence.last_progress_unix_ms,
                        evidence,
                    )
                },
            );
        };
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(&executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            drop(connections);
            return self.executor_deadline_evidence(&executor_id, generation);
        };
        let queued = entry
            .snapshot
            .queued_requests
            .iter()
            .find(|queued| queued.request_id == leader.0);
        let evidence = queued
            .and_then(|queued| queued.substrate_hold.clone())
            .unwrap_or_else(|| {
                let queue_position = entry
                    .snapshot
                    .queued_requests
                    .iter()
                    .position(|queued| queued.request_id == leader.0)
                    .map(|position| position + 1);
                let oldest_running_started_at_unix_ms = entry
                    .snapshot
                    .executing_requests
                    .iter()
                    .map(|request| request.started_at_unix_ms)
                    .min();
                ExecutorSubstrateEvidence {
                    state: ExecutorSubstrateState::CapacityBusy,
                    since_unix_ms: oldest_running_started_at_unix_ms
                        .or_else(|| queued.map(|queued| queued.queued_at_unix_ms))
                        .unwrap_or(entry.last_progress_unix_ms),
                    last_progress_unix_ms: entry.last_progress_unix_ms,
                    diagnostic: None,
                    queue_depth: Some(entry.snapshot.queued_requests.len()),
                    queue_position,
                    active_cell_count: Some(entry.snapshot.executing_requests.len()),
                    oldest_running_started_at_unix_ms,
                }
            });
        link_deadline_evidence(entry, unix_time_ms(), evidence)
    }
}
