use crate::connection::{executor_public_name, ExecutorConnectionState};
use crate::runtime::FleetRuntime;
use crate::RequestIdentity;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CellStanding {
    Preparing {
        on: String,
        preparation: cairn_common::executor_protocol::PreparingCellRequest,
    },
    Placed {
        on: String,
        started_at_ms: Option<u64>,
    },
    Unplaced {
        since_ms: u64,
        wait: String,
    },
}

impl<H> FleetRuntime<H> {
    pub fn claimed_executor_of(&self, request_id: &str) -> Option<String> {
        let (attempt_id, _, _) = self.queue.attempt_binding_of(request_id)?;
        self.queue
            .claimed_binding_of(&(request_id.to_string(), attempt_id))
            .map(|(executor_id, _)| executor_id)
    }
    pub fn observed_preparation(
        &self,
        request_id: &str,
    ) -> Option<(
        String,
        cairn_common::executor_protocol::PreparingCellRequest,
    )> {
        let (attempt_id, _, _) = self.queue.attempt_binding_of(request_id)?;
        let (executor_id, generation) = self
            .queue
            .claimed_binding_of(&(request_id.to_string(), attempt_id.clone()))?;
        let preparation = {
            let connections = self.connections.lock();
            let snapshot = &connections
                .get(&executor_id)
                .filter(|entry| entry.generation == generation)?
                .snapshot;
            let this_attempt = |id: &str, attempt: &str| id == request_id && attempt == attempt_id;
            if snapshot
                .executing_requests
                .iter()
                .any(|executing| this_attempt(&executing.request_id, &executing.attempt_id))
            {
                return None;
            }
            snapshot
                .preparing_requests
                .iter()
                .find(|preparing| this_attempt(&preparing.request_id, &preparing.attempt_id))?
                .clone()
        };
        Some((self.executor_name_for_text(&executor_id), preparation))
    }
    fn observed_start(&self, request_id: &str) -> Option<u64> {
        let (attempt_id, _, _) = self.queue.attempt_binding_of(request_id)?;
        let (executor_id, generation) = self
            .queue
            .claimed_binding_of(&(request_id.to_string(), attempt_id.clone()))?;
        let connections = self.connections.lock();
        connections
            .get(&executor_id)
            .filter(|entry| entry.generation == generation)?
            .snapshot
            .executing_requests
            .iter()
            .find(|executing| {
                executing.request_id == request_id && executing.attempt_id == attempt_id
            })
            .map(|executing| executing.started_at_unix_ms)
    }
    pub fn snapshot_standing(
        &self,
        executor_id: &str,
        generation: u64,
        key: &RequestIdentity,
    ) -> Option<CellStanding> {
        let found = {
            let connections = self.connections.lock();
            let snapshot = &connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)?
                .snapshot;
            let this = |request: &str, attempt: &str| request == key.0 && attempt == key.1;
            if let Some(executing) = snapshot
                .executing_requests
                .iter()
                .find(|executing| this(&executing.request_id, &executing.attempt_id))
            {
                Ok(executing.started_at_unix_ms)
            } else {
                Err(snapshot
                    .preparing_requests
                    .iter()
                    .find(|preparing| this(&preparing.request_id, &preparing.attempt_id))?
                    .clone())
            }
        };
        let on = self.executor_name_for_text(executor_id);
        Some(match found {
            Ok(started) => CellStanding::Placed {
                on,
                started_at_ms: Some(started),
            },
            Err(preparation) => CellStanding::Preparing { on, preparation },
        })
    }
    pub fn cell_standing(
        &self,
        request_id: &str,
        unplaced_account: impl FnOnce() -> Option<(u64, String)>,
    ) -> Option<CellStanding> {
        if let Some((on, preparation)) = self.observed_preparation(request_id) {
            return Some(CellStanding::Preparing { on, preparation });
        }
        if let Some(executor_id) = self.claimed_executor_of(request_id) {
            return Some(CellStanding::Placed {
                on: self.executor_name_for_text(&executor_id),
                started_at_ms: self.observed_start(request_id),
            });
        }
        unplaced_account().map(|(since_ms, wait)| CellStanding::Unplaced { since_ms, wait })
    }
    pub fn observed_home_checkout(
        &self,
        request_id: &str,
    ) -> Option<(
        String,
        cairn_common::executor_protocol::FinishingCellRequest,
    )> {
        use cairn_common::executor_protocol::FinishingPhase;
        let observations: Vec<_> = self
            .connections
            .lock()
            .iter()
            .flat_map(|(executor_id, entry)| {
                entry
                    .snapshot
                    .finishing_requests
                    .iter()
                    .filter(|finishing| {
                        finishing.request_id == request_id
                            && finishing.phase == FinishingPhase::JobEnvironmentCheckout
                    })
                    .map(|finishing| (executor_id.clone(), finishing.clone()))
            })
            .collect();
        let (executor_id, finishing) = observations
            .into_iter()
            .find(|(_, finishing)| !self.replaced_attempt(request_id, &finishing.attempt_id))?;
        Some((self.executor_name_for_text(&executor_id), finishing))
    }
    pub fn link_generation(&self, executor_id: &str) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .map(|entry| entry.generation)
    }
    pub fn replaced_attempt(&self, request_id: &str, attempt_id: &str) -> bool {
        self.queue
            .attempt_identity_of(request_id)
            .is_some_and(|(_, current)| current != attempt_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestReport {
    Unknown { awaiting: Vec<String> },
    Held { executor_id: String },
    Completed(Box<cairn_common::executor_protocol::CellCompletion>),
    Gone { inventoried: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportedAttempt {
    pub executor_id: String,
    pub generation: u64,
    pub identity: RequestIdentity,
}

impl<H> FleetRuntime<H> {
    pub fn request_report(&self, request_id: &str, holder: Option<&str>) -> RequestReport {
        let restoring = self.link_restoration() == crate::placement::LinkRestoration::Restoring;
        let enrollment_known = self.enrolled_remotes_loaded();
        let away: Vec<(String, String)> = self
            .unattached_enrolled_remotes()
            .into_iter()
            .map(|remote| (remote.executor_id, remote.name))
            .collect();
        let holder_may_report = holder.is_some_and(|holder| {
            holder == COLOCATED_EXECUTOR_ID || !enrollment_known || self.is_enrolled_remote(holder)
        });
        let connections = self.connections.lock();
        let reported = |entry: &ExecutorConnectionState| {
            entry.snapshots_received >= 1 && !(entry.colocated && restoring)
        };
        let mut completed = None;
        for (executor_id, connection) in connections.iter().filter(|(_, entry)| reported(entry)) {
            let snapshot = &connection.snapshot;
            let held = snapshot
                .granted_attempts
                .iter()
                .any(|attempt| attempt.request_id == request_id)
                || snapshot
                    .executing_requests
                    .iter()
                    .any(|executing| executing.request_id == request_id)
                || snapshot
                    .queued_requests
                    .iter()
                    .any(|queued| queued.request_id == request_id)
                || snapshot.cells.iter().any(|cell| {
                    cell.occupancy
                        .command
                        .as_ref()
                        .is_some_and(|command| command.request_id == request_id)
                });
            if held {
                return RequestReport::Held {
                    executor_id: executor_id.clone(),
                };
            }
            if completed.is_none() {
                completed = snapshot
                    .recent_completions
                    .iter()
                    .find(|completion| completion.request_id == request_id)
                    .cloned();
            }
        }
        if let Some(completion) = completed {
            return RequestReport::Completed(Box::new(completion));
        }
        if let Some(holder) = holder {
            return match connections.get(holder) {
                Some(entry) if reported(entry) => RequestReport::Gone { inventoried: true },
                Some(entry) => RequestReport::Unknown {
                    awaiting: vec![executor_public_name(entry)],
                },
                None if !holder_may_report => RequestReport::Gone { inventoried: false },
                None => RequestReport::Unknown {
                    awaiting: vec![away
                        .iter()
                        .find(|(executor_id, _)| executor_id == holder)
                        .map(|(_, name)| name.clone())
                        .unwrap_or_else(|| {
                            if holder == COLOCATED_EXECUTOR_ID {
                                cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.to_string()
                            } else {
                                holder.to_string()
                            }
                        })],
                },
            };
        }
        let mut awaiting: Vec<String> = away.into_iter().map(|(_, name)| name).collect();
        if restoring && !connections.contains_key(COLOCATED_EXECUTOR_ID) {
            awaiting.push(cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.to_string());
        }
        awaiting.extend(
            connections
                .values()
                .filter(|entry| !reported(entry))
                .map(executor_public_name),
        );
        if enrollment_known && awaiting.is_empty() && !connections.is_empty() {
            RequestReport::Gone { inventoried: true }
        } else {
            RequestReport::Unknown { awaiting }
        }
    }

    pub fn cancel_reported_attempts(&self, request_id: &str) -> usize {
        let granted: Vec<ReportedAttempt> = self
            .connections
            .lock()
            .iter()
            .flat_map(|(executor_id, entry)| {
                entry
                    .snapshot
                    .granted_attempts
                    .iter()
                    .filter(|attempt| attempt.request_id == request_id)
                    .map(|attempt| ReportedAttempt {
                        executor_id: executor_id.clone(),
                        generation: entry.generation,
                        identity: (attempt.request_id.clone(), attempt.attempt_id.clone()),
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        granted
            .iter()
            .filter(|attempt| self.cancel_reported_attempt(attempt))
            .count()
    }

    pub fn cancel_reported_attempt(&self, attempt: &ReportedAttempt) -> bool {
        let (request_id, attempt_id) = attempt.identity.clone();
        self.send_to(
            &attempt.executor_id,
            attempt.generation,
            ExecutorMessage::Cancel {
                request_id,
                attempt_id,
            },
        )
        .is_ok()
    }

    // WHY: `granted_attempts` also lists an attempt whose commands have ended and whose result
    // waits for its acknowledgement, which a Cancel has nothing left to stop.
    pub fn attempts_at_work(&self) -> Vec<ReportedAttempt> {
        let connections = self.connections.lock();
        let mut attempts = Vec::new();
        for (executor_id, entry) in connections.iter() {
            let snapshot = &entry.snapshot;
            let identities: HashSet<RequestIdentity> =
                snapshot
                    .executing_requests
                    .iter()
                    .filter(|request| request.adopted.is_none())
                    .map(|request| (request.request_id.clone(), request.attempt_id.clone()))
                    .chain(
                        snapshot.preparing_requests.iter().map(|request| {
                            (request.request_id.clone(), request.attempt_id.clone())
                        }),
                    )
                    .chain(
                        snapshot.queued_requests.iter().map(|request| {
                            (request.request_id.clone(), request.attempt_id.clone())
                        }),
                    )
                    .collect();
            attempts.extend(identities.into_iter().map(|identity| ReportedAttempt {
                executor_id: executor_id.clone(),
                generation: entry.generation,
                identity,
            }));
        }
        attempts
    }

    pub fn machine_last_running(&self, leader: &RequestIdentity) -> Option<String> {
        self.connections
            .lock()
            .values()
            .find(|entry| {
                entry.snapshot.executing_requests.iter().any(|execution| {
                    execution.request_id == leader.0 && execution.attempt_id == leader.1
                })
            })
            .map(executor_public_name)
    }

    pub fn claim_binding(&self, request_id: &str, attempt_id: &str) -> Option<(String, u64)> {
        self.queue
            .claim_binding_of(&(request_id.to_string(), attempt_id.to_string()))
    }

    pub fn set_adopting(&self, request_ids: HashSet<String>) {
        *self.adopting.lock().unwrap() = request_ids;
    }
}
