use super::account::account_rows;
use crate::candidate_survey::{
    absent_enrolled_inventory, known_executor_inventory, survey_candidates,
};
use crate::connection::{executor_public_name, matches_selector, ExecutorConnectionState};
use crate::dispatcher::Dispatcher;
use crate::runtime::FleetRuntime;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, EnrolledRemote, PlacementOutcome, PlacementRejection,
};
use std::collections::HashMap;

impl<H> FleetRuntime<H> {
    pub(super) async fn run_placing_deadlines(
        &self,
        clock: impl Fn() -> u64,
        tick: impl Fn(),
        refused: impl Fn(Vec<String>),
    ) {
        use std::time::Duration;
        let mut shared_history = tokio::time::interval(Duration::from_secs(5));
        shared_history.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let next = self.lock_placing().core.next_deadline();
            let deadline = async {
                match next {
                    Some(at) => {
                        tokio::time::sleep(Duration::from_millis(at.saturating_sub(clock()))).await
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = self.runner_stop.stopped() => return,
                () = self.placing_deadline.notified() => {}
                _ = shared_history.tick() => tick(),
                () = deadline => {
                    if self.test_admission_open.load(std::sync::atomic::Ordering::Relaxed) && std::mem::take(&mut self.lock_placing().panic_at_deadline) {
                        panic!("injected into the placement deadline task");
                    }
                    self.expire_placing(clock(), &refused);
                }
            }
        }
    }

    pub fn expire_placing(&self, now: u64, refused: impl FnOnce(Vec<String>)) {
        let unattached = self.unattached_enrolled_remotes();
        loop {
            // WHY: Read the queue before locking placement; retry if an entry joined in that window.
            let entry_ids = self.lock_placing().core.expiring(now);
            let inputs: HashMap<_, _> = entry_ids
                .into_iter()
                .map(|entry_id| {
                    let input = self
                        .queue
                        .with_entry(&entry_id, |entry| {
                            (
                                entry.declined.clone(),
                                entry.state.executor_id().map(str::to_string),
                            )
                        })
                        .unwrap_or_default();
                    (entry_id, input)
                })
                .collect();
            let connections = self.connections.lock();
            let mut placing = self.lock_placing();
            let expiring = placing.core.expiring(now);
            if expiring
                .iter()
                .any(|entry_id| !inputs.contains_key(entry_id))
            {
                continue;
            }
            for entry_id in expiring {
                let (declines, offered_to) = &inputs[&entry_id];
                let rejected = account_rows(
                    &connections,
                    &unattached,
                    &placing,
                    &entry_id,
                    declines,
                    offered_to.as_deref(),
                    now,
                )
                .map(|account| account.rows)
                .unwrap_or_default()
                .into_iter()
                .map(|row| row.recorded(now))
                .collect();
                placing.expiring.insert(entry_id, rejected);
            }
            refused(self.dispatch_locked_at(
                &connections,
                &mut placing,
                now,
                |core, mut admit, now| core.deadline_reached(now, &mut admit),
            ));
            placing.expiring.clear();
            return;
        }
    }
}

pub fn entry_holds(
    core: &Dispatcher,
    entry_id: &str,
) -> Vec<(
    String,
    String,
    u64,
    Vec<cairn_common::executor_protocol::RoomClosure>,
)> {
    core.holds_of(entry_id)
        .into_iter()
        .map(|(executor_id, generation, closures)| {
            (entry_id.to_string(), executor_id, generation, closures)
        })
        .collect()
}

impl<H> FleetRuntime<H> {
    pub fn wait_horizon_outcome(
        &self,
        request: &CellRequest,
        declined: &[PlacementRejection],
    ) -> CellOutcome {
        let connections = self.connections.lock().clone();
        let unattached = self.unattached_enrolled_remotes();
        let rejected = horizon_rows(&connections, &unattached, request, declined, unix_time_ms());
        horizon_outcome(&connections, &unattached, request, &rejected)
    }
}

pub fn horizon_rows(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    rows: &[PlacementRejection],
    now_unix_ms: u64,
) -> Vec<PlacementRejection> {
    let (usable, surveyed): (Vec<(String, String)>, _) =
        match survey_candidates(connections, unattached, request, now_unix_ms) {
            Ok(survey) => (
                survey
                    .usable
                    .iter()
                    .map(|entry| {
                        (
                            entry.identity.executor_id.clone(),
                            executor_public_name(entry),
                        )
                    })
                    .collect(),
                survey.rejected,
            ),
            Err(failure) => (Vec::new(), failure.rejected),
        };
    crate::placement_record::horizon_rows(surveyed, rows, usable)
}

pub fn horizon_outcome(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    rejected: &[PlacementRejection],
) -> CellOutcome {
    horizon_outcome_with_budget(connections, unattached, request, rejected, None)
}

pub(super) fn horizon_outcome_with_budget(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    rejected: &[PlacementRejection],
    wait_horizon: Option<crate::placement_record::WaitHorizon>,
) -> CellOutcome {
    crate::placement_record::horizon_outcome(
        request,
        wait_horizon,
        rejected,
        |id, selector| {
            connections
                .get(id)
                .map(|entry| matches_selector(entry, selector))
        },
        || known_executor_inventory(connections, request),
        || absent_enrolled_inventory(connections, unattached, request),
    )
}

impl<H> FleetRuntime<H> {
    pub fn refuse_at_horizon(
        &self,
        request: &CellRequest,
        entry_id: Option<&str>,
        mut rejected: Vec<PlacementRejection>,
        policy: impl FnOnce() -> cairn_common::executor_protocol::PlacementPolicyEvidence,
    ) -> CellOutcome {
        if let Some(entry_id) = entry_id {
            rejected = crate::eligibility::account_from_journal(
                rejected,
                &self.recorded_declines(entry_id),
            );
        }
        let connections = self.connections.lock().clone();
        let unattached = self.unattached_enrolled_remotes();
        let rejected = horizon_rows(
            &connections,
            &unattached,
            request,
            &rejected,
            unix_time_ms(),
        );
        let wait_horizon = entry_id
            .and_then(|id| self.queue.with_entry(id, |entry| entry.wait_horizon))
            .flatten();
        let outcome = horizon_outcome_with_budget(
            &connections,
            &unattached,
            request,
            &rejected,
            wait_horizon,
        );
        if let CellOutcome::Unavailable { diagnostic, .. } = &outcome {
            let mut decision = crate::placement_record::placement_decision(
                request,
                unix_time_ms(),
                Some(policy()),
                None,
                PlacementOutcome::Refused {
                    diagnostic: diagnostic.clone(),
                },
                rejected,
            );
            if let Some(entry_id) = entry_id {
                self.record_binding_chain(&mut decision, entry_id);
            }
            self.record_placement_decision(decision);
        }
        outcome
    }
}
