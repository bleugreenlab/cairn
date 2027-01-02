use super::wording::home_shortfall;
use crate::connection::{executor_public_name, model_room_rejection, ExecutorConnectionState};
use crate::dispatcher::{Dispatcher, Effects};
use crate::eligibility::{peer_protocol_rejection, PlacementScope};
use crate::placement_state::{release_form, Delivery, Pending, PlacementState};
use crate::runtime::FleetRuntime;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{ExecutorMessage, PlacementRejectionReason};
use std::collections::HashMap;

pub(super) fn room_refusal(
    machine: &ExecutorConnectionState,
    pending: &Pending,
    executor_id: &str,
    now_unix_ms: u64,
) -> Option<PlacementRejectionReason> {
    let request = &pending.request;
    let bound_here = crate::connection::bound_to(request, executor_id);
    let demand = pending
        .resolved
        .get(executor_id)
        .map_or(&request.resource_reservation, |resolved| {
            &resolved.reservation
        });
    crate::connection::capacity_rejection(machine, demand, now_unix_ms, bound_here)
        .or_else(|| model_room_rejection(machine, Some(demand), bound_here))
}

fn admit_pair(
    (connections, groups): (
        &HashMap<String, ExecutorConnectionState>,
        &std::collections::BTreeMap<String, String>,
    ),
    pending: &HashMap<String, Pending>,
    entry_id: &str,
    executor_id: &str,
    now_unix_ms: u64,
    room_refusals: &mut Vec<String>,
    refused_on: &mut Vec<String>,
) -> bool {
    let (Some(pending), Some(machine)) = (pending.get(entry_id), connections.get(executor_id))
    else {
        return false;
    };
    let released = pending
        .warm_home
        .as_ref()
        .and_then(|_| release_form(&pending.request));
    let scope = PlacementScope::of(released.as_ref().unwrap_or(&pending.request));
    let isolation = scope
        .publication
        .filter(|custody| custody.publisher_required)
        .map(|_| {
            crate::publishers::effective_publish_isolation(
                machine,
                connections,
                groups,
                now_unix_ms,
            )
        });
    if crate::connection::candidate_rejection_with_isolation(
        machine,
        scope,
        now_unix_ms,
        isolation.as_ref(),
    )
    .is_some()
    {
        refused_on.push(executor_id.to_string());
        return false;
    }
    if peer_protocol_rejection(machine.peer_protocol, scope).is_some() {
        refused_on.push(executor_id.to_string());
        return false;
    }
    match room_refusal(machine, pending, executor_id, now_unix_ms) {
        None => true,
        Some(reason) => {
            if matches!(
                reason,
                PlacementRejectionReason::ModelResident {
                    demand_unmeasured: false,
                    ..
                }
            ) {
                room_refusals.push(executor_public_name(machine));
            }
            refused_on.push(executor_id.to_string());
            false
        }
    }
}

fn carry_out<H>(
    connections: &HashMap<String, ExecutorConnectionState>,
    placing: &mut PlacementState<H>,
    effects: Effects,
    journal: &crate::runner_events::RunnerEvents,
    now_unix_ms: u64,
) -> Vec<String> {
    let mut gone = Vec::new();
    for assignment in effects.assigned {
        let entry_id = assignment.entry_id.clone();
        let charge_id = assignment.shared_charge_id;
        if let Some(id) = charge_id {
            placing
                .core
                .shared_memory
                .bind_grant_id(id, uuid::Uuid::new_v4().to_string());
        }
        if let (Some(id), Some(pending)) = (charge_id, placing.pending.get(&entry_id)) {
            placing.core.shared_memory.bind_attempt(
                id,
                (
                    pending.request.request_id.clone(),
                    pending.request.attempt_id.clone(),
                ),
            );
        }
        let delivered = placing.pending.get(&entry_id).is_some_and(|pending| {
            pending
                .deliveries
                .send(Delivery::Assigned(assignment))
                .is_ok()
        });
        if !delivered {
            if let Some(id) = charge_id {
                abandon_shared_assignment(&mut placing.core, id);
            }
            placing.remove_pending(&entry_id);
            gone.push(entry_id);
        }
    }
    for entry_id in effects.expired {
        let rejected = placing.expiring.remove(&entry_id).unwrap_or_default();
        if let Some(pending) = placing.remove_pending(&entry_id) {
            let _ = pending.deliveries.send(Delivery::Expired(rejected));
        }
    }
    for (entry_id, executor_id, generation) in effects.released {
        placing
            .core
            .shared_memory
            .release_headroom(&entry_id, &executor_id, generation);
        release_headroom(
            connections,
            &entry_id,
            &executor_id,
            generation,
            journal,
            now_unix_ms,
        );
    }
    for release in effects.unpinned {
        let Some(pending) = placing.pending.get(&release.entry_id) else {
            gone.push(release.entry_id);
            continue;
        };
        let home = pending.warm_home.clone().unwrap_or_default();
        let shortfall = home_shortfall(
            connections,
            &placing.core,
            pending,
            &home,
            &release,
            unix_time_ms(),
        );
        let name_of = |id: &str| {
            connections
                .get(id)
                .map_or_else(|| id.to_string(), executor_public_name)
        };
        if pending
            .deliveries
            .send(Delivery::Released {
                home: name_of(&home),
                executor_name: name_of(&release.executor_id),
                executor_id: release.executor_id,
                shortfall,
            })
            .is_err()
        {
            placing.remove_pending(&release.entry_id);
            gone.push(release.entry_id);
        }
    }
    gone
}

fn decide<H>(
    connections: &HashMap<String, ExecutorConnectionState>,
    groups: &std::collections::BTreeMap<String, String>,
    placing: &mut PlacementState<H>,
    now: u64,
    room_refusals: &mut Vec<String>,
    refused_on: &mut Vec<String>,
    act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects,
) -> Effects {
    let PlacementState { core, pending, .. } = placing;
    let mut admit = |entry_id: &str, executor_id: &str| {
        admit_pair(
            (connections, groups),
            pending,
            entry_id,
            executor_id,
            now,
            room_refusals,
            refused_on,
        )
    };
    act(core, &mut admit, now)
}

pub(super) fn release_headroom(
    connections: &HashMap<String, ExecutorConnectionState>,
    entry_id: &str,
    executor_id: &str,
    generation: u64,
    journal: &crate::runner_events::RunnerEvents,
    now_unix_ms: u64,
) {
    use crate::runner_events::{RunnerEvent, RunnerEventKind};

    if connections
        .get(executor_id)
        .filter(|machine| machine.generation == generation)
        .is_some_and(|machine| {
            machine
                .sender
                .send(ExecutorMessage::ReleaseHeadroom {
                    entry_id: entry_id.to_string(),
                })
                .is_ok()
        })
    {
        journal.record(
            RunnerEvent::new(RunnerEventKind::HeadroomReleaseSent)
                .at(now_unix_ms)
                .executor(executor_id)
                .generation(generation)
                .detail(serde_json::json!({ "entryId": entry_id })),
        );
    }
}

pub type Admit<'a> = &'a mut dyn FnMut(&str, &str) -> bool;

pub fn abandon_shared_assignment(core: &mut Dispatcher, id: u64) {
    let designated = core
        .shared_memory
        .obligations()
        .find(|o| o.id == id)
        .is_some_and(|o| core.reserved_on(&o.entry_id) == Some(o.executor_id.as_str()));
    if designated {
        core.shared_memory.set_headroom(id, true);
    }
    core.shared_memory.abandon_ungranted(id);
}

impl<H> FleetRuntime<H> {
    // WHY: lock order: the caller takes the connection lock, then the placement
    // lock, and both come before `windows_publish_hosts`, taken here.
    pub fn dispatch_locked(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut PlacementState<H>,
        act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects,
    ) -> Vec<String> {
        self.dispatch_locked_at(connections, placing, unix_time_ms(), act)
    }

    pub(super) fn dispatch_locked_at(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut PlacementState<H>,
        now: u64,
        act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects,
    ) -> Vec<String> {
        self.refresh_shared_host_budgets(connections, &mut placing.core, now);
        let mut room_refusals = Vec::new();
        let mut refused_on = Vec::new();
        let groups = self.windows_publish_hosts.lock().unwrap();
        let mut effects = decide(
            connections,
            &groups,
            placing,
            now,
            &mut room_refusals,
            &mut refused_on,
            act,
        );
        loop {
            if !effects.unpinned.is_empty() {
                self.placing_deadline.notify_one();
            }
            let gone = carry_out(connections, placing, effects, &self.runner_events, now);
            if gone.is_empty() {
                break;
            }
            effects = decide(
                connections,
                &groups,
                placing,
                now,
                &mut room_refusals,
                &mut refused_on,
                |core, mut admit, now| {
                    let mut effects = Effects::default();
                    for entry_id in &gone {
                        effects.absorb(core.withdraw(entry_id, now, &mut admit));
                    }
                    effects
                },
            );
        }
        placing.admit_refused.extend(refused_on);
        let work = placing.core.take_work();
        self.counters
            .placement_work(work.passes, work.fit_evaluations);
        #[cfg(any(test, feature = "internal-api"))]
        if self
            .test_admission_open
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            let stranded = placing.core.stranded(now);
            assert!(
                stranded.is_empty(),
                "waiting entries fit an announced room they were never offered: {stranded:?}"
            );
        }
        room_refusals
    }
}
