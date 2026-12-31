use crate::{
    connection::{
        candidate_rejection, entry_process_capacity, executor_public_name, model_room_rejection,
        ExecutorConnectionState,
    },
    dispatcher::{Dispatcher, Effects, Unpinned},
    eligibility::{peer_protocol_rejection, PlacementScope},
    placement_state::{release_form, Delivery, Pending, PlacementState},
    runtime::FleetRuntime,
    unix_time_ms,
};
use cairn_common::executor_protocol::{
    AnnouncedRoom, CellRequest, CompileSlots, HostPressureCondition, Need, RepositoryLocator,
    RoomShort,
};
use cairn_common::executor_protocol::{ExecutorMessage, PlacementRejectionReason};
use std::collections::HashMap;
use std::sync::Arc;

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
    let pinned_here = pending.request.pinned_executor_id.as_deref() == Some(executor_id);
    let demand = pending
        .resolved
        .get(executor_id)
        .map_or(&pending.request.resource_reservation, |resolved| {
            &resolved.reservation
        });
    if peer_protocol_rejection(machine.peer_protocol, scope).is_some() {
        refused_on.push(executor_id.to_string());
        return false;
    }
    match crate::connection::capacity_rejection(machine, demand, now_unix_ms)
        .or_else(|| model_room_rejection(machine, Some(demand), pinned_here))
    {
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

fn release_headroom(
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

    fn dispatch_locked_at(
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

fn home_shortfall(
    connections: &HashMap<String, ExecutorConnectionState>,
    core: &Dispatcher,
    pending: &Pending,
    home: &str,
    release: &Unpinned,
    now: u64,
) -> cairn_common::executor_protocol::HomeShortfall {
    use cairn_common::executor_protocol::HomeShortfall;
    if release.home_clamped {
        if let Some(ceiling) = pending
            .resolved
            .get(home)
            .and_then(|resolved| resolved.memory_fit.ceiling())
        {
            return HomeShortfall::Ceiling(ceiling);
        }
    }
    let Some(machine) = connections.get(home) else {
        return HomeShortfall::Unavailable(format!("{home} is not connected"));
    };
    let name = executor_public_name(machine);
    if let Some(excluded) = pending
        .excluded
        .iter()
        .find(|rejection| rejection.executor_id == home)
    {
        return HomeShortfall::Unavailable(format!("{name}: {}", excluded.reason.describe()));
    }
    match candidate_rejection(machine, PlacementScope::of(&pending.request), now) {
        Some(reason) if away_for_now(&reason) => {
            return HomeShortfall::Unavailable(drain_sentence(&name, &machine.drain_blockers));
        }
        Some(reason) => {
            return HomeShortfall::Unavailable(format!("{name}: {}", reason.describe()));
        }
        None => {}
    }
    let deferred = pending
        .resolved
        .get(home)
        .filter(|_| release.home_deferred)
        .and_then(|resolved| {
            match crate::connection::process_fit(&resolved.process_evidence, machine)? {
                crate::placement_facts::ProcessFit::Deferred(misfit) => Some(misfit),
                _ => None,
            }
        });
    HomeShortfall::Unavailable(home_room_sentence(
        &name,
        release.home_need.as_ref(),
        deferred.as_ref(),
        core.room(home).map(|(_, _, left)| left),
    ))
}

fn home_room_sentence(
    name: &str,
    need: Option<&Need>,
    deferred: Option<&cairn_common::executor_protocol::ProcessMisfit>,
    left: Option<&AnnouncedRoom>,
) -> String {
    match (left, need) {
        (None, _) => format!("{name} has announced no room since it attached"),
        (Some(left), Some(need)) => match cairn_common::executor_protocol::fits(left, need) {
            Err(short) => format!(
                "no room on {name} fits it: needs {}",
                describe_room_short(&short, need, left)
            ),
            Ok(()) => match deferred {
                Some(misfit) => format!(
                    "{name} is too small for this work's class prior, so it takes the work only when no larger machine can: the work {}",
                    misfit.describe()
                ),
                None => format!("{name} turned it away on this pass"),
            },
        },
        (Some(_), None) => format!("{name} cannot take it now"),
    }
}

fn condition_words(condition: &HostPressureCondition) -> String {
    match condition {
        HostPressureCondition::MemoryAvailable { .. } => "memory available".into(),
        HostPressureCondition::DiskFree { .. } => "disk free".into(),
        HostPressureCondition::ResidentOccupancy { process_count, .. } => {
            format!("{process_count} resident process(es)")
        }
        HostPressureCondition::CpuUtilization {
            utilization,
            attribution,
            ..
        } => {
            let mut text = format!("cpu at {:.0}%", utilization * 100.0);
            if let Some(detail) = attribution
                .as_ref()
                .and_then(|value| value.describe(unix_time_ms()))
            {
                text.push_str(&format!("; {detail}"));
            }
            text
        }
        HostPressureCondition::CpuLoweredWait { wait, .. } => wait.describe(),
        HostPressureCondition::MemoryStall { .. } => "memory stall".into(),
        HostPressureCondition::DiskWriteStall { device, .. } => {
            format!("write stall on {device}")
        }
        other => format!("{other:?}"),
    }
}

pub fn describe_room_short(short: &RoomShort, need: &Need, room: &AnnouncedRoom) -> String {
    use cairn_common::executor_protocol::describe_gib;
    match short {
        RoomShort::Capacity => {
            let short = room.capacity_short(need);
            let mut parts = Vec::new();
            if short.compile_slot {
                parts.push(format!(
                    "1 compile slot, {} of {} free",
                    room.free_slots(),
                    room.slots.slots
                ));
            }
            if short.cores {
                let cores = room.cores_for(need);
                parts.push(format!(
                    "{} unit(s), {} of {} free",
                    need.cores,
                    cores.free(),
                    cores.limit
                ));
            }
            if let Some(budget) = room.memory_budget.filter(|_| short.memory_budget) {
                parts.push(format!(
                    "{} of memory budget, {} free",
                    describe_gib(need.budget_memory_bytes),
                    describe_gib(budget.free())
                ));
            }
            if let Some(budget) = room.disk_budget.filter(|_| short.disk_budget) {
                parts.push(format!(
                    "{} of disk budget, {} free",
                    describe_gib(need.disk_bytes),
                    describe_gib(budget.free())
                ));
            }
            if parts.is_empty() {
                parts.push("capacity this room now has".into());
            }
            parts.join("; ")
        }
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: Some(hold),
            ..
        }) => format!("its alone hold to clear ({})", hold.describe()),
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            available_bytes,
            floor_bytes,
            owed_bytes,
            ..
        }) => format!(
            "{} of memory, {} available less {} owed",
            describe_gib(*floor_bytes),
            describe_gib(*available_bytes),
            describe_gib(*owed_bytes)
        ),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            inodes: Some(inodes),
            ..
        }) => format!("free inodes: {}", inodes.describe()),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            free_bytes,
            floor_bytes,
            ..
        }) => format!(
            "{} of build volume above its floor, {} free, floor {}",
            describe_gib(need.disk_bytes),
            describe_gib(*free_bytes),
            describe_gib(*floor_bytes)
        ),
        RoomShort::Memory(condition) | RoomShort::Disk(condition) => condition_words(condition),
        RoomShort::Pressure(conditions) => format!(
            "its host pressure to clear ({})",
            conditions
                .iter()
                .map(condition_words)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        RoomShort::Closed(closure) => format!(
            "it to reopen: {}",
            closure
                .detail
                .clone()
                .unwrap_or_else(|| format!("{:?}", closure.reason))
        ),
        RoomShort::Provisioning(hold) => format!(
            "its provisioning of {} (request {}) to end",
            hold.project_id, hold.request_id
        ),
    }
}

pub fn drain_sentence(
    name: &str,
    blockers: &[cairn_common::executor_protocol::DrainBlocker],
) -> String {
    if blockers.is_empty() {
        return format!("{name} drained, refusing new work");
    }
    let held: Vec<String> = blockers
        .iter()
        .map(|blocker| {
            format!(
                "{} generation {}: {}{}",
                blocker.owner,
                blocker.generation,
                blocker.reason,
                blocker
                    .estimate
                    .as_ref()
                    .map(|estimate| format!("; estimate {estimate}"))
                    .unwrap_or_default()
            )
        })
        .collect();
    format!("{name} held from new admission: {}", held.join(", "))
}

pub fn away_for_now(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::Drained | PlacementRejectionReason::UpdatePending { .. }
    )
}

fn pinned_interactive_compile(
    request: &CellRequest,
    ids_named: impl FnOnce(&str) -> Vec<String>,
) -> Option<String> {
    use cairn_common::wire_vocabulary::CellPriority;
    if request.priority != CellPriority::AgentInteractive
        || !request.command_class.is_compile_class()
        || release_form(request).is_some()
    {
        return None;
    }
    request.pinned_executor_id.clone().or_else(|| {
        let name = request.executor.as_ref()?.name.as_deref()?;
        let mut ids = ids_named(name);
        (ids.len() == 1).then(|| ids.remove(0))
    })
}

pub fn needs_nesting(request: &CellRequest) -> bool {
    request
        .executor
        .as_ref()
        .is_some_and(|selector| selector.requires_macos_nested_sandbox_write)
}

impl<H> FleetRuntime<H> {
    pub fn dispatcher_declined(
        &self,
        entry_id: &str,
        executor_id: &str,
        refused: impl FnOnce(Vec<String>),
    ) {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        let seq = placing.core.room(executor_id).map_or(0, |(seq, _, _)| seq);
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.decline(entry_id, executor_id, seq, now, &mut admit)
            }),
        );
        self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
    }

    pub fn dispatcher_requeued(&self, entry_id: &str, refused: impl FnOnce(Vec<String>)) {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.requeue(entry_id, now, &mut admit)
            }),
        );
    }

    pub fn reserved_on_link(&self, executor_id: &str, generation: u64) -> Vec<String> {
        self.lock_placing()
            .core
            .reserved_on_link(executor_id, generation)
    }

    pub fn dispatcher_claimed(
        &self,
        entry_id: &str,
        executor_id: &str,
        refused: impl FnOnce(Vec<String>),
    ) {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        placing.remove_pending(entry_id);
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.claimed(entry_id, executor_id, now, &mut admit)
            }),
        );
    }

    // WHY: lock order: the caller holds the connection lock.
    pub fn post_placement_room(
        &self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: AnnouncedRoom,
        refused: impl FnOnce(Vec<String>),
    ) -> bool {
        let mut refigure = false;
        self.record_room(executor_id, generation, seq, room, |connections, room| {
            refigure =
                self.dispatcher_room(connections, executor_id, generation, (seq, room), refused);
        });
        refigure
    }

    fn dispatcher_room(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        executor_id: &str,
        generation: u64,
        announcement: (u64, AnnouncedRoom),
        refused: impl FnOnce(Vec<String>),
    ) -> bool {
        let (seq, mut room) = announcement;
        if let Some(machine) = connections.get(executor_id) {
            let reserved = machine.capacity_reservation;
            if reserved.cores > 0 {
                let effective = crate::connection::effective_concurrency_budget(machine);
                room.cores.limit = room.cores.limit.min(u64::from(effective));
                let slots = CompileSlots::net(effective, room.standing.cores);
                room.slots.slots = room.slots.slots.min(slots.slots);
                room.slots.width = room.slots.width.min(slots.width);
            }
            if reserved.memory_bytes > 0 {
                let remaining = crate::connection::capacity_memory_room(machine)
                    .map_or(0, |(_, _, _, remaining)| remaining);
                let budget =
                    room.memory_budget
                        .get_or_insert(cairn_common::executor_protocol::Allowance {
                            limit: u64::MAX,
                            committed: 0,
                        });
                budget.limit = budget.limit.min(budget.committed.saturating_add(remaining));
            }
        }
        let mut placing = self.lock_placing();
        if placing.core.generation(executor_id) != Some(generation) {
            placing
                .attached_at
                .insert(executor_id.to_string(), unix_time_ms());
        }
        if placing.core.generation(executor_id) == Some(generation)
            && placing
                .core
                .room(executor_id)
                .is_some_and(|(held_seq, _, _)| held_seq >= seq)
        {
            return false;
        }
        let slots_moved = placing
            .core
            .room(executor_id)
            .is_none_or(|(_, held, _)| held.slots != room.slots);
        // WHY: figures are priced at a slot width; never offer one from the
        // previous width while its off-lock refresh is in flight.
        let repricing: Vec<_> = if slots_moved {
            placing
                .pending
                .iter()
                .filter_map(|(id, pending)| {
                    pending.plan.as_ref()?;
                    let mut candidates = placing.core.candidates(id)?.clone();
                    candidates.get_mut(executor_id)?.away = true;
                    Some((id.clone(), candidates))
                })
                .collect()
        } else {
            Vec::new()
        };
        let needs_refigure = !repricing.is_empty()
            || (slots_moved
                && placing
                    .detached_homes
                    .values()
                    .any(|home| home == executor_id));
        let turned_away = placing.admit_refused.remove(executor_id);
        refused(
            self.dispatch_locked(connections, &mut placing, |core, mut admit, now| {
                let mut effects = core.attach_link(executor_id, generation, now, &mut admit);
                for (id, candidates) in repricing {
                    effects.absorb(core.set_candidates(&id, candidates, now, &mut admit));
                }
                let repeats = core
                    .room(executor_id)
                    .is_some_and(|(_, held, _)| *held == room);
                effects.absorb(core.set_room(executor_id, generation, seq, room, now, &mut admit));
                if turned_away && repeats {
                    effects.absorb(core.rewalk(executor_id, now, &mut admit));
                }
                effects
            }),
        );
        self.reconsider_exhausted_peers(connections, &mut placing, executor_id);
        let holds: Vec<_> = placing
            .core
            .waiting_on(executor_id)
            .into_iter()
            .map(|(id, _)| {
                let closures = placing.core.holds_on(&id, executor_id);
                (id, executor_id.to_string(), generation, closures)
            })
            .collect();
        drop(placing);
        self.queue.journal_room_closures(&holds, unix_time_ms());
        needs_refigure
    }

    fn reconsider_exhausted_peers(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut PlacementState<H>,
        changed: &str,
    ) {
        let now = unix_time_ms();
        let exhausted: Vec<_> = placing
            .detached_homes
            .iter()
            .filter_map(|(id, home)| {
                if !placing.core.is_waiting(id) || placing.core.room(home).is_none() {
                    return None;
                }
                let candidates = placing.core.candidates(id)?;
                if changed != home && changed != id && !candidates.contains_key(changed) {
                    return None;
                }
                let pending = placing.pending.get(id)?;
                let home_ready = connections
                    .get(home)
                    .is_some_and(|machine| !machine.sender.is_closed())
                    && placing
                        .return_candidates
                        .get(id)
                        .is_some_and(|(priced_at, candidate)| {
                            epoch(connections, &placing.facts, home) == Some(*priced_at)
                                && !candidate.key.deferred
                                && placing.core.can_take_room(id, home, candidate, now)
                        });
                if home_ready
                    && !candidates.iter().any(|(peer, candidate)| {
                        connections
                            .get(peer)
                            .is_some_and(|machine| !machine.sender.is_closed())
                            && placing.core.can_take_room(id, peer, candidate, now)
                    })
                {
                    return Some((id.clone(), true));
                }
                if pending.excluded.iter().any(|rejection| {
                    rejection.executor_id != *home && waits_on_machine(&rejection.reason)
                }) {
                    return None;
                }
                let has_peer = candidates.iter().any(|(peer, candidate)| {
                    connections
                        .get(peer)
                        .is_some_and(|machine| !machine.sender.is_closed())
                        && (candidate.away
                            || placing.core.room(peer).is_none_or(|(_, room, _)| {
                                standing_shortfall(candidate, &room.capacity()).is_none()
                            }))
                });
                (!has_peer).then(|| (id.clone(), false))
            })
            .collect();
        for (id, home_ready) in exhausted {
            if let Some(pending) = placing.remove_pending(&id) {
                let identity = (
                    pending.request.request_id.clone(),
                    pending.request.attempt_id.clone(),
                );
                if let Some((_, returning)) = placing.home_returns.get(&identity) {
                    returning.store(home_ready, std::sync::atomic::Ordering::Relaxed);
                }
                let _ = pending.deliveries.send(Delivery::PeersExhausted);
            }
        }
    }

    pub fn dispatcher_attached(
        &self,
        executor_id: &str,
        generation: u64,
        placement_facts: impl FnOnce(&ExecutorConnectionState) -> u64,
        refused: impl FnOnce(Vec<String>),
    ) -> bool {
        {
            let connections = self.connections.lock();
            let facts = connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)
                .map(placement_facts);
            let mut placing = self.lock_placing();
            if placing.core.generation(executor_id) != Some(generation) {
                placing
                    .attached_at
                    .insert(executor_id.to_string(), unix_time_ms());
            }
            refused(
                self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                    core.attach_link(executor_id, generation, now, &mut admit)
                }),
            );
            match facts {
                Some(facts) => placing.facts.insert(executor_id.to_string(), facts),
                None => placing.facts.remove(executor_id),
            };
            !placing.pending.is_empty()
        }
    }

    pub fn dispatcher_detached(
        &self,
        executor_id: &str,
        generation: u64,
        released_offers: &[String],
        refused: impl FnOnce(Vec<String>),
    ) -> bool {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        if placing.core.generation(executor_id) == Some(generation) {
            placing.facts.remove(executor_id);
            placing.admit_refused.remove(executor_id);
            placing.attached_at.remove(executor_id);
        }
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                let mut effects = core.detach(executor_id, generation, now, &mut admit);
                for entry_id in released_offers {
                    effects.absorb(core.requeue(entry_id, now, &mut admit));
                }
                effects
            }),
        );
        self.reconsider_exhausted_peers(&connections, &mut placing, executor_id);
        let nesting = placing
            .pending
            .values()
            .any(|pending| needs_nesting(&pending.request) || pending.restart_dependent);
        drop(placing);
        drop(connections);
        nesting
    }
}

use crate::{placement_facts::HardKeyFacts, resource_profiles};
use cairn_common::executor_protocol::{DrainBlocker, MachineModelResident};

pub type Epoch = (u64, Option<u64>, Option<CompileSlots>, u64);

pub fn epoch(
    connections: &HashMap<String, ExecutorConnectionState>,
    facts: &HashMap<String, u64>,
    executor_id: &str,
) -> Option<Epoch> {
    connections.get(executor_id).map(|machine| {
        (
            machine.generation,
            facts.get(executor_id).copied(),
            machine.room.as_ref().map(|held| held.room.slots),
            placement_facts(machine),
        )
    })
}

pub fn clears_with_time(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::ConnectionStale { .. }
            | PlacementRejectionReason::OfferUnanswered { .. }
            | PlacementRejectionReason::RunnerNotListening { .. }
            | PlacementRejectionReason::PipeDegraded { .. }
    )
}

pub fn hard_key_facts(
    machine: &ExecutorConnectionState,
    resolved: &resource_profiles::ResolvedResourceProfile,
) -> HardKeyFacts {
    HardKeyFacts {
        total_bytes: machine
            .health
            .machine
            .memory
            .value()
            .map(|memory| memory.total_bytes),
        standing_bytes: crate::connection::effective_standing_bytes(
            machine,
            crate::host_memory::elapsed_ms(),
        ),
        memory_budget_bytes: machine.advertisement.capabilities.memory_budget_bytes,
        bound_bytes: crate::connection::executor_memory_bound(machine),
        context: format!(
            "{}:{}",
            machine.identity.device_id, machine.identity.executor_id
        ),
        kernel_kills: crate::connection::kernel_kills_for_memory(
            &machine.advertisement.capabilities.os,
        ),
        cargo_jobs: resolved.reservation.cargo_worker_demand_bytes.map(|_| {
            let caps = &machine.advertisement.capabilities;
            let slot = CompileSlots::net(
                crate::connection::effective_concurrency_budget(machine),
                machine
                    .room
                    .as_ref()
                    .map_or(0, |held| held.room.standing.cores),
            );
            resolved.reservation.cargo_jobs(
                slot.width,
                caps.memory_budget_bytes,
                crate::connection::executor_memory_bound(machine),
            )
        }),
        memory_brake: Some(crate::connection::memory_brake_exists(machine)),
        memory_fit_demand_bytes: resolved.memory_fit_demand_bytes,
        memory_fit_floor_bytes: resolved.memory_fit_floor_bytes,
    }
}

pub fn preferred_here(request: &CellRequest, machine: &ExecutorConnectionState) -> bool {
    let executor_id = machine.identity.executor_id.as_str();
    let affinity_ms = request.home_affinity.as_ref().map_or(0, |affinity| {
        affinity.price_ms(executor_id, &machine.advertisement.capabilities.os)
    });
    let scratch_ms = request
        .scratch_sync
        .as_ref()
        .map_or(0, |estimate| estimate.ms_for(executor_id));
    if request.home_affinity.is_some() || request.scratch_sync.is_some() {
        return affinity_ms.saturating_add(scratch_ms) == 0;
    }
    machine
        .warm_roots
        .holds(&request.repository.identity(), &request.base_commit)
}

pub fn offered_repository(request: &CellRequest, colocated: bool) -> RepositoryLocator {
    if colocated || matches!(request.repository, RepositoryLocator::ScratchOnly { .. }) {
        return request.repository.clone();
    }
    let identity = request.repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}

pub fn placement_facts(entry: &ExecutorConnectionState) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    entry.capacity_revision.hash(&mut hasher);
    entry.work_policy_pending().hash(&mut hasher);
    entry
        .advertisement
        .capabilities_revision()
        .hash(&mut hasher);
    entry.machine_role.hash(&mut hasher);
    entry.drained.hash(&mut hasher);
    entry.drain_blockers.len().hash(&mut hasher);
    for blocker in &entry.drain_blockers {
        let DrainBlocker {
            refs,
            owner,
            reason,
            generation,
            incarnation,
            estimate,
            admission_effect,
        } = blocker;
        (refs, owner, reason, generation, incarnation, estimate).hash(&mut hasher);
        std::mem::discriminant(admission_effect).hash(&mut hasher);
    }
    entry.update_hold.hash(&mut hasher);
    entry.model_residents.len().hash(&mut hasher);
    for resident in &entry.model_residents {
        let MachineModelResident {
            model,
            deployment,
            phase,
            held_bytes,
            unified,
            pinned,
            leased,
            evictable_at_unix_ms,
            engine_names,
            live_usage,
        } = resident;
        (model, deployment, phase, held_bytes, unified).hash(&mut hasher);
        (
            pinned,
            leased,
            evictable_at_unix_ms,
            engine_names,
            live_usage,
        )
            .hash(&mut hasher);
    }
    let mut refused: Vec<&String> = entry.preparation_refusals.keys().collect();
    refused.sort();
    refused.hash(&mut hasher);
    entry
        .health
        .build_volume
        .as_ref()
        .map(|volume| volume.is_absent())
        .hash(&mut hasher);
    entry
        .health
        .machine
        .memory
        .value()
        .map(|memory| memory.total_bytes)
        .hash(&mut hasher);
    entry.health.memory_record.standing_bytes.hash(&mut hasher);
    entry.sender.is_closed().hash(&mut hasher);
    // WHY: Shared history can change fit while every raw posted fact stays equal.
    crate::connection::effective_standing_bytes(entry, crate::host_memory::elapsed_ms())
        .hash(&mut hasher);
    entry_process_capacity(entry).hash(&mut hasher);
    hasher.finish()
}

struct PlacementSnapshot {
    machines: Vec<(ExecutorConnectionState, bool, bool)>,
    seen: HashMap<String, Epoch>,
}

impl<H> FleetRuntime<H> {
    fn figure_snapshot(
        &self,
        request: &CellRequest,
        only: Option<&HashSet<String>>,
        now: u64,
    ) -> PlacementSnapshot {
        use crate::candidate_survey::nested_sandbox_preference;
        use crate::eligibility::{nested_sandbox_fit, waits_on_machine, NestedSandboxFit};
        let connections = self.connections.lock();
        let seen: HashMap<String, Epoch> = {
            let placing = self.lock_placing();
            connections
                .keys()
                .filter(|id| only.is_none_or(|only| only.contains(*id)))
                .filter_map(|id| epoch(&connections, &placing.facts, id).map(|at| (id.clone(), at)))
                .collect()
        };
        let scope = PlacementScope::of(request);
        // WHY: The credential-floor waiver applies only when no eligible Mac can nest.
        let ordered: Vec<&ExecutorConnectionState> = connections.values().collect();
        let nests_elsewhere = !nested_sandbox_preference(&ordered, scope, now).is_empty();
        let publisher_groups = scope
            .publication
            .filter(|custody| custody.publisher_required)
            .map(|_| self.windows_publish_hosts.lock().unwrap());
        let machines = connections
            .values()
            .filter(|entry| only.is_none_or(|only| only.contains(&entry.identity.executor_id)))
            .filter(|entry| {
                !nests_elsewhere
                    || scope.selector.is_none_or(|selector| {
                        nested_sandbox_fit(&entry.advertisement.capabilities, selector)
                            != NestedSandboxFit::Waivable
                    })
            })
            .filter_map(|entry| {
                let isolation = publisher_groups.as_ref().map(|groups| {
                    crate::publishers::effective_publish_isolation(entry, &connections, groups, now)
                });
                match crate::connection::candidate_rejection_with_isolation(
                    entry,
                    scope,
                    now,
                    isolation.as_ref(),
                ) {
                    None => Some((entry.clone(), false, false)),
                    Some(reason) if clears_with_time(&reason) => {
                        Some((entry.clone(), false, false))
                    }
                    Some(reason) if away_for_now(&reason) => {
                        Some((entry.clone(), true, waits_on_machine(&reason)))
                    }
                    Some(_) => None,
                }
            })
            .collect();
        PlacementSnapshot { machines, seen }
    }
}

pub struct FigureCandidate<'a> {
    pub machine: &'a ExecutorConnectionState,
    pub request: &'a CellRequest,
    pub resolved: Option<&'a resource_profiles::ResolvedResourceProfile>,
    pub evidence: Option<&'a crate::placement_record::PlacementReplayInputs>,
    pub interactive: bool,
    pub execution_residency: Option<&'a cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<&'a crate::candidate::HostedWork>,
    pub away: bool,
    pub returns: bool,
}

enum FiguredCandidate {
    Excluded(Box<cairn_common::executor_protocol::PlacementRejection>),
    Away,
    Candidate(Box<crate::dispatcher::Candidate>),
}

fn figure_candidate(input: FigureCandidate<'_>) -> FiguredCandidate {
    use crate::candidate::{assemble_candidate, CandidateInputs};
    use crate::connection::{executor_bound_rejection, hard_process_refusal, idle_fallback};
    use crate::dispatcher::HardKey;
    use crate::eligibility::pipe_floor_work;
    use crate::placement_facts::candidate_hard_key;
    use cairn_common::executor_protocol::PlacementRejection;
    let FigureCandidate {
        machine,
        request,
        resolved,
        evidence,
        interactive,
        execution_residency,
        hosted_work,
        away,
        returns,
    } = input;
    let executor_id = machine.identity.executor_id.as_str();
    let reservation = resolved.map_or(&request.resource_reservation, |resolved| {
        &resolved.reservation
    });
    if let Some(reason) = evidence
        .and_then(|input| input.hard_key.repeat_solo_oom(&input.process_evidence))
        .or_else(|| hard_process_refusal(machine, resolved))
        .or_else(|| executor_bound_rejection(machine, reservation))
        .or_else(|| {
            resource_profiles::stated_floor_rejection(
                machine.advertisement.capabilities.memory_budget_bytes,
                reservation,
            )
        })
        .or_else(|| peer_protocol_rejection(machine.peer_protocol, PlacementScope::of(request)))
    {
        return FiguredCandidate::Excluded(Box::new(PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_name: executor_public_name(machine),
            executor_id: executor_id.to_string(),
            reason,
        }));
    }
    // WHY: An update keeps a candidate in the comparison but an operator drain does not.
    if away && !returns {
        return FiguredCandidate::Away;
    }
    let resident_here = execution_residency
        .is_some_and(|fence| fence.is_active_among(&request.project_id, &machine.snapshot.cells));
    let provisions = cairn_common::executor_protocol::admission_provisions(
        &offered_repository(request, machine.colocated),
        resident_here,
    );
    let idle_fallback = idle_fallback(machine, resolved);
    let mut candidate = assemble_candidate(CandidateInputs {
        reservation,
        command_class: request.command_class,
        admission_kind: crate::eligibility::admission_kind(request),
        interactive,
        work: pipe_floor_work(request),
        needs_build_volume: cairn_common::executor_protocol::needs_build_volume(
            &offered_repository(request, machine.colocated),
        ),
        provisions: provisions.then_some(request.project_id.as_str()),
        slots: CompileSlots::net(
            crate::connection::effective_concurrency_budget(machine),
            machine
                .room
                .as_ref()
                .map_or(0, |held| held.room.standing.cores),
        ),
        warm: preferred_here(request, machine),
        key: evidence.map_or_else(HardKey::default, |input| {
            candidate_hard_key(Some(&input.process_evidence), input.hard_key.as_inputs())
        }),
        away,
        idle_fallback,
        executor_id,
        os: &machine.advertisement.capabilities.os,
        scratch_holder_executor_id: request
            .scratch_sync
            .as_ref()
            .and_then(|estimate| estimate.holder_executor_id.as_deref()),
        publication: request.publication.is_some(),
        work_class: request.placement_work_class,
        machine_role: machine.machine_role,
        hosted: hosted_work,
    });
    candidate.need.warm_repository_key =
        offered_repository(request, machine.colocated).warm_repository_key();
    FiguredCandidate::Candidate(Box::new(candidate))
}

#[derive(Default)]
pub struct Figured {
    pub memory_charges: std::collections::BTreeMap<String, u64>,
    pub restart_dependent: bool,
    pub restart: Option<crate::preference_inputs::RestartFigures>,
    pub candidates: HashMap<String, crate::dispatcher::Candidate>,
    pub return_candidate: Option<(String, Epoch, Candidate)>,
    pub resolved: HashMap<String, resource_profiles::ResolvedResourceProfile>,
    pub excluded: Vec<cairn_common::executor_protocol::PlacementRejection>,
    pub away: Vec<String>,
    pub seen: HashMap<String, Epoch>,
}

struct PlacementPricing<'a> {
    pub request: &'a CellRequest,
    pub plan: Option<&'a crate::reservation_plan::ReservationPlan>,
    pub interactive: bool,
    pub execution_residency: Option<&'a cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<&'a crate::candidate::HostedWork>,
    pub machines: Vec<(ExecutorConnectionState, bool, bool)>,
    pub seen: HashMap<String, Epoch>,
    pub lane: Option<(String, String)>,
    pub entry_id: Option<String>,
    pub bound: u64,
    pub now: u64,
}

impl<H> FleetRuntime<H> {
    async fn price_placement_snapshot(&self, input: PlacementPricing<'_>) -> Figured {
        use crate::{
            connection::candidate_warmth, placement_record::PlacementReplayInputs,
            preference_inputs,
        };
        use cairn_platform::stack::off_frame;
        let PlacementPricing {
            request,
            plan,
            interactive,
            execution_residency,
            hosted_work,
            machines,
            seen,
            lane,
            entry_id,
            bound,
            now,
        } = input;
        let mut figured = Figured {
            restart_dependent: lane.is_some(),
            seen,
            ..Figured::default()
        };
        let mut process_evidence = std::collections::BTreeMap::new();
        for (machine, away, returns) in &machines {
            let executor_id = machine.identity.executor_id.clone();
            let resolved = match plan {
                Some(plan) => {
                    let duration_context = resource_profiles::DurationContext {
                        class: request.command_class,
                        warmth: candidate_warmth(machine, request, now).for_lookup(),
                        now_unix_ms: now,
                    };
                    let pricing = crate::reservation_plan::PricingFacts::of(
                        &machine.advertisement.capabilities,
                        crate::connection::effective_concurrency_budget(machine),
                    );
                    let mut resolved = off_frame(|| {
                        plan.resolve_for(
                            request,
                            &machine.identity.device_id,
                            &executor_id,
                            pricing,
                            machine
                                .room
                                .as_ref()
                                .map_or(0, |held| held.room.standing.cores),
                            duration_context,
                        )
                    })
                    .await;
                    let mut hard_key = hard_key_facts(machine, &resolved);
                    if !plan.has_managed_cargo_width() {
                        hard_key.cargo_jobs = None;
                    }
                    process_evidence.insert(
                        executor_id.clone(),
                        PlacementReplayInputs {
                            process_evidence: resolved.process_evidence.clone(),
                            hard_key,
                        },
                    );
                    self.record_memory_lookup_failures(&mut resolved, &executor_id);
                    Some(resolved)
                }
                None => None,
            };
            let charge = resolved
                .as_ref()
                .map_or(&request.resource_reservation, |profile| {
                    &profile.reservation
                })
                .memory_charge_bytes();
            figured.memory_charges.insert(executor_id.clone(), charge);
            match figure_candidate(FigureCandidate {
                machine,
                request,
                resolved: resolved.as_ref(),
                evidence: process_evidence.get(&executor_id),
                interactive,
                execution_residency,
                hosted_work,
                away: *away,
                returns: *returns,
            }) {
                FiguredCandidate::Excluded(rejection) => {
                    figured.excluded.push(*rejection);
                    continue;
                }
                FiguredCandidate::Away => {
                    figured.away.push(executor_id);
                    continue;
                }
                FiguredCandidate::Candidate(candidate) => {
                    figured.candidates.insert(executor_id.clone(), *candidate);
                }
            }
            if let Some(resolved) = resolved {
                figured.resolved.insert(executor_id, resolved);
            }
        }
        self.queue
            .record_process_evidence(request, &process_evidence, unix_time_ms());
        if let Some(lane) = lane {
            figured.restart = preference_inputs::apply_restart_preferences(
                preference_inputs::RestartPreferenceInputs {
                    lane,
                    machines: &machines,
                    candidates: &mut figured.candidates,
                    resolved: &figured.resolved,
                    request,
                    plan,
                    entry_id: entry_id.as_deref(),
                    bound,
                    now,
                },
            )
            .await;
        }
        if let Some(plan) = plan {
            self.counters.needs_worked_out(plan.take_needs_worked_out());
        }
        figured
    }
}

impl<H> FleetRuntime<H> {
    pub fn note_dispatch_room_refusals(&self, machines: Vec<String>) {
        if !machines.is_empty() {
            self.models.note_room_refusal(machines);
        }
    }
}

pub struct HomeReturn<'a, H> {
    fleet: &'a FleetRuntime<H>,
    identity: crate::RequestIdentity,
    returning: Arc<std::sync::atomic::AtomicBool>,
}

impl<H> HomeReturn<'_, H> {
    pub fn requested(&self) -> bool {
        self.returning.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<H> Drop for HomeReturn<'_, H> {
    fn drop(&mut self) {
        self.fleet
            .lock_placing()
            .home_returns
            .remove(&self.identity);
    }
}

impl<H> FleetRuntime<H> {
    pub fn watch_home_return(&self, request: &CellRequest, home: &str) -> HomeReturn<'_, H> {
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let returning = Arc::new(std::sync::atomic::AtomicBool::new(false));
        self.lock_placing()
            .home_returns
            .insert(identity.clone(), (home.to_owned(), returning.clone()));
        HomeReturn {
            fleet: self,
            identity,
            returning,
        }
    }
}

pub struct JoinedDispatcher<'a, H> {
    fleet: &'a FleetRuntime<H>,
    pub entry_id: String,
}

impl<'a, H> JoinedDispatcher<'a, H> {
    pub fn new(fleet: &'a FleetRuntime<H>, entry_id: String) -> Self {
        Self { fleet, entry_id }
    }
}

impl<H> Drop for JoinedDispatcher<'_, H> {
    fn drop(&mut self) {
        self.fleet.leave_dispatcher(&self.entry_id, |rooms| {
            self.fleet.note_dispatch_room_refusals(rooms)
        });
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RefigureScope {
    machines: HashSet<String>,
    dependents: bool,
}

impl RefigureScope {
    pub fn machine(executor_id: &str) -> Self {
        Self::machines(HashSet::from([executor_id.to_owned()]))
    }

    pub fn machines(machines: HashSet<String>) -> Self {
        Self {
            machines,
            dependents: false,
        }
    }

    // WHY: Restart and nested-sandbox preferences compare every machine, so losing one
    // re-prices those entries everywhere and leaves the others alone.
    pub fn dependents() -> Self {
        Self {
            machines: HashSet::new(),
            dependents: true,
        }
    }

    fn merge(&mut self, other: Self) {
        self.machines.extend(other.machines);
        self.dependents |= other.dependents;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refigure {
    Learned,
    Changed(RefigureScope),
}

pub(crate) struct RefigureQueue<H> {
    running: bool,
    active: Option<(RefigureScope, SnapshotCallback<H>)>,
    wanted: Option<(RefigureScope, SnapshotCallback<H>)>,
}

impl<H> Default for RefigureQueue<H> {
    fn default() -> Self {
        Self {
            running: false,
            active: None,
            wanted: None,
        }
    }
}

impl<H> RefigureQueue<H> {
    fn want(&mut self, mut scope: RefigureScope, after_snapshot: SnapshotCallback<H>) {
        if let Some((held, _)) = self.wanted.take() {
            scope.merge(held);
        }
        self.wanted = Some((scope, after_snapshot));
    }

    fn claim(&mut self) -> bool {
        self.wanted.is_some() && !std::mem::replace(&mut self.running, true)
    }

    fn next(&mut self) -> Option<(RefigureScope, SnapshotCallback<H>)> {
        self.active = self.wanted.take();
        self.running = self.active.is_some();
        self.active.clone()
    }

    // WHY: The posted fingerprints are already stored, so an identical heartbeat asks for no
    // re-figure; work a pass did not finish must be wanted again here or it is lost.
    fn interrupted(&mut self) {
        if let Some((scope, after_snapshot)) = self.active.take() {
            self.want(scope, after_snapshot);
        }
    }
}

struct RefigureRunner<H> {
    fleet: Arc<FleetRuntime<H>>,
    finished: bool,
}

impl<H> Drop for RefigureRunner<H> {
    fn drop(&mut self) {
        if !self.finished {
            let mut queue = self.fleet.refigures();
            queue.interrupted();
            queue.running = false;
        }
    }
}

impl<H: Send + 'static> RefigureRunner<H> {
    async fn run(mut self) {
        use futures_util::FutureExt;
        loop {
            let Some((scope, after_snapshot)) = self.fleet.refigures().next() else {
                self.finished = true;
                return;
            };
            let pass = self
                .fleet
                .refigure_with_host(Refigure::Changed(scope), after_snapshot);
            if let Err(panic) = std::panic::AssertUnwindSafe(pass).catch_unwind().await {
                log::error!(
                    "a placement re-figure panicked ({}); starting it again",
                    panic_message(panic)
                );
                self.fleet.refigures().interrupted();
                tokio::select! {
                    _ = self.fleet.runner_stop.stopped() => return,
                    () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                }
            }
        }
    }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|said| (*said).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".into())
}

pub(crate) type SnapshotCallback<H> =
    fn(&Arc<FleetRuntime<H>>) -> Option<futures_util::future::BoxFuture<'static, ()>>;

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn ensure_placing_task(self: &Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        if self
            .placing_task
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.supervise("placement deadline", move |fleet| async move {
            fleet
                .run_placing_deadlines(
                    unix_time_ms,
                    || fleet.shared_memory_history_tick(after_snapshot),
                    |rooms| fleet.note_dispatch_room_refusals(rooms),
                )
                .await;
        });
        self.supervise("learned needs re-figure", move |fleet| {
            fleet.run_learned_refigures(after_snapshot)
        });
    }

    pub fn refigure_after_memory_facts(
        self: &Arc<Self>,
        executor_id: &str,
        after_snapshot: SnapshotCallback<H>,
    ) {
        let members = self
            .host_memory_history
            .lock()
            .unwrap()
            .projection(executor_id, crate::host_memory::elapsed_ms())
            .map(|p| p.member_ids)
            .unwrap_or_else(|| vec![executor_id.to_owned()]);
        if members.len() > 1 {
            self.rewalk_shared_memory_members(&members, |rooms| {
                self.note_dispatch_room_refusals(rooms)
            });
        }
        self.refigure_after_facts_of(members, after_snapshot);
    }

    pub fn placement_ingress_scope(
        self: &Arc<Self>,
        after_snapshot: SnapshotCallback<H>,
        scrub_outcome: fn(&mut CellOutcome),
        publisher_facts_posted: fn(&Arc<Self>, &str),
    ) -> PlacementIngressScope<'_, H> {
        PlacementIngressScope {
            fleet: self,
            after_snapshot,
            scrub_outcome,
            publisher_facts_posted,
        }
    }

    pub fn schedule_offer_cooldown(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        silence: OfferSilence,
        after_snapshot: SnapshotCallback<H>,
    ) {
        let fleet = self.clone();
        let executor_id = executor_id.to_owned();
        let wait =
            std::time::Duration::from_millis(silence.until_unix_ms.saturating_sub(unix_time_ms()));
        self.spawn_placement_task(async move {
            tokio::time::sleep(wait).await;
            if fleet.offer_cooldown_is_current(&executor_id, generation, silence.until_unix_ms) {
                fleet.refigure_after_facts(&executor_id, after_snapshot);
            }
        });
    }

    pub fn placement_room_posted(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: AnnouncedRoom,
        after_snapshot: SnapshotCallback<H>,
    ) {
        if self.post_placement_room(executor_id, generation, seq, room, |machines| {
            self.note_dispatch_room_refusals(machines)
        }) {
            self.spawn_refigure(RefigureScope::machine(executor_id), after_snapshot);
        }
    }

    pub fn placement_link_attached(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.observe_facts_change(crate::host::FleetFactsChange::Executor(executor_id));
        if self.dispatcher_attached(executor_id, generation, placement_facts, |rooms| {
            self.note_dispatch_room_refusals(rooms)
        }) {
            self.spawn_refigure(RefigureScope::machine(executor_id), after_snapshot);
        }
    }

    pub fn placement_link_detached(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        released_offers: &[String],
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.observe_facts_change(crate::host::FleetFactsChange::Executor(executor_id));
        let dependent =
            self.dispatcher_detached(executor_id, generation, released_offers, |rooms| {
                self.note_dispatch_room_refusals(rooms)
            });
        if dependent {
            self.spawn_refigure(RefigureScope::dependents(), after_snapshot);
        }
    }

    fn shared_memory_history_tick(self: &Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        let members: HashSet<_> = self
            .host_memory_history
            .lock()
            .unwrap()
            .projections(crate::host_memory::elapsed_ms())
            .into_iter()
            .flat_map(|projection| projection.member_ids)
            .collect();
        self.refigure_after_facts_of(members, after_snapshot);
        self.ensure_refigure_runner();
    }

    pub fn refigure_after_all_facts(self: &Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        let machines: Vec<_> = self.connections.lock().keys().cloned().collect();
        self.refigure_after_facts_of(machines, after_snapshot);
    }

    pub fn refigure_after_facts(
        self: &Arc<Self>,
        executor_id: &str,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.refigure_after_facts_of([executor_id.to_owned()], after_snapshot);
    }

    fn refigure_after_facts_of(
        self: &Arc<Self>,
        executor_ids: impl IntoIterator<Item = String>,
        after_snapshot: SnapshotCallback<H>,
    ) {
        let changed: HashSet<String> = executor_ids
            .into_iter()
            .filter(|executor_id| {
                self.machine_facts_posted(executor_id, |rooms| {
                    self.note_dispatch_room_refusals(rooms)
                })
            })
            .collect();
        if !changed.is_empty() {
            self.spawn_refigure(RefigureScope::machines(changed), after_snapshot);
        }
    }

    pub fn spawn_refigure(
        self: &Arc<Self>,
        scope: RefigureScope,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.refigures().want(scope, after_snapshot);
        self.ensure_refigure_runner();
    }

    fn ensure_refigure_runner(self: &Arc<Self>) {
        if !self.refigures().claim() {
            return;
        }
        let runner = RefigureRunner {
            fleet: self.clone(),
            finished: false,
        };
        self.spawn_placement_task(runner.run());
    }

    async fn refigure_with_host(
        self: &Arc<Self>,
        work: Refigure,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.refigure(
            &work,
            |identity| self.purposes.lock().unwrap().cadence_lane(identity),
            || after_snapshot(self),
            |rooms| self.note_dispatch_room_refusals(rooms),
        )
        .await;
    }

    fn supervise<Task, Run>(self: &Arc<Self>, name: &'static str, task: Task)
    where
        Task: Fn(Arc<Self>) -> Run + Send + 'static,
        Run: std::future::Future<Output = ()> + Send + 'static,
    {
        let fleet = self.clone();
        let supervisor = async move {
            loop {
                match cairn_common::task::spawn(task(fleet.clone())).await {
                    Ok(()) => return,
                    Err(error) if error.is_panic() => {
                        let said = panic_message(error.into_panic());
                        log::error!("the {name} task panicked ({said}); starting it again");
                    }
                    Err(_) => return,
                }
                tokio::select! {
                    _ = fleet.runner_stop.stopped() => return,
                    () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                }
            }
        };
        self.spawn_placement_task(supervisor);
    }

    pub(crate) fn spawn_placement_task(
        &self,
        work: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, work);
            }
            None => {
                cairn_common::task::spawn(work);
            }
        }
    }

    async fn run_learned_refigures(self: Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        let mut learned = crate::profile_reads::needs_moved();
        learned.borrow_and_update();
        self.refigure_with_host(Refigure::Learned, after_snapshot)
            .await;
        loop {
            tokio::select! {
                biased;
                _ = self.runner_stop.stopped() => return,
                changed = learned.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    self.refigure_with_host(Refigure::Learned, after_snapshot).await;
                }
            }
        }
    }
}

impl<H> FleetRuntime<H> {
    async fn run_placing_deadlines(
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

pub type RefigureWork = (
    String,
    Arc<CellRequest>,
    Option<Arc<crate::reservation_plan::ReservationPlan>>,
    bool,
    Option<cairn_common::executor_protocol::ResidencyFence>,
    Option<crate::candidate::HostedWork>,
    bool,
);

impl<H> FleetRuntime<H> {
    pub(crate) fn refigures(&self) -> std::sync::MutexGuard<'_, RefigureQueue<H>> {
        self.refigure_queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn snapshot_refigure_work(&self, work: &Refigure) -> Vec<RefigureWork> {
        self.lock_placing()
            .pending
            .iter()
            .filter_map(|(entry_id, pending)| {
                let nesting = needs_nesting(&pending.request);
                let every_machine = match work {
                    Refigure::Learned => {
                        let plan = pending.plan.as_ref()?;
                        if Some(plan.needs_stamp()) == pending.stamp {
                            return None;
                        }
                        true
                    }
                    Refigure::Changed(scope) => {
                        let compared = scope.dependents && (pending.restart_dependent || nesting);
                        if !compared && scope.machines.is_empty() {
                            return None;
                        }
                        // WHY: Nested sandbox eligibility on one Mac can depend on every other Mac.
                        compared || nesting
                    }
                };
                Some((entry_id, pending, every_machine))
            })
            .map(|(entry_id, pending, every_machine)| {
                (
                    entry_id.clone(),
                    pending.request.clone(),
                    pending.plan.clone(),
                    pending.interactive,
                    pending.execution_residency.clone(),
                    pending.hosted_work.clone(),
                    every_machine,
                )
            })
            .collect()
    }

    fn commit_refigured(
        &self,
        entry_id: &str,
        figured: Figured,
        learned: bool,
        stamp: Option<crate::profile_reads::NeedsStamp>,
        refused: impl FnOnce(Vec<String>),
    ) {
        let request = {
            let placing = self.lock_placing();
            placing
                .pending
                .get(entry_id)
                .map(|pending| pending.request.clone())
        };
        let Some(request) = request else {
            return;
        };
        let pin = pinned_interactive_compile(&request, |name| self.executor_ids_named(name));
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        let Some(current) = placing.core.candidates(entry_id).cloned() else {
            return;
        };
        // WHY: Each machine epoch protects its newer placement figures from an older snapshot.
        let fresh: std::collections::HashSet<&String> = figured
            .seen
            .iter()
            .filter(|(id, at)| epoch(&connections, &placing.facts, id) == Some(**at))
            .map(|(id, _)| id)
            .collect();
        if figured.restart_dependent
            && (fresh.len() != figured.seen.len() || connections.len() != figured.seen.len())
        {
            drop(placing);
            drop(connections);
            // WHY: Restart preference spans machines, so a stale epoch invalidates the whole comparison.
            return;
        }
        if placing
            .detached_homes
            .get(entry_id)
            .is_some_and(|home| fresh.contains(home))
        {
            placing.return_candidates.remove(entry_id);
            if let Some((home, priced_at, candidate)) = figured
                .return_candidate
                .filter(|(home, _, _)| fresh.contains(home))
            {
                if placing.detached_homes.get(entry_id) == Some(&home) {
                    placing
                        .return_candidates
                        .insert(entry_id.to_string(), (priced_at, candidate));
                }
            }
        }
        let Some(pending) = placing.pending.get_mut(entry_id) else {
            return;
        };
        pending.restart_dependent = figured.restart_dependent;
        pending.restart = figured.restart;
        if learned {
            pending.stamp = stamp;
        }
        pending.resolved.retain(|id, _| !fresh.contains(id));
        pending.resolved.extend(
            figured
                .resolved
                .into_iter()
                .filter(|(id, _)| fresh.contains(id)),
        );
        pending
            .excluded
            .retain(|rejection| !fresh.contains(&rejection.executor_id));
        pending.excluded.extend(
            figured
                .excluded
                .into_iter()
                .filter(|rejection| fresh.contains(&rejection.executor_id)),
        );
        let mut next = current.clone();
        next.retain(|id, _| !fresh.contains(id));
        next.extend(
            figured
                .candidates
                .into_iter()
                .filter(|(id, _)| fresh.contains(id)),
        );
        self.queue.record_memory_charges(
            entry_id,
            figured
                .memory_charges
                .into_iter()
                .filter(|(id, _)| fresh.contains(id)),
            unix_time_ms(),
        );
        let pin_changed = placing.core.update_compile_pin(entry_id, pin);
        if next == current && !pin_changed {
            self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
            return;
        }
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.set_candidates(entry_id, next, now, &mut admit)
            }),
        );
        self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
        let holds = entry_holds(&placing.core, entry_id);
        drop(placing);
        drop(connections);
        self.queue.journal_room_closures(&holds, unix_time_ms());
    }
}

struct PlacementJoin<'a> {
    pub entry_id: &'a str,
    pub request: &'a CellRequest,
    pub plan: Option<Arc<crate::reservation_plan::ReservationPlan>>,
    pub figured: Figured,
    pub refusal: Option<(
        cairn_common::executor_protocol::CellOutcome,
        Option<cairn_common::executor_protocol::PlacementDecision>,
    )>,
    pub stamp: Option<crate::profile_reads::NeedsStamp>,
    pub interactive: bool,
    pub execution_residency: Option<cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<crate::candidate::HostedWork>,
    pub queued_at: u64,
    pub sequence: u64,
    pub now: u64,
}

enum JoinedPlacement {
    Withdrawn,
    Stale,
    Refused(Box<PlacementRefusal>),
    Joined(tokio::sync::mpsc::UnboundedReceiver<Delivery>),
}

struct PlacementRefusal {
    outcome: cairn_common::executor_protocol::CellOutcome,
    decision: Option<cairn_common::executor_protocol::PlacementDecision>,
}

impl<H> FleetRuntime<H> {
    fn join_figured(
        &self,
        join: PlacementJoin<'_>,
        seat: impl FnOnce() -> crate::coalescing::SeatSnapshot,
        refused: impl FnOnce(Vec<String>),
    ) -> JoinedPlacement {
        use crate::dispatcher::Waiting;
        use tokio::sync::mpsc;
        let PlacementJoin {
            entry_id,
            request,
            plan,
            figured,
            refusal,
            stamp,
            interactive,
            execution_residency,
            hosted_work,
            queued_at,
            sequence,
            now,
        } = join;
        let horizon = request.wait_horizon_unix_ms;
        let planned_reserve_from = self
            .queue
            .headroom_plan(entry_id, now)
            .map_or(horizon, |plan| plan.reserve_from_unix_ms);
        let pinned_interactive_compile =
            pinned_interactive_compile(request, |name| self.executor_ids_named(name));
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        // WHY: Pricing awaits outside placement; withdrawal may have already released its accounting.
        if self.queue.state_of(entry_id).is_none() {
            return JoinedPlacement::Withdrawn;
        }
        let fresh = connections.len() == figured.seen.len()
            && connections
                .keys()
                .all(|id| epoch(&connections, &placing.facts, id) == figured.seen.get(id).copied());
        if !fresh {
            return JoinedPlacement::Stale;
        }
        self.queue
            .record_memory_charges(entry_id, figured.memory_charges, unix_time_ms());
        if let Some((outcome, decision)) = refusal {
            refused(self.withdraw_warm_handoff(&connections, &mut placing, &request.request_id));
            return JoinedPlacement::Refused(Box::new(PlacementRefusal { outcome, decision }));
        }
        if !PlacementScope::of(request).targeted() && !figured.candidates.is_empty() {
            let never = figured.candidates.iter().all(|(executor_id, candidate)| {
                placing.core.room(executor_id).is_some_and(|(_, room, _)| {
                    let capacity = room.capacity();
                    cairn_common::executor_protocol::fits(&capacity, &candidate.need).is_err()
                        || candidate.hosted.as_ref().is_some_and(|hosted| {
                            cairn_common::executor_protocol::fits(&capacity, hosted).is_err()
                        })
                })
            });
            if never {
                let need = figured
                    .candidates
                    .values()
                    .next()
                    .map(|candidate| {
                        format!("{:?}", candidate.hosted.as_ref().unwrap_or(&candidate.need))
                    })
                    .unwrap_or_default();
                refused(self.withdraw_warm_handoff(
                    &connections,
                    &mut placing,
                    &request.request_id,
                ));
                return JoinedPlacement::Refused(Box::new(PlacementRefusal {
                    outcome: crate::placement_record::executor_unavailable(format!(
                        "this work can never fit any announced machine while standing residents remain, even after running commands end: needs {need}"
                    )),
                    decision: None,
                }));
            }
        }
        // WHY: Reseating also takes the placement lock, so a new subscriber cannot be lost during join.
        let snapshot = seat();
        let seat = snapshot.seat;
        placing.seat_reads += 1;
        let seat_read = placing.seat_reads;
        let reserve_from = seat.reserve_from(interactive, now, planned_reserve_from);
        let unfinished = placing
            .warm_handoffs
            .get(&request.request_id)
            .filter(|previous| {
                request.pinned_executor_id.is_none()
                    && execution_residency.is_none()
                    && placing
                        .pending
                        .get(*previous)
                        .and_then(|pending| pending.warm_home.as_ref())
                        .is_some_and(|home| request.avoided_executor_ids.contains(home))
            })
            .cloned();
        let mut room_refusals = match unfinished {
            Some(_) => Vec::new(),
            None => self.withdraw_warm_handoff(&connections, &mut placing, &request.request_id),
        };
        let (deliveries, receiver) = mpsc::unbounded_channel();
        let warm_home = release_form(request).and(request.pinned_executor_id.clone());
        placing.pending.insert(
            entry_id.to_string(),
            Pending {
                restart_dependent: figured.restart_dependent,
                restart: figured.restart,
                request: Arc::new(request.clone()),
                plan,
                interactive,
                execution_residency,
                hosted_work,
                resolved: figured.resolved,
                stamp,
                excluded: figured.excluded,
                warm_home: warm_home.clone(),
                deliveries,
            },
        );
        let waiting = Waiting {
            entry_id: entry_id.to_string(),
            seat,
            priority: request.priority,
            queued_at_unix_ms: queued_at,
            sequence,
            horizon_unix_ms: horizon,
            reserve_from_unix_ms: reserve_from,
            candidates: figured.candidates,
            may_spill: request.placement_mobility.may_spill()
                && request.pinned_executor_id.is_none()
                && request
                    .executor
                    .as_ref()
                    .is_none_or(|selector| selector.name.is_none()),
            pinned_interactive_compile,
            warm_home,
        };
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        if let Some((home, _)) = placing.home_returns.get(&identity).cloned() {
            if let Some((_, priced_at, candidate)) =
                figured.return_candidate.filter(|(id, _, _)| id == &home)
            {
                placing
                    .return_candidates
                    .insert(entry_id.to_string(), (priced_at, candidate));
            }
            placing.detached_homes.insert(entry_id.to_string(), home);
        }
        if let Some(previous) = &unfinished {
            if let Some(home) = placing
                .remove_pending(previous)
                .and_then(|pending| pending.warm_home)
            {
                placing.detached_homes.insert(entry_id.to_string(), home);
            }
        }
        room_refusals.extend(self.dispatch_locked(
            &connections,
            &mut placing,
            |core, mut admit, now| {
                self.queue.set_seat(entry_id, snapshot, seat_read, now);
                if let Some(previous) = unfinished {
                    core.resume_warm_handoff(&previous, waiting, now, &mut admit)
                } else {
                    core.enqueue(waiting, now, &mut admit)
                }
            },
        ));
        refused(room_refusals);
        self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
        let holds = entry_holds(&placing.core, entry_id);
        drop(placing);
        drop(connections);
        self.queue.journal_room_closures(&holds, unix_time_ms());
        self.placing_deadline.notify_one();
        JoinedPlacement::Joined(receiver)
    }
}

use crate::placement_state::{
    CheckCandidateStatus, CheckDispatchDecline, CheckPlacementAccount, CheckPlacementCandidate,
    PinnedPlacement, SupersededDecline,
};
use crate::{candidate_survey::survey_candidates, dispatcher::Candidate, queue};
use cairn_common::executor_protocol::{EnrolledRemote, PlacementRejection};
use std::collections::HashSet;

pub struct MachineRow {
    pub executor_id: String,
    drain_blockers: Vec<cairn_common::executor_protocol::DrainBlocker>,
    room_short: Option<PlacementRejectionReason>,
    pub candidate: CheckPlacementCandidate,
}

impl MachineRow {
    pub fn recorded(&self, now: u64) -> PlacementRejection {
        self.rejection(
            self.room_short
                .clone()
                .unwrap_or_else(|| self.candidate.status.rejection_reason(now)),
        )
    }

    pub fn rejection(&self, reason: PlacementRejectionReason) -> PlacementRejection {
        PlacementRejection {
            unreadable_memory: self.candidate.unreadable_memory.clone(),
            drain_blockers: self.drain_blockers.clone(),
            prediction: None,
            executor_name: self.candidate.executor_name.clone(),
            executor_id: self.executor_id.clone(),
            reason,
        }
    }
}
fn short_of_memory(short: &RoomShort, need: &Need, room: &AnnouncedRoom) -> bool {
    match short {
        RoomShort::Capacity => room.capacity_short(need).memory_budget,
        RoomShort::Memory(_) => true,
        _ => false,
    }
}
pub fn standing_shortfall<'a>(
    candidate: &'a Candidate,
    capacity: &AnnouncedRoom,
) -> Option<(RoomShort, &'a Need)> {
    use cairn_common::executor_protocol::fits;
    candidate
        .hosted
        .as_ref()
        .and_then(|hosted| fits(capacity, hosted).err().map(|short| (short, hosted)))
        .or_else(|| {
            fits(capacity, &candidate.need)
                .err()
                .map(|short| (short, &candidate.need))
        })
}
pub fn standing_words(short: &RoomShort, need: &Need, capacity: &AnnouncedRoom) -> String {
    format!(
        "{}; this work can never fit here while standing residents remain",
        describe_room_short(short, need, capacity)
    )
}
pub fn room_short_reason(short: &RoomShort, need: &Need) -> Option<PlacementRejectionReason> {
    match short {
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            available_bytes,
            floor_bytes,
            owed_bytes,
            alone_beside: None,
            ..
        }) => Some(PlacementRejectionReason::InsufficientMemory {
            required_bytes: *floor_bytes,
            available_bytes: available_bytes.saturating_sub(*owed_bytes),
        }),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            free_bytes,
            floor_bytes,
            inodes: None,
        }) => Some(PlacementRejectionReason::InsufficientVolume {
            required_bytes: need.disk_bytes.saturating_add(*floor_bytes),
            free_bytes: *free_bytes,
        }),
        _ => None,
    }
}
fn describe_hold(hold: &cairn_common::executor_protocol::HeadroomRoomHold) -> String {
    use cairn_common::executor_protocol::describe_gib;
    format!(
        "{} unit(s), {} memory, {} disk{}",
        hold.cores,
        describe_gib(hold.memory_bytes),
        describe_gib(hold.disk_bytes),
        if hold.protected { ", protected" } else { "" }
    )
}
pub struct AccountRows {
    pub rows: Vec<MachineRow>,
    pinned_elsewhere: Vec<String>,
}
pub fn account_rows<H>(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    placing: &PlacementState<H>,
    entry_id: &str,
    declines: &HashMap<String, queue::EntryDecline>,
    offered_to: Option<&str>,
    now: u64,
) -> Option<AccountRows> {
    let pending = placing.pending.get(entry_id)?;
    let core = &placing.core;
    let candidates = core.candidates(entry_id)?;
    let scope = PlacementScope::of(&pending.request);
    let name_of = |executor_id: &str| {
        connections
            .get(executor_id)
            .map_or_else(|| executor_id.to_string(), executor_public_name)
    };
    let superseded = |executor_id: &str, name: &str, standing: bool| {
        let decline = declines.get(executor_id).filter(|_| !standing)?;
        Some(SupersededDecline {
            decline: CheckDispatchDecline::from_entry(name, decline),
            current_seq: core.room(executor_id).map(|(seq, _, _)| seq),
        })
    };
    let mut rows = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut ids: Vec<&String> = candidates.keys().collect();
    ids.sort();
    for executor_id in ids {
        seen.insert(executor_id.clone());
        let name = name_of(executor_id);
        let machine = connections
            .get(executor_id.as_str())
            .filter(|machine| core.generation(executor_id) == Some(machine.generation));
        let room = core.room(executor_id);
        let standing = core
            .declined_at(entry_id, executor_id)
            .filter(|_| core.refusal_stands(entry_id, executor_id));
        let mut drain_blockers = Vec::new();
        let mut room_short = None;
        let away = connections.get(executor_id.as_str()).and_then(|machine| {
            candidate_rejection(machine, scope, now)
                .filter(away_for_now)
                .map(|reason| (machine, reason))
        });
        let status = match (machine, away) {
            (_, Some((away, reason))) => {
                drain_blockers.clone_from(&away.drain_blockers);
                CheckCandidateStatus::Away {
                    sentence: drain_sentence(&name, &away.drain_blockers),
                    reason,
                }
            }
            (None, None) => {
                CheckCandidateStatus::NotOffered(PlacementRejectionReason::ConnectionClosed)
            }
            (Some(_), None) if offered_to == Some(executor_id.as_str()) => {
                CheckCandidateStatus::Offered
            }
            (Some(machine), None) => match candidate_rejection(machine, scope, now) {
                Some(PlacementRejectionReason::ConnectionStale { .. }) => {
                    CheckCandidateStatus::LinkStale {
                        since_unix_ms: machine.last_progress_unix_ms,
                    }
                }
                Some(reason) => CheckCandidateStatus::NotOffered(reason),
                None => match room {
                    None => CheckCandidateStatus::RoomNotAnnounced {
                        attached_at_unix_ms: placing.attached_at.get(executor_id).copied(),
                    },
                    Some((seq, announced, left)) => {
                        if let Some(declined) = standing {
                            match declines.get(executor_id.as_str()).filter(|decline| {
                                core.generation(executor_id) == Some(decline.generation)
                            }) {
                                Some(decline) => CheckCandidateStatus::Declined(
                                    CheckDispatchDecline::from_entry(&name, decline),
                                ),
                                None => {
                                    CheckCandidateStatus::OfferUndelivered { room_seq: declined }
                                }
                            }
                        } else if core.reserved_on(entry_id) == Some(executor_id.as_str()) {
                            CheckCandidateStatus::HoldingRoom {
                                room_seq: seq,
                                hold: announced
                                    .holds
                                    .iter()
                                    .find(|hold| hold.entry_id == entry_id)
                                    .map(describe_hold),
                            }
                        } else if let Some(room_seq) = core.hold_lost(entry_id, executor_id) {
                            CheckCandidateStatus::HoldLost { room_seq }
                        } else {
                            match core.shortfall(entry_id, executor_id, now) {
                                Some(Err(_))
                                    if core.kept_after_second_refusal(
                                        entry_id,
                                        executor_id,
                                        now,
                                    ) =>
                                {
                                    CheckCandidateStatus::RefusedTwice { room_seq: seq }
                                }
                                Some(Err(short)) => {
                                    let candidate = &candidates[executor_id];
                                    let need = &candidate.need;
                                    let capacity = announced.capacity();
                                    let never = standing_shortfall(candidate, &capacity);
                                    room_short = match &never {
                                        Some((_, judged)) if !std::ptr::eq(*judged, need) => None,
                                        _ => room_short_reason(&short, need),
                                    };
                                    let (needs, memory, never_fits) = match never {
                                        Some((capacity_short, judged)) => (
                                            standing_words(&capacity_short, judged, &capacity),
                                            short_of_memory(&capacity_short, judged, &capacity),
                                            true,
                                        ),
                                        None => (
                                            describe_room_short(&short, need, left),
                                            short_of_memory(&short, need, left),
                                            false,
                                        ),
                                    };
                                    let needs = match pending
                                        .resolved
                                        .get(executor_id)
                                        .filter(|_| memory)
                                    {
                                        Some(resolved) => {
                                            format!("{needs} ({})", resolved.memory_basis())
                                        }
                                        None => needs,
                                    };
                                    CheckCandidateStatus::NoRoomFits {
                                        needs,
                                        never_fits,
                                        room_seq: seq,
                                        since_unix_ms: core.room_since(executor_id).unwrap_or(0),
                                    }
                                }
                                _ => {
                                    let held_off = core.held_off_by(entry_id, executor_id, now);
                                    let demand = pending.resolved.get(executor_id).map_or(
                                        &pending.request.resource_reservation,
                                        |resolved| &resolved.reservation,
                                    );
                                    let pinned_here = pending.request.pinned_executor_id.as_deref()
                                        == Some(executor_id.as_str());
                                    match (
                                        held_off,
                                        crate::connection::capacity_rejection(machine, demand, now)
                                            .or_else(|| {
                                                model_room_rejection(
                                                    machine,
                                                    Some(demand),
                                                    pinned_here,
                                                )
                                            }),
                                    ) {
                                        (Some(better), _) => CheckCandidateStatus::WaitsFor {
                                            executor_name: name_of(better),
                                            room_seq: seq,
                                            first_room: core.first_room_wait(
                                                entry_id,
                                                executor_id,
                                                now,
                                            ),
                                        },
                                        (None, Some(reason)) => {
                                            CheckCandidateStatus::NotOffered(reason)
                                        }
                                        (None, None) => {
                                            CheckCandidateStatus::Fits { room_seq: seq }
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
            },
        };
        rows.push(MachineRow {
            executor_id: executor_id.clone(),
            drain_blockers,
            room_short,
            candidate: CheckPlacementCandidate {
                unreadable_memory: pending
                    .resolved
                    .get(executor_id)
                    .map(|resolved| resolved.rationale.unreadable_memory.clone())
                    .unwrap_or_default(),
                superseded: superseded(executor_id, &name, standing.is_some()),
                executor_name: name,
                status,
            },
        });
    }
    let surveyed = match survey_candidates(connections, unattached, &pending.request, now) {
        Ok(survey) => survey.rejected,
        Err(failure) => failure.rejected,
    };
    let mut pinned_elsewhere = Vec::new();
    for rejection in pending.excluded.iter().chain(surveyed.iter()) {
        if !seen.insert(rejection.executor_id.clone()) {
            continue;
        }
        if matches!(
            rejection.reason,
            PlacementRejectionReason::PinMismatch { .. }
        ) {
            pinned_elsewhere.push(rejection.executor_name.clone());
            continue;
        }
        let machine = connections.get(&rejection.executor_id);
        let mut drain_blockers = rejection.drain_blockers.clone();
        if drain_blockers.is_empty() {
            if let Some(machine) = machine {
                drain_blockers.clone_from(&machine.drain_blockers);
            }
        }
        let status = match &rejection.reason {
            reason @ (PlacementRejectionReason::Drained
            | PlacementRejectionReason::UpdatePending { .. }) => CheckCandidateStatus::Away {
                sentence: drain_sentence(&rejection.executor_name, &drain_blockers),
                reason: reason.clone(),
            },
            PlacementRejectionReason::ConnectionStale { silence_ms, .. } => {
                CheckCandidateStatus::LinkStale {
                    since_unix_ms: machine.map_or(now.saturating_sub(*silence_ms), |machine| {
                        machine.last_progress_unix_ms
                    }),
                }
            }
            reason => CheckCandidateStatus::NotOffered(reason.clone()),
        };
        rows.push(MachineRow {
            executor_id: rejection.executor_id.clone(),
            drain_blockers,
            room_short: None,
            candidate: CheckPlacementCandidate {
                unreadable_memory: rejection.unreadable_memory.clone(),
                superseded: superseded(&rejection.executor_id, &rejection.executor_name, false),
                executor_name: rejection.executor_name.clone(),
                status,
            },
        });
    }
    Some(AccountRows {
        rows,
        pinned_elsewhere,
    })
}

impl<H> FleetRuntime<H> {
    pub fn placement_account(
        &self,
        entry_id: &str,
        declines: &HashMap<String, queue::EntryDecline>,
        offered_to: Option<&str>,
        now_unix_ms: u64,
    ) -> Option<CheckPlacementAccount> {
        let unattached = self.unattached_enrolled_remotes();
        let (request_id, attempt_id, rows, pinned) = {
            let connections = self.connections.lock();
            let placing = self.lock_placing();
            let request = placing.pending.get(entry_id)?.request.clone();
            let account = account_rows(
                &connections,
                &unattached,
                &placing,
                entry_id,
                declines,
                offered_to,
                now_unix_ms,
            )?;
            let pinned = request.pinned_executor_id.as_deref().map(|id| {
                let executor_name = connections
                    .get(id)
                    .map(executor_public_name)
                    .or_else(|| {
                        unattached
                            .iter()
                            .find(|machine| machine.executor_id == id)
                            .map(|machine| machine.name.clone())
                    })
                    .unwrap_or_else(|| id.to_string());
                PinnedPlacement {
                    executor_name,
                    passed_over: account.pinned_elsewhere,
                    binding: cairn_common::executor_protocol::PinBasis::binding(
                        request.pin_basis.as_ref(),
                    )
                    .map(str::to_string),
                    warmth: cairn_common::executor_protocol::PinBasis::is_warmth(
                        request.pin_basis.as_ref(),
                    ),
                }
            });
            (
                request.request_id.clone(),
                request.attempt_id.clone(),
                account.rows,
                pinned,
            )
        };
        let minute = now_unix_ms - now_unix_ms % 60_000;
        let machines = rows
            .into_iter()
            .map(|mut row| {
                if let CheckCandidateStatus::Away {
                    reason: PlacementRejectionReason::UpdatePending { .. },
                    sentence,
                } = &mut row.candidate.status
                {
                    *sentence = self.update_wait_sentence(
                        &row.executor_id,
                        &row.candidate.executor_name,
                        minute,
                    );
                }
                row.candidate
            })
            .collect();
        Some(CheckPlacementAccount {
            request_id,
            attempt_id,
            machines,
            pinned,
        })
    }
    pub fn waiting_rejections(&self, entry_id: &str) -> Vec<PlacementRejection> {
        let unattached = self.unattached_enrolled_remotes();
        let (declines, offered_to) = self
            .queue
            .with_entry(entry_id, |entry| {
                (
                    entry.declined.clone(),
                    entry.state.executor_id().map(str::to_string),
                )
            })
            .unwrap_or_default();
        let now = unix_time_ms();
        let mut rejected: Vec<PlacementRejection> = {
            let connections = self.connections.lock();
            let placing = self.lock_placing();
            account_rows(
                &connections,
                &unattached,
                &placing,
                entry_id,
                &declines,
                offered_to.as_deref(),
                now,
            )
            .map(|account| account.rows)
            .unwrap_or_default()
            .into_iter()
            .map(|row| row.recorded(now))
            .collect()
        };
        self.stamp_update_bounds(&mut rejected);
        rejected
    }
}

pub struct PendingSharedGrant<'a, H> {
    runtime: &'a FleetRuntime<H>,
    charge_id: Option<u64>,
}

impl<H> FleetRuntime<H> {
    pub fn hold_shared_grant(&self, charge_id: Option<u64>) -> PendingSharedGrant<'_, H> {
        PendingSharedGrant {
            runtime: self,
            charge_id,
        }
    }
    pub fn abandon_pending_shared_grant(&self, id: u64) {
        abandon_shared_assignment(&mut self.lock_placing().core, id);
    }
}

impl<H> PendingSharedGrant<'_, H> {
    pub fn delivered(&mut self) {
        self.charge_id = None;
    }
}

impl<H> Drop for PendingSharedGrant<'_, H> {
    fn drop(&mut self) {
        if let Some(id) = self.charge_id {
            self.runtime.abandon_pending_shared_grant(id);
        }
    }
}

impl<H> FleetRuntime<H> {
    fn withdraw_warm_handoff(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut PlacementState<H>,
        request_id: &str,
    ) -> Vec<String> {
        let Some(stale) = placing.warm_handoffs.remove(request_id) else {
            return Vec::new();
        };
        placing.remove_pending(&stale);
        self.dispatch_locked(connections, placing, |core, mut admit, now| {
            core.withdraw(&stale, now, &mut admit)
        })
    }

    pub(crate) fn hold_warm_handoff(&self, request_id: &str, entry_id: &str) -> Vec<String> {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        if !placing.pending.contains_key(entry_id)
            || placing
                .warm_handoffs
                .get(request_id)
                .is_some_and(|held| held == entry_id)
        {
            return Vec::new();
        }
        let room_refusals = self.withdraw_warm_handoff(&connections, &mut placing, request_id);
        placing
            .warm_handoffs
            .insert(request_id.to_owned(), entry_id.to_owned());
        room_refusals
    }

    pub fn leave_dispatcher(&self, entry_id: &str, refused: impl FnOnce(Vec<String>)) {
        self.leave_dispatcher_with_handoff(entry_id, true, refused);
    }

    pub(crate) fn withdraw_dispatcher(&self, entry_id: &str, refused: impl FnOnce(Vec<String>)) {
        self.leave_dispatcher_with_handoff(entry_id, false, refused);
    }

    fn leave_dispatcher_with_handoff(
        &self,
        entry_id: &str,
        preserve_handoff: bool,
        refused: impl FnOnce(Vec<String>),
    ) {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        if preserve_handoff
            && placing
                .pending
                .get(entry_id)
                .and_then(|pending| placing.warm_handoffs.get(&pending.request.request_id))
                .is_some_and(|handoff| handoff == entry_id)
        {
            return;
        }
        placing.remove_pending(entry_id);
        // WHY: A claimed offer keeps its charge; the queue is read after locking placement.
        let claimed_by = match self.queue.state_of(entry_id) {
            Some(queue::EntryState::Claimed { executor_id, .. }) => Some(executor_id),
            _ => None,
        };
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                match &claimed_by {
                    Some(executor_id) => core.claimed(entry_id, executor_id, now, &mut admit),
                    None => core.withdraw(entry_id, now, &mut admit),
                }
            }),
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfferAnswer {
    Claimed,
    Requeued,
    Expired,
    Gone,
}

fn describe_bound(ms: u64) -> String {
    if ms.is_multiple_of(1_000) {
        format!("{}s", ms / 1_000)
    } else {
        format!("{ms}ms")
    }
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

    pub fn recorded_declines(&self, entry_id: &str) -> Vec<PlacementRejection> {
        let declined = self
            .queue
            .with_entry(entry_id, |entry| entry.declined.clone())
            .unwrap_or_default();
        let mut rows: Vec<PlacementRejection> = declined
            .into_iter()
            .map(|(executor_id, decline)| PlacementRejection {
                unreadable_memory: Vec::new(),
                drain_blockers: Vec::new(),
                executor_name: self
                    .executor_public_name(&executor_id)
                    .unwrap_or_else(|| executor_id.clone()),
                executor_id,
                reason: crate::eligibility::declined_rejection(&decline),
                prediction: None,
            })
            .collect();
        rows.sort_by(|a, b| a.executor_id.cmp(&b.executor_id));
        rows
    }

    pub fn take_offer_probe<F: FnOnce(&str)>(
        &self,
        executor_id: &str,
        generation: u64,
        entry_id: &str,
        pinned: bool,
        now_unix_ms: u64,
        released: F,
    ) -> Result<Option<OfferProbe<'_, H, F>>, OfferProbeBlocked> {
        if pinned {
            return Ok(None);
        }
        let mut connections = self.connections.lock();
        let Some(entry) = connections
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return Ok(None);
        };
        let Some(silence) = entry.offer_silence else {
            return Ok(None);
        };
        if silence.holds_at(now_unix_ms) {
            return Err(OfferProbeBlocked);
        }
        match &entry.offer_probe {
            Some(held) if held != entry_id => Err(OfferProbeBlocked),
            _ => {
                entry.offer_probe = Some(entry_id.to_string());
                Ok(Some(OfferProbe {
                    runtime: self,
                    executor_id: executor_id.to_owned(),
                    generation,
                    entry_id: entry_id.to_owned(),
                    released: Some(released),
                }))
            }
        }
    }

    fn release_offer_probe(&self, executor_id: &str, generation: u64, entry_id: &str) -> bool {
        self.connections
            .lock()
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
            .is_some_and(|entry| {
                if entry.offer_probe.as_deref() == Some(entry_id) {
                    entry.offer_probe = None;
                    true
                } else {
                    false
                }
            })
    }

    pub fn unanswered_offer_rejection(
        &self,
        executor_id: &str,
        entry_id: &str,
        horizon_unix_ms: u64,
    ) -> PlacementRejection {
        let offered_at = match self.queue.state_of(entry_id) {
            Some(queue::EntryState::Offered { at_unix_ms, .. }) => Some(at_unix_ms),
            _ => None,
        };
        let account = match offered_at {
            Some(at) => format!(
                "offered to this machine {}s before the wait horizon; no answer had arrived when the horizon came",
                horizon_unix_ms.saturating_sub(at) / 1_000
            ),
            None => "offered to this machine; no answer had arrived when the wait horizon came"
                .to_string(),
        };
        PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_id: executor_id.into(),
            executor_name: self
                .executor_public_name(executor_id)
                .unwrap_or_else(|| executor_id.into()),
            reason: PlacementRejectionReason::WaitingForRoom { account },
        }
    }

    pub fn offer_answers(&self, executor_id: &str, generation: u64) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.offer_answers)
    }

    pub async fn await_offer_answer(
        &self,
        entry_id: &str,
        horizon_unix_ms: u64,
        schedule_cooldown: impl FnOnce(&str, u64, OfferSilence),
        refused: impl FnOnce(Vec<String>),
    ) -> OfferAnswer {
        let Some(wake) = self.queue.wake_of(entry_id) else {
            return OfferAnswer::Gone;
        };
        loop {
            let notified = wake.notified();
            let Some((state, claim_deferred)) = self.queue.offer_wait_state(entry_id) else {
                return OfferAnswer::Gone;
            };
            if claim_deferred {
                notified.await;
                continue;
            }
            let now = unix_time_ms();
            match state {
                queue::EntryState::Claimed { .. } => return OfferAnswer::Claimed,
                queue::EntryState::Queued => return OfferAnswer::Requeued,
                queue::EntryState::Offered {
                    executor_id,
                    generation,
                    at_unix_ms,
                } => {
                    if now >= horizon_unix_ms {
                        return OfferAnswer::Expired;
                    }
                    let answer_timeout_ms = self.offer_answer_timeout_ms();
                    let unanswered_at = at_unix_ms.saturating_add(answer_timeout_ms);
                    if now >= unanswered_at {
                        // WHY: A claim racing the expiry wins; a later answer must not charge the link.
                        let answers_seen = self.offer_answers(&executor_id, generation);
                        let recorded = self.queue.expire_offer(
                            entry_id,
                            &executor_id,
                            generation,
                            at_unix_ms,
                            format!(
                                "the machine did not answer the offer within {}",
                                describe_bound(answer_timeout_ms)
                            ),
                            now,
                        );
                        if matches!(recorded, queue::DeclineRecord::Recorded { .. }) {
                            if let Some(silence) = answers_seen.and_then(|answers_seen| {
                                self.offer_went_unanswered(
                                    &executor_id,
                                    generation,
                                    answers_seen,
                                    now,
                                )
                            }) {
                                schedule_cooldown(&executor_id, generation, silence);
                            }
                            self.dispatcher_declined(entry_id, &executor_id, refused);
                            return OfferAnswer::Requeued;
                        }
                        continue;
                    }
                    let until = unanswered_at.min(horizon_unix_ms);
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(until.saturating_sub(now).max(1)),
                        notified,
                    )
                    .await;
                }
            }
        }
    }
}

use crate::connection::judge_link;
use crate::eligibility::{OfferSilence, OFFER_COOLDOWN_BASE_MS};
use crate::link_clock;
use cairn_common::executor_protocol::EXECUTOR_PROGRESS_FRESHNESS_MS;
use std::sync::atomic::{AtomicU64, Ordering};

pub const OFFER_ANSWER_TIMEOUT_MS: u64 = 10_000;
const INGEST_BACKLOG_EXCUSE_MS: u64 = 2_000;

#[derive(Debug, Default)]
pub(crate) struct OfferTimings {
    answer_timeout_ms: AtomicU64,
    cooldown_base_ms: AtomicU64,
}

fn offer_miss_is_the_peers(entry: &ExecutorConnectionState, now_unix_ms: u64) -> bool {
    let (phase, phase_age_ms) = entry
        .link_clock
        .ingest_state(link_clock::monotonic_now_ns());
    matches!(
        judge_link(entry, now_unix_ms, EXECUTOR_PROGRESS_FRESHNESS_MS),
        link_clock::LinkJudgement::Fresh
    ) && !entry.link_clock.heartbeat_pending()
        && (phase == link_clock::IngestPhase::Idle || phase_age_ms < INGEST_BACKLOG_EXCUSE_MS)
}

impl<H> FleetRuntime<H> {
    fn offer_answer_timeout_ms(&self) -> u64 {
        match self.offer_timings.answer_timeout_ms.load(Ordering::Relaxed) {
            0 => OFFER_ANSWER_TIMEOUT_MS,
            ms => ms,
        }
    }

    fn offer_cooldown_base_ms(&self) -> u64 {
        match self.offer_timings.cooldown_base_ms.load(Ordering::Relaxed) {
            0 => OFFER_COOLDOWN_BASE_MS,
            ms => ms,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn shorten_offer_timings_for_test(
        &self,
        answer: std::time::Duration,
        cooldown_base: std::time::Duration,
    ) {
        self.offer_timings
            .answer_timeout_ms
            .store(answer.as_millis() as u64, Ordering::Relaxed);
        self.offer_timings
            .cooldown_base_ms
            .store(cooldown_base.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn offer_went_unanswered(
        &self,
        executor_id: &str,
        generation: u64,
        answers_seen: u64,
        now_unix_ms: u64,
    ) -> Option<OfferSilence> {
        let answer_timeout_ms = self.offer_answer_timeout_ms();
        let base_ms = self.offer_cooldown_base_ms();
        let silence = {
            let mut connections = self.connections.lock();
            let entry = connections
                .get_mut(executor_id)
                .filter(|entry| entry.generation == generation)?;
            if entry.offer_answers != answers_seen {
                log::info!(
                    "executor_id={executor_id} generation={generation} answered an offer after the runner gave up on one; no cooldown charged"
                );
                return None;
            }
            if !offer_miss_is_the_peers(entry, now_unix_ms) {
                log::info!(
                    "executor_id={executor_id} generation={generation} left an offer unanswered while the runner's side of its link was behind; no cooldown charged"
                );
                return None;
            }
            let silence =
                OfferSilence::after(entry.offer_silence, now_unix_ms, answer_timeout_ms, base_ms);
            entry.offer_silence = Some(silence);
            silence
        };
        log::warn!(
            "executor_id={executor_id} generation={generation} {}",
            silence.rejection().describe()
        );
        Some(silence)
    }

    pub fn offer_cooldown_is_current(
        &self,
        executor_id: &str,
        generation: u64,
        until_unix_ms: u64,
    ) -> bool {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .and_then(|entry| entry.offer_silence)
            .is_some_and(|silence| silence.until_unix_ms == until_unix_ms)
    }
}

use crate::candidate_survey::{absent_enrolled_inventory, known_executor_inventory};
use crate::connection::matches_selector;
use cairn_common::executor_protocol::CellOutcome;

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

fn horizon_outcome_with_budget(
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

use crate::connection::SelectedExecutor;
use cairn_common::executor_protocol::{
    DeclineReason, HeadroomAuthorization, PlacementDecision, PlacementOutcome,
};

pub struct PlacementOffer<'a> {
    pub entry_id: &'a str,
    pub request: &'a CellRequest,
    pub selected: &'a SelectedExecutor,
    pub headroom: Option<HeadroomAuthorization>,
    pub shared_charge_id: Option<u64>,
}

enum OfferSend {
    Skipped(OfferAnswer),
    Failed,
    Sent,
}

impl<H> FleetRuntime<H> {
    fn send_placement_offer(
        &self,
        offer: PlacementOffer<'_>,
        decision: &mut PlacementDecision,
        room_refused: impl Fn(Vec<String>),
    ) -> OfferSend {
        let PlacementOffer {
            entry_id,
            request: attempt_request,
            selected,
            headroom,
            shared_charge_id,
        } = offer;
        let executor_name = self
            .executor_public_name(&selected.executor_id)
            .unwrap_or_else(|| selected.executor_id.clone());
        if !self.queue.offer_with_charge(
            entry_id,
            &selected.executor_id,
            &executor_name,
            selected.generation,
            unix_time_ms(),
            Some(attempt_request.resource_reservation.memory_charge_bytes()),
        ) {
            return if matches!(
                self.queue.state_of(entry_id),
                Some(queue::EntryState::Queued)
            ) {
                self.dispatcher_requeued(entry_id, &room_refused);
                OfferSend::Skipped(OfferAnswer::Requeued)
            } else {
                OfferSend::Skipped(OfferAnswer::Gone)
            };
        }
        let summary = self.queue.with_entry(entry_id, |entry| {
            entry.summary(
                attempt_request,
                attempt_request
                    .learned_estimate
                    .as_ref()
                    .and_then(|estimate| estimate.upper_duration_ms),
            )
        });
        let grant_id = shared_charge_id.and_then(|id| {
            self.shared_memory_grant_id(id, entry_id, &selected.executor_id, selected.generation)
        });
        let summary = summary.and_then(|mut summary| {
            if shared_charge_id.is_some() && grant_id.is_none() {
                return None;
            }
            summary.headroom = headroom;
            summary.shared_memory_grant_id = grant_id;
            Some(summary)
        });
        let reserving = summary
            .as_ref()
            .is_some_and(|summary| summary.headroom.is_some());
        let reached = summary.is_some_and(|summary| {
            match self.send_new_admission(
                selected,
                attempt_request,
                crate::admission_policy::resident_work(attempt_request, &selected.executor_id),
                ExecutorMessage::Offer {
                    entry_id: entry_id.to_owned(),
                    summary,
                },
            ) {
                Ok(()) => true,
                Err(error) => {
                    if !error.blockers.is_empty()
                        || matches!(
                            &error.reason,
                            PlacementRejectionReason::NotPublishEligible { .. }
                        )
                    {
                        decision.outcome = PlacementOutcome::Refused {
                            diagnostic: error.diagnostic,
                        };
                        decision.rejected.push(PlacementRejection {
                            unreadable_memory: Vec::new(),
                            executor_name: executor_name.clone(),
                            executor_id: selected.executor_id.clone(),
                            reason: error.reason,
                            prediction: None,
                            drain_blockers: error.blockers,
                        });
                    }
                    false
                }
            }
        });
        if reached {
            self.counters.offer(reserving);
        }
        if !reached {
            if let PlacementOutcome::Refused { diagnostic } = &decision.outcome {
                self.queue.retract_unsent_offer(
                    entry_id,
                    &selected.executor_id,
                    selected.generation,
                    diagnostic,
                    unix_time_ms(),
                );
                self.dispatcher_requeued(entry_id, &room_refused);
                return OfferSend::Failed;
            }
            let recorded = self.queue.decline(
                entry_id,
                &selected.executor_id,
                selected.generation,
                DeclineReason::Unknown,
                Some("the link closed before the offer reached the machine".into()),
                None,
                unix_time_ms(),
            );
            if matches!(recorded, queue::DeclineRecord::Recorded { .. }) {
                self.dispatcher_declined(entry_id, &selected.executor_id, &room_refused);
            }
            return OfferSend::Failed;
        }
        OfferSend::Sent
    }
}

#[derive(Debug)]
pub struct OfferProbeBlocked;

pub struct OfferProbe<'a, H, F: FnOnce(&str)> {
    runtime: &'a FleetRuntime<H>,
    executor_id: String,
    generation: u64,
    entry_id: String,
    released: Option<F>,
}

impl<H, F: FnOnce(&str)> Drop for OfferProbe<'_, H, F> {
    fn drop(&mut self) {
        if self
            .runtime
            .release_offer_probe(&self.executor_id, self.generation, &self.entry_id)
        {
            if let Some(released) = self.released.take() {
                released(&self.executor_id);
            }
        }
    }
}

pub trait PlacementOfferObserver: Sync {
    fn probe_released(&self, executor: &str);
    fn schedule_cooldown(&self, executor: &str, generation: u64, silence: OfferSilence);
    fn room_refused(&self, machines: Vec<String>);
}

pub struct PlacementIngressScope<'a, H> {
    fleet: &'a Arc<FleetRuntime<H>>,
    after_snapshot: SnapshotCallback<H>,
    scrub_outcome: fn(&mut CellOutcome),
    publisher_facts_posted: fn(&Arc<FleetRuntime<H>>, &str),
}

impl<H: Send + 'static> crate::execution_lifetime::ExecutorIngressHost
    for PlacementIngressScope<'_, H>
{
    fn scrub_outcome(&self, outcome: &mut CellOutcome) {
        (self.scrub_outcome)(outcome);
    }

    fn machine_facts_posted(&self, executor_id: &str) {
        self.fleet
            .refigure_after_facts(executor_id, self.after_snapshot);
    }

    fn publisher_facts_posted(&self, executor_id: &str) {
        (self.publisher_facts_posted)(self.fleet, executor_id);
    }

    fn memory_facts_posted(&self, executor_id: &str) {
        self.fleet
            .refigure_after_memory_facts(executor_id, self.after_snapshot);
    }

    fn placement_room_changed(&self, executor_id: &str) {
        self.fleet
            .spawn_refigure(RefigureScope::machine(executor_id), self.after_snapshot);
    }

    fn dispatch_room_refusals(&self, machines: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(machines);
    }
}

pub struct PlacementOfferScope<'a, H> {
    fleet: &'a Arc<FleetRuntime<H>>,
    after_snapshot: SnapshotCallback<H>,
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn placement_offer_scope(
        self: &Arc<Self>,
        after_snapshot: SnapshotCallback<H>,
    ) -> PlacementOfferScope<'_, H> {
        PlacementOfferScope {
            fleet: self,
            after_snapshot,
        }
    }
}

impl<H: Send + 'static> PlacementOfferObserver for PlacementOfferScope<'_, H> {
    fn probe_released(&self, executor: &str) {
        self.fleet
            .refigure_after_facts(executor, self.after_snapshot);
    }

    fn schedule_cooldown(&self, executor: &str, generation: u64, silence: OfferSilence) {
        self.fleet
            .schedule_offer_cooldown(executor, generation, silence, self.after_snapshot);
    }

    fn room_refused(&self, machines: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(machines);
    }
}

impl<H> FleetRuntime<H> {
    pub async fn offer_once(
        &self,
        offer: PlacementOffer<'_>,
        decision: &mut PlacementDecision,
        observer: &impl PlacementOfferObserver,
    ) -> OfferAnswer {
        let PlacementOffer {
            entry_id,
            request,
            selected,
            ..
        } = offer;
        let pinned = request.pinned_executor_id.as_deref() == Some(selected.executor_id.as_str());
        let _probe = match self.take_offer_probe(
            &selected.executor_id,
            selected.generation,
            entry_id,
            pinned,
            unix_time_ms(),
            |executor| observer.probe_released(executor),
        ) {
            Ok(probe) => probe,
            Err(_) => {
                self.dispatcher_requeued(entry_id, |machines| observer.room_refused(machines));
                return OfferAnswer::Requeued;
            }
        };
        match self.send_placement_offer(offer, decision, |machines| observer.room_refused(machines))
        {
            OfferSend::Skipped(answer) => return answer,
            OfferSend::Failed => {
                self.record_binding_chain(decision, entry_id);
                self.record_placement_decision(decision.clone());
                return OfferAnswer::Requeued;
            }
            OfferSend::Sent => {}
        }
        let answer = self
            .await_offer_answer(
                entry_id,
                request.wait_horizon_unix_ms,
                |executor, generation, silence| {
                    observer.schedule_cooldown(executor, generation, silence)
                },
                |machines| observer.room_refused(machines),
            )
            .await;
        self.record_binding_chain(decision, entry_id);
        self.record_placement_decision(decision.clone());
        answer
    }
}

impl<H> FleetRuntime<H> {
    pub fn room_taken_first_on(
        &self,
        identity: &crate::RequestIdentity,
        now_unix_ms: u64,
        precedence: impl FnOnce() -> queue::CadencePrecedence,
    ) -> Vec<String> {
        let precedence = precedence();
        if !precedence.contains_key(identity) {
            return Vec::new();
        }
        let machines: HashMap<String, (u64, String)> = self
            .connections
            .lock()
            .iter()
            .map(|(executor_id, entry)| {
                (
                    executor_id.clone(),
                    (entry.generation, executor_public_name(entry)),
                )
            })
            .collect();
        let generations = machines
            .iter()
            .map(|(executor_id, (generation, _))| (executor_id.clone(), *generation))
            .collect();
        let mut names: Vec<String> = self
            .queue
            .room_taken_first_on(identity, &generations, now_unix_ms, &precedence)
            .into_iter()
            .filter_map(|executor_id| machines.get(&executor_id).map(|(_, name)| name.clone()))
            .collect();
        names.sort();
        names
    }

    pub fn room_line(
        &self,
        executor_id: &str,
        now_unix_ms: u64,
        precedence: impl FnOnce() -> queue::CadencePrecedence,
    ) -> queue::RoomLine {
        let Some(generation) = self
            .connections
            .lock()
            .get(executor_id)
            .map(|entry| entry.generation)
        else {
            return queue::RoomLine::default();
        };
        let precedence = precedence();
        self.queue
            .room_line(executor_id, generation, now_unix_ms, &precedence)
    }
}

impl<H> FleetRuntime<H> {
    pub fn machine_facts_posted(
        &self,
        executor_id: &str,
        refused: impl FnOnce(Vec<String>),
    ) -> bool {
        let connections = self.connections.lock();
        let Some(facts) = connections.get(executor_id).map(placement_facts) else {
            return false;
        };
        let mut placing = self.lock_placing();
        if placing.pending.is_empty() {
            placing.facts.insert(executor_id.to_string(), facts);
            return false;
        }
        if placing.admit_refused.remove(executor_id) {
            refused(
                self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                    core.rewalk(executor_id, now, &mut admit)
                }),
            );
        }
        placing.facts.insert(executor_id.to_string(), facts) != Some(facts)
    }

    pub fn rewalk_shared_memory_members(
        &self,
        members: &[String],
        refused: impl FnOnce(Vec<String>),
    ) {
        if members.is_empty() {
            return;
        }
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                let mut effects = Effects::default();
                for member in members {
                    effects.absorb(core.rewalk(member, now, &mut admit));
                }
                effects
            }),
        );
    }
}

use crate::{
    candidate_survey::{refused_placement, PlacementFailure},
    eligibility::waits_on_machine,
    placement_record::{executor_unavailable, RequestTarget},
};
use cairn_common::executor_protocol::ExecutorSubstrateState;

// WHY: Cadence stall classification matches this diagnostic in persisted test output.
pub const NO_COLOCATED_EXECUTOR: &str =
    "no colocated executor is configured, enrolled, or being supervised";

fn needs_colocated_executor(request: &CellRequest) -> bool {
    request.pinned_executor_id.as_deref() == Some(cairn_config::fleet::COLOCATED_EXECUTOR_ID)
        || request
            .executor
            .as_ref()
            .and_then(|selector| selector.name.as_deref())
            .is_some_and(|name| {
                cairn_common::executor_protocol::executor_names_match(
                    name,
                    cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
                )
            })
}

impl<H> FleetRuntime<H> {
    pub fn refusal_at_join(
        &self,
        request: &CellRequest,
        figured: &Figured,
        now: u64,
        policy: impl Fn() -> cairn_common::executor_protocol::PlacementPolicyEvidence,
        pipe_floor_refuses: impl FnOnce() -> bool,
    ) -> Option<(CellOutcome, Option<PlacementDecision>)> {
        let without_colocated = self.without_colocated_executor();
        if without_colocated && needs_colocated_executor(request) {
            return Some((
                executor_unavailable(self.colocated_executor_off_refusal()),
                None,
            ));
        }
        // WHY: Enrollment takes the connection lock itself; read it before the survey acquires that lock.
        let unattached = self.unattached_enrolled_remotes();
        let (surveyed, outside) = {
            let connections = self.connections.lock();
            let groups = self.windows_publish_hosts.lock().unwrap();
            let surveyed = crate::candidate_survey::survey_candidates_with_publish_hosts(
                &connections,
                &unattached,
                request,
                now,
                Some(&groups),
            )
            .map(|survey| {
                let waits = survey
                    .rejected
                    .iter()
                    .any(|rejection| waits_on_machine(&rejection.reason));
                let colocated_refused = survey.rejected.iter().any(|rejection| {
                    connections
                        .get(&rejection.executor_id)
                        .is_some_and(|entry| entry.colocated)
                });
                (waits, colocated_refused.then_some(survey.rejected))
            });
            let refused: Vec<&PlacementRejection> = match &surveyed {
                Ok((_, Some(rejected))) => rejected.iter().collect(),
                Ok((_, None)) => Vec::new(),
                Err(failure) => failure.rejected.iter().collect(),
            };
            let outside = crate::placement_record::outside_target(
                &RequestTarget::of(request),
                refused.into_iter().chain(&figured.excluded),
                |id, selector| {
                    connections
                        .get(id)
                        .map(|entry| matches_selector(entry, selector))
                },
            );
            (surveyed, outside)
        };
        let (something_to_wait_for, refused_everywhere) = match surveyed {
            Ok(surveyed) => surveyed,
            Err(failure) => {
                let refused = refused_placement(request, now, policy(), None, failure, &outside);
                return Some((
                    CellOutcome::Unavailable {
                        reason: refused.reason,
                        diagnostic: refused.diagnostic,
                    },
                    Some(refused.decision),
                ));
            }
        };
        if !figured.candidates.is_empty() || !figured.away.is_empty() {
            return None;
        }
        if something_to_wait_for
            || figured
                .excluded
                .iter()
                .any(|rejection| waits_on_machine(&rejection.reason))
        {
            return None;
        }
        if !figured.excluded.is_empty() {
            let rejected = figured.excluded.clone();
            let machines = rejected
                .iter()
                .map(|rejection| {
                    format!(
                        "{}: {}",
                        rejection.executor_name,
                        rejection.reason.describe()
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            let floor_only = rejected.iter().all(|rejection| {
                matches!(
                    rejection.reason,
                    cairn_common::executor_protocol::PlacementRejectionReason::StatedFloorExceedsBudget { .. }
                )
            });
            let diagnostic = if floor_only {
                format!(
                    "no attached machine admits this work's stated memory floor, so nothing ran: {machines}. Lower `admission.memory` to what the work needs, or name a machine that admits it with `executor`."
                )
            } else {
                format!("no attached machine can hold one process of this work: {machines}")
            };
            let refused = refused_placement(
                request,
                now,
                policy(),
                None,
                PlacementFailure {
                    diagnostic,
                    rejected,
                },
                &outside,
            );
            return Some((
                CellOutcome::Unavailable {
                    reason: refused.reason,
                    diagnostic: refused.diagnostic,
                },
                Some(refused.decision),
            ));
        }
        if PlacementScope::of(request).targeted() {
            return None;
        }
        if let Some(rejected) = refused_everywhere {
            let diagnostic = format!(
                "no attached machine can take this work: {}",
                rejected
                    .iter()
                    .map(|rejection| format!(
                        "{}: {}",
                        rejection.executor_name,
                        rejection.reason.describe()
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            );
            let refused = refused_placement(
                request,
                now,
                policy(),
                None,
                PlacementFailure {
                    diagnostic,
                    rejected,
                },
                &outside,
            );
            return Some((
                CellOutcome::Unavailable {
                    reason: refused.reason,
                    diagnostic: refused.diagnostic,
                },
                Some(refused.decision),
            ));
        }
        if without_colocated {
            return Some((
                executor_unavailable(self.colocated_executor_off_refusal()),
                None,
            ));
        }
        let colocated = self.colocated_substrate();
        let generation_held = colocated
            .as_ref()
            .filter(|evidence| evidence.state == ExecutorSubstrateState::GenerationHeld)
            .and_then(|evidence| evidence.diagnostic.clone());
        let transient = colocated
            .filter(|evidence| {
                evidence.state != ExecutorSubstrateState::GenerationHeld
                    && now.saturating_sub(evidence.last_progress_unix_ms)
                        <= EXECUTOR_PROGRESS_FRESHNESS_MS
            })
            .filter(|_| !pipe_floor_refuses());
        if transient.is_some() {
            return None;
        }
        Some((
            executor_unavailable(generation_held.unwrap_or_else(|| NO_COLOCATED_EXECUTOR.into())),
            None,
        ))
    }
}

pub struct FigureRequest<'a> {
    pub request: &'a CellRequest,
    pub plan: Option<&'a crate::reservation_plan::ReservationPlan>,
    pub interactive: bool,
    pub execution_residency: Option<&'a cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<&'a crate::candidate::HostedWork>,
    pub only: Option<&'a HashSet<String>>,
}

impl<H> FleetRuntime<H> {
    pub async fn figure(
        &self,
        input: FigureRequest<'_>,
        cadence_lane: impl FnOnce(&crate::RequestIdentity) -> Option<(String, String)>,
        after_snapshot: impl FnOnce() -> Option<futures_util::future::BoxFuture<'static, ()>>,
    ) -> Figured {
        let FigureRequest {
            request,
            plan,
            interactive,
            execution_residency,
            hosted_work,
            only,
        } = input;
        let released = release_form(request);
        let request = released.as_ref().unwrap_or(request);
        let now = unix_time_ms();
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let lane = cadence_lane(&identity);
        let entry_id = lane.as_ref().and_then(|_| {
            self.queue
                .with_entry_by_identity(&identity, |entry| entry.id.clone())
        });
        let only = only.filter(|_| lane.is_none());
        let bound = if lane.is_some() {
            self.runner_events.placement_restart_bound().await
        } else {
            crate::runner_events::RESTART_BOUND_CEILING_MS
        };
        let returning = self
            .lock_placing()
            .home_returns
            .get(&identity)
            .map(|(home, _)| home.clone());
        let returning = returning
            .as_ref()
            .filter(|home| only.is_none_or(|only| only.contains(*home)));
        let home_request = returning.map(|home| {
            let mut request = request.clone();
            request.avoided_executor_ids.retain(|id| id != home);
            request.pinned_executor_id = Some(home.clone());
            request.pin_basis = Some(cairn_common::executor_protocol::PinBasis::Warmth);
            request
        });
        let home_snapshot = home_request.as_ref().zip(returning).map(|(request, home)| {
            self.figure_snapshot(request, Some(&HashSet::from([home.clone()])), now)
        });
        let PlacementSnapshot { machines, seen } = self.figure_snapshot(request, only, now);
        if let Some(hook) = after_snapshot() {
            hook.await;
        }
        let mut figured = self
            .price_placement_snapshot(PlacementPricing {
                request,
                plan,
                interactive,
                execution_residency,
                hosted_work,
                machines,
                seen,
                lane,
                entry_id,
                bound,
                now,
            })
            .await;
        if let Some(((request, home), snapshot)) =
            home_request.as_ref().zip(returning).zip(home_snapshot)
        {
            if let Some(&priced_at) = snapshot
                .seen
                .get(home)
                .filter(|at| Some(*at) == figured.seen.get(home))
            {
                let mut home_figures = self
                    .price_placement_snapshot(PlacementPricing {
                        request,
                        plan,
                        interactive,
                        execution_residency,
                        hosted_work,
                        machines: snapshot.machines,
                        seen: snapshot.seen,
                        lane: None,
                        entry_id: None,
                        bound,
                        now,
                    })
                    .await;
                figured.return_candidate = home_figures
                    .candidates
                    .remove(home)
                    .map(|candidate| (home.clone(), priced_at, candidate));
            }
        }
        figured
    }

    pub async fn refigure(
        &self,
        work: &Refigure,
        cadence_lane: impl Fn(&crate::RequestIdentity) -> Option<(String, String)>,
        after_snapshot: impl Fn() -> Option<futures_util::future::BoxFuture<'static, ()>>,
        room_refused: impl Fn(Vec<String>),
    ) {
        use futures_util::FutureExt;
        let entries = self.snapshot_refigure_work(work);
        let learned = *work == Refigure::Learned;
        let mut panicked = None;
        for (entry_id, request, plan, interactive, residency, hosted_work, every_machine) in entries
        {
            let only = match work {
                Refigure::Changed(scope) if !every_machine => Some(&scope.machines),
                _ => None,
            };
            let entry = async {
                let stamp = plan.as_ref().map(|plan| plan.needs_stamp());
                let figured = self
                    .figure(
                        FigureRequest {
                            request: &request,
                            plan: plan.as_deref(),
                            interactive,
                            execution_residency: residency.as_ref(),
                            hosted_work: hosted_work.as_ref(),
                            only,
                        },
                        &cadence_lane,
                        &after_snapshot,
                    )
                    .await;
                self.commit_refigured(&entry_id, figured, learned, stamp, &room_refused);
            };
            if let Err(panic) = std::panic::AssertUnwindSafe(entry).catch_unwind().await {
                panicked.get_or_insert(panic);
            }
        }
        // WHY: One entry's panic must not keep the rest at old figures, but the caller still
        // has to run the pass again for that entry.
        if let Some(panic) = panicked {
            std::panic::resume_unwind(panic);
        }
    }

    fn record_memory_lookup_failures(
        &self,
        resolved: &mut resource_profiles::ResolvedResourceProfile,
        executor_id: &str,
    ) {
        for failure in &resolved.process_evidence.unreadable_memory {
            if !resolved.rationale.unreadable_memory.contains(failure) {
                resolved.rationale.unreadable_memory.push(failure.clone());
            }
        }
        for failure in &resolved.rationale.unreadable_memory {
            self.runner_events
                .memory_evidence_unreadable(failure, executor_id);
        }
    }
}

pub struct PlacementJoinScope<'a, H> {
    fleet: &'a Arc<FleetRuntime<H>>,
    policy: &'a crate::preparation::ActivePlacementPolicy,
    after_snapshot: SnapshotCallback<H>,
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn placement_join_scope<'a>(
        self: &'a Arc<Self>,
        policy: &'a crate::preparation::ActivePlacementPolicy,
        after_snapshot: SnapshotCallback<H>,
    ) -> PlacementJoinScope<'a, H> {
        PlacementJoinScope {
            fleet: self,
            policy,
            after_snapshot,
        }
    }
}

impl<H: Send + 'static> PlacementJoinHost for PlacementJoinScope<'_, H> {
    fn ensure_placing_task(&self) {
        self.fleet.ensure_placing_task(self.after_snapshot);
    }

    fn cadence_lane(&self, identity: &crate::RequestIdentity) -> Option<(String, String)> {
        self.fleet.purposes.lock().unwrap().cadence_lane(identity)
    }

    fn after_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>> {
        (self.after_snapshot)(self.fleet)
    }

    fn refusal_policy(
        &self,
        request: &CellRequest,
    ) -> cairn_common::executor_protocol::PlacementPolicyEvidence {
        self.policy.evidence(request, false)
    }

    fn pipe_floor_refuses(&self, request: &CellRequest, now: u64) -> bool {
        self.fleet
            .colocated_pipe_floor_refuses(crate::eligibility::pipe_floor_work(request), now)
    }

    fn seat_snapshot(&self, identity: &crate::RequestIdentity) -> crate::coalescing::SeatSnapshot {
        self.fleet.seat_snapshot(identity)
    }

    fn room_refused(&self, rooms: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(rooms);
    }
}

pub trait PlacementJoinHost: Sync {
    fn ensure_placing_task(&self);
    fn cadence_lane(&self, identity: &crate::RequestIdentity) -> Option<(String, String)>;
    fn after_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>>;
    fn refusal_policy(
        &self,
        request: &CellRequest,
    ) -> cairn_common::executor_protocol::PlacementPolicyEvidence;
    fn pipe_floor_refuses(&self, request: &CellRequest, now: u64) -> bool;
    fn seat_snapshot(&self, identity: &crate::RequestIdentity) -> crate::coalescing::SeatSnapshot;
    fn room_refused(&self, rooms: Vec<String>);
}

impl<H> FleetRuntime<H> {
    #[allow(clippy::result_large_err)]
    pub async fn join_dispatcher(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<Arc<crate::reservation_plan::ReservationPlan>>,
        host: &impl PlacementJoinHost,
    ) -> Result<tokio::sync::mpsc::UnboundedReceiver<Delivery>, CellOutcome> {
        host.ensure_placing_task();
        let cancelled = || CellOutcome::Cancelled {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
        };
        let (interactive, execution_residency, hosted_work, queued_at, sequence) = self
            .queue
            .with_entry(entry_id, |entry| {
                (
                    entry.interactive,
                    entry.execution_residency.clone(),
                    entry.hosted_work.clone(),
                    entry.queued_at_unix_ms(),
                    entry.sequence(),
                )
            })
            .ok_or_else(cancelled)?;
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        loop {
            let enrollment_known = self.enrolled_remotes_loaded();
            let figured = self
                .figure(
                    FigureRequest {
                        request,
                        plan: plan.as_deref(),
                        interactive,
                        execution_residency: execution_residency.as_ref(),
                        hosted_work: hosted_work.as_ref(),
                        only: None,
                    },
                    |identity| host.cadence_lane(identity),
                    || host.after_snapshot(),
                )
                .await;
            let stamp = plan.as_ref().map(|plan| plan.needs_stamp());
            let now = unix_time_ms();
            let released = release_form(request);
            let effective = released.as_ref().unwrap_or(request);
            let refusal = self.refusal_at_join(
                effective,
                &figured,
                now,
                || host.refusal_policy(effective),
                || host.pipe_floor_refuses(effective, now),
            );
            let refused_without_enrollment =
                self.without_colocated_executor() && needs_colocated_executor(effective);
            if refusal.is_some() && !enrollment_known && !refused_without_enrollment {
                self.await_enrollment_for(entry_id, request).await?;
                continue;
            }
            match self.join_figured(
                PlacementJoin {
                    entry_id,
                    request,
                    plan: plan.clone(),
                    figured,
                    refusal,
                    stamp,
                    interactive,
                    execution_residency: execution_residency.clone(),
                    hosted_work: hosted_work.clone(),
                    queued_at,
                    sequence,
                    now,
                },
                || host.seat_snapshot(&identity),
                |rooms| host.room_refused(rooms),
            ) {
                JoinedPlacement::Withdrawn => return Err(cancelled()),
                JoinedPlacement::Stale => {
                    if !matches!(
                        self.queue.state_of(entry_id),
                        Some(queue::EntryState::Queued)
                    ) {
                        return Err(cancelled());
                    }
                    if unix_time_ms() >= request.wait_horizon_unix_ms {
                        return Err(self.refuse_at_horizon(
                            request,
                            Some(entry_id),
                            Vec::new(),
                            || host.refusal_policy(request),
                        ));
                    }
                }
                JoinedPlacement::Refused(refusal) => {
                    let PlacementRefusal { outcome, decision } = *refusal;
                    if let Some(mut decision) = decision {
                        self.stamp_update_bounds(&mut decision.rejected);
                        self.record_placement_decision(decision);
                    }
                    return Err(outcome);
                }
                JoinedPlacement::Joined(receiver) => return Ok(receiver),
            }
        }
    }

    #[allow(clippy::result_large_err)]
    async fn await_enrollment_for(
        &self,
        entry_id: &str,
        request: &CellRequest,
    ) -> Result<(), CellOutcome> {
        // WHY: an entry that has not joined the dispatcher gets no delivery when it is withdrawn,
        // so the wait looks at the queue itself.
        const WITHDRAWAL_CHECK_MS: u64 = 1_000;
        while !self.enrolled_remotes_loaded() {
            if !matches!(
                self.queue.state_of(entry_id),
                Some(queue::EntryState::Queued)
            ) {
                return Err(CellOutcome::Cancelled {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                });
            }
            let remaining = request.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
            if remaining == 0 {
                return Err(executor_unavailable(
                    "Cairn has not been able to load its list of enrolled machines, so it could not tell whether one of them can take this work. Nothing was run."
                        .into(),
                ));
            }
            let _ = tokio::time::timeout(
                std::time::Duration::from_millis(remaining.min(WITHDRAWAL_CHECK_MS)),
                self.await_enrolled_remotes_loaded(),
            )
            .await;
        }
        Ok(())
    }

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

use crate::connection::{process_demand_record, selected_executor};
use crate::eligibility::placement_readings;
use crate::placement_facts::unresolved_rationale;
use cairn_common::executor_protocol::{
    CellUnavailableReason, ObservationReuse, PlacementReason, PlacementSelection, PlacementSyncCost,
};

#[derive(Debug)]
pub struct Placement {
    pub shared_charge_id: Option<u64>,
    pub selected: SelectedExecutor,
    pub reservation: Option<resource_profiles::ResolvedResourceProfile>,
    pub decision: PlacementDecision,
    pub above_ceiling: Option<crate::execution_lifetime::AboveMemoryCeiling>,
    pub headroom: Option<cairn_common::executor_protocol::HeadroomAuthorization>,
    pub admission: cairn_common::executor_protocol::AdmissionMode,
}

impl<H> FleetRuntime<H> {
    #[allow(clippy::result_large_err)]
    pub async fn await_assignment(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<&Arc<crate::reservation_plan::ReservationPlan>>,
        deliveries: &mut Option<tokio::sync::mpsc::UnboundedReceiver<Delivery>>,
        host: &impl PlacementJoinHost,
    ) -> Result<Placement, CellOutcome> {
        loop {
            let joined = deliveries.is_some();
            if !joined {
                *deliveries = Some(
                    self.join_dispatcher(entry_id, request, plan.cloned(), host)
                        .await?,
                );
            }
            let receiver = deliveries.as_mut().expect("joined above");
            let remaining = request.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
            let delivery = match tokio::time::timeout(
                std::time::Duration::from_millis(remaining),
                receiver.recv(),
            )
            .await
            {
                Ok(delivery) => delivery,
                Err(_) => Some(self.assignment_timeout_delivery(entry_id, receiver)),
            };
            match delivery {
                Some(Delivery::Assigned(assignment)) => {
                    match self.placement_for(entry_id, request, &assignment, || {
                        host.refusal_policy(request)
                    }) {
                        Some(placement) => return Ok(placement),
                        None => {
                            if let Some(id) = assignment.shared_charge_id {
                                self.abandon_pending_shared_grant(id);
                            }
                            self.dispatcher_declined(entry_id, &assignment.executor_id, |rooms| {
                                host.room_refused(rooms)
                            });
                        }
                    }
                }
                Some(Delivery::Expired(mut rejected)) => {
                    self.stamp_update_bounds(&mut rejected);
                    self.leave_dispatcher(entry_id, |rooms| host.room_refused(rooms));
                    return Err(
                        self.refuse_at_horizon(request, Some(entry_id), rejected, || {
                            host.refusal_policy(request)
                        }),
                    );
                }
                Some(Delivery::PeersExhausted) => {
                    self.leave_dispatcher(entry_id, |rooms| host.room_refused(rooms));
                    return Err(crate::placement_record::executor_unavailable(
                        "detached placement returned for home reconsideration".into(),
                    ));
                }
                Some(Delivery::Released {
                    home,
                    executor_id,
                    executor_name,
                    shortfall,
                }) => {
                    host.room_refused(self.hold_warm_handoff(&request.request_id, entry_id));
                    log::info!(
                        "placement: entry {entry_id} released from its warm home {home} to {executor_name}: {}",
                        shortfall.describe()
                    );
                    return Err(CellOutcome::Unavailable {
                        diagnostic: format!(
                            "{home} could not take this work ({}); {executor_name} can run it or reserve room for it, and nothing binds it to {home}",
                            shortfall.describe()
                        ),
                        reason: CellUnavailableReason::HomeCannotPlace {
                            home,
                            alternative_executor_id: executor_id,
                            alternative_executor_name: executor_name,
                            shortfall,
                        },
                    });
                }
                None => {
                    *deliveries = None;
                    if !matches!(
                        self.queue.state_of(entry_id),
                        Some(queue::EntryState::Queued)
                    ) {
                        return Err(CellOutcome::Cancelled {
                            request_id: request.request_id.clone(),
                            attempt_id: request.attempt_id.clone(),
                        });
                    }
                }
            }
        }
    }

    pub fn assignment_timeout_delivery(
        &self,
        entry_id: &str,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<Delivery>,
    ) -> Delivery {
        // WHY: A queued dispatcher delivery wins over the timeout snapshot.
        let rejected = self.waiting_rejections(entry_id);
        receiver.try_recv().unwrap_or(Delivery::Expired(rejected))
    }

    fn placement_for(
        &self,
        entry_id: &str,
        request: &CellRequest,
        assignment: &crate::dispatcher::Assignment,
        policy: impl FnOnce() -> cairn_common::executor_protocol::PlacementPolicyEvidence,
    ) -> Option<Placement> {
        let unattached = self.unattached_enrolled_remotes();
        let declines = self
            .queue
            .with_entry(entry_id, |entry| entry.declined.clone())
            .unwrap_or_default();
        let now = unix_time_ms();
        let connections = self.connections.lock();
        let machine = connections.get(&assignment.executor_id).filter(|machine| {
            machine.generation == assignment.generation && !machine.sender.is_closed()
        })?;
        let placing = self.lock_placing();
        let pending = placing.pending.get(entry_id)?;
        let chosen_name = executor_public_name(machine);
        let rows = account_rows(
            &connections,
            &unattached,
            &placing,
            entry_id,
            &declines,
            None,
            now,
        )
        .map(|account| account.rows)
        .unwrap_or_default();
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(capture) = &placing.candidate_capture {
            capture.lock().unwrap().push(format!(
                "{} / {} -> {chosen_name}: {:#?}",
                request.request_id,
                request.attempt_id,
                rows.iter().map(|row| &row.candidate).collect::<Vec<_>>()
            ));
        }
        let mut rejected: Vec<PlacementRejection> = rows
            .into_iter()
            .filter(|row| row.executor_id != assignment.executor_id)
            .map(|row| match row.candidate.status {
                CheckCandidateStatus::Fits { .. } => {
                    row.rejection(PlacementRejectionReason::OutrankedBy {
                        executor_name: chosen_name.clone(),
                    })
                }
                _ => row.recorded(now),
            })
            .collect();
        let restart = pending.restart.clone();
        let resolved = pending.resolved.get(&assignment.executor_id).cloned();
        let headroom = assignment
            .authorized_from_unix_ms
            .map(|reserve_from_unix_ms| HeadroomAuthorization {
                reserve_from_unix_ms,
                forecast_ms: None,
            });
        let candidates = placing.core.candidates(entry_id).map_or(0, HashMap::len);
        let need = placing
            .core
            .candidates(entry_id)
            .and_then(|candidates| candidates.get(&assignment.executor_id))
            .map(|candidate| format!("{:?}", candidate.need))
            .unwrap_or_default();
        let room = placing
            .core
            .room(&assignment.executor_id)
            .map(|(seq, room, _)| format!("#{seq} {room:?}"))
            .unwrap_or_default();
        drop(placing);
        let executor_name = executor_public_name(machine);
        let scope = PlacementScope::of(request);
        let reason = if request.pinned_executor_id.is_some()
            && cairn_common::executor_protocol::PinBasis::is_warmth(request.pin_basis.as_ref())
        {
            PlacementReason::Warm
        } else if request.pinned_executor_id.is_some() {
            PlacementReason::Pinned
        } else if candidates == 1 {
            PlacementReason::OnlyCandidate
        } else if !scope.targeted() && !request.placement_mobility.may_spill() {
            PlacementReason::ColocatedHome
        } else {
            PlacementReason::FirstWithRoom
        };
        log::debug!(
            "placement: entry {entry_id} assigned to {executor_name}{}: first machine with room; room {room}, need {need}",
            if assignment.reserve {
                " to hold room"
            } else {
                ""
            }
        );
        let selection = PlacementSelection {
            executor_name,
            executor_id: machine.identity.executor_id.clone(),
            colocated: machine.colocated,
            reason,
            tie_break: None,
            readings: placement_readings(&machine.health.machine),
            reservation: resolved.as_ref().map_or_else(
                || request.resource_reservation.clone(),
                |resolved| resolved.reservation.clone(),
            ),
            reservation_rationale: resolved.as_ref().map_or_else(
                || unresolved_rationale(&request.resource_reservation),
                |resolved| resolved.rationale.clone(),
            ),
            sync_cost: PlacementSyncCost::Unknown,
            object_transfer: None,
            observation_reuse: if machine.colocated {
                ObservationReuse::Colocated
            } else {
                ObservationReuse::UntrustedRemoteEnvironment
            },
            prediction: None,
            memory_ceiling: resolved
                .as_ref()
                .and_then(|resolved| resolved.memory_fit.ceiling()),
            process_fit_waived: None,
            nested_sandbox_waived: None,
            restart_exposure: restart.as_ref().map(|restart| {
                restart.record(machine.colocated, &executor_public_name(machine), &rejected)
            }),
            process_demand: resolved
                .as_ref()
                .and_then(|resolved| process_demand_record(&resolved.process_evidence, machine)),
            cache_distance: None,
        };
        let selected = selected_executor(machine);
        drop(connections);
        self.stamp_update_bounds(&mut rejected);
        let decision = crate::placement_record::placement_decision(
            request,
            now,
            Some(policy()),
            None,
            PlacementOutcome::Selected(Box::new(selection)),
            rejected,
        );
        Some(Placement {
            admission: assignment.admission,
            shared_charge_id: assignment.shared_charge_id,
            selected,
            reservation: resolved,
            decision,
            above_ceiling: None,
            headroom,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::testing::{fleet_entry, place, targeted_request};
    use cairn_common::wire_vocabulary::CellAdmissionKind;
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

    #[test]
    fn horizon_refusals_report_the_budget_in_each_placement_branch() {
        use super::*;
        use crate::placement_record::WaitHorizon;

        let mut request = targeted_request("linux");
        request.waiting_since_unix_ms = 10_000;
        request.wait_horizon_unix_ms = 73_600;
        request.timeout_ms = 500;
        let decline = PlacementRejection {
            executor_id: "local".into(),
            executor_name: "local".into(),
            reason: PlacementRejectionReason::WaitingForRoom {
                account: "the room was occupied".into(),
            },
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
        };
        for (targeted, verdict, declines, branch) in [
            (true, false, false, "satisfying"),
            (false, true, false, "platform(s)"),
            (false, false, true, "Waited on:"),
            (false, false, false, "no executor became usable"),
        ] {
            request.pinned_executor_id = targeted.then(|| "local".into());
            request.executor = None;
            request.verdict_platforms = if verdict {
                vec!["linux".into()]
            } else {
                Vec::new()
            };
            let rejected = if declines {
                std::slice::from_ref(&decline)
            } else {
                &[]
            };
            for (ms, duration) in [(3_600, "3.6s"), (900, "900ms")] {
                let CellOutcome::Unavailable { diagnostic, .. } = horizon_outcome_with_budget(
                    &HashMap::new(),
                    &[],
                    &request,
                    rejected,
                    Some(WaitHorizon::DeclaredTimeout(ms)),
                ) else {
                    panic!("expected a placement refusal");
                };
                assert!(diagnostic.contains(branch), "{diagnostic}");
                assert!(diagnostic.contains(duration), "{diagnostic}");
                assert!(
                    diagnostic.contains(&format!("timeout: {ms} ms")),
                    "{diagnostic}"
                );
            }
        }
    }

    #[test]
    fn horizon_refusals_only_infer_finite_budgets_and_never_use_the_process_timeout() {
        use super::*;

        let mut request = targeted_request("linux");
        request.timeout_ms = 900;
        for (since, deadline, duration) in [
            (100, 30_100, Some("30s")),
            (100, 900_100, Some("15m")),
            (100, 21_600_100, Some("6h")),
            (0, 30_000, None),
            (100, u64::MAX, None),
            (100, 99, None),
        ] {
            request.waiting_since_unix_ms = since;
            request.wait_horizon_unix_ms = deadline;
            let CellOutcome::Unavailable { diagnostic, .. } =
                horizon_outcome(&HashMap::new(), &[], &request, &[])
            else {
                panic!("expected a placement refusal");
            };
            assert!(!diagnostic.contains("timeout"), "{diagnostic}");
            assert!(!diagnostic.contains("900ms"), "{diagnostic}");
            if let Some(duration) = duration {
                assert!(
                    diagnostic.contains(&format!("wait horizon ({duration})")),
                    "{diagnostic}"
                );
            } else {
                assert!(
                    diagnostic.contains("before this request's wait horizon."),
                    "{diagnostic}"
                );
            }
        }
    }

    #[tokio::test]
    async fn an_assignment_delivered_before_a_strike_is_not_offered_into_its_cooldown() {
        use super::*;

        let pool = FleetRuntime::<()>::default();
        let now = unix_time_ms();
        let (executor_id, connection) =
            crate::testing::fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], now);
        let generation = connection.generation;
        connection.link_clock.stage(0, 0);
        pool.connections.lock().insert(executor_id, connection);
        let strike = |at| {
            let seen = pool
                .offer_answers(COLOCATED_EXECUTOR_ID, generation)
                .unwrap();
            pool.offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, seen, at)
                .expect("the miss is the machine's")
        };
        let take = |entry: &str, pinned, at| {
            pool.take_offer_probe(COLOCATED_EXECUTOR_ID, generation, entry, pinned, at, |_| {})
        };

        assert!(
            matches!(take("before", false, now), Ok(None)),
            "no cooldown, no probe"
        );
        let first = strike(now);
        assert!(take("delivered-earlier", false, now + 1).is_err());
        assert!(matches!(take("pinned", true, now + 1), Ok(None)));

        let after = first.until_unix_ms;
        let probe = take("probe", false, after).expect("an expired cooldown issues a probe");
        assert!(probe.is_some());
        assert!(take("second", false, after).is_err(), "one probe at a time");
        let second = strike(after + 1);
        drop(probe);
        assert_eq!(second.strikes, 2);
        assert!(
            take("second", false, after + 2).is_err(),
            "a failed probe's longer cooldown binds at the offer too"
        );
        assert!(matches!(
            take("second", false, second.until_unix_ms),
            Ok(Some(_))
        ));
    }

    #[test]
    fn placement_passes_over_a_drained_machine_without_asking_it() {
        let mut connections = HashMap::from([
            fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]),
            fleet_entry("bglab-sp1", "linux", 0, &[]),
        ]);
        connections
            .get_mut(COLOCATED_EXECUTOR_ID)
            .unwrap()
            .colocated = true;
        connections.get_mut("bglab-sp1").unwrap().drained = true;
        connections.get_mut("bglab-sp1").unwrap().drain_blockers =
            vec![cairn_common::executor_protocol::DrainBlocker {
                owner: "thread:maintenance".into(),
                reason: "repair storage".into(),
                refs: vec!["cairn://p/cairn/6226".into()],
                generation: 1,
                incarnation: None,
                estimate: None,
                admission_effect: Default::default(),
            }];
        let mut request = targeted_request("linux");
        request.executor = Some(ExecutorSelector {
            name: Some("bglab-sp1".into()),
            ..ExecutorSelector::default()
        });

        let refusal = place(&connections, &request)
            .expect_err("a fleet whose only matching machine is drained refuses");
        assert!(refusal.contains("repair storage"), "{refusal}");
        assert!(refusal.contains("cairn://p/cairn/6226"), "{refusal}");
        request.pinned_executor_id = Some("bglab-sp1".into());
        let pinned = place(&connections, &request).unwrap_err();
        assert!(
            pinned.contains("repair storage") && pinned.contains("cairn://p/cairn/6226"),
            "{pinned}"
        );
        request.pinned_executor_id = None;
        let rejected = horizon_rows(&connections, &[], &request, &[], crate::testing::NOW);
        let CellOutcome::Unavailable {
            diagnostic,
            reason: CellUnavailableReason::NoMatchingExecutor { rejected },
        } = horizon_outcome(&connections, &[], &request, &rejected)
        else {
            panic!("a drained target must refuse at the horizon");
        };
        assert!(
            diagnostic.contains("repair storage") && diagnostic.contains("cairn://p/cairn/6226"),
            "{diagnostic}"
        );
        let drained = rejected
            .iter()
            .find(|row| row.executor_id == "bglab-sp1")
            .unwrap();
        assert_eq!(drained.drain_blockers[0].reason, "repair storage");
        assert_eq!(drained.drain_blockers[0].refs, ["cairn://p/cairn/6226"]);
        let decoded: cairn_common::executor_protocol::PlacementRefusal =
            serde_json::from_value(serde_json::to_value(drained).unwrap()).unwrap();
        assert_eq!(&decoded, drained);

        connections.get_mut("bglab-sp1").unwrap().drained = false;
        assert_eq!(
            place(&connections, &request)
                .unwrap()
                .selected
                .expect("clearing the drain re-admits it")
                .0
                .executor_id,
            "bglab-sp1"
        );
    }

    use super::*;
    use cairn_common::executor_protocol::{
        CellCommandClass, ExecutorSelector, PinBasis, PlacementMobility,
    };

    #[test]
    fn a_deferred_home_release_names_the_class_prior_against_the_home_capacity() {
        use cairn_common::executor_protocol::{HomeShortfall, ProcessDemandBasis, ProcessMisfit};
        const GIB: u64 = 1 << 30;
        let misfit = ProcessMisfit {
            process_bytes: 33 * GIB,
            measured_bytes: Some(26 * GIB),
            process_name: Some("rustc".into()),
            suite: Some("class:cargoCheck".into()),
            measured_on: Some("bbs".into()),
            measured_here: false,
            capacity_bytes: 6 * GIB,
            total_bytes: 12 * GIB,
            standing_bytes: Some(6 * GIB),
            bound_bytes: None,
            crowded_kills: None,
            basis: ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: None,
            },
        };
        use crate::dispatcher::tests::{need, room};
        let work = need(1, 4);
        let fits = room(8, 64);
        let sentence = home_room_sentence("bgsrv-ub", Some(&work), Some(&misfit), Some(&fits));
        assert_eq!(
            sentence,
            format!(
                "bgsrv-ub is too small for this work's class prior, so it takes the work only when no larger machine can: the work {}",
                misfit.describe()
            )
        );
        assert_eq!(
            home_room_sentence("bgsrv-ub", Some(&work), None, Some(&fits)),
            "bgsrv-ub turned it away on this pass"
        );
        assert!(
            home_room_sentence("bgsrv-ub", Some(&work), Some(&misfit), Some(&room(8, 2)))
                .starts_with("no room on bgsrv-ub fits it")
        );
        assert_eq!(
            home_room_sentence("bgsrv-ub", Some(&work), Some(&misfit), None),
            "bgsrv-ub has announced no room since it attached"
        );
        let note = HomeShortfall::Unavailable(sentence.clone());
        assert_eq!(note.label(), "unavailable");
        assert_eq!(note.describe(), sentence);
    }

    #[tokio::test(start_paused = true)]
    async fn a_pinned_interactive_batch_requests_headroom_on_its_deadline_without_a_room_update() {
        use crate::dispatcher::tests::{need, room};
        use cairn_common::executor_protocol::{HeadroomRoomHold, StatedReservation};
        use cairn_common::pipe_health::PipeFloorWork;
        use cairn_common::wire_vocabulary::CellPriority;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::time::{sleep, timeout, Instant};

        const GIB: u64 = 1 << 30;
        const WAIT_MS: u64 = 15 * 60_000;
        let start = Instant::now();
        let now = unix_time_ms();
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let machine = "memory-host";
        pool.connections
            .lock()
            .extend([crate::testing::fleet_entry_at(
                machine,
                "linux",
                0,
                &[],
                now,
            )]);
        let mut busy = room(16, 128);
        assert_eq!(busy.slots.slots, 2);
        busy.memory.as_mut().unwrap().owed_bytes = 65 * GIB;
        let mut yes = |_: &str, _: &str| true;
        {
            let mut placing = pool.lock_placing();
            placing.core.attach(machine, 1);
            placing
                .core
                .set_room(machine, 1, 1, busy.clone(), now, &mut yes);
        }

        let mut request = targeted_request("linux");
        request.pinned_executor_id = Some(machine.into());
        request.priority = CellPriority::AgentInteractive;
        request.waiting_since_unix_ms = now;
        request.timeout_ms = 6 * 60 * 60_000;
        request.wait_horizon_unix_ms = now + request.timeout_ms;
        request.resource_reservation.memory_bytes = 78 * GIB;
        request.resource_reservation.stated = Some(StatedReservation {
            floor_bytes: Some(78 * GIB),
            exclusive: false,
        });
        let (entry_id, _outcome) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let senior = Need::of(
            &request.resource_reservation,
            request.command_class,
            CellAdmissionKind::Command,
            true,
            PipeFloorWork::Process,
            false,
            None,
            busy.slots,
        );
        let candidate = |need| Candidate {
            need,
            os: String::new(),
            warm: false,
            preference: Default::default(),
            key: Default::default(),
            away: false,
            idle_fallback: Default::default(),
            hosted: None,
        };
        let seen = {
            let connections = pool.connections.lock();
            let placing = pool.lock_placing();
            epoch(&connections, &placing.facts, machine).unwrap()
        };
        let JoinedPlacement::Joined(mut deliveries) = pool.join_figured(
            PlacementJoin {
                entry_id: &entry_id,
                request: &request,
                plan: None,
                figured: Figured {
                    memory_charges: Default::default(),
                    restart_dependent: false,
                    restart: None,
                    return_candidate: None,
                    candidates: [(machine.into(), candidate(senior.clone()))].into(),
                    resolved: HashMap::new(),
                    excluded: Vec::new(),
                    away: Vec::new(),
                    seen: [(machine.into(), seen)].into(),
                },
                refusal: None,
                stamp: None,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                queued_at: now,
                sequence: 0,
                now,
            },
            || crate::seat::Seat::Ordinary.into(),
            |_| {},
        ) else {
            panic!("the interactive batch should join");
        };
        assert!(deliveries.try_recv().is_err());

        let actor = {
            let pool = Arc::clone(&pool);
            tokio::spawn(async move {
                let clock = || now + start.elapsed().as_millis() as u64;
                pool.run_placing_deadlines(
                    clock,
                    || {
                        pool.connections
                            .lock()
                            .get_mut(machine)
                            .unwrap()
                            .last_progress_unix_ms = clock();
                    },
                    |_| {},
                )
                .await;
            })
        };
        sleep(Duration::from_millis(WAIT_MS - 1)).await;
        assert!(deliveries.try_recv().is_err(), "must not hold room early");
        assert_eq!(
            pool.lock_placing().core.next_deadline(),
            Some(now + WAIT_MS)
        );
        let Some(Delivery::Assigned(assignment)) =
            timeout(Duration::from_millis(20), deliveries.recv())
                .await
                .expect("reservation deadline must wake placement")
        else {
            panic!("expected a headroom assignment");
        };
        assert!(assignment.reserve);
        assert_eq!(assignment.executor_id, machine);
        assert_eq!(assignment.authorized_from_unix_ms, Some(now + WAIT_MS));
        actor.abort();

        let mut placing = pool.lock_placing();
        let core = &mut placing.core;
        let at = now + WAIT_MS;
        core.decline(&entry_id, machine, 1, at, &mut yes);
        let junior = need(1, 4);
        assert!(cairn_common::executor_protocol::fits(&busy, &junior).is_ok());
        busy.charge(&senior);
        busy.holds.push(HeadroomRoomHold {
            entry_id: entry_id.clone(),
            request_id: request.request_id,
            memory_bytes: senior.memory_bytes,
            cores: senior.cores,
            disk_bytes: senior.disk_bytes,
            protected: true,
        });
        core.set_room(machine, 1, 2, busy.clone(), at, &mut yes);
        assert_eq!(core.reserved_on(&entry_id), Some(machine));
        let latecomer = core.enqueue(
            crate::dispatcher::Waiting {
                entry_id: "late-check".into(),
                seat: crate::seat::Seat::Ordinary,
                priority: CellPriority::ReviewCheck,
                queued_at_unix_ms: at + 1,
                sequence: 1,
                horizon_unix_ms: at + 60_000,
                reserve_from_unix_ms: at + 60_000,
                pinned_interactive_compile: None,
                candidates: [(machine.into(), candidate(junior))].into(),
                warm_home: None,
                may_spill: false,
            },
            at + 1,
            &mut yes,
        );
        assert!(
            latecomer.assigned.is_empty(),
            "the protected hold blocks backfill that would consume it"
        );
        busy.memory.as_mut().unwrap().owed_bytes = 48 * GIB + senior.memory_bytes;
        let opening = core.set_room(machine, 1, 3, busy, at + 2, &mut yes);
        assert_eq!(opening.assigned.len(), 1);
        assert_eq!(opening.assigned[0].entry_id, entry_id);
        assert!(!opening.assigned[0].reserve);
    }

    #[tokio::test]
    async fn queued_review_hold_releases_placement_and_fences_a_late_join() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let mut request = crate::testing::provenance_request();
        let now = unix_time_ms();
        request.wait_horizon_unix_ms = now + 60_000;
        let physical = (request.request_id.clone(), request.attempt_id.clone());
        let subscriber = crate::coalescing::check_subscriber(&request);
        let (send, mut receive) = tokio::sync::oneshot::channel();
        crate::testing::register_coalesced(
            &pool,
            &physical,
            vec![(subscriber.clone(), send, "job")],
        );
        pool.bind_check_subscriber(subscriber, physical, "suite", "turn_end", "review");
        let (entry_id, _outcome) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let join = || {
            pool.join_figured(
                PlacementJoin {
                    entry_id: &entry_id,
                    request: &request,
                    plan: None,
                    figured: Figured {
                        memory_charges: Default::default(),
                        restart_dependent: false,
                        restart: None,
                        return_candidate: None,
                        candidates: HashMap::new(),
                        resolved: HashMap::new(),
                        excluded: Vec::new(),
                        away: Vec::new(),
                        seen: HashMap::new(),
                    },
                    refusal: None,
                    stamp: None,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    queued_at: now,
                    sequence: 0,
                    now,
                },
                || crate::seat::Seat::Ordinary.into(),
                |_| {},
            )
        };
        let JoinedPlacement::Joined(mut deliveries) = join() else {
            panic!("queue entry did not join placement");
        };
        {
            let mut placing = pool.lock_placing();
            assert!(placing.pending.contains_key(&entry_id));
            assert!(placing.core.candidates(&entry_id).is_some());
            placing
                .warm_handoffs
                .insert(request.request_id.clone(), entry_id.clone());
        }
        assert_eq!(
            pool.hold_queued_turn_end_check("review", "suite", "held".into(), async { Ok(true) })
                .await,
            Ok(true)
        );
        assert!(matches!(
            receive.try_recv(),
            Ok(Err(crate::coalescing::CoalescedWaitError::Held(_)))
        ));
        assert!(pool.queue.state_of(&entry_id).is_none());
        assert!(matches!(
            deliveries.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ));
        assert!(matches!(join(), JoinedPlacement::Withdrawn));
        let placing = pool.lock_placing();
        assert!(!placing.pending.contains_key(&entry_id));
        assert!(placing.core.candidates(&entry_id).is_none());
        assert!(!placing.warm_handoffs.contains_key(&request.request_id));
    }

    #[test]
    fn preview_shaped_request_requires_a_binding_compile_pin() {
        let request: CellRequest = serde_json::from_value(serde_json::json!({
            "requestId": "preview", "attemptId": "preview:1", "projectId": "project",
            "repository": {"kind": "colocatedPath", "projectId": "project", "repositoryId": "project", "absolutePath": "/project"},
            "baseCommit": "base", "command": "preview compile", "commandClass": "releaseBuild",
            "placementWorkClass": "devInstances", "priority": "agentInteractive",
            "waitHorizonUnixMs": 1_000, "timeoutMs": 2_000, "mutationPolicy": "pureVerdict",
            "pinnedExecutorId": "local"
        })).unwrap();
        for (kind, expected) in [
            ("preview", Some("local")),
            ("noncompile", None),
            ("warmth", None),
            ("spill", None),
            ("platform", None),
            ("named", Some(cairn_config::fleet::COLOCATED_EXECUTOR_ID)),
        ] {
            let mut request = request.clone();
            match kind {
                "noncompile" => request.command_class = CellCommandClass::Other,
                "warmth" => request.pin_basis = Some(PinBasis::Warmth),
                "spill" | "platform" | "named" => {
                    request.pinned_executor_id = None;
                    request.placement_mobility = PlacementMobility::SpillEligible;
                    if kind == "platform" {
                        request.executor = Some(ExecutorSelector {
                            os: Some("linux".into()),
                            ..Default::default()
                        });
                    } else if kind != "spill" {
                        request.executor = Some(ExecutorSelector {
                            name: Some(cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.into()),
                            ..Default::default()
                        });
                    }
                }
                _ => {}
            }
            let pool = FleetRuntime::<()>::default();
            let now = unix_time_ms();
            request.wait_horizon_unix_ms = now + 1_000;
            let figured = Figured {
                memory_charges: Default::default(),
                restart_dependent: false,
                restart: None,
                return_candidate: None,
                candidates: HashMap::new(),
                resolved: HashMap::new(),
                excluded: Vec::new(),
                away: Vec::new(),
                seen: HashMap::new(),
            };
            let (entry_id, _outcome) = pool
                .queue
                .enqueue(
                    queue::NewEntry {
                        request: request.clone(),
                        admission_kind: CellAdmissionKind::Command,
                        interactive: true,
                        execution_residency: None,
                        hosted_work: None,
                        seat: crate::seat::Seat::Ordinary,
                    },
                    now,
                )
                .unwrap();
            let joined = pool.join_figured(
                PlacementJoin {
                    entry_id: &entry_id,
                    request: &request,
                    plan: None,
                    figured,
                    refusal: None,
                    stamp: None,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    queued_at: now,
                    sequence: 0,
                    now,
                },
                || crate::seat::Seat::Ordinary.into(),
                |_| {},
            );
            assert!(matches!(joined, JoinedPlacement::Joined(_)));
            assert_eq!(
                pool.lock_placing().core.compile_pin(&entry_id),
                expected,
                "{kind}"
            );
            if kind == "named" {
                assert_eq!(
                    pinned_interactive_compile(&request, |_| vec![
                        "local".into(),
                        "another".into()
                    ]),
                    None
                );
            }
        }
    }
}

pub struct ParkedRequest {
    pub request_id: String,
    pub project_id: String,
    pub since_unix_ms: u64,
    pub holds: Vec<cairn_common::executor_protocol::RoomClosure>,
    pub waits_for: Option<String>,
}

enum KeptOff {
    Short(String),
    Behind(String),
}

fn kept_off(core: &Dispatcher, entry_id: &str, executor_id: &str, now: u64) -> Option<KeptOff> {
    let candidate = core.candidates(entry_id)?.get(executor_id)?;
    if candidate.away {
        return Some(KeptOff::Short(
            "the machine to return from its drain or update".into(),
        ));
    }
    let (_, room, left) = core.room(executor_id)?;
    if core.refusal_stands(entry_id, executor_id) {
        return Some(KeptOff::Short(
            "room the machine has not announced since it refused this request".into(),
        ));
    }
    if core.turned_away_stands(entry_id, executor_id) {
        return Some(KeptOff::Short(
            "the runner's last look to pass (a stale link or model residents' room)".into(),
        ));
    }
    if let Some(Err(short)) = core.shortfall(entry_id, executor_id, now) {
        if candidate.hosted.is_some() {
            let capacity = room.capacity();
            if let Some((never, judged)) = standing_shortfall(candidate, &capacity) {
                return Some(KeptOff::Short(standing_words(&never, judged, &capacity)));
            }
        }
        return Some(KeptOff::Short(describe_room_short(
            &short,
            &candidate.need,
            left,
        )));
    }
    core.held_off_by(entry_id, executor_id, now)
        .map(|better| KeptOff::Behind(better.to_string()))
}

impl<H> FleetRuntime<H> {
    pub fn parked_against(&self, executor_id: &str) -> Vec<ParkedRequest> {
        let now = unix_time_ms();
        let placing = self.lock_placing();
        let waiting: Vec<_> = placing
            .core
            .waiting_on(executor_id)
            .into_iter()
            .map(|(id, since)| {
                let holds = placing.core.holds_on(&id, executor_id);
                let kept = kept_off(&placing.core, &id, executor_id, now);
                (id, since, holds, kept)
            })
            .collect();
        drop(placing);
        waiting
            .into_iter()
            .filter_map(|(id, since, holds, kept)| {
                let waits_for = kept.map(|kept| match kept {
                    KeptOff::Short(short) => short,
                    KeptOff::Behind(better) => format!(
                        "{}, which it may run on and is kept for",
                        self.executor_name_for_text(&better)
                    ),
                });
                self.queue.with_entry(&id, |entry| ParkedRequest {
                    request_id: entry.request.request_id.clone(),
                    project_id: entry.request.project_id.clone(),
                    since_unix_ms: since,
                    holds,
                    waits_for,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod shared_grant_tests {
    use crate::dispatcher::shared_room::SharedBudget;
    use crate::runtime::FleetRuntime;
    use tokio::sync::mpsc;

    type Fleet = FleetRuntime<()>;
    use cairn_common::executor_protocol::ExecutorMessage;
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    fn charged_retry() -> (Fleet, u64, u64) {
        let fleet = Fleet::default().open_admission_for_test();
        let (older, current) = {
            let mut placing = fleet.lock_placing();
            let ledger = &mut placing.core.shared_memory;
            ledger
                .configure(BTreeMap::from([(
                    "host".into(),
                    BTreeSet::from(["a".into(), "b".into()]),
                )]))
                .unwrap();
            ledger.recover("host");
            ledger.refresh(
                "host",
                SharedBudget {
                    ceiling_bytes: 100,
                    unmatched_owned_bytes: 0,
                    sampled_owned_floor_bytes: 0,
                    valid_until_unix_ms: 1000,
                },
            );
            let older = ledger
                .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
                .unwrap()
                .unwrap();
            ledger.mark_granted("entry", "a", 1);
            let current = ledger
                .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
                .unwrap()
                .unwrap();
            (older, current)
        };
        (fleet, older, current)
    }

    fn ids(fleet: &Fleet) -> Vec<u64> {
        fleet
            .lock_placing()
            .core
            .shared_memory
            .obligations()
            .map(|o| o.id)
            .collect()
    }

    #[test]
    fn cancellation_before_grant_releases_only_the_current_exact_token() {
        let (fleet, older, current) = charged_retry();
        let pending = fleet.hold_shared_grant(Some(current));
        drop(pending);
        assert_eq!(ids(&fleet), [older]);
    }

    #[test]
    fn rejected_send_releases_current_but_queued_grant_retains_debt() {
        for reject in [true, false] {
            let (fleet, older, current) = charged_retry();
            let (sender, receiver) = mpsc::unbounded_channel::<()>();
            let receiver = (!reject).then_some(receiver);
            let mut pending = fleet.hold_shared_grant(Some(current));
            let sent = sender.send(()).is_ok();
            assert_eq!(sent, !reject);
            if sent {
                pending.delivered();
            }
            drop(pending);
            assert_eq!(
                ids(&fleet),
                if reject {
                    vec![older]
                } else {
                    vec![older, current]
                }
            );
            drop(receiver);
        }
    }

    #[test]
    fn headroom_release_journal_only_records_the_generation_sent_to() {
        use crate::runner_events::{RunnerEventKind, RunnerEvents};

        let (id, mut machine) = crate::testing::fleet_entry_at("m", "linux", 0, &[], 100);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        machine.sender = sender;
        machine.generation = 2;
        let connections = HashMap::from([(id, machine)]);
        let journal = RunnerEvents::default();
        super::release_headroom(&connections, "entry", "m", 1, &journal, 101);
        assert!(receiver.try_recv().is_err());
        assert!(journal.recent().is_empty());

        super::release_headroom(&connections, "entry", "m", 2, &journal, 102);
        assert!(matches!(
            receiver.try_recv().unwrap(),
            ExecutorMessage::ReleaseHeadroom { entry_id } if entry_id == "entry"
        ));
        let events = journal.recent();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, RunnerEventKind::HeadroomReleaseSent);
        assert_eq!(events[0].executor_id.as_deref(), Some("m"));
        assert_eq!(events[0].generation, Some(2));
        assert_eq!(events[0].occurred_at_ms, 102);
        assert_eq!(events[0].detail["entryId"], "entry");
    }

    #[test]
    fn requeued_designated_headroom_charge_is_not_released_by_grant_guard() {
        let (fleet, older, current) = charged_retry();
        fleet
            .lock_placing()
            .core
            .shared_memory
            .set_headroom(current, true);
        drop(fleet.hold_shared_grant(Some(current)));
        assert_eq!(ids(&fleet), [older, current]);
    }
}

#[cfg(test)]
mod room_short_tests {
    use super::describe_room_short;
    use cairn_common::executor_protocol::{
        fits, Allowance, AloneHold, AloneReason, AloneRoom, AnnouncedRoom, CompileSlots,
        MemoryRoom, Need, RoomShort,
    };
    use cairn_common::pipe_health::PipeFloorWork;

    const GIB: u64 = 1 << 30;

    fn room() -> AnnouncedRoom {
        AnnouncedRoom {
            standing: Default::default(),
            slots: CompileSlots { slots: 1, width: 8 },
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: 14,
                committed: 6,
            },
            memory: Some(MemoryRoom {
                available_bytes: 40 * GIB,
                owed_bytes: 0,
                total_bytes: 48 * GIB,
            }),
            memory_budget: Some(Allowance {
                limit: 40 * GIB,
                committed: 0,
            }),
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn compile() -> Need {
        Need {
            exclusive: false,
            stated: false,
            memory_bytes: 4 * GIB,
            budget_memory_bytes: 4 * GIB,
            cores: 8,
            charged_cores: 8,
            disk_bytes: 0,
            compile: true,
            unclassified: false,
            interactive: false,
            work: PipeFloorWork::Process,
            needs_build_volume: false,
            provisions: None,
            warm_repository_key: None,
            admission: Default::default(),
        }
    }

    fn describe(room: &AnnouncedRoom, need: &Need) -> String {
        let short = fits(room, need).unwrap_err();
        assert_eq!(short, RoomShort::Capacity);
        describe_room_short(&short, need, room)
    }

    #[test]
    fn exhausted_compile_slot_is_named_not_units() {
        let mut room = room();
        room.compiling = 1;
        assert_eq!(describe(&room, &compile()), "1 compile slot, 0 of 1 free");
    }

    #[test]
    fn short_memory_budget_alone_names_only_the_budget() {
        let mut room = room();
        room.memory_budget = Some(Allowance {
            limit: 40 * GIB,
            committed: 38 * GIB,
        });
        assert_eq!(
            describe(&room, &compile()),
            "4.0 GiB of memory budget, 2.0 GiB free"
        );
    }

    #[test]
    fn short_units_are_counted_net_of_test_cores() {
        let mut room = room();
        room.cores.committed = 12;
        room.test_cores = 3;
        assert_eq!(describe(&room, &compile()), "8 unit(s), 5 of 14 free");
    }

    #[test]
    fn a_lane_running_alone_is_named_not_a_memory_shortfall() {
        let mut room = room();
        room.alone = Some(AloneRoom {
            hold: AloneHold {
                request_id: "ab9af0a3".into(),
                reason: AloneReason::CommandSetsJobs,
            },
            charge_bytes: 0,
        });
        let need = compile();
        let short = fits(&room, &need).unwrap_err();
        assert!(matches!(short, RoomShort::Memory(_)));
        let words = describe_room_short(&short, &need, &room);
        assert_eq!(
            words,
            "its alone hold to clear (request ab9af0a3 runs alone: it sets its own build jobs, \
             which nothing priced; outside compiles, exclusive work, and background unclassified work wait; \
             interactive non-compile work can run when memory fits)"
        );
        assert!(!words.contains("of memory"));
    }
}

#[cfg(test)]
mod candidate_assembly_tests {
    #[test]
    fn solo_oom_removes_the_only_candidate_until_cargo_width_changes() {
        use super::{figure_candidate, FigureCandidate, FiguredCandidate};
        use crate::placement_facts::HardKeyFacts;
        use crate::placement_record::PlacementReplayInputs;
        use crate::process_evidence::{ProcessEvidence, SoloOomEvidence};
        use crate::testing::{fleet_entry, targeted_request};
        use cairn_common::executor_protocol::PlacementRejectionReason;

        const GIB: u64 = 1 << 30;
        let (_, machine) = fleet_entry("small", "linux", 0, &[]);
        let request = targeted_request("linux");
        let capacity_bytes = 43 * GIB / 4;
        let bound = Some(capacity_bytes);
        let mut replay = PlacementReplayInputs {
            process_evidence: ProcessEvidence {
                solo_ooms: vec![SoloOomEvidence {
                    count: 3,
                    jobs: 8,
                    capacity_bytes,
                    memory_brake: true,
                    machine_total_bytes: Some(16 * GIB),
                    bound_bytes: bound,
                    memory_budget_bytes: None,
                    victim_bytes: Some(4 * GIB),
                    tree_bytes: Some(12 * GIB),
                    process: None,
                    killed_at_unix_ms: 1,
                }],
                ..Default::default()
            },
            hard_key: HardKeyFacts {
                total_bytes: Some(16 * GIB),
                standing_bytes: None,
                memory_budget_bytes: None,
                bound_bytes: bound,
                context: "device:small".into(),
                kernel_kills: true,
                cargo_jobs: Some(8),
                memory_brake: Some(true),
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
            },
        };
        let candidate = |evidence: &PlacementReplayInputs| {
            figure_candidate(FigureCandidate {
                machine: &machine,
                request: &request,
                resolved: None,
                evidence: Some(evidence),
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                away: false,
                returns: false,
            })
        };
        let FiguredCandidate::Excluded(rejection) = candidate(&replay) else {
            panic!("the same Cargo regime is excluded before ranking");
        };
        assert!(matches!(
            rejection.reason,
            PlacementRejectionReason::RepeatSoloOom {
                count: 3,
                jobs: 8,
                ..
            }
        ));
        replay.hard_key.cargo_jobs = Some(1);
        assert!(matches!(candidate(&replay), FiguredCandidate::Candidate(_)));
    }

    use crate::candidate::{assemble_candidate, CandidateInputs};
    use crate::dispatcher::Preference;
    use crate::dispatcher::{Candidate, HardKey};
    use crate::placement_facts::{candidate_hard_key, HardKeyInputs, ProcessFit};
    use crate::resource_profiles::{
        stamp_measured_reservation, ProcessDemand, ProcessEvidence, SlotTree,
    };
    use cairn_common::executor_protocol::ProcessDemandBasis;
    use cairn_common::executor_protocol::{
        CellCommandClass, CompileSlots, MachineRole, Need, PlacementWorkClass, ResourceReservation,
        ResourceReservationSource,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use cairn_common::wire_vocabulary::CellAdmissionKind;

    #[test]
    fn raw_memory_clamp_matches_previous_resolution_cases() {
        use crate::placement_facts::{memory_fit_clamped, MemoryFit};
        const GIB: u64 = 1 << 30;
        for budget in [None, Some(16 * GIB)] {
            for (demand, floor) in [
                (Some(4 * GIB), None),
                (Some(32 * GIB), None),
                (None, Some(4 * GIB)),
                (None, Some(32 * GIB)),
                (Some(4 * GIB), Some(32 * GIB)),
                (Some(32 * GIB), Some(4 * GIB)),
                (None, None),
            ] {
                let mut old = MemoryFit::of(demand, budget);
                if let Some(floor) = floor {
                    if let MemoryFit::Exceeds(ceiling) = MemoryFit::of(Some(floor), budget) {
                        if !matches!(old, MemoryFit::Exceeds(held) if held.estimate_bytes > floor) {
                            old = MemoryFit::Exceeds(ceiling);
                        }
                    }
                }
                assert_eq!(
                    memory_fit_clamped(demand, floor, budget),
                    old.ceiling().is_some(),
                    "demand={demand:?}, floor={floor:?}, budget={budget:?}",
                );
            }
        }
    }

    #[test]
    fn hard_ordering_uses_resolved_evidence_and_machine_capacity() {
        const GIB: u64 = 1 << 30;
        for total in [None, Some(8 * GIB), Some(64 * GIB)] {
            for standing in [None, Some(2 * GIB)] {
                for bound in [None, Some(4 * GIB)] {
                    for kernel_kills in [false, true] {
                        for clamped in [false, true] {
                            let evidence = ProcessEvidence {
                                demand: Some(ProcessDemand {
                                    peak_bytes: 12 * GIB,
                                    name: Some("rustc".into()),
                                    suite: None,
                                    measured_on: None,
                                    kills_here: None,
                                    basis: ProcessDemandBasis::ClassPrior {
                                        platform: None,
                                        compiles: None,
                                    },
                                }),
                                unmeasured_compile: true,
                                ..ProcessEvidence::default()
                            };
                            let inputs = || HardKeyInputs {
                                total_bytes: total,
                                standing_bytes: standing,
                                memory_budget_bytes: Some(16 * GIB),
                                bound_bytes: bound,
                                context: "device:executor",
                                kernel_kills,
                                memory_fit_demand_bytes: clamped.then_some(32 * GIB),
                                memory_fit_floor_bytes: None,
                            };
                            let key = candidate_hard_key(Some(&evidence), inputs());
                            let expected_fit = total.and_then(|total| {
                                crate::placement_facts::judge_process_evidence(
                                    &evidence,
                                    total,
                                    standing,
                                    Some(16 * GIB),
                                    bound,
                                    "device:executor",
                                    kernel_kills,
                                )
                            });
                            assert_eq!(
                                key,
                                HardKey {
                                    deferred: matches!(expected_fit, Some(ProcessFit::Deferred(_))),
                                    unmeasured_capacity: Some(total.map(|total| {
                                        crate::placement_facts::single_process_capacity(
                                            total,
                                            standing,
                                            Some(16 * GIB),
                                            bound,
                                        )
                                    })),
                                    clamped,
                                }
                            );
                            assert_eq!(candidate_hard_key(None, inputs()), HardKey::default());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn shared_candidate_preserves_resolved_charge_and_unclassified_admission() {
        use cairn_common::executor_protocol::{
            fits, Allowance, AnnouncedRoom, MemoryRoom, RoomShort, StandingRoom,
        };

        const GIB: u64 = 1 << 30;
        let slots = CompileSlots { slots: 1, width: 8 };
        let mut room = AnnouncedRoom {
            standing: StandingRoom::default(),
            slots,
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: 8,
                committed: 8,
            },
            memory: Some(MemoryRoom {
                available_bytes: GIB,
                owed_bytes: 0,
                total_bytes: 32 * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: vec![],
            holds: vec![],
            closures: vec![],
            transient_work: None,
        };
        for (charge, kind) in [2 * GIB, 10 * GIB].into_iter().flat_map(|charge| {
            [CellAdmissionKind::Command, CellAdmissionKind::Residency].map(|kind| (charge, kind))
        }) {
            let reservation = ResourceReservation {
                memory_bytes: charge,
                concurrency_units: 2,
                source: ResourceReservationSource::Unmeasured,
                ..ResourceReservation::default()
            };
            for class in [CellCommandClass::Other, CellCommandClass::CargoTest] {
                let candidate = assemble_candidate(CandidateInputs {
                    reservation: &reservation,
                    command_class: class,
                    admission_kind: kind,
                    interactive: true,
                    work: PipeFloorWork::Process,
                    needs_build_volume: true,
                    provisions: None,
                    slots,
                    warm: false,
                    key: HardKey::default(),
                    away: false,
                    executor_id: "machine",
                    os: "linux",
                    scratch_holder_executor_id: None,
                    publication: false,
                    work_class: PlacementWorkClass::ReviewChecks,
                    machine_role: MachineRole::General,
                    idle_fallback: Default::default(),
                    hosted: None,
                });
                let expected = Need::of(
                    &reservation,
                    class,
                    kind,
                    true,
                    PipeFloorWork::Process,
                    true,
                    None,
                    slots,
                );
                assert_eq!(candidate.need, expected);
                assert_eq!(candidate.need.budget_memory_bytes, charge);
                assert_eq!(
                    candidate.need.unclassified,
                    class == CellCommandClass::Other && kind == CellAdmissionKind::Command
                );
                if candidate.need.unclassified {
                    room.compiling = 0;
                    assert_eq!(fits(&room, &candidate.need), Ok(()));
                    room.compiling = 1;
                    assert!(matches!(
                        fits(&room, &candidate.need),
                        Err(RoomShort::Memory(_))
                    ));
                }
            }
        }
    }

    #[test]
    fn shared_candidate_matches_production_fields_after_measured_stamp() {
        const GIB: u64 = 1 << 30;
        for (budget, width, expected_peak) in [
            (Some(24 * GIB), 8, 24 * GIB),
            (Some(100 * GIB), 10, 30 * GIB),
        ] {
            let evidence = ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 23 * GIB,
                    name: Some("rustc".into()),
                    suite: None,
                    measured_on: None,
                    kills_here: None,
                    basis: ProcessDemandBasis::ThisPlatform,
                }),
                slot_tree: Some(SlotTree {
                    jobs: 10,
                    tree_bytes: 30 * GIB,
                }),
                ..ProcessEvidence::default()
            };
            let encoded = serde_json::to_vec(&evidence).unwrap();
            let decoded: ProcessEvidence = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(decoded, evidence);
            let mut reservation = ResourceReservation {
                memory_bytes: 4 * GIB,
                disk_growth_bytes: GIB,
                concurrency_units: 2,
                source: ResourceReservationSource::Declared,
                ..ResourceReservation::default()
            };
            stamp_measured_reservation(&mut reservation, &decoded, budget, width);
            assert_eq!(reservation.measured_peak_bytes, Some(expected_peak));
            let slots = CompileSlots { slots: 1, width };
            for (publication, class, role, role_affinity) in [
                (
                    true,
                    PlacementWorkClass::Services,
                    MachineRole::PublishOnly,
                    true,
                ),
                (
                    true,
                    PlacementWorkClass::Services,
                    MachineRole::ServicesOnly,
                    false,
                ),
                (
                    false,
                    PlacementWorkClass::Services,
                    MachineRole::ServicesOnly,
                    true,
                ),
            ] {
                for (warm, away, holder) in [
                    (false, false, None),
                    (true, true, Some("machine")),
                    (true, false, Some("other")),
                ] {
                    let key = HardKey {
                        deferred: away,
                        unmeasured_capacity: Some(budget),
                        clamped: !warm,
                    };
                    let actual = assemble_candidate(CandidateInputs {
                        reservation: &reservation,
                        command_class: CellCommandClass::CargoTest,
                        admission_kind: CellAdmissionKind::Command,
                        interactive: true,
                        work: PipeFloorWork::Process,
                        needs_build_volume: true,
                        provisions: Some("project"),
                        slots,
                        warm,
                        key,
                        away,
                        executor_id: "machine",
                        os: "linux",
                        scratch_holder_executor_id: holder,
                        publication,
                        work_class: class,
                        machine_role: role,
                        idle_fallback: Default::default(),
                        hosted: None,
                    });
                    let expected = Candidate {
                        need: Need::of(
                            &reservation,
                            CellCommandClass::CargoTest,
                            CellAdmissionKind::Command,
                            true,
                            PipeFloorWork::Process,
                            true,
                            Some("project"),
                            slots,
                        ),
                        os: "linux".to_string(),
                        warm,
                        preference: Preference {
                            restart_demoted: false,
                            role_affinity,
                            scratch_holder: holder == Some("machine"),
                        },
                        key,
                        away,
                        idle_fallback: Default::default(),
                        hosted: None,
                    };
                    let Candidate {
                        need,
                        os,
                        warm,
                        preference,
                        key,
                        away,
                        idle_fallback,
                        hosted,
                    } = actual;
                    assert_eq!(os, expected.os);
                    assert_eq!(idle_fallback, expected.idle_fallback);
                    assert_eq!(hosted, expected.hosted);
                    assert_eq!(need, expected.need);
                    assert_eq!(warm, expected.warm);
                    assert_eq!(preference, expected.preference);
                    assert_eq!(key, expected.key);
                    assert_eq!(away, expected.away);
                    assert_eq!(need.budget_memory_bytes, expected_peak);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "dispatcher_properties.rs"]
mod dispatcher_properties;

#[cfg(test)]
mod parked_tests {
    use super::*;
    use crate::dispatcher::{Candidate, Waiting};
    use crate::eligibility::{admission_kind, pipe_floor_work};
    use crate::seat::Seat;
    use cairn_common::executor_protocol::{
        Allowance, AloneHold, AloneReason, AloneRoom, CellCommandClass, ExecutorSelector,
        MemoryRoom, OwnerDeathPolicy, ResidencyAcquireRequest, ResidencyFootprint, ResidencyHolder,
        ResourceReservation,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};

    const GIB: u64 = 1 << 30;
    const MIB: u64 = 1 << 20;
    const NOW: u64 = 1_000;
    const SLOTS: CompileSlots = CompileSlots { slots: 4, width: 8 };

    fn bbs() -> AnnouncedRoom {
        AnnouncedRoom {
            standing: Default::default(),
            slots: SLOTS,
            compiling: 1,
            test_cores: 0,
            cores: Allowance {
                limit: 32,
                committed: 10,
            },
            memory: Some(MemoryRoom {
                available_bytes: 31 * GIB,
                owed_bytes: 19 * GIB,
                total_bytes: 62 * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: Some(AloneRoom {
                hold: AloneHold {
                    request_id: "slot-872".into(),
                    reason: AloneReason::CallerStated,
                },
                charge_bytes: 31 * GIB,
            }),
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn acquisition() -> CellRequest {
        crate::residency_store::residency_placement_request(&ResidencyAcquireRequest {
            dev_setup_memory_bytes: 0,
            dev_home_actor: None,
            explicit_executor_name: None,
            holder: ResidencyHolder::Job {
                job_id: "a00cc6c2".into(),
            },
            repository: RepositoryLocator::ManagedObjects {
                project_id: "p".into(),
                repository_id: "p".into(),
                object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
            },
            executor: Some(ExecutorSelector {
                name: Some("bbs".into()),
                ..ExecutorSelector::default()
            }),
            owner_ref: None,
            selector: None,
            initial_base_commit: "abc".into(),
            footprint: ResidencyFootprint {
                memory_bytes: 64 * MIB,
                disk_growth_bytes: GIB,
            },
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 30_000,
            },
            priority: CellPriority::AgentInteractive,
            wait_horizon_unix_ms: NOW + 600_000,
            waiting_since_unix_ms: NOW,
        })
    }

    fn need_of(request: &CellRequest, kind: CellAdmissionKind) -> Need {
        Need::of(
            &request.resource_reservation,
            request.command_class,
            kind,
            true,
            pipe_floor_work(request),
            false,
            None,
            SLOTS,
        )
    }

    fn waiting(entry_id: &str, need: Need, priority: CellPriority, sequence: u64) -> Waiting {
        Waiting {
            entry_id: entry_id.into(),
            seat: Seat::Ordinary,
            priority,
            queued_at_unix_ms: NOW,
            sequence,
            horizon_unix_ms: NOW + 600_000,
            reserve_from_unix_ms: NOW + 600_000,
            pinned_interactive_compile: None,
            candidates: [(
                "bbs".to_string(),
                Candidate {
                    need,
                    os: String::new(),
                    warm: false,
                    preference: Default::default(),
                    key: Default::default(),
                    away: false,
                    idle_fallback: Default::default(),
                    hosted: None,
                },
            )]
            .into(),
            warm_home: None,
            may_spill: false,
        }
    }

    fn offered(effects: &Effects) -> Vec<&str> {
        effects
            .assigned
            .iter()
            .map(|assignment| assignment.entry_id.as_str())
            .collect()
    }

    #[test]
    fn a_job_acquisition_named_onto_a_machine_is_offered_beside_a_lane_running_alone() {
        let mut yes = |_: &str, _: &str| true;
        let mut d = Dispatcher::default();
        d.attach("bbs", 1);
        d.set_room("bbs", 1, 1, bbs(), NOW, &mut yes);

        let other = Need::of(
            &ResourceReservation {
                concurrency_units: 1,
                memory_bytes: GIB,
                ..ResourceReservation::default()
            },
            CellCommandClass::Vitest,
            CellAdmissionKind::Command,
            false,
            PipeFloorWork::Process,
            false,
            None,
            SLOTS,
        );
        let placed = d.enqueue(
            waiting("other", other, CellPriority::ReviewCheck, 0),
            NOW,
            &mut yes,
        );
        assert_eq!(offered(&placed), ["other"], "other work keeps placing");

        let request = acquisition();
        assert_eq!(request.resource_reservation.concurrency_units, 0);
        assert_eq!(
            request.executor.as_ref().and_then(|s| s.name.as_deref()),
            Some("bbs")
        );

        let unclassified = need_of(&request, CellAdmissionKind::Command);
        assert!(unclassified.unclassified);
        let held = d.enqueue(
            waiting(
                "older",
                unclassified.clone(),
                CellPriority::AgentInteractive,
                1,
            ),
            NOW,
            &mut yes,
        );
        assert!(offered(&held).is_empty());
        match kept_off(&d, "older", "bbs", NOW) {
            Some(KeptOff::Short(words)) => {
                assert!(words.starts_with("its alone hold to clear"), "{words}")
            }
            _ => panic!("the parked list must name what holds it"),
        }
        let Some(Err(short)) = d.shortfall("older", "bbs", NOW) else {
            panic!("the lone lane holds it");
        };
        assert_eq!(
            room_short_reason(&short, &unclassified),
            None,
            "no memory inequality is recorded for a hold"
        );

        let need = need_of(&request, admission_kind(&request));
        assert!(!need.unclassified, "an acquisition runs no command");
        let joined = d.enqueue(
            waiting("acquire", need, CellPriority::AgentInteractive, 2),
            NOW,
            &mut yes,
        );
        assert_eq!(offered(&joined), ["acquire"], "offered at once");
        assert!(d.stranded(NOW).is_empty());
    }
}
