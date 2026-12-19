//! Whether a merge-queue lane's machines have room for a batch (tenet 1547),
//! asked without placing anything, and the wake that says when to ask again.
//!
//! The merge-queue coordinator asks before it seals a batch, so it never
//! files one that would only wait. Each lane arrives as the wire its driver
//! would submit, and is prepared, batched and planned by the functions its
//! execution uses, then figured by placement (role, peer protocol, the
//! project's own rejections and setup requirements, the lane's selector,
//! learned pricing, and the batch's stated admission over it). The needs it
//! prices on each machine are packed against what that machine last
//! announced, holding no lease: a batch filed on a `true` still waits in
//! placement like any lane, ahead of all other work.

use super::{CellOutcome, Fleet};
use crate::execution::wire::CheckBatchWire;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{fits, AloneReason, AnnouncedRoom, Need};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::watch;

/// A counter that moves whenever merge-queue room may have changed: a room
/// announced, a machine attached or gone, a merge-queue lane settled.
#[derive(Clone)]
pub(crate) struct MergeQueueRoomChanges(Arc<watch::Sender<u64>>);

impl Default for MergeQueueRoomChanges {
    fn default() -> Self {
        Self(Arc::new(watch::channel(0).0))
    }
}

impl MergeQueueRoomChanges {
    pub(crate) fn bump(&self) {
        self.0.send_modify(|count| *count = count.wrapping_add(1));
    }
}

/// One machine a probe may count: its room once its running work ends, the
/// need placement prices each demand at there (`None` where placement would
/// not offer it), and whether it runs compile work outside the batch.
pub(crate) struct ProbeHost {
    pub(crate) room: AnnouncedRoom,
    pub(crate) needs: Vec<Option<Need>>,
    pub(crate) compiling_now: bool,
}

const MAX_SEARCH_NODES: usize = 100_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SearchOutcome {
    Found,
    NotFound,
    Exhausted,
}

#[derive(PartialEq, Eq, Hash)]
struct RoomKey {
    compiling: u32,
    cores_committed: u64,
    memory_owed: Option<u64>,
    memory_budget_committed: Option<u64>,
    disk_budget_committed: Option<u64>,
    disk_reserved: Option<u64>,
    alone: Option<(u8, Option<u64>)>,
    transient_work: Option<u32>,
}

impl RoomKey {
    fn of(room: &AnnouncedRoom) -> Self {
        Self {
            compiling: room.compiling,
            cores_committed: room.cores.committed,
            memory_owed: room.memory.map(|m| m.owed_bytes),
            memory_budget_committed: room.memory_budget.map(|b| b.committed),
            disk_budget_committed: room.disk_budget.map(|b| b.committed),
            disk_reserved: room.disk.as_ref().map(|d| d.reserved_bytes),
            alone: room.alone.as_ref().map(|a| {
                let reason = match a.hold.reason {
                    AloneReason::CommandSetsJobs => 0,
                    AloneReason::CallerStated => 1,
                    AloneReason::IdleMemoryFallback => 2,
                };
                (reason, a.hold.group)
            }),
            transient_work: room.transient_work,
        }
    }
}

#[derive(PartialEq, Eq, Hash)]
struct StateKey {
    groups: Vec<(u16, u16)>,
    rooms: Vec<RoomKey>,
}

struct GroupSummary {
    group: usize,
    eligible_hosts: Vec<usize>,
    eligible_mask: u64,
    bounded: bool,
    min_mem: u64,
    min_mem_budget: u64,
    min_disk_budget: u64,
    min_cores: u64,
    all_compile: bool,
    all_exclusive: bool,
    exclusive_group: Option<Option<u64>>,
    max_slack: u32,
    has_exclusive: bool,
    any_compile: bool,
    max_mem: u64,
    max_cores: u32,
}

fn host_need(host: &ProbeHost, demand: usize) -> Option<&Need> {
    host.needs.get(demand).and_then(Option::as_ref)
}

fn is_bounded_need(need: &Need) -> bool {
    need.admission.is_ordinary() && !(need.interactive && !need.compile && !need.stated)
}

struct PoolSearch<'a> {
    active: &'a [&'a ProbeHost],
    group_rep: &'a [usize],
    failed: HashSet<StateKey>,
    nodes: usize,
}

impl<'a> PoolSearch<'a> {
    fn summarize_groups(
        &self,
        rooms: &[AnnouncedRoom],
        remaining: &[u16],
        min_host: &[usize],
    ) -> Option<Vec<GroupSummary>> {
        let track_masks = self.active.len() <= u64::BITS as usize;
        let mut summaries = Vec::new();
        for (group, &count) in remaining.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let rep = self.group_rep[group];
            let mut eligible_hosts = Vec::new();
            let mut eligible_mask = 0u64;
            let mut bounded = true;
            let mut min_mem = u64::MAX;
            let mut min_mem_budget = u64::MAX;
            let mut min_disk_budget = u64::MAX;
            let mut min_cores = u64::MAX;
            let mut all_compile = true;
            let mut all_exclusive = true;
            let mut exclusive_group: Option<Option<u64>> = None;
            let mut exclusive_group_consistent = true;
            let mut max_slack = 0u32;
            let mut has_exclusive = false;
            let mut any_compile = false;
            let mut max_mem = 0u64;
            let mut max_cores = 0u32;

            for host_idx in min_host[group]..self.active.len() {
                let Some(need) = host_need(self.active[host_idx], rep) else {
                    continue;
                };
                if fits(&rooms[host_idx], need).is_err() {
                    continue;
                }
                eligible_hosts.push(host_idx);
                if track_masks {
                    eligible_mask |= 1u64 << host_idx;
                }
                if !is_bounded_need(need) {
                    bounded = false;
                } else {
                    min_mem = min_mem.min(need.memory_bytes);
                    min_mem_budget = min_mem_budget.min(need.budget_memory_bytes);
                    min_disk_budget = min_disk_budget.min(need.disk_bytes);
                    min_cores = min_cores.min(u64::from(need.cores.min(need.charged_cores)));
                }
                all_compile &= need.compile;
                all_exclusive &= need.exclusive;
                if need.exclusive {
                    match exclusive_group {
                        None => exclusive_group = Some(need.companion_group),
                        Some(existing) if existing != need.companion_group => {
                            exclusive_group_consistent = false;
                        }
                        Some(_) => {}
                    }
                }
                max_slack = max_slack.max(need.cores.saturating_sub(need.charged_cores));
                has_exclusive |= need.exclusive;
                any_compile |= need.compile;
                max_mem = max_mem.max(need.memory_bytes.max(need.budget_memory_bytes));
                max_cores = max_cores.max(need.cores);
            }

            if eligible_hosts.is_empty() {
                return None;
            }
            summaries.push(GroupSummary {
                group,
                eligible_hosts,
                eligible_mask,
                bounded,
                min_mem,
                min_mem_budget,
                min_disk_budget,
                min_cores,
                all_compile,
                all_exclusive,
                exclusive_group: if all_exclusive && exclusive_group_consistent {
                    exclusive_group
                } else {
                    None
                },
                max_slack,
                has_exclusive,
                any_compile,
                max_mem,
                max_cores,
            });
        }
        Some(summaries)
    }

    fn aggregate_bounds_hold(
        &self,
        rooms: &[AnnouncedRoom],
        remaining: &[u16],
        summaries: &[GroupSummary],
    ) -> bool {
        if self.active.len() > u64::BITS as usize {
            return true;
        }
        let mut masks = Vec::with_capacity(summaries.len() + 1);
        let mut union_mask = 0u64;
        for summary in summaries {
            union_mask |= summary.eligible_mask;
            if !masks.contains(&summary.eligible_mask) {
                masks.push(summary.eligible_mask);
            }
        }
        if !masks.contains(&union_mask) {
            masks.push(union_mask);
        }

        for mask in masks {
            let mut all_have_mem = true;
            let mut supply_mem = 0u64;
            let mut all_have_mem_budget = true;
            let mut supply_mem_budget = 0u64;
            let mut all_have_disk_budget = true;
            let mut supply_disk_budget = 0u64;
            let mut supply_cores = 0u64;
            let mut supply_compile_slots = 0u64;
            let mut empty_alone_hosts = 0u64;
            let mut present_alone_groups: Vec<u64> = Vec::new();

            for (host_idx, room) in rooms.iter().enumerate() {
                if (mask & (1u64 << host_idx)) == 0 {
                    continue;
                }
                match room.memory {
                    Some(memory) => supply_mem = supply_mem.saturating_add(memory.free_bytes()),
                    None => all_have_mem = false,
                }
                match room.memory_budget {
                    Some(budget) => {
                        supply_mem_budget = supply_mem_budget
                            .saturating_add(budget.limit.saturating_sub(budget.committed));
                    }
                    None => all_have_mem_budget = false,
                }
                match room.disk_budget {
                    Some(budget) => {
                        supply_disk_budget = supply_disk_budget
                            .saturating_add(budget.limit.saturating_sub(budget.committed));
                    }
                    None => all_have_disk_budget = false,
                }
                let effective_committed = room
                    .cores
                    .committed
                    .saturating_sub(u64::from(room.test_cores));
                supply_cores =
                    supply_cores.saturating_add(room.cores.limit.saturating_sub(effective_committed));
                supply_compile_slots =
                    supply_compile_slots.saturating_add(u64::from(room.free_slots()));
                match &room.alone {
                    None => empty_alone_hosts += 1,
                    Some(alone) => {
                        if let Some(cg) = alone.hold.group {
                            if !present_alone_groups.contains(&cg) {
                                present_alone_groups.push(cg);
                            }
                        }
                    }
                }
            }

            let mut req_mem = 0u64;
            let mut req_mem_budget = 0u64;
            let mut req_disk_budget = 0u64;
            let mut req_cores = 0u64;
            let mut req_compile_slots = 0u64;
            let mut needed_alone_hosts = 0u64;
            let mut new_companion_groups: Vec<u64> = Vec::new();

            for summary in summaries {
                if (summary.eligible_mask & !mask) != 0 {
                    continue;
                }
                let count = u64::from(remaining[summary.group]);
                if summary.bounded {
                    req_mem = req_mem.saturating_add(summary.min_mem.saturating_mul(count));
                    req_mem_budget = req_mem_budget
                        .saturating_add(summary.min_mem_budget.saturating_mul(count));
                    req_disk_budget = req_disk_budget
                        .saturating_add(summary.min_disk_budget.saturating_mul(count));
                    req_cores = req_cores.saturating_add(summary.min_cores.saturating_mul(count));
                    if summary.all_compile {
                        req_compile_slots = req_compile_slots.saturating_add(count);
                    }
                }
                if summary.all_exclusive {
                    match summary.exclusive_group {
                        Some(None) => {
                            needed_alone_hosts = needed_alone_hosts.saturating_add(count);
                        }
                        Some(Some(cg)) => {
                            if !present_alone_groups.contains(&cg)
                                && !new_companion_groups.contains(&cg)
                            {
                                new_companion_groups.push(cg);
                                needed_alone_hosts = needed_alone_hosts.saturating_add(1);
                            }
                        }
                        None => {}
                    }
                }
            }

            if (all_have_mem && req_mem > supply_mem)
                || (all_have_mem_budget && req_mem_budget > supply_mem_budget)
                || (all_have_disk_budget && req_disk_budget > supply_disk_budget)
                || req_cores > supply_cores
                || req_compile_slots > supply_compile_slots
                || needed_alone_hosts > empty_alone_hosts
            {
                return false;
            }
        }
        true
    }

    fn pick_group(&self, summaries: &[GroupSummary]) -> usize {
        let mut slack_host_mask = 0u64;
        let mut has_any_slack = false;
        for summary in summaries {
            if summary.max_slack > 0 {
                has_any_slack = true;
                slack_host_mask |= summary.eligible_mask;
            }
        }
        let track_masks = self.active.len() <= u64::BITS as usize;
        if let Some(idx) = summaries.iter().position(|summary| {
            summary.eligible_hosts.len() == 1
                && (!has_any_slack
                    || (track_masks && (summary.eligible_mask & slack_host_mask) == 0))
        }) {
            return idx;
        }
        let priority_key = |summary: &GroupSummary| {
            (
                std::cmp::Reverse(summary.max_slack),
                summary.eligible_hosts.len(),
                std::cmp::Reverse(summary.has_exclusive),
                std::cmp::Reverse(summary.any_compile),
                std::cmp::Reverse(summary.max_mem),
                std::cmp::Reverse(summary.max_cores),
            )
        };
        summaries
            .iter()
            .enumerate()
            .min_by_key(|(_, summary)| priority_key(summary))
            .map(|(idx, _)| idx)
            .unwrap_or(0)
    }

    fn is_symmetric_host(
        &self,
        rooms: &[AnnouncedRoom],
        remaining: &[u16],
        min_host: &[usize],
        prev: usize,
        host: usize,
    ) -> bool {
        if prev >= host || rooms[prev] != rooms[host] {
            return false;
        }
        for (group, &count) in remaining.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let prev_allowed = prev >= min_host[group];
            let host_allowed = host >= min_host[group];
            if prev_allowed != host_allowed {
                return false;
            }
            if prev_allowed
                && host_need(self.active[prev], self.group_rep[group])
                    != host_need(self.active[host], self.group_rep[group])
            {
                return false;
            }
        }
        true
    }

    fn state_key(&self, rooms: &[AnnouncedRoom], remaining: &[u16], min_host: &[usize]) -> StateKey {
        let groups = remaining
            .iter()
            .enumerate()
            .map(|(group, &count)| {
                let bound = if count > 0 {
                    u16::try_from(min_host[group]).unwrap_or(u16::MAX)
                } else {
                    0
                };
                (count, bound)
            })
            .collect();
        let rooms = rooms.iter().map(RoomKey::of).collect();
        StateKey { groups, rooms }
    }

    fn search(
        &mut self,
        rooms: &mut [AnnouncedRoom],
        remaining: &mut [u16],
        min_host: &mut [usize],
    ) -> SearchOutcome {
        let Some(summaries) = self.summarize_groups(rooms, remaining, min_host) else {
            return SearchOutcome::NotFound;
        };
        if summaries.is_empty() {
            return SearchOutcome::Found;
        }
        if !self.aggregate_bounds_hold(rooms, remaining, &summaries) {
            return SearchOutcome::NotFound;
        }

        let picked_idx = self.pick_group(&summaries);
        let picked = &summaries[picked_idx];
        let group = picked.group;
        let rep = self.group_rep[group];
        let branching = picked.eligible_hosts.len() > 1;

        let key = if branching {
            let key = self.state_key(rooms, remaining, min_host);
            if self.failed.contains(&key) {
                return SearchOutcome::NotFound;
            }
            Some(key)
        } else {
            None
        };

        self.nodes += 1;
        if self.nodes > MAX_SEARCH_NODES {
            return SearchOutcome::Exhausted;
        }

        let mut candidates = picked.eligible_hosts.clone();
        if candidates.len() > 1 {
            candidates.sort_by_key(|&host_idx| {
                let room = &rooms[host_idx];
                let need = host_need(self.active[host_idx], rep);
                let same_alone = match (&room.alone, need.and_then(|n| n.companion_group)) {
                    (Some(alone), Some(cg)) if alone.hold.group == Some(cg) => 0u8,
                    _ => 1u8,
                };
                let free_mem = room.memory.map_or(u64::MAX, |m| m.free_bytes());
                let free_cores = room.cores.limit.saturating_sub(room.cores.committed);
                (same_alone, free_mem, free_cores, host_idx)
            });
        }

        let mut tried: Vec<usize> = Vec::with_capacity(candidates.len());
        for host_idx in candidates {
            if tried
                .iter()
                .any(|&prev| self.is_symmetric_host(rooms, remaining, min_host, prev, host_idx))
            {
                continue;
            }
            let Some(need) = host_need(self.active[host_idx], rep) else {
                continue;
            };
            let next_room = rooms[host_idx].admitting(need);
            let saved_room = std::mem::replace(&mut rooms[host_idx], next_room);
            let saved_min = min_host[group];
            min_host[group] = host_idx;
            remaining[group] -= 1;

            let outcome = self.search(rooms, remaining, min_host);

            remaining[group] += 1;
            min_host[group] = saved_min;
            rooms[host_idx] = saved_room;

            match outcome {
                SearchOutcome::Found => return SearchOutcome::Found,
                SearchOutcome::Exhausted => return SearchOutcome::Exhausted,
                SearchOutcome::NotFound => tried.push(host_idx),
            }
        }

        if let Some(key) = key {
            self.failed.insert(key);
        }
        SearchOutcome::NotFound
    }
}

/// Whether all `demands` fit at once: several on one machine, each judged
/// against the room the ones before it left, or spread across machines.
/// With `batch_isolation`, a machine already compiling other work does not
/// count, since a batch-isolated lane would wait for it.
pub(crate) fn pool_fits(hosts: &[ProbeHost], demands: usize, batch_isolation: bool) -> bool {
    if demands == 0 {
        return true;
    }
    let active: Vec<&ProbeHost> = hosts
        .iter()
        .filter(|host| !(batch_isolation && host.compiling_now))
        .collect();
    if active.is_empty() {
        return false;
    }

    let mut group_rep: Vec<usize> = Vec::new();
    let mut remaining: Vec<u16> = Vec::new();
    for demand in 0..demands {
        let existing = group_rep.iter().position(|&rep| {
            active
                .iter()
                .all(|host| host_need(host, rep) == host_need(host, demand))
        });
        match existing {
            Some(group) => remaining[group] += 1,
            None => {
                group_rep.push(demand);
                remaining.push(1);
            }
        }
    }

    let mut rooms: Vec<AnnouncedRoom> = active.iter().map(|host| host.room.clone()).collect();
    let mut min_host = vec![0usize; group_rep.len()];
    let mut solver = PoolSearch {
        active: &active,
        group_rep: &group_rep,
        failed: HashSet::new(),
        nodes: 0,
    };
    match solver.search(&mut rooms, &mut remaining, &mut min_host) {
        SearchOutcome::Found => true,
        SearchOutcome::NotFound => false,
        SearchOutcome::Exhausted => {
            log::warn!(
                "merge-queue pool_fits search hit node budget ({MAX_SEARCH_NODES}) for {demands} demands across {} active hosts; deferring exact fit to placement",
                active.len()
            );
            true
        }
    }
}

impl Fleet {
    /// Changes whenever merge-queue room may have: wait on it, then ask
    /// readiness again.
    pub fn merge_queue_room_changes(&self) -> watch::Receiver<u64> {
        self.merge_queue_room.0.subscribe()
    }

    pub(crate) fn note_merge_queue_room_changed(&self) {
        self.merge_queue_room.bump();
    }

    /// The need placement would price each of `lanes` at, on every machine it
    /// would offer that lane, by executor id. Each lane is prepared, batched
    /// and planned exactly as its execution is, and nothing is queued.
    pub(crate) async fn merge_queue_lane_needs(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
    ) -> Result<Vec<HashMap<String, Need>>, String> {
        let mut priced = Vec::with_capacity(lanes.len());
        for CheckBatchWire { mut request, items } in lanes {
            let [item] = <[_; 1]>::try_from(items)
                .map_err(|_| "a merge-queue lane runs exactly one suite".to_string())?;
            let batch =
                cairn_fleet::check_declaration::verdict_process_batch(&request, item.process, None);
            let prepared =
                Box::pin(self.prepare_request(orch.residency_ports().as_ref(), &mut request))
                    .await
                    .map_err(|outcome| match outcome {
                        CellOutcome::Unavailable { diagnostic, .. } => diagnostic,
                        other => format!("{other:?}"),
                    })?;
            let plan = prepared.plan(&mut request, Some(&batch))?;
            let figured = self
                .figure(&request, Some(&plan), false, None, None, None)
                .await;
            priced.push(
                // A machine away for now (drained, or installing an update)
                // stays a candidate so its work is worth waiting for, but
                // dispatch offers it nothing until it returns.
                figured
                    .candidates
                    .into_iter()
                    .filter(|(_, candidate)| !candidate.away)
                    .map(|(executor_id, candidate)| (executor_id, candidate.need))
                    .collect(),
            );
        }
        Ok(priced)
    }

    /// Whether placement could run every one of `lanes` at once, by what each
    /// machine last announced, judged against its room once its running work
    /// ends. Only machines placement would offer a lane count, at the need it
    /// prices there ([`Self::merge_queue_lane_needs`]).
    pub(crate) async fn merge_queue_ready_for(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
        batch_isolation: bool,
    ) -> Result<bool, String> {
        let demands = lanes.len();
        let priced = self.merge_queue_lane_needs(orch, lanes).await?;
        let mut executors: Vec<&String> = priced.iter().flat_map(HashMap::keys).collect();
        executors.sort();
        executors.dedup();
        // WHY: Transport ingest takes `ConnectionTable` then `PlacementState`;
        // drop `placing` before packing so readiness search never blocks transport.
        let host_rooms: Vec<(&String, AnnouncedRoom, bool)> = {
            let placing = self.lock_placing();
            executors
                .into_iter()
                .filter_map(|executor_id| {
                    let (_, room, _) = placing.core.room(executor_id)?;
                    Some((
                        executor_id,
                        room.capacity(),
                        room.compiling > 0 || room.alone.is_some(),
                    ))
                })
                .collect()
        };
        let hosts: Vec<ProbeHost> = host_rooms
            .into_iter()
            .map(|(executor_id, room, compiling_now)| ProbeHost {
                room,
                compiling_now,
                needs: priced
                    .iter()
                    .map(|needs| needs.get(executor_id).cloned())
                    .collect(),
            })
            .collect();
        Ok(pool_fits(&hosts, demands, batch_isolation))
    }
}

#[cfg(test)]
impl Fleet {
    /// Announce `memory_gib` of free and total memory on the attached
    /// machine `id`.
    pub(crate) fn announce_memory_for_test(&self, id: &str, memory_gib: u64) {
        const GIB: u64 = 1 << 30;
        let generation = self
            .lock_connections()
            .get(id)
            .expect("the machine is attached")
            .generation;
        self.announce_room_with_memory_for_test(
            id,
            generation,
            Some((memory_gib * GIB, memory_gib * GIB)),
        );
    }

    /// Whether preparation has recorded anything about `project_id`: its
    /// known requirements, and that it populates its worktree.
    pub(crate) fn recorded_preparation_for_test(&self, project_id: &str) -> (bool, bool) {
        (
            self.known_project_requirements
                .lock()
                .unwrap()
                .contains_key(project_id),
            self.colocated_population_projects
                .lock()
                .unwrap()
                .contains(project_id),
        )
    }

    /// Teach placement, with confidence, that `identity` peaks at
    /// `peak_bytes` on the attached machine `id`.
    pub(crate) async fn seed_learned_peak_for_test(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        id: &str,
        identity: &cairn_common::executor_protocol::CommandResourceIdentity,
        peak_bytes: u64,
    ) {
        let context = {
            let connections = self.lock_connections();
            let entry = connections.get(id).expect("the machine is attached");
            cairn_fleet::reservation_plan::ReservationPlan::context_for(
                &entry.identity.device_id,
                &entry.identity.executor_id,
                &entry.advertisement.capabilities,
            )
        };
        super::resource_profiles::seed_memory_profile_for_test(db, identity, &context, peak_bytes)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        Allowance, CompileSlots, MemoryRoom, ResourceReservation, StandingRoom,
    };

    const GIB: u64 = 1 << 30;

    fn room(memory_gib: u64, cores: u64) -> AnnouncedRoom {
        AnnouncedRoom {
            standing: StandingRoom::default(),
            slots: CompileSlots { slots: 4, width: 8 },
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: cores,
                committed: 0,
            },
            memory: Some(MemoryRoom {
                available_bytes: memory_gib * GIB,
                owed_bytes: 0,
                total_bytes: memory_gib * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn need(memory_gib: u64, group: Option<u64>) -> Need {
        let reservation = ResourceReservation {
            memory_bytes: memory_gib * GIB,
            concurrency_units: 8,
            stated: group.map(|group| cairn_common::executor_protocol::StatedReservation {
                floor_bytes: None,
                exclusive: true,
                companion_group: Some(group),
            }),
            ..ResourceReservation::default()
        };
        Need::of(
            &reservation,
            cairn_common::executor_protocol::CellCommandClass::CargoTest,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            cairn_common::pipe_health::PipeFloorWork::Process,
            false,
            None,
            CompileSlots { slots: 4, width: 8 },
        )
    }

    /// A machine of `memory_gib` that placement offers each of `needs` where
    /// `takes` says so.
    fn host(memory_gib: u64, needs: &[Need], takes: &[bool], compiling_now: bool) -> ProbeHost {
        ProbeHost {
            room: room(memory_gib, 64),
            needs: needs
                .iter()
                .zip(takes)
                .map(|(need, takes)| takes.then(|| need.clone()))
                .collect(),
            compiling_now,
        }
    }

    /// rust-tests (~21 GiB) and rust-lint (~14 GiB) fit one 105 GiB host
    /// together, or two smaller hosts apart, and not one host too small for
    /// both.
    #[test]
    fn both_suites_fit_on_one_host_or_across_two() {
        let needs = [need(21, None), need(14, None)];
        let both = [true, true];
        assert!(pool_fits(&[host(105, &needs, &both, false)], 2, false));
        assert!(pool_fits(
            &[
                host(24, &needs, &both, false),
                host(24, &needs, &both, false)
            ],
            2,
            false
        ));
        assert!(!pool_fits(&[host(30, &needs, &both, false)], 2, false));
    }

    /// A demand counts only machines placement would offer it: with no
    /// machine taking the macOS suite, the batch is not ready, while the
    /// Linux suites alone are.
    #[test]
    fn a_demand_counts_only_machines_placement_offers_it() {
        let needs = [need(21, None), need(14, None), need(8, None)];
        let linux = host(105, &needs, &[true, true, false], false);
        assert!(!pool_fits(std::slice::from_ref(&linux), 3, false));
        assert!(pool_fits(&[linux], 2, false));
    }

    /// A machine prices the same suite at its own need: where placement's
    /// learned need is larger than the room, the batch is not ready even
    /// though a smaller default would have fit.
    #[test]
    fn the_need_placement_prices_on_a_machine_decides_it() {
        let learned = [need(60, None), need(14, None)];
        let default = [need(21, None), need(14, None)];
        assert!(pool_fits(
            &[host(50, &default, &[true, true], false)],
            2,
            false
        ));
        assert!(!pool_fits(
            &[host(50, &learned, &[true, true], false)],
            2,
            false
        ));
    }

    /// A batch-isolated batch counts only machines running no outside
    /// compile, and its own lanes share a machine as one group.
    #[test]
    fn batch_isolation_skips_busy_hosts_and_packs_its_own_group() {
        let grouped = [need(21, Some(7)), need(14, Some(7))];
        let both = [true, true];
        assert!(pool_fits(&[host(105, &grouped, &both, false)], 2, true));
        assert!(!pool_fits(&[host(105, &grouped, &both, true)], 2, true));
        assert!(pool_fits(
            &[
                host(105, &grouped, &both, true),
                host(105, &grouped, &both, false)
            ],
            2,
            true
        ));
        let strangers = [need(21, Some(7)), need(14, Some(8))];
        assert!(
            !pool_fits(&[host(105, &strangers, &both, false)], 2, true),
            "two batches' groups never share a machine"
        );
    }

    fn custom_need(
        memory_gib: u64,
        charged_cores: u32,
        compile: bool,
        group: Option<u64>,
    ) -> Need {
        let reservation = ResourceReservation {
            memory_bytes: memory_gib * GIB,
            concurrency_units: charged_cores,
            stated: group.map(|group| cairn_common::executor_protocol::StatedReservation {
                floor_bytes: None,
                exclusive: true,
                companion_group: Some(group),
            }),
            ..ResourceReservation::default()
        };
        let class = if compile {
            cairn_common::executor_protocol::CellCommandClass::CargoTest
        } else {
            cairn_common::executor_protocol::CellCommandClass::BunTest
        };
        Need::of(
            &reservation,
            class,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            cairn_common::pipe_health::PipeFloorWork::Process,
            false,
            None,
            CompileSlots { slots: 4, width: 8 },
        )
    }

    fn host_with_cores(
        memory_gib: u64,
        cores: u64,
        needs: &[Need],
        takes: &[bool],
        compiling_now: bool,
    ) -> ProbeHost {
        ProbeHost {
            room: room(memory_gib, cores),
            needs: needs
                .iter()
                .zip(takes)
                .map(|(need, takes)| takes.then(|| need.clone()))
                .collect(),
            compiling_now,
        }
    }

    #[test]
    fn large_multi_host_pools_decide_without_exponential_search() {
        let mut needs: Vec<Need> = (0..16)
            .map(|_| custom_need(2, 2, false, None))
            .collect();
        needs.push(custom_need(20, 8, true, None));
        let all_takes = vec![true; 17];
        let mut linux_only = vec![true; 17];
        linux_only[16] = false;

        let unplaceable_tail: Vec<ProbeHost> = (0..5)
            .map(|_| host_with_cores(64, 32, &needs, &linux_only, false))
            .collect();
        assert!(!pool_fits(&unplaceable_tail, 17, false));

        let memory_short: Vec<ProbeHost> = (0..5)
            .map(|_| host_with_cores(10, 32, &needs, &all_takes, false))
            .collect();
        assert!(!pool_fits(&memory_short, 17, false));

        let fits_tight: Vec<ProbeHost> = vec![
            host_with_cores(24, 16, &needs, &all_takes, false),
            host_with_cores(8, 16, &needs, &linux_only, false),
            host_with_cores(8, 16, &needs, &linux_only, false),
            host_with_cores(8, 16, &needs, &linux_only, false),
            host_with_cores(8, 16, &needs, &linux_only, false),
        ];
        assert!(pool_fits(&fits_tight, 17, false));

        let subset_short: Vec<ProbeHost> = vec![
            host_with_cores(128, 64, &needs, &linux_only, false),
            host_with_cores(128, 64, &needs, &linux_only, false),
            host_with_cores(16, 16, &needs, &all_takes, false),
        ];
        assert!(!pool_fits(&subset_short, 17, false));
    }

    #[test]
    fn pool_fits_handles_compile_core_slack_and_tight_bin_packing() {
        let slack_needs = [
            custom_need(4, 8, false, None),
            custom_need(4, 4, true, None),
        ];
        assert!(pool_fits(
            &[host_with_cores(32, 14, &slack_needs, &[true, true], false)],
            2,
            false
        ));
        assert!(!pool_fits(
            &[host_with_cores(32, 11, &slack_needs, &[true, true], false)],
            2,
            false
        ));

        let packing_needs = [
            custom_need(15, 4, false, None),
            custom_need(15, 4, false, None),
            custom_need(10, 4, false, None),
            custom_need(10, 4, false, None),
            custom_need(10, 4, false, None),
        ];
        let all = [true; 5];
        assert!(pool_fits(
            &[
                host_with_cores(30, 32, &packing_needs, &all, false),
                host_with_cores(30, 32, &packing_needs, &all, false),
            ],
            5,
            false
        ));
        let impossible_packing = [
            custom_need(16, 4, false, None),
            custom_need(16, 4, false, None),
            custom_need(16, 4, false, None),
        ];
        assert!(!pool_fits(
            &[
                host_with_cores(25, 32, &impossible_packing, &[true; 3], false),
                host_with_cores(25, 32, &impossible_packing, &[true; 3], false),
            ],
            3,
            false
        ));
    }
}
