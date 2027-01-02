use super::dispatch::room_refusal;
use super::facts::{epoch, needs_nesting, placement_facts};
use super::wording::standing_shortfall;
use crate::connection::ExecutorConnectionState;
use crate::dispatcher::Effects;
use crate::eligibility::waits_on_machine;
use crate::placement_state::{Delivery, PlacementState};
use crate::runtime::FleetRuntime;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{AnnouncedRoom, CompileSlots};
use std::collections::HashMap;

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
                // WHY: One room serves every entry, so it leaves out the growth bound work is
                // exempt from; admission holds the rest to it.
                let remaining =
                    crate::connection::capacity_memory_room_for_bound_work(machine).unwrap_or(0);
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

    pub(super) fn reconsider_exhausted_peers(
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
                let home_ready = connections.get(home).is_some_and(|machine| {
                    !machine.sender.is_closed()
                        && room_refusal(machine, pending, home, now).is_none()
                }) && placing.return_candidates.get(id).is_some_and(
                    |(priced_at, candidate)| {
                        epoch(connections, &placing.facts, home) == Some(*priced_at)
                            && !candidate.key.deferred
                            && placing.core.can_take_room(id, home, candidate, now)
                    },
                );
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

    pub fn note_dispatch_room_refusals(&self, machines: Vec<String>) {
        if !machines.is_empty() {
            self.models.note_room_refusal(machines);
        }
    }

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
