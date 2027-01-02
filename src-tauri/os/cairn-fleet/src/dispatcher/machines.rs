use std::collections::HashSet;

use cairn_common::executor_protocol::{fits, AnnouncedRoom};

use super::{hosts, Announced, Dispatcher, Effects, EntryId, Machine, Reservation, Standing};

impl Dispatcher {
    pub fn rewalk(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.ask_admit_again(executor_id, admit);
        let mut effects = self.walk(executor_id, now_unix_ms, admit);
        effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
        effects
    }

    fn ask_admit_again(&mut self, executor_id: &str, admit: &mut impl FnMut(&str, &str) -> bool) {
        let Some(figures_seq) = self
            .machines
            .get(executor_id)
            .and_then(|machine| machine.room.as_ref())
            .map(|announced| announced.figures_seq)
        else {
            return;
        };
        let turned: Vec<EntryId> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|entry_id| {
                self.entries
                    .get(*entry_id)
                    .is_some_and(|entry| entry.turned_away.contains_key(executor_id))
            })
            .cloned()
            .collect();
        for entry_id in turned {
            let still = !admit(&entry_id, executor_id);
            if let Some(entry) = self.entries.get_mut(&entry_id) {
                if still {
                    entry
                        .turned_away
                        .insert(executor_id.to_string(), figures_seq);
                } else {
                    entry.turned_away.remove(executor_id);
                }
            }
        }
    }

    pub(super) fn turn_away(&mut self, entry_id: &str, executor_id: &str) -> bool {
        let Some(figures_seq) = self
            .machines
            .get(executor_id)
            .and_then(|machine| machine.room.as_ref())
            .map(|announced| announced.figures_seq)
        else {
            return false;
        };
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return false;
        };
        entry
            .turned_away
            .insert(executor_id.to_string(), figures_seq)
            .is_none_or(|before| before < figures_seq)
    }

    pub fn attach_link(
        &mut self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let replaced = match self.machines.get(executor_id) {
            Some(machine) if machine.generation == generation => return Effects::default(),
            Some(machine) => machine.room.is_some(),
            None => false,
        };
        self.machines.insert(
            executor_id.to_string(),
            Machine {
                generation,
                room: None,
            },
        );
        self.forget_refusals(executor_id);
        let guests_changed = self.refresh_guests(executor_id);
        let mut effects = self.drop_reservations_on(executor_id, now_unix_ms, admit);
        if replaced {
            effects.absorb(self.place_behind(executor_id, now_unix_ms, admit));
        }
        effects.absorb(self.reconsider_guests(guests_changed, now_unix_ms, admit));
        effects
    }

    fn drop_reservations_on(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let reserving: Vec<EntryId> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|entry_id| {
                self.entries
                    .get(*entry_id)
                    .is_some_and(|entry| entry.reserved_here(executor_id))
            })
            .cloned()
            .collect();
        let mut effects = Effects::default();
        for entry_id in reserving {
            if let Some(entry) = self.entries.get_mut(&entry_id) {
                entry.reserved_on = None;
            }
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn attach(&mut self, executor_id: &str, generation: u64) {
        self.attach_link(executor_id, generation, 0, &mut |_, _| true);
    }

    fn forget_refusals(&mut self, executor_id: &str) {
        for entry in self.entries.values_mut() {
            entry.declined_at.remove(executor_id);
            entry.turned_away.remove(executor_id);
            entry.hold_lost.remove(executor_id);
        }
    }

    pub fn detach(
        &mut self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        if !self
            .machines
            .get(executor_id)
            .is_some_and(|machine| machine.generation == generation)
        {
            return Effects::default();
        }
        self.machines.remove(executor_id);
        self.forget_refusals(executor_id);
        let guests_changed = self.refresh_guests(executor_id);
        let mut effects = self.drop_reservations_on(executor_id, now_unix_ms, admit);
        effects.absorb(self.place_behind(executor_id, now_unix_ms, admit));
        effects.absorb(self.reconsider_guests(guests_changed, now_unix_ms, admit));
        effects
    }

    pub fn set_room(
        &mut self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: AnnouncedRoom,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(machine) = self
            .machines
            .get(executor_id)
            .filter(|machine| machine.generation == generation)
        else {
            return Effects::default();
        };
        let repeats = match machine.room.as_ref() {
            Some(held) if held.seq >= seq => return Effects::default(),
            Some(held) => (held.room == room).then_some(held.figures_seq),
            None => None,
        };
        let (lost, adopted) =
            self.reconcile_holds(executor_id, generation, seq, repeats.unwrap_or(seq), &room);
        if repeats.is_some() {
            if let Some(held) = self
                .machines
                .get_mut(executor_id)
                .and_then(|machine| machine.room.as_mut())
            {
                held.seq = seq;
            }
            let mut effects = Effects::default();
            for entry_id in adopted {
                effects.absorb(self.release_yielding_holds(&entry_id, now_unix_ms, admit));
                effects.absorb(self.reserve(&entry_id, now_unix_ms, admit));
            }
            if lost {
                effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
            }
            return effects;
        }
        let mut effects = Effects::default();
        for entry_id in self.eligible.get(executor_id).into_iter().flatten() {
            let Some(entry) = self.entries.get_mut(entry_id) else {
                continue;
            };
            let reserved_here = entry.reserved_here(executor_id);
            let Some(candidate) = entry.waiting.candidates.get_mut(executor_id) else {
                continue;
            };
            candidate.need = candidate.need.with_slots(room.slots);
            candidate.hosted = candidate.hosted.take().map(|h| h.with_slots(room.slots));
            if !reserved_here {
                continue;
            }
            let capacity = room.capacity();
            if fits(&capacity, &candidate.need).is_err()
                || hosts(&capacity, candidate).is_err()
                || (entry.waiting.pinned_interactive_compile.is_some()
                    && room.slots.slots != 1
                    && !entry.waiting.entitled(now_unix_ms))
            {
                entry.reserved_on = None;
                effects
                    .released
                    .push((entry_id.clone(), executor_id.to_string(), generation));
            }
        }
        let mut announced = Announced::new(seq, room, now_unix_ms);
        let machine = self
            .machines
            .get_mut(executor_id)
            .expect("the machine announcing");
        let spill_may_change = machine.room.as_ref().is_none_or(|held| {
            held.capacity != announced.capacity
                || announced.room.closures.iter().any(|closure| {
                    !held
                        .room
                        .closures
                        .iter()
                        .any(|previous| previous.scope == closure.scope)
                })
        });
        if let Some(previous) = machine.room.as_mut() {
            if announced.room.cell_room.is_some() {
                announced.pending_cells = std::mem::take(&mut previous.pending_cells);
            }
            for (entry_id, taken) in previous.offered.drain() {
                if self
                    .entries
                    .get(&entry_id)
                    .is_some_and(|entry| entry.handoff.is_some())
                {
                    announced.offered.insert(entry_id, taken);
                }
            }
            announced.recharge();
        }
        let capacity_changed = machine
            .room
            .as_ref()
            .is_none_or(|held| held.capacity != announced.capacity);
        machine.room = Some(announced);
        let mut guests_changed = Vec::new();
        if capacity_changed {
            guests_changed = self.refresh_guests(executor_id);
        }
        self.ask_admit_again(executor_id, admit);
        for entry_id in adopted {
            effects.absorb(self.release_yielding_holds(&entry_id, now_unix_ms, admit));
            effects.absorb(self.reserve(&entry_id, now_unix_ms, admit));
        }
        effects.absorb(self.walk(executor_id, now_unix_ms, admit));
        effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
        if spill_may_change {
            effects.absorb(self.place_behind(executor_id, now_unix_ms, admit));
        }
        effects.absorb(self.reconsider_guests(guests_changed, now_unix_ms, admit));
        effects
    }

    fn reconcile_holds(
        &mut self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        figures_seq: u64,
        room: &AnnouncedRoom,
    ) -> (bool, Vec<EntryId>) {
        let carried: HashSet<&str> = room
            .holds
            .iter()
            .map(|hold| hold.entry_id.as_str())
            .collect();
        let mut lost_any = false;
        let mut adopted = Vec::new();
        for entry_id in self.eligible.get(executor_id).into_iter().flatten() {
            let Some(entry) = self.entries.get_mut(entry_id) else {
                continue;
            };
            if entry.standing != Standing::Waiting {
                continue;
            }
            let carries = carried.contains(entry_id.as_str());
            let pinned = entry.waiting.pinned_interactive_compile.as_deref() == Some(executor_id)
                && room.slots.slots == 1
                && entry
                    .waiting
                    .candidates
                    .get(executor_id)
                    .is_some_and(|candidate| !candidate.away && candidate.need.compile);
            match entry.reserved_on.as_mut() {
                Some(reservation) if reservation.executor_id == executor_id => {
                    let lost = reservation.generation != generation
                        || (!carries
                            && (reservation.confirmed
                                || reservation
                                    .settles_after
                                    .is_some_and(|refused| seq > refused)));
                    if lost {
                        entry.reserved_on = None;
                        entry.hold_lost.insert(executor_id.to_string(), figures_seq);
                        lost_any = true;
                    } else if carries {
                        reservation.confirmed = true;
                        entry.hold_lost.remove(executor_id);
                    }
                }
                None if carries && (pinned || self.entitled.contains(entry_id)) => {
                    entry.reserved_on = Some(Reservation {
                        executor_id: executor_id.to_string(),
                        generation,
                        settles_after: Some(seq),
                        confirmed: true,
                    });
                    entry.hold_lost.remove(executor_id);
                    adopted.push(entry_id.clone());
                }
                _ => {}
            }
        }
        (lost_any, adopted)
    }
}
