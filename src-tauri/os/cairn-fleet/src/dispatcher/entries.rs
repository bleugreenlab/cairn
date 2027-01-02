use std::collections::{HashMap, HashSet};

use crate::seat::Seat;

use super::{
    Candidate, Dispatcher, Effects, Entry, EntryId, HardKey, MachineId, Preference, Standing,
    Waiting, FIRST_ROOM_PREFERENCE_MS,
};

impl Dispatcher {
    fn price_candidates(&self, candidates: &mut HashMap<MachineId, Candidate>) {
        for (id, candidate) in candidates {
            if let Some(announced) = self
                .machines
                .get(id)
                .and_then(|machine| machine.room.as_ref())
            {
                candidate.need = candidate.need.with_slots(announced.room.slots);
                candidate.hosted = candidate
                    .hosted
                    .take()
                    .map(|hosted| hosted.with_slots(announced.room.slots));
            }
        }
    }

    pub fn enqueue(
        &mut self,
        mut waiting: Waiting,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.price_candidates(&mut waiting.candidates);
        let entry_id = waiting.entry_id.clone();
        let mut effects = self.withdraw(&entry_id, now_unix_ms, admit);
        for executor_id in waiting.candidates.keys() {
            self.eligible
                .entry(executor_id.clone())
                .or_default()
                .insert(entry_id.clone());
        }
        self.deadlines
            .insert((waiting.horizon_unix_ms, entry_id.clone()));
        if waiting.reserve_from_unix_ms > now_unix_ms {
            self.deadlines
                .insert((waiting.reserve_from_unix_ms, entry_id.clone()));
        }
        if let Some(ceiling) = waiting
            .seat
            .entitled_from()
            .filter(|at| *at > now_unix_ms && *at < waiting.horizon_unix_ms)
        {
            self.deadlines.insert((ceiling, entry_id.clone()));
        }
        if waiting.entitled(now_unix_ms) {
            self.entitled.insert(entry_id.clone());
        }
        let prefer_until_unix_ms = now_unix_ms.saturating_add(FIRST_ROOM_PREFERENCE_MS);
        self.deadlines
            .insert((prefer_until_unix_ms, entry_id.clone()));
        let machines: Vec<MachineId> = waiting.candidates.keys().cloned().collect();
        let guest_on = self.guest_machines(&waiting);
        self.entries.insert(
            entry_id.clone(),
            Entry {
                waiting,
                prefer_until_unix_ms,
                standing: Standing::Waiting,
                handoff: None,
                declined_at: HashMap::new(),
                turned_away: HashMap::new(),
                reserved_on: None,
                hold_lost: HashMap::new(),
                guest_on,
            },
        );
        effects.absorb(self.release_yielding_holds(&entry_id, now_unix_ms, admit));
        effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        effects.absorb(self.walk_held_for(&entry_id, machines, now_unix_ms, admit));
        effects
    }

    pub fn set_seat(
        &mut self,
        entry_id: &str,
        seat: Seat,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        if entry.waiting.seat == seat {
            return Effects::default();
        }
        let old_ceiling = entry.waiting.seat.entitled_from();
        let old_reserve = entry.waiting.reserve_from_unix_ms;
        entry.waiting.seat = seat;
        let ceiling = seat.entitled_from();
        if let Some(stands) = ceiling
            .map(|at| at.max(now_unix_ms))
            .filter(|at| *at < old_reserve)
        {
            entry.waiting.reserve_from_unix_ms = stands;
            if stands > now_unix_ms {
                self.deadlines.insert((stands, entry_id.to_string()));
            } else {
                self.entitled.insert(entry_id.to_string());
            }
        }
        for old in old_ceiling.into_iter().chain([old_reserve]) {
            if old != entry.waiting.horizon_unix_ms
                && old != entry.prefer_until_unix_ms
                && old != entry.waiting.reserve_from_unix_ms
                && Some(old) != ceiling
            {
                self.deadlines.remove(&(old, entry_id.to_string()));
            }
        }
        if let Some(at) =
            ceiling.filter(|at| *at > now_unix_ms && *at < entry.waiting.horizon_unix_ms)
        {
            self.deadlines.insert((at, entry_id.to_string()));
        }
        let mut effects = self.release_yielding_holds(entry_id, now_unix_ms, admit);
        effects.absorb(self.place(entry_id, now_unix_ms, admit));
        if let Some(held) = self.reserved_on(entry_id).map(str::to_string) {
            effects.absorb(self.place_guests_on(&held, now_unix_ms, admit));
        }
        effects
    }

    pub(crate) fn update_compile_pin(&mut self, entry_id: &str, pin: Option<MachineId>) -> bool {
        self.entries.get_mut(entry_id).is_some_and(|entry| {
            if entry.waiting.pinned_interactive_compile == pin {
                false
            } else {
                entry.waiting.pinned_interactive_compile = pin;
                true
            }
        })
    }

    pub fn set_candidates(
        &mut self,
        entry_id: &str,
        mut candidates: HashMap<MachineId, Candidate>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.price_candidates(&mut candidates);
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        if entry.handoff.is_some() {
            return Effects::default();
        }
        let mut before: Vec<MachineId> = entry.waiting.candidates.keys().cloned().collect();
        entry.waiting.candidates = candidates;
        if entry.prefer_until_unix_ms > now_unix_ms
            && entry
                .waiting
                .candidates
                .values()
                .any(|c| c.preference != Preference::default() || c.key != HardKey::default())
        {
            self.deadlines
                .insert((entry.prefer_until_unix_ms, entry_id.to_string()));
        }
        let now_on = &entry.waiting.candidates;
        entry
            .turned_away
            .retain(|machine, _| now_on.contains_key(machine));
        entry
            .hold_lost
            .retain(|machine, _| now_on.contains_key(machine));
        let mut effects = Effects::default();
        let authorized_here = entry.reserved_on.as_ref().is_some_and(|reservation| {
            let id = &reservation.executor_id;
            now_on.get(id).is_some_and(|candidate| {
                !candidate.away
                    && (entry.waiting.entitled(now_unix_ms)
                        || (entry.waiting.pinned_interactive_compile.as_ref() == Some(id)
                            && candidate.need.compile
                            && self
                                .machines
                                .get(id)
                                .and_then(|m| m.room.as_ref())
                                .is_some_and(|room| room.room.slots.slots == 1)))
            })
        });
        if let Some(reserved) = entry.reserved_on.take_if(|_| !authorized_here) {
            let generation = self
                .machines
                .get(&reserved.executor_id)
                .map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved.executor_id, generation));
        }
        for executor_id in &before {
            if let Some(set) = self.eligible.get_mut(executor_id) {
                set.remove(entry_id);
            }
        }
        let now_eligible: Vec<MachineId> = self.entries[entry_id]
            .waiting
            .candidates
            .keys()
            .cloned()
            .collect();
        for executor_id in &now_eligible {
            self.eligible
                .entry(executor_id.clone())
                .or_default()
                .insert(entry_id.to_string());
        }
        let guest_on = self.guest_machines(&self.entries[entry_id].waiting);
        if let Some(entry) = self.entries.get_mut(entry_id) {
            entry.guest_on = guest_on;
        }
        effects.absorb(self.release_yielding_holds(entry_id, now_unix_ms, admit));
        effects.absorb(self.place(entry_id, now_unix_ms, admit));
        before.extend(now_eligible);
        before.sort();
        before.dedup();
        let pin = self
            .entries
            .get(entry_id)
            .and_then(|entry| entry.waiting.pinned_interactive_compile.clone());
        effects.absorb(self.place_ungated(&before, pin.as_deref(), now_unix_ms, admit));
        effects.absorb(self.walk_held_for(entry_id, before, now_unix_ms, admit));
        effects
    }

    pub fn resume_warm_handoff(
        &mut self,
        previous: &str,
        mut waiting: Waiting,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.remove(previous) else {
            return self.enqueue(waiting, now_unix_ms, admit);
        };
        waiting.sequence = entry.waiting.sequence;
        waiting.queued_at_unix_ms = entry.waiting.queued_at_unix_ms;
        waiting.reserve_from_unix_ms = waiting
            .reserve_from_unix_ms
            .min(entry.waiting.reserve_from_unix_ms);
        let returned = self.give_back(previous, entry.standing);
        let mut effects = self.enqueue(waiting, now_unix_ms, admit);
        if let Some(reserved) = entry.reserved_on {
            effects.absorb(self.place_guests_on(&reserved.executor_id, now_unix_ms, admit));
            effects.released.push((
                previous.to_string(),
                reserved.executor_id,
                reserved.generation,
            ));
        }
        if let Some(executor_id) = returned {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
            effects.absorb(self.ask_for_headroom(&executor_id, now_unix_ms, admit));
        }
        effects
    }

    pub fn withdraw(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let Some(entry) = self.remove(entry_id) else {
            return effects;
        };
        if let Some(reserved) = entry.reserved_on.map(|reservation| reservation.executor_id) {
            let generation = self.machines.get(&reserved).map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved, generation));
        }
        let machines: Vec<MachineId> = entry.waiting.candidates.keys().cloned().collect();
        if let Some(executor_id) = self.give_back(entry_id, entry.standing) {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
            if entry.handoff.is_some() {
                effects.absorb(self.ask_for_headroom(&executor_id, now_unix_ms, admit));
            }
        }
        effects.absorb(self.place_ungated(
            &machines,
            entry.waiting.pinned_interactive_compile.as_deref(),
            now_unix_ms,
            admit,
        ));
        effects
    }

    pub(super) fn place_ungated(
        &mut self,
        machines: &[MachineId],
        changed_pin: Option<&str>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let mut reconsidered = HashSet::new();
        for executor_id in machines {
            if (changed_pin == Some(executor_id.as_str()) || self.pinned_contest(executor_id))
                && reconsidered.insert(executor_id)
            {
                effects.absorb(self.walk(executor_id, now_unix_ms, admit));
                effects.absorb(self.ask_for_headroom(executor_id, now_unix_ms, admit));
            }
        }
        let mut yielding: Vec<EntryId> = machines
            .iter()
            .filter(|executor_id| !reconsidered.contains(executor_id))
            .filter_map(|executor_id| self.eligible.get(executor_id))
            .flatten()
            .filter(|entry_id| {
                self.entitled.contains(*entry_id)
                    && self.entries.get(*entry_id).is_some_and(|entry| {
                        entry.standing == Standing::Waiting
                            && entry.reserved_on.is_none()
                            && (entry.waiting.seat.yields(now_unix_ms)
                                || !entry.guest_on.is_empty())
                    })
            })
            .cloned()
            .collect();
        yielding.sort();
        yielding.dedup();
        for entry_id in yielding {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    pub(super) fn remove(&mut self, entry_id: &str) -> Option<Entry> {
        let entry = self.entries.remove(entry_id)?;
        self.entitled.remove(entry_id);
        if let Some((deadline, charge)) = entry.handoff {
            self.deadlines.remove(&(deadline, entry_id.to_string()));
            if let Some(charge) = charge {
                self.shared_memory.abandon_ungranted(charge);
            }
        }
        for executor_id in entry.waiting.candidates.keys() {
            if let Some(set) = self.eligible.get_mut(executor_id) {
                set.remove(entry_id);
            }
        }
        self.deadlines
            .remove(&(entry.waiting.horizon_unix_ms, entry_id.to_string()));
        self.deadlines
            .remove(&(entry.waiting.reserve_from_unix_ms, entry_id.to_string()));
        self.deadlines
            .remove(&(entry.prefer_until_unix_ms, entry_id.to_string()));
        if let Some(ceiling) = entry.waiting.seat.entitled_from() {
            self.deadlines.remove(&(ceiling, entry_id.to_string()));
        }
        Some(entry)
    }

    pub fn deadline_reached(
        &mut self,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        while let Some((at, entry_id)) = self.deadlines.first().cloned() {
            if at > now_unix_ms {
                break;
            }
            self.deadlines.remove(&(at, entry_id.clone()));
            let Some(entry) = self.entries.get(&entry_id) else {
                continue;
            };
            if now_unix_ms >= entry.waiting.horizon_unix_ms
                || entry
                    .handoff
                    .is_some_and(|(deadline, _)| now_unix_ms >= deadline)
            {
                effects.absorb(self.withdraw(&entry_id, now_unix_ms, admit));
                effects.expired.push(entry_id);
            } else {
                let preference_only = at == entry.prefer_until_unix_ms
                    && at != entry.waiting.reserve_from_unix_ms
                    && entry.waiting.seat.entitled_from() != Some(at);
                let may_hold = entry.waiting.entitled(now_unix_ms) && entry.reserved_on.is_none();
                if preference_only
                    && (entry.standing != Standing::Waiting
                        || (!may_hold
                            && !entry.waiting.candidates.iter().any(|(id, candidate)| {
                                !candidate.away
                                    && self
                                        .machines
                                        .get(id)
                                        .and_then(|m| m.room.as_ref())
                                        .is_some_and(|a| {
                                            !entry.refused_under(id, a.figures_seq)
                                                && self.fits_left(
                                                    entry,
                                                    id,
                                                    &a.left,
                                                    &candidate.need,
                                                    now_unix_ms,
                                                )
                                        })
                            })))
                {
                    continue;
                }
                if entry.waiting.entitled(now_unix_ms) {
                    self.entitled.insert(entry_id.clone());
                }
                effects.absorb(self.release_yielding_holds(&entry_id, now_unix_ms, admit));
                effects.absorb(self.place(&entry_id, now_unix_ms, admit));
            }
        }
        effects
    }
}
