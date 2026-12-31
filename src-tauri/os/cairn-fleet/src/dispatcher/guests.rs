use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashSet};

use cairn_common::executor_protocol::fits;

use super::{hosts, Candidate, Dispatcher, Effects, Entry, EntryId, MachineId, Standing, Waiting};

impl Entry {
    pub(super) fn yields_as_guest_to(
        &self,
        other: &Entry,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> bool {
        self.guest_on.contains(executor_id)
            && !other.guest_on.contains(executor_id)
            && other.waiting.seat.tier(now_unix_ms) >= self.waiting.seat.tier(now_unix_ms)
    }
}

impl Dispatcher {
    pub(super) fn guest_machines(&self, waiting: &Waiting) -> HashSet<MachineId> {
        let hosting: Vec<(&MachineId, &Candidate)> = waiting
            .candidates
            .iter()
            .filter(|(id, candidate)| {
                !candidate.away
                    && self
                        .machines
                        .get(*id)
                        .and_then(|machine| machine.room.as_ref())
                        .is_some_and(|announced| {
                            fits(&announced.capacity, &candidate.need).is_ok()
                                && hosts(&announced.capacity, candidate).is_ok()
                        })
            })
            .collect();
        waiting
            .candidates
            .iter()
            .filter(|(_, here)| {
                let mut pools: BTreeMap<&str, usize> = BTreeMap::new();
                for (_, usable) in hosting
                    .iter()
                    .filter(|(_, other)| other.key.no_less_safe_than(&here.key))
                {
                    *pools.entry(usable.os.as_str()).or_default() += 1;
                }
                pools
                    .into_iter()
                    .min_by_key(|(os, machines)| (Reverse(*machines), *os))
                    .is_some_and(|(home, _)| home != here.os)
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub(super) fn refresh_guests(&mut self, executor_id: &str) -> Vec<EntryId> {
        let mut changed: Vec<(EntryId, HashSet<MachineId>)> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                let guest_on = self.guest_machines(&entry.waiting);
                (guest_on != entry.guest_on).then(|| (entry_id.clone(), guest_on))
            })
            .collect();
        changed.sort_by(|a, b| a.0.cmp(&b.0));
        changed
            .into_iter()
            .map(|(entry_id, guest_on)| {
                if let Some(entry) = self.entries.get_mut(&entry_id) {
                    entry.guest_on = guest_on;
                }
                entry_id
            })
            .collect()
    }

    pub(super) fn reserve(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let before = self.reserved_on(entry_id).map(str::to_string);
        let mut effects = self.choose_reservation(entry_id, now_unix_ms, admit);
        let after = self.reserved_on(entry_id).map(str::to_string);
        if before == after {
            return effects;
        }
        if after.is_some() {
            effects.absorb(self.release_yielding_holds(entry_id, now_unix_ms, admit));
        }
        if let Some(before) = before {
            effects.absorb(self.place_guests_on(&before, now_unix_ms, admit));
        }
        effects
    }

    pub(super) fn then_place_guests(
        &mut self,
        mut assigned: Effects,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let released: Vec<MachineId> = assigned
            .released
            .iter()
            .map(|(_, executor_id, _)| executor_id.clone())
            .collect();
        for executor_id in released {
            assigned.absorb(self.place_guests_on(&executor_id, now_unix_ms, admit));
        }
        assigned
    }

    pub(super) fn place_guests_on(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut guests: Vec<_> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                (entry.standing == Standing::Waiting
                    && entry.reserved_on.is_none()
                    && entry.guest_on.contains(executor_id)
                    && self.reserve_from_on(entry, executor_id) <= now_unix_ms)
                    .then(|| {
                        (
                            self.rank_on(entry, executor_id, now_unix_ms),
                            entry_id.clone(),
                        )
                    })
            })
            .collect();
        guests.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        for (_, entry_id) in guests {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    pub(super) fn reconsider_guests(
        &mut self,
        changed: Vec<EntryId>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let mut machines: BTreeSet<MachineId> = BTreeSet::new();
        for entry_id in &changed {
            if let Some(entry) = self.entries.get(entry_id) {
                machines.extend(entry.waiting.candidates.keys().cloned());
            }
            effects.absorb(self.release_yielding_holds(entry_id, now_unix_ms, admit));
            effects.absorb(self.place(entry_id, now_unix_ms, admit));
        }
        for executor_id in machines {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
            effects.absorb(self.ask_for_headroom(&executor_id, now_unix_ms, admit));
        }
        effects
    }
}
