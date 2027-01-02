use cairn_common::executor_protocol::{fits, QueueRank};

use super::{hosts, Dispatcher, Effects, Entry, EntryId, MachineId, Standing};

impl Dispatcher {
    pub(super) fn pinned_compile_on(&self, entry: &Entry, executor_id: &str) -> bool {
        entry.waiting.pinned_interactive_compile.as_deref() == Some(executor_id)
            && entry
                .waiting
                .candidates
                .get(executor_id)
                .is_some_and(|c| !c.away && c.need.compile)
            && self
                .room(executor_id)
                .is_some_and(|(_, room, _)| room.slots.slots == 1)
    }

    pub(super) fn reserve_from_on(&self, entry: &Entry, executor_id: &str) -> u64 {
        if self.pinned_compile_on(entry, executor_id) {
            entry.waiting.queued_at_unix_ms
        } else {
            entry.waiting.reserve_from_unix_ms
        }
    }

    pub(super) fn rank_on(
        &self,
        entry: &Entry,
        executor_id: &str,
        now: u64,
    ) -> (u8, bool, QueueRank) {
        let (tier, queue) = entry.waiting.rank(now);
        let tier = if tier < 4 && self.pinned_compile_on(entry, executor_id) {
            7
        } else {
            tier * 2
        };
        (tier, !entry.guest_on.contains(executor_id), queue)
    }

    pub(super) fn pinned_contest(&self, executor_id: &str) -> bool {
        self.room(executor_id)
            .is_some_and(|(_, room, _)| room.slots.slots == 1)
            && self
                .eligible
                .get(executor_id)
                .into_iter()
                .flatten()
                .any(|id| {
                    self.entries
                        .get(id)
                        .is_some_and(|entry| self.pinned_compile_on(entry, executor_id))
                })
    }

    fn yields_to(&self, entry: &Entry, other: &Entry, executor_id: &str, now: u64) -> bool {
        let seat = entry.waiting.seat;
        let other_seat = other.waiting.seat;
        let Some(candidate) = other
            .waiting
            .candidates
            .get(executor_id)
            .filter(|c| !c.away)
        else {
            return false;
        };
        let Some(own) = entry
            .waiting
            .candidates
            .get(executor_id)
            .filter(|c| !c.away)
        else {
            return false;
        };
        if own.need.compile
            && candidate.need.compile
            && self.rank_on(entry, executor_id, now).0 < self.rank_on(other, executor_id, now).0
            && self.pinned_compile_on(other, executor_id)
        {
            let Some((machine, announced)) = self
                .machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref().map(|room| (machine, room)))
            else {
                return false;
            };
            return (other.standing == Standing::Waiting || other.reserved_here(executor_id))
                && self.can_release_on(other, executor_id)
                && !other.refused_under(executor_id, announced.figures_seq)
                && !other.turned_away_under(executor_id, announced.figures_seq)
                && fits(&announced.room.drained(), &candidate.need).is_ok()
                && hosts(&announced.capacity, candidate).is_ok()
                && self.blocker(other, executor_id, now).is_none()
                && self.shared_memory.can_offer(
                    &other.waiting.entry_id,
                    executor_id,
                    machine.generation,
                    candidate.need.budget_memory_bytes,
                    candidate.need.memory_bytes,
                    false,
                    now,
                );
        }
        (seat.yields(now) && other_seat.tier(now) > seat.tier(now))
            || (other.reserved_here(executor_id)
                && entry.yields_as_guest_to(other, executor_id, now))
    }

    pub(super) fn precedence_waits(
        &self,
        entry: &Entry,
        executor_id: &str,
        now: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> bool {
        if !entry
            .waiting
            .candidates
            .get(executor_id)
            .is_some_and(|c| !c.away && c.need.compile)
            || !self.pinned_contest(executor_id)
        {
            return false;
        }
        let Some(announced) = self.machines.get(executor_id).and_then(|m| m.room.as_ref()) else {
            return false;
        };
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .any(|id| {
                let Some(other) = self.entries.get(id) else {
                    return false;
                };
                let Some(candidate) = other
                    .waiting
                    .candidates
                    .get(executor_id)
                    .filter(|c| !c.away)
                else {
                    return false;
                };
                if !self.yields_to(entry, other, executor_id, now) {
                    return false;
                }
                let need = &candidate.need;
                other.standing == Standing::Waiting
                    && self.fits_left(other, executor_id, &announced.left, need, now)
                    && admit(id, executor_id)
            })
    }

    pub(super) fn hold_yields_on(
        &self,
        entry: &Entry,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> bool {
        if !entry.waiting.seat.yields(now_unix_ms)
            && !entry.guest_on.contains(executor_id)
            && !self.pinned_contest(executor_id)
        {
            return false;
        }
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|other_id| **other_id != entry.waiting.entry_id)
            .filter_map(|other_id| self.entries.get(other_id))
            .any(|other| self.yields_to(entry, other, executor_id, now_unix_ms))
    }

    pub(super) fn release_yielding_holds(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.entries.get(entry_id) else {
            return Effects::default();
        };
        let mut yielded: Vec<(EntryId, MachineId)> = Vec::new();
        for (executor_id, candidate) in &entry.waiting.candidates {
            if candidate.away {
                continue;
            }
            for other_id in self.eligible.get(executor_id).into_iter().flatten() {
                let Some(other) = self.entries.get(other_id) else {
                    continue;
                };
                if other_id != entry_id
                    && other.standing == Standing::Waiting
                    && other.reserved_here(executor_id)
                    && (other.waiting.seat.yields(now_unix_ms)
                        || other.guest_on.contains(executor_id))
                    && self.yields_to(other, entry, executor_id, now_unix_ms)
                    && (!self.pinned_contest(executor_id) || admit(entry_id, executor_id))
                {
                    yielded.push((other_id.clone(), executor_id.clone()));
                }
            }
        }
        let mut effects = Effects::default();
        for (other_id, executor_id) in &yielded {
            if let Some(other) = self.entries.get_mut(other_id) {
                other.reserved_on = None;
            }
            let generation = self.machines.get(executor_id).map_or(0, |m| m.generation);
            effects
                .released
                .push((other_id.clone(), executor_id.clone(), generation));
        }
        for (other_id, _) in yielded {
            effects.absorb(self.place(&other_id, now_unix_ms, admit));
        }
        effects
    }
}
