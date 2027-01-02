use std::cmp::Reverse;
use std::collections::HashMap;

use cairn_common::executor_protocol::{fits, Need, QueueRank};

use super::{hosts, Dispatcher, Effects, EntryId, HardKey, MachineId, Standing};

struct HoldChoice {
    key: HardKey,
    holds_other_room: bool,
    holding_here: usize,
    committed_cores: u64,
    owed_memory: u64,
    executor_id: MachineId,
    generation: u64,
    seq: u64,
    need: Need,
}

impl HoldChoice {
    #[allow(clippy::type_complexity)]
    fn order(
        &self,
    ) -> (
        (bool, Reverse<Option<Option<u64>>>, bool),
        bool,
        usize,
        u64,
        u64,
        &str,
    ) {
        (
            self.key.order(),
            self.holds_other_room,
            self.holding_here,
            self.committed_cores,
            self.owed_memory,
            &self.executor_id,
        )
    }
}

impl Dispatcher {
    pub(super) fn ask_for_headroom(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut asking: Vec<((u8, bool, QueueRank), EntryId)> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                let asks = match entry
                    .reserved_on
                    .as_ref()
                    .map(|reservation| reservation.executor_id.as_str())
                {
                    None => true,
                    Some(reserved) => {
                        reserved != executor_id
                            && self.blocker(entry, reserved, now_unix_ms).is_some()
                    }
                };
                (entry.standing == Standing::Waiting
                    && asks
                    && self.reserve_from_on(entry, executor_id) <= now_unix_ms)
                    .then(|| {
                        (
                            self.rank_on(entry, executor_id, now_unix_ms),
                            entry_id.clone(),
                        )
                    })
            })
            .collect();
        asking.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        for (_, entry_id) in asking {
            effects.absorb(self.reserve(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    pub(super) fn choose_reservation(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let entry = &self.entries[entry_id];
        if entry.handoff.is_some() {
            return effects;
        }
        if let Some(reserved) = entry
            .reserved_on
            .as_ref()
            .map(|reservation| reservation.executor_id.clone())
            .filter(|reserved| entry.waiting.candidates.contains_key(reserved))
        {
            let mut turned = false;
            while let Some(by) = self
                .blocker(&self.entries[entry_id], &reserved, now_unix_ms)
                .map(str::to_string)
            {
                if admit(entry_id, &by) || !self.turn_away(entry_id, &by) {
                    break;
                }
                turned = true;
            }
            if turned {
                return self.place(entry_id, now_unix_ms, admit);
            }
            let entry = &self.entries[entry_id];
            let still_fits = self
                .machines
                .get(&reserved)
                .zip(entry.waiting.candidates.get(&reserved))
                .is_some_and(|(machine, candidate)| {
                    !candidate.away
                        && self.can_release_on(entry, &reserved)
                        && machine.room.as_ref().is_none_or(|announced| {
                            fits(&announced.capacity, &candidate.need).is_ok()
                                && hosts(&announced.capacity, candidate).is_ok()
                        })
                });
            if still_fits
                && self.reserve_from_on(entry, &reserved) <= now_unix_ms
                && self.blocker(entry, &reserved, now_unix_ms).is_none()
                && !self.hold_yields_on(entry, &reserved, now_unix_ms)
            {
                return effects;
            }
            let generation = self.machines.get(&reserved).map_or(0, |m| m.generation);
            if let Some(entry) = self.entries.get_mut(entry_id) {
                entry.reserved_on = None;
            }
            effects
                .released
                .push((entry_id.to_string(), reserved, generation));
        }
        let entry = &self.entries[entry_id];
        let holding: HashMap<&str, usize> = self
            .entries
            .values()
            .filter_map(|other| {
                other
                    .reserved_on
                    .as_ref()
                    .map(|reservation| reservation.executor_id.as_str())
            })
            .fold(HashMap::new(), |mut counts, machine| {
                *counts.entry(machine).or_default() += 1;
                counts
            });
        let mut choices: Vec<HoldChoice> = Vec::new();
        for (executor_id, candidate) in &entry.waiting.candidates {
            if candidate.away
                || !self.can_release_on(entry, executor_id)
                || !self.shared_memory.can_offer(
                    entry_id,
                    executor_id,
                    self.machines.get(executor_id).map_or(0, |m| m.generation),
                    candidate.need.budget_memory_bytes,
                    candidate.need.memory_bytes,
                    candidate.need.interactive && !candidate.need.compile,
                    now_unix_ms,
                )
            {
                continue;
            }
            let Some(machine) = self.machines.get(executor_id) else {
                continue;
            };
            let Some(announced) = machine.room.as_ref() else {
                continue;
            };
            if announced.offered.keys().any(|id| {
                self.entries
                    .get(id)
                    .is_some_and(|entry| entry.handoff.is_some())
            }) || entry.refused_under(executor_id, announced.figures_seq)
                || entry.hold_lost_under(executor_id, announced.figures_seq)
                || self.reserve_from_on(entry, executor_id) > now_unix_ms
                || self.hold_yields_on(entry, executor_id, now_unix_ms)
            {
                continue;
            }
            self.work.fit_evaluations += 1;
            if (self.pinned_compile_on(entry, executor_id)
                && self.fits_left(
                    entry,
                    executor_id,
                    &announced.left,
                    &candidate.need,
                    now_unix_ms,
                ))
                || fits(&announced.left.drained(), &candidate.need).is_err()
                || hosts(&announced.capacity, candidate).is_err()
            {
                continue;
            }
            let ours = holding.get(executor_id.as_str()).copied().unwrap_or(0);
            let free_of_holds = announced.room.holds.is_empty() && ours == 0;
            let owed_memory = announced
                .room
                .memory
                .map_or(0, |memory| memory.owed_bytes)
                .saturating_add(announced.room.memory_budget.map_or(0, |b| b.committed));
            choices.push(HoldChoice {
                key: candidate.key,
                holds_other_room: !free_of_holds,
                holding_here: ours,
                committed_cores: announced.room.cores.committed,
                owed_memory,
                executor_id: executor_id.clone(),
                generation: machine.generation,
                seq: announced.seq,
                need: candidate.need.clone(),
            });
        }
        let warm_home = entry.waiting.warm_home.as_deref();
        choices.sort_by(|a, b| {
            let warmth_order = |choice: &HoldChoice| {
                warm_home.map(|home| {
                    (
                        choice.key.deferred,
                        choice.key.clamped,
                        choice.executor_id != home,
                    )
                })
            };
            warmth_order(a)
                .cmp(&warmth_order(b))
                .then_with(|| a.order().cmp(&b.order()))
        });
        for choice in choices {
            if self
                .blocker(&self.entries[entry_id], &choice.executor_id, now_unix_ms)
                .is_some()
            {
                continue;
            }
            if admit(entry_id, &choice.executor_id) {
                effects.absorb(self.assign(
                    entry_id,
                    &choice.executor_id,
                    choice.generation,
                    choice.seq,
                    &choice.need,
                    true,
                    now_unix_ms,
                ));
                return effects;
            }
            if self.turn_away(entry_id, &choice.executor_id) {
                effects.absorb(self.place(entry_id, now_unix_ms, admit));
                return effects;
            }
        }
        effects
    }
}
