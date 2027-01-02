use std::collections::HashMap;

use cairn_common::executor_protocol::{fits, AnnouncedRoom};

use super::{hosts, Dispatcher, EntryId, MachineId, Reservation, Standing};

impl Dispatcher {
    pub fn stranded(&self, now_unix_ms: u64) -> Vec<(EntryId, MachineId)> {
        let mut stranded = Vec::new();
        let mut measured: HashMap<&str, AnnouncedRoom> = HashMap::new();
        for (executor_id, machine) in &self.machines {
            let Some(announced) = machine.room.as_ref() else {
                continue;
            };
            let mut live = announced.clone();
            let out_here = |entry_id: &EntryId| {
                self.entries.get(entry_id).is_some_and(|entry| {
                    entry.standing
                        == Standing::Assigned {
                            executor_id: executor_id.clone(),
                            generation: machine.generation,
                        }
                })
            };
            live.offered.retain(|entry_id, _| {
                let out = out_here(entry_id);
                if !out {
                    stranded.push((entry_id.clone(), executor_id.clone()));
                }
                out
            });
            live.pending_cells.retain(|entry_id, _| {
                let out = out_here(entry_id);
                if !out && !stranded.contains(&(entry_id.clone(), executor_id.clone())) {
                    stranded.push((entry_id.clone(), executor_id.clone()));
                }
                out
            });
            live.refused.clear();
            live.recharge();
            measured.insert(executor_id.as_str(), live.left);
        }
        for (entry_id, entry) in &self.entries {
            if entry.standing != Standing::Waiting {
                continue;
            }
            for (executor_id, candidate) in &entry.waiting.candidates {
                let (Some(announced), Some(left)) = (
                    self.machines
                        .get(executor_id)
                        .and_then(|machine| machine.room.as_ref()),
                    measured.get(executor_id.as_str()),
                ) else {
                    continue;
                };
                if candidate.away
                    || !self.can_release_on(entry, executor_id)
                    || !self.shared_memory.can_offer(
                        entry_id,
                        executor_id,
                        self.machines[executor_id].generation,
                        candidate.need.budget_memory_bytes,
                        candidate.need.memory_bytes,
                        candidate.need.interactive && !candidate.need.compile,
                        now_unix_ms,
                    )
                    || entry.refused_under(executor_id, announced.figures_seq)
                    || entry.turned_away_under(executor_id, announced.figures_seq)
                    || self.blocker(entry, executor_id, now_unix_ms).is_some()
                {
                    continue;
                }
                let held = entry.reserved_on.as_ref().is_some_and(|reservation| {
                    self.may_hold(entry_id, reservation)
                        && self
                            .blocker(entry, &reservation.executor_id, now_unix_ms)
                            .is_none()
                });
                let unheld = self.reserve_from_on(entry, executor_id) <= now_unix_ms
                    && (!self.pinned_compile_on(entry, executor_id)
                        || !self.fits_left(
                            entry,
                            executor_id,
                            &announced.left,
                            &candidate.need,
                            now_unix_ms,
                        ))
                    && !held
                    && !announced.offered.keys().any(|id| {
                        self.entries
                            .get(id)
                            .is_some_and(|entry| entry.handoff.is_some())
                    })
                    && !entry.hold_lost_under(executor_id, announced.figures_seq)
                    && !self.hold_yields_on(entry, executor_id, now_unix_ms)
                    && fits(&announced.room.drained(), &candidate.need).is_ok()
                    && hosts(&announced.capacity, candidate).is_ok();
                let fits = self.fits_left(entry, executor_id, left, &candidate.need, now_unix_ms)
                    || self
                        .idle_fallback_need(entry, executor_id, now_unix_ms)
                        .is_some();
                let refused_twice =
                    fits && self.kept_after_second_refusal(entry_id, executor_id, now_unix_ms);
                if (unheld || (fits && !refused_twice))
                    && !self.precedence_waits(entry, executor_id, now_unix_ms, &mut |_, _| true)
                {
                    stranded.push((entry_id.clone(), executor_id.clone()));
                }
            }
        }
        stranded.sort();
        stranded
    }

    fn may_hold(&self, entry_id: &str, reservation: &Reservation) -> bool {
        let Some(machine) = self
            .machines
            .get(&reservation.executor_id)
            .filter(|machine| machine.generation == reservation.generation)
        else {
            return false;
        };
        let Some(announced) = machine.room.as_ref() else {
            return true;
        };
        announced
            .room
            .holds
            .iter()
            .any(|hold| hold.entry_id == entry_id)
            || reservation
                .settles_after
                .is_none_or(|refused| announced.seq <= refused)
    }
}
