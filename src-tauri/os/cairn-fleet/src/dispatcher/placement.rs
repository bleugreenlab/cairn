use std::cmp::Reverse;

use cairn_common::executor_protocol::{AnnouncedRoom, Need, ProvisioningRoomHold, QueueRank};

use super::{
    Assignment, CellDebit, Dispatcher, Effects, EntryId, MachineId, Reservation, Standing, Taken,
    Unpinned, WARM_HANDOFF_MS,
};

fn left_after(room: &AnnouncedRoom, need: &Need) -> u64 {
    let mut after = room.clone();
    after.charge(need);
    if need.compile {
        after.cores.free()
    } else {
        after.memory.map_or(0, |memory| memory.free_bytes())
    }
}

impl Dispatcher {
    fn record_warm_handoff(&mut self, assignment: Assignment, now_unix_ms: u64) -> Unpinned {
        let Assignment {
            entry_id,
            executor_id,
            shared_charge_id,
            ..
        } = assignment;
        let entry = &self.entries[&entry_id];
        let home = entry
            .waiting
            .warm_home
            .as_ref()
            .and_then(|home| entry.waiting.candidates.get(home).map(|c| (home, c)));
        let home_need = home.map(|(_, candidate)| candidate.need.clone());
        let home_key = home.map(|(_, candidate)| candidate.key).unwrap_or_default();
        let target_key = entry
            .waiting
            .candidates
            .get(&executor_id)
            .map(|candidate| candidate.key)
            .unwrap_or_default();
        let deadline = now_unix_ms.saturating_add(WARM_HANDOFF_MS);
        self.entries.get_mut(&entry_id).unwrap().handoff = Some((deadline, shared_charge_id));
        self.deadlines.insert((deadline, entry_id.clone()));
        Unpinned {
            entry_id,
            executor_id,
            home_need,
            home_clamped: home_key.clamped && !target_key.clamped && !target_key.deferred,
            home_deferred: home_key.deferred && !target_key.deferred,
        }
    }

    pub(super) fn place_behind(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut behind: Vec<((u8, bool, QueueRank), EntryId)> = self
            .eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                let candidate = entry.waiting.candidates.get(executor_id)?;
                let here = (candidate.key.order(), candidate.preference.order());
                (entry.standing == Standing::Waiting
                    && entry.waiting.may_spill
                    && entry
                        .waiting
                        .candidates
                        .values()
                        .any(|other| (other.key.order(), other.preference.order()) > here))
                .then(|| {
                    (
                        self.rank_on(entry, executor_id, now_unix_ms),
                        entry_id.clone(),
                    )
                })
            })
            .collect();
        behind.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        for (_, entry_id) in behind {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        effects
    }

    pub(super) fn walk(
        &mut self,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.work.passes += 1;
        let Some(machine) = self.machines.get(executor_id) else {
            return Effects::default();
        };
        let Some(announced) = machine.room.as_ref() else {
            return Effects::default();
        };
        let mut fitting = Vec::new();
        let mut fallback = Vec::new();
        for entry_id in self.eligible.get(executor_id).into_iter().flatten() {
            let Some(entry) = self.entries.get(entry_id) else {
                continue;
            };
            if entry.standing != Standing::Waiting
                || entry.refused_under(executor_id, announced.figures_seq)
            {
                continue;
            }
            let Some(candidate) = entry
                .waiting
                .candidates
                .get(executor_id)
                .filter(|candidate| !candidate.away)
            else {
                continue;
            };
            self.work.fit_evaluations += 1;
            if self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            ) && self.blocker(entry, executor_id, now_unix_ms).is_none()
            {
                fitting.push((
                    self.rank_on(entry, executor_id, now_unix_ms),
                    entry_id.clone(),
                ));
            } else if self
                .idle_fallback_need(entry, executor_id, now_unix_ms)
                .is_some()
            {
                fallback.push((
                    self.rank_on(entry, executor_id, now_unix_ms),
                    entry_id.clone(),
                ));
            }
        }
        fitting.sort_by(|a, b| b.cmp(a));
        fallback.sort_by(|a, b| b.cmp(a));
        let mut effects = Effects::default();
        let mut turned = Vec::new();
        for (_, entry_id) in fitting {
            self.work.fit_evaluations += 1;
            let Some(entry) = self
                .entries
                .get(&entry_id)
                .filter(|entry| entry.standing == Standing::Waiting)
            else {
                continue;
            };
            let Some(candidate) = entry
                .waiting
                .candidates
                .get(executor_id)
                .filter(|candidate| !candidate.away)
            else {
                continue;
            };
            let Some((generation, announced)) = self
                .machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref().map(|room| (machine.generation, room)))
            else {
                continue;
            };
            if entry.refused_under(executor_id, announced.figures_seq) {
                continue;
            }
            let seq = announced.seq;
            let need = candidate.need.clone();
            let left = &announced.left;
            if !self.fits_left(entry, executor_id, left, &need, now_unix_ms)
                || self.precedence_waits(entry, executor_id, now_unix_ms, admit)
            {
                continue;
            }
            let here = candidate;
            if Self::release_only(entry, executor_id)
                || entry.waiting.candidates.iter().any(|(id, other)| {
                    !other.away
                        && (other.key.order() < here.key.order()
                            || (other.key.order() == here.key.order()
                                && other.preference.order() < here.preference.order()))
                        && self.machines.contains_key(id)
                })
            {
                effects.absorb(self.place(&entry_id, now_unix_ms, admit));
                continue;
            }
            if !admit(&entry_id, executor_id) {
                if self.turn_away(&entry_id, executor_id) {
                    turned.push(entry_id);
                }
                continue;
            }
            let assigned = self.assign(
                &entry_id,
                executor_id,
                generation,
                seq,
                &need,
                false,
                now_unix_ms,
            );
            effects.absorb(self.then_place_guests(assigned, now_unix_ms, admit));
        }
        for entry_id in turned {
            effects.absorb(self.place(&entry_id, now_unix_ms, admit));
        }
        for (_, entry_id) in fallback {
            if self
                .entries
                .get(&entry_id)
                .is_some_and(|entry| entry.standing == Standing::Waiting)
            {
                effects.absorb(self.place(&entry_id, now_unix_ms, admit));
            }
        }
        effects
    }

    pub(super) fn walk_held_for(
        &mut self,
        entry_id: &str,
        machines: Vec<MachineId>,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        for executor_id in machines {
            let held = self
                .machines
                .get(&executor_id)
                .and_then(|machine| machine.room.as_ref())
                .is_some_and(|announced| {
                    announced
                        .left
                        .holds
                        .iter()
                        .any(|hold| hold.protected && hold.entry_id == entry_id)
                });
            if held {
                effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
            }
        }
        effects
    }

    pub(super) fn place(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        self.work.passes += 1;
        let Some(entry) = self.entries.get(entry_id) else {
            return Effects::default();
        };
        if entry.standing != Standing::Waiting || entry.handoff.is_some() {
            return Effects::default();
        }
        type Fitting = (
            (bool, Reverse<Option<Option<u64>>>, bool),
            (bool, bool, bool, bool),
            u64,
            MachineId,
            u64,
            u64,
            Need,
        );
        let mut fitting: Vec<Fitting> = Vec::new();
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
            if entry.refused_under(executor_id, announced.figures_seq) {
                continue;
            }
            self.work.fit_evaluations += 1;
            if self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            ) {
                fitting.push((
                    candidate.key.order(),
                    (
                        candidate.preference.restart_demoted,
                        !candidate.preference.role_affinity,
                        !candidate.preference.scratch_holder,
                        !candidate.warm,
                    ),
                    left_after(&announced.left, &candidate.need),
                    executor_id.clone(),
                    machine.generation,
                    announced.seq,
                    candidate.need.clone(),
                ));
            }
        }
        fitting.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then(a.1.cmp(&b.1))
                .then(b.2.cmp(&a.2))
                .then(a.3.cmp(&b.3))
        });
        if let Some(home) = entry.waiting.warm_home.clone() {
            let safety = |fit: &Fitting| (fit.0 .0, fit.0 .2);
            if let Some(at) = fitting.iter().position(|fit| fit.3 == home) {
                let home_fit = fitting.remove(at);
                let at_home = safety(&home_fit);
                let (mut ordered, rest): (Vec<Fitting>, Vec<Fitting>) =
                    fitting.into_iter().partition(|fit| safety(fit) < at_home);
                ordered.push(home_fit);
                ordered.extend(rest);
                fitting = ordered;
            }
        }
        for (_, _, _, executor_id, generation, seq, need) in fitting {
            if self
                .blocker(&self.entries[entry_id], &executor_id, now_unix_ms)
                .is_some()
                || self.precedence_waits(&self.entries[entry_id], &executor_id, now_unix_ms, admit)
            {
                continue;
            }
            if admit(entry_id, &executor_id) {
                let assigned = self.assign(
                    entry_id,
                    &executor_id,
                    generation,
                    seq,
                    &need,
                    false,
                    now_unix_ms,
                );
                return self.then_place_guests(assigned, now_unix_ms, admit);
            }
            self.turn_away(entry_id, &executor_id);
        }
        if let Some(effects) = self.place_idle_fallback(entry_id, now_unix_ms, admit) {
            return effects;
        }
        self.reserve(entry_id, now_unix_ms, admit)
    }

    fn place_idle_fallback(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Option<Effects> {
        let entry = self.entries.get(entry_id)?;
        if entry.standing != Standing::Waiting {
            return None;
        }
        type Fallback = (
            (bool, Reverse<Option<Option<u64>>>, bool),
            (bool, bool, bool, bool),
            MachineId,
            u64,
            u64,
            Need,
        );
        let mut fallback: Vec<Fallback> = entry
            .waiting
            .candidates
            .iter()
            .filter(|(executor_id, _)| self.can_release_on(entry, executor_id))
            .filter_map(|(executor_id, candidate)| {
                let need = self.idle_fallback_need(entry, executor_id, now_unix_ms)?;
                let machine = self.machines.get(executor_id)?;
                Some((
                    candidate.key.order(),
                    (
                        candidate.preference.restart_demoted,
                        !candidate.preference.role_affinity,
                        !candidate.preference.scratch_holder,
                        !candidate.warm,
                    ),
                    executor_id.clone(),
                    machine.generation,
                    machine.room.as_ref()?.seq,
                    need,
                ))
            })
            .collect();
        self.work.fit_evaluations += fallback.len() as u64;
        fallback.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
        for (_, _, executor_id, generation, seq, need) in fallback {
            if self
                .blocker(&self.entries[entry_id], &executor_id, now_unix_ms)
                .is_some()
                || self.precedence_waits(&self.entries[entry_id], &executor_id, now_unix_ms, admit)
            {
                continue;
            }
            if admit(entry_id, &executor_id) {
                let assigned = self.assign(
                    entry_id,
                    &executor_id,
                    generation,
                    seq,
                    &need,
                    false,
                    now_unix_ms,
                );
                return Some(self.then_place_guests(assigned, now_unix_ms, admit));
            }
            self.turn_away(entry_id, &executor_id);
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn assign(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
        seq: u64,
        need: &Need,
        reserve: bool,
        now_unix_ms: u64,
    ) -> Effects {
        let mut effects = Effects::default();
        let releases_warmth = Self::release_only(&self.entries[entry_id], executor_id);
        let Ok(shared_charge_id) = self.shared_memory.charge_offer(
            entry_id,
            executor_id,
            generation,
            need.budget_memory_bytes,
            need.memory_bytes,
            need.interactive && !need.compile,
            reserve && !releases_warmth,
            now_unix_ms,
        ) else {
            return effects;
        };
        let share = if reserve && !releases_warmth {
            None
        } else {
            let entry = &self.entries[entry_id];
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref())
                .map(|announced| Taken {
                    need: need.clone(),
                    hold: self
                        .passed_hold(entry, executor_id, &announced.left, need, now_unix_ms)
                        .filter(|(hold, _)| hold.entry_id == entry_id)
                        .map(|(hold, hold_need)| (hold.clone(), hold_need.clone())),
                })
        };
        if let Some(announced) = self
            .machines
            .get_mut(executor_id)
            .and_then(|machine| machine.room.as_mut())
        {
            if let Some(share) = share {
                announced.offered.insert(entry_id.to_string(), share);
            }
            // WHY: a peer whose room carries no cell room never names its claims
            // in a frame, so a debit taken on it would outlive every claim.
            if let Some(project_id) = need
                .provisions
                .as_ref()
                .filter(|_| announced.room.cell_room.is_some())
            {
                let debit = if let Some(pool) = announced.left.warm_cell_index(need) {
                    let pool = &announced.left.cell_room.as_ref().unwrap().warm[pool];
                    CellDebit::Warm {
                        project_id: pool.project_id.clone(),
                        repository_key: pool.repository_key.clone(),
                    }
                } else {
                    CellDebit::Cold(ProvisioningRoomHold {
                        project_id: project_id.clone(),
                        request_id: entry_id.to_string(),
                        since_unix_ms: now_unix_ms,
                    })
                };
                announced.pending_cells.insert(entry_id.to_string(), debit);
            }
            announced.recharge();
        }
        let entry = &self.entries[entry_id];
        let authorized_from_unix_ms = (reserve || entry.reserved_here(executor_id))
            .then(|| self.reserve_from_on(entry, executor_id));
        let entry = self
            .entries
            .get_mut(entry_id)
            .expect("assigning a held entry");
        entry.turned_away.remove(executor_id);
        entry.standing = Standing::Assigned {
            executor_id: executor_id.to_string(),
            generation,
        };
        if reserve && !releases_warmth {
            entry.reserved_on = Some(Reservation {
                executor_id: executor_id.to_string(),
                generation,
                settles_after: None,
                confirmed: false,
            });
            entry.hold_lost.remove(executor_id);
        } else if let Some(reserved) = entry
            .reserved_on
            .take_if(|reservation| reservation.executor_id != executor_id)
        {
            let generation = self
                .machines
                .get(&reserved.executor_id)
                .map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved.executor_id, generation));
        }
        let assignment = Assignment {
            entry_id: entry_id.to_string(),
            executor_id: executor_id.to_string(),
            generation,
            seq,
            reserve,
            authorized_from_unix_ms,
            shared_charge_id,
            admission: need.admission,
        };
        // WHY: A headroom offer can become a claim if room opens in flight.
        // The detached retry, not the fenced home attempt, makes the peer offer.
        if releases_warmth {
            effects
                .unpinned
                .push(self.record_warm_handoff(assignment, now_unix_ms));
        } else {
            effects.assigned.push(assignment);
        }
        effects
    }
}
