use super::{Dispatcher, Effects, MachineId, Standing};

impl Dispatcher {
    pub fn decline(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        seq: u64,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let attached = self.machines.get(executor_id).map(|m| m.generation);
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        let given_by_attached = match &entry.standing {
            Standing::Assigned {
                executor_id: on,
                generation,
                ..
            } if on == executor_id => attached == Some(*generation),
            _ => attached.is_some(),
        };
        if given_by_attached {
            let held = entry
                .declined_at
                .entry(executor_id.to_string())
                .or_insert(0);
            *held = (*held).max(seq);
        }
        if let Some(reservation) = entry.reserved_on.as_mut().filter(|reservation| {
            reservation.executor_id == executor_id && reservation.settles_after.is_none()
        }) {
            reservation.settles_after = Some(seq);
        }
        if matches!(&entry.standing, Standing::Assigned { executor_id: on, .. } if on != executor_id)
        {
            return Effects::default();
        }
        let standing = std::mem::replace(&mut entry.standing, Standing::Waiting);
        if !matches!(&standing, Standing::Assigned { executor_id: on, .. } if on == executor_id) {
            return self.offer_ended(entry_id, standing, now_unix_ms, admit);
        }
        let returned = self.refuse_share(entry_id, standing);
        let mut effects = self.place(entry_id, now_unix_ms, admit);
        if let Some(executor_id) = returned {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
        }
        effects
    }

    fn refuse_share(&mut self, entry_id: &str, standing: Standing) -> Option<MachineId> {
        let Standing::Assigned {
            executor_id,
            generation,
        } = standing
        else {
            return None;
        };
        let announced = self
            .machines
            .get_mut(&executor_id)
            .filter(|machine| machine.generation == generation)?
            .room
            .as_mut()?;
        let removed = announced.pending_cells.remove(entry_id).is_some();
        let Some(share) = announced.offered.remove(entry_id) else {
            return removed.then(|| {
                announced.recharge();
                executor_id
            });
        };
        announced.refusals = announced.refusals.saturating_add(1);
        if announced.refusals > 1 {
            announced.refused.push(share);
            announced.recharge();
            return None;
        }
        announced.recharge();
        Some(executor_id)
    }

    fn keep_claimed(&mut self, entry_id: &str, standing: Standing) {
        if let Standing::Assigned {
            executor_id,
            generation,
        } = &standing
        {
            self.shared_memory
                .mark_granted(entry_id, executor_id, *generation);
        }
        let Standing::Assigned {
            executor_id,
            generation,
        } = standing
        else {
            return;
        };
        if let Some(announced) = self
            .machines
            .get_mut(&executor_id)
            .filter(|machine| machine.generation == generation)
            .and_then(|machine| machine.room.as_mut())
        {
            announced.refusals = 0;
            if let Some(debit) = announced.pending_cells.remove(entry_id) {
                if !announced.accounts_for_claim(entry_id) {
                    announced.claimed_cells.push(debit);
                }
            }
            if let Some(share) = announced.offered.remove(entry_id) {
                announced.claimed.push(share);
            }
        }
    }

    pub fn requeue(
        &mut self,
        entry_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let Some(entry) = self.entries.get_mut(entry_id) else {
            return Effects::default();
        };
        if entry.handoff.is_some() {
            return Effects::default();
        }
        let standing = std::mem::replace(&mut entry.standing, Standing::Waiting);
        let mut unheld = None;
        if let Standing::Assigned { executor_id, .. } = &standing {
            unheld = entry.reserved_on.take_if(|reservation| {
                reservation.executor_id == *executor_id && reservation.settles_after.is_none()
            });
        }
        let mut effects = self.offer_ended(entry_id, standing, now_unix_ms, admit);
        if let Some(reservation) = unheld {
            effects.absorb(self.place_guests_on(&reservation.executor_id, now_unix_ms, admit));
        }
        effects
    }

    fn offer_ended(
        &mut self,
        entry_id: &str,
        standing: Standing,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let returned = self.give_back(entry_id, standing);
        let mut effects = self.place(entry_id, now_unix_ms, admit);
        if let Some(executor_id) = returned {
            effects.absorb(self.walk(&executor_id, now_unix_ms, admit));
        }
        effects
    }

    pub(super) fn give_back(&mut self, entry_id: &str, standing: Standing) -> Option<MachineId> {
        let Standing::Assigned {
            executor_id,
            generation,
        } = standing
        else {
            return None;
        };
        let announced = self
            .machines
            .get_mut(&executor_id)
            .filter(|machine| machine.generation == generation)?
            .room
            .as_mut()?;
        let removed = announced.pending_cells.remove(entry_id).is_some();
        if announced.offered.remove(entry_id).is_none() && !removed {
            return None;
        }
        announced.recharge();
        Some(executor_id)
    }

    pub fn claimed(
        &mut self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
        admit: &mut impl FnMut(&str, &str) -> bool,
    ) -> Effects {
        let mut effects = Effects::default();
        let Some(entry) = self.remove(entry_id) else {
            return effects;
        };
        let machines: Vec<_> = entry.waiting.candidates.keys().cloned().collect();
        effects.absorb(self.place_ungated(
            &machines,
            entry.waiting.pinned_interactive_compile.as_deref(),
            now_unix_ms,
            admit,
        ));
        if let Some(reserved) = entry
            .reserved_on
            .map(|reservation| reservation.executor_id)
            .filter(|reserved| reserved != executor_id)
        {
            let generation = self.machines.get(&reserved).map_or(0, |m| m.generation);
            effects
                .released
                .push((entry_id.to_string(), reserved, generation));
        }
        if matches!(&entry.standing, Standing::Assigned { executor_id: on, .. } if on == executor_id)
        {
            self.keep_claimed(entry_id, entry.standing);
        }
        effects
    }
}
