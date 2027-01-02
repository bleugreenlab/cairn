use std::collections::HashMap;

use cairn_common::executor_protocol::{AnnouncedRoom, RoomShort};

#[cfg(any(test, feature = "test-utils"))]
use crate::seat::Seat;

use super::{Candidate, Dispatcher, EntryId, MachineId, Standing, Work};

impl Dispatcher {
    pub fn take_work(&mut self) -> Work {
        std::mem::take(&mut self.work)
    }

    pub fn contains(&self, entry_id: &str) -> bool {
        self.entries.contains_key(entry_id)
    }

    pub(crate) fn is_waiting(&self, entry_id: &str) -> bool {
        self.entries
            .get(entry_id)
            .is_some_and(|entry| entry.standing == Standing::Waiting)
    }

    pub fn expiring(&self, now_unix_ms: u64) -> Vec<EntryId> {
        self.deadlines
            .iter()
            .take_while(|(at, _)| *at <= now_unix_ms)
            .filter(|(_, entry_id)| {
                self.entries
                    .get(entry_id)
                    .is_some_and(|entry| now_unix_ms >= entry.waiting.horizon_unix_ms)
            })
            .map(|(_, entry_id)| entry_id.clone())
            .collect()
    }

    pub fn next_deadline(&self) -> Option<u64> {
        self.deadlines.first().map(|(at, _)| *at)
    }

    pub fn declined_at(&self, entry_id: &str, executor_id: &str) -> Option<u64> {
        self.entries
            .get(entry_id)?
            .declined_at
            .get(executor_id)
            .copied()
    }

    pub fn reserved_on(&self, entry_id: &str) -> Option<&str> {
        self.entries
            .get(entry_id)?
            .reserved_on
            .as_ref()
            .map(|reservation| reservation.executor_id.as_str())
    }

    pub fn hold_lost(&self, entry_id: &str, executor_id: &str) -> Option<u64> {
        let entry = self.entries.get(entry_id)?;
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        let lost = *entry.hold_lost.get(executor_id)?;
        (!entry.reserved_here(executor_id) && lost >= announced.figures_seq).then_some(lost)
    }

    pub fn reserved_on_link(&self, executor_id: &str, generation: u64) -> Vec<EntryId> {
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .filter(|entry_id| {
                self.entries
                    .get(*entry_id)
                    .and_then(|entry| entry.reserved_on.as_ref())
                    .is_some_and(|reservation| {
                        reservation.executor_id == executor_id
                            && reservation.generation == generation
                    })
            })
            .cloned()
            .collect()
    }

    pub fn refusal_stands(&self, entry_id: &str, executor_id: &str) -> bool {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return false;
        };
        entry.refused_under(executor_id, announced.figures_seq)
    }

    pub fn turned_away_stands(&self, entry_id: &str, executor_id: &str) -> bool {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return false;
        };
        entry.waiting.candidates.contains_key(executor_id)
            && entry.turned_away_under(executor_id, announced.figures_seq)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn seat_of(&self, entry_id: &str) -> Option<(Seat, u64)> {
        self.entries
            .get(entry_id)
            .map(|entry| (entry.waiting.seat, entry.waiting.reserve_from_unix_ms))
    }

    #[cfg(test)]
    pub fn entitled_waiting(&self) -> HashMap<EntryId, Option<MachineId>> {
        self.entitled
            .iter()
            .filter_map(|entry_id| {
                let entry = self.entries.get(entry_id)?;
                (entry.standing == Standing::Waiting).then(|| {
                    (
                        entry_id.clone(),
                        entry
                            .reserved_on
                            .as_ref()
                            .map(|reservation| reservation.executor_id.clone()),
                    )
                })
            })
            .collect()
    }

    pub fn room_since(&self, executor_id: &str) -> Option<u64> {
        self.machines
            .get(executor_id)?
            .room
            .as_ref()
            .map(|announced| announced.since_unix_ms)
    }

    pub fn shortfall(
        &self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<Result<(), RoomShort>> {
        let entry = self.entries.get(entry_id)?;
        let need = &entry.waiting.candidates.get(executor_id)?.need;
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        Some(self.fit_left(entry, executor_id, &announced.left, need, now_unix_ms))
    }

    pub fn held_off_by(&self, entry_id: &str, executor_id: &str, now_unix_ms: u64) -> Option<&str> {
        let entry = self.entries.get(entry_id)?;
        self.blocker(entry, executor_id, now_unix_ms)
    }

    pub fn first_room_wait(
        &self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<(u64, &'static str, u64)> {
        let entry = self.entries.get(entry_id)?;
        let by = self.blocker(entry, executor_id, now_unix_ms)?;
        let here = entry.waiting.candidates.get(executor_id)?;
        let preferred = entry.waiting.candidates.get(by)?;
        if here.key.deferred
            && !preferred.key.deferred
            && self.machines.get(by).is_some_and(|m| m.room.is_some())
        {
            return None;
        }
        let reason = if here.key.order() != preferred.key.order() {
            "memory capacity"
        } else if here.preference.restart_demoted != preferred.preference.restart_demoted {
            "surviving runner restarts"
        } else if here.preference.role_affinity != preferred.preference.role_affinity {
            "its dedicated service or publication role"
        } else {
            "its live scratch holder"
        };
        Some((
            entry.prefer_until_unix_ms.saturating_sub(now_unix_ms),
            reason,
            entry.prefer_until_unix_ms,
        ))
    }

    pub fn room(&self, executor_id: &str) -> Option<(u64, &AnnouncedRoom, &AnnouncedRoom)> {
        self.machines
            .get(executor_id)?
            .room
            .as_ref()
            .map(|announced| (announced.seq, &announced.room, &announced.left))
    }

    pub fn waiting_on(&self, executor_id: &str) -> Vec<(EntryId, u64)> {
        let Some(eligible) = self.eligible.get(executor_id) else {
            return Vec::new();
        };
        let mut waiting: Vec<(EntryId, u64)> = eligible
            .iter()
            .filter_map(|id| {
                let entry = self.entries.get(id)?;
                (entry.standing == Standing::Waiting)
                    .then(|| (id.clone(), entry.waiting.queued_at_unix_ms))
            })
            .collect();
        waiting.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        waiting
    }

    pub fn holds_on(
        &self,
        entry_id: &str,
        executor_id: &str,
    ) -> Vec<cairn_common::executor_protocol::RoomClosure> {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return Vec::new();
        };
        let Some(candidate) = entry.waiting.candidates.get(executor_id) else {
            return Vec::new();
        };
        announced
            .room
            .closures
            .iter()
            .filter(|closure| closure.scope.covers(&candidate.need))
            .cloned()
            .collect()
    }

    pub fn holds_of(
        &self,
        entry_id: &str,
    ) -> Vec<(
        MachineId,
        u64,
        Vec<cairn_common::executor_protocol::RoomClosure>,
    )> {
        let Some(entry) = self
            .entries
            .get(entry_id)
            .filter(|entry| entry.standing == Standing::Waiting)
        else {
            return Vec::new();
        };
        entry
            .waiting
            .candidates
            .keys()
            .filter_map(|executor_id| {
                let machine = self.machines.get(executor_id)?;
                machine.room.as_ref()?;
                Some((
                    executor_id.clone(),
                    machine.generation,
                    self.holds_on(entry_id, executor_id),
                ))
            })
            .collect()
    }

    pub fn candidates(&self, entry_id: &str) -> Option<&HashMap<MachineId, Candidate>> {
        self.entries
            .get(entry_id)
            .map(|entry| &entry.waiting.candidates)
    }

    pub fn generation(&self, executor_id: &str) -> Option<u64> {
        self.machines
            .get(executor_id)
            .map(|machine| machine.generation)
    }

    #[cfg(test)]
    pub(crate) fn compile_pin(&self, entry_id: &str) -> Option<&str> {
        self.entries
            .get(entry_id)?
            .waiting
            .pinned_interactive_compile
            .as_deref()
    }

    pub fn offered_on(&self, executor_id: &str) -> Vec<EntryId> {
        let mut offered: Vec<EntryId> = self
            .entries
            .iter()
            .filter(|(_, entry)| {
                entry.handoff.is_none()
                    && matches!(&entry.standing, Standing::Assigned { executor_id: on, .. } if on == executor_id)
            })
            .map(|(entry_id, _)| entry_id.clone())
            .collect();
        offered.sort();
        offered
    }

    pub fn kept_after_second_refusal(
        &self,
        entry_id: &str,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> bool {
        let (Some(entry), Some(announced)) = (
            self.entries.get(entry_id),
            self.machines
                .get(executor_id)
                .and_then(|machine| machine.room.as_ref()),
        ) else {
            return false;
        };
        let Some(candidate) = entry.waiting.candidates.get(executor_id) else {
            return false;
        };
        !announced.refused.is_empty()
            && !self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            )
            && self.fits_left(
                entry,
                executor_id,
                &announced.left_without_refused(),
                &candidate.need,
                now_unix_ms,
            )
    }
}
