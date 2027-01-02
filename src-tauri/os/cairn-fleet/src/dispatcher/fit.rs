use cairn_common::executor_protocol::{
    fits, fits_offer, passes_protected_hold, AnnouncedRoom, HeadroomRoomHold, Need, Precedence,
    RoomShort,
};

use super::{hosts, Candidate, Dispatcher, Entry, IdleFallback, Standing};

impl Dispatcher {
    pub(super) fn idle_fallback_need(
        &self,
        entry: &Entry,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<Need> {
        let candidate = entry.waiting.candidates.get(executor_id)?;
        if candidate.away || candidate.idle_fallback != IdleFallback::Eligible {
            return None;
        }
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        if entry.refused_under(executor_id, announced.figures_seq)
            || self.fits_left(
                entry,
                executor_id,
                &announced.left,
                &candidate.need,
                now_unix_ms,
            )
        {
            return None;
        }
        let need = candidate.need.as_idle_fallback();
        self.fits_left(entry, executor_id, &announced.left, &need, now_unix_ms)
            .then_some(need)
    }

    pub(super) fn blocker<'a>(
        &'a self,
        entry: &'a Entry,
        executor_id: &str,
        now_unix_ms: u64,
    ) -> Option<&'a str> {
        let waiting = &entry.waiting;
        let here = waiting.candidates.get(executor_id)?;
        if !(waiting.may_spill
            || here.key.deferred && waiting.warm_home.as_deref() == Some(executor_id))
        {
            return None;
        }
        let disfavoured = here.key.disfavoured();
        let early = now_unix_ms < waiting.reserve_from_unix_ms;
        let fits_here = self
            .machines
            .get(executor_id)
            .and_then(|m| m.room.as_ref())
            .is_some_and(|a| self.fits_left(entry, executor_id, &a.left, &here.need, now_unix_ms));
        // WHY: The opening-frame grace is fixed; later frames or refusals cannot renew it.
        let preference_expired = fits_here && now_unix_ms >= entry.prefer_until_unix_ms;
        if preference_expired && !here.key.deferred {
            return None;
        }
        waiting
            .candidates
            .iter()
            .filter(|(id, better)| {
                better.key.order() < here.key.order()
                    && (waiting.may_spill || !better.key.deferred && self.can_release_on(entry, id))
                    && self
                        .machines
                        .get(*id)
                        .is_some_and(|machine| match &machine.room {
                            None => {
                                !preference_expired
                                    && disfavoured
                                    && early
                                    && (!fits_here || !better.away)
                                    && self.next_for_opening_room(entry, id, now_unix_ms)
                            }
                            Some(announced) => {
                                let silent = better.away
                                    || entry.turned_away_under(id, announced.figures_seq);
                                if here.key.deferred && !better.key.deferred {
                                    return !silent
                                        && !announced
                                            .room
                                            .closures
                                            .iter()
                                            .any(|closure| closure.scope.covers(&better.need))
                                        && !entry.refused_under(id, announced.figures_seq)
                                        && fits(&announced.capacity, &better.need).is_ok()
                                        && hosts(&announced.capacity, better).is_ok();
                                }
                                if fits_here {
                                    return !preference_expired
                                        && !silent
                                        && !entry.refused_under(id, announced.figures_seq)
                                        && self.fits_left(
                                            entry,
                                            id,
                                            &announced.left,
                                            &better.need,
                                            now_unix_ms,
                                        );
                                }
                                fits(&announced.capacity, &better.need).is_ok()
                                    && hosts(&announced.capacity, better).is_ok()
                                    && if silent {
                                        disfavoured && early
                                    } else {
                                        early || !entry.refused_under(id, announced.figures_seq)
                                    }
                            }
                        })
            })
            .min_by(|a, b| a.1.key.order().cmp(&b.1.key.order()).then(a.0.cmp(b.0)))
            .map(|(id, _)| id.as_str())
            .or_else(|| {
                if now_unix_ms >= entry.prefer_until_unix_ms {
                    return None;
                }
                waiting
                    .candidates
                    .iter()
                    .filter(|(id, better)| {
                        !better.away
                            && better.key.order() == here.key.order()
                            && better.preference.order() < here.preference.order()
                            && self.machines.get(*id).is_some_and(|m| m.room.is_none())
                            && self.next_for_opening_room(entry, id, now_unix_ms)
                    })
                    .min_by(|a, b| {
                        a.1.preference
                            .order()
                            .cmp(&b.1.preference.order())
                            .then(a.0.cmp(b.0))
                    })
                    .map(|(id, _)| id.as_str())
            })
    }

    pub(super) fn release_only(entry: &Entry, executor_id: &str) -> bool {
        entry
            .waiting
            .warm_home
            .as_deref()
            .is_some_and(|home| home != executor_id)
    }

    pub(super) fn can_release_on(&self, entry: &Entry, executor_id: &str) -> bool {
        let Some(home) = entry
            .waiting
            .warm_home
            .as_deref()
            .filter(|home| *home != executor_id)
        else {
            return true;
        };
        let candidate = &entry.waiting.candidates[executor_id];
        let Some(room) = self
            .machines
            .get(executor_id)
            .and_then(|machine| machine.room.as_ref())
        else {
            return false;
        };
        fits(&room.capacity, &candidate.need).is_ok()
            && hosts(&room.capacity, candidate).is_ok()
            && entry.waiting.candidates.get(home).is_none_or(|home| {
                (!candidate.key.clamped || home.key.clamped)
                    && (!candidate.key.deferred || home.key.deferred)
            })
    }

    fn next_for_opening_room(&self, entry: &Entry, executor_id: &str, now: u64) -> bool {
        self.eligible
            .get(executor_id)
            .into_iter()
            .flatten()
            .all(|id| {
                self.entries.get(id).is_none_or(|other| {
                    other.standing != Standing::Waiting
                        || other
                            .waiting
                            .candidates
                            .get(executor_id)
                            .is_none_or(|c| c.away)
                        || self.rank_on(other, executor_id, now)
                            <= self.rank_on(entry, executor_id, now)
                })
            })
    }

    pub(crate) fn can_take_room(
        &self,
        entry_id: &str,
        executor_id: &str,
        candidate: &Candidate,
        now: u64,
    ) -> bool {
        let Some(entry) = self.entries.get(entry_id) else {
            return false;
        };
        self.room(executor_id).is_some_and(|(seq, room, left)| {
            !candidate.away
                && !entry.refused_under(executor_id, seq)
                && hosts(&room.capacity(), candidate).is_ok()
                && self.fits_left(entry, executor_id, left, &candidate.need, now)
        })
    }

    pub(super) fn passed_hold<'a>(
        &'a self,
        entry: &Entry,
        executor_id: &str,
        left: &'a AnnouncedRoom,
        need: &Need,
        now_unix_ms: u64,
    ) -> Option<(&'a HeadroomRoomHold, &'a Need)> {
        let hold = left.holds.iter().find(|hold| hold.protected)?;
        let holder = self.entries.get(&hold.entry_id)?;
        let hold_need = &holder.waiting.candidates.get(executor_id)?.need;
        let waiting = &entry.waiting;
        let entitled = entry.reserved_here(executor_id)
            && waiting.horizon_unix_ms > now_unix_ms
            && self.reserve_from_on(entry, executor_id) <= now_unix_ms;
        let passes = hold.entry_id == waiting.entry_id
            || (!entry.yields_as_guest_to(holder, executor_id, now_unix_ms)
                && passes_protected_hold(
                    need.interactive,
                    entitled && !need.interactive && fits(&left.drained(), need).is_ok(),
                    (waiting.queued_at_unix_ms, &waiting.entry_id),
                    (holder.waiting.queued_at_unix_ms, &hold.entry_id),
                ));
        passes.then_some((hold, hold_need))
    }

    pub(super) fn fits_left(
        &self,
        entry: &Entry,
        executor_id: &str,
        left: &AnnouncedRoom,
        need: &Need,
        now_unix_ms: u64,
    ) -> bool {
        self.fit_left(entry, executor_id, left, need, now_unix_ms)
            .is_ok()
    }

    fn never_hosts(&self, entry: &Entry, executor_id: &str) -> Option<RoomShort> {
        let candidate = entry.waiting.candidates.get(executor_id)?;
        candidate.hosted.as_ref()?;
        let announced = self.machines.get(executor_id)?.room.as_ref()?;
        hosts(&announced.capacity, candidate).err()
    }

    #[allow(clippy::result_large_err)]
    pub(super) fn fit_left(
        &self,
        entry: &Entry,
        executor_id: &str,
        left: &AnnouncedRoom,
        need: &Need,
        now_unix_ms: u64,
    ) -> Result<(), RoomShort> {
        if let Some(short) = self.never_hosts(entry, executor_id) {
            return Err(short);
        }
        let precedence = match self.passed_hold(entry, executor_id, left, need, now_unix_ms) {
            Some((_, hold_need)) => Precedence::Passes(hold_need),
            None => Precedence::Behind,
        };
        fits_offer(left, need, precedence)?;
        if self.shared_memory.can_offer(
            &entry.waiting.entry_id,
            executor_id,
            self.machines.get(executor_id).map_or(0, |m| m.generation),
            need.budget_memory_bytes,
            need.memory_bytes,
            need.interactive && !need.compile,
            now_unix_ms,
        ) {
            return Ok(());
        }
        Err(RoomShort::Closed(
            cairn_common::executor_protocol::RoomClosure {
                scope: cairn_common::executor_protocol::RoomScope::Everything,
                reason: cairn_common::executor_protocol::DeclineReason::Capacity,
                detail: Some(self.shared_memory.hold_detail(executor_id, now_unix_ms)),
                disk: None,
                conditions: Vec::new(),
            },
        ))
    }
}
