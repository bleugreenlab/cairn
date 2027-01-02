use super::dispatch::room_refusal;
use super::facts::away_for_now;
use super::wording::{
    describe_hold, describe_room_short, drain_sentence, room_short_reason, short_of_memory,
    standing_shortfall, standing_words,
};
use crate::candidate_survey::survey_candidates;
use crate::connection::{candidate_rejection, executor_public_name, ExecutorConnectionState};
use crate::dispatcher::Dispatcher;
use crate::eligibility::PlacementScope;
use crate::placement_state::{
    CheckCandidateStatus, CheckDispatchDecline, CheckPlacementAccount, CheckPlacementCandidate,
    PinnedPlacement, PlacementState, SupersededDecline,
};
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms};
use cairn_common::executor_protocol::{
    EnrolledRemote, PlacementRejection, PlacementRejectionReason,
};
use std::collections::{HashMap, HashSet};

pub struct MachineRow {
    pub executor_id: String,
    drain_blockers: Vec<cairn_common::executor_protocol::DrainBlocker>,
    room_short: Option<PlacementRejectionReason>,
    pub candidate: CheckPlacementCandidate,
}

impl MachineRow {
    pub fn recorded(&self, now: u64) -> PlacementRejection {
        self.rejection(
            self.room_short
                .clone()
                .unwrap_or_else(|| self.candidate.status.rejection_reason(now)),
        )
    }

    pub fn rejection(&self, reason: PlacementRejectionReason) -> PlacementRejection {
        PlacementRejection {
            unreadable_memory: self.candidate.unreadable_memory.clone(),
            drain_blockers: self.drain_blockers.clone(),
            prediction: None,
            executor_name: self.candidate.executor_name.clone(),
            executor_id: self.executor_id.clone(),
            reason,
        }
    }
}

pub struct AccountRows {
    pub rows: Vec<MachineRow>,
    pinned_elsewhere: Vec<String>,
}

pub fn account_rows<H>(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    placing: &PlacementState<H>,
    entry_id: &str,
    declines: &HashMap<String, queue::EntryDecline>,
    offered_to: Option<&str>,
    now: u64,
) -> Option<AccountRows> {
    let pending = placing.pending.get(entry_id)?;
    let core = &placing.core;
    let candidates = core.candidates(entry_id)?;
    let scope = PlacementScope::of(&pending.request);
    let name_of = |executor_id: &str| {
        connections
            .get(executor_id)
            .map_or_else(|| executor_id.to_string(), executor_public_name)
    };
    let superseded = |executor_id: &str, name: &str, standing: bool| {
        let decline = declines.get(executor_id).filter(|_| !standing)?;
        Some(SupersededDecline {
            decline: CheckDispatchDecline::from_entry(name, decline),
            current_seq: core.room(executor_id).map(|(seq, _, _)| seq),
        })
    };
    let mut rows = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut ids: Vec<&String> = candidates.keys().collect();
    ids.sort();
    for executor_id in ids {
        seen.insert(executor_id.clone());
        let name = name_of(executor_id);
        let machine = connections
            .get(executor_id.as_str())
            .filter(|machine| core.generation(executor_id) == Some(machine.generation));
        let room = core.room(executor_id);
        let standing = core
            .declined_at(entry_id, executor_id)
            .filter(|_| core.refusal_stands(entry_id, executor_id));
        let mut drain_blockers = Vec::new();
        let mut room_short = None;
        let away = connections.get(executor_id.as_str()).and_then(|machine| {
            candidate_rejection(machine, scope, now)
                .filter(away_for_now)
                .map(|reason| (machine, reason))
        });
        let status = match (machine, away) {
            (_, Some((away, reason))) => {
                drain_blockers.clone_from(&away.drain_blockers);
                CheckCandidateStatus::Away {
                    sentence: drain_sentence(&name, &away.drain_blockers),
                    reason,
                }
            }
            (None, None) => {
                CheckCandidateStatus::NotOffered(PlacementRejectionReason::ConnectionClosed)
            }
            (Some(_), None) if offered_to == Some(executor_id.as_str()) => {
                CheckCandidateStatus::Offered
            }
            (Some(machine), None) => match candidate_rejection(machine, scope, now) {
                Some(PlacementRejectionReason::ConnectionStale { .. }) => {
                    CheckCandidateStatus::LinkStale {
                        since_unix_ms: machine.last_progress_unix_ms,
                    }
                }
                Some(reason) => CheckCandidateStatus::NotOffered(reason),
                None => match room {
                    None => CheckCandidateStatus::RoomNotAnnounced {
                        attached_at_unix_ms: placing.attached_at.get(executor_id).copied(),
                    },
                    Some((seq, announced, left)) => {
                        if let Some(declined) = standing {
                            match declines.get(executor_id.as_str()).filter(|decline| {
                                core.generation(executor_id) == Some(decline.generation)
                            }) {
                                Some(decline) => CheckCandidateStatus::Declined(
                                    CheckDispatchDecline::from_entry(&name, decline),
                                ),
                                None => {
                                    CheckCandidateStatus::OfferUndelivered { room_seq: declined }
                                }
                            }
                        } else if core.reserved_on(entry_id) == Some(executor_id.as_str()) {
                            CheckCandidateStatus::HoldingRoom {
                                room_seq: seq,
                                hold: announced
                                    .holds
                                    .iter()
                                    .find(|hold| hold.entry_id == entry_id)
                                    .map(describe_hold),
                            }
                        } else if let Some(room_seq) = core.hold_lost(entry_id, executor_id) {
                            CheckCandidateStatus::HoldLost { room_seq }
                        } else {
                            match core.shortfall(entry_id, executor_id, now) {
                                Some(Err(_))
                                    if core.kept_after_second_refusal(
                                        entry_id,
                                        executor_id,
                                        now,
                                    ) =>
                                {
                                    CheckCandidateStatus::RefusedTwice { room_seq: seq }
                                }
                                Some(Err(short)) => {
                                    let candidate = &candidates[executor_id];
                                    let need = &candidate.need;
                                    let capacity = announced.capacity();
                                    let never = standing_shortfall(candidate, &capacity);
                                    room_short = match &never {
                                        Some((_, judged)) if !std::ptr::eq(*judged, need) => None,
                                        _ => room_short_reason(&short, need),
                                    };
                                    let (needs, memory, never_fits) = match never {
                                        Some((capacity_short, judged)) => (
                                            standing_words(&capacity_short, judged, &capacity),
                                            short_of_memory(&capacity_short, judged, &capacity),
                                            true,
                                        ),
                                        None => (
                                            describe_room_short(&short, need, left),
                                            short_of_memory(&short, need, left),
                                            false,
                                        ),
                                    };
                                    let needs = match pending
                                        .resolved
                                        .get(executor_id)
                                        .filter(|_| memory)
                                    {
                                        Some(resolved) => {
                                            format!("{needs} ({})", resolved.memory_basis())
                                        }
                                        None => needs,
                                    };
                                    CheckCandidateStatus::NoRoomFits {
                                        needs,
                                        never_fits,
                                        room_seq: seq,
                                        since_unix_ms: core.room_since(executor_id).unwrap_or(0),
                                    }
                                }
                                _ => {
                                    let held_off = core.held_off_by(entry_id, executor_id, now);
                                    match (
                                        held_off,
                                        room_refusal(machine, pending, executor_id, now),
                                    ) {
                                        (Some(better), _) => CheckCandidateStatus::WaitsFor {
                                            executor_name: name_of(better),
                                            room_seq: seq,
                                            first_room: core.first_room_wait(
                                                entry_id,
                                                executor_id,
                                                now,
                                            ),
                                        },
                                        (None, Some(reason)) => {
                                            CheckCandidateStatus::NotOffered(reason)
                                        }
                                        (None, None) => {
                                            CheckCandidateStatus::Fits { room_seq: seq }
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
            },
        };
        rows.push(MachineRow {
            executor_id: executor_id.clone(),
            drain_blockers,
            room_short,
            candidate: CheckPlacementCandidate {
                unreadable_memory: pending
                    .resolved
                    .get(executor_id)
                    .map(|resolved| resolved.rationale.unreadable_memory.clone())
                    .unwrap_or_default(),
                superseded: superseded(executor_id, &name, standing.is_some()),
                executor_name: name,
                status,
            },
        });
    }
    let surveyed = match survey_candidates(connections, unattached, &pending.request, now) {
        Ok(survey) => survey.rejected,
        Err(failure) => failure.rejected,
    };
    let mut pinned_elsewhere = Vec::new();
    for rejection in pending.excluded.iter().chain(surveyed.iter()) {
        if !seen.insert(rejection.executor_id.clone()) {
            continue;
        }
        if matches!(
            rejection.reason,
            PlacementRejectionReason::PinMismatch { .. }
        ) {
            pinned_elsewhere.push(rejection.executor_name.clone());
            continue;
        }
        let machine = connections.get(&rejection.executor_id);
        let mut drain_blockers = rejection.drain_blockers.clone();
        if drain_blockers.is_empty() {
            if let Some(machine) = machine {
                drain_blockers.clone_from(&machine.drain_blockers);
            }
        }
        let status = match &rejection.reason {
            reason @ (PlacementRejectionReason::Drained
            | PlacementRejectionReason::UpdatePending { .. }) => CheckCandidateStatus::Away {
                sentence: drain_sentence(&rejection.executor_name, &drain_blockers),
                reason: reason.clone(),
            },
            PlacementRejectionReason::ConnectionStale { silence_ms, .. } => {
                CheckCandidateStatus::LinkStale {
                    since_unix_ms: machine.map_or(now.saturating_sub(*silence_ms), |machine| {
                        machine.last_progress_unix_ms
                    }),
                }
            }
            reason => CheckCandidateStatus::NotOffered(reason.clone()),
        };
        rows.push(MachineRow {
            executor_id: rejection.executor_id.clone(),
            drain_blockers,
            room_short: None,
            candidate: CheckPlacementCandidate {
                unreadable_memory: rejection.unreadable_memory.clone(),
                superseded: superseded(&rejection.executor_id, &rejection.executor_name, false),
                executor_name: rejection.executor_name.clone(),
                status,
            },
        });
    }
    Some(AccountRows {
        rows,
        pinned_elsewhere,
    })
}

impl<H> FleetRuntime<H> {
    pub fn placement_account(
        &self,
        entry_id: &str,
        declines: &HashMap<String, queue::EntryDecline>,
        offered_to: Option<&str>,
        now_unix_ms: u64,
    ) -> Option<CheckPlacementAccount> {
        let unattached = self.unattached_enrolled_remotes();
        let (request_id, attempt_id, rows, pinned) = {
            let connections = self.connections.lock();
            let placing = self.lock_placing();
            let request = placing.pending.get(entry_id)?.request.clone();
            let account = account_rows(
                &connections,
                &unattached,
                &placing,
                entry_id,
                declines,
                offered_to,
                now_unix_ms,
            )?;
            let pinned = request.pinned_executor_id.as_deref().map(|id| {
                let executor_name = connections
                    .get(id)
                    .map(executor_public_name)
                    .or_else(|| {
                        unattached
                            .iter()
                            .find(|machine| machine.executor_id == id)
                            .map(|machine| machine.name.clone())
                    })
                    .unwrap_or_else(|| id.to_string());
                PinnedPlacement {
                    executor_name,
                    passed_over: account.pinned_elsewhere,
                    binding: cairn_common::executor_protocol::PinBasis::binding(
                        request.pin_basis.as_ref(),
                    )
                    .map(str::to_string),
                    warmth: cairn_common::executor_protocol::PinBasis::is_warmth(
                        request.pin_basis.as_ref(),
                    ),
                }
            });
            (
                request.request_id.clone(),
                request.attempt_id.clone(),
                account.rows,
                pinned,
            )
        };
        let minute = now_unix_ms - now_unix_ms % 60_000;
        let machines = rows
            .into_iter()
            .map(|mut row| {
                if let CheckCandidateStatus::Away {
                    reason: PlacementRejectionReason::UpdatePending { .. },
                    sentence,
                } = &mut row.candidate.status
                {
                    *sentence = self.update_wait_sentence(
                        &row.executor_id,
                        &row.candidate.executor_name,
                        minute,
                    );
                }
                row.candidate
            })
            .collect();
        Some(CheckPlacementAccount {
            request_id,
            attempt_id,
            machines,
            pinned,
        })
    }

    pub fn waiting_rejections(&self, entry_id: &str) -> Vec<PlacementRejection> {
        let unattached = self.unattached_enrolled_remotes();
        let (declines, offered_to) = self
            .queue
            .with_entry(entry_id, |entry| {
                (
                    entry.declined.clone(),
                    entry.state.executor_id().map(str::to_string),
                )
            })
            .unwrap_or_default();
        let now = unix_time_ms();
        let mut rejected: Vec<PlacementRejection> = {
            let connections = self.connections.lock();
            let placing = self.lock_placing();
            account_rows(
                &connections,
                &unattached,
                &placing,
                entry_id,
                &declines,
                offered_to.as_deref(),
                now,
            )
            .map(|account| account.rows)
            .unwrap_or_default()
            .into_iter()
            .map(|row| row.recorded(now))
            .collect()
        };
        self.stamp_update_bounds(&mut rejected);
        rejected
    }

    pub fn recorded_declines(&self, entry_id: &str) -> Vec<PlacementRejection> {
        let declined = self
            .queue
            .with_entry(entry_id, |entry| entry.declined.clone())
            .unwrap_or_default();
        let mut rows: Vec<PlacementRejection> = declined
            .into_iter()
            .map(|(executor_id, decline)| PlacementRejection {
                unreadable_memory: Vec::new(),
                drain_blockers: Vec::new(),
                executor_name: self
                    .executor_public_name(&executor_id)
                    .unwrap_or_else(|| executor_id.clone()),
                executor_id,
                reason: crate::eligibility::declined_rejection(&decline),
                prediction: None,
            })
            .collect();
        rows.sort_by(|a, b| a.executor_id.cmp(&b.executor_id));
        rows
    }

    pub fn room_taken_first_on(
        &self,
        identity: &crate::RequestIdentity,
        now_unix_ms: u64,
        precedence: impl FnOnce() -> queue::CadencePrecedence,
    ) -> Vec<String> {
        let precedence = precedence();
        if !precedence.contains_key(identity) {
            return Vec::new();
        }
        let machines: HashMap<String, (u64, String)> = self
            .connections
            .lock()
            .iter()
            .map(|(executor_id, entry)| {
                (
                    executor_id.clone(),
                    (entry.generation, executor_public_name(entry)),
                )
            })
            .collect();
        let generations = machines
            .iter()
            .map(|(executor_id, (generation, _))| (executor_id.clone(), *generation))
            .collect();
        let mut names: Vec<String> = self
            .queue
            .room_taken_first_on(identity, &generations, now_unix_ms, &precedence)
            .into_iter()
            .filter_map(|executor_id| machines.get(&executor_id).map(|(_, name)| name.clone()))
            .collect();
        names.sort();
        names
    }

    pub fn room_line(
        &self,
        executor_id: &str,
        now_unix_ms: u64,
        precedence: impl FnOnce() -> queue::CadencePrecedence,
    ) -> queue::RoomLine {
        let Some(generation) = self
            .connections
            .lock()
            .get(executor_id)
            .map(|entry| entry.generation)
        else {
            return queue::RoomLine::default();
        };
        let precedence = precedence();
        self.queue
            .room_line(executor_id, generation, now_unix_ms, &precedence)
    }
}

pub struct ParkedRequest {
    pub request_id: String,
    pub project_id: String,
    pub since_unix_ms: u64,
    pub holds: Vec<cairn_common::executor_protocol::RoomClosure>,
    pub waits_for: Option<String>,
}

pub(super) enum KeptOff {
    Short(String),
    Behind(String),
}

pub(super) fn kept_off(
    core: &Dispatcher,
    entry_id: &str,
    executor_id: &str,
    now: u64,
) -> Option<KeptOff> {
    let candidate = core.candidates(entry_id)?.get(executor_id)?;
    if candidate.away {
        return Some(KeptOff::Short(
            "the machine to return from its drain or update".into(),
        ));
    }
    let (_, room, left) = core.room(executor_id)?;
    if core.refusal_stands(entry_id, executor_id) {
        return Some(KeptOff::Short(
            "room the machine has not announced since it refused this request".into(),
        ));
    }
    if core.turned_away_stands(entry_id, executor_id) {
        return Some(KeptOff::Short(
            "the runner's last look to pass (a stale link or model residents' room)".into(),
        ));
    }
    if let Some(Err(short)) = core.shortfall(entry_id, executor_id, now) {
        if candidate.hosted.is_some() {
            let capacity = room.capacity();
            if let Some((never, judged)) = standing_shortfall(candidate, &capacity) {
                return Some(KeptOff::Short(standing_words(&never, judged, &capacity)));
            }
        }
        return Some(KeptOff::Short(describe_room_short(
            &short,
            &candidate.need,
            left,
        )));
    }
    core.held_off_by(entry_id, executor_id, now)
        .map(|better| KeptOff::Behind(better.to_string()))
}

impl<H> FleetRuntime<H> {
    pub fn parked_against(&self, executor_id: &str) -> Vec<ParkedRequest> {
        let now = unix_time_ms();
        let placing = self.lock_placing();
        let waiting: Vec<_> = placing
            .core
            .waiting_on(executor_id)
            .into_iter()
            .map(|(id, since)| {
                let holds = placing.core.holds_on(&id, executor_id);
                let kept = kept_off(&placing.core, &id, executor_id, now);
                (id, since, holds, kept)
            })
            .collect();
        drop(placing);
        waiting
            .into_iter()
            .filter_map(|(id, since, holds, kept)| {
                let waits_for = kept.map(|kept| match kept {
                    KeptOff::Short(short) => short,
                    KeptOff::Behind(better) => format!(
                        "{}, which it may run on and is kept for",
                        self.executor_name_for_text(&better)
                    ),
                });
                self.queue.with_entry(&id, |entry| ParkedRequest {
                    request_id: entry.request.request_id.clone(),
                    project_id: entry.request.project_id.clone(),
                    since_unix_ms: since,
                    holds,
                    waits_for,
                })
            })
            .collect()
    }
}
