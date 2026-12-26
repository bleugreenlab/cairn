use crate::{
    candidate::HostedWork,
    dispatcher::{Assignment, Dispatcher},
    profile_reads,
    reservation_plan::ReservationPlan,
    resource_profiles,
};
use cairn_common::executor_protocol::{
    CellRequest, PlacementMobility, PlacementRejection, PlacementRejectionReason, ResidencyFence,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;

#[derive(Debug)]
pub enum Delivery {
    Assigned(Assignment),
    Expired(Vec<PlacementRejection>),
    PeersExhausted,
    Released {
        home: String,
        executor_id: String,
        executor_name: String,
        shortfall: cairn_common::executor_protocol::HomeShortfall,
    },
}

pub fn release_form(request: &CellRequest) -> Option<CellRequest> {
    request.pinned_executor_id.as_ref()?;
    if !cairn_common::executor_protocol::PinBasis::is_warmth(request.pin_basis.as_ref()) {
        return None;
    }
    let mut released = request.clone();
    released.pinned_executor_id = None;
    released.pin_basis = None;
    released.placement_mobility = PlacementMobility::SpillEligible;
    Some(released)
}

pub struct Pending {
    pub restart_dependent: bool,
    pub restart: Option<RestartFigures>,
    pub request: Arc<CellRequest>,
    pub plan: Option<Arc<ReservationPlan>>,
    pub interactive: bool,
    pub execution_residency: Option<ResidencyFence>,
    pub hosted_work: Option<HostedWork>,
    pub resolved: HashMap<String, resource_profiles::ResolvedResourceProfile>,
    pub stamp: Option<profile_reads::NeedsStamp>,
    pub excluded: Vec<PlacementRejection>,
    pub warm_home: Option<String>,
    pub deliveries: mpsc::UnboundedSender<Delivery>,
}

pub struct PlacementState<H> {
    pub core: Dispatcher,
    pub pending: HashMap<String, Pending>,
    pub warm_handoffs: HashMap<String, String>,
    pub detached_homes: HashMap<String, String>,
    pub home_returns: HashMap<crate::RequestIdentity, (String, Arc<std::sync::atomic::AtomicBool>)>,
    pub return_candidates: HashMap<
        String,
        (
            crate::placement_dispatch::Epoch,
            crate::dispatcher::Candidate,
        ),
    >,
    pub facts: HashMap<String, u64>,
    pub admit_refused: HashSet<String>,
    pub attached_at: HashMap<String, u64>,
    pub expiring: HashMap<String, Vec<PlacementRejection>>,
    pub seat_reads: u64,
    pub candidate_capture: Option<Arc<Mutex<Vec<String>>>>,
    pub after_snapshot: Option<H>,
    pub panic_at_deadline: bool,
}

impl<H> PlacementState<H> {
    pub fn remove_pending(&mut self, entry_id: &str) -> Option<Pending> {
        self.detached_homes.remove(entry_id);
        self.return_candidates.remove(entry_id);
        let pending = self.pending.remove(entry_id)?;
        let request_id = &pending.request.request_id;
        if self.warm_handoffs.get(request_id).map(String::as_str) == Some(entry_id) {
            self.warm_handoffs.remove(request_id);
        }
        Some(pending)
    }
}

impl<H> Default for PlacementState<H> {
    fn default() -> Self {
        Self {
            core: Dispatcher::default(),
            pending: HashMap::new(),
            warm_handoffs: HashMap::new(),
            detached_homes: HashMap::new(),
            home_returns: HashMap::new(),
            return_candidates: HashMap::new(),
            facts: HashMap::new(),
            admit_refused: HashSet::new(),
            attached_at: HashMap::new(),
            expiring: HashMap::new(),
            seat_reads: 0,
            candidate_capture: None,
            after_snapshot: None,
            panic_at_deadline: false,
        }
    }
}

#[derive(Clone)]
pub struct RestartFigures {
    pub check: String,
    pub platform: String,
    pub expected_run_ms: u64,
    pub bound_ms: u64,
    pub colocated: String,
    pub remotes: HashMap<String, (String, Option<u64>)>,
}

impl RestartFigures {
    pub fn record(
        &self,
        local_won: bool,
        winner: &str,
        rejected: &[PlacementRejection],
    ) -> cairn_common::executor_protocol::RestartExposure {
        use cairn_common::executor_protocol::{RestartExposure, RestartExposureOutcome};
        let outcome = if local_won {
            let mut remotes: Vec<String> = self
                .remotes
                .iter()
                .map(|(id, (name, queue))| {
                    let why = if let Some(wait) = queue.filter(|wait| *wait > self.expected_run_ms)
                    {
                        format!(
                            "its queue is forecast at {} s, longer than the lane's run",
                            wait / 1000
                        )
                    } else {
                        rejected
                            .iter()
                            .find(|row| &row.executor_id == id)
                            .map(|row| row.reason.describe())
                            .unwrap_or_else(|| format!("outranked by {winner}"))
                    };
                    format!("{name}: {why}")
                })
                .collect();
            remotes.extend(
                rejected
                    .iter()
                    .filter(|row| {
                        row.executor_id != COLOCATED_EXECUTOR_ID
                            && !self.remotes.contains_key(&row.executor_id)
                            && !matches!(
                                row.reason,
                                PlacementRejectionReason::SelectorMismatch { .. }
                                    | PlacementRejectionReason::PinMismatch { .. }
                                    | PlacementRejectionReason::ProjectUnavailable { .. }
                                    | PlacementRejectionReason::UntrustedVerdictPlatform { .. }
                            )
                    })
                    .map(|row| format!("{}: {}", row.executor_name, row.reason.describe())),
            );
            remotes.sort();
            RestartExposureOutcome::NoAdoptableHost { remotes }
        } else {
            RestartExposureOutcome::ColocatedPassedOver {
                colocated: self.colocated.clone(),
            }
        };
        RestartExposure {
            check: self.check.clone(),
            platform: self.platform.clone(),
            expected_run_ms: self.expected_run_ms,
            restart_bound_ms: self.bound_ms,
            outcome,
        }
    }
}

use crate::queue;
use cairn_common::executor_protocol::{DeclineReason, EXECUTOR_PROGRESS_FRESHNESS_MS};
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckDispatchPhase {
    AwaitingWithdrawnRun {
        since_unix_ms: u64,
        executor_name: Option<String>,
    },
    Preparing {
        since_unix_ms: u64,
    },
    Placing {
        since_unix_ms: u64,
        declines: Vec<CheckDispatchDecline>,
        placement: Option<CheckPlacementAccount>,
        turn: Option<String>,
    },
    Running {
        executor_name: String,
        slot: Option<String>,
        since_unix_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckDispatchDecline {
    pub executor_name: String,
    pub reason: DeclineReason,
    pub detail: Option<String>,
    pub at_unix_ms: u64,
    pub room_seq: Option<u64>,
}

impl CheckDispatchDecline {
    pub fn from_entry(executor_name: &str, decline: &queue::EntryDecline) -> Self {
        Self {
            executor_name: executor_name.to_string(),
            reason: decline.reason,
            detail: decline.detail.clone(),
            at_unix_ms: decline.at_unix_ms,
            room_seq: decline.room_seq,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckPlacementAccount {
    pub request_id: String,
    pub attempt_id: String,
    pub machines: Vec<CheckPlacementCandidate>,
    pub pinned: Option<PinnedPlacement>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedPlacement {
    pub executor_name: String,
    pub passed_over: Vec<String>,
    pub binding: Option<String>,
    pub warmth: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckPlacementCandidate {
    pub unreadable_memory: Vec<cairn_common::executor_protocol::MemoryEvidenceFailure>,
    pub executor_name: String,
    pub status: CheckCandidateStatus,
    pub superseded: Option<SupersededDecline>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersededDecline {
    pub decline: CheckDispatchDecline,
    pub current_seq: Option<u64>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckCandidateStatus {
    Offered,
    Declined(CheckDispatchDecline),
    OfferUndelivered {
        room_seq: u64,
    },
    NoRoomFits {
        needs: String,
        never_fits: bool,
        room_seq: u64,
        since_unix_ms: u64,
    },
    RefusedTwice {
        room_seq: u64,
    },
    HoldingRoom {
        room_seq: u64,
        hold: Option<String>,
    },
    HoldLost {
        room_seq: u64,
    },
    RoomNotAnnounced {
        attached_at_unix_ms: Option<u64>,
    },
    LinkStale {
        since_unix_ms: u64,
    },
    Away {
        reason: PlacementRejectionReason,
        sentence: String,
    },
    Fits {
        room_seq: u64,
    },
    WaitsFor {
        executor_name: String,
        room_seq: u64,
        first_room: Option<(u64, &'static str, u64)>,
    },
    NotOffered(PlacementRejectionReason),
}

impl CheckPlacementAccount {
    pub fn stall(&self) -> Option<bool> {
        if self
            .machines
            .iter()
            .any(|machine| machine.status.moves_placement())
        {
            return None;
        }
        let never = |machine: &CheckPlacementCandidate| {
            matches!(
                machine.status,
                CheckCandidateStatus::NoRoomFits {
                    never_fits: true,
                    ..
                }
            )
        };
        let structural = match &self.pinned {
            Some(pinned) => self
                .machines
                .iter()
                .find(|machine| machine.executor_name == pinned.executor_name)
                .is_some_and(never),
            None => {
                let mut usable = self
                    .machines
                    .iter()
                    .filter(|machine| {
                        !matches!(machine.status, CheckCandidateStatus::NotOffered(_))
                    })
                    .peekable();
                usable.peek().is_some() && usable.all(never)
            }
        };
        Some(structural)
    }
}

impl CheckCandidateStatus {
    pub fn moves_placement(&self) -> bool {
        matches!(
            self,
            Self::Offered
                | Self::HoldingRoom { .. }
                | Self::HoldLost { .. }
                | Self::OfferUndelivered { .. }
                | Self::Fits { .. }
                | Self::WaitsFor { .. }
        )
    }
    pub fn rejection_reason(&self, now_unix_ms: u64) -> PlacementRejectionReason {
        self.own_rejection_reason(now_unix_ms).unwrap_or_else(|| {
            PlacementRejectionReason::WaitingForRoom {
                account: room_wait_clause(self).unwrap_or_default(),
            }
        })
    }
    fn own_rejection_reason(&self, now_unix_ms: u64) -> Option<PlacementRejectionReason> {
        match self {
            Self::Declined(decline) => Some(PlacementRejectionReason::Declined {
                reason: decline.reason,
                detail: decline.detail.clone(),
                declined_at_unix_ms: decline.at_unix_ms,
            }),
            Self::LinkStale { since_unix_ms } => Some(PlacementRejectionReason::ConnectionStale {
                silence_ms: now_unix_ms.saturating_sub(*since_unix_ms),
                stale_after_ms: EXECUTOR_PROGRESS_FRESHNESS_MS,
            }),
            Self::Away { reason, .. } | Self::NotOffered(reason) => Some(reason.clone()),
            Self::WaitsFor { executor_name, .. } => Some(PlacementRejectionReason::OutrankedBy {
                executor_name: executor_name.clone(),
            }),
            Self::Offered
            | Self::OfferUndelivered { .. }
            | Self::NoRoomFits { .. }
            | Self::RefusedTwice { .. }
            | Self::HoldingRoom { .. }
            | Self::HoldLost { .. }
            | Self::RoomNotAnnounced { .. }
            | Self::Fits { .. } => None,
        }
    }
}

pub fn clock_utc(unix_ms: u64) -> String {
    i64::try_from(unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || format!("{unix_ms}ms"),
            |at| at.format("%H:%M:%SZ").to_string(),
        )
}

pub fn room_wait_clause(status: &CheckCandidateStatus) -> Option<String> {
    Some(match status {
        CheckCandidateStatus::Offered => "offered it, unanswered".to_string(),
        CheckCandidateStatus::OfferUndelivered { room_seq } => {
            format!("the offer under its room #{room_seq} did not reach it")
        }
        CheckCandidateStatus::NoRoomFits {
            needs,
            room_seq,
            since_unix_ms,
            ..
        } => format!(
            "no announced room fits: needs {needs} (room #{room_seq}, since {})",
            clock_utc(*since_unix_ms)
        ),
        CheckCandidateStatus::RefusedTwice { room_seq } => {
            format!("refused twice under its current room #{room_seq}; waiting for it to announce")
        }
        CheckCandidateStatus::HoldingRoom { room_seq, hold } => match hold {
            Some(hold) => format!("holding room for it ({hold}; room #{room_seq})"),
            None => format!(
                "asked to hold room for it; its answer is not yet announced (room #{room_seq})"
            ),
        },
        CheckCandidateStatus::HoldLost { room_seq } => format!(
            "dropped the room it held for it (room #{room_seq} lacks it); asked again once its figures change"
        ),
        CheckCandidateStatus::RoomNotAnnounced {
            attached_at_unix_ms,
        } => match attached_at_unix_ms {
            Some(at) => format!("has not announced room (attached {})", clock_utc(*at)),
            None => "has not announced room".to_string(),
        },
        CheckCandidateStatus::Fits { room_seq } => {
            format!("its room #{room_seq} fits; offered on its next announcement")
        }
        CheckCandidateStatus::Declined(_)
        | CheckCandidateStatus::LinkStale { .. }
        | CheckCandidateStatus::Away { .. }
        | CheckCandidateStatus::WaitsFor { .. }
        | CheckCandidateStatus::NotOffered(_) => return None,
    })
}

#[cfg(test)]
mod placement_state_policy_tests {
    use super::*;

    #[test]
    fn a_stall_is_read_from_typed_candidate_status() {
        use cairn_common::executor_protocol::PlacementRejectionReason;
        let short = |never_fits| CheckCandidateStatus::NoRoomFits {
            needs: "memory".into(),
            never_fits,
            room_seq: 1,
            since_unix_ms: 1,
        };
        let account = |statuses: Vec<(&str, CheckCandidateStatus)>, pinned: Option<&str>| {
            CheckPlacementAccount {
                request_id: "request".into(),
                attempt_id: "attempt".into(),
                machines: statuses
                    .into_iter()
                    .map(|(name, status)| CheckPlacementCandidate {
                        unreadable_memory: Vec::new(),
                        executor_name: name.into(),
                        status,
                        superseded: None,
                    })
                    .collect(),
                pinned: pinned.map(|name| PinnedPlacement {
                    executor_name: name.into(),
                    passed_over: Vec::new(),
                    binding: None,
                    warmth: false,
                }),
            }
        };
        for moving in [
            CheckCandidateStatus::Offered,
            CheckCandidateStatus::HoldingRoom {
                room_seq: 2,
                hold: None,
            },
            CheckCandidateStatus::Fits { room_seq: 2 },
        ] {
            assert_eq!(
                account(vec![("a", short(true)), ("b", moving.clone())], None).stall(),
                None,
                "{moving:?} is progress"
            );
        }
        assert_eq!(
            account(vec![("local", short(true))], Some("local")).stall(),
            Some(true),
            "a pinned machine whose whole capacity cannot fit it"
        );
        assert_eq!(
            account(vec![("local", short(false))], Some("local")).stall(),
            Some(false),
            "a sustained shortfall running work could still clear"
        );
        assert_eq!(
            account(
                vec![
                    ("a", short(true)),
                    (
                        "b",
                        CheckCandidateStatus::NotOffered(
                            PlacementRejectionReason::ConnectionClosed
                        )
                    ),
                ],
                None
            )
            .stall(),
            Some(true),
            "a machine it may not use does not soften the verdict"
        );
        assert_eq!(
            account(vec![("a", short(true)), ("b", short(false))], None).stall(),
            Some(false)
        );
    }
}
