//! The runner's side of the room-driven dispatcher ([`super::dispatcher`]).
//!
//! The dispatcher decides which waiting entry goes to which machine and holds
//! no lock, reads no clock and does no I/O. Everything around that decision
//! that touches the runner lives here:
//!
//! - working out what an entry needs on each machine it may run on, once, off
//!   every lock, before it joins ([`Fleet::join_dispatcher`]), and again only
//!   when a machine's placement facts move or the profile store learns
//!   something that names the entry's scopes;
//! - the last look at a pair before it is assigned (`admit`): the runner's
//!   own eligibility re-read at that instant, and the room model residents
//!   hold;
//! - carrying out what a decision says: an assignment to the entry's own
//!   task, a headroom release to a machine, an expiry;
//! - the one task that wakes at the earliest deadline, which also works needs
//!   out again when the profile store learns something.
//!
//! Each waiting entry's task waits on its own channel ([`Delivery`]) and on
//! its own queue entry's wake for the machine's answer. Nothing here wakes on
//! a sample, a heartbeat or a snapshot from a machine whose placement facts
//! did not change.
//!
//! Lock order: `connections`, then `placing`, then the queue. Nothing here
//! takes the queue's lock while holding `placing`.

use super::dispatcher::{Assignment, Candidate, Dispatcher, Effects, HardKey, Waiting};
use super::placement_facts::{candidate_hard_key, HardKeyFacts};
#[cfg(test)]
use super::placement_facts::{HardKeyInputs, ProcessFit};
use super::seat::Seat;
use super::selection::{
    candidate_warmth, entry_process_capacity, executor_bound_rejection, hard_process_refusal,
    model_room_rejection, outside_target, peer_protocol_rejection, placement_readings,
    policy_evidence, process_demand_record, refused_placement, unresolved_rationale,
    PlacementFailure, RequestTarget,
};
use super::*;
use cairn_common::executor_protocol::{
    AnnouncedRoom, CellCommandClass, CompileSlots, HeadroomAuthorization, HostPressureCondition,
    Need, ObservationReuse, PlacementReason, PlacementSelection, PlacementSyncCost, RoomShort,
};
use std::hash::{Hash, Hasher};
#[path = "preference_inputs.rs"]
mod preference_inputs;

/// Resolved facts needed to assemble a candidate without I/O or a clock.
/// Eligibility and profile lookup precede this boundary; restart forecasting
/// may subsequently demote the assembled preference.
pub(super) struct CandidateInputs<'a> {
    pub(super) reservation: &'a ResourceReservation,
    pub(super) command_class: CellCommandClass,
    /// The kind the machine will judge the offer as, already judged against its peer.
    pub(super) admission_kind: CellAdmissionKind,
    pub(super) interactive: bool,
    pub(super) work: PipeFloorWork,
    pub(super) needs_build_volume: bool,
    pub(super) provisions: Option<&'a str>,
    pub(super) slots: CompileSlots,
    pub(super) warm: bool,
    pub(super) key: HardKey,
    pub(super) away: bool,
    pub(super) idle_fallback: super::dispatcher::IdleFallback,
    pub(super) executor_id: &'a str,
    pub(super) scratch_holder_executor_id: Option<&'a str>,
    pub(super) publication: bool,
    pub(super) work_class: PlacementWorkClass,
    pub(super) machine_role: MachineRole,
    /// What a fresh home acquired by the entry hosts ([`HostedWork`]).
    pub(super) hosted: Option<&'a HostedWork>,
}

/// The common admission need and initial preference policy for a resolved
/// request-machine pair, shared by live placement and deterministic replay.
pub(super) fn assemble_candidate(input: CandidateInputs<'_>) -> Candidate {
    Candidate {
        need: Need::of(
            input.reservation,
            input.command_class,
            input.admission_kind,
            input.interactive,
            input.work,
            input.needs_build_volume,
            input.provisions,
            input.slots,
        ),
        warm: input.warm,
        preference: super::dispatcher::Preference {
            restart_demoted: false,
            scratch_holder: input.scratch_holder_executor_id == Some(input.executor_id),
            role_affinity: preference_inputs::role_affinity(
                input.publication,
                input.work_class,
                input.machine_role,
            ),
        },
        key: input.key,
        away: input.away,
        idle_fallback: input.idle_fallback,
        // Judged as the hosted work's own command, never as interactive: an
        // interactive need that compiles nothing fits before capacity is read.
        hosted: input.hosted.map(|hosted| {
            Need::of(
                &hosted.reservation,
                hosted.command_class,
                CellAdmissionKind::Command,
                false,
                input.work,
                input.needs_build_volume,
                input.provisions,
                input.slots,
            )
        }),
    }
}

/// What a waiting entry's own task is told.
#[derive(Debug)]
pub(super) enum Delivery {
    /// Offer the entry to this machine.
    Assigned(Assignment),
    /// The entry's horizon arrived while it waited: what each machine was
    /// doing with it then, worked out before the dispatcher let it go, for
    /// the refusal's record.
    Expired(Vec<PlacementRejection>),
    /// The entry was pinned to its home only for warmth, its home could not
    /// take it, and `executor_id` can: it has left the dispatcher.
    Released {
        home: String,
        executor_id: String,
        executor_name: String,
        shortfall: cairn_common::executor_protocol::HomeShortfall,
    },
}

/// The form a warmth-pinned request is figured and admitted in: its pin
/// lifted and free to move, so every machine that could take it is a
/// candidate it may be released to. `None` for any other request.
pub(super) fn release_form(request: &CellRequest) -> Option<CellRequest> {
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

/// Why a warmth-pinned entry's home could not take it on the pass that
/// released it, in the words its account row would have used.
fn home_shortfall(
    connections: &HashMap<String, ExecutorConnectionState>,
    core: &Dispatcher,
    pending: &Pending,
    home: &str,
    release: &super::dispatcher::Unpinned,
    now: u64,
) -> cairn_common::executor_protocol::HomeShortfall {
    use cairn_common::executor_protocol::HomeShortfall;
    if release.home_clamped {
        if let Some(ceiling) = pending
            .resolved
            .get(home)
            .and_then(|resolved| resolved.memory_fit.ceiling())
        {
            return HomeShortfall::Ceiling(ceiling);
        }
    }
    let Some(machine) = connections.get(home) else {
        return HomeShortfall::Unavailable(format!("{home} is not connected"));
    };
    let name = executor_public_name(machine);
    if let Some(excluded) = pending
        .excluded
        .iter()
        .find(|rejection| rejection.executor_id == home)
    {
        return HomeShortfall::Unavailable(format!("{name}: {}", excluded.reason.describe()));
    }
    match candidate_rejection(machine, PlacementScope::of(&pending.request), now) {
        Some(reason) if away_for_now(&reason) => {
            return HomeShortfall::Unavailable(drain_sentence(&name, &machine.drain_blockers));
        }
        Some(reason) => {
            return HomeShortfall::Unavailable(format!("{name}: {}", reason.describe()));
        }
        None => {}
    }
    HomeShortfall::Unavailable(match (core.room(home), release.home_need.as_ref()) {
        (None, _) => format!("{name} has announced no room since it attached"),
        (Some((_, _, left)), Some(need)) => match cairn_common::executor_protocol::fits(left, need)
        {
            Err(short) => format!(
                "no room on {name} fits it: needs {}",
                describe_room_short(&short, need, left)
            ),
            Ok(()) => format!("{name} turned it away on this pass"),
        },
        (Some(_), None) => format!("{name} cannot take it now"),
    })
}

/// One waiting entry's side of the dispatcher: what `admit` and the offer
/// read, and where its assignments go.
struct Pending {
    restart_dependent: bool,
    restart: Option<preference_inputs::RestartFigures>,
    request: Arc<CellRequest>,
    plan: Option<Arc<ReservationPlan>>,
    interactive: bool,
    execution_residency: Option<ResidencyFence>,
    hosted_work: Option<HostedWork>,
    /// The profile resolved on each candidate machine: what an offer there
    /// charges.
    resolved: HashMap<String, resource_profiles::ResolvedResourceProfile>,
    /// What the needs were worked out from; a profile write that moves it
    /// works them out again.
    stamp: Option<profile_reads::NeedsStamp>,
    reserve_from_unix_ms: u64,
    /// Machines whose size can never hold one process of this work (a
    /// memory-kill exclusion among them), as last figured. They are named in
    /// the why-queued account and in the decision records.
    excluded: Vec<PlacementRejection>,
    /// The machine the request is pinned to only for warmth
    /// ([`super::dispatcher::Waiting::warm_home`]).
    warm_home: Option<String>,
    deliveries: mpsc::UnboundedSender<Delivery>,
}

/// The dispatcher and the runner state its decisions are carried out with.
#[derive(Default)]
pub(super) struct Placing {
    pub(super) core: Dispatcher,
    pending: HashMap<String, Pending>,
    /// Each attached machine's placement facts as last figured, so a post
    /// that changes none of them figures nothing.
    facts: HashMap<String, u64>,
    /// Machines `admit` turned a fitting entry away from (a stale link, a
    /// pipe floor, a model resident's room). Nothing the dispatcher holds
    /// changes when those clear, so the machine's next post walks it once.
    admit_refused: HashSet<String>,
    /// When each attached machine's current link was made, for the account
    /// of a machine that has announced no room since.
    attached_at: HashMap<String, u64>,
    /// The rows of entries the deadline task is about to expire, worked out
    /// while they were still waiting, handed over with the expiry.
    expiring: HashMap<String, Vec<PlacementRejection>>,
    /// Stamps each seat read under this lock, in the order they were read,
    /// so the queue's copy, published after the lock is dropped, never takes
    /// an older read over a newer one ([`queue::ExecutionQueue::set_seat`]).
    seat_reads: u64,
    #[cfg(any(test, feature = "test-utils"))]
    candidate_capture: Option<Arc<Mutex<Vec<String>>>>,
    /// Test-only: run once inside `figure`, after it has read the connection
    /// table and before it works anything out, so a test can attach a
    /// machine in exactly that window.
    #[cfg(test)]
    after_snapshot: Option<SnapshotHook>,
    /// Test-only: the deadline task panics the next time a deadline fires.
    #[cfg(test)]
    panic_at_deadline: bool,
}

#[cfg(test)]
pub(super) type SnapshotHook = Box<
    dyn FnOnce(Fleet) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send,
>;

/// One machine's row of the why-queued account, with what a decision
/// record needs beside it.
struct MachineRow {
    executor_id: String,
    drain_blockers: Vec<cairn_common::executor_protocol::DrainBlocker>,
    /// A memory or disk shortfall of its room, in the wire vocabulary's
    /// words, which `NoRoomFits` alone cannot carry into a record.
    room_short: Option<PlacementRejectionReason>,
    candidate: CheckPlacementCandidate,
}

impl MachineRow {
    /// This row as a decision's rejection: a memory or disk shortfall in its
    /// typed figures, every other status in its own reason.
    fn recorded(&self, now: u64) -> PlacementRejection {
        self.rejection(
            self.room_short
                .clone()
                .unwrap_or_else(|| self.candidate.status.rejection_reason(now)),
        )
    }

    fn rejection(&self, reason: PlacementRejectionReason) -> PlacementRejection {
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

/// A host-pressure condition in a few words.
fn condition_words(condition: &HostPressureCondition) -> String {
    match condition {
        HostPressureCondition::MemoryAvailable { .. } => "memory available".into(),
        HostPressureCondition::DiskFree { .. } => "disk free".into(),
        HostPressureCondition::ResidentOccupancy { process_count, .. } => {
            format!("{process_count} resident process(es)")
        }
        HostPressureCondition::CpuUtilization {
            utilization,
            attribution,
            ..
        } => {
            let mut text = format!("cpu at {:.0}%", utilization * 100.0);
            if let Some(detail) = attribution
                .as_ref()
                .and_then(|value| value.describe(unix_time_ms()))
            {
                text.push_str(&format!("; {detail}"));
            }
            text
        }
        HostPressureCondition::CpuLoweredWait { wait, .. } => wait.describe(),
        HostPressureCondition::MemoryStall { .. } => "memory stall".into(),
        HostPressureCondition::DiskWriteStall { device, .. } => {
            format!("write stall on {device}")
        }
        other => format!("{other:?}"),
    }
}

/// What `room` is short of for `need`, from the shared `fits`' shortfall:
/// the X of "no announced room fits: needs X".
/// Whether a shortfall is of memory, whose figure has a basis to name.
fn short_of_memory(short: &RoomShort, need: &Need, room: &AnnouncedRoom) -> bool {
    match short {
        RoomShort::Capacity => room.capacity_short(need).memory_budget,
        RoomShort::Memory(_) => true,
        _ => false,
    }
}

/// What keeps `candidate` off a machine announcing `capacity` for as long as
/// its standing residents remain, with the need it is judged by. A fresh
/// home is judged by the work it hosts first, since its own need charges
/// nothing.
fn standing_shortfall<'a>(
    candidate: &'a Candidate,
    capacity: &AnnouncedRoom,
) -> Option<(RoomShort, &'a Need)> {
    use cairn_common::executor_protocol::fits;
    candidate
        .hosted
        .as_ref()
        .and_then(|hosted| fits(capacity, hosted).err().map(|short| (short, hosted)))
        .or_else(|| {
            fits(capacity, &candidate.need)
                .err()
                .map(|short| (short, &candidate.need))
        })
}

/// A [`standing_shortfall`] in a placement account's words.
fn standing_words(short: &RoomShort, need: &Need, capacity: &AnnouncedRoom) -> String {
    format!(
        "{}; this work can never fit here while standing residents remain",
        describe_room_short(short, need, capacity)
    )
}

fn describe_room_short(short: &RoomShort, need: &Need, room: &AnnouncedRoom) -> String {
    use cairn_common::executor_protocol::describe_gib;
    match short {
        RoomShort::Capacity => {
            let short = room.capacity_short(need);
            let mut parts = Vec::new();
            if short.compile_slot {
                parts.push(format!(
                    "1 compile slot, {} of {} free",
                    room.free_slots(),
                    room.slots.slots
                ));
            }
            if short.cores {
                let cores = room.cores_for(need);
                parts.push(format!(
                    "{} unit(s), {} of {} free",
                    need.cores,
                    cores.free(),
                    cores.limit
                ));
            }
            if let Some(budget) = room.memory_budget.filter(|_| short.memory_budget) {
                parts.push(format!(
                    "{} of memory budget, {} free",
                    describe_gib(need.budget_memory_bytes),
                    describe_gib(budget.free())
                ));
            }
            if let Some(budget) = room.disk_budget.filter(|_| short.disk_budget) {
                parts.push(format!(
                    "{} of disk budget, {} free",
                    describe_gib(need.disk_bytes),
                    describe_gib(budget.free())
                ));
            }
            if parts.is_empty() {
                // A shortfall judged against another room than this one.
                parts.push("capacity this room now has".into());
            }
            parts.join("; ")
        }
        // `fits` words a compile held behind a lane that runs alone as a
        // memory shortfall whose floor counts that lane's charge; the hold,
        // not the memory figures, is what the request waits on.
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: Some(hold),
            ..
        }) => format!("its alone hold to clear ({})", hold.describe()),
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            available_bytes,
            floor_bytes,
            owed_bytes,
            ..
        }) => format!(
            "{} of memory, {} available less {} owed",
            describe_gib(*floor_bytes),
            describe_gib(*available_bytes),
            describe_gib(*owed_bytes)
        ),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            inodes: Some(inodes),
            ..
        }) => format!("free inodes: {}", inodes.describe()),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            free_bytes,
            floor_bytes,
            ..
        }) => format!(
            "{} of build volume above its floor, {} free, floor {}",
            describe_gib(need.disk_bytes),
            describe_gib(*free_bytes),
            describe_gib(*floor_bytes)
        ),
        RoomShort::Memory(condition) | RoomShort::Disk(condition) => condition_words(condition),
        RoomShort::Pressure(conditions) => format!(
            "its host pressure to clear ({})",
            conditions
                .iter()
                .map(condition_words)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        RoomShort::Closed(closure) => format!(
            "it to reopen: {}",
            closure
                .detail
                .clone()
                .unwrap_or_else(|| format!("{:?}", closure.reason))
        ),
        RoomShort::Provisioning(hold) => format!(
            "its provisioning of {} (request {}) to end",
            hold.project_id, hold.request_id
        ),
    }
}

/// A room shortfall as a placement rejection, where one says it: memory
/// available under the need's floor, or a build volume under its floor. A
/// need held behind a lane running alone is no memory inequality (its floor
/// counts the lane's charge), so it is told by the room account, which names
/// the hold.
fn room_short_reason(short: &RoomShort, need: &Need) -> Option<PlacementRejectionReason> {
    match short {
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            available_bytes,
            floor_bytes,
            owed_bytes,
            alone_beside: None,
            ..
        }) => Some(PlacementRejectionReason::InsufficientMemory {
            required_bytes: *floor_bytes,
            available_bytes: available_bytes.saturating_sub(*owed_bytes),
        }),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            free_bytes,
            floor_bytes,
            inodes: None,
        }) => Some(PlacementRejectionReason::InsufficientVolume {
            required_bytes: need.disk_bytes.saturating_add(*floor_bytes),
            free_bytes: *free_bytes,
        }),
        _ => None,
    }
}

/// A headroom hold as a machine's announced room carries it.
fn describe_hold(hold: &cairn_common::executor_protocol::HeadroomRoomHold) -> String {
    use cairn_common::executor_protocol::describe_gib;
    format!(
        "{} unit(s), {} memory, {} disk{}",
        hold.cores,
        describe_gib(hold.memory_bytes),
        describe_gib(hold.disk_bytes),
        if hold.protected { ", protected" } else { "" }
    )
}

/// A drained machine, named by what holds it from new admission.
fn drain_sentence(
    name: &str,
    blockers: &[cairn_common::executor_protocol::DrainBlocker],
) -> String {
    if blockers.is_empty() {
        return format!("{name} drained, refusing new work");
    }
    let held: Vec<String> = blockers
        .iter()
        .map(|blocker| {
            format!(
                "{} generation {}: {}{}",
                blocker.owner,
                blocker.generation,
                blocker.reason,
                blocker
                    .estimate
                    .as_ref()
                    .map(|estimate| format!("; estimate {estimate}"))
                    .unwrap_or_default()
            )
        })
        .collect();
    format!("{name} held from new admission: {}", held.join(", "))
}

/// An entry's account rows, and the machines its pin alone keeps it off.
struct AccountRows {
    rows: Vec<MachineRow>,
    /// Public names of the machines rejected only because the work is
    /// pinned elsewhere. Not rows: a decision does not record them, and a
    /// pinned placement would otherwise record every other machine.
    pinned_elsewhere: Vec<String>,
}

/// Every machine's row of `entry_id`'s account: the machines it may run on
/// in executor-id order, then the ones it is kept off. `declines` and
/// `offered_to` are the queue's, read before the placing lock was taken.
/// `None` when the entry is not waiting in the dispatcher.
fn account_rows(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    placing: &Placing,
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
        // The refusal that stands: given under the figures the machine still
        // announces. One under older figures, or from a replaced link, is
        // superseded and told as such.
        let standing = core
            .declined_at(entry_id, executor_id)
            .filter(|_| core.refusal_stands(entry_id, executor_id));
        let mut drain_blockers = Vec::new();
        let mut room_short = None;
        // A machine away for now (a candidate only while emptied for an
        // update) is told as away from its own connection, whether or not
        // the dispatcher holds its link yet: it is never offered anything.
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
                            // The queue's record of the refusal, if the link
                            // the machine is on now gave it.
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
                                    // A hosted shortfall is not of the home's
                                    // own need, whose figures it would record.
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
                                    // A memory shortfall says what its figure
                                    // stands on, so a request waiting on a
                                    // class prior reads as one.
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
                                    let needs =
                                        if core.fallback_awaits_peer(entry_id, executor_id, now) {
                                            format!("{needs}; {}", fallback_awaits_peer_words())
                                        } else {
                                            needs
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
                                    let demand = pending.resolved.get(executor_id).map_or(
                                        &pending.request.resource_reservation,
                                        |resolved| &resolved.reservation,
                                    );
                                    let pinned_here = pending.request.pinned_executor_id.as_deref()
                                        == Some(executor_id.as_str());
                                    match (
                                        held_off,
                                        model_room_rejection(machine, Some(demand), pinned_here),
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
        // A pinned request waits on its machine alone. Every other machine
        // that passed what the request asked for says only that it is not
        // that one, so it is named once, beside the pin, rather than as a
        // row of its own.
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

/// What one entry needs on the machines it may run on.
#[derive(Default)]
pub(super) struct Figured {
    restart_dependent: bool,
    restart: Option<preference_inputs::RestartFigures>,
    pub(super) candidates: HashMap<String, Candidate>,
    resolved: HashMap<String, resource_profiles::ResolvedResourceProfile>,
    /// Machines whose size can never hold one process of this work, and
    /// older executors that cannot take the reservation resolved there until
    /// they update (a reason [`waits_on_machine`] reads as a wait).
    excluded: Vec<PlacementRejection>,
    /// Machines away for now (drained, or installing an update) whose size
    /// would hold the work. Not candidates: the drain is one of the
    /// machine's placement facts, so its lifting works the entry out again
    /// there. They make the work worth waiting for rather than refusing.
    away: Vec<String>,
    /// Every machine the connection snapshot held (within `only`), with the
    /// epoch it was figured at, eligible or not. What is figured for a
    /// machine is committed only while it still stands at that epoch.
    seen: HashMap<String, Epoch>,
}

/// Where a machine stood when an entry was figured on it: its link's
/// generation and its placement facts as last recorded. Either moving
/// re-figures every waiting entry there, so figures from an older epoch are
/// never committed over a newer one's.
type Epoch = (u64, Option<u64>, Option<CompileSlots>, u64);

fn epoch(
    connections: &HashMap<String, ExecutorConnectionState>,
    facts: &HashMap<String, u64>,
    executor_id: &str,
) -> Option<Epoch> {
    connections.get(executor_id).map(|machine| {
        (
            machine.generation,
            facts.get(executor_id).copied(),
            machine.room.as_ref().map(|held| held.room.slots),
            placement_facts(machine),
        )
    })
}

/// A rejection that clears with time alone. The machine stays a candidate,
/// and `admit` reads the link again at the moment of assignment.
fn clears_with_time(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::ConnectionStale { .. }
            | PlacementRejectionReason::OfferUnanswered { .. }
            | PlacementRejectionReason::RunnerNotListening { .. }
            | PlacementRejectionReason::PipeDegraded { .. }
    )
}

/// A rejection only the machine's drain makes: an operator or the update
/// rollout lifts it, and the machine is then what it was before.
fn away_for_now(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::Drained | PlacementRejectionReason::UpdatePending { .. }
    )
}

#[derive(Debug, Clone)]
pub(super) struct PlacementReplayInputs {
    pub(super) process_evidence: resource_profiles::ProcessEvidence,
    pub(super) hard_key: HardKeyFacts,
}

fn hard_key_facts(
    machine: &ExecutorConnectionState,
    resolved: &resource_profiles::ResolvedResourceProfile,
) -> HardKeyFacts {
    HardKeyFacts {
        total_bytes: machine
            .health
            .machine
            .memory
            .value()
            .map(|memory| memory.total_bytes),
        standing_bytes: super::selection::effective_standing_bytes(
            machine,
            super::host_memory::elapsed_ms(),
        ),
        memory_budget_bytes: machine.advertisement.capabilities.memory_budget_bytes,
        bound_bytes: super::selection::executor_memory_bound(machine),
        context: format!(
            "{}:{}",
            machine.identity.device_id, machine.identity.executor_id
        ),
        kernel_kills: super::selection::kernel_kills_for_memory(
            &machine.advertisement.capabilities.os,
        ),
        memory_fit_demand_bytes: resolved.memory_fit_demand_bytes,
        memory_fit_floor_bytes: resolved.memory_fit_floor_bytes,
    }
}

/// Whether the dispatcher should prefer this machine among those whose room
/// fits: never whether it may take the work. Work that carries affinities
/// (a thread home's runner platform and previous machine, where its node
/// scratch is already current) prefers a machine they price at nothing;
/// other work prefers a machine whose warm roots hold its base commit.
fn preferred_here(request: &CellRequest, machine: &ExecutorConnectionState) -> bool {
    let executor_id = machine.identity.executor_id.as_str();
    let affinity_ms = request.home_affinity.as_ref().map_or(0, |affinity| {
        affinity.price_ms(executor_id, &machine.advertisement.capabilities.os)
    });
    let scratch_ms = request
        .scratch_sync
        .as_ref()
        .map_or(0, |estimate| estimate.ms_for(executor_id));
    if request.home_affinity.is_some() || request.scratch_sync.is_some() {
        return affinity_ms.saturating_add(scratch_ms) == 0;
    }
    machine
        .warm_roots
        .holds(&request.repository.identity(), &request.base_commit)
}

/// The repository an offer to this machine names: the request's own on the
/// colocated machine, managed objects elsewhere, a scratch-only acquisition
/// as itself.
fn offered_repository(request: &CellRequest, colocated: bool) -> RepositoryLocator {
    if colocated || matches!(request.repository, RepositoryLocator::ScratchOnly { .. }) {
        return request.repository.clone();
    }
    let identity = request.repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}

/// Everything about a machine that decides which entries may run there and
/// what they need there, and nothing that moves on every post: what it
/// advertises it can do, what it is held to, its size, the models resident
/// there, the projects it cannot prepare, and whether its build volume is
/// mounted. Freshness is not here; `admit` reads it.
fn placement_facts(entry: &ExecutorConnectionState) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    format!(
        "{:?}|{:?}|{}|{:?}|{}|{:?}|{:?}|{:?}|{:?}|{:?}|{}",
        entry.advertisement.capabilities,
        entry.machine_role,
        entry.drained,
        entry.drain_blockers,
        entry.update_hold,
        entry.model_residents,
        {
            let mut refused: Vec<&String> = entry.preparation_refusals.keys().collect();
            refused.sort();
            refused
        },
        entry
            .health
            .build_volume
            .as_ref()
            .map(|volume| volume.is_absent()),
        entry
            .health
            .machine
            .memory
            .value()
            .map(|memory| memory.total_bytes),
        entry.health.memory_record.standing_bytes,
        entry.sender.is_closed(),
    )
    .hash(&mut hasher);
    // Shared history can change fit while every raw posted fact stays equal.
    super::selection::effective_standing_bytes(entry, super::host_memory::elapsed_ms())
        .hash(&mut hasher);
    entry_process_capacity(entry).hash(&mut hasher);
    hasher.finish()
}

/// The last look at one pair before it is assigned: the runner's own
/// eligibility read again now, and the room model residents hold. A machine
/// refused only for a resident's room, with measured demand, is noted for
/// the model pass, which may evict an idle resident there.
fn admit_pair(
    connections: &HashMap<String, ExecutorConnectionState>,
    pending: &HashMap<String, Pending>,
    entry_id: &str,
    executor_id: &str,
    now_unix_ms: u64,
    room_refusals: &mut Vec<String>,
    refused_on: &mut Vec<String>,
) -> bool {
    let (Some(pending), Some(machine)) = (pending.get(entry_id), connections.get(executor_id))
    else {
        return false;
    };
    // A warmth-pinned entry may be released to any machine that could take
    // it with the pin lifted; its home is judged the same way.
    let released = pending
        .warm_home
        .as_ref()
        .and_then(|_| release_form(&pending.request));
    let scope = PlacementScope::of(released.as_ref().unwrap_or(&pending.request));
    if candidate_rejection(machine, scope, now_unix_ms).is_some() {
        refused_on.push(executor_id.to_string());
        return false;
    }
    let pinned_here = pending.request.pinned_executor_id.as_deref() == Some(executor_id);
    let demand = pending
        .resolved
        .get(executor_id)
        .map_or(&pending.request.resource_reservation, |resolved| {
            &resolved.reservation
        });
    // The last look: an executor that predates a feature the work needs is
    // turned away here as in its candidate status.
    if peer_protocol_rejection(machine, PlacementScope { ..scope }).is_some() {
        refused_on.push(executor_id.to_string());
        return false;
    }
    match model_room_rejection(machine, Some(demand), pinned_here) {
        None => true,
        Some(reason) => {
            if matches!(
                reason,
                PlacementRejectionReason::ModelResident {
                    demand_unmeasured: false,
                    ..
                }
            ) {
                room_refusals.push(executor_public_name(machine));
            }
            refused_on.push(executor_id.to_string());
            false
        }
    }
}

/// Carry out a decision: each assignment to its entry's task, each expiry,
/// each released hold to its machine. The entries whose task has gone, for
/// the caller to withdraw from the dispatcher.
fn carry_out(
    connections: &HashMap<String, ExecutorConnectionState>,
    placing: &mut Placing,
    effects: Effects,
) -> Vec<String> {
    let mut gone = Vec::new();
    for assignment in effects.assigned {
        let entry_id = assignment.entry_id.clone();
        let charge_id = assignment.shared_charge_id;
        if let Some(id) = charge_id {
            placing
                .core
                .shared_memory
                .bind_grant_id(id, uuid::Uuid::new_v4().to_string());
        }
        if let (Some(id), Some(pending)) = (charge_id, placing.pending.get(&entry_id)) {
            placing.core.shared_memory.bind_attempt(
                id,
                (
                    pending.request.request_id.clone(),
                    pending.request.attempt_id.clone(),
                ),
            );
        }
        let delivered = placing.pending.get(&entry_id).is_some_and(|pending| {
            pending
                .deliveries
                .send(Delivery::Assigned(assignment))
                .is_ok()
        });
        if !delivered {
            // The assignment never reached a sender: definitive no-offer proof.
            if let Some(id) = charge_id {
                abandon_shared_assignment(&mut placing.core, id);
            }
            placing.pending.remove(&entry_id);
            gone.push(entry_id);
        }
    }
    for entry_id in effects.expired {
        let rejected = placing.expiring.remove(&entry_id).unwrap_or_default();
        if let Some(pending) = placing.pending.remove(&entry_id) {
            let _ = pending.deliveries.send(Delivery::Expired(rejected));
        }
    }
    for (entry_id, executor_id, generation) in effects.released {
        placing
            .core
            .shared_memory
            .release_headroom(&entry_id, &executor_id, generation);
        release_headroom(connections, &entry_id, &executor_id, Some(generation));
    }
    for release in effects.unpinned {
        let Some(pending) = placing.pending.remove(&release.entry_id) else {
            continue;
        };
        let home = pending.warm_home.clone().unwrap_or_default();
        let shortfall = home_shortfall(
            connections,
            &placing.core,
            &pending,
            &home,
            &release,
            unix_time_ms(),
        );
        let name_of = |id: &str| {
            connections
                .get(id)
                .map_or_else(|| id.to_string(), executor_public_name)
        };
        let _ = pending.deliveries.send(Delivery::Released {
            home: name_of(&home),
            executor_name: name_of(&release.executor_id),
            executor_id: release.executor_id,
            shortfall,
        });
    }
    gone
}

/// Run one dispatcher mutator with `admit` reading `connections`.
fn decide(
    connections: &HashMap<String, ExecutorConnectionState>,
    placing: &mut Placing,
    now: u64,
    room_refusals: &mut Vec<String>,
    refused_on: &mut Vec<String>,
    act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects,
) -> Effects {
    let Placing { core, pending, .. } = placing;
    let mut admit = |entry_id: &str, executor_id: &str| {
        admit_pair(
            connections,
            pending,
            entry_id,
            executor_id,
            now,
            room_refusals,
            refused_on,
        )
    };
    act(core, &mut admit, now)
}

fn release_headroom(
    connections: &HashMap<String, ExecutorConnectionState>,
    entry_id: &str,
    executor_id: &str,
    generation: Option<u64>,
) {
    if let Some(machine) = connections
        .get(executor_id)
        .filter(|machine| generation.is_none_or(|generation| machine.generation == generation))
    {
        let _ = machine.sender.send(ExecutorMessage::ReleaseHeadroom {
            entry_id: entry_id.to_string(),
        });
    }
}

/// Whether `request` is a lane that needs a nested Seatbelt write, whose
/// eligible Macs depend on one another ([`nested_sandbox_preference`]).
fn needs_nesting(request: &CellRequest) -> bool {
    request
        .executor
        .as_ref()
        .is_some_and(|selector| selector.requires_macos_nested_sandbox_write)
}

/// The admit closure every mutator is handed.
pub(super) type Admit<'a> = &'a mut dyn FnMut(&str, &str) -> bool;

fn abandon_shared_assignment(core: &mut Dispatcher, id: u64) {
    let designated = core
        .shared_memory
        .obligations()
        .find(|o| o.id == id)
        .is_some_and(|o| core.reserved_on(&o.entry_id) == Some(o.executor_id.as_str()));
    if designated {
        core.shared_memory.set_headroom(id, true);
    }
    core.shared_memory.abandon_ungranted(id);
}

/// The only sender of this assignment's grant owns this guard until a grant is
/// actually queued. Drop therefore proves no execution permission was delivered,
/// including on cancellation or unwinding, and resolves only this exact token.
pub(super) struct PendingSharedGrant {
    pool: Fleet,
    charge_id: Option<u64>,
}

impl PendingSharedGrant {
    pub(super) fn new(pool: &Fleet, charge_id: Option<u64>) -> Self {
        Self {
            pool: pool.clone(),
            charge_id,
        }
    }

    pub(super) fn delivered(&mut self) {
        self.charge_id = None;
    }
}

impl Drop for PendingSharedGrant {
    fn drop(&mut self) {
        if let Some(id) = self.charge_id {
            let mut placing = self.pool.lock_placing();
            abandon_shared_assignment(&mut placing.core, id);
        }
    }
}

/// Leaves the dispatcher when the task waiting for a machine ends, on every
/// path out of it.
pub(super) struct JoinedDispatcher {
    pub(super) pool: Fleet,
    pub(super) entry_id: String,
}

impl Drop for JoinedDispatcher {
    fn drop(&mut self) {
        self.pool.leave_dispatcher(&self.entry_id);
    }
}

impl Fleet {
    /// The seat the request queued as `identity` waits in (tenet 1502): that
    /// of every check request the execution it leads answers, together
    /// ([`Seat::of_all`]). Work that leads no coalesced execution is ordinary.
    pub(super) fn seat_of(&self, identity: &RequestIdentity) -> Seat {
        self.in_flight
            .lock()
            .unwrap()
            .leader_seat(identity)
            .unwrap_or(Seat::Ordinary)
    }

    /// Another request joined the execution `leader` leads: it waits in the
    /// seat of all its requests from now. An entry not yet in the dispatcher
    /// reads its seat as it joins ([`Self::join_dispatcher`]).
    ///
    /// The seat is read under the placement lock, as the join reads it, so
    /// reads are applied in the order they were made: two joins racing each
    /// other, or a join racing the entry's own enqueue, cannot install an
    /// older combination over a newer one.
    /// Signals `arrived` once, when the next reseat has found its entry and
    /// is about to take `connections` and then `placing`.
    #[cfg(test)]
    pub(super) fn on_reseat_waiting_for_test(&self, arrived: std::sync::mpsc::Sender<()>) {
        *self.reseat_waiting_probe.lock().unwrap() = Some(arrived);
    }

    pub(super) fn reseat_leader(&self, leader: &RequestIdentity) {
        let Some(entry_id) = self
            .queue
            .with_entry_by_identity(leader, |entry| entry.id.clone())
        else {
            return;
        };
        #[cfg(test)]
        if let Some(arrived) = self.reseat_waiting_probe.lock().unwrap().take() {
            let _ = arrived.send(());
        }
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        if !placing.core.contains(&entry_id) {
            return;
        }
        let seat = self.seat_of(leader);
        placing.seat_reads += 1;
        let read = placing.seat_reads;
        if let (Some(entitled_from), Some(pending)) =
            (seat.entitled_from(), placing.pending.get_mut(&entry_id))
        {
            if !pending.interactive {
                pending.reserve_from_unix_ms = pending
                    .reserve_from_unix_ms
                    .min(entitled_from.max(unix_time_ms()));
            }
        }
        self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
            core.set_seat(&entry_id, seat, now, &mut admit)
        });
        drop(placing);
        drop(connections);
        self.queue.set_seat(leader, seat, read);
    }

    pub(super) fn lock_placing(&self) -> std::sync::MutexGuard<'_, Placing> {
        self.placing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The compile slot width `executor_id` last announced, net of its
    /// standing work; `None` before it announces a room. A provisional
    /// reading for words said ahead of placement: the executor decides at
    /// launch from its own width.
    pub(crate) fn compile_slot_width(&self, executor_id: &str) -> Option<u32> {
        self.lock_placing()
            .core
            .room(executor_id)
            .map(|(_, room, _)| room.slots.width)
    }

    /// The requests offered to this machine and not yet claimed or declined:
    /// sent before the machine's last report could show them.
    pub(super) fn offered_requests_on(&self, executor_id: &str) -> Vec<Arc<CellRequest>> {
        let placing = self.lock_placing();
        placing
            .core
            .offered_on(executor_id)
            .iter()
            .filter_map(|entry| {
                placing
                    .pending
                    .get(entry)
                    .map(|pending| pending.request.clone())
            })
            .collect()
    }

    /// Run one dispatcher mutator under the placement lock, with `admit`
    /// reading `connections`, and carry out what it decided. The caller holds
    /// the connection lock, which comes first.
    fn dispatch_locked(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut Placing,
        act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects,
    ) {
        let now = unix_time_ms();
        self.refresh_shared_host_budgets(connections, &mut placing.core, now);
        let mut room_refusals = Vec::new();
        let mut refused_on = Vec::new();
        let mut effects = decide(
            connections,
            placing,
            now,
            &mut room_refusals,
            &mut refused_on,
            act,
        );
        loop {
            // An entry assigned after its task had gone was never offered:
            // it leaves, giving back what its assignment took. It has no
            // task to be assigned to again, so this ends.
            let gone = carry_out(connections, placing, effects);
            if gone.is_empty() {
                break;
            }
            effects = decide(
                connections,
                placing,
                now,
                &mut room_refusals,
                &mut refused_on,
                |core, mut admit, now| {
                    let mut effects = Effects::default();
                    for entry_id in &gone {
                        effects.absorb(core.withdraw(entry_id, now, &mut admit));
                    }
                    effects
                },
            );
        }
        placing.admit_refused.extend(refused_on);
        let work = placing.core.take_work();
        self.counters
            .placement_work(work.passes, work.fit_evaluations);
        #[cfg(test)]
        {
            let stranded = placing.core.stranded(now);
            assert!(
                stranded.is_empty(),
                "waiting entries fit an announced room they were never offered: {stranded:?}"
            );
        }
        if !room_refusals.is_empty() {
            self.note_room_refusal(room_refusals);
        }
    }

    /// [`Self::dispatch_locked`], taking both locks in order.
    fn dispatch(&self, act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects) {
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        self.dispatch_locked(&connections, &mut placing, act);
    }

    /// Start this fleet's placement tasks, once, on the runtime the fleet was
    /// built on when it has one: the deadline task, and the one that works
    /// needs out again when the profile store learns something. Each is
    /// supervised, so a panic in one is logged and the task started again.
    fn ensure_placing_task(&self) {
        if self
            .placing_task
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.supervise("placement deadline", Self::run_placing_deadlines);
        self.supervise("learned needs re-figure", Self::run_learned_refigures);
    }

    /// Run `task` until it returns, starting it again after each panic. A
    /// panic is logged at ERROR with what it said; the restart waits a
    /// second, so a task that panics at once every time is loud, not hot.
    fn supervise<Task, Run>(&self, name: &'static str, task: Task)
    where
        Task: Fn(Fleet) -> Run + Send + 'static,
        Run: std::future::Future<Output = ()> + Send + 'static,
    {
        let fleet = self.clone();
        let supervisor = async move {
            loop {
                match cairn_common::task::spawn(task(fleet.clone())).await {
                    Ok(()) => return,
                    Err(error) if error.is_panic() => {
                        let panic = error.into_panic();
                        let said = panic
                            .downcast_ref::<&str>()
                            .map(|said| (*said).to_string())
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_else(|| "no message".into());
                        log::error!("the {name} task panicked ({said}); starting it again");
                    }
                    // Cancelled: the runtime is shutting down.
                    Err(_) => return,
                }
                tokio::select! {
                    _ = fleet.runner_stop.stopped() => return,
                    () = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, supervisor);
            }
            None => {
                cairn_common::task::spawn(supervisor);
            }
        }
    }

    /// Work needs out again when the profile store learns something, once
    /// per burst of writes. A start, first or after a panic, looks once at
    /// once, so writes made while no task watched are not missed.
    async fn run_learned_refigures(self) {
        let mut learned = profile_reads::needs_moved();
        learned.borrow_and_update();
        self.refigure_learned().await;
        loop {
            tokio::select! {
                biased;
                _ = self.runner_stop.stopped() => return,
                changed = learned.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    self.refigure_learned().await;
                }
            }
        }
    }

    /// The one task that sleeps to the earliest deadline: an entry becoming
    /// entitled to hold room, or its horizon.
    async fn run_placing_deadlines(self) {
        let mut shared_history = tokio::time::interval(Duration::from_secs(5));
        shared_history.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let next = self.lock_placing().core.next_deadline();
            let deadline = async {
                match next {
                    Some(at) => {
                        tokio::time::sleep(Duration::from_millis(at.saturating_sub(unix_time_ms())))
                            .await
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = self.runner_stop.stopped() => return,
                () = self.placing_deadline.notified() => {}
                _ = shared_history.tick() => self.shared_memory_history_tick(),
                () = deadline => {
                    #[cfg(test)]
                    if std::mem::take(&mut self.lock_placing().panic_at_deadline) {
                        panic!("injected into the placement deadline task");
                    }
                    self.expire_placing(unix_time_ms());
                }
            }
        }
    }

    /// Snapshot and expire the same set of horizons under the placement lock.
    pub(super) fn expire_placing(&self, now: u64) {
        let unattached = self.unattached_enrolled_remotes();
        loop {
            // Read queue inputs before taking connections and placing. An entry
            // may join meanwhile; retry rather than expire it without an account.
            let entry_ids = self.lock_placing().core.expiring(now);
            let inputs: HashMap<_, _> = entry_ids
                .into_iter()
                .map(|entry_id| {
                    let input = self
                        .queue
                        .with_entry(&entry_id, |entry| {
                            (
                                entry.declined.clone(),
                                entry.state.executor_id().map(str::to_string),
                            )
                        })
                        .unwrap_or_default();
                    (entry_id, input)
                })
                .collect();
            let connections = self.lock_connections();
            let mut placing = self.lock_placing();
            let expiring = placing.core.expiring(now);
            if expiring
                .iter()
                .any(|entry_id| !inputs.contains_key(entry_id))
            {
                continue;
            }
            for entry_id in expiring {
                let (declines, offered_to) = &inputs[&entry_id];
                let rejected = account_rows(
                    &connections,
                    &unattached,
                    &placing,
                    &entry_id,
                    declines,
                    offered_to.as_deref(),
                    now,
                )
                .map(|account| account.rows)
                .unwrap_or_default()
                .into_iter()
                .map(|row| row.recorded(now))
                .collect();
                placing.expiring.insert(entry_id, rejected);
            }
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, _| {
                core.deadline_reached(now, &mut admit)
            });
            placing.expiring.clear();
            return;
        }
    }

    /// What this entry needs on each machine it may run on, worked out off
    /// every lock. `only` limits it to one machine.
    pub(super) async fn figure(
        &self,
        request: &CellRequest,
        plan: Option<&ReservationPlan>,
        interactive: bool,
        execution_residency: Option<&ResidencyFence>,
        hosted_work: Option<&HostedWork>,
        only: Option<&str>,
    ) -> Figured {
        // A warmth pin is a preference among the machines that could take
        // the work, so they are all figured; the dispatcher keeps the home
        // first.
        let released = release_form(request);
        let request = released.as_ref().unwrap_or(request);
        let now = unix_time_ms();
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let lane = preference_inputs::cadence_lane(&self.purposes.lock().unwrap(), &identity);
        let entry_id = lane.as_ref().and_then(|_| {
            self.queue
                .with_entry_by_identity(&identity, |entry| entry.id.clone())
        });
        // The expected run can come from any candidate, not just the machine
        // whose facts moved.
        let only = only.filter(|_| lane.is_none());
        let bound = if lane.is_some() {
            self.runner_events.placement_restart_bound().await
        } else {
            runner_events::RESTART_BOUND_CEILING_MS
        };
        // Each machine that may run the work, whether it is away for now,
        // and whether that absence ends on its own (an update, not a drain).
        type Snapshot = Vec<(ExecutorConnectionState, bool, bool)>;
        let (machines, seen): (Snapshot, HashMap<String, Epoch>) = {
            let connections = self.lock_connections();
            let seen: HashMap<String, Epoch> = {
                let placing = self.lock_placing();
                connections
                    .keys()
                    .filter(|id| only.is_none_or(|only| only == id.as_str()))
                    .filter_map(|id| {
                        epoch(&connections, &placing.facts, id).map(|at| (id.clone(), at))
                    })
                    .collect()
            };
            let scope = PlacementScope::of(request);
            // A Mac refused nesting by the credential floor alone takes a lane
            // that needs it only while no Mac that can nest could.
            let ordered: Vec<&ExecutorConnectionState> = connections.values().collect();
            let nests_elsewhere = !nested_sandbox_preference(&ordered, scope, now).is_empty();
            let machines: Snapshot = connections
                .values()
                .filter(|entry| only.is_none_or(|id| id == entry.identity.executor_id))
                .filter(|entry| {
                    !nests_elsewhere
                        || scope.selector.is_none_or(|selector| {
                            nested_sandbox_fit(&entry.advertisement.capabilities, selector)
                                != NestedSandboxFit::Waivable
                        })
                })
                .filter_map(|entry| match candidate_rejection(entry, scope, now) {
                    None => Some((entry.clone(), false, false)),
                    Some(reason) if clears_with_time(&reason) => {
                        Some((entry.clone(), false, false))
                    }
                    Some(reason) if away_for_now(&reason) => {
                        Some((entry.clone(), true, waits_on_machine(&reason)))
                    }
                    Some(_) => None,
                })
                .collect();
            (machines, seen)
        };
        #[cfg(test)]
        {
            let hook = self.lock_placing().after_snapshot.take();
            if let Some(hook) = hook {
                hook(self.clone()).await;
            }
        }
        let mut figured = Figured {
            restart_dependent: lane.is_some(),
            seen,
            ..Figured::default()
        };
        let mut process_evidence = std::collections::BTreeMap::new();
        for (machine, away, returns) in &machines {
            let executor_id = machine.identity.executor_id.clone();
            let resolved = match plan {
                Some(plan) => {
                    let duration_context = resource_profiles::DurationContext {
                        class: request.command_class,
                        warmth: candidate_warmth(machine, request, now).for_lookup(),
                        now_unix_ms: now,
                    };
                    let mut resolved = off_frame(|| {
                        plan.resolve_for(
                            request,
                            &machine.identity.device_id,
                            &executor_id,
                            &machine.advertisement.capabilities,
                            machine
                                .room
                                .as_ref()
                                .map_or(0, |held| held.room.standing.cores),
                            duration_context,
                        )
                    })
                    .await;
                    process_evidence.insert(
                        executor_id.clone(),
                        PlacementReplayInputs {
                            process_evidence: resolved.process_evidence.clone(),
                            hard_key: hard_key_facts(machine, &resolved),
                        },
                    );
                    self.record_memory_lookup_failures(&mut resolved, &executor_id);
                    Some(resolved)
                }
                None => None,
            };
            let reservation = resolved
                .as_ref()
                .map_or(&request.resource_reservation, |resolved| {
                    &resolved.reservation
                });
            if let Some(reason) = hard_process_refusal(machine, resolved.as_ref())
                .or_else(|| executor_bound_rejection(machine, reservation))
                .or_else(|| super::selection::stated_floor_rejection(machine, reservation))
                .or_else(|| {
                    peer_protocol_rejection(
                        machine,
                        PlacementScope {
                            ..PlacementScope::of(request)
                        },
                    )
                })
            {
                figured.excluded.push(PlacementRejection {
                    unreadable_memory: Vec::new(),
                    drain_blockers: Vec::new(),
                    prediction: None,
                    executor_name: executor_public_name(machine),
                    executor_id,
                    reason,
                });
                continue;
            }
            // A machine emptied for an update is a candidate never offered
            // the work, so it can keep deferred or clamped work off a machine
            // behind it until it returns. An operator's drain is no wait.
            if *away && !*returns {
                figured.away.push(executor_id);
                continue;
            }
            // Whether the executor will judge this work as provisioning there,
            // by its own predicate, against the cells the machine posted.
            let resident_here = execution_residency.is_some_and(|fence| {
                fence.is_active_among(&request.project_id, &machine.snapshot.cells)
            });
            let provisions = cairn_common::executor_protocol::admission_provisions(
                &offered_repository(request, machine.colocated),
                resident_here,
            );
            let idle_fallback = super::selection::idle_fallback(machine, resolved.as_ref());
            figured.candidates.insert(
                executor_id.clone(),
                assemble_candidate(CandidateInputs {
                    reservation,
                    command_class: request.command_class,
                    admission_kind: super::residency_routes::admission_kind(request),
                    interactive,
                    work: pipe_floor_work(request),
                    needs_build_volume: cairn_common::executor_protocol::needs_build_volume(
                        &offered_repository(request, machine.colocated),
                    ),
                    provisions: provisions.then_some(request.project_id.as_str()),
                    slots: CompileSlots::net(
                        machine
                            .advertisement
                            .capabilities
                            .admission_concurrency_budget(),
                        machine
                            .room
                            .as_ref()
                            .map_or(0, |held| held.room.standing.cores),
                    ),
                    warm: preferred_here(request, machine),
                    key: process_evidence.get(&executor_id).map_or_else(
                        HardKey::default,
                        |input| {
                            candidate_hard_key(
                                Some(&input.process_evidence),
                                input.hard_key.as_inputs(),
                            )
                        },
                    ),
                    away: *away,
                    idle_fallback,
                    executor_id: executor_id.as_str(),
                    scratch_holder_executor_id: request
                        .scratch_sync
                        .as_ref()
                        .and_then(|estimate| estimate.holder_executor_id.as_deref()),
                    publication: request.publication.is_some(),
                    work_class: request.placement_work_class,
                    machine_role: machine.machine_role,
                    hosted: hosted_work,
                }),
            );
            if let Some(resolved) = resolved {
                figured.resolved.insert(executor_id, resolved);
            }
        }
        self.queue
            .record_process_evidence(request, &process_evidence, unix_time_ms());
        if lane.is_some() {
            let expected = preference_inputs::expected_exposed_run(
                machines
                    .iter()
                    .filter(|(machine, _, _)| {
                        figured
                            .candidates
                            .contains_key(&machine.identity.executor_id)
                    })
                    .map(|(machine, _, _)| {
                        let duration = figured
                            .resolved
                            .get(&machine.identity.executor_id)
                            .map(|resolved| &resolved.duration);
                        (machine.colocated, duration)
                    }),
                bound,
            );
            if let Some(expected) = expected {
                let colocated = machines.iter().any(|(machine, _, _)| {
                    machine.colocated
                        && figured
                            .candidates
                            .contains_key(&machine.identity.executor_id)
                });
                let remote = machines.iter().any(|(machine, _, _)| {
                    !machine.colocated
                        && figured
                            .candidates
                            .contains_key(&machine.identity.executor_id)
                });
                if colocated {
                    let (check, platform) = lane.clone().expect("cadence lane");
                    figured.restart = Some(preference_inputs::RestartFigures {
                        check,
                        platform,
                        expected_run_ms: expected,
                        bound_ms: bound,
                        colocated: machines
                            .iter()
                            .find(|(machine, _, _)| machine.colocated)
                            .map(|(machine, _, _)| executor_public_name(machine))
                            .unwrap_or_default(),
                        remotes: HashMap::new(),
                    });
                }
                if colocated && remote {
                    let oracle = preference_inputs::DurationOracle {
                        db: plan.map(|plan| plan.db.clone()),
                    };
                    for (machine, _, _) in &machines {
                        let id = &machine.identity.executor_id;
                        let Some(candidate) = figured.candidates.get_mut(id) else {
                            continue;
                        };
                        let context = ReservationPlan::context_for(
                            &machine.identity.device_id,
                            id,
                            &machine.advertisement.capabilities,
                        );
                        let held = preference_inputs::posted_queue_hold(
                            &machine.snapshot,
                            &machine.health,
                            &preference_inputs::QueueHoldWork {
                                project_id: &request.project_id,
                                request_id: &request.request_id,
                                entry_id: entry_id.as_deref(),
                                need: &candidate.need,
                                class: request.command_class,
                            },
                            now,
                        );
                        let queue_ms = if machine.colocated || held {
                            None
                        } else {
                            let prices = preference_inputs::QueuePrices::resolve(
                                &oracle, machine, &context, now,
                            )
                            .await;
                            // The forecast's stall threshold is this machine's own
                            // predicted run, not the cross-machine restart run.
                            let run = figured
                                .resolved
                                .get(id)
                                .map(|resolved| resolved.duration.predicted_ms)
                                .unwrap_or(0);
                            preference_inputs::forecast_queue_wait(
                                machine, &prices, request, run, now,
                            )
                            .predicted_ms()
                        };
                        if !machine.colocated {
                            if let Some(restart) = &mut figured.restart {
                                restart
                                    .remotes
                                    .insert(id.clone(), (executor_public_name(machine), queue_ms));
                            }
                        }
                        candidate.preference.restart_demoted = preference_inputs::restart_demoted(
                            machine.colocated,
                            queue_ms,
                            expected,
                        );
                    }
                }
            }
        }
        if let Some(plan) = plan {
            self.counters.needs_worked_out(plan.take_needs_worked_out());
        }
        figured
    }

    /// The refusal owed at once to work that can never be placed, instead of
    /// a wait out to its horizon: targeted work no usable machine satisfies
    /// and nothing to wait for, work tied to a home that can never take it,
    /// untargeted work with nothing attached that could take it, and work
    /// every machine is too small for. A machine away for now that would
    /// hold the work is worth waiting for, so it holds off the last two.
    fn refusal_at_join(
        &self,
        request: &CellRequest,
        policy: &ActivePlacementPolicy,
        figured: &Figured,
        now: u64,
    ) -> Option<(CellOutcome, Option<PlacementDecision>)> {
        // Taken before the connection lock: it takes that lock itself.
        let unattached = self.unattached_enrolled_remotes();
        // The survey alone reads the table; everything after it takes locks
        // of its own, the connection lock among them.
        // Which refused machines the request's own selector or pin ruled out
        // is judged here, on the snapshot the refusal is decided on.
        let (surveyed, outside) = {
            let connections = self.lock_connections();
            let surveyed =
                survey_candidates(&connections, &unattached, request, now).map(|survey| {
                    let waits = survey
                        .rejected
                        .iter()
                        .any(|rejection| waits_on_machine(&rejection.reason));
                    let colocated_refused = survey.rejected.iter().any(|rejection| {
                        connections
                            .get(&rejection.executor_id)
                            .is_some_and(|entry| entry.colocated)
                    });
                    (waits, colocated_refused.then_some(survey.rejected))
                });
            let refused: Vec<&PlacementRejection> = match &surveyed {
                Ok((_, Some(rejected))) => rejected.iter().collect(),
                Ok((_, None)) => Vec::new(),
                Err(failure) => failure.rejected.iter().collect(),
            };
            let outside = outside_target(
                &connections,
                &RequestTarget::of(request),
                refused.into_iter().chain(&figured.excluded),
            );
            (surveyed, outside)
        };
        let (something_to_wait_for, refused_everywhere) = match surveyed {
            Ok(surveyed) => surveyed,
            Err(failure) => {
                let refused = refused_placement(request, now, policy, None, failure, &outside);
                return Some((
                    CellOutcome::Unavailable {
                        reason: refused.reason,
                        diagnostic: refused.diagnostic,
                    },
                    Some(refused.decision),
                ));
            }
        };
        if !figured.candidates.is_empty() || !figured.away.is_empty() {
            return None;
        }
        // A machine excluded only until it updates (an older executor whose
        // resolved reservation needs a feature it predates) is a wait too.
        if something_to_wait_for
            || figured
                .excluded
                .iter()
                .any(|rejection| waits_on_machine(&rejection.reason))
        {
            return None;
        }
        if !figured.excluded.is_empty() {
            let rejected = figured.excluded.clone();
            let machines = rejected
                .iter()
                .map(|rejection| {
                    format!(
                        "{}: {}",
                        rejection.executor_name,
                        rejection.reason.describe()
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            // A caller's stated floor is what it can change, so a refusal
            // every machine made on that floor says so, and how.
            let floor_only = rejected.iter().all(|rejection| {
                matches!(
                    rejection.reason,
                    cairn_common::executor_protocol::PlacementRejectionReason::StatedFloorExceedsBudget { .. }
                )
            });
            let diagnostic = if floor_only {
                format!(
                    "no attached machine admits this work's stated memory floor, so nothing ran: {machines}. Lower `admission.memory` to what the work needs, or name a machine that admits it with `executor`."
                )
            } else {
                format!("no attached machine can hold one process of this work: {machines}")
            };
            let refused = refused_placement(
                request,
                now,
                policy,
                None,
                PlacementFailure {
                    diagnostic,
                    rejected,
                },
                &outside,
            );
            return Some((
                CellOutcome::Unavailable {
                    reason: refused.reason,
                    diagnostic: refused.diagnostic,
                },
                Some(refused.decision),
            ));
        }
        if PlacementScope::of(request).targeted() {
            return None;
        }
        // Every attached machine refused for a reason time does not end, the
        // runner's own among them, so waiting on the colocated executor below
        // would only run out the horizon. Say what each one answered, as a
        // pinned request is told (a machine that cannot fence, say).
        if let Some(rejected) = refused_everywhere {
            let diagnostic = format!(
                "no attached machine can take this work: {}",
                rejected
                    .iter()
                    .map(|rejection| format!(
                        "{}: {}",
                        rejection.executor_name,
                        rejection.reason.describe()
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            );
            let refused = refused_placement(
                request,
                now,
                policy,
                None,
                PlacementFailure {
                    diagnostic,
                    rejected,
                },
                &outside,
            );
            return Some((
                CellOutcome::Unavailable {
                    reason: refused.reason,
                    diagnostic: refused.diagnostic,
                },
                Some(refused.decision),
            ));
        }
        let colocated = self.colocated_substrate();
        let generation_held = colocated
            .as_ref()
            .filter(|evidence| evidence.state == ExecutorSubstrateState::GenerationHeld)
            .and_then(|evidence| evidence.diagnostic.clone());
        let transient = colocated
            .filter(|evidence| {
                evidence.state != ExecutorSubstrateState::GenerationHeld
                    && now.saturating_sub(evidence.last_progress_unix_ms)
                        <= EXECUTOR_PROGRESS_FRESHNESS_MS
            })
            .filter(|_| !self.colocated_pipe_floor_refuses(pipe_floor_work(request), now));
        if transient.is_some() {
            return None;
        }
        Some((
            executor_unavailable(generation_held.unwrap_or_else(|| NO_COLOCATED_EXECUTOR.into())),
            None,
        ))
    }

    /// Enter an entry the queue holds into the dispatcher, matched once
    /// against the rooms already announced, and return the channel its
    /// assignments arrive on. Refuses at once what can never be placed.
    // The refusal is the outcome the requester is owed, carried as every
    // placement path carries it; it is returned once per join, never stored.
    #[allow(clippy::result_large_err)]
    pub(super) async fn join_dispatcher(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
    ) -> Result<mpsc::UnboundedReceiver<Delivery>, CellOutcome> {
        self.ensure_placing_task();
        let now = unix_time_ms();
        let cancelled = || CellOutcome::Cancelled {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
        };
        let (interactive, execution_residency, hosted_work, queued_at, sequence) = self
            .queue
            .with_entry(entry_id, |entry| {
                (
                    entry.interactive,
                    entry.execution_residency.clone(),
                    entry.hosted_work.clone(),
                    entry.queued_at_unix_ms(),
                    entry.sequence(),
                )
            })
            .ok_or_else(cancelled)?;
        let horizon = request.wait_horizon_unix_ms;
        let planned_reserve_from = if interactive {
            horizon
        } else {
            self.queue
                .headroom_plan(entry_id, now)
                .map_or(horizon, |plan| plan.reserve_from_unix_ms)
        };
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        loop {
            let figured = self
                .figure(
                    request,
                    plan.as_deref(),
                    interactive,
                    execution_residency.as_ref(),
                    hosted_work.as_ref(),
                    None,
                )
                .await;
            let stamp = plan.as_ref().map(|plan| plan.needs_stamp());
            let now = unix_time_ms();
            // A warmth pin refuses nothing its release could place.
            let released = release_form(request);
            let refusal =
                self.refusal_at_join(released.as_ref().unwrap_or(request), policy, &figured, now);
            let connections = self.lock_connections();
            let mut placing = self.lock_placing();
            // Refusals, resolved reservations and candidate needs all describe
            // this snapshot. Commit none of them after a resident or link moved.
            let fresh = connections.len() == figured.seen.len()
                && connections.keys().all(|id| {
                    epoch(&connections, &placing.facts, id) == figured.seen.get(id).copied()
                });
            if !fresh {
                drop(placing);
                drop(connections);
                if !matches!(
                    self.queue.state_of(entry_id),
                    Some(queue::EntryState::Queued)
                ) {
                    return Err(cancelled());
                }
                if unix_time_ms() >= horizon {
                    return Err(self.refuse_at_horizon(
                        request,
                        policy,
                        Some(entry_id),
                        Vec::new(),
                    ));
                }
                continue;
            }
            if let Some((outcome, decision)) = refusal {
                drop(placing);
                drop(connections);
                if let Some(mut decision) = decision {
                    self.stamp_update_bounds(&mut decision.rejected);
                    self.record_placement_decision(decision);
                }
                return Err(outcome);
            }
            if !PlacementScope::of(request).targeted() && !figured.candidates.is_empty() {
                // Every candidate has announced its room, and none could hold
                // this work even with nothing running and every transient
                // condition (a brake, a drain, a provisioning hold) lifted.
                // A fresh home's machine must also fit the work it hosts.
                let never = figured.candidates.iter().all(|(executor_id, candidate)| {
                    placing.core.room(executor_id).is_some_and(|(_, room, _)| {
                        let capacity = room.capacity();
                        cairn_common::executor_protocol::fits(&capacity, &candidate.need).is_err()
                            || candidate.hosted.as_ref().is_some_and(|hosted| {
                                cairn_common::executor_protocol::fits(&capacity, hosted).is_err()
                            })
                    })
                });
                if never {
                    let need = figured
                        .candidates
                        .values()
                        .next()
                        .map(|candidate| {
                            format!("{:?}", candidate.hosted.as_ref().unwrap_or(&candidate.need))
                        })
                        .unwrap_or_default();
                    return Err(executor_unavailable(format!(
                    "this work can never fit any announced machine while standing residents remain, even after running commands end: needs {need}"
                )));
                }
            }
            // Read under the placement lock, as `reseat_leader` changes it,
            // so a request joining this execution while it was figured is
            // never lost.
            let seat = self.seat_of(&identity);
            placing.seat_reads += 1;
            let seat_read = placing.seat_reads;
            // A main-cadence lane is entitled to hold room from the instant
            // its freshness ceiling passes, the same instant it stops
            // yielding, so it never holds room while it yields (tenet 1502);
            // one that also answers ordinary work is entitled as that is too.
            // A merge-queue lane is entitled at once, so smaller work cannot
            // keep filling the room a batch waits for (tenet 1547).
            // A machine honours an authorization only from its stated instant.
            let reserve_from = match (seat, seat.entitled_from()) {
                (
                    Seat::Cadence {
                        answers_ordinary: true,
                        ..
                    },
                    Some(entitled_from),
                ) if !interactive => entitled_from.max(now).min(planned_reserve_from),
                (_, Some(entitled_from)) if !interactive => entitled_from.max(now),
                _ => planned_reserve_from,
            };
            let (deliveries, receiver) = mpsc::unbounded_channel();
            let warm_home = release_form(request).and(request.pinned_executor_id.clone());
            placing.pending.insert(
                entry_id.to_string(),
                Pending {
                    restart_dependent: figured.restart_dependent,
                    restart: figured.restart,
                    request: Arc::new(request.clone()),
                    plan,
                    interactive,
                    execution_residency,
                    hosted_work,
                    resolved: figured.resolved,
                    stamp,
                    reserve_from_unix_ms: reserve_from,
                    excluded: figured.excluded,
                    warm_home: warm_home.clone(),
                    deliveries,
                },
            );
            let waiting = Waiting {
                entry_id: entry_id.to_string(),
                seat,
                priority: request.priority,
                queued_at_unix_ms: queued_at,
                sequence,
                horizon_unix_ms: horizon,
                reserve_from_unix_ms: reserve_from,
                candidates: figured.candidates,
                may_spill: request.placement_mobility.may_spill()
                    && request.pinned_executor_id.is_none()
                    && request
                        .executor
                        .as_ref()
                        .is_none_or(|selector| selector.name.is_none()),
                warm_home,
            };
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.enqueue(waiting, now, &mut admit)
            });
            // A brake already standing on a machine this entry may run on is
            // announced no more until it changes: journal it against the
            // entry now, or it would never be.
            let holds = entry_holds(&placing.core, entry_id);
            drop(placing);
            drop(connections);
            self.queue.set_seat(&identity, seat, seat_read);
            self.queue.journal_room_closures(&holds, unix_time_ms());
            self.placing_deadline.notify_one();
            return Ok(receiver);
        }
    }

    /// Wait for the dispatcher to assign this entry a machine, and answer as
    /// the old per-request loop did: the placement to offer, or the outcome
    /// the requester is owed. `deliveries` is this entry's channel, joined on
    /// first use and again when the entry has left the dispatcher (a claim
    /// that came back).
    // As `join_dispatcher`: the outcome owed, returned once, never stored.
    #[allow(clippy::result_large_err)]
    pub(super) async fn await_assignment(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<&Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
        deliveries: &mut Option<mpsc::UnboundedReceiver<Delivery>>,
    ) -> Result<Placement, CellOutcome> {
        loop {
            // A withdrawn entry may still have its expiry queued here.
            // Drain that channel before deciding whether it needs to rejoin.
            let joined = deliveries.is_some();
            if !joined {
                *deliveries = Some(
                    self.join_dispatcher(entry_id, request, plan.cloned(), policy)
                        .await?,
                );
            }
            let receiver = deliveries.as_mut().expect("joined above");
            let remaining = request.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
            let delivery =
                match tokio::time::timeout(Duration::from_millis(remaining), receiver.recv()).await
                {
                    Ok(delivery) => delivery,
                    Err(_) => Some(self.assignment_timeout_delivery(entry_id, receiver)),
                };
            match delivery {
                Some(Delivery::Assigned(assignment)) => {
                    match self.placement_for(entry_id, request, policy, &assignment) {
                        Some(placement) => return Ok(placement),
                        // The link it was assigned on is gone or closed:
                        // nothing was sent, and the entry waits again.
                        None => {
                            // No wire offer was sent for this assignment.
                            if let Some(id) = assignment.shared_charge_id {
                                abandon_shared_assignment(&mut self.lock_placing().core, id);
                            }
                            self.dispatcher_declined(entry_id, &assignment.executor_id);
                        }
                    }
                }
                Some(Delivery::Expired(mut rejected)) => {
                    self.stamp_update_bounds(&mut rejected);
                    self.leave_dispatcher(entry_id);
                    return Err(self.refuse_at_horizon(request, policy, Some(entry_id), rejected));
                }
                Some(Delivery::Released {
                    home,
                    executor_id,
                    executor_name,
                    shortfall,
                }) => {
                    self.leave_dispatcher(entry_id);
                    log::info!(
                        "placement: entry {entry_id} released from its warm home {home} to {executor_name}: {}",
                        shortfall.describe()
                    );
                    return Err(CellOutcome::Unavailable {
                        diagnostic: format!(
                            "{home} could not take this work ({}); {executor_name} can, and nothing binds it to {home}",
                            shortfall.describe()
                        ),
                        reason: CellUnavailableReason::HomeCannotPlace {
                            home,
                            alternative_executor_id: executor_id,
                            alternative_executor_name: executor_name,
                            shortfall,
                        },
                    });
                }
                None => {
                    *deliveries = None;
                    if !matches!(
                        self.queue.state_of(entry_id),
                        Some(queue::EntryState::Queued)
                    ) {
                        return Err(CellOutcome::Cancelled {
                            request_id: request.request_id.clone(),
                            attempt_id: request.attempt_id.clone(),
                        });
                    }
                }
            }
        }
    }

    /// Prefer the dispatcher's delivery even when the timeout won the poll.
    pub(super) fn assignment_timeout_delivery(
        &self,
        entry_id: &str,
        receiver: &mut mpsc::UnboundedReceiver<Delivery>,
    ) -> Delivery {
        // Snapshot first, then drain: if expiry withdrew the entry before the
        // snapshot, its authoritative account is already queued. If it happens
        // after this drain, the snapshot still describes the waiting entry.
        let rejected = self.waiting_rejections(entry_id);
        receiver.try_recv().unwrap_or(Delivery::Expired(rejected))
    }

    /// The placement an assignment stands for: the machine's current link,
    /// the profile resolved for it, and the decision record. `None` when the
    /// link it was made on is no longer current.
    fn placement_for(
        &self,
        entry_id: &str,
        request: &CellRequest,
        policy: &ActivePlacementPolicy,
        assignment: &Assignment,
    ) -> Option<Placement> {
        // Taken before the locks below: each takes a lock that comes first
        // (the connection table) or after the placing lock (the queue).
        let unattached = self.unattached_enrolled_remotes();
        let declines = self
            .queue
            .with_entry(entry_id, |entry| entry.declined.clone())
            .unwrap_or_default();
        let now = unix_time_ms();
        let connections = self.lock_connections();
        let machine = connections.get(&assignment.executor_id).filter(|machine| {
            machine.generation == assignment.generation && !machine.sender.is_closed()
        })?;
        let placing = self.lock_placing();
        let pending = placing.pending.get(entry_id)?;
        let chosen_name = executor_public_name(machine);
        // Every machine passed over, as the account tells it now: a machine
        // whose room also fit was passed over for the one preferred.
        let rows = account_rows(
            &connections,
            &unattached,
            &placing,
            entry_id,
            &declines,
            None,
            now,
        )
        .map(|account| account.rows)
        .unwrap_or_default();
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(capture) = &placing.candidate_capture {
            capture.lock().unwrap().push(format!(
                "{} / {} -> {chosen_name}: {:#?}",
                request.request_id,
                request.attempt_id,
                rows.iter().map(|row| &row.candidate).collect::<Vec<_>>()
            ));
        }
        let mut rejected: Vec<PlacementRejection> = rows
            .into_iter()
            .filter(|row| row.executor_id != assignment.executor_id)
            .map(|row| match row.candidate.status {
                CheckCandidateStatus::Fits { .. } => {
                    row.rejection(PlacementRejectionReason::OutrankedBy {
                        executor_name: chosen_name.clone(),
                    })
                }
                _ => row.recorded(now),
            })
            .collect();
        let restart = pending.restart.clone();
        let resolved = pending.resolved.get(&assignment.executor_id).cloned();
        let headroom = assignment.authorized.then_some(HeadroomAuthorization {
            reserve_from_unix_ms: pending.reserve_from_unix_ms,
            forecast_ms: None,
        });
        let candidates = placing.core.candidates(entry_id).map_or(0, HashMap::len);
        let need = placing
            .core
            .candidates(entry_id)
            .and_then(|candidates| candidates.get(&assignment.executor_id))
            .map(|candidate| format!("{:?}", candidate.need))
            .unwrap_or_default();
        let room = placing
            .core
            .room(&assignment.executor_id)
            .map(|(seq, room, _)| format!("#{seq} {room:?}"))
            .unwrap_or_default();
        drop(placing);
        let executor_name = executor_public_name(machine);
        let scope = PlacementScope::of(request);
        let reason = if request.pinned_executor_id.is_some()
            && cairn_common::executor_protocol::PinBasis::is_warmth(request.pin_basis.as_ref())
        {
            PlacementReason::Warm
        } else if request.pinned_executor_id.is_some() {
            PlacementReason::Pinned
        } else if candidates == 1 {
            PlacementReason::OnlyCandidate
        } else if !scope.targeted() && !request.placement_mobility.may_spill() {
            PlacementReason::ColocatedHome
        } else {
            PlacementReason::FirstWithRoom
        };
        log::debug!(
            "placement: entry {entry_id} assigned to {executor_name}{}: first machine with room; room {room}, need {need}",
            if assignment.reserve { " to hold room" } else { "" }
        );
        let selection = PlacementSelection {
            executor_name,
            executor_id: machine.identity.executor_id.clone(),
            colocated: machine.colocated,
            reason,
            tie_break: None,
            readings: placement_readings(&machine.health.machine),
            reservation: resolved.as_ref().map_or_else(
                || request.resource_reservation.clone(),
                |resolved| resolved.reservation.clone(),
            ),
            reservation_rationale: resolved.as_ref().map_or_else(
                || unresolved_rationale(&request.resource_reservation),
                |resolved| resolved.rationale.clone(),
            ),
            sync_cost: PlacementSyncCost::Unknown,
            object_transfer: None,
            observation_reuse: if machine.colocated {
                ObservationReuse::Colocated
            } else {
                ObservationReuse::UntrustedRemoteEnvironment
            },
            prediction: None,
            memory_ceiling: resolved
                .as_ref()
                .and_then(|resolved| resolved.memory_fit.ceiling()),
            process_fit_waived: None,
            nested_sandbox_waived: None,
            restart_exposure: restart.as_ref().map(|restart| {
                restart.record(machine.colocated, &executor_public_name(machine), &rejected)
            }),
            process_demand: resolved
                .as_ref()
                .and_then(|resolved| process_demand_record(&resolved.process_evidence, machine)),
            cache_distance: None,
        };
        let selected = selected_executor(machine);
        drop(connections);
        self.stamp_update_bounds(&mut rejected);
        let decision = placement_decision(
            request,
            now,
            Some(policy_evidence(request, policy, false)),
            None,
            PlacementOutcome::Selected(Box::new(selection)),
            rejected,
        );
        Some(Placement {
            admission: assignment.admission,
            shared_charge_id: assignment.shared_charge_id,
            selected,
            reservation: resolved,
            decision,
            above_ceiling: None,
            headroom,
        })
    }

    /// Why `entry_id` is still queued, machine by machine
    /// ([`CheckPlacementAccount`]), worked out now. `declines` and
    /// `offered_to` are the queue's, which the caller reads first: the
    /// queue's lock comes after the placing lock. `None` when the entry is
    /// not waiting in the dispatcher.
    pub(super) fn placement_account(
        &self,
        entry_id: &str,
        declines: &HashMap<String, queue::EntryDecline>,
        offered_to: Option<&str>,
        now_unix_ms: u64,
    ) -> Option<CheckPlacementAccount> {
        let unattached = self.unattached_enrolled_remotes();
        let (request_id, attempt_id, rows, pinned) = {
            let connections = self.lock_connections();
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
        // The rollout's lock, once the others are released. The update is
        // told at the minute: it says how long the drain still waits, and a
        // line quoting it changes at most once a minute.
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

    /// The account's rows as a decision's rejections, for the refusal owed
    /// when an entry's horizon arrives: recorded once, at that event.
    fn waiting_rejections(&self, entry_id: &str) -> Vec<PlacementRejection> {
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
            let connections = self.lock_connections();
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

    /// What work waiting on `executor_id`'s self-update is told: the machine,
    /// that it is being updated, and how much of that is left.
    pub(super) fn update_wait_sentence(
        &self,
        executor_id: &str,
        name: &str,
        now_unix_ms: u64,
    ) -> String {
        use cairn_common::executor_protocol::describe_clock;
        let wait = self.self_update.lock().unwrap().update_wait(executor_id);
        let progress = match wait {
            Some(rollout::UpdateWait::Draining {
                holds,
                residents,
                returns_by_unix_ms,
            }) => {
                let state = match (holds.first(), residents.as_slice()) {
                    (Some(hold), residents) => format!(
                        "{} in flight, {}{}, {}{}",
                        holds.len(),
                        if holds.len() > 1 { "the longest " } else { "" },
                        hold.label,
                        crate::resource_support::executors::hold_remaining(hold, now_unix_ms),
                        match residents {
                            [] => String::new(),
                            residents =>
                                format!("; the restart ends {}", rollout::listed(residents)),
                        }
                    ),
                    (None, []) => "empty, about to install it".to_string(),
                    (None, [one]) => format!("only {one} remains, which the restart ends"),
                    (None, residents) => format!(
                        "only {} remain, which the restart ends",
                        rollout::listed(residents)
                    ),
                };
                let back = match returns_by_unix_ms {
                    Some(at) => format!(", expected back by {}", describe_clock(at)),
                    None => ", with no safe restart time yet while work remains or the machine updating ahead has no bound".to_string(),
                };
                format!(" ({state}){back}")
            }
            Some(rollout::UpdateWait::Directed {
                at_unix_ms,
                returns_by_unix_ms,
            }) => format!(
                " (installing it, directed {} ago), expected back by {}",
                residency_routes::describe_quiet_ms(now_unix_ms.saturating_sub(at_unix_ms)),
                describe_clock(returns_by_unix_ms)
            ),
            None => String::new(),
        };
        format!(
            "{name} being emptied for an executor update{progress}, which ends on its own when it returns on the runner's build (cairn://executors/{name})"
        )
    }

    /// The entry stopped waiting: settled, retired, cancelled, expired or
    /// claimed. Room held for it is released, and what an unclaimed offer of
    /// it took from a machine's room is given back.
    pub(super) fn leave_dispatcher(&self, entry_id: &str) {
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        placing.pending.remove(entry_id);
        // A claim the queue granted before the dispatcher heard of it keeps
        // what its offer took. The queue's lock comes after the placing lock.
        let claimed_by = match self.queue.state_of(entry_id) {
            Some(queue::EntryState::Claimed { executor_id, .. }) => Some(executor_id),
            _ => None,
        };
        self.dispatch_locked(
            &connections,
            &mut placing,
            |core, mut admit, now| match &claimed_by {
                Some(executor_id) => core.claimed(entry_id, executor_id, now, &mut admit),
                None => core.withdraw(entry_id, now, &mut admit),
            },
        );
    }

    /// Hydration configures groups before the first health or placement event.
    pub(super) fn configure_shared_memory_groups(
        &self,
        groups: std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    ) -> Result<(), &'static str> {
        self.lock_placing().core.shared_memory.configure(groups)
    }

    pub(super) fn tracks_shared_memory_executor(&self, executor: &str) -> bool {
        self.lock_placing()
            .core
            .shared_memory
            .tracks_executor(executor)
    }

    /// Caller authenticates the current link and validates fresh domain/UID and
    /// committed-prefix metadata before this independent admission-free path.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn process_shared_settlement_prefix(
        &self,
        executor: &str,
        generation: u64,
        host_hash: &str,
        boot_id: &str,
        account_uid: u32,
        inventory: &cairn_common::executor_protocol::SharedMemoryCommitments,
    ) -> Result<(), &'static str> {
        let mut placing = self.lock_placing();
        let ledger = &mut placing.core.shared_memory;
        if !ledger.tracks_executor(executor) {
            return Ok(());
        }
        ledger.confirm_host_boot(executor, host_hash, boot_id, generation)?;
        ledger.confirm_account_identity(executor, generation, account_uid)?;
        let present: Vec<_> = inventory.rows.iter().map(|row| row.key.clone()).collect();
        let identity = |a: &cairn_common::executor_protocol::SharedMemoryAcquisition| {
            super::dispatcher::shared_room::AcquisitionIdentity {
                grant_id: a.grant_id.clone(),
                entry_id: a.entry_id.clone(),
                request_id: a.request_id.clone(),
                attempt_id: a.attempt_id.clone(),
            }
        };
        let settled_acquisitions: Vec<_> = inventory
            .settled_acquisitions
            .iter()
            .map(identity)
            .collect();
        let present_acquisitions: Vec<_> = inventory
            .rows
            .iter()
            .flat_map(|row| row.acquisitions.iter())
            .map(identity)
            .collect();
        ledger.accept_settlement_prefix(
            executor,
            generation,
            &super::dispatcher::shared_room::SettlementPrefix {
                incarnation: &inventory.incarnation,
                inventory_sequence: inventory.sequence,
                boot_id,
                journal_id: inventory
                    .settlement_journal_id
                    .as_deref()
                    .ok_or("no valid durable settlement prefix")?,
                through_sequence: inventory.settlement_sequence,
                settled_keys: &inventory.settled_keys,
                present_keys: &present,
                settled_acquisitions: &settled_acquisitions,
                present_acquisitions: &present_acquisitions,
            },
        )
    }

    pub(super) fn shared_memory_grant_id(
        &self,
        id: u64,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
    ) -> Option<String> {
        self.lock_placing()
            .core
            .shared_memory
            .obligations()
            .find(|o| {
                o.id == id
                    && o.entry_id == entry_id
                    && o.executor_id == executor_id
                    && o.generation == generation
            })
            .and_then(|o| o.grant_id.clone())
    }

    pub(super) fn shared_memory_tracking(&self, executor: &str) -> bool {
        self.lock_placing()
            .core
            .shared_memory
            .tracking_required(executor)
    }

    /// Clone under placement only; release the guard before taking connections.
    pub(super) fn shared_memory_settlement_ack(
        &self,
        executor: &str,
        generation: u64,
    ) -> Option<cairn_common::executor_protocol::SharedMemorySettlementAck> {
        let ack = self
            .lock_placing()
            .core
            .shared_memory
            .accepted_settlement_ack(executor, generation)?;
        Some(cairn_common::executor_protocol::SharedMemorySettlementAck {
            boot_id: ack.boot_id,
            journal_id: ack.journal_id,
            through_sequence: ack.through_sequence,
        })
    }

    pub(super) fn shared_headroom_released(
        &self,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
    ) {
        self.lock_placing()
            .core
            .shared_memory
            .headroom_released(entry_id, executor_id, generation);
    }

    /// A truthful, queue-validated refusal before grant, unlike timeout routing.
    pub(super) fn shared_offer_refused(&self, entry_id: &str, executor_id: &str, generation: u64) {
        let mut placing = self.lock_placing();
        let Some(id) = placing
            .core
            .shared_memory
            .matching(entry_id, executor_id, generation)
        else {
            return;
        };
        if placing.core.reserved_on(entry_id) == Some(executor_id) {
            // The executor retains this designated hold after refusing its offer.
            placing.core.shared_memory.set_headroom(id, true);
        } else {
            placing.core.shared_memory.resolve(id);
        }
    }

    /// Result or causally witnessed absence for this physical execution attempt.
    /// Disconnect, local timeout and cancellation requests must never call this.
    pub(super) fn shared_attempt_ended(
        &self,
        key: &(String, String),
        executor_id: &str,
        generation: u64,
    ) {
        let mut placing = self.lock_placing();
        let ids: Vec<u64> = placing
            .core
            .shared_memory
            .obligations()
            .filter(|o| {
                o.attempt.as_ref() == Some(key)
                    && o.executor_id == executor_id
                    && o.generation <= generation
            })
            .map(|o| o.id)
            .collect();
        for id in ids {
            placing.core.shared_memory.resolve(id);
        }
    }

    /// A truthful refusal or uncertain timeout routes locally, but only the
    /// separate causal hooks above may release a shared lifetime charge.
    pub(super) fn dispatcher_declined(&self, entry_id: &str, executor_id: &str) {
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        let seq = placing.core.room(executor_id).map_or(0, |(seq, _, _)| seq);
        self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
            core.decline(entry_id, executor_id, seq, now, &mut admit)
        });
    }

    /// An offer came back that the machine never heard: the entry waits again
    /// as it stands, and the room the offer took is given back.
    pub(super) fn dispatcher_requeued(&self, entry_id: &str) {
        self.dispatch(|core, mut admit, now| core.requeue(entry_id, now, &mut admit));
    }

    /// The entries `executor_id`'s link `generation` was asked to hold room
    /// for ([`Dispatcher::reserved_on_link`]).
    pub(super) fn reserved_on_link(&self, executor_id: &str, generation: u64) -> Vec<String> {
        self.lock_placing()
            .core
            .reserved_on_link(executor_id, generation)
    }

    /// A machine claimed the entry: it leaves the dispatcher, and room held
    /// for it elsewhere is released.
    pub(super) fn dispatcher_claimed(&self, entry_id: &str, executor_id: &str) {
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        placing.pending.remove(entry_id);
        self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
            core.claimed(entry_id, executor_id, now, &mut admit)
        });
    }

    /// The requests waiting for room that may run on `executor_id`, oldest
    /// first, each with the closures of that machine's room that hold it (by
    /// its own need) and, judged as the dispatcher's walk judges it, whatever
    /// else keeps it off the machine now. A machine's own queue counts only
    /// what it has been offered, so this is what waits for it that nothing
    /// else there shows.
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

    /// A machine announced its room. The caller holds the connection lock.
    ///
    /// Each room closure that holds a waiting entry there is journaled
    /// against it ([`ExecutionQueue::journal_room_closures`]).
    /// When `admit` last turned work away there, the frame takes the place of
    /// the post that would have walked the machine again
    /// ([`Self::machine_facts_posted`]), so a frame repeating its figures,
    /// which matches nothing of itself, walks it.
    pub(super) fn dispatcher_room(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: cairn_common::executor_protocol::AnnouncedRoom,
    ) {
        let mut placing = self.lock_placing();
        if placing.core.generation(executor_id) != Some(generation) {
            placing
                .attached_at
                .insert(executor_id.to_string(), unix_time_ms());
        }
        if placing.core.generation(executor_id) == Some(generation)
            && placing
                .core
                .room(executor_id)
                .is_some_and(|(held_seq, _, _)| held_seq >= seq)
        {
            return;
        }
        let slots_moved = placing
            .core
            .room(executor_id)
            .is_none_or(|(_, held, _)| held.slots != room.slots);
        // Learned tree figures and the charged reservation are priced at a
        // slot width. Do not offer a figure from the previous width while
        // its off-lock refresh is in flight.
        let repricing: Vec<_> = if slots_moved {
            placing
                .pending
                .iter()
                .filter_map(|(id, pending)| {
                    pending.plan.as_ref()?;
                    let mut candidates = placing.core.candidates(id)?.clone();
                    candidates.get_mut(executor_id)?.away = true;
                    Some((id.clone(), candidates))
                })
                .collect()
        } else {
            Vec::new()
        };
        let needs_refigure = !repricing.is_empty();
        let turned_away = placing.admit_refused.remove(executor_id);
        self.dispatch_locked(connections, &mut placing, |core, mut admit, now| {
            let mut effects = core.attach_link(executor_id, generation, now, &mut admit);
            for (id, candidates) in repricing {
                effects.absorb(core.set_candidates(&id, candidates, now, &mut admit));
            }
            let repeats = core
                .room(executor_id)
                .is_some_and(|(_, held, _)| *held == room);
            effects.absorb(core.set_room(executor_id, generation, seq, room, now, &mut admit));
            if turned_away && repeats {
                effects.absorb(core.rewalk(executor_id, now, &mut admit));
            }
            effects
        });
        let holds: Vec<_> = placing
            .core
            .waiting_on(executor_id)
            .into_iter()
            .map(|(id, _)| {
                let closures = placing.core.holds_on(&id, executor_id);
                (id, executor_id.to_string(), generation, closures)
            })
            .collect();
        drop(placing);
        // After the room is accepted, so a probe woken by this reads it.
        self.note_merge_queue_room_changed();
        self.queue.journal_room_closures(&holds, unix_time_ms());
        if needs_refigure {
            self.spawn_refigure(Some(executor_id.to_string()));
        }
    }

    /// A machine's link was made. It has no room until it announces; what
    /// each waiting entry needs there is worked out now.
    pub(super) fn dispatcher_attached(&self, executor_id: &str, generation: u64) {
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::Executor(executor_id.to_string()),
        );
        {
            let connections = self.lock_connections();
            let facts = connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)
                .map(placement_facts);
            let mut placing = self.lock_placing();
            if placing.core.generation(executor_id) != Some(generation) {
                placing
                    .attached_at
                    .insert(executor_id.to_string(), unix_time_ms());
            }
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.attach_link(executor_id, generation, now, &mut admit)
            });
            self.note_merge_queue_room_changed();
            match facts {
                Some(facts) => placing.facts.insert(executor_id.to_string(), facts),
                None => placing.facts.remove(executor_id),
            };
            if placing.pending.is_empty() {
                return;
            }
        }
        self.spawn_refigure(Some(executor_id.to_string()));
    }

    /// A machine's link ended: entries holding room there look elsewhere,
    /// and its offers, back in the queue, wait again.
    pub(super) fn dispatcher_detached(
        &self,
        executor_id: &str,
        generation: u64,
        released_offers: &[String],
    ) {
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::Executor(executor_id.to_string()),
        );
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        if placing.core.generation(executor_id) == Some(generation) {
            placing.facts.remove(executor_id);
            placing.admit_refused.remove(executor_id);
            placing.attached_at.remove(executor_id);
        }
        self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
            let mut effects = core.detach(executor_id, generation, now, &mut admit);
            for entry_id in released_offers {
                effects.absorb(core.requeue(entry_id, now, &mut admit));
            }
            effects
        });
        // A Mac that could nest leaving may let a floored one take a lane.
        let nesting = placing
            .pending
            .values()
            .any(|pending| needs_nesting(&pending.request) || pending.restart_dependent);
        drop(placing);
        drop(connections);
        self.note_merge_queue_room_changed();
        // A departing candidate may also have supplied a cadence lane's
        // longest learned run. All waiting lanes must see that departure.
        if nesting {
            self.spawn_dependent_refigure();
        }
    }

    /// Something about this machine was posted. When its placement facts
    /// moved, what each waiting entry may do there is worked out again; when
    /// `admit` last turned work away from it, its room is walked once more.
    /// Otherwise nothing runs.
    pub(super) fn machine_facts_posted(&self, executor_id: &str) {
        let moved = {
            let connections = self.lock_connections();
            let Some(facts) = connections.get(executor_id).map(placement_facts) else {
                return;
            };
            let mut placing = self.lock_placing();
            if placing.pending.is_empty() {
                placing.facts.insert(executor_id.to_string(), facts);
                return;
            }
            if placing.admit_refused.remove(executor_id) {
                self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                    core.rewalk(executor_id, now, &mut admit)
                });
            }
            placing.facts.insert(executor_id.to_string(), facts) != Some(facts)
        };
        if moved {
            self.spawn_refigure(Some(executor_id.to_string()));
        }
    }

    /// Shared commitments can free room without changing a candidate's local
    /// room or its historical fit. Reconsider every sibling under one refreshed
    /// budget, not only machines the candidate-local admission hook refused.
    pub(super) fn rewalk_shared_memory_members(&self, members: &[String]) {
        if members.is_empty() {
            return;
        }
        self.dispatch(|core, mut admit, now| {
            let mut effects = Effects::default();
            for member in members {
                effects.absorb(core.rewalk(member, now, &mut admit));
            }
            effects
        });
    }

    /// [`Self::machine_facts_posted`] for every attached machine, after a
    /// stamp that may have touched several (drains, roles, model residents).
    pub(super) fn machine_facts_posted_all(&self) {
        let machines: Vec<String> = self.lock_connections().keys().cloned().collect();
        for executor_id in machines {
            self.machine_facts_posted(&executor_id);
        }
    }

    fn spawn_dependent_refigure(&self) {
        let fleet = self.clone();
        let refigure = async move { fleet.refigure(None, false, true).await };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, refigure);
            }
            None => {
                cairn_common::task::spawn(refigure);
            }
        }
    }

    fn spawn_refigure(&self, only: Option<String>) {
        let fleet = self.clone();
        let refigure = async move { fleet.refigure(only.as_deref(), false, false).await };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, refigure);
            }
            None => {
                cairn_common::task::spawn(refigure);
            }
        }
    }

    /// The profile store learned something: work out again the needs of the
    /// entries whose scopes it named, once each.
    async fn refigure_learned(&self) {
        self.refigure(None, true, false).await;
    }

    /// Work out again what waiting entries may do on `only` (or on every
    /// machine), and hand the dispatcher what changed. With `learned`, only
    /// entries whose needs stamp moved are worked out.
    async fn refigure(&self, only: Option<&str>, learned: bool, dependent_only: bool) {
        type Work = (
            String,
            Arc<CellRequest>,
            Option<Arc<ReservationPlan>>,
            bool,
            Option<ResidencyFence>,
            Option<HostedWork>,
        );
        let entries: Vec<Work> = self
            .lock_placing()
            .pending
            .iter()
            .filter(|(_, pending)| {
                !dependent_only || pending.restart_dependent || needs_nesting(&pending.request)
            })
            .filter(|(_, pending)| {
                !learned
                    || pending
                        .plan
                        .as_ref()
                        .is_some_and(|plan| Some(plan.needs_stamp()) != pending.stamp)
            })
            .map(|(entry_id, pending)| {
                (
                    entry_id.clone(),
                    pending.request.clone(),
                    pending.plan.clone(),
                    pending.interactive,
                    pending.execution_residency.clone(),
                    pending.hosted_work.clone(),
                )
            })
            .collect();
        for (entry_id, request, plan, interactive, residency, hosted_work) in entries {
            // Whether a floored Mac may take a lane needing nesting turns on
            // every other Mac, so such a lane is figured over all of them.
            let only = only.filter(|_| !needs_nesting(&request));
            let stamp = plan.as_ref().map(|plan| plan.needs_stamp());
            let figured = self
                .figure(
                    &request,
                    plan.as_deref(),
                    interactive,
                    residency.as_ref(),
                    hosted_work.as_ref(),
                    only,
                )
                .await;
            let connections = self.lock_connections();
            let mut placing = self.lock_placing();
            let Some(current) = placing.core.candidates(&entry_id).cloned() else {
                continue;
            };
            // Merged machine by machine: what was figured replaces what the
            // entry holds only on a machine still at the epoch the snapshot
            // saw. A machine attached since keeps the candidacy its own
            // re-figure gave it, and one that moved is left to the re-figure
            // its move started.
            let fresh: HashSet<&String> = figured
                .seen
                .iter()
                .filter(|(id, at)| epoch(&connections, &placing.facts, id) == Some(**at))
                .map(|(id, _)| id)
                .collect();
            if figured.restart_dependent
                && (fresh.len() != figured.seen.len() || connections.len() != figured.seen.len())
            {
                drop(placing);
                drop(connections);
                // The attach, detach or facts move already started its own
                // refigure; do not publish any part of this older survey.
                continue;
            }
            let Some(pending) = placing.pending.get_mut(&entry_id) else {
                continue;
            };
            pending.restart_dependent = figured.restart_dependent;
            pending.restart = figured.restart;
            if learned {
                pending.stamp = stamp;
            }
            pending.resolved.retain(|id, _| !fresh.contains(id));
            pending.resolved.extend(
                figured
                    .resolved
                    .into_iter()
                    .filter(|(id, _)| fresh.contains(id)),
            );
            pending
                .excluded
                .retain(|rejection| !fresh.contains(&rejection.executor_id));
            pending.excluded.extend(
                figured
                    .excluded
                    .into_iter()
                    .filter(|rejection| fresh.contains(&rejection.executor_id)),
            );
            let mut next = current.clone();
            next.retain(|id, _| !fresh.contains(id));
            next.extend(
                figured
                    .candidates
                    .into_iter()
                    .filter(|(id, _)| fresh.contains(id)),
            );
            if next == current {
                continue;
            }
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.set_candidates(&entry_id, next, now, &mut admit)
            });
            // A machine newly a candidate may already be braked.
            let holds = entry_holds(&placing.core, &entry_id);
            drop(placing);
            drop(connections);
            self.queue.journal_room_closures(&holds, unix_time_ms());
        }
    }
}

/// One request waiting for room on a machine, with the closures of that
/// machine's room that hold it.
pub struct ParkedRequest {
    pub request_id: String,
    pub project_id: String,
    pub since_unix_ms: u64,
    pub holds: Vec<cairn_common::executor_protocol::RoomClosure>,
    /// What keeps it off the machine now, in the words of a placement
    /// account ("needs ..." completes it): what the room is short of for its
    /// need, the machine it is kept for, or a refusal that stands. `None`
    /// when nothing does, which lasts no longer than the dispatch pass that
    /// offers it.
    pub waits_for: Option<String>,
}

/// What a wait adds when an idle-memory fallback would take the work on a
/// machine whose executor predates it ([`Dispatcher::fallback_awaits_peer`]).
fn fallback_awaits_peer_words() -> String {
    let feature = cairn_common::executor_protocol::PeerFeature::IdleMemoryFallback;
    format!(
        "idle, this machine would take it alone past its memory, but its executor must speak v{} for {}",
        feature.since(),
        feature.describe()
    )
}

/// Why a waiting entry is not offered a machine it may run on.
enum KeptOff {
    /// In words: what the room is short of, or what refused it there.
    Short(String),
    /// A better machine it is held for ([`Dispatcher::held_off_by`]).
    Behind(String),
}

/// What keeps `entry_id` off `executor_id` at `now`, in the order the walk
/// passes over it: away for now, refused or turned away under the figures the
/// machine still announces, a room its need does not fit, then a better
/// machine. `None` when the walk would offer it.
fn kept_off(core: &Dispatcher, entry_id: &str, executor_id: &str, now: u64) -> Option<KeptOff> {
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
        // A fresh home is told as the placement account tells it: by the
        // work it hosts, against the room its residents leave.
        if candidate.hosted.is_some() {
            let capacity = room.capacity();
            if let Some((never, judged)) = standing_shortfall(candidate, &capacity) {
                return Some(KeptOff::Short(standing_words(&never, judged, &capacity)));
            }
        }
        let words = describe_room_short(&short, &candidate.need, left);
        return Some(KeptOff::Short(
            if core.fallback_awaits_peer(entry_id, executor_id, now) {
                format!("{words}; {}", fallback_awaits_peer_words())
            } else {
                words
            },
        ));
    }
    core.held_off_by(entry_id, executor_id, now)
        .map(|better| KeptOff::Behind(better.to_string()))
}

/// The closures holding `entry_id` on each machine it may run on, in the
/// shape [`super::queue::ExecutionQueue::journal_room_closures`] takes.
fn entry_holds(
    core: &super::dispatcher::Dispatcher,
    entry_id: &str,
) -> Vec<(
    String,
    String,
    u64,
    Vec<cairn_common::executor_protocol::RoomClosure>,
)> {
    core.holds_of(entry_id)
        .into_iter()
        .map(|(executor_id, generation, closures)| {
            (entry_id.to_string(), executor_id, generation, closures)
        })
        .collect()
}

#[cfg(any(test, feature = "test-utils"))]
impl Fleet {
    /// Every dispatcher entry of `request_id`, with its warm home and the
    /// machines it may run on, for a test to say where a batch waits.
    pub fn waiting_entries_for_test(&self, request_id: &str) -> Vec<String> {
        let placing = self.lock_placing();
        placing
            .pending
            .iter()
            .filter(|(_, pending)| pending.request.request_id == request_id)
            .map(|(entry_id, pending)| {
                let mut candidates: Vec<&String> = placing
                    .core
                    .candidates(entry_id)
                    .map(|candidates| candidates.keys().collect())
                    .unwrap_or_default();
                candidates.sort();
                format!(
                    "pinned {:?} warm home {:?} candidates {candidates:?} in core {}",
                    pending.request.pinned_executor_id,
                    pending.warm_home,
                    placing.core.contains(entry_id)
                )
            })
            .collect()
    }

    /// Whether the dispatcher placed this offer in the deferred seat.
    pub fn waiting_entry_is_deferred_for_test(&self, entry_id: &str) -> Option<bool> {
        self.lock_placing()
            .core
            .seat_of(entry_id)
            .map(|(seat, _)| seat == Seat::Deferred)
    }

    /// Capture candidate statuses at selection time, including room holds that
    /// have no rejection variant in the persisted placement-decision vocabulary.
    pub fn capture_placement_candidates_for_test(&self) -> Arc<Mutex<Vec<String>>> {
        let capture = Arc::new(Mutex::new(Vec::new()));
        self.lock_placing().candidate_capture = Some(capture.clone());
        capture
    }
}

#[cfg(test)]
impl Fleet {
    /// Run `hook` once, the next time an entry is figured, between the
    /// connection snapshot and the work worked out from it.
    pub(super) fn after_figure_snapshot_for_test(&self, hook: SnapshotHook) {
        self.lock_placing().after_snapshot = Some(hook);
    }

    /// Act on the dispatcher directly, carrying out nothing it decides.
    pub(super) fn with_dispatcher_for_test<T>(&self, act: impl FnOnce(&mut Dispatcher) -> T) -> T {
        act(&mut self.lock_placing().core)
    }

    /// Run `act` holding `connections` then `placing`, the order every
    /// placement path takes them, so nothing can hold one while waiting on
    /// the other and everything that needs either waits behind `act`.
    pub(super) fn with_placement_held_for_test<T>(&self, act: impl FnOnce() -> T) -> T {
        let _connections = self.lock_connections();
        let _placing = self.lock_placing();
        act()
    }

    /// Make the deadline task panic the next time a deadline fires.
    pub(super) fn panic_at_next_deadline_for_test(&self) {
        self.lock_placing().panic_at_deadline = true;
    }

    /// Hold `request` waiting, so a posted fact reaches `admit_refused` and
    /// the facts table rather than only recording the machine's facts.
    pub(super) fn hold_pending_for_test(&self, request: CellRequest) {
        let (deliveries, _) = mpsc::unbounded_channel();
        self.lock_placing().pending.insert(
            request.request_id.clone(),
            Pending {
                restart_dependent: false,
                restart: None,
                request: Arc::new(request),
                plan: None,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                resolved: HashMap::new(),
                stamp: None,
                reserve_from_unix_ms: 0,
                excluded: Vec::new(),
                warm_home: None,
                deliveries,
            },
        );
    }

    pub(super) fn mark_admit_refused_for_test(&self, executor_id: &str) {
        self.lock_placing()
            .admit_refused
            .insert(executor_id.to_owned());
    }

    pub(super) fn admit_refused_for_test(&self, executor_id: &str) -> bool {
        self.lock_placing().admit_refused.contains(executor_id)
    }

    pub(super) fn placement_facts_recorded_for_test(&self, executor_id: &str) -> bool {
        self.lock_placing().facts.contains_key(executor_id)
    }

    /// The machines the dispatcher holds `entry_id` a candidate on, sorted.
    pub(super) fn dispatcher_candidates_for_test(&self, entry_id: &str) -> Vec<String> {
        let mut machines: Vec<String> = self
            .lock_placing()
            .core
            .candidates(entry_id)
            .map(|candidates| candidates.keys().cloned().collect())
            .unwrap_or_default();
        machines.sort();
        machines
    }
}

#[cfg(test)]
mod shared_grant_tests {
    use super::super::dispatcher::shared_room::SharedBudget;
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn charged_retry() -> (Fleet, u64, u64) {
        let fleet = Fleet::default();
        let (older, current) = {
            let mut placing = fleet.lock_placing();
            let ledger = &mut placing.core.shared_memory;
            ledger
                .configure(BTreeMap::from([(
                    "host".into(),
                    BTreeSet::from(["a".into(), "b".into()]),
                )]))
                .unwrap();
            ledger.recover("host");
            ledger.refresh(
                "host",
                SharedBudget {
                    ceiling_bytes: 100,
                    unmatched_owned_bytes: 0,
                    valid_until_unix_ms: 1000,
                },
            );
            let older = ledger
                .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
                .unwrap()
                .unwrap();
            ledger.mark_granted("entry", "a", 1);
            let current = ledger
                .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
                .unwrap()
                .unwrap();
            (older, current)
        };
        (fleet, older, current)
    }

    fn ids(fleet: &Fleet) -> Vec<u64> {
        fleet
            .lock_placing()
            .core
            .shared_memory
            .obligations()
            .map(|o| o.id)
            .collect()
    }

    #[test]
    fn cancellation_before_grant_releases_only_the_current_exact_token() {
        let (fleet, older, current) = charged_retry();
        let pending = PendingSharedGrant::new(&fleet, Some(current));
        drop(pending); // same Drop path as cancellation or future abort
        assert_eq!(ids(&fleet), [older]);
    }

    #[test]
    fn rejected_send_releases_current_but_queued_grant_retains_debt() {
        for reject in [true, false] {
            let (fleet, older, current) = charged_retry();
            let (sender, receiver) = mpsc::unbounded_channel::<()>();
            let receiver = (!reject).then_some(receiver);
            let mut pending = PendingSharedGrant::new(&fleet, Some(current));
            let sent = sender.send(()).is_ok();
            assert_eq!(sent, !reject);
            if sent {
                pending.delivered();
            }
            drop(pending);
            assert_eq!(
                ids(&fleet),
                if reject {
                    vec![older]
                } else {
                    vec![older, current]
                }
            );
            drop(receiver);
        }
    }

    #[test]
    fn requeued_designated_headroom_charge_is_not_released_by_grant_guard() {
        let (fleet, older, current) = charged_retry();
        fleet
            .lock_placing()
            .core
            .shared_memory
            .set_headroom(current, true);
        drop(PendingSharedGrant::new(&fleet, Some(current)));
        assert_eq!(ids(&fleet), [older, current]);
    }
}

#[cfg(test)]
mod room_short_tests {
    use super::describe_room_short;
    use cairn_common::executor_protocol::{
        fits, Allowance, AloneHold, AloneReason, AloneRoom, AnnouncedRoom, CompileSlots,
        MemoryRoom, Need, RoomShort,
    };
    use cairn_common::pipe_health::PipeFloorWork;

    const GIB: u64 = 1 << 30;

    /// A 14-unit machine with one compile slot 8 jobs wide, 8 units free.
    fn room() -> AnnouncedRoom {
        AnnouncedRoom {
            standing: Default::default(),
            slots: CompileSlots { slots: 1, width: 8 },
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: 14,
                committed: 6,
            },
            memory: Some(MemoryRoom {
                available_bytes: 40 * GIB,
                owed_bytes: 0,
                total_bytes: 48 * GIB,
            }),
            memory_budget: Some(Allowance {
                limit: 40 * GIB,
                committed: 0,
            }),
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn compile() -> Need {
        Need {
            exclusive: false,
            stated: false,
            memory_bytes: 4 * GIB,
            budget_memory_bytes: 4 * GIB,
            cores: 8,
            charged_cores: 8,
            disk_bytes: 0,
            compile: true,
            unclassified: false,
            interactive: false,
            work: PipeFloorWork::Process,
            needs_build_volume: false,
            provisions: None,
            companion_group: None,
            admission: Default::default(),
        }
    }

    fn describe(room: &AnnouncedRoom, need: &Need) -> String {
        let short = fits(room, need).unwrap_err();
        assert_eq!(short, RoomShort::Capacity);
        describe_room_short(&short, need, room)
    }

    #[test]
    fn exhausted_compile_slot_is_named_not_units() {
        let mut room = room();
        room.compiling = 1;
        assert_eq!(describe(&room, &compile()), "1 compile slot, 0 of 1 free");
    }

    #[test]
    fn short_memory_budget_alone_names_only_the_budget() {
        let mut room = room();
        room.memory_budget = Some(Allowance {
            limit: 40 * GIB,
            committed: 38 * GIB,
        });
        assert_eq!(
            describe(&room, &compile()),
            "4.0 GiB of memory budget, 2.0 GiB free"
        );
    }

    #[test]
    fn short_units_are_counted_net_of_test_cores() {
        let mut room = room();
        room.cores.committed = 12;
        room.test_cores = 3;
        // Of 12 committed, 3 are test phases a compile does not pay for.
        assert_eq!(describe(&room, &compile()), "8 unit(s), 5 of 14 free");
    }

    #[test]
    fn a_lane_running_alone_is_named_not_a_memory_shortfall() {
        let mut room = room();
        room.alone = Some(AloneRoom {
            hold: AloneHold {
                request_id: "ab9af0a3".into(),
                reason: AloneReason::CommandSetsJobs,
                group: None,
            },
            charge_bytes: 0,
        });
        let need = compile();
        let short = fits(&room, &need).unwrap_err();
        assert!(matches!(short, RoomShort::Memory(_)));
        let words = describe_room_short(&short, &need, &room);
        assert_eq!(
            words,
            "its alone hold to clear (request ab9af0a3 runs alone: it sets its own build jobs, \
             which nothing priced; compile-class and unclassified work wait until it ends)"
        );
        assert!(!words.contains("of memory"));
    }
}

#[cfg(test)]
mod candidate_assembly_tests {
    use super::super::dispatcher::Preference;
    use super::super::resource_profiles::{
        stamp_measured_reservation, ProcessDemand, ProcessEvidence, SlotTree,
    };
    use super::*;
    use cairn_common::executor_protocol::ProcessDemandBasis;

    #[test]
    fn raw_memory_clamp_matches_previous_resolution_cases() {
        use super::super::placement_facts::{memory_fit_clamped, MemoryFit};
        const GIB: u64 = 1 << 30;
        for budget in [None, Some(16 * GIB)] {
            for (demand, floor) in [
                (Some(4 * GIB), None),
                (Some(32 * GIB), None),
                (None, Some(4 * GIB)),
                (None, Some(32 * GIB)),
                (Some(4 * GIB), Some(32 * GIB)),
                (Some(32 * GIB), Some(4 * GIB)),
                (None, None),
            ] {
                let mut old = MemoryFit::of(demand, budget);
                if let Some(floor) = floor {
                    if let MemoryFit::Exceeds(ceiling) = MemoryFit::of(Some(floor), budget) {
                        if !matches!(old, MemoryFit::Exceeds(held) if held.estimate_bytes > floor) {
                            old = MemoryFit::Exceeds(ceiling);
                        }
                    }
                }
                assert_eq!(
                    memory_fit_clamped(demand, floor, budget),
                    old.ceiling().is_some(),
                    "demand={demand:?}, floor={floor:?}, budget={budget:?}",
                );
            }
        }
    }

    #[test]
    fn hard_ordering_uses_resolved_evidence_and_machine_capacity() {
        const GIB: u64 = 1 << 30;
        for total in [None, Some(8 * GIB), Some(64 * GIB)] {
            for standing in [None, Some(2 * GIB)] {
                for bound in [None, Some(4 * GIB)] {
                    for kernel_kills in [false, true] {
                        for clamped in [false, true] {
                            let evidence = ProcessEvidence {
                                demand: Some(ProcessDemand {
                                    peak_bytes: 12 * GIB,
                                    name: Some("rustc".into()),
                                    suite: None,
                                    measured_on: None,
                                    kills_here: None,
                                    basis: ProcessDemandBasis::ClassPrior {
                                        platform: None,
                                        compiles: None,
                                    },
                                }),
                                unmeasured_compile: true,
                                ..ProcessEvidence::default()
                            };
                            let inputs = || HardKeyInputs {
                                total_bytes: total,
                                standing_bytes: standing,
                                memory_budget_bytes: Some(16 * GIB),
                                bound_bytes: bound,
                                context: "device:executor",
                                kernel_kills,
                                memory_fit_demand_bytes: clamped.then_some(32 * GIB),
                                memory_fit_floor_bytes: None,
                            };
                            let key = candidate_hard_key(Some(&evidence), inputs());
                            let expected_fit = total.and_then(|total| {
                                super::super::placement_facts::judge_process_evidence(
                                    &evidence,
                                    total,
                                    standing,
                                    Some(16 * GIB),
                                    bound,
                                    "device:executor",
                                    kernel_kills,
                                )
                            });
                            assert_eq!(
                                key,
                                HardKey {
                                    deferred: matches!(expected_fit, Some(ProcessFit::Deferred(_))),
                                    unmeasured_capacity: Some(total.map(|total| {
                                        super::super::placement_facts::single_process_capacity(
                                            total,
                                            standing,
                                            Some(16 * GIB),
                                            bound,
                                        )
                                    })),
                                    clamped,
                                }
                            );
                            assert_eq!(candidate_hard_key(None, inputs()), HardKey::default());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn shared_candidate_preserves_resolved_charge_and_unclassified_admission() {
        use cairn_common::executor_protocol::{
            fits, Allowance, AnnouncedRoom, MemoryRoom, RoomShort, StandingRoom,
        };

        const GIB: u64 = 1 << 30;
        let slots = CompileSlots { slots: 1, width: 8 };
        let mut room = AnnouncedRoom {
            standing: StandingRoom::default(),
            slots,
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: 8,
                committed: 8,
            },
            memory: Some(MemoryRoom {
                available_bytes: GIB,
                owed_bytes: 0,
                total_bytes: 32 * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            provisioning: vec![],
            holds: vec![],
            closures: vec![],
            transient_work: None,
        };
        // These are already resolved charges, including a possible class prior.
        // Assembly must not run resolution again or reduce a recorded charge. The
        // kind arrives already judged, and assembly passes it to `Need::of` as is.
        for (charge, kind) in [2 * GIB, 10 * GIB].into_iter().flat_map(|charge| {
            [CellAdmissionKind::Command, CellAdmissionKind::Residency].map(|kind| (charge, kind))
        }) {
            let reservation = ResourceReservation {
                memory_bytes: charge,
                concurrency_units: 2,
                source: ResourceReservationSource::Unmeasured,
                ..ResourceReservation::default()
            };
            for class in [CellCommandClass::Other, CellCommandClass::CargoTest] {
                let candidate = assemble_candidate(CandidateInputs {
                    reservation: &reservation,
                    command_class: class,
                    admission_kind: kind,
                    interactive: true,
                    work: PipeFloorWork::Process,
                    needs_build_volume: true,
                    provisions: None,
                    slots,
                    warm: false,
                    key: HardKey::default(),
                    away: false,
                    executor_id: "machine",
                    scratch_holder_executor_id: None,
                    publication: false,
                    work_class: PlacementWorkClass::ReviewChecks,
                    machine_role: MachineRole::General,
                    idle_fallback: Default::default(),
                    hosted: None,
                });
                let expected = Need::of(
                    &reservation,
                    class,
                    kind,
                    true,
                    PipeFloorWork::Process,
                    true,
                    None,
                    slots,
                );
                assert_eq!(candidate.need, expected);
                assert_eq!(candidate.need.budget_memory_bytes, charge);
                // Only a command no class names is unclassified work.
                assert_eq!(
                    candidate.need.unclassified,
                    class == CellCommandClass::Other && kind == CellAdmissionKind::Command
                );
                if candidate.need.unclassified {
                    room.compiling = 0;
                    assert_eq!(fits(&room, &candidate.need), Ok(()));
                    room.compiling = 1;
                    assert!(matches!(
                        fits(&room, &candidate.need),
                        Err(RoomShort::Memory(_))
                    ));
                }
            }
        }
    }

    #[test]
    fn shared_candidate_matches_production_fields_after_measured_stamp() {
        const GIB: u64 = 1 << 30;
        for (budget, width, expected_peak) in [
            (Some(24 * GIB), 8, 24 * GIB),
            (Some(100 * GIB), 10, 30 * GIB),
        ] {
            let evidence = ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 23 * GIB,
                    name: Some("rustc".into()),
                    suite: None,
                    measured_on: None,
                    kills_here: None,
                    basis: ProcessDemandBasis::ThisPlatform,
                }),
                slot_tree: Some(SlotTree {
                    jobs: 10,
                    tree_bytes: 30 * GIB,
                }),
                ..ProcessEvidence::default()
            };
            let encoded = serde_json::to_vec(&evidence).unwrap();
            let decoded: ProcessEvidence = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(decoded, evidence);
            let mut reservation = ResourceReservation {
                memory_bytes: 4 * GIB,
                disk_growth_bytes: GIB,
                concurrency_units: 2,
                source: ResourceReservationSource::Declared,
                ..ResourceReservation::default()
            };
            stamp_measured_reservation(&mut reservation, &decoded, budget, width);
            assert_eq!(reservation.measured_peak_bytes, Some(expected_peak));
            let slots = CompileSlots { slots: 1, width };
            for (publication, class, role, role_affinity) in [
                (
                    true,
                    PlacementWorkClass::Services,
                    MachineRole::PublishOnly,
                    true,
                ),
                (
                    true,
                    PlacementWorkClass::Services,
                    MachineRole::ServicesOnly,
                    false,
                ),
                (
                    false,
                    PlacementWorkClass::Services,
                    MachineRole::ServicesOnly,
                    true,
                ),
            ] {
                for (warm, away, holder) in [
                    (false, false, None),
                    (true, true, Some("machine")),
                    (true, false, Some("other")),
                ] {
                    let key = HardKey {
                        deferred: away,
                        unmeasured_capacity: Some(budget),
                        clamped: !warm,
                    };
                    let actual = assemble_candidate(CandidateInputs {
                        reservation: &reservation,
                        command_class: CellCommandClass::CargoTest,
                        admission_kind: CellAdmissionKind::Command,
                        interactive: true,
                        work: PipeFloorWork::Process,
                        needs_build_volume: true,
                        provisions: Some("project"),
                        slots,
                        warm,
                        key,
                        away,
                        executor_id: "machine",
                        scratch_holder_executor_id: holder,
                        publication,
                        work_class: class,
                        machine_role: role,
                        idle_fallback: Default::default(),
                        hosted: None,
                    });
                    let expected = Candidate {
                        need: Need::of(
                            &reservation,
                            CellCommandClass::CargoTest,
                            CellAdmissionKind::Command,
                            true,
                            PipeFloorWork::Process,
                            true,
                            Some("project"),
                            slots,
                        ),
                        warm,
                        preference: Preference {
                            restart_demoted: false,
                            role_affinity,
                            scratch_holder: holder == Some("machine"),
                        },
                        key,
                        away,
                        idle_fallback: Default::default(),
                        hosted: None,
                    };
                    // Exhaustive destructuring also makes a new candidate field
                    // require an explicit parity decision.
                    let Candidate {
                        need,
                        warm,
                        preference,
                        key,
                        away,
                        idle_fallback,
                        hosted,
                    } = actual;
                    assert_eq!(idle_fallback, expected.idle_fallback);
                    assert_eq!(hosted, expected.hosted);
                    assert_eq!(need, expected.need);
                    assert_eq!(warm, expected.warm);
                    assert_eq!(preference, expected.preference);
                    assert_eq!(key, expected.key);
                    assert_eq!(away, expected.away);
                    assert_eq!(need.budget_memory_bytes, expected_peak);
                }
            }
        }
    }
}

#[cfg(test)]
mod parked_tests {
    use super::*;
    use crate::fleet::dispatcher::{Candidate, Dispatcher, Waiting};
    use crate::fleet::residency_routes::{admission_kind, pipe_floor_work};
    use cairn_common::executor_protocol::{
        Allowance, AloneHold, AloneReason, AloneRoom, CellCommandClass, ExecutorSelector,
        MemoryRoom, OwnerDeathPolicy, ResidencyAcquireRequest, ResidencyFootprint, ResidencyHolder,
        ResourceReservation,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};

    const GIB: u64 = 1 << 30;
    const MIB: u64 = 1 << 20;
    const NOW: u64 = 1_000;
    const SLOTS: CompileSlots = CompileSlots { slots: 4, width: 8 };

    /// bbs as its page read at 13:01Z: 3 of 4 compile slots and 22 of 32
    /// units free, 11.6 GiB of memory free, and one cargoTest lane that runs
    /// alone.
    fn bbs() -> AnnouncedRoom {
        AnnouncedRoom {
            standing: Default::default(),
            slots: SLOTS,
            compiling: 1,
            test_cores: 0,
            cores: Allowance {
                limit: 32,
                committed: 10,
            },
            memory: Some(MemoryRoom {
                available_bytes: 31 * GIB,
                owed_bytes: 19 * GIB,
                total_bytes: 62 * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: Some(AloneRoom {
                hold: AloneHold {
                    request_id: "slot-872".into(),
                    reason: AloneReason::CommandSetsJobs,
                    group: None,
                },
                charge_bytes: 31 * GIB,
            }),
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    /// An agent's job environment, acquired for a terminal named onto bbs.
    fn acquisition() -> CellRequest {
        crate::fleet::residency_placement_request_for_test(&ResidencyAcquireRequest {
            holder: ResidencyHolder::Job {
                job_id: "a00cc6c2".into(),
            },
            repository: RepositoryLocator::ManagedObjects {
                project_id: "p".into(),
                repository_id: "p".into(),
                object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
            },
            executor: Some(ExecutorSelector {
                name: Some("bbs".into()),
                ..ExecutorSelector::default()
            }),
            owner_ref: None,
            selector: None,
            initial_base_commit: "abc".into(),
            footprint: ResidencyFootprint {
                memory_bytes: 64 * MIB,
                disk_growth_bytes: GIB,
            },
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 30_000,
            },
            priority: CellPriority::AgentInteractive,
            wait_horizon_unix_ms: NOW + 600_000,
            waiting_since_unix_ms: NOW,
        })
    }

    fn need_of(request: &CellRequest, kind: CellAdmissionKind) -> Need {
        Need::of(
            &request.resource_reservation,
            request.command_class,
            kind,
            true,
            pipe_floor_work(request),
            false,
            None,
            SLOTS,
        )
    }

    fn waiting(entry_id: &str, need: Need, priority: CellPriority, sequence: u64) -> Waiting {
        Waiting {
            entry_id: entry_id.into(),
            seat: Seat::Ordinary,
            priority,
            queued_at_unix_ms: NOW,
            sequence,
            horizon_unix_ms: NOW + 600_000,
            reserve_from_unix_ms: NOW + 600_000,
            candidates: [(
                "bbs".to_string(),
                Candidate {
                    need,
                    warm: false,
                    preference: Default::default(),
                    key: Default::default(),
                    away: false,
                    idle_fallback: Default::default(),
                    hosted: None,
                },
            )]
            .into(),
            warm_home: None,
            may_spill: false,
        }
    }

    fn offered(effects: &Effects) -> Vec<&str> {
        effects
            .assigned
            .iter()
            .map(|assignment| assignment.entry_id.as_str())
            .collect()
    }

    /// bbs, 12-07 (cairn/8549): a terminal's job acquisition named onto bbs,
    /// asking no units and 64 MiB, was never offered for its whole horizon
    /// while other work placed there, and bbs's page said no closure held
    /// it. It was judged an unclassified command, which waits for a lane
    /// running alone (cairn/8490), with a floor of that lane's 31 GiB charge.
    /// An acquisition runs no command: it is offered at once. An executor
    /// older than the rule still holds it, and both the parked list and the
    /// horizon's record then name the lone lane, not "nothing" or a memory
    /// inequality.
    #[test]
    fn a_job_acquisition_named_onto_a_machine_is_offered_beside_a_lane_running_alone() {
        let mut yes = |_: &str, _: &str| true;
        let mut d = Dispatcher::default();
        d.attach("bbs", 1);
        d.set_room("bbs", 1, 1, bbs(), NOW, &mut yes);

        let other = Need::of(
            &ResourceReservation {
                concurrency_units: 1,
                memory_bytes: GIB,
                ..ResourceReservation::default()
            },
            CellCommandClass::Vitest,
            CellAdmissionKind::Command,
            false,
            PipeFloorWork::Process,
            false,
            None,
            SLOTS,
        );
        let placed = d.enqueue(
            waiting("other", other, CellPriority::ReviewCheck, 0),
            NOW,
            &mut yes,
        );
        assert_eq!(offered(&placed), ["other"], "other work keeps placing");

        let request = acquisition();
        assert_eq!(request.resource_reservation.concurrency_units, 0);
        assert_eq!(
            request.executor.as_ref().and_then(|s| s.name.as_deref()),
            Some("bbs")
        );

        // As an executor older than the rule judges it: an unclassified
        // command, held behind the lone lane.
        let unclassified = need_of(&request, CellAdmissionKind::Command);
        assert!(unclassified.unclassified);
        let held = d.enqueue(
            waiting(
                "older",
                unclassified.clone(),
                CellPriority::AgentInteractive,
                1,
            ),
            NOW,
            &mut yes,
        );
        assert!(offered(&held).is_empty());
        match kept_off(&d, "older", "bbs", NOW) {
            Some(KeptOff::Short(words)) => {
                assert!(words.starts_with("its alone hold to clear"), "{words}")
            }
            _ => panic!("the parked list must name what holds it"),
        }
        let Some(Err(short)) = d.shortfall("older", "bbs", NOW) else {
            panic!("the lone lane holds it");
        };
        assert_eq!(
            room_short_reason(&short, &unclassified),
            None,
            "no memory inequality is recorded for a hold"
        );

        let need = need_of(&request, admission_kind(&request));
        assert!(!need.unclassified, "an acquisition runs no command");
        let joined = d.enqueue(
            waiting("acquire", need, CellPriority::AgentInteractive, 2),
            NOW,
            &mut yes,
        );
        assert_eq!(offered(&joined), ["acquire"], "offered at once");
        assert!(d.stranded(NOW).is_empty());
    }
}
