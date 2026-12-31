use super::super::{
    candidate::{assemble_candidate, CandidateInputs},
    dispatcher::{Assignment, Candidate, Dispatcher, Effects, HardKey, Waiting},
    placement_facts::candidate_hard_key,
    seat::Seat,
};
use super::{
    audit,
    corpus::*,
    protocol_era::PeerProtocolEra,
    service::{ServiceModel, ServiceProvenance},
};
use cairn_common::executor_protocol::*;
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellPriority;
use rand::{rngs::StdRng, seq::SliceRandom, SeedableRng};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

fn arrival_seat(model: SeatModel, entry: &Arrival) -> Seat {
    match model {
        SeatModel::Pre1502 => pre_1502_seat(entry.standing),
        SeatModel::JournaledV1 => entry.seat.expect("validated journaled seat"),
    }
}

pub(super) fn compile_slots(machine: &Machine) -> CompileSlots {
    CompileSlots {
        slots: machine.compile_slots,
        width: machine
            .concurrency_limit
            .checked_div(machine.compile_slots)
            .unwrap_or(1)
            .max(1),
    }
}
fn pre_1502_seat(standing: bool) -> Seat {
    if standing {
        Seat::cadence(0)
    } else {
        Seat::Ordinary
    }
}

fn relative_seat(seat: Seat, origin: u64) -> Seat {
    match seat {
        Seat::Cadence {
            standing_from_unix_ms,
            answers_ordinary,
        } => Seat::Cadence {
            standing_from_unix_ms: standing_from_unix_ms.saturating_sub(origin),
            answers_ordinary,
        },
        other => other,
    }
}

pub(super) fn apply_journaled_charge(
    entry: &Arrival,
    machine: &Machine,
    reservation: &mut ResourceReservation,
) -> Result<bool, String> {
    let Some(charges) = &entry.memory_charge_bytes_by_machine else {
        return Ok(false);
    };
    reservation.memory_bytes = *charges.get(&machine.id).ok_or_else(|| {
        format!(
            "missing journaled memory charge for {} on {}",
            entry.id, machine.id
        )
    })?;
    reservation.measured_peak_bytes = None;
    Ok(true)
}

pub(super) fn replayed_reservation(
    entry: &Arrival,
    machine: &Machine,
) -> Result<ResourceReservation, String> {
    let mut reservation = entry.reservation.clone();
    let journaled = apply_journaled_charge(entry, machine, &mut reservation)?;
    if let Some(evidence) = entry
        .process_evidence_by_machine
        .get(&machine.id)
        .filter(|_| !journaled)
    {
        stamp_replayed_memory(
            entry,
            machine,
            compile_slots(machine).width,
            &mut reservation,
            evidence,
        );
    }
    Ok(reservation)
}

pub(super) fn stamp_replayed_memory(
    entry: &Arrival,
    machine: &Machine,
    cpu_width: u32,
    reservation: &mut ResourceReservation,
    evidence: &crate::process_evidence::ProcessEvidence,
) {
    use crate::{
        placement_facts::cargo_slot_width,
        resource_profiles::{narrow_remeasurement_charge, stamp_measured_reservation},
    };
    use cairn_common::executor_protocol::{
        build_jobs::cargo_memory_capacity, ResourceReservationSource,
    };

    let facts = entry.hard_key_facts_by_machine.get(&machine.id);
    let budget = facts.map_or(Some(machine.memory_budget_bytes), |facts| {
        facts.memory_budget_bytes
    });
    let bound = facts.and_then(|facts| facts.bound_bytes);
    let width = if entry.command_class.is_compile_class() {
        cargo_slot_width(reservation, evidence, cpu_width, budget, bound)
    } else {
        cpu_width
    };
    stamp_measured_reservation(reservation, evidence, budget, width);
    if reservation.stated.is_none() && facts.is_some_and(|facts| facts.cargo_jobs == Some(width)) {
        let floor = facts
            .and_then(|facts| facts.memory_fit_floor_bytes)
            .unwrap_or(0);
        if let Some(charge) = narrow_remeasurement_charge(
            reservation,
            evidence,
            cargo_memory_capacity(budget, bound),
            width,
            cpu_width,
            floor,
        ) {
            reservation.memory_bytes = charge;
            reservation.measured_peak_bytes = None;
            reservation.source = ResourceReservationSource::Unmeasured;
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntryOutcome {
    pub entry_id: String,
    pub priority: CellPriority,
    pub work_class: PlacementWorkClass,
    pub mobility: PlacementMobility,
    pub waiting_since_ms: u64,
    pub first_start_ms: Option<u64>,
    pub exit_ms: u64,
    pub completed: bool,
    pub expired: bool,
    pub withdrawn: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementOutcome {
    pub entry_id: String,
    pub machine_id: String,
    pub start_ms: u64,
    pub service_ms: u64,
    pub imputed: bool,
    pub unsupported_reason: Option<String>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TraceRun {
    pub trace_id: String,
    pub reservation_digest: String,
    #[serde(skip)]
    pub reservation_table: BTreeMap<String, BTreeMap<String, Vec<serde_json::Value>>>,
    pub entries: Vec<EntryOutcome>,
    pub seeded_entries: Vec<EntryOutcome>,
    pub placements: Vec<PlacementOutcome>,
    pub violations: BTreeMap<String, u64>,
    pub elapsed_ms: u64,
    pub busy_core_ms: u128,
    pub capacity_core_ms: u128,
    #[serde(skip)]
    pub dispatcher_cpu_us: Vec<f64>,
    pub compile_contention: bool,
    pub shared_memory_refusals: u64,
    pub grouped_host_busy_ms: u128,
    #[serde(skip)]
    pub headroom_holds_installed: u64,
    pub headroom_holds_lost: u64,
    pub headroom_reasks: u64,
    pub offers_refused_at_delivery: u64,
    pub offers_refused_at_delivery_by_class: BTreeMap<String, u64>,
    pub memory_safety_starts: u64,
    pub memory_safety_regressions: u64,
    pub memory_safety_starts_by_class: BTreeMap<String, u64>,
    pub memory_safety_regressions_by_class: BTreeMap<String, u64>,
}

pub(super) trait PlacementPolicy {
    fn configure_shared(&mut self, _corpus: &Corpus) -> Result<(), String> {
        Ok(())
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects;
    fn next_deadline(&self) -> Option<u64>;
    fn stranded(&self, now: u64) -> usize;
    fn reserved_on_link(&self, _machine: &str, _generation: u64) -> Vec<String> {
        Vec::new()
    }
}
pub(super) enum PolicyCommand {
    Attach(String, u64),
    Detach(String, u64),
    Room(String, u64, u64, Box<AnnouncedRoom>),
    Enqueue(Waiting),
    SetSeat(String, Seat),
    Candidates(String, HashMap<String, Candidate>),
    Decline(Assignment),
    Requeue(String),
    Claimed(String, String),
    Withdraw(String),
    Deadline,
    ResolveShared(String, Option<u64>, Vec<String>),
    SeedShared(String, String, Need),
}
#[derive(Default)]
pub(super) struct DispatcherPolicy(Dispatcher);
impl PlacementPolicy for DispatcherPolicy {
    fn configure_shared(&mut self, corpus: &Corpus) -> Result<(), String> {
        configure_shared(&mut self.0.shared_memory, corpus)
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        let admit = &mut |_: &str, _: &str| true;
        match command {
            PolicyCommand::Attach(id, generation) => {
                self.0.attach_link(&id, generation, now, admit)
            }
            PolicyCommand::Detach(id, generation) => self.0.detach(&id, generation, now, admit),
            PolicyCommand::Room(id, generation, seq, room) => {
                self.0.set_room(&id, generation, seq, *room, now, admit)
            }
            PolicyCommand::Enqueue(waiting) => self.0.enqueue(waiting, now, admit),
            PolicyCommand::SetSeat(id, seat) => self.0.set_seat(&id, seat, now, admit),
            PolicyCommand::Candidates(id, candidates) => {
                self.0.set_candidates(&id, candidates, now, admit)
            }
            PolicyCommand::Decline(a) => {
                self.0
                    .decline(&a.entry_id, &a.executor_id, a.seq, now, admit)
            }
            PolicyCommand::Requeue(id) => self.0.requeue(&id, now, admit),
            PolicyCommand::Claimed(id, machine) => self.0.claimed(&id, &machine, now, admit),
            PolicyCommand::Withdraw(id) => self.0.withdraw(&id, now, admit),
            PolicyCommand::Deadline => self.0.deadline_reached(now, admit),
            PolicyCommand::ResolveShared(entry, charge, members) => {
                let ids: Vec<_> = self
                    .0
                    .shared_memory
                    .obligations()
                    .filter(|o| o.entry_id == entry && charge.is_none_or(|id| id == o.id))
                    .map(|o| o.id)
                    .collect();
                for id in ids {
                    self.0.shared_memory.resolve(id);
                }
                let mut effects = Effects::default();
                for member in members {
                    effects.absorb(self.0.rewalk(&member, now, admit));
                }
                effects
            }
            PolicyCommand::SeedShared(entry, machine, need) => {
                self.0
                    .shared_memory
                    .charge_offer(
                        &entry,
                        &machine,
                        1,
                        need.budget_memory_bytes,
                        need.budget_memory_bytes,
                        false,
                        false,
                        now,
                    )
                    .expect("validated initial shared occupancy");
                self.0.shared_memory.mark_granted(&entry, &machine, 1);
                Effects::default()
            }
        }
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.0.reserved_on_link(machine, generation)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.0.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.0.stranded(now).len()
    }
}
fn configure_shared(
    ledger: &mut super::super::dispatcher::shared_room::SharedRoomLedger,
    corpus: &Corpus,
) -> Result<(), String> {
    ledger
        .configure(
            corpus
                .host_memory_groups
                .iter()
                .map(|(id, group)| (id.clone(), group.members.clone()))
                .collect(),
        )
        .map_err(str::to_owned)?;
    for (id, group) in &corpus.host_memory_groups {
        if !group.this_runner_is_admission_authority {
            return Err("shared-host snapshot lacks admission authority".into());
        }
        ledger.recover(id);
        ledger.refresh(
            id,
            super::super::dispatcher::shared_room::SharedBudget {
                ceiling_bytes: group.ceiling_bytes,
                unmatched_owned_bytes: group.unmatched_owned_bytes,
                sampled_owned_floor_bytes: 0,
                valid_until_unix_ms: u64::MAX,
            },
        );
    }
    Ok(())
}

#[derive(Clone)]
enum Event {
    Arrival(String),
    SetSeat(SeatChange),
    Withdraw(String),
    Finish(String, u64),
    Machine(MachineEvent),
    Claim(String, u64),
    Reject(Assignment),
    Deadline,
}
impl Event {
    fn class(&self) -> u8 {
        match self {
            Self::Arrival(_) | Self::SetSeat(_) => 0,
            Self::Withdraw(_) => 1,
            Self::Finish(..) => 2,
            Self::Machine(e) => {
                3 + match e.kind {
                    MachineEventKind::Attach => 0,
                    MachineEventKind::Detach => 1,
                    MachineEventKind::Away => 2,
                    MachineEventKind::Back => 3,
                    MachineEventKind::DrainOn => 4,
                    MachineEventKind::DrainOff => 5,
                    MachineEventKind::PressureOpen => 6,
                    MachineEventKind::PressureClose => 7,
                    MachineEventKind::DiskOpen => 8,
                    MachineEventKind::DiskClose => 9,
                }
            }
            Self::Claim(..) | Self::Reject(_) => 13,
            Self::Deadline => 14,
        }
    }
}
struct Host {
    machine: Machine,
    attached: bool,
    away: bool,
    drain: bool,
    pressure: bool,
    disk: bool,
    generation: u64,
    seq: u64,
    last_affinity: Option<String>,
}
struct Running {
    machine: String,
    need: Need,
    token: u64,
    shared_charge_id: Option<u64>,
}
struct Pending {
    assignment: Assignment,
    audited_violations: BTreeMap<String, u64>,
    need: Need,
    token: u64,
}
#[derive(Clone, Copy, Default)]
pub(super) struct EngineOptions {
    #[cfg(test)]
    force_classified: bool,
    #[cfg(test)]
    fault: Option<IntegrityFault>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntegrityFault {
    AdapterNeed,
    UnboundSnapshot,
}

impl EngineOptions {
    #[cfg(test)]
    pub(super) fn adjust(self, mut need: Need) -> Need {
        if self.force_classified {
            need.unclassified = false;
        }
        need
    }

    #[cfg(test)]
    fn corrupt_adapter(self, mut candidate: Candidate) -> Candidate {
        if self.fault == Some(IntegrityFault::AdapterNeed) {
            candidate.need.memory_bytes += 1;
        }
        candidate
    }

    #[cfg(test)]
    fn corrupt_snapshot(self, mut source: AdmissionSnapshot) -> AdmissionSnapshot {
        if self.fault == Some(IntegrityFault::UnboundSnapshot) {
            source.machine.id.push_str("-unbound");
        }
        source
    }
}

struct AdmissionSnapshot {
    machine: Machine,
    slots: CompileSlots,
    era: PeerProtocolEra,
}

struct HandedCandidate {
    candidate: Candidate,
    source: AdmissionSnapshot,
}

struct Engine<'a, P> {
    seat_model: SeatModel,
    epoch: u64,
    reserve_from: BTreeMap<String, u64>,
    peer_protocol: PeerProtocolEra,
    #[cfg(test)]
    options: EngineOptions,
    policy: P,
    model: &'a ServiceModel,
    multiplier: f64,
    latency: u64,
    shared_groups: Vec<std::collections::BTreeSet<String>>,
    audit_shared: super::super::dispatcher::shared_room::SharedRoomLedger,
    audit_charges: BTreeMap<String, u64>,
    shared_blocked: std::collections::BTreeSet<(String, String)>,
    now: u64,
    serial: u64,
    events: BTreeMap<(u64, u8, u64), Event>,
    rng: StdRng,
    hosts: BTreeMap<String, Host>,
    entries: BTreeMap<String, Arrival>,
    outcomes: BTreeMap<String, EntryOutcome>,
    running: BTreeMap<String, Running>,
    pending: BTreeMap<String, Pending>,
    executor_holds: BTreeMap<String, (String, Need)>,
    handed_candidates: BTreeMap<String, BTreeMap<String, HandedCandidate>>,
    announced_rooms: BTreeMap<String, (u64, AnnouncedRoom)>,
    announced_holds: BTreeMap<String, BTreeMap<String, (u64, Need)>>,
    lost_holds: std::collections::BTreeSet<String>,
    result: TraceRun,
    terminal_conflict: bool,
    delivery_refused_at: BTreeMap<String, u64>,
}
impl<P: PlacementPolicy> Engine<'_, P> {
    fn options(&self) -> EngineOptions {
        #[cfg(test)]
        {
            self.options
        }
        #[cfg(not(test))]
        {
            EngineOptions::default()
        }
    }
    fn event_class(&self, event: &Event) -> u8 {
        if self.seat_model == SeatModel::JournaledV1 && matches!(event, Event::Machine(_)) {
            return 3;
        }
        event.class()
    }
    fn schedule(&mut self, at: u64, event: Event) {
        self.serial += 1;
        self.events
            .insert((at, self.event_class(&event), self.serial), event);
    }
    fn call(&mut self, command: PolicyCommand) -> Result<(), String> {
        let start = Instant::now();
        let effects = self.policy.apply(command, self.now);
        self.result
            .dispatcher_cpu_us
            .push(start.elapsed().as_secs_f64() * 1_000_000.0);
        self.effects(effects)?;
        let era = self.peer_protocol;
        let mut blocked = std::collections::BTreeSet::new();
        for (id, out) in &self.outcomes {
            if out.completed
                || out.expired
                || out.withdrawn
                || self.running.contains_key(id)
                || self.pending.contains_key(id)
            {
                continue;
            }
            for (machine, host) in &self.hosts {
                if !host.attached || !audit::replay_candidate(era, &self.entries[id], &host.machine)
                {
                    continue;
                }
                let need = audit::executor_need_with_options(
                    era,
                    &self.entries[id],
                    &host.machine,
                    self.slots(machine),
                    self.options(),
                )?;
                if !self.audit_shared.can_offer(
                    id,
                    machine,
                    host.generation,
                    need.budget_memory_bytes,
                    need.memory_bytes,
                    need.interactive && !need.compile,
                    self.now,
                ) {
                    blocked.insert((id.clone(), machine.clone()));
                }
            }
        }
        self.result.shared_memory_refusals +=
            blocked.difference(&self.shared_blocked).count() as u64;
        self.shared_blocked = blocked;
        Ok(())
    }
    fn snapshot(&self, id: &str) -> AdmissionSnapshot {
        let machine = self.hosts[id].machine.clone();
        AdmissionSnapshot {
            slots: compile_slots(&machine),
            era: self.peer_protocol,
            machine,
        }
    }
    fn candidate(
        &self,
        entry: &Arrival,
        source: &AdmissionSnapshot,
    ) -> Result<(Candidate, serde_json::Value), String> {
        let id = source.machine.id.as_str();
        let host = &self.hosts[id];
        let reservation = replayed_reservation(entry, &source.machine)?;
        let candidate = assemble_candidate(CandidateInputs {
            reservation: &reservation,
            command_class: entry.command_class,
            admission_kind: source
                .era
                .judged_kind(entry.admission_kind, &source.machine)?,
            interactive: entry.priority == CellPriority::AgentInteractive,
            work: PipeFloorWork::Process,
            needs_build_volume: true,
            provisions: None,
            slots: source.slots,
            warm: entry.affinity.is_some() && entry.affinity == host.last_affinity,
            key: entry
                .hard_key_facts_by_machine
                .get(id)
                .map_or_else(HardKey::default, |facts| {
                    candidate_hard_key(entry.process_evidence_by_machine.get(id), facts.as_inputs())
                }),
            away: host.away,
            executor_id: id,
            os: &source.machine.os,
            scratch_holder_executor_id: entry.home_machine.as_deref(),
            publication: false,
            work_class: entry.work_class,
            machine_role: source.machine.role,
            idle_fallback: Default::default(),
            hosted: None,
        });
        #[cfg(test)]
        let candidate = Candidate {
            need: self.options.adjust(candidate.need),
            ..candidate
        };
        #[cfg(test)]
        let candidate = self.options.corrupt_adapter(candidate);
        let need = &candidate.need;
        let evidence = serde_json::json!({
            "reservation": reservation,
            "need": {
                "memory_bytes": need.memory_bytes,
                "budget_memory_bytes": need.budget_memory_bytes,
                "cores": need.cores,
                "charged_cores": need.charged_cores,
                "disk_bytes": need.disk_bytes,
                "compile": need.compile,
                "unclassified": need.unclassified,
                "interactive": need.interactive,
                "work": match need.work {
                    PipeFloorWork::ShortCommand => "short_command",
                    PipeFloorWork::Process => "process",
                },
                "needs_build_volume": need.needs_build_volume,
                "provisions": need.provisions,
            },
        });
        Ok((candidate, evidence))
    }
    fn slots(&self, id: &str) -> CompileSlots {
        compile_slots(&self.hosts[id].machine)
    }
    fn candidates(&mut self, entry: &Arrival) -> Result<HashMap<String, Candidate>, String> {
        let era = self.peer_protocol;
        let ids: Vec<_> = self
            .hosts
            .iter()
            .filter(|(_, h)| h.attached)
            .filter(|(_, h)| audit::replay_candidate(era, entry, &h.machine))
            .map(|(id, _)| id.clone())
            .collect();
        let mut candidates = HashMap::new();
        let mut handed = BTreeMap::new();
        for id in ids {
            let source = self.snapshot(&id);
            let (candidate, evidence) = self.candidate(entry, &source)?;
            let snapshots = self
                .result
                .reservation_table
                .entry(entry.id.clone())
                .or_default()
                .entry(id.clone())
                .or_default();
            if !snapshots.contains(&evidence) {
                snapshots.push(evidence);
                snapshots.sort_by_cached_key(|value| {
                    serde_json::to_string(value).expect("reservation evidence serializes")
                });
            }
            #[cfg(test)]
            let source = self.options.corrupt_snapshot(source);
            handed.insert(
                id.clone(),
                HandedCandidate {
                    candidate: candidate.clone(),
                    source,
                },
            );
            candidates.insert(id, candidate);
        }
        self.handed_candidates.insert(entry.id.clone(), handed);
        Ok(candidates)
    }
    fn effective_reserve_from(&self, entry: &Arrival) -> u64 {
        self.reserve_from
            .get(&entry.id)
            .copied()
            .unwrap_or(entry.reserve_from_ms)
    }

    fn enqueue(&mut self, id: &str) -> Result<(), String> {
        let e = self.entries[id].clone();
        if self.now >= e.horizon_ms {
            let out = self
                .outcomes
                .get_mut(id)
                .expect("every replay entry has an outcome");
            self.terminal_conflict |= out.completed || out.expired || out.withdrawn;
            out.expired = true;
            out.exit_ms = self.now;
            return self.call(PolicyCommand::Withdraw(id.into()));
        }
        let seat = relative_seat(arrival_seat(self.seat_model, &e), self.epoch);
        let reserve_from = if self.seat_model == SeatModel::JournaledV1 {
            seat.reserve_from(
                e.priority == CellPriority::AgentInteractive,
                self.now,
                e.reserve_from_ms,
            )
        } else {
            e.reserve_from_ms
        };
        self.reserve_from.insert(id.into(), reserve_from);
        let waiting = Waiting {
            entry_id: id.into(),
            seat,
            priority: e.priority,
            queued_at_unix_ms: e.waiting_since_ms,
            sequence: e.sequence,
            horizon_unix_ms: e.horizon_ms,
            reserve_from_unix_ms: reserve_from,
            candidates: self.candidates(&e)?,
            warm_home: None,
            pinned_interactive_compile: None,
            may_spill: e.mobility.may_spill()
                && e.pinned_machine.is_none()
                && e.selector.as_ref().is_none_or(|s| s.machine.is_none()),
        };
        self.call(PolicyCommand::Enqueue(waiting))
    }
    fn holds(&self, id: &str) -> BTreeMap<String, (u64, Need)> {
        self.executor_holds
            .iter()
            .filter(|(_, (machine, _))| machine == id)
            .map(|(entry, (_, need))| {
                (
                    entry.clone(),
                    (self.entries[entry].waiting_since_ms, need.clone()),
                )
            })
            .collect()
    }

    fn room(&self, id: &str) -> AnnouncedRoom {
        let h = &self.hosts[id];
        let m = &h.machine;
        let mut room = AnnouncedRoom {
            standing: StandingRoom::default(),
            slots: self.slots(id),
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: u64::from(m.concurrency_limit),
                committed: 0,
            },
            memory: Some(MemoryRoom {
                available_bytes: m.total_memory_bytes,
                owed_bytes: 0,
                total_bytes: m.total_memory_bytes,
            }),
            memory_budget: Some(Allowance {
                limit: m.memory_budget_bytes,
                committed: 0,
            }),
            disk: Some(DiskRoom {
                free_bytes: m.disk_free_bytes,
                watermark_bytes: 0,
                reserved_bytes: 0,
                inodes: None,
            }),
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: vec![],
            holds: vec![],
            closures: vec![],
            transient_work: None,
        };
        for running in self.running.values().filter(|r| r.machine == id) {
            room.charge(&running.need);
        }
        for (active, reason) in [
            (h.drain, DeclineReason::Constraint),
            (h.pressure, DeclineReason::Pressure),
            (h.disk, DeclineReason::Disk),
        ] {
            if active {
                room.closures.push(RoomClosure {
                    scope: RoomScope::Everything,
                    reason,
                    detail: None,
                    disk: None,
                    conditions: vec![],
                });
            }
        }
        let holds = self.holds(id);
        let senior = holds
            .iter()
            .min_by_key(|(entry, (since, _))| (*since, *entry));
        for (entry, (_, need)) in &holds {
            let protected = senior.is_some_and(|(first, _)| first == entry);
            room.holds.push(HeadroomRoomHold {
                entry_id: entry.clone(),
                request_id: entry.clone(),
                memory_bytes: need.memory_bytes,
                cores: need.charged_cores,
                disk_bytes: need.disk_bytes,
                protected,
            });
            if protected {
                room.charge(need);
            }
        }
        room
    }
    fn announce(&mut self, id: &str) -> Result<(), String> {
        if !self.hosts[id].attached {
            return Ok(());
        }
        let named = self.policy.reserved_on_link(id, self.hosts[id].generation);
        self.executor_holds
            .retain(|entry, (machine, _)| machine != id || named.contains(entry));
        let room = self.room(id);
        let h = self.hosts.get_mut(id).unwrap();
        h.seq += 1;
        let (generation, seq) = (h.generation, h.seq);
        self.announced_rooms
            .insert(id.into(), (generation, room.clone()));
        self.announced_holds.insert(id.into(), self.holds(id));
        self.call(PolicyCommand::Room(
            id.into(),
            generation,
            seq,
            Box::new(room),
        ))
    }

    fn offer_room(&self, machine: &str, generation: u64) -> Option<AnnouncedRoom> {
        let (announced_generation, announced) = self.announced_rooms.get(machine)?;
        if *announced_generation != generation {
            return None;
        }
        let mut room = announced.clone();
        if let Some(protected) = room.holds.iter().find(|hold| hold.protected) {
            if let Some((_, need)) = self
                .announced_holds
                .get(machine)
                .and_then(|holds| holds.get(&protected.entry_id))
            {
                room.give_back(&need.clone());
            }
        }
        let current = self.room(machine);
        room.holds = current.holds;
        if let Some(protected) = room.holds.iter().find(|hold| hold.protected) {
            if let Some((_, need)) = self.executor_holds.get(&protected.entry_id) {
                room.charge(&need.clone());
            }
        }
        for (id, pending) in &self.pending {
            if pending.assignment.executor_id == machine
                && pending.assignment.generation == generation
                && !pending.assignment.reserve
            {
                if room
                    .holds
                    .iter()
                    .any(|hold| hold.entry_id == *id && hold.protected)
                {
                    room.give_back(&pending.need);
                    room.holds.retain(|hold| hold.entry_id != *id);
                }
                room.charge(&pending.need);
            }
        }
        Some(room)
    }
    fn effects(&mut self, effects: Effects) -> Result<(), String> {
        let mut changed = Vec::new();
        for id in effects.expired {
            if !self.outcomes.contains_key(&id) {
                audit::record(&mut self.result.violations, "candidate_set");
                continue;
            }
            if let Some((machine, _)) = self.executor_holds.remove(&id) {
                changed.push(machine);
            }
            if self.now < self.entries[&id].horizon_ms {
                audit::record(&mut self.result.violations, "early_expiration");
            }
            if let Some(pending) = self.pending.remove(&id) {
                self.settle_shared(&id, pending.assignment.shared_charge_id)?;
                changed.push(pending.assignment.executor_id);
            }
            if let Some(out) = self.outcomes.get_mut(&id) {
                self.terminal_conflict |= out.completed || out.expired || out.withdrawn;
                out.exit_ms = self.now;
                out.expired = true;
            }
        }
        for (entry, machine, generation) in effects.released {
            if self.release_headroom(&entry, &machine, generation)? {
                changed.push(machine);
            }
        }
        for a in effects.assigned {
            let Some(outcome) = self.outcomes.get(&a.entry_id) else {
                audit::record(&mut self.result.violations, "candidate_set");
                continue;
            };
            if outcome.completed || outcome.expired || outcome.withdrawn {
                continue;
            }
            if self.now >= self.entries[&a.entry_id].horizon_ms {
                let outcome = self
                    .outcomes
                    .get_mut(&a.entry_id)
                    .expect("assigned outcome exists");
                outcome.expired = true;
                outcome.exit_ms = self.now;
                self.call(PolicyCommand::Withdraw(a.entry_id))?;
                continue;
            }
            let handed = self
                .handed_candidates
                .get(&a.entry_id)
                .and_then(|machines| machines.get(&a.executor_id));
            let Some(handed) = handed else {
                self.refuse_outside_candidate_set(a);
                continue;
            };
            let need = self.authoritative_need(&a.entry_id, &a.executor_id, handed)?;
            let mut audited_violations = BTreeMap::new();
            if !a.reserve {
                if let Some(room) = self.offer_room(&a.executor_id, a.generation) {
                    let host = &self.hosts[&a.executor_id];
                    audit::claim(
                        self.peer_protocol,
                        &self.entries[&a.entry_id],
                        &host.machine,
                        &room,
                        &need,
                        host.attached,
                        host.away,
                        host.drain,
                        self.now,
                        self.effective_reserve_from(&self.entries[&a.entry_id]),
                        &self.holds(&a.executor_id),
                        &mut audited_violations,
                    );
                } else {
                    audit::record(&mut audited_violations, "unannounced_offer");
                }
            }
            for (kind, count) in &audited_violations {
                *self.result.violations.entry(kind.clone()).or_default() += count;
            }
            if !self.audit_shared.can_offer(
                &a.entry_id,
                &a.executor_id,
                a.generation,
                need.budget_memory_bytes,
                need.memory_bytes,
                need.interactive && !need.compile,
                self.now,
            ) {
                audit::record(&mut self.result.violations, "shared_memory");
            }
            if let Ok(Some(charge)) = self.audit_shared.charge_offer(
                &a.entry_id,
                &a.executor_id,
                a.generation,
                need.budget_memory_bytes,
                need.memory_bytes,
                need.interactive && !need.compile,
                a.reserve,
                self.now,
            ) {
                self.audit_charges.insert(a.entry_id.clone(), charge);
            }
            self.serial += 1;
            let token = self.serial;
            let retry_floor =
                u64::from(self.delivery_refused_at.get(&a.entry_id) == Some(&self.now));
            let at = self.now.saturating_add(self.latency.max(retry_floor));
            let id = a.entry_id.clone();
            self.pending.insert(
                id.clone(),
                Pending {
                    assignment: a,
                    audited_violations,
                    need,
                    token,
                },
            );
            self.schedule(at, Event::Claim(id, token));
        }
        changed.sort();
        changed.dedup();
        for machine in changed {
            self.announce(&machine)?;
        }
        Ok(())
    }
    fn authoritative_need(
        &self,
        entry_id: &str,
        machine: &str,
        handed: &HandedCandidate,
    ) -> Result<Need, String> {
        let source = &handed.source;
        if source.machine.id != machine
            || source.slots != compile_slots(&source.machine)
            || source.era != self.peer_protocol
        {
            return Err(format!(
                "admission parity: offer snapshot for {entry_id} on {machine} is not bound to it \
                 (snapshot machine {}, slots {:?}, basis {})",
                source.machine.id,
                source.slots,
                source.era.basis()
            ));
        }
        let need = audit::executor_need_with_options(
            source.era,
            &self.entries[entry_id],
            &source.machine,
            source.slots,
            self.options(),
        )?;
        let adapter = &handed.candidate.need;
        if *adapter != need {
            return Err(format!(
                "admission parity: adapter need diverges from audit reconstruction for \
                 {entry_id} on {machine}: adapter {adapter:?}, audit {need:?}"
            ));
        }
        Ok(need)
    }
    fn refuse_outside_candidate_set(&mut self, a: Assignment) {
        audit::record(&mut self.result.violations, "candidate_set");
        let kinds = self
            .hosts
            .get(&a.executor_id)
            .map_or_else(Vec::new, |host| {
                audit::hard_violations(
                    self.peer_protocol,
                    &self.entries[&a.entry_id],
                    &host.machine,
                )
            });
        for kind in kinds {
            audit::record(&mut self.result.violations, kind);
        }
        let at = self.now.saturating_add(self.latency.max(1));
        self.schedule(at, Event::Reject(a));
    }
    fn reject(&mut self, mut a: Assignment) -> Result<(), String> {
        if self.pending.contains_key(&a.entry_id)
            || self.running.contains_key(&a.entry_id)
            || self
                .outcomes
                .get(&a.entry_id)
                .is_some_and(|o| o.completed || o.expired || o.withdrawn)
        {
            return Ok(());
        }
        let Some(seq) = self.hosts.get(&a.executor_id).map(|host| host.seq) else {
            return self.call(PolicyCommand::Decline(a));
        };
        a.seq = seq;
        let machine = a.executor_id.clone();
        self.call(PolicyCommand::Decline(a))?;
        self.announce(&machine)
    }
    fn settle_shared(&mut self, entry: &str, charge: Option<u64>) -> Result<(), String> {
        if let Some(id) = self.audit_charges.remove(entry) {
            self.audit_shared.resolve(id);
        }
        let members = self
            .shared_groups
            .iter()
            .flat_map(|group| group.iter().cloned())
            .collect();
        self.call(PolicyCommand::ResolveShared(entry.into(), charge, members))
    }
    fn refresh(&mut self) -> Result<(), String> {
        let ids: Vec<_> = self
            .outcomes
            .iter()
            .filter(|(id, o)| {
                !o.completed && !o.expired && !o.withdrawn && !self.running.contains_key(*id)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            let entry = self.entries[&id].clone();
            let candidates = self.candidates(&entry)?;
            self.call(PolicyCommand::Candidates(id, candidates))?;
        }
        Ok(())
    }
    fn audit_start_safety(&mut self, id: &str, chosen: &str) -> Result<(), String> {
        let era = self.peer_protocol;
        let entry = &self.entries[id];
        let class = serde_json::to_value(entry.work_class)
            .expect("work class serializes")
            .as_str()
            .expect("work class is a string")
            .to_owned();
        self.result.memory_safety_starts += 1;
        *self
            .result
            .memory_safety_starts_by_class
            .entry(class.clone())
            .or_default() += 1;
        let chosen_key = audit::safety_key(entry, chosen);
        let mut regression = false;
        for (machine, handed) in self.handed_candidates.get(id).into_iter().flatten() {
            let host = &self.hosts[machine];
            if !host.attached
                || host.away
                || !audit::replay_candidate(era, entry, &host.machine)
                || !audit::strictly_safer(audit::safety_key(entry, machine), chosen_key)
            {
                continue;
            }
            let need = self.authoritative_need(id, machine, handed)?;
            if audit::room_admits(
                entry,
                &self.room(machine),
                &need,
                self.now,
                self.effective_reserve_from(entry),
                &self.holds(machine),
            ) && self.audit_shared.can_offer(
                id,
                machine,
                host.generation,
                need.budget_memory_bytes,
                need.memory_bytes,
                need.interactive && !need.compile,
                self.now,
            ) {
                regression = true;
                break;
            }
        }
        if regression {
            self.result.memory_safety_regressions += 1;
            *self
                .result
                .memory_safety_regressions_by_class
                .entry(class)
                .or_default() += 1;
        }
        Ok(())
    }
    fn claim(&mut self, id: String, token: u64) -> Result<(), String> {
        let Some(p) = self.pending.get(&id).filter(|p| p.token == token) else {
            return Ok(());
        };
        let machine = p.assignment.executor_id.clone();
        if p.assignment.reserve && self.lost_holds.remove(&id) {
            self.result.headroom_reasks += 1;
        }
        let h = &self.hosts[&machine];
        if !h.attached
            || h.away
            || h.pressure
            || h.disk
            || h.drain
            || h.generation != p.assignment.generation
        {
            let a = p.assignment.clone();
            self.pending.remove(&id);
            self.settle_shared(&id, a.shared_charge_id)?;
            self.call(PolicyCommand::Decline(a))?;
            return self.announce(&machine);
        }
        let room = self.room(&machine);
        let holds = self.holds(&machine);
        // WHY: mirrors cairn-exec's evaluate_admission_ledger, room_of and admission_verdict, and
        // its protected-headroom branch: admission is evaluated anew at delivery.
        {
            let entry = &self.entries[&id];
            let passed = audit::passed_hold(
                entry,
                &room,
                &p.need,
                self.now,
                self.effective_reserve_from(entry),
                &holds,
            );
            let delivery = if room.holds.iter().any(|hold| hold.protected) {
                fits_offer(
                    &room,
                    &p.need,
                    passed.map_or(Precedence::Behind, Precedence::Passes),
                )
            } else {
                fits(&room, &p.need)
            };
            if delivery.is_err() {
                let mut pending = self.pending.remove(&id).unwrap();
                self.delivery_refused_at.insert(id.clone(), self.now);
                if !pending.assignment.reserve {
                    self.result.offers_refused_at_delivery += 1;
                    *self
                        .result
                        .offers_refused_at_delivery_by_class
                        .entry(self.entries[&id].work_class.as_str().into())
                        .or_default() += 1;
                }
                // WHY: mirrors the runner's placement_for, which attaches headroom only for
                // authorized offers.
                if self.now < self.entries[&id].horizon_ms
                    && pending
                        .assignment
                        .authorized_from_unix_ms
                        .is_some_and(|at| self.now >= at)
                    && fits(&room.drained(), &pending.need).is_ok()
                    && self
                        .executor_holds
                        .insert(id.clone(), (machine.clone(), pending.need.clone()))
                        .is_none()
                {
                    self.result.headroom_holds_installed += 1;
                }
                pending.assignment.seq = self.hosts[&machine].seq;
                self.settle_shared(&id, pending.assignment.shared_charge_id)?;
                self.call(PolicyCommand::Decline(pending.assignment))?;
                return self.announce(&machine);
            }
        }
        let pending = self.pending.remove(&id).unwrap();
        self.audit_start_safety(&id, &machine)?;
        let entry = &self.entries[&id];
        let h = &self.hosts[&machine];
        let mut claim_violations = BTreeMap::new();
        audit::claim(
            self.peer_protocol,
            entry,
            &h.machine,
            &room,
            &pending.need,
            h.attached,
            h.away,
            h.drain,
            self.now,
            self.effective_reserve_from(entry),
            &holds,
            &mut claim_violations,
        );
        for (kind, count) in claim_violations {
            if !pending.audited_violations.contains_key(&kind) {
                *self.result.violations.entry(kind).or_default() += count;
            }
        }
        let warm = entry.affinity.is_some() && entry.affinity == h.last_affinity;
        let estimate = self.model.estimate(entry, &machine, warm, self.multiplier);
        self.result.placements.push(PlacementOutcome {
            entry_id: id.clone(),
            machine_id: machine.clone(),
            start_ms: self.now,
            service_ms: estimate.duration_ms,
            imputed: matches!(estimate.provenance, ServiceProvenance::Imputed),
            unsupported_reason: estimate
                .unsupported_counterfactual
                .map(|reason| match reason {
                    super::service::UnsupportedReason::MachineClassUnsupported => {
                        "machine_class_unsupported".into()
                    }
                    super::service::UnsupportedReason::NeverRan => "never_ran".into(),
                }),
        });
        self.hosts.get_mut(&machine).unwrap().last_affinity = entry.affinity.clone();
        if let Some(out) = self.outcomes.get_mut(&id) {
            out.first_start_ms.get_or_insert(self.now);
        }
        self.running.insert(
            id.clone(),
            Running {
                machine: machine.clone(),
                need: pending.need,
                token,
                shared_charge_id: pending.assignment.shared_charge_id,
            },
        );
        self.schedule(
            self.now.saturating_add(estimate.duration_ms.max(1)),
            Event::Finish(id.clone(), token),
        );
        self.executor_holds.remove(&id);
        self.call(PolicyCommand::Claimed(id, machine.clone()))?;
        self.announce(&machine)
    }
    fn release_installed_headroom(&mut self, entry: &str, machine: &str) -> bool {
        if self
            .executor_holds
            .get(entry)
            .is_some_and(|(held, _)| held == machine)
        {
            self.executor_holds.remove(entry);
            return true;
        }
        false
    }

    fn release_headroom(
        &mut self,
        entry: &str,
        machine: &str,
        generation: u64,
    ) -> Result<bool, String> {
        let Some(host) = self.hosts.get(machine) else {
            audit::record(&mut self.result.violations, "candidate_set");
            return Ok(false);
        };
        if host.generation != generation {
            return Ok(false);
        }
        let mut changed = self.release_installed_headroom(entry, machine);
        if self.pending.get(entry).is_some_and(|p| {
            p.assignment.executor_id == machine
                && p.assignment.generation == generation
                && p.assignment.reserve
        }) {
            let pending = self.pending.remove(entry).unwrap();
            self.settle_shared(entry, pending.assignment.shared_charge_id)?;
            changed = true;
        }
        Ok(changed)
    }

    fn machine_event(&mut self, event: MachineEvent) -> Result<(), String> {
        let id = event.machine;
        let kind = event.kind;
        if let Some(capacity) = event.capacity {
            self.hosts.get_mut(&id).unwrap().machine = capacity;
        }
        match kind {
            MachineEventKind::Detach | MachineEventKind::Away => {
                self.executor_holds.retain(|_, (machine, _)| machine != &id);
                let generation = self.hosts[&id].generation;
                if kind == MachineEventKind::Detach {
                    self.hosts.get_mut(&id).unwrap().attached = false;
                } else {
                    self.hosts.get_mut(&id).unwrap().away = true;
                }
                self.call(PolicyCommand::Detach(id.clone(), generation))?;
                let offered: Vec<_> = self
                    .pending
                    .iter()
                    .filter(|(_, p)| p.assignment.executor_id == id)
                    .map(|(e, _)| e.clone())
                    .collect();
                for entry in offered {
                    if let Some(pending) = self.pending.remove(&entry) {
                        self.settle_shared(&entry, pending.assignment.shared_charge_id)?;
                    }
                    self.call(PolicyCommand::Requeue(entry))?;
                }
                let running: Vec<_> = self
                    .running
                    .iter()
                    .filter(|(_, r)| r.machine == id)
                    .map(|(e, _)| e.clone())
                    .collect();
                for entry in running {
                    if let Some(running) = self.running.remove(&entry) {
                        self.settle_shared(&entry, running.shared_charge_id)?;
                    }
                    self.call(PolicyCommand::Requeue(entry.clone()))?;
                    self.enqueue(&entry)?;
                }
            }
            MachineEventKind::Attach | MachineEventKind::Back => {
                let h = self.hosts.get_mut(&id).unwrap();
                h.attached = true;
                h.generation += 1;
                h.seq = 0;
                let generation = h.generation;
                self.call(PolicyCommand::Attach(id.clone(), generation))?;
            }
            MachineEventKind::DrainOn => self.hosts.get_mut(&id).unwrap().drain = true,
            MachineEventKind::DrainOff => self.hosts.get_mut(&id).unwrap().drain = false,
            MachineEventKind::PressureOpen => self.hosts.get_mut(&id).unwrap().pressure = true,
            MachineEventKind::PressureClose => self.hosts.get_mut(&id).unwrap().pressure = false,
            MachineEventKind::DiskOpen => self.hosts.get_mut(&id).unwrap().disk = true,
            MachineEventKind::DiskClose => self.hosts.get_mut(&id).unwrap().disk = false,
        }
        let drained = self.room(&id).drained();
        let lost: Vec<_> = self
            .executor_holds
            .iter()
            .filter(|(_, (machine, need))| machine == &id && fits(&drained, need).is_err())
            .map(|(entry, _)| entry.clone())
            .collect();
        for entry in lost {
            self.executor_holds.remove(&entry);
            self.lost_holds.insert(entry);
            self.result.headroom_holds_lost += 1;
        }
        self.refresh()?;
        self.announce(&id)
    }
    fn integrate(&mut self, next: u64) {
        let delta = u128::from(next - self.now);
        self.result.capacity_core_ms += delta
            * self
                .hosts
                .values()
                .filter(|h| h.attached && !h.away)
                .map(|h| u128::from(h.machine.concurrency_limit))
                .sum::<u128>();
        self.result.busy_core_ms += delta
            * self
                .running
                .values()
                .map(|r| u128::from(r.need.charged_cores))
                .sum::<u128>();
        self.result.grouped_host_busy_ms += delta
            * self
                .shared_groups
                .iter()
                .filter(|members| {
                    self.running
                        .values()
                        .any(|running| members.contains(&running.machine))
                })
                .count() as u128;
        self.now = next;
    }
    fn contention(&mut self) -> Result<(), String> {
        let era = self.peer_protocol;
        let mut contended = false;
        for (machine, h) in &self.hosts {
            if !h.attached || h.away {
                continue;
            }
            let mut demand = 0;
            for (id, o) in &self.outcomes {
                let entry = &self.entries[id];
                if o.expired
                    || o.withdrawn
                    || o.completed
                    || !audit::replay_candidate(era, entry, &h.machine)
                {
                    continue;
                }
                if self
                    .candidate(entry, &self.snapshot(machine))?
                    .0
                    .need
                    .compile
                {
                    demand += 1;
                }
            }
            contended |= demand > h.machine.compile_slots as usize;
        }
        self.result.compile_contention |= contended;
        Ok(())
    }
}
pub fn run_trace(
    corpus: &Corpus,
    trace: &Trace,
    model: &ServiceModel,
    seed: u64,
    multiplier: f64,
) -> Result<TraceRun, String> {
    run_with_policy(
        corpus,
        trace,
        model,
        seed,
        multiplier,
        DispatcherPolicy::default(),
    )
}
pub(super) fn run_with_policy<P: PlacementPolicy>(
    corpus: &Corpus,
    trace: &Trace,
    model: &ServiceModel,
    seed: u64,
    multiplier: f64,
    policy: P,
) -> Result<TraceRun, String> {
    run_with_options(
        corpus,
        trace,
        model,
        seed,
        multiplier,
        policy,
        EngineOptions::default(),
    )
}

#[cfg(test)]
pub(super) fn run_trace_force_classified(
    corpus: &Corpus,
    trace: &Trace,
    model: &ServiceModel,
    seed: u64,
    multiplier: f64,
) -> Result<TraceRun, String> {
    run_with_options(
        corpus,
        trace,
        model,
        seed,
        multiplier,
        DispatcherPolicy::default(),
        EngineOptions {
            force_classified: true,
            fault: None,
        },
    )
}

fn run_with_options<P: PlacementPolicy>(
    corpus: &Corpus,
    trace: &Trace,
    model: &ServiceModel,
    seed: u64,
    multiplier: f64,
    mut policy: P,
    _options: EngineOptions,
) -> Result<TraceRun, String> {
    if !multiplier.is_finite() || multiplier <= 0.0 {
        return Err("invalid imputation multiplier".into());
    }
    corpus.validate_seat_model()?;
    let peer_protocol = corpus.peer_protocol_era()?;
    policy.configure_shared(corpus)?;
    let mut audit_shared = super::super::dispatcher::shared_room::SharedRoomLedger::default();
    configure_shared(&mut audit_shared, corpus)?;
    let mut engine = Engine {
        seat_model: corpus.header.seat_model,
        epoch: corpus.journaled_clock_origin(trace)?.unwrap_or(0),
        reserve_from: BTreeMap::new(),
        peer_protocol,
        #[cfg(test)]
        options: _options,
        policy,
        model,
        multiplier,
        latency: trace.offer_latency_ms,
        shared_groups: corpus
            .host_memory_groups
            .values()
            .map(|g| g.members.clone())
            .collect(),
        audit_shared,
        audit_charges: BTreeMap::new(),
        shared_blocked: std::collections::BTreeSet::new(),
        now: 0,
        serial: 0,
        events: BTreeMap::new(),
        rng: StdRng::seed_from_u64(seed),
        hosts: BTreeMap::new(),
        entries: BTreeMap::new(),
        outcomes: BTreeMap::new(),
        running: BTreeMap::new(),
        pending: BTreeMap::new(),
        executor_holds: BTreeMap::new(),
        handed_candidates: BTreeMap::new(),
        announced_rooms: BTreeMap::new(),
        announced_holds: BTreeMap::new(),
        lost_holds: std::collections::BTreeSet::new(),
        terminal_conflict: false,
        delivery_refused_at: BTreeMap::new(),
        result: TraceRun {
            trace_id: trace.id.clone(),
            ..TraceRun::default()
        },
    };
    for machine in &corpus.machines {
        if engine
            .hosts
            .insert(
                machine.id.clone(),
                Host {
                    machine: machine.clone(),
                    attached: trace.initially_attached.contains(&machine.id),
                    away: false,
                    drain: false,
                    pressure: false,
                    disk: false,
                    generation: 1,
                    seq: 0,
                    last_affinity: None,
                },
            )
            .is_some()
        {
            return Err("duplicate machine".into());
        }
    }
    for event in &trace.events {
        if !engine.hosts.contains_key(&event.machine) {
            return Err("event names unknown machine".into());
        }
    }
    for entry in trace
        .arrivals
        .iter()
        .chain(trace.initial_running.iter().map(|r| &r.arrival))
    {
        if engine
            .entries
            .insert(entry.id.clone(), entry.clone())
            .is_some()
        {
            return Err("duplicate arrival".into());
        }
    }
    let attached: Vec<_> = engine
        .hosts
        .iter()
        .filter(|(_, h)| h.attached)
        .map(|(id, _)| id.clone())
        .collect();
    for id in attached {
        engine.call(PolicyCommand::Attach(id.clone(), 1))?;
    }
    for initial in &trace.initial_running {
        let entry = &initial.arrival;
        engine.outcomes.insert(
            entry.id.clone(),
            EntryOutcome {
                entry_id: entry.id.clone(),
                priority: entry.priority,
                work_class: entry.work_class,
                mobility: entry.mobility,
                waiting_since_ms: 0,
                first_start_ms: Some(0),
                exit_ms: 0,
                completed: false,
                expired: false,
                withdrawn: false,
            },
        );
        if !engine.hosts.contains_key(&initial.machine) {
            return Err("initial work names unknown machine".into());
        }
        engine
            .hosts
            .get_mut(&initial.machine)
            .unwrap()
            .last_affinity = initial.arrival.affinity.clone();
        let need = audit::executor_need_with_options(
            engine.peer_protocol,
            &initial.arrival,
            &engine.hosts[&initial.machine].machine,
            engine.slots(&initial.machine),
            engine.options(),
        )?;
        if let Some(charge) = engine
            .audit_shared
            .charge_offer(
                &entry.id,
                &initial.machine,
                1,
                need.budget_memory_bytes,
                need.budget_memory_bytes,
                false,
                false,
                0,
            )
            .map_err(|_| "initial shared-host occupancy exceeds snapshot")?
        {
            engine.audit_charges.insert(entry.id.clone(), charge);
        }
        engine.call(PolicyCommand::SeedShared(
            entry.id.clone(),
            initial.machine.clone(),
            need.clone(),
        ))?;
        engine.serial += 1;
        let token = engine.serial;
        engine.running.insert(
            initial.arrival.id.clone(),
            Running {
                machine: initial.machine.clone(),
                need,
                token,
                shared_charge_id: None,
            },
        );
        engine.schedule(
            initial.remaining_ms,
            Event::Finish(initial.arrival.id.clone(), token),
        );
    }
    let ids: Vec<_> = engine.hosts.keys().cloned().collect();
    for id in ids {
        engine.announce(&id)?;
    }
    let mut source = Vec::new();
    for entry in &trace.arrivals {
        source.push((
            entry.at_ms,
            entry.sequence,
            entry.id.clone(),
            Event::Arrival(entry.id.clone()),
        ));
        if let Some(at) = entry.withdrawal_ms {
            source.push((
                at,
                entry.sequence,
                entry.id.clone(),
                Event::Withdraw(entry.id.clone()),
            ));
        }
    }
    for change in trace.seat_changes.iter().flatten() {
        source.push((
            change.at_ms,
            change.sequence,
            change.entry.clone(),
            Event::SetSeat(change.clone()),
        ));
    }
    for event in &trace.events {
        source.push((
            event.at_ms,
            event.sequence,
            event.machine.clone(),
            Event::Machine(event.clone()),
        ));
    }
    source.sort_by(|a, b| {
        (a.0, engine.event_class(&a.3), a.1, &a.2).cmp(&(b.0, engine.event_class(&b.3), b.1, &b.2))
    });
    for (at, _, _, event) in source {
        engine.schedule(at, event);
    }
    loop {
        engine.events.retain(|(_, class, _), _| *class != 14);
        if let Some(deadline) = engine.policy.next_deadline() {
            if !engine
                .events
                .keys()
                .any(|(at, class, _)| *at == deadline && *class == 14)
            {
                engine.schedule(deadline, Event::Deadline);
            }
        }
        let Some((&(at, class, _), _)) = engine.events.first_key_value() else {
            break;
        };
        if at < engine.now {
            return Err("dispatcher produced a past deadline".into());
        }
        let keys: Vec<_> = engine
            .events
            .keys()
            .take_while(|(t, c, _)| *t == at && *c == class)
            .copied()
            .collect();
        let mut batch: Vec<_> = keys
            .into_iter()
            .map(|key| engine.events.remove(&key).unwrap())
            .collect();
        if engine.seat_model == SeatModel::Pre1502 || !matches!(class, 0 | 3) {
            batch.shuffle(&mut engine.rng);
        }
        engine.integrate(at);
        for event in batch {
            match event {
                Event::Arrival(id) => {
                    let e = &engine.entries[&id];
                    engine.outcomes.insert(
                        id.clone(),
                        EntryOutcome {
                            entry_id: id.clone(),
                            priority: e.priority,
                            work_class: e.work_class,
                            mobility: e.mobility,
                            waiting_since_ms: e.waiting_since_ms,
                            first_start_ms: None,
                            exit_ms: at,
                            completed: false,
                            expired: false,
                            withdrawn: false,
                        },
                    );
                    engine.enqueue(&id)?;
                    engine.contention()?;
                }
                Event::SetSeat(change) => {
                    let seat = relative_seat(change.seat, engine.epoch);
                    let entry = engine
                        .entries
                        .get_mut(&change.entry)
                        .expect("validated seat change");
                    if entry.seat != Some(change.seat) {
                        entry.seat = Some(change.seat);
                        if let Some((ceiling, reserve_from)) = seat
                            .entitled_from()
                            .zip(engine.reserve_from.get_mut(&change.entry))
                        {
                            *reserve_from = (*reserve_from).min(ceiling.max(at));
                        }
                    }
                    engine.call(PolicyCommand::SetSeat(change.entry, seat))?;
                }
                Event::Withdraw(id) => {
                    if let Some(out) = engine
                        .outcomes
                        .get_mut(&id)
                        .filter(|o| !o.completed && !o.expired && !o.withdrawn)
                    {
                        out.exit_ms = at;
                        out.withdrawn = true;
                        let machine = engine.running.remove(&id).map(|r| r.machine).or_else(|| {
                            engine.pending.remove(&id).map(|p| p.assignment.executor_id)
                        });
                        let held_machine = engine
                            .executor_holds
                            .remove(&id)
                            .map(|(machine, _)| machine);
                        engine.call(PolicyCommand::Withdraw(id.clone()))?;
                        engine.settle_shared(&id, None)?;
                        if let Some(held_machine) = held_machine {
                            engine.announce(&held_machine)?;
                        }
                        if let Some(machine) = machine {
                            engine.announce(&machine)?;
                        }
                    }
                }
                Event::Claim(id, token) => engine.claim(id, token)?,
                Event::Reject(assignment) => engine.reject(assignment)?,
                Event::Finish(id, token) => {
                    if engine.running.get(&id).is_some_and(|r| r.token == token) {
                        let running = engine.running.remove(&id).unwrap();
                        if let Some(out) = engine.outcomes.get_mut(&id) {
                            out.completed = true;
                            out.exit_ms = at;
                        }
                        engine.settle_shared(&id, running.shared_charge_id)?;
                        engine.announce(&running.machine)?;
                    }
                }
                Event::Machine(event) => engine.machine_event(event)?,
                Event::Deadline => engine.call(PolicyCommand::Deadline)?,
            }
            let stranded = engine.policy.stranded(at);
            if stranded > 0 {
                *engine
                    .result
                    .violations
                    .entry("admission_violation:stranded".into())
                    .or_default() += stranded as u64;
            }
        }
    }
    if engine.terminal_conflict
        || engine.outcomes.len() != engine.entries.len()
        || engine.outcomes.values().any(|o| {
            usize::from(o.completed) + usize::from(o.expired) + usize::from(o.withdrawn) != 1
        })
    {
        return Err("event stream ended with missing or non-unique terminal outcomes".into());
    }
    if !engine.executor_holds.is_empty() {
        audit::record(&mut engine.result.violations, "unreleased_headroom");
    }
    engine.integrate(engine.now.max(trace.duration_ms));
    engine.result.elapsed_ms = engine.now;
    engine.result.reservation_digest = super::corpus::sha256(
        &serde_json::to_vec(&engine.result.reservation_table).map_err(|e| e.to_string())?,
    );
    let seeded: std::collections::BTreeSet<_> = trace
        .initial_running
        .iter()
        .map(|r| &r.arrival.id)
        .collect();
    for (id, outcome) in engine.outcomes {
        if seeded.contains(&id) {
            engine.result.seeded_entries.push(outcome);
        } else {
            engine.result.entries.push(outcome);
        }
    }
    Ok(engine.result)
}

#[cfg(test)]
#[path = "engine_tests.rs"]
pub(super) mod tests;
