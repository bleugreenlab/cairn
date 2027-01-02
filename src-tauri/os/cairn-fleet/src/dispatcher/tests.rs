mod cell_room;
mod compile_slots;
mod guests;
mod hard_key;
mod holds;
mod homes;
mod idle_fallback;
mod preference;
mod refusals;
mod seats;
mod shared_memory;
mod stranding;
mod turned_away;
mod warm_home;

use cairn_common::executor_protocol::{
    Allowance, AnnouncedRoom, CellCommandClass, CompileSlots, DiskRoom, HeadroomRoomHold,
    MemoryRoom, Need, ResourceReservation, ResourceReservationSource,
};
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellPriority;
use rand::Rng;

use crate::seat::Seat;

use super::*;

const GIB: u64 = 1 << 30;
const HOUR: u64 = 3_600_000;
const STOOD: Seat = Seat::cadence(0);

pub(crate) fn room(cores: u64, memory_gib: u64) -> AnnouncedRoom {
    AnnouncedRoom {
        slots: CompileSlots::of(u32::try_from(cores).unwrap()),
        compiling: 0,
        test_cores: 0,
        standing: Default::default(),
        cores: Allowance {
            limit: cores,
            committed: 0,
        },
        memory: Some(MemoryRoom {
            available_bytes: memory_gib * GIB,
            owed_bytes: 0,
            total_bytes: memory_gib * GIB,
        }),
        memory_budget: None,
        disk: Some(DiskRoom {
            free_bytes: 1_000 * GIB,
            watermark_bytes: 10 * GIB,
            reserved_bytes: 0,
            inodes: None,
        }),
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: Vec::new(),
        holds: Vec::new(),
        closures: Vec::new(),
        transient_work: None,
    }
}

pub(crate) fn need(cores: u32, memory_gib: u64) -> Need {
    Need::of(
        &ResourceReservation {
            memory_bytes: memory_gib * GIB,
            disk_growth_bytes: GIB,
            concurrency_units: cores,
            source: ResourceReservationSource::Learned,
            ..ResourceReservation::default()
        },
        CellCommandClass::Other,
        cairn_common::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(8),
    )
}

fn waiting(id: usize, machines: &[&str], need: &Need) -> Waiting {
    Waiting {
        entry_id: format!("e{id}"),
        seat: Seat::Ordinary,
        priority: CellPriority::ReviewCheck,
        queued_at_unix_ms: 1_000 + id as u64,
        sequence: id as u64,
        horizon_unix_ms: 10 * HOUR,
        reserve_from_unix_ms: 5 * HOUR,
        pinned_interactive_compile: None,
        candidates: machines
            .iter()
            .map(|machine| {
                (
                    (*machine).to_string(),
                    Candidate {
                        need: need.clone(),
                        os: String::new(),
                        warm: false,
                        preference: Preference::default(),
                        key: HardKey::default(),
                        away: false,
                        idle_fallback: Default::default(),
                        hosted: None,
                    },
                )
            })
            .collect(),
        warm_home: None,
        may_spill: true,
    }
}

fn home(id: usize, machines: &[&str], hosted: &Need) -> Waiting {
    let mut entry = waiting(id, machines, &need(0, 0));
    for candidate in entry.candidates.values_mut() {
        candidate.hosted = Some(hosted.clone());
    }
    entry
}

fn yes() -> impl FnMut(&str, &str) -> bool {
    |_, _| true
}

fn offered(effects: &Effects) -> Vec<&str> {
    effects
        .assigned
        .iter()
        .map(|assignment| assignment.entry_id.as_str())
        .collect()
}

fn holding(mut room: AnnouncedRoom, entry: usize, need: &Need) -> AnnouncedRoom {
    room.charge(need);
    room.holds.push(HeadroomRoomHold {
        entry_id: format!("e{entry}"),
        request_id: format!("r{entry}"),
        memory_bytes: need.memory_bytes,
        cores: need.cores,
        disk_bytes: need.disk_bytes,
        protected: true,
    });
    room
}

fn also_holding(mut room: AnnouncedRoom, entry: usize, need: &Need) -> AnnouncedRoom {
    room.holds.push(HeadroomRoomHold {
        entry_id: format!("e{entry}"),
        request_id: format!("r{entry}"),
        memory_bytes: need.memory_bytes,
        cores: need.cores,
        disk_bytes: need.disk_bytes,
        protected: false,
    });
    room
}

const CLAMPED: HardKey = HardKey {
    deferred: false,
    unmeasured_capacity: None,
    clamped: true,
};

const DEFERRED: HardKey = HardKey {
    deferred: true,
    unmeasured_capacity: None,
    clamped: false,
};

fn unmeasured(gib: u64) -> HardKey {
    HardKey {
        unmeasured_capacity: Some(Some(gib * GIB)),
        ..HardKey::default()
    }
}

fn keyed(mut w: Waiting, machine: &str, key: HardKey) -> Waiting {
    w.candidates.get_mut(machine).unwrap().key = key;
    w
}

fn busy(cores: u64, memory_gib: u64) -> AnnouncedRoom {
    let mut busy = room(cores, memory_gib);
    busy.cores.committed = cores;
    busy
}

fn assigned_to(effects: &Effects) -> Vec<(&str, &str)> {
    effects
        .assigned
        .iter()
        .map(|a| (a.entry_id.as_str(), a.executor_id.as_str()))
        .collect()
}

fn warm(id: usize, machines: &[&str], need: &Need, home: &str) -> Waiting {
    let mut w = waiting(id, machines, need);
    w.may_spill = false;
    w.warm_home = Some(home.into());
    w
}

fn refuses(machine: &'static str) -> impl FnMut(&str, &str) -> bool {
    move |_, executor_id| executor_id != machine
}

fn random_candidate(rng: &mut rand::rngs::StdRng, compile: bool, need: Need) -> Candidate {
    Candidate {
        need,
        os: String::new(),
        warm: rng.gen_bool(0.3),
        preference: Preference {
            restart_demoted: rng.gen_bool(0.3),
            role_affinity: rng.gen_bool(0.3),
            scratch_holder: false,
        },
        key: HardKey {
            deferred: rng.gen_bool(0.2),
            unmeasured_capacity: compile
                .then(|| rng.gen_bool(0.9).then(|| rng.gen_range(1..4) * 16 * GIB)),
            clamped: rng.gen_bool(0.2),
        },
        away: rng.gen_bool(0.1),
        idle_fallback: Default::default(),
        hosted: None,
    }
}
