use cairn_common::executor_protocol::{
    AdmissionMode, Allowance, AnnouncedRoom, CellCommandClass, CompileSlots, Need,
    ResourceReservation, ResourceReservationSource, RoomShort,
};
use cairn_common::pipe_health::PipeFloorWork;

use super::*;

fn idle_mac() -> AnnouncedRoom {
    let mut mac = room(12, 24);
    mac.memory.as_mut().unwrap().available_bytes = 18 * GIB;
    mac.memory_budget = Some(Allowance {
        limit: 24 * GIB * 85 / 100,
        committed: 0,
    });
    mac.transient_work = Some(0);
    mac
}

fn need_bytes(memory_bytes: u64) -> Need {
    Need::of(
        &ResourceReservation {
            memory_bytes,
            disk_growth_bytes: GIB,
            concurrency_units: 4,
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

fn on_mac(id: usize, machines: &[&str], bytes: u64, mac: IdleFallback) -> Waiting {
    let mut entry = waiting(id, machines, &need_bytes(bytes));
    entry.candidates.get_mut("mac").unwrap().idle_fallback = mac;
    entry
}

const INCIDENT: u64 = 199 * GIB / 10;
const SECOND_RUN: u64 = 22 * GIB;

fn mac_dispatcher(rooms: &[(&str, AnnouncedRoom)]) -> Dispatcher {
    let mut d = Dispatcher::default();
    for (id, room) in rooms {
        d.attach(id, 1);
        d.set_room(id, 1, 1, room.clone(), 0, &mut yes());
    }
    d
}

#[test]
fn a_sole_idle_mac_is_offered_work_past_its_memory_alone() {
    for bytes in [INCIDENT, SECOND_RUN] {
        let mut d = mac_dispatcher(&[("mac", idle_mac())]);
        let placed = d.enqueue(
            on_mac(0, &["mac"], bytes, IdleFallback::Eligible),
            0,
            &mut yes(),
        );
        assert_eq!(offered(&placed), ["e0"]);
        assert_eq!(
            placed.assigned[0].admission,
            AdmissionMode::IdleMemoryFallback
        );
        let small = d.enqueue(
            on_mac(1, &["mac"], GIB, IdleFallback::Eligible),
            0,
            &mut yes(),
        );
        assert!(small.assigned.is_empty());
        assert!(matches!(
            d.shortfall("e1", "mac", 0),
            Some(Err(RoomShort::Memory(_)))
        ));
        assert!(d.stranded(0).is_empty());
    }
    let mut d = mac_dispatcher(&[("mac", idle_mac())]);
    let placed = d.enqueue(
        on_mac(0, &["mac"], 4 * GIB, IdleFallback::Eligible),
        0,
        &mut yes(),
    );
    assert_eq!(placed.assigned[0].admission, AdmissionMode::Ordinary);
}

#[test]
fn a_room_that_fits_beats_an_idle_mac_fallback() {
    for bytes in [INCIDENT, SECOND_RUN] {
        let mut d = mac_dispatcher(&[("mac", idle_mac()), ("studio", room(32, 96))]);
        let mut entry = on_mac(0, &["mac", "studio"], bytes, IdleFallback::Eligible);
        entry
            .candidates
            .get_mut("mac")
            .unwrap()
            .preference
            .role_affinity = true;
        let placed = d.enqueue(entry, 0, &mut yes());
        assert_eq!(placed.assigned[0].executor_id, "studio");
        assert_eq!(placed.assigned[0].admission, AdmissionMode::Ordinary);
    }
    let mut d = mac_dispatcher(&[("mac", idle_mac()), ("studio", room(32, 96))]);
    let entry = on_mac(0, &["mac", "studio"], INCIDENT, IdleFallback::Eligible);
    let placed = d.enqueue(entry, 0, &mut |_: &str, machine: &str| machine != "studio");
    assert_eq!(placed.assigned[0].executor_id, "mac");
    assert_eq!(
        placed.assigned[0].admission,
        AdmissionMode::IdleMemoryFallback
    );
    let mut busy = room(32, 96);
    busy.memory.as_mut().unwrap().available_bytes = 10 * GIB;
    let mut d = mac_dispatcher(&[("mac", idle_mac()), ("studio", busy)]);
    let entry = on_mac(0, &["mac", "studio"], INCIDENT, IdleFallback::Eligible);
    let placed = d.enqueue(entry, 0, &mut yes());
    assert_eq!(placed.assigned[0].executor_id, "mac");
}

#[test]
fn an_idle_announcement_offers_work_only_a_fallback_takes() {
    let mut busy = idle_mac();
    busy.transient_work = Some(1);
    let mut d = mac_dispatcher(&[("mac", busy)]);
    let parked = d.enqueue(
        on_mac(0, &["mac"], INCIDENT, IdleFallback::Eligible),
        0,
        &mut yes(),
    );
    assert!(parked.assigned.is_empty());
    let woken = d.set_room("mac", 1, 2, idle_mac(), 0, &mut yes());
    assert_eq!(offered(&woken), ["e0"]);
    assert_eq!(
        woken.assigned[0].admission,
        AdmissionMode::IdleMemoryFallback
    );
}
