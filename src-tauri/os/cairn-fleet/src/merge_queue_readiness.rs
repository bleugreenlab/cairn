use cairn_common::executor_protocol::{fits, AnnouncedRoom, Need};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct MergeQueueRoomChanges(Arc<watch::Sender<u64>>);

impl Default for MergeQueueRoomChanges {
    fn default() -> Self {
        Self(Arc::new(watch::channel(0).0))
    }
}

impl MergeQueueRoomChanges {
    pub(crate) fn bump(&self) {
        self.0.send_modify(|count| *count = count.wrapping_add(1));
    }
}

struct ProbeHost {
    room: AnnouncedRoom,
    needs: Vec<Option<Need>>,
}

fn pool_fits(hosts: &[ProbeHost], demands: usize) -> bool {
    (0..demands).all(|demand| {
        hosts.iter().any(|host| {
            host.needs
                .get(demand)
                .and_then(Option::as_ref)
                .is_some_and(|need| fits(&host.room, need).is_ok())
        })
    })
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn merge_queue_room_changes(&self) -> watch::Receiver<u64> {
        self.merge_queue_room.0.subscribe()
    }

    pub fn note_merge_queue_room_changed(&self) {
        self.merge_queue_room.bump();
    }

    pub fn merge_queue_capacity_fits(&self, priced: &[HashMap<String, Need>]) -> bool {
        let demands = priced.len();
        let mut executors: Vec<&String> = priced.iter().flat_map(HashMap::keys).collect();
        executors.sort();
        executors.dedup();
        // WHY: Transport ingest takes `ConnectionTable` then `PlacementState`;
        // drop `placing` before evaluating fits so readiness never blocks transport.
        let host_rooms: Vec<(&String, AnnouncedRoom)> = {
            let placing = self.placing.lock().unwrap();
            executors
                .into_iter()
                .filter_map(|executor_id| {
                    let (_, room, _) = placing.core.room(executor_id)?;
                    Some((executor_id, room.capacity()))
                })
                .collect()
        };
        let hosts: Vec<ProbeHost> = host_rooms
            .into_iter()
            .map(|(executor_id, room)| ProbeHost {
                room,
                needs: priced
                    .iter()
                    .map(|needs| needs.get(executor_id).cloned())
                    .collect(),
            })
            .collect();
        pool_fits(&hosts, demands)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        Allowance, CompileSlots, MemoryRoom, ResourceReservation, StandingRoom,
    };

    const GIB: u64 = 1 << 30;

    fn room(memory_gib: u64, cores: u64) -> AnnouncedRoom {
        AnnouncedRoom {
            standing: StandingRoom::default(),
            slots: CompileSlots { slots: 4, width: 8 },
            compiling: 0,
            test_cores: 0,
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
            disk: None,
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

    fn need(memory_gib: u64) -> Need {
        let reservation = ResourceReservation {
            memory_bytes: memory_gib * GIB,
            concurrency_units: 8,
            ..ResourceReservation::default()
        };
        Need::of(
            &reservation,
            cairn_common::executor_protocol::CellCommandClass::CargoTest,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            cairn_common::pipe_health::PipeFloorWork::Process,
            false,
            None,
            CompileSlots { slots: 4, width: 8 },
        )
    }

    #[test]
    fn compile_lanes_can_reuse_one_slot_after_current_work_drains() {
        let mut windows = room(28, 15);
        windows.slots = CompileSlots {
            slots: 1,
            width: 15,
        };
        windows.compiling = 1;
        let check = need(12).with_slots(windows.slots);
        let tests = need(18).with_slots(windows.slots);
        assert!(check.compile && tests.compile);
        assert!(fits(&windows, &check).is_err());

        let host = ProbeHost {
            room: windows.capacity(),
            needs: vec![Some(check), Some(tests)],
        };
        assert!(pool_fits(&[host], 2));
    }

    #[test]
    fn each_lane_requires_capacity_on_an_eligible_host() {
        let mut host = ProbeHost {
            room: room(20, 64),
            needs: vec![Some(need(8)), Some(need(21))],
        };
        assert!(!pool_fits(std::slice::from_ref(&host), 2));

        host.room = room(105, 64);
        assert!(pool_fits(std::slice::from_ref(&host), 2));

        host.needs[1] = None;
        assert!(!pool_fits(&[host], 2));
    }
}
