use super::{CellOutcome, Fleet};
use crate::execution::wire::CheckBatchWire;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{fits, AnnouncedRoom, Need};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::watch;

/// A counter that moves whenever merge-queue room may have changed: a room
/// announced, a machine attached or gone, a merge-queue lane settled.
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

/// One machine a probe may count: its room once its running work ends, the
/// need placement prices each demand at there (`None` where placement would
/// not offer it).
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

impl Fleet {
    /// Changes whenever merge-queue room may have: wait on it, then ask
    /// readiness again.
    pub fn merge_queue_room_changes(&self) -> watch::Receiver<u64> {
        self.merge_queue_room.0.subscribe()
    }

    pub(crate) fn note_merge_queue_room_changed(&self) {
        self.merge_queue_room.bump();
    }

    /// The need placement would price each of `lanes` at, on every machine it
    /// would offer that lane, by executor id. Each lane is prepared, batched
    /// and planned exactly as its execution is, and nothing is queued.
    pub(crate) async fn merge_queue_lane_needs(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
    ) -> Result<Vec<HashMap<String, Need>>, String> {
        let mut priced = Vec::with_capacity(lanes.len());
        for CheckBatchWire { mut request, items } in lanes {
            let [item] = <[_; 1]>::try_from(items)
                .map_err(|_| "a merge-queue lane runs exactly one suite".to_string())?;
            let batch =
                cairn_fleet::check_declaration::verdict_process_batch(&request, item.process, None);
            let prepared =
                Box::pin(self.prepare_request(orch.residency_ports().as_ref(), &mut request))
                    .await
                    .map_err(|outcome| match outcome {
                        CellOutcome::Unavailable { diagnostic, .. } => diagnostic,
                        other => format!("{other:?}"),
                    })?;
            let plan = prepared.plan(&mut request, Some(&batch))?;
            let figured = self
                .figure(&request, Some(&plan), false, None, None, None)
                .await;
            priced.push(
                // A machine away for now (drained, or installing an update)
                // stays a candidate so its work is worth waiting for, but
                // dispatch offers it nothing until it returns.
                figured
                    .candidates
                    .into_iter()
                    .filter(|(_, candidate)| !candidate.away)
                    .map(|(executor_id, candidate)| (executor_id, candidate.need))
                    .collect(),
            );
        }
        Ok(priced)
    }

    pub(crate) async fn merge_queue_ready_for(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
    ) -> Result<bool, String> {
        let demands = lanes.len();
        let priced = self.merge_queue_lane_needs(orch, lanes).await?;
        let mut executors: Vec<&String> = priced.iter().flat_map(HashMap::keys).collect();
        executors.sort();
        executors.dedup();
        // WHY: Transport ingest takes `ConnectionTable` then `PlacementState`;
        // drop `placing` before evaluating fits so readiness never blocks transport.
        let host_rooms: Vec<(&String, AnnouncedRoom)> = {
            let placing = self.lock_placing();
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
        Ok(pool_fits(&hosts, demands))
    }
}

#[cfg(test)]
impl Fleet {
    /// Announce `memory_gib` of free and total memory on the attached
    /// machine `id`.
    pub(crate) fn announce_memory_for_test(&self, id: &str, memory_gib: u64) {
        const GIB: u64 = 1 << 30;
        let generation = self
            .lock_connections()
            .get(id)
            .expect("the machine is attached")
            .generation;
        self.announce_room_with_memory_for_test(
            id,
            generation,
            Some((memory_gib * GIB, memory_gib * GIB)),
        );
    }

    /// Whether preparation has recorded anything about `project_id`: its
    /// known requirements, and that it populates its worktree.
    pub(crate) fn recorded_preparation_for_test(&self, project_id: &str) -> (bool, bool) {
        (
            self.known_project_requirements
                .lock()
                .unwrap()
                .contains_key(project_id),
            self.colocated_population_projects
                .lock()
                .unwrap()
                .contains(project_id),
        )
    }

    pub(crate) fn announce_readiness_occupancy_for_test(
        &self,
        id: &str,
        compiling: u32,
        alone: Option<cairn_common::executor_protocol::AloneRoom>,
    ) -> AnnouncedRoom {
        let generation = self.lock_connections().get(id).unwrap().generation;
        let (seq, mut room) = {
            let placing = self.lock_placing();
            let (seq, room, _) = placing.core.room(id).unwrap();
            (seq, room.clone())
        };
        room.compiling = compiling;
        room.alone = alone;
        self.record_room(id, generation, seq + 1, room);
        self.lock_placing().core.room(id).unwrap().1.clone()
    }

    /// Teach placement, with confidence, that `identity` peaks at
    /// `peak_bytes` on the attached machine `id`.
    pub(crate) async fn seed_learned_peak_for_test(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        id: &str,
        identity: &cairn_common::executor_protocol::CommandResourceIdentity,
        peak_bytes: u64,
    ) {
        let context = {
            let connections = self.lock_connections();
            let entry = connections.get(id).expect("the machine is attached");
            cairn_fleet::reservation_plan::ReservationPlan::context_for(
                &entry.identity.device_id,
                &entry.identity.executor_id,
                &entry.advertisement.capabilities,
            )
        };
        super::resource_profiles::seed_memory_profile_for_test(db, identity, &context, peak_bytes)
            .await;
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
