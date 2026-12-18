//! Whether a merge-queue lane's machines have room for a batch (tenet 1547),
//! asked without placing anything, and the wake that says when to ask again.
//!
//! The merge-queue coordinator asks before it seals a batch, so it never
//! files one that would only wait. Each lane arrives as the wire its driver
//! would submit, and is prepared, batched and planned by the functions its
//! execution uses, then figured by placement (role, peer protocol, the
//! project's own rejections and setup requirements, the lane's selector,
//! learned pricing, and the batch's stated admission over it). The needs it
//! prices on each machine are packed against what that machine last
//! announced, holding no lease: a batch filed on a `true` still waits in
//! placement like any lane, ahead of all other work.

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
/// not offer it), and whether it runs compile work outside the batch.
pub(crate) struct ProbeHost {
    pub(crate) room: AnnouncedRoom,
    pub(crate) needs: Vec<Option<Need>>,
    pub(crate) compiling_now: bool,
}

/// Whether all `demands` fit at once: several on one machine, each judged
/// against the room the ones before it left, or spread across machines.
/// With `batch_isolation`, a machine already compiling other work does not
/// count, since a batch-isolated lane would wait for it.
pub(crate) fn pool_fits(hosts: &[ProbeHost], demands: usize, batch_isolation: bool) -> bool {
    fn place(
        rooms: &mut [Option<AnnouncedRoom>],
        hosts: &[ProbeHost],
        at: usize,
        end: usize,
    ) -> bool {
        if at == end {
            return true;
        }
        for (index, host) in hosts.iter().enumerate() {
            let (Some(room), Some(Some(need))) = (rooms[index].clone(), host.needs.get(at)) else {
                continue;
            };
            if fits(&room, need).is_err() {
                continue;
            }
            rooms[index] = Some(room.admitting(need));
            if place(rooms, hosts, at + 1, end) {
                return true;
            }
            rooms[index] = Some(room);
        }
        false
    }
    let mut rooms: Vec<Option<AnnouncedRoom>> = hosts
        .iter()
        .map(|host| (!(batch_isolation && host.compiling_now)).then(|| host.room.clone()))
        .collect();
    place(&mut rooms, hosts, 0, demands)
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

    /// Whether placement could run every one of `lanes` at once, by what each
    /// machine last announced, judged against its room once its running work
    /// ends. Only machines placement would offer a lane count, at the need it
    /// prices there ([`Self::merge_queue_lane_needs`]).
    pub(crate) async fn merge_queue_ready_for(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
        batch_isolation: bool,
    ) -> Result<bool, String> {
        let demands = lanes.len();
        let priced = self.merge_queue_lane_needs(orch, lanes).await?;
        let placing = self.lock_placing();
        let mut executors: Vec<&String> = priced.iter().flat_map(HashMap::keys).collect();
        executors.sort();
        executors.dedup();
        let hosts: Vec<ProbeHost> = executors
            .into_iter()
            .filter_map(|executor_id| {
                let (_, room, _) = placing.core.room(executor_id)?;
                Some(ProbeHost {
                    room: room.capacity(),
                    compiling_now: room.compiling > 0 || room.alone.is_some(),
                    needs: priced
                        .iter()
                        .map(|needs| needs.get(executor_id).cloned())
                        .collect(),
                })
            })
            .collect();
        Ok(pool_fits(&hosts, demands, batch_isolation))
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
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn need(memory_gib: u64, group: Option<u64>) -> Need {
        let reservation = ResourceReservation {
            memory_bytes: memory_gib * GIB,
            concurrency_units: 8,
            stated: group.map(|group| cairn_common::executor_protocol::StatedReservation {
                floor_bytes: None,
                exclusive: true,
                companion_group: Some(group),
            }),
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

    /// A machine of `memory_gib` that placement offers each of `needs` where
    /// `takes` says so.
    fn host(memory_gib: u64, needs: &[Need], takes: &[bool], compiling_now: bool) -> ProbeHost {
        ProbeHost {
            room: room(memory_gib, 64),
            needs: needs
                .iter()
                .zip(takes)
                .map(|(need, takes)| takes.then(|| need.clone()))
                .collect(),
            compiling_now,
        }
    }

    /// rust-tests (~21 GiB) and rust-lint (~14 GiB) fit one 105 GiB host
    /// together, or two smaller hosts apart, and not one host too small for
    /// both.
    #[test]
    fn both_suites_fit_on_one_host_or_across_two() {
        let needs = [need(21, None), need(14, None)];
        let both = [true, true];
        assert!(pool_fits(&[host(105, &needs, &both, false)], 2, false));
        assert!(pool_fits(
            &[
                host(24, &needs, &both, false),
                host(24, &needs, &both, false)
            ],
            2,
            false
        ));
        assert!(!pool_fits(&[host(30, &needs, &both, false)], 2, false));
    }

    /// A demand counts only machines placement would offer it: with no
    /// machine taking the macOS suite, the batch is not ready, while the
    /// Linux suites alone are.
    #[test]
    fn a_demand_counts_only_machines_placement_offers_it() {
        let needs = [need(21, None), need(14, None), need(8, None)];
        let linux = host(105, &needs, &[true, true, false], false);
        assert!(!pool_fits(std::slice::from_ref(&linux), 3, false));
        assert!(pool_fits(&[linux], 2, false));
    }

    /// A machine prices the same suite at its own need: where placement's
    /// learned need is larger than the room, the batch is not ready even
    /// though a smaller default would have fit.
    #[test]
    fn the_need_placement_prices_on_a_machine_decides_it() {
        let learned = [need(60, None), need(14, None)];
        let default = [need(21, None), need(14, None)];
        assert!(pool_fits(
            &[host(50, &default, &[true, true], false)],
            2,
            false
        ));
        assert!(!pool_fits(
            &[host(50, &learned, &[true, true], false)],
            2,
            false
        ));
    }

    /// A batch-isolated batch counts only machines running no outside
    /// compile, and its own lanes share a machine as one group.
    #[test]
    fn batch_isolation_skips_busy_hosts_and_packs_its_own_group() {
        let grouped = [need(21, Some(7)), need(14, Some(7))];
        let both = [true, true];
        assert!(pool_fits(&[host(105, &grouped, &both, false)], 2, true));
        assert!(!pool_fits(&[host(105, &grouped, &both, true)], 2, true));
        assert!(pool_fits(
            &[
                host(105, &grouped, &both, true),
                host(105, &grouped, &both, false)
            ],
            2,
            true
        ));
        let strangers = [need(21, Some(7)), need(14, Some(8))];
        assert!(
            !pool_fits(&[host(105, &strangers, &both, false)], 2, true),
            "two batches' groups never share a machine"
        );
    }
}
