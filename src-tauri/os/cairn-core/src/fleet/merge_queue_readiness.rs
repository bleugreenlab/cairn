use super::{CellOutcome, Fleet};
use crate::execution::wire::CheckBatchWire;
#[cfg(any(test, feature = "test-utils"))]
use crate::fleet::CoreFleetExt as _;
use crate::fleet::*;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::Need;
use std::collections::HashMap;

pub(crate) trait MergeQueueReadinessFleetInternal {
    fn merge_queue_lane_needs(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
    ) -> impl std::future::Future<Output = Result<Vec<HashMap<String, Need>>, String>> + Send;
    fn merge_queue_ready_for(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
    ) -> impl std::future::Future<Output = Result<bool, String>> + Send;
}

impl MergeQueueReadinessFleetInternal for Fleet {
    async fn merge_queue_lane_needs(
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

    async fn merge_queue_ready_for(
        &self,
        orch: &Orchestrator,
        lanes: Vec<CheckBatchWire>,
    ) -> Result<bool, String> {
        let priced = self.merge_queue_lane_needs(orch, lanes).await?;
        Ok(self.merge_queue_capacity_fits(&priced))
    }
}

#[cfg(test)]
pub(crate) trait MergeQueueReadinessFleetInternal2 {
    fn announce_memory_for_test(&self, id: &str, memory_gib: u64);
    fn recorded_preparation_for_test(&self, project_id: &str) -> (bool, bool);
    fn announce_readiness_occupancy_for_test(
        &self,
        id: &str,
        compiling: u32,
        alone: Option<cairn_common::executor_protocol::AloneRoom>,
    ) -> cairn_common::executor_protocol::AnnouncedRoom;
    fn seed_learned_peak_for_test(
        &self,
        db: std::sync::Arc<cairn_db::storage::LocalDb>,
        id: &str,
        identity: &cairn_common::executor_protocol::CommandResourceIdentity,
        peak_bytes: u64,
    ) -> impl std::future::Future<Output = ()> + Send;
}

#[cfg(test)]
impl MergeQueueReadinessFleetInternal2 for Fleet {
    fn announce_memory_for_test(&self, id: &str, memory_gib: u64) {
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

    fn recorded_preparation_for_test(&self, project_id: &str) -> (bool, bool) {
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

    fn announce_readiness_occupancy_for_test(
        &self,
        id: &str,
        compiling: u32,
        alone: Option<cairn_common::executor_protocol::AloneRoom>,
    ) -> cairn_common::executor_protocol::AnnouncedRoom {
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

    async fn seed_learned_peak_for_test(
        &self,
        db: std::sync::Arc<cairn_db::storage::LocalDb>,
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
