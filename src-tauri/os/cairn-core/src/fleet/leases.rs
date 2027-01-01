use cairn_fleet::handle::*;
use std::sync::Arc;
use std::time::Duration;

use cairn_db::storage::executor_leases::ExecutorLease;

use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_fleet::unix_time_ms;

use cairn_fleet::drain_projection::{LeaseView, SnapshotReceipt};
use cairn_fleet::leases::{rehydrate, tick, Unquiet, TICK};
use cairn_fleet::management::ManagementFleetInternal as _;

async fn tell(orch: &Orchestrator, lease: &ExecutorLease, key: &str, said: &str) {
    let job = lease.holder_job_id.clone();
    let key = format!("machine-lease:{key}");
    let said = said.to_string();
    let written = orch
        .db
        .local
        .write(move |conn| {
            let (job, key, said) = (job.clone(), key.clone(), said.clone());
            Box::pin(async move {
                crate::messages::delivery::insert_system_direct_push_once_conn(
                    conn,
                    &job,
                    None,
                    &said,
                    DeliveryUrgency::Queue,
                    &key,
                )
                .await
            })
        })
        .await;
    if let Err(error) = written {
        log::warn!(
            "machine lease {}: could not tell its holder: {error}",
            lease.id
        );
    }
}

pub async fn unquiet(orch: &Orchestrator, view: &LeaseView) -> Result<Unquiet, String> {
    Ok(Unquiet {
        batches: orch.fleet.foreign_work(view, unix_time_ms()),
        inference: cairn_fleet::models::machine_unquiet(
            &orch.db.local,
            orch,
            &view.lease.executor_name,
        )
        .await?,
    })
}

#[async_trait::async_trait]
impl cairn_fleet::leases::LeaseMaintenance for Orchestrator {
    fn db(&self) -> &cairn_core_base::storage::LocalDb {
        &self.db.local
    }

    fn active_lease(&self, executor_id: &str) -> Option<Arc<LeaseView>> {
        self.fleet.active_lease(executor_id)
    }

    fn active_leases(&self) -> Vec<Arc<LeaseView>> {
        self.fleet.active_leases()
    }

    fn publish_lease(&self, view: LeaseView) {
        self.fleet.publish_lease(view);
    }

    fn holder_active_before_deadline(&self, view: &LeaseView) -> bool {
        self.fleet.holder_active_before_deadline(view)
    }

    fn snapshot_receipt(&self, executor_id: &str) -> Option<SnapshotReceipt> {
        self.fleet.snapshot_receipt(executor_id)
    }

    fn foreign_work(&self, view: &LeaseView, now: u64) -> Vec<String> {
        self.fleet.foreign_work(view, now)
    }

    fn record_transition(&self, lease: &ExecutorLease, change: &str, principal: Option<&str>) {
        record_lease_transition(&self.fleet, lease, change, principal);
    }

    async fn notify_holder(&self, lease: &ExecutorLease, key: &str, said: &str) {
        tell(self, lease, key, said).await;
    }

    fn withdraw_lease(&self, executor_id: &str, lease_id: &str) {
        self.fleet.withdraw_lease(executor_id, lease_id);
    }

    fn is_enrolled(&self, executor_id: &str) -> bool {
        crate::config::settings::load_fleet(&self.config_dir)
            .remote_executors
            .contains_key(executor_id)
            || self.fleet.has_attached_executor(executor_id)
    }

    fn drain_blockers(
        &self,
        executor_id: &str,
    ) -> Vec<cairn_common::executor_protocol::DrainBlocker> {
        self.fleet.drain_blockers(executor_id)
    }

    async fn lock_inference_inventory(&self) -> tokio::sync::MutexGuard<'static, ()> {
        cairn_fleet::models::inventory::INVENTORY.lock().await
    }

    async fn hold_inference(&self, lease: &ExecutorLease, now: i64) -> Result<(), String> {
        cairn_fleet::models::hold_machine(
            &self.db.local,
            self,
            &lease.executor_name,
            &lease.id,
            &lease.holder_node_uri,
            now,
        )
        .await
    }

    async fn release_inference(&self, lease: &ExecutorLease) {
        cairn_fleet::models::release_machine(self, &lease.executor_name, &lease.id).await;
    }

    async fn inference_unquiet(&self, executor_name: &str) -> Result<Vec<String>, String> {
        cairn_fleet::models::machine_unquiet(&self.db.local, self, executor_name).await
    }

    async fn restore_inference_hold(&self, lease: &ExecutorLease) {
        cairn_fleet::models::rehydrate_hold(
            self,
            &lease.executor_name,
            &lease.id,
            &lease.holder_node_uri,
        )
        .await;
    }
}

pub fn spawn(orch: &Orchestrator) {
    orch.fleet.begin_lease_rehydration();
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        loop {
            match rehydrate(&orch).await {
                Ok(()) => break,
                Err(error) => {
                    log::warn!("machine leases could not be read back: {error}; retrying");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
        orch.fleet.finish_lease_rehydration();
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            tick(&orch).await;
        }
    });
}

impl Orchestrator {
    pub async fn operate_residency_as(
        &self,
        operation: cairn_common::executor_protocol::ResidencyOperation,
        caller_job: Option<String>,
    ) -> cairn_common::executor_protocol::ResidencyResult {
        if matches!(&operation, cairn_common::executor_protocol::ResidencyOperation::StartProcess { process, .. } if process.node_scratch.is_some())
        {
            return CALLER_JOB
                .scope(
                    caller_job,
                    Box::pin(self.fleet.operate_residency_rpc(
                        self.residency_ports().as_ref(),
                        operation,
                        Some(self),
                    )),
                )
                .await;
        }
        CALLER_JOB
            .scope(
                caller_job,
                self.fleet
                    .operate_residency(self.residency_ports().as_ref(), operation),
            )
            .await
    }
}
