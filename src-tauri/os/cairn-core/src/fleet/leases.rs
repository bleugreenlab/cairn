use crate::fleet::*;
use cairn_fleet::eligibility::request_jobs;
use std::sync::Arc;
use std::time::Duration;

use cairn_common::executor_protocol::ExecutingCellRequest;
use cairn_db::storage::executor_leases::{ExecutorLease, LeaseScope};
use serde_json::json;

use super::Fleet;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};
use cairn_fleet::unix_time_ms;

use cairn_fleet::drain_projection::{admits, LeaseView, SnapshotReceipt};
use cairn_fleet::leases::{
    foreign_batches, holder_runs, rehydrate, reports_after_hold, tick, Holder, Unquiet, TICK,
};

pub trait LeasesFleetExt {
    fn active_lease(&self, executor_id: &str) -> Option<Arc<LeaseView>>;
    fn active_leases(&self) -> Vec<Arc<LeaseView>>;
    fn leases_loading(&self) -> bool;
    fn waiting_on_lease(&self, executor_id: &str) -> usize;
}

impl LeasesFleetExt for Fleet {
    fn active_lease(&self, executor_id: &str) -> Option<Arc<LeaseView>> {
        let projection = self.drain_projection.lock().unwrap();
        projection
            .leases
            .get(executor_id)
            .or_else(|| projection.capacity_leases.get(executor_id))
            .cloned()
    }

    fn active_leases(&self) -> Vec<Arc<LeaseView>> {
        let projection = self.drain_projection.lock().unwrap();
        projection
            .leases
            .values()
            .chain(projection.capacity_leases.values())
            .cloned()
            .collect()
    }

    fn leases_loading(&self) -> bool {
        self.drain_projection.lock().unwrap().leases_loading
    }

    fn waiting_on_lease(&self, executor_id: &str) -> usize {
        self.parked_against(executor_id)
            .iter()
            .filter(|parked| {
                parked
                    .waits_for
                    .as_deref()
                    .is_some_and(|wait| wait.contains("leased to"))
            })
            .count()
    }
}

#[doc(hidden)]
pub trait LeasesFleetInternal {
    fn begin_lease_rehydration(&self);
    fn finish_lease_rehydration(&self);
    fn publish_lease(&self, view: LeaseView);
    fn withdraw_lease(&self, executor_id: &str, lease_id: &str) -> bool;
    fn executing_on(&self, executor_id: &str) -> Vec<ExecutingCellRequest>;
    #[cfg(any(test, feature = "test-utils"))]
    fn publish_lease_for_test(&self, lease: ExecutorLease, family: &[&str]);
}

impl LeasesFleetInternal for Fleet {
    fn begin_lease_rehydration(&self) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.leases_loading = true;
        self.stamp_drain_projection(&projection);
    }

    fn finish_lease_rehydration(&self) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.leases_loading = false;
        self.stamp_drain_projection(&projection);
    }

    fn publish_lease(&self, view: LeaseView) {
        let mut projection = self.drain_projection.lock().unwrap();
        let executor_id = view.lease.executor_id.clone();
        match &view.lease.scope {
            LeaseScope::Whole => {
                projection.leases.insert(executor_id, Arc::new(view));
            }
            LeaseScope::Capacity { reservation, .. } => {
                projection.set_capacity_reservation(
                    &executor_id,
                    reservation.cores.map_or(0, |cores| cores.get()),
                    reservation.memory_bytes.map_or(0, |bytes| bytes.get()),
                );
                projection
                    .capacity_leases
                    .insert(executor_id, Arc::new(view));
                self.wake_model_pass();
            }
        }
        self.stamp_drain_projection(&projection);
    }

    fn withdraw_lease(&self, executor_id: &str, lease_id: &str) -> bool {
        let mut projection = self.drain_projection.lock().unwrap();
        if projection
            .capacity_leases
            .get(executor_id)
            .is_some_and(|view| view.lease.id == lease_id)
        {
            projection.capacity_leases.remove(executor_id);
            projection.set_capacity_reservation(executor_id, 0, 0);
            self.stamp_drain_projection(&projection);
            self.wake_model_pass();
            return true;
        }
        if projection
            .leases
            .get(executor_id)
            .is_none_or(|view| view.lease.id != lease_id)
        {
            return false;
        }
        projection.leases.remove(executor_id);
        projection.lease_admissions.remove(lease_id);
        self.stamp_drain_projection(&projection);
        true
    }

    fn executing_on(&self, executor_id: &str) -> Vec<ExecutingCellRequest> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.occupancy().executing_requests)
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn publish_lease_for_test(&self, lease: ExecutorLease, family: &[&str]) {
        self.publish_lease(LeaseView {
            lease,
            family: family.iter().map(|job| job.to_string()).collect(),
            warned: false,
            baseline: None,
        });
    }
}

pub fn machine_of(orch: &Orchestrator, reference: &str) -> Result<(String, String), String> {
    let executor_id = super::management::resolve_executor_reference(orch, reference)?;
    let machine = super::management::public_name(orch, &executor_id);
    Ok((executor_id, machine))
}

pub fn lease_request(
    orch: &Orchestrator,
    executor_id: &str,
    machine: &str,
    asker: &Holder,
    run_id: &str,
    reason: &str,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
        AuthorityScope,
    };
    let runner = orch.anon_device_manager.device_id();
    let device = super::management::executor_device_id(orch, executor_id);
    let act = ActDigest::of("executor.lease", |encoder| {
        encoder.field("runner", &runner);
        encoder.field("executor", executor_id);
        encoder.field("device", &device);
        encoder.field("node", &asker.node_uri);
        encoder.field("reason", reason);
    });
    let project = asker
        .node_uri
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
        .unwrap_or(&asker.project_id)
        .to_string();
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::Executor {
                runner_device_id: runner,
                executor_id: executor_id.to_string(),
                device_id: device,
            },
            AuthorityAction::Lease,
        ),
        AuthorityMutation::Create,
        format!(
            "{project} wants {machine} to itself: {reason} (asked by {})",
            asker.node_uri
        ),
    )
    .with_act(act)
    .with_holder(cairn_common::standing_grant::HolderFacts {
        project_id: asker.project_id.clone(),
        run_id: run_id.to_string(),
        thread_id: asker.thread_id.clone(),
        issue: None,
    })
}

fn record(orch: &Orchestrator, lease: &ExecutorLease, change: &str, principal: Option<&str>) {
    let (before, after, service_principal) = match &lease.scope {
        LeaseScope::Whole => (None, None, None),
        LeaseScope::Capacity {
            reservation,
            owner_principal,
        } => {
            let before = if lease.is_released() {
                Some(*reservation)
            } else {
                orch.fleet
                    .active_lease(&lease.executor_id)
                    .and_then(|view| match view.lease.scope {
                        LeaseScope::Capacity { reservation, .. } => Some(reservation),
                        LeaseScope::Whole => None,
                    })
            };
            let after = (!lease.is_released()).then_some(*reservation);
            (before, after, Some(owner_principal))
        }
    };
    let appearance = lease
        .capacity_appearance
        .as_ref()
        .filter(|_| principal == service_principal.map(String::as_str));
    let last_appearance = lease
        .capacity_appearance
        .as_ref()
        .filter(|_| appearance.is_none());
    let run = appearance.and_then(|appearance| match appearance.principal() {
        cairn_common::identity::PrincipalRef::Agent { run_id, .. } => run_id.as_deref(),
        _ => None,
    });
    orch.fleet.runner_events.record(
        RunnerEvent::new(RunnerEventKind::ExecutorLeaseChanged)
            .executor(lease.executor_id.clone())
            .cause(format!(
                "machine lease {} on {} for {}: {change}",
                lease.id, lease.executor_name, lease.holder_node_uri
            ))
            .detail(json!({
                "leaseId": lease.id,
                "change": change,
                "holder": lease.holder_node_uri,
                "holderJobId": lease.holder_job_id,
                "principal": principal,
                "servicePrincipal": service_principal.filter(|owner| cairn_common::identity::is_service_principal(owner)),
                "runId": run,
                "appearance": appearance,
                "lastServiceAppearance": last_appearance,
                "beforeCapacity": before,
                "afterCapacity": after,
                "authorizedByGrantId": lease.authorized_by_grant_id,
                "expiresAtMs": lease.expires_at_ms,
            })),
    );
}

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

pub trait LeasesFleetExt2 {
    fn snapshot_receipt(&self, executor_id: &str) -> Option<SnapshotReceipt>;
}

impl LeasesFleetExt2 for Fleet {
    fn snapshot_receipt(&self, executor_id: &str) -> Option<SnapshotReceipt> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| SnapshotReceipt {
                generation: entry.generation,
                received: entry.snapshots_received,
            })
    }
}

#[doc(hidden)]
pub trait LeasesFleetInternal2 {
    fn foreign_work(&self, view: &LeaseView, now: u64) -> Vec<String>;
    fn holder_runs(&self, view: &LeaseView, request: &ExecutingCellRequest) -> bool;
    fn lease_admitted_at(&self, lease_id: &str) -> Option<u64>;
}

impl LeasesFleetInternal2 for Fleet {
    fn foreign_work(&self, view: &LeaseView, now: u64) -> Vec<String> {
        let mut still = Vec::new();
        let executing = {
            let connections = self.lock_connections();
            let Some(entry) = connections.get(&view.lease.executor_id) else {
                return vec![
                    "the machine is not attached, so what still runs there is unknown".to_string(),
                ];
            };
            let reported = reports_after_hold(
                view.baseline,
                SnapshotReceipt {
                    generation: entry.generation,
                    received: entry.snapshots_received,
                },
            );
            if !reported {
                still.push(
                    "waiting for the machine to report what runs there since the lease began"
                        .to_string(),
                );
            }
            entry.occupancy().executing_requests
        };
        still.extend(foreign_batches(&executing, now, |request| {
            self.holder_runs(view, request)
        }));
        for request in self.offered_requests_on(&view.lease.executor_id) {
            if !admits(view, request.placement_work_class, request_jobs(&request)) {
                still.push(format!(
                    "{} (offered before the lease, not yet reported)",
                    request.request_id
                ));
            }
        }
        still
    }

    fn holder_runs(&self, view: &LeaseView, request: &ExecutingCellRequest) -> bool {
        holder_runs(view, request, || {
            self.queue.work_class_of(&request.request_id)
        })
    }

    fn lease_admitted_at(&self, lease_id: &str) -> Option<u64> {
        self.drain_projection
            .lock()
            .unwrap()
            .lease_admissions
            .get(lease_id)
            .copied()
    }
}

pub async fn unquiet(orch: &Orchestrator, view: &LeaseView) -> Result<Unquiet, String> {
    Ok(Unquiet {
        batches: orch.fleet.foreign_work(view, unix_time_ms()),
        inference: super::models::machine_unquiet(
            &orch.db.local,
            &orch.fleet,
            &view.lease.executor_name,
        )
        .await?,
    })
}

#[doc(hidden)]
pub trait LeasesFleetInternal3 {
    fn holder_active_before_deadline(&self, view: &LeaseView) -> bool;
}

impl LeasesFleetInternal3 for Fleet {
    fn holder_active_before_deadline(&self, view: &LeaseView) -> bool {
        let expires_ms = view.expires_at_ms();
        let renewed_ms = u64::try_from(view.lease.renewed_at_ms).unwrap_or(0);
        self.executing_on(&view.lease.executor_id)
            .iter()
            .any(|request| {
                request.started_at_unix_ms < expires_ms && self.holder_runs(view, request)
            })
            || self
                .lease_admitted_at(&view.lease.id)
                .is_some_and(|at| at > renewed_ms && at < expires_ms)
    }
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
        record(self, lease, change, principal);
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
        crate::orchestrator::inference::INVENTORY.lock().await
    }

    async fn hold_inference(&self, lease: &ExecutorLease, now: i64) -> Result<(), String> {
        super::models::hold_machine(
            &self.db.local,
            &self.fleet,
            &lease.executor_name,
            &lease.id,
            &lease.holder_node_uri,
            now,
        )
        .await
    }

    async fn release_inference(&self, lease: &ExecutorLease) {
        super::models::release_machine(&self.fleet, &lease.executor_name, &lease.id).await;
    }

    async fn inference_unquiet(&self, executor_name: &str) -> Result<Vec<String>, String> {
        super::models::machine_unquiet(&self.db.local, &self.fleet, executor_name).await
    }

    async fn restore_inference_hold(&self, lease: &ExecutorLease) {
        super::models::rehydrate_hold(
            &self.fleet,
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

tokio::task_local! {
    pub static CALLER_JOB: Option<String>;
}

#[doc(hidden)]
pub fn current_caller() -> Option<String> {
    CALLER_JOB.try_with(Clone::clone).ok().flatten()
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

pub trait LeasesFleetExt3 {
    fn executor_work_policy(
        &self,
        executor_id: &str,
    ) -> Option<cairn_common::executor_protocol::WorkPolicyStatus>;
}

impl LeasesFleetExt3 for Fleet {
    fn executor_work_policy(
        &self,
        executor_id: &str,
    ) -> Option<cairn_common::executor_protocol::WorkPolicyStatus> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.work_policy_status())
    }
}
