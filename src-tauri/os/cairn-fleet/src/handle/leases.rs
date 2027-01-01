use super::*;
use crate::drain_projection::{admits, LeaseView, SnapshotReceipt};
use crate::eligibility::request_jobs;
use crate::leases::{foreign_batches, holder_runs, reports_after_hold};
use crate::runner_events::{RunnerEvent, RunnerEventKind};
use cairn_common::executor_protocol::ExecutingCellRequest;
use cairn_db::storage::executor_leases::{ExecutorLease, LeaseScope};
use serde_json::json;
use std::sync::Arc;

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

pub fn record_lease_transition(
    fleet: &Fleet,
    lease: &ExecutorLease,
    change: &str,
    principal: Option<&str>,
) {
    let (before, after, service_principal) = match &lease.scope {
        LeaseScope::Whole => (None, None, None),
        LeaseScope::Capacity {
            reservation,
            owner_principal,
        } => {
            let before = if lease.is_released() {
                Some(*reservation)
            } else {
                fleet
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
    fleet.runner_events.record(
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
