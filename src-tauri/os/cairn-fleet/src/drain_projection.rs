use crate::admission_policy::{effective_effect, protocol_refusal, refusing};
use cairn_common::executor_protocol::{
    CellRequest, DrainBlocker, ExecutorDrainAdmissionEffect, ExecutorDrainState, ExecutorMessage,
    PlacementRejectionReason, PlacementWorkClass,
};
use cairn_config::{
    drain::{DrainOwner, DrainRecord, DrainState, RuntimeDrainKind},
    fleet::FleetConfig,
};
use cairn_db::storage::executor_leases::{ExecutorLease, LeaseState};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotReceipt {
    pub generation: u64,
    pub received: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseView {
    pub lease: ExecutorLease,
    pub family: HashSet<String>,
    pub warned: bool,
    pub baseline: Option<SnapshotReceipt>,
}

impl LeaseView {
    pub fn id(&self) -> &str {
        &self.lease.id
    }

    pub fn state(&self) -> LeaseState {
        self.lease.state
    }

    pub fn expires_at_ms(&self) -> u64 {
        u64::try_from(self.lease.expires_at_ms).unwrap_or(0)
    }
}

pub fn admits(view: &LeaseView, class: PlacementWorkClass, jobs: [Option<&str>; 2]) -> bool {
    !class.is_check_lane() && jobs.iter().flatten().any(|job| view.family.contains(*job))
}

pub fn rejection(view: &LeaseView) -> PlacementRejectionReason {
    PlacementRejectionReason::Leased {
        lease_id: view.lease.id.clone(),
        holder_node_uri: view.lease.holder_node_uri.clone(),
        expires_at_unix_ms: view.expires_at_ms(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionFenceToken {
    executor_id: String,
    incarnation: String,
}

#[derive(Debug)]
pub struct DrainProjection {
    pub initialized: bool,
    pub initialization_error: Option<String>,
    pub records: HashMap<String, Vec<DrainBlocker>>,
    owned_records: HashMap<String, Vec<DrainRecord>>,
    committed_drains: DrainState,
    fences: HashMap<String, (AdmissionFenceToken, DrainBlocker)>,
    pub leases: HashMap<String, Arc<LeaseView>>,
    pub capacity_leases: HashMap<String, Arc<LeaseView>>,
    capacity_reservations: HashMap<String, CapacityReservation>,
    pub leases_loading: bool,
    pub lease_admissions: HashMap<String, u64>,
}

impl Default for DrainProjection {
    fn default() -> Self {
        Self {
            initialized: false,
            initialization_error: None,
            records: HashMap::new(),
            owned_records: HashMap::new(),
            committed_drains: Default::default(),
            fences: HashMap::new(),
            leases: HashMap::new(),
            capacity_leases: HashMap::new(),
            capacity_reservations: HashMap::new(),
            leases_loading: false,
            lease_admissions: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CapacityReservation {
    pub cores: u32,
    pub memory_bytes: u64,
}

impl DrainProjection {
    pub fn set_capacity_reservation(&mut self, executor_id: &str, cores: u32, memory_bytes: u64) {
        if cores == 0 && memory_bytes == 0 {
            self.capacity_reservations.remove(executor_id);
        } else {
            self.capacity_reservations.insert(
                executor_id.to_owned(),
                CapacityReservation {
                    cores,
                    memory_bytes,
                },
            );
        }
    }

    pub fn capacity_reservation(&self, executor_id: &str) -> CapacityReservation {
        self.capacity_reservations
            .get(executor_id)
            .copied()
            .unwrap_or_default()
    }

    pub fn evaluate_admission(
        &self,
        executor_id: &str,
        request: &CellRequest,
        resident: bool,
    ) -> Result<Option<(String, u64)>, Box<AdmissionRefusal>> {
        let blockers = self.blockers(executor_id);
        let refusing = refusing(&blockers, resident);
        if !refusing.is_empty() {
            let reason = if refusing.iter().all(|row| {
                row.admission_effect == ExecutorDrainAdmissionEffect::RefuseNewEnvironments
            }) {
                PlacementRejectionReason::UpdatePending {
                    returns_by_unix_ms: None,
                }
            } else {
                PlacementRejectionReason::Drained
            };
            let diagnostic = format!(
                "{} refuses new admission: {}",
                executor_id,
                refusing
                    .iter()
                    .map(|row| row.describe())
                    .collect::<Vec<_>>()
                    .join("; ")
            );
            return Err(Box::new(AdmissionRefusal {
                reason,
                diagnostic,
                blockers,
            }));
        }
        // WHY: enforced under the lock lease publication takes, so an offer
        // figured before the lease cannot slip past it.
        let mut holder_admission = None;
        if let Some(view) = self.leases.get(executor_id) {
            if admits(
                view,
                request.placement_work_class,
                crate::eligibility::request_jobs(request),
            ) {
                holder_admission = Some((view.lease.id.clone(), view.expires_at_ms()));
            } else {
                let reason = rejection(view);
                let diagnostic = format!(
                    "{} refuses new admission: {}",
                    executor_id,
                    reason.describe()
                );
                return Err(Box::new(AdmissionRefusal {
                    reason,
                    diagnostic,
                    blockers: Vec::new(),
                }));
            }
        }
        Ok(holder_admission)
    }

    pub fn install(&mut self, committed: CommittedDrains, drains: &DrainState) {
        self.records = committed.records;
        self.owned_records = committed.owned_records;
        self.committed_drains = drains.clone();
        self.initialized = true;
        self.initialization_error = None;
    }

    pub fn insert_fence(&mut self, token: AdmissionFenceToken, owner: String, reason: String) {
        self.fences.insert(
            token.incarnation.clone(),
            (
                token.clone(),
                DrainBlocker {
                    refs: Vec::new(),
                    owner,
                    reason,
                    generation: 1,
                    incarnation: Some(token.incarnation.clone()),
                    estimate: None,
                    admission_effect: ExecutorDrainAdmissionEffect::RefuseAllNewAdmission,
                },
            ),
        );
    }

    pub fn remove_fence(&mut self, token: &AdmissionFenceToken) -> bool {
        if !self
            .fences
            .get(&token.incarnation)
            .is_some_and(|(held, _)| held == token)
        {
            return false;
        }
        self.fences.remove(&token.incarnation);
        true
    }

    pub fn owned_records(&self) -> &HashMap<String, Vec<DrainRecord>> {
        &self.owned_records
    }

    pub fn admission_fences(&self, executor_id: &str) -> Vec<DrainBlocker> {
        self.fences
            .values()
            .filter(|(token, _)| token.executor_id == executor_id)
            .map(|(_, blocker)| blocker.clone())
            .collect()
    }

    pub fn note_lease_admission(&mut self, lease_id: String, expires_ms: u64, at: u64) {
        if at < expires_ms {
            let latest = self.lease_admissions.entry(lease_id).or_insert(at);
            *latest = (*latest).max(at);
        }
    }

    pub fn link_stamp(
        &self,
        executor_id: &str,
        previous: Option<&[DrainBlocker]>,
    ) -> LinkAdmissionStamp {
        let state = self.view(executor_id);
        let enabled = protocol_refusal(&state.blockers);
        LinkAdmissionStamp {
            state,
            lease: self.leases.get(executor_id).cloned(),
            changed_refusal: previous
                .is_none_or(|blockers| protocol_refusal(blockers) != enabled)
                .then_some(enabled),
        }
    }

    pub fn view(&self, executor_id: &str) -> cairn_common::executor_protocol::ExecutorDrainState {
        let records = self
            .owned_records
            .get(executor_id)
            .cloned()
            .unwrap_or_default();
        let records =
            serde_json::from_value(serde_json::to_value(records).expect("drain records serialize"))
                .expect("common drain record view matches config schema");
        let blockers = self.blockers(executor_id);
        cairn_common::executor_protocol::ExecutorDrainState {
            drain_key: FleetConfig::drain_key(executor_id).to_string(),
            machine_revision: self.committed_drains.machine_revision(executor_id),
            removal_fences: self.admission_fences(executor_id),
            records,
            effective_refusal: !blockers.is_empty(),
            effective_effect: effective_effect(&blockers),
            blockers,
            startup_error: self.initialization_error.clone(),
        }
    }

    pub fn blockers(&self, executor_id: &str) -> Vec<DrainBlocker> {
        let mut blockers = self.records.get(executor_id).cloned().unwrap_or_default();
        blockers.extend(self.admission_fences(executor_id));
        if !self.initialized {
            blockers.push(DrainBlocker {
                refs: Vec::new(),
                owner: "initialization".into(),
                reason: self
                    .initialization_error
                    .clone()
                    .unwrap_or_else(|| "authoritative fleet settings have not been loaded".into()),
                generation: 0,
                incarnation: None,
                estimate: None,
                admission_effect: ExecutorDrainAdmissionEffect::RefuseAllNewAdmission,
            });
        } else if self.leases_loading {
            blockers.push(DrainBlocker {
                refs: Vec::new(),
                owner: "initialization".into(),
                reason: "machine leases are being read back after a restart".into(),
                generation: 0,
                incarnation: None,
                estimate: None,
                admission_effect: ExecutorDrainAdmissionEffect::RefuseAllNewAdmission,
            });
        }
        blockers.sort_by(|a, b| {
            (&a.owner, a.generation, &a.incarnation).cmp(&(&b.owner, b.generation, &b.incarnation))
        });
        blockers
    }
}

impl AdmissionFenceToken {
    pub fn new(executor_id: &str) -> Self {
        Self {
            executor_id: executor_id.into(),
            incarnation: uuid::Uuid::new_v4().to_string(),
        }
    }
}

pub struct CommittedDrains {
    records: HashMap<String, Vec<DrainBlocker>>,
    owned_records: HashMap<String, Vec<DrainRecord>>,
}

impl CommittedDrains {
    pub fn prepare(config: &FleetConfig) -> Self {
        let owned_records: HashMap<_, _> =
            config.drain_records_executor_ids().into_iter().collect();
        let records = owned_records
            .clone()
            .into_iter()
            .map(|(id, records)| {
                let blockers = records
                    .into_iter()
                    .map(|record| {
                        let admission_effect = match record.admission_effect() {
                            cairn_config::drain::AdmissionEffect::RefuseAllNewAdmission => {
                                ExecutorDrainAdmissionEffect::RefuseAllNewAdmission
                            }
                            cairn_config::drain::AdmissionEffect::RefuseNewEnvironments => {
                                ExecutorDrainAdmissionEffect::RefuseNewEnvironments
                            }
                        };
                        let (owner, incarnation, estimate) = match &record.owner {
                            DrainOwner::Operator => ("operator".into(), None, None),
                            DrainOwner::Thread { thread_id } => {
                                (format!("thread:{thread_id}"), None, None)
                            }
                            DrainOwner::Legacy => ("legacy".into(), None, None),
                            DrainOwner::Runtime { context } => (
                                format!(
                                    "runtime:{:?}:{}:{}",
                                    context.kind, context.operation_id, context.turn_id
                                ),
                                Some(context.runner_boot_id.clone()),
                                (context.kind == RuntimeDrainKind::SelfUpdate)
                                    .then(|| "unknown".into()),
                            ),
                        };
                        DrainBlocker {
                            refs: record.refs,
                            owner,
                            reason: record.reason,
                            generation: record.generation,
                            incarnation,
                            estimate,
                            admission_effect,
                        }
                    })
                    .collect();
                (id, blockers)
            })
            .collect();
        Self {
            records,
            owned_records,
        }
    }
}

pub struct AdmissionRefusal {
    pub reason: PlacementRejectionReason,
    pub diagnostic: String,
    pub blockers: Vec<DrainBlocker>,
}

pub struct LinkAdmissionStamp {
    pub state: ExecutorDrainState,
    pub lease: Option<Arc<LeaseView>>,
    pub changed_refusal: Option<bool>,
}

pub fn drain_mode_message(enabled: bool) -> ExecutorMessage {
    ExecutorMessage::DrainModeRequest {
        correlation_id: uuid::Uuid::new_v4().to_string(),
        enabled,
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn is_drained(&self, executor_id: &str) -> bool {
        !self
            .drain_projection
            .lock()
            .unwrap()
            .blockers(executor_id)
            .is_empty()
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    // WHY: refresh placement while the projection is still locked, after stamping the links.
    pub fn publish_drain_projection(&self, config: &FleetConfig, after_stamp: impl FnOnce()) {
        let committed = CommittedDrains::prepare(config);
        let mut projection = self.drain_projection.lock().unwrap();
        projection.install(committed, &config.drains);
        self.stamp_drain_projection(&projection);
        after_stamp();
    }

    pub fn set_drain_initialization_error(&self, error: String, after_stamp: impl FnOnce()) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.initialized = false;
        projection.initialization_error = Some(error);
        self.stamp_drain_projection(&projection);
        after_stamp();
    }

    pub fn drain_initialization_error(&self) -> Option<String> {
        self.drain_projection
            .lock()
            .unwrap()
            .initialization_error
            .clone()
    }

    pub fn drain_projection_initialized(&self) -> bool {
        self.drain_projection.lock().unwrap().initialized
    }

    pub fn fence_admission(
        &self,
        executor_id: &str,
        after_stamp: impl FnOnce(),
    ) -> AdmissionFenceToken {
        self.fence_admission_owned(
            executor_id,
            "removal".into(),
            "machine removal in progress".into(),
            after_stamp,
        )
    }

    pub fn fence_admission_owned(
        &self,
        executor_id: &str,
        owner: String,
        reason: String,
        after_stamp: impl FnOnce(),
    ) -> AdmissionFenceToken {
        let token = AdmissionFenceToken::new(executor_id);
        let mut projection = self.drain_projection.lock().unwrap();
        projection.insert_fence(token.clone(), owner, reason);
        self.stamp_drain_projection(&projection);
        after_stamp();
        token
    }

    pub fn fence_colocated_for_workspace_teardown(&self, after_stamp: impl FnOnce()) {
        self.fence_admission_owned(
            cairn_config::fleet::COLOCATED_EXECUTOR_ID,
            cairn_common::workspace_teardown::WORKSPACE_TEARDOWN_FENCE_OWNER.into(),
            "workspace teardown in progress".into(),
            after_stamp,
        );
    }

    pub fn lift_admission_fence(
        &self,
        token: &AdmissionFenceToken,
        after_stamp: impl FnOnce(),
    ) -> bool {
        let mut projection = self.drain_projection.lock().unwrap();
        if !projection.remove_fence(token) {
            return false;
        }
        self.stamp_drain_projection(&projection);
        after_stamp();
        true
    }

    pub fn with_committed_drain_records<R>(
        &self,
        read: impl FnOnce(&HashMap<String, Vec<DrainRecord>>) -> R,
    ) -> R {
        read(self.drain_projection.lock().unwrap().owned_records())
    }

    pub fn owned_drain_records(&self, executor_id: &str) -> Vec<DrainRecord> {
        self.drain_projection
            .lock()
            .unwrap()
            .owned_records()
            .get(executor_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn admission_fences(&self, executor_id: &str) -> Vec<DrainBlocker> {
        self.drain_projection
            .lock()
            .unwrap()
            .admission_fences(executor_id)
    }

    pub fn drain_blockers(&self, executor_id: &str) -> Vec<DrainBlocker> {
        self.drain_projection.lock().unwrap().blockers(executor_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_time_ms;
    use crate::{
        admission_policy::resident_work,
        connection::selected_executor,
        enrollment::{ExecutorDisconnectOrigin, ExecutorHello},
        execution_lifetime::{ExecutorIngressHost, PendingDrainResult},
        placement_record::{placement_decision, RECENT_PLACEMENT_DECISIONS},
        queue, runner_events,
        runtime::FleetRuntime,
        testing::{fleet_entry, targeted_request},
    };
    use cairn_common::executor_protocol::{
        CellOutcome, PlacementDecision, PlacementOutcome, PlacementRejection,
    };
    use cairn_common::wire_vocabulary::CellAdmissionKind;
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
    use tokio::sync::mpsc;
    use tokio::sync::oneshot;

    struct Ingress;

    impl ExecutorIngressHost for Ingress {
        fn scrub_outcome(&self, _: &mut CellOutcome) {}
        fn machine_facts_posted(&self, _: &str) {}
        fn publisher_facts_posted(&self, _: &str) {}
        fn memory_facts_posted(&self, _: &str) {}
        fn placement_room_changed(&self, _: &str) {}
        fn dispatch_room_refusals(&self, _: Vec<String>) {}
    }

    fn attach_colocated(
        fleet: &Arc<FleetRuntime<()>>,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
    ) -> u64 {
        let (_, link) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
        fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(Arc::unwrap_or_clone(link.advertisement)),
                sender,
                true,
                |_| {},
                |_| {},
            )
            .unwrap()
    }

    fn last_drain(inbox: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> Option<bool> {
        let mut last = None;
        while let Ok(message) = inbox.try_recv() {
            if let ExecutorMessage::DrainModeRequest { enabled, .. } = message {
                last = Some(enabled);
            }
        }
        last
    }

    #[test]
    fn early_attach_stays_closed_until_authoritative_publication() {
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        assert_eq!(last_drain(&mut inbox), Some(true));
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        fleet.set_drain_initialization_error("invalid drain document".into(), || {});
        assert_eq!(last_drain(&mut inbox), None);
        assert_eq!(
            fleet.drain_blockers(COLOCATED_EXECUTOR_ID)[0].reason,
            "invalid drain document"
        );
        fleet.publish_drain_projection(&FleetConfig::default(), || {});
        assert_eq!(last_drain(&mut inbox), Some(false));
        assert!(!fleet.is_drained(COLOCATED_EXECUTOR_ID));
        assert!(fleet.drain_initialization_error().is_none());
    }

    #[test]
    fn a_delayed_clear_acknowledgement_cannot_replace_a_newer_fence() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        let generation = attach_colocated(&fleet, sender);
        let (waiter, response) = oneshot::channel();
        fleet.pending_drain.lock().unwrap().insert(
            "old-clear".into(),
            PendingDrainResult {
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                generation,
                waiter,
            },
        );
        fleet.fence_admission(COLOCATED_EXECUTOR_ID, || {});
        fleet.handle_executor_message_with_host(
            &Ingress,
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::DrainModeResponse {
                correlation_id: "old-clear".into(),
                result: Ok(false),
            },
        );
        assert!(!response.blocking_recv().unwrap().unwrap());
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        assert_eq!(last_drain(&mut inbox), Some(true));
        assert!(
            fleet
                .connections
                .lock()
                .get(COLOCATED_EXECUTOR_ID)
                .unwrap()
                .drained
        );
    }

    #[test]
    fn hydration_cannot_erase_overlapping_fences_and_release_is_exact() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        let first = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "remove-a".into(),
            "first removal".into(),
            || {},
        );
        let second = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "remove-b".into(),
            "second removal".into(),
            || {},
        );
        fleet.publish_drain_projection(&FleetConfig::default(), || {});
        assert_eq!(last_drain(&mut inbox), Some(true));
        let fences = fleet.admission_fences(COLOCATED_EXECUTOR_ID);
        assert_eq!(fences.len(), 2);
        assert_ne!(fences[0].incarnation, fences[1].incarnation);
        assert!(fleet.lift_admission_fence(&first, || {}));
        assert!(!fleet.lift_admission_fence(&first, || {}));
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        assert_eq!(last_drain(&mut inbox), None);
        assert!(fleet.lift_admission_fence(&second, || {}));
        assert_eq!(last_drain(&mut inbox), Some(false));
    }

    #[test]
    fn attach_publication_and_fence_interleavings_end_with_the_current_state() {
        for _ in 0..32 {
            let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let (sender, mut inbox) = mpsc::unbounded_channel();
            let attaching = {
                let fleet = fleet.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    attach_colocated(&fleet, sender);
                })
            };
            barrier.wait();
            let fence = fleet.fence_admission(COLOCATED_EXECUTOR_ID, || {});
            attaching.join().unwrap();
            assert_eq!(last_drain(&mut inbox), Some(true));
            fleet.publish_drain_projection(&FleetConfig::default(), || {});
            assert_eq!(last_drain(&mut inbox), None);
            assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
            fleet.lift_admission_fence(&fence, || {});
            assert_eq!(last_drain(&mut inbox), Some(false));
        }
    }

    #[test]
    fn a_final_refusal_preserves_the_same_attempts_earlier_wait() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let request = targeted_request("macos");
        let waiting = placement_decision(
            &request,
            42,
            None,
            None,
            PlacementOutcome::Waiting {
                diagnostic: "waiting for repair".into(),
            },
            vec![PlacementRejection {
                unreadable_memory: Vec::new(),
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                executor_name: "local".into(),
                reason: PlacementRejectionReason::Drained,
                prediction: None,
                drain_blockers: Vec::new(),
            }],
        );
        let mut refused = waiting.clone();
        refused.outcome = PlacementOutcome::Refused {
            diagnostic: "wait horizon reached".into(),
        };
        fleet.record_placement_decision(waiting.clone());
        fleet.record_placement_decision(refused.clone());
        let decisions = fleet
            .placements_by_executor([COLOCATED_EXECUTOR_ID])
            .remove(COLOCATED_EXECUTOR_ID)
            .unwrap_or_default();
        assert_eq!(decisions.len(), 2);
        assert!(decisions.contains(&waiting));
        assert!(decisions.contains(&refused));
    }

    #[test]
    fn forty_live_drain_waits_keep_batch_and_executor_evidence_after_history_eviction() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, _inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        let _fence = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "maintenance".into(),
            "storage repair".into(),
            || {},
        );
        let mut waiters = Vec::new();
        for index in 0..40 {
            let mut request = targeted_request("macos");
            request.request_id = format!("waiting-batch-{index}");
            let (_, waiter) = fleet
                .queue
                .enqueue(
                    queue::NewEntry {
                        request: request.clone(),
                        admission_kind: CellAdmissionKind::Command,
                        interactive: false,
                        execution_residency: None,
                        hosted_work: None,
                        seat: crate::seat::Seat::Ordinary,
                    },
                    unix_time_ms(),
                )
                .unwrap();
            waiters.push(waiter);
            fleet.record_placement_decision(placement_decision(
                &request,
                unix_time_ms(),
                None,
                None,
                PlacementOutcome::Waiting {
                    diagnostic: "storage repair".into(),
                },
                vec![PlacementRejection {
                    unreadable_memory: Vec::new(),
                    executor_id: COLOCATED_EXECUTOR_ID.into(),
                    executor_name: "local".into(),
                    reason: PlacementRejectionReason::Drained,
                    prediction: None,
                    drain_blockers: fleet.drain_blockers(COLOCATED_EXECUTOR_ID),
                }],
            ));
        }
        assert_eq!(
            fleet.recent_placements.lock().unwrap().len(),
            RECENT_PLACEMENT_DECISIONS
        );
        let snapshot = fleet.snapshot();
        assert_eq!(snapshot.queued_requests.len(), 40);
        for request in &snapshot.queued_requests {
            let blockers = &request.placement.as_ref().unwrap().rejected[0].drain_blockers;
            assert_eq!(blockers[0].owner, "maintenance");
            assert_eq!(blockers[0].reason, "storage repair");
            assert_eq!(blockers[0].generation, 1);
        }
        let inspection = fleet.inspect_executors(unix_time_ms());
        assert_eq!(inspection[0].recent_placements.len(), 40);
        assert!(inspection[0]
            .recent_placements
            .iter()
            .any(|decision| decision.request_id == "waiting-batch-0"));
        for decision in &inspection[0].recent_placements {
            assert_eq!(
                decision.rejected[0].drain_blockers[0].reason,
                "storage repair"
            );
        }
    }

    #[test]
    fn a_new_grant_after_a_fence_is_refused_and_journals_every_blocker() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        let selected =
            selected_executor(fleet.connections.lock().get(COLOCATED_EXECUTOR_ID).unwrap());
        let _first = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "a".into(),
            "reason a".into(),
            || {},
        );
        let _second = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "b".into(),
            "reason b".into(),
            || {},
        );
        let mut request = targeted_request("macos");
        request.request_id = "stable-batch".into();
        request.attempt_id = "stable-attempt".into();
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        let (journal, mut rows) = mpsc::unbounded_channel();
        fleet.queue.attach_journal(journal);
        let (_entry, _waiter) = fleet
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                unix_time_ms(),
            )
            .unwrap();
        rows.try_recv().unwrap();
        assert!(fleet
            .send_new_admission(
                &selected,
                &request,
                true,
                ExecutorMessage::DrainModeRequest {
                    correlation_id: "must-not-send".into(),
                    enabled: false,
                }
            )
            .is_err());
        assert_eq!(last_drain(&mut inbox), Some(true));
        let placements = fleet
            .placements_by_executor([COLOCATED_EXECUTOR_ID])
            .remove(COLOCATED_EXECUTOR_ID)
            .unwrap_or_default();
        assert_eq!(placements[0].request_id, "stable-batch");
        assert_eq!(placements[0].attempt_id, "stable-attempt");
        assert_eq!(placements[0].rejected[0].drain_blockers.len(), 2);
        let journaled = rows.try_recv().unwrap();
        let json: serde_json::Value = serde_json::from_str(&journaled[0].scoring_json).unwrap();
        let decision: PlacementDecision =
            serde_json::from_value(json["placementDecision"].clone()).unwrap();
        assert_eq!(decision, placements[0]);
        assert_eq!(journaled[0].request_id, "stable-batch");
        fleet
            .queue
            .take(
                &(request.request_id.clone(), request.attempt_id.clone()),
                queue::TerminalState::Completed,
                unix_time_ms(),
            )
            .unwrap();
        rows.try_recv().unwrap();
        assert!(fleet
            .send_new_admission(
                &selected,
                &request,
                true,
                ExecutorMessage::DrainModeRequest {
                    correlation_id: "unqueued-must-not-send".into(),
                    enabled: false,
                }
            )
            .is_err());
        let unqueued = rows.try_recv().unwrap();
        assert_eq!(unqueued[0].state, "completed");
        assert_eq!(
            unqueued[0].executor_id.as_deref(),
            Some(COLOCATED_EXECUTOR_ID)
        );
        let json: serde_json::Value = serde_json::from_str(&unqueued[0].scoring_json).unwrap();
        let restored: PlacementDecision =
            serde_json::from_value(json["placementDecision"].clone()).unwrap();
        assert_eq!(restored.request_id, request.request_id);
        assert_eq!(restored.rejected[0].drain_blockers.len(), 2);
    }

    fn self_update_config(executor_id: &str) -> FleetConfig {
        use cairn_config::drain::{AdmissionEffect, RuntimeDrainContext, RuntimeDrainKind};
        let mut config = FleetConfig::default();
        config
            .drains
            .impose_runtime(
                executor_id,
                RuntimeDrainContext {
                    kind: RuntimeDrainKind::SelfUpdate,
                    operation_id: "turn".into(),
                    turn_id: "turn".into(),
                    runner_boot_id: "boot".into(),
                    admission_effect: AdmissionEffect::RefuseNewEnvironments,
                },
                &test_principal(),
                "self-update to build-b; completion estimate unknown",
                &[],
                1,
            )
            .unwrap();
        config
    }

    fn test_principal() -> cairn_common::identity::PrincipalRef {
        cairn_common::identity::PrincipalRef::Human {
            issuer: "test".into(),
            subject: "operator".into(),
            organization: None,
        }
    }

    #[test]
    fn the_executor_boolean_is_set_only_by_a_hold_refusing_all_new_admission() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        let mut config = self_update_config(COLOCATED_EXECUTOR_ID);
        fleet.publish_drain_projection(&config, || {});
        assert_eq!(last_drain(&mut inbox), Some(false));
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        let view = fleet
            .drain_projection
            .lock()
            .unwrap()
            .view(COLOCATED_EXECUTOR_ID);
        assert!(view.effective_refusal);
        assert_eq!(
            view.effective_effect,
            Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments)
        );
        assert_eq!(view.blockers[0].estimate.as_deref(), Some("unknown"));

        let fence = fleet.fence_admission(COLOCATED_EXECUTOR_ID, || {});
        assert_eq!(last_drain(&mut inbox), Some(true));
        assert!(fleet.lift_admission_fence(&fence, || {}));
        assert_eq!(last_drain(&mut inbox), Some(false));

        config
            .drains
            .impose_operator(
                COLOCATED_EXECUTOR_ID,
                &test_principal(),
                "maintenance",
                &[],
                2,
            )
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
        assert_eq!(last_drain(&mut inbox), Some(true));
        assert_eq!(
            fleet
                .drain_projection
                .lock()
                .unwrap()
                .view(COLOCATED_EXECUTOR_ID)
                .effective_effect,
            Some(ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
        );
        let (sender, mut reattached) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        assert_eq!(last_drain(&mut reattached), Some(true));
    }

    #[test]
    fn a_capacity_change_invalidates_a_previously_selected_resident_link() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        let selected =
            selected_executor(fleet.connections.lock().get(COLOCATED_EXECUTOR_ID).unwrap());
        {
            let mut projection = fleet.drain_projection.lock().unwrap();
            projection.set_capacity_reservation(COLOCATED_EXECUTOR_ID, 0, 1);
            fleet.stamp_drain_projection(&projection);
            projection.set_capacity_reservation(COLOCATED_EXECUTOR_ID, 0, 0);
            fleet.stamp_drain_projection(&projection);
        }
        let fresh = selected_executor(fleet.connections.lock().get(COLOCATED_EXECUTOR_ID).unwrap());
        let request = targeted_request("macos");
        let frame = |id: &str| ExecutorMessage::DrainModeRequest {
            correlation_id: id.into(),
            enabled: false,
        };
        let error = fleet
            .send_new_admission(&selected, &request, true, frame("stale"))
            .expect_err("a release must not make an old selection fresh again");
        assert!(error.diagnostic.contains("capacity reservation changed"));
        assert!(fleet
            .send_new_admission(&fresh, &request, true, frame("fresh"))
            .is_ok());
        let sent: Vec<_> = std::iter::from_fn(|| inbox.try_recv().ok())
            .filter_map(|message| match message {
                ExecutorMessage::DrainModeRequest { correlation_id, .. } => Some(correlation_id),
                _ => None,
            })
            .collect();
        assert!(sent.iter().any(|id| id == "fresh"));
        assert!(!sent.iter().any(|id| id == "stale"));
    }

    #[test]
    fn under_a_self_update_drain_only_resident_work_is_sent() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        fleet.publish_drain_projection(&self_update_config(COLOCATED_EXECUTOR_ID), || {});
        let selected =
            selected_executor(fleet.connections.lock().get(COLOCATED_EXECUTOR_ID).unwrap());
        let frame = |id: &str| ExecutorMessage::DrainModeRequest {
            correlation_id: id.into(),
            enabled: false,
        };
        let mut resident = targeted_request("macos");
        resident.request_id = "resident-batch".into();
        resident.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        assert!(resident_work(&resident, COLOCATED_EXECUTOR_ID));
        assert!(fleet
            .send_new_admission(&selected, &resident, true, frame("resident"))
            .is_ok());

        let mut check = resident.clone();
        check.request_id = "pinned-check".into();
        check.placement_work_class = PlacementWorkClass::WriteChecks;
        assert!(!resident_work(&check, COLOCATED_EXECUTOR_ID));
        let mut fresh = resident.clone();
        fresh.request_id = "fresh-batch".into();
        fresh.pinned_executor_id = None;
        assert!(!resident_work(&fresh, COLOCATED_EXECUTOR_ID));
        for (request, id) in [(&check, "check"), (&fresh, "fresh")] {
            let error = fleet
                .send_new_admission(&selected, request, false, frame(id))
                .expect_err("new environments are refused");
            assert!(matches!(
                error.reason,
                PlacementRejectionReason::UpdatePending { .. }
            ));
        }
        let sent: Vec<String> = std::iter::from_fn(|| inbox.try_recv().ok())
            .filter_map(|message| match message {
                ExecutorMessage::DrainModeRequest { correlation_id, .. } => Some(correlation_id),
                _ => None,
            })
            .collect();
        assert!(sent.iter().any(|id| id == "resident"), "{sent:?}");
        assert!(
            !sent.iter().any(|id| id == "check" || id == "fresh"),
            "{sent:?}"
        );
        let placements = fleet
            .placements_by_executor([COLOCATED_EXECUTOR_ID])
            .remove(COLOCATED_EXECUTOR_ID)
            .unwrap_or_default();
        for id in ["pinned-check", "fresh-batch"] {
            let decision = placements
                .iter()
                .find(|decision| decision.request_id == id)
                .expect("every refusal is journaled");
            let blocker = &decision.rejected[0].drain_blockers[0];
            assert_eq!(blocker.generation, 1);
            assert_eq!(blocker.estimate.as_deref(), Some("unknown"));
            assert!(blocker.reason.contains("self-update to build-b"));
        }
        assert!(!placements
            .iter()
            .any(|decision| decision.request_id == "resident-batch"));
    }
    use cairn_common::identity::PrincipalRef;

    #[test]
    fn publishing_owned_records_preserves_other_owners_and_wire_union() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        let principal = PrincipalRef::Human {
            issuer: "test".into(),
            subject: "alice".into(),
            organization: None,
        };
        let mut config = FleetConfig::default();
        config
            .drains
            .impose_operator(
                COLOCATED_EXECUTOR_ID,
                &principal,
                "operator reason",
                &[],
                10,
            )
            .unwrap();
        config
            .drains
            .impose_thread(
                COLOCATED_EXECUTOR_ID,
                "thread-id",
                &principal,
                "thread reason",
                &[],
                11,
            )
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
        let view = fleet
            .connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .unwrap()
            .drain_state
            .clone();
        assert_eq!(
            view.drain_key,
            FleetConfig::drain_key(COLOCATED_EXECUTOR_ID)
        );
        assert_eq!(view.machine_revision, 2);
        assert_eq!(view.records.len(), 2);
        assert_eq!(view.blockers.len(), 2);
        assert_eq!(view.blockers.iter().map(|r| r.generation).max(), Some(2));
        config
            .drains
            .clear_thread(COLOCATED_EXECUTOR_ID, "thread-id")
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
        assert_eq!(fleet.owned_drain_records(COLOCATED_EXECUTOR_ID).len(), 1);
        assert_eq!(
            fleet
                .drain_projection
                .lock()
                .unwrap()
                .view(COLOCATED_EXECUTOR_ID)
                .machine_revision,
            3
        );
        config
            .drains
            .impose_thread("remote", "thread-id", &principal, "temporary", &[], 12)
            .unwrap();
        config.drains.clear_thread("remote", "thread-id").unwrap();
        fleet.publish_drain_projection(&config, || {});
        let empty = fleet.drain_projection.lock().unwrap().view("remote");
        assert_eq!(empty.drain_key, "remote");
        assert_eq!(empty.machine_revision, 2);
        assert!(empty.records.is_empty());
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        let mut last = None;
        while let Ok(message) = inbox.try_recv() {
            if let ExecutorMessage::DrainModeRequest { enabled, .. } = message {
                last = Some(enabled);
            }
        }
        assert_eq!(last, Some(true));
    }

    #[test]
    fn only_a_changed_executor_boolean_is_broadcast() {
        use cairn_config::drain::{AdmissionEffect, RuntimeDrainContext, RuntimeDrainKind};
        let drain_frames = |inbox: &mut mpsc::UnboundedReceiver<ExecutorMessage>| {
            std::iter::from_fn(|| inbox.try_recv().ok())
                .filter_map(|message| match message {
                    ExecutorMessage::DrainModeRequest { enabled, .. } => Some(enabled),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut inbox) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        assert_eq!(drain_frames(&mut inbox), vec![false]);
        let principal = PrincipalRef::Human {
            issuer: "test".into(),
            subject: "alice".into(),
            organization: None,
        };
        let mut config = FleetConfig::default();
        config
            .drains
            .impose_thread(
                COLOCATED_EXECUTOR_ID,
                "thread",
                &principal,
                "repair",
                &[],
                1,
            )
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
        assert_eq!(drain_frames(&mut inbox), vec![true]);

        fleet.publish_drain_projection(&config, || {});
        assert!(drain_frames(&mut inbox).is_empty());

        let runtime_drain = config
            .drains
            .impose_runtime(
                COLOCATED_EXECUTOR_ID,
                RuntimeDrainContext {
                    kind: RuntimeDrainKind::SelfUpdate,
                    operation_id: "turn".into(),
                    turn_id: "turn".into(),
                    runner_boot_id: "boot".into(),
                    admission_effect: AdmissionEffect::RefuseNewEnvironments,
                },
                &principal,
                "self-update to build-a; completion estimate unknown",
                &[],
                2,
            )
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
        assert!(drain_frames(&mut inbox).is_empty());
        {
            let connections = fleet.connections.lock();
            let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
            assert_eq!(entry.drain_blockers.len(), 2);
            assert_eq!(entry.drain_state.machine_revision, 2);
            assert_eq!(entry.drain_state.records.len(), 2);
        }

        let (sender, mut reattached) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        assert_eq!(drain_frames(&mut reattached), vec![true]);

        config
            .drains
            .clear_thread(COLOCATED_EXECUTOR_ID, "thread")
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
        assert_eq!(drain_frames(&mut reattached), vec![false]);
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        let journal: Vec<_> = fleet
            .runner_events()
            .recent()
            .into_iter()
            .filter(|event| event.kind == runner_events::RunnerEventKind::ExecutorDrainChanged)
            .collect();
        assert_eq!(
            journal.len(),
            5,
            "initial, impose, kind change, reattach, clear"
        );
        assert_eq!(journal[0].detail["enabled"], false);
        assert_eq!(journal[1].detail["enabled"], true);
        assert_eq!(
            journal[2].detail["drainState"]["records"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(journal[3].generation, Some(2));
        assert_eq!(
            journal[4].detail["enabled"], true,
            "self-update still blocks new environments"
        );
        assert_eq!(
            journal[4].detail["admissionEffect"],
            serde_json::to_value(ExecutorDrainAdmissionEffect::RefuseNewEnvironments).unwrap()
        );
        config.drains.release_runtime(&runtime_drain).unwrap();
        fleet.publish_drain_projection(&config, || {});
        let last = fleet.runner_events().recent().into_iter().last().unwrap();
        assert_eq!(last.detail["enabled"], false);
    }
    #[test]
    fn a_machine_that_is_not_attached_can_still_be_drained() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        fleet.declare_enrolled_remote("bglab-sp1", "bglab-sp1", "linux", "x86_64");

        publish_thread_drain(&fleet, "bglab-sp1");
        assert!(fleet.is_drained("bglab-sp1"));
        assert!(
        fleet.unattached_enrolled_remotes()[0].drained,
        "the fleet surface has to show a drain the runner is holding, or an operator cannot tell it took"
    );
    }

    #[test]
    fn a_drain_outlives_the_connection_it_was_set_on() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (first_sender, _first) = mpsc::unbounded_channel();
        let first_generation = attach_colocated(&fleet, first_sender);

        publish_thread_drain(&fleet, COLOCATED_EXECUTOR_ID);
        assert!(fleet.disconnect_executor_observed(
            COLOCATED_EXECUTOR_ID,
            first_generation,
            ExecutorDisconnectOrigin::PeerOrIo,
            || {}
        ));

        let (sender, mut executor) = mpsc::unbounded_channel();
        let second_generation = attach_colocated(&fleet, sender);
        assert!(second_generation > first_generation);
        assert_eq!(last_drain(&mut executor), Some(true));
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
    }

    #[test]
    fn clearing_a_drain_while_detached_reaches_the_same_process_on_reconnect() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        publish_thread_drain(&fleet, COLOCATED_EXECUTOR_ID);

        let (first_sender, mut first) = mpsc::unbounded_channel();
        let first_generation = attach_colocated(&fleet, first_sender);
        assert_eq!(last_drain(&mut first), Some(true));

        assert!(fleet.disconnect_executor_observed(
            COLOCATED_EXECUTOR_ID,
            first_generation,
            ExecutorDisconnectOrigin::PeerOrIo,
            || {}
        ));
        fleet.publish_drain_projection(&FleetConfig::default(), || {});
        assert!(!fleet.is_drained(COLOCATED_EXECUTOR_ID));

        let (sender, mut executor) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);

        assert_eq!(
        last_drain(&mut executor),
        Some(false),
        "the returning process still holds the drain it was last told about, so the clear has to be stated to it"
    );
        assert!(
            !fleet
                .connections
                .lock()
                .get(COLOCATED_EXECUTOR_ID)
                .unwrap()
                .drained
        );
    }

    #[test]
    fn hydrating_a_drain_reaches_a_machine_that_attached_first() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut executor) = mpsc::unbounded_channel();
        attach_colocated(&fleet, sender);
        assert_eq!(
            last_drain(&mut executor),
            Some(false),
            "attaching states this machine's drain either way"
        );

        publish_thread_drain(&fleet, COLOCATED_EXECUTOR_ID);

        assert_eq!(
            last_drain(&mut executor),
            Some(true),
            "a machine already up is told about the drain it is under"
        );
        assert!(
            fleet
                .connections
                .lock()
                .get(COLOCATED_EXECUTOR_ID)
                .unwrap()
                .drained
        );

        fleet.publish_drain_projection(&FleetConfig::default(), || {});
        assert_eq!(last_drain(&mut executor), Some(false));
    }

    fn publish_thread_drain(fleet: &FleetRuntime<()>, id: &str) {
        let mut config = FleetConfig::default();
        config
            .drains
            .impose_thread(id, "thread", &test_principal(), "maintenance", &[], 1)
            .unwrap();
        fleet.publish_drain_projection(&config, || {});
    }
}
