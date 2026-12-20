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

/// One executor link's snapshot count, read by the fleet.
/// Counts restart with each link generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotReceipt {
    pub generation: u64,
    pub received: u64,
}

/// One active lease as placement reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseView {
    pub lease: ExecutorLease,
    /// The holder job and every descendant task job, as last refreshed. A task
    /// spawned since waits on the lease (as `Leased`) until the next tick.
    pub family: HashSet<String>,
    /// Whether the holder has been warned that the lease is about to expire.
    pub warned: bool,
    /// The machine's link generation and report count when the hold took
    /// effect; quiet is judged only on reports made after it.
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

/// Whether work of `class` attributed to `jobs` is the lease holder's own.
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

/// Exact capability for releasing one temporary admission fence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionFenceToken {
    executor_id: String,
    incarnation: String,
}

#[derive(Debug)]
pub struct DrainProjection<const START_OPEN: bool> {
    pub initialized: bool,
    pub initialization_error: Option<String>,
    pub records: HashMap<String, Vec<DrainBlocker>>,
    owned_records: HashMap<String, Vec<DrainRecord>>,
    committed_drains: DrainState,
    fences: HashMap<String, (AdmissionFenceToken, DrainBlocker)>,
    /// Active whole-machine leases by executor id.
    pub leases: HashMap<String, Arc<LeaseView>>,
    pub capacity_leases: HashMap<String, Arc<LeaseView>>,
    capacity_reservations: HashMap<String, CapacityReservation>,
    /// Set while the runner reads leases back after a restart; admission
    /// stays closed meanwhile, as before the settings load.
    pub leases_loading: bool,
    /// When each lease last admitted its holder's work, by lease id, so the
    /// lease tick renews a lease whose holder ran something between ticks.
    pub lease_admissions: HashMap<String, u64>,
}

impl<const START_OPEN: bool> Default for DrainProjection<START_OPEN> {
    fn default() -> Self {
        Self {
            // Unit fixtures intentionally start empty; production starts closed.
            initialized: START_OPEN,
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

impl<const START_OPEN: bool> DrainProjection<START_OPEN> {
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
            // Only self-update holds refuse it: the work waits for the update.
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
        // A lease is enforced here too, under the same lock its publication
        // takes, so an offer figured before the lease cannot slip past it.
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

    /// Record that lease `lease_id`, due to expire at `expires_ms`, admitted its
    /// holder's work at `at`. Only an admission before the deadline is kept: a
    /// lease stays projected past its deadline until the next tick, and a
    /// later send must not overwrite the admission that still renews it.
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
