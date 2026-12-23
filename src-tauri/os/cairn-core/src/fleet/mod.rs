use cairn_fleet::eligibility::publisher_ineligibility;
#[cfg(test)]
use cairn_fleet::eligibility::ENVIRONMENT_LEASE_GRACE_MS;
use cairn_fleet::placement_record::executor_unavailable;
#[cfg(test)]
use cairn_fleet::placement_record::placement_decision;
pub mod absence;
mod assignments;
pub mod batch_progress;
pub use assignments::ParkedRequest;
mod check_adoptions;
mod operator_adoptions;
use cairn_fleet::coalescing;
pub(crate) use check_adoptions::{CheckConsumerGuard, RETAINED_RESULT_RETRY};
pub(crate) use operator_adoptions::OperatorActRecovery;
pub use operator_adoptions::OperatorActStanding;
pub mod containment_gate;

use cairn_fleet::counters;
use cairn_fleet::dispatcher;
mod drain_projection;
pub mod executor_hosts;
pub(crate) mod inference;
pub mod initialization;
pub mod leases;
pub(crate) mod lift_drain;
use cairn_fleet::link_clock;
use cairn_fleet::load;
pub mod machine_services;
pub mod management;
mod merge_queue_readiness;
pub mod models;
mod narrow_compile;
mod object_mirrors;
use cairn_fleet::occupancy;
pub(crate) mod operator_act;
use cairn_fleet::output_guard;
pub mod placement_default;
#[cfg(test)]
use cairn_fleet::placement_facts;
#[cfg(test)]
use cairn_fleet::placement_facts::unresolved_rationale;
pub mod pools;
#[cfg(test)]
use cairn_fleet::preparation::is_preparation_rejection;
use cairn_fleet::preparation::runs_project_setup;
use cairn_fleet::profile_reads;
use cairn_fleet::reservation_plan::ReservationPlan;
pub mod publishers;
pub mod purpose;
use cairn_fleet::queue;
#[cfg(any(test, feature = "test-utils"))]
mod queue_testing;
#[cfg(test)]
use cairn_fleet::repair;
pub mod residency;
pub use cairn_common::executor_protocol::memory_reservation_cap;
#[cfg(test)]
use cairn_fleet::resident_relay;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::resource_profiles;
use cairn_fleet::rollout;
use cairn_fleet::rollout::ArtifactUnavailable;
use cairn_fleet::seat;
pub mod self_update;
use cairn_fleet::service_placement;
#[cfg(test)]
pub(crate) mod service_placement_testing;
use cairn_fleet::telemetry;
pub mod unreturned;
use cairn_fleet::warm_roots;

pub use cairn_config::fleet::{
    ExecutorListenerSettings, FleetConfig, MachineRole, MachineSelection, MachineServiceKey,
    PlacementProfile, RemoteExecutorConfig, RemoteExecutorDeclaration, RemotePlatform, SetByKind,
    COLOCATED_EXECUTOR_ID, INTERACTIVE_PLACEMENT_PROFILE,
};

pub const fn desktop_executor() -> &'static str {
    COLOCATED_EXECUTOR_ID
}

#[cfg(test)]
use crate::orchestrator::Orchestrator;
#[cfg(test)]
use crate::runs::batches::types::{ResolvedRunBatch, RunSpec};
use cairn_common::executor_protocol::executor_names_match;
#[cfg(test)]
use cairn_common::executor_protocol::MachineModelResident;
#[cfg(test)]
use cairn_common::executor_protocol::MachineSample;
pub(crate) use cairn_common::executor_protocol::PublicationCustody;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) use cairn_common::executor_protocol::PublicationKind;
use cairn_common::executor_protocol::PublishIsolationEvidence;
use cairn_common::executor_protocol::SandboxCapabilityEvidence;
#[cfg(test)]
use cairn_common::executor_protocol::ScratchSyncEstimate;
#[cfg(test)]
use cairn_common::executor_protocol::{
    CellCommandClass, ObservationReuse, PlacementReason, PlacementSelection, PlacementSyncCost,
};
#[cfg(any(test, feature = "test-utils"))]
use cairn_common::executor_protocol::{
    CellResidency, DeclineReason, ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
    ExecutorSubstrateReport,
};
#[cfg(test)]
use cairn_common::executor_protocol::{
    EnrolledRemote, ExecutionWarmth, ExecutorConfig, ExecutorSubstrateEvidence,
    ExecutorSubstrateState, MaterializationReadFailureKind, PlacementMobility, ProcessBatch,
    ProcessSandboxMode, RemoteLinkState, ResidentProcessEvent, UpdateReport,
};
use cairn_common::executor_protocol::{
    ExecutorMessage, ExecutorSelector, ObjectTransferCoordinate, PlacementDecision,
    PlacementOutcome, PlacementPolicyEvidence, PlacementRejection, PlacementRejectionReason,
    ProcessBatchItem, RemoteConnectionTransition, RepositoryLocator, ResidencyAcquireRequest,
    ResidencyFailureKind, ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult,
    ResidencyRuntimeConfig, EXECUTOR_PROGRESS_FRESHNESS_MS, LOCAL_EXECUTOR_NAME,
    RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
#[cfg(test)]
use cairn_common::executor_protocol::{PublishIsolationVerdict, PUBLISH_ISOLATION_STALE_AFTER_MS};
#[cfg(test)]
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellAdmissionKind;
use cairn_fleet::connection::{executor_public_name, ConnectionsGuard, ExecutorConnectionState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
#[cfg(test)]
use tokio::time::Instant;

pub(crate) use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CommandResourceIdentity, MutationDelta, MutationPolicy,
    PlacementWorkClass,
};
use cairn_common::executor_protocol::{
    CellUnavailableReason, FleetSnapshot, ProjectPlacementRequirements,
};
#[cfg(test)]
use cairn_common::executor_protocol::{
    PersistentCellState, QueuedCellRequest, ResourceReservation, ResourceReservationSource,
};
use cairn_common::toolchain_requirements::project_placement_requirements;
pub(crate) use cairn_common::wire_vocabulary::CellPriority;

mod colocated;
mod dispatch;
mod health;
use cairn_fleet::host_memory;
mod listener;
mod relay_authority;
mod requirements;
mod residency_routes;
mod selection;

pub(crate) use selection::PlacementStall;
pub(crate) use selection::UnplaceableReason;

use cairn_fleet::callback_sink::lock_through_poison;
#[cfg(test)]
use cairn_fleet::callback_sink::{BatchLink, RunnerContextExecutorBinding};
use cairn_fleet::callback_sink::{RunnerCallbackContext, RunnerContextEntry};
use cairn_fleet::candidate::HostedWork;
#[cfg(test)]
use cairn_fleet::candidate_survey::survey_candidates;
#[cfg(test)]
use cairn_fleet::candidate_survey::{no_matching_executor_diagnostic, own_label_refusal};
#[cfg(test)]
use cairn_fleet::connection::judge_link;
#[cfg(test)]
use cairn_fleet::connection::model_room_rejection;
use cairn_fleet::connection::{candidate_rejection, selected_executor, SelectedExecutor};
use cairn_fleet::connection::{matches_selector, selector_shortfall};
#[cfg(test)]
use cairn_fleet::eligibility::matches_sandbox_capability;
use cairn_fleet::eligibility::pipe_floor_work;
use cairn_fleet::eligibility::PlacementScope;
use cairn_fleet::eligibility::SelectorShortfall;
#[cfg(test)]
use cairn_fleet::eligibility::{
    account_from_journal, aggregate_batch_learned_estimates, clamp_declared_concurrency,
    placement_rejection_line, PLACEMENT_REJECTION_REPORT_INTERVAL,
};
#[cfg(test)]
use cairn_fleet::eligibility::{containment_deficiency, nested_sandbox_fit, NestedSandboxFit};
#[cfg(test)]
use cairn_fleet::eligibility::{waits_on_machine, PlacementRejectionLog};
use cairn_fleet::enrollment::enrolled_artifact_target;
#[cfg(test)]
use cairn_fleet::execution_lifetime::residency_queue_entry_id;
use cairn_fleet::execution_lifetime::CellStanding;
#[cfg(test)]
use cairn_fleet::execution_lifetime::ExecutedRequest;
#[cfg(test)]
use cairn_fleet::execution_lifetime::MaterializationReadCandidate;
#[cfg(test)]
use cairn_fleet::execution_lifetime::PlacementStop;
#[cfg(test)]
use cairn_fleet::execution_lifetime::RequestReport;
#[cfg(test)]
use cairn_fleet::execution_lifetime::WithdrawalCause;
#[cfg(test)]
use cairn_fleet::execution_lifetime::{
    outcome_matches, ClaimedAttemptSilence, ClaimedAttemptWatch,
};
use cairn_fleet::execution_lifetime::{selected_link_dispatch_error, withdraw_claim};
#[cfg(test)]
use cairn_fleet::preparation::batch_runs_javascript;
#[cfg(test)]
use cairn_fleet::preparation::github_probe_repositories;
#[cfg(test)]
use cairn_fleet::preparation::preparation_environment_identity;
#[cfg(test)]
use cairn_fleet::preparation::require_colocated_population;
#[cfg(test)]
use cairn_fleet::residency_store::residency_placement_request;
#[cfg(test)]
use cairn_fleet::residency_store::WithdrawnHome;
#[cfg(test)]
use cairn_fleet::residency_store::HOME_WITHDRAWAL_MS;
#[cfg(test)]
use cairn_fleet::residency_store::{DrainResidents, HeldEnvironment};
#[cfg(test)]
use cairn_fleet::residency_store::{EnvironmentEviction, EvictionCause};
#[cfg(test)]
use cairn_fleet::residency_store::{HomePrices, ResidencyRoute};
#[cfg(test)]
use cairn_fleet::rollout_evidence::join_runner_work;
#[cfg(test)]
use cairn_fleet::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
#[cfg(test)]
use cairn_fleet::rollout_evidence::{held_request_key, EXECUTOR_LINK_STALE_AFTER_MS};
#[cfg(test)]
use cairn_fleet::{coalescing::restamp_outcome, preparation::with_cell_client_env};
pub use dispatch::CancelOutcome;
pub(crate) use dispatch::RunBatchHold;
#[cfg(test)]
use dispatch::{scrub_cell_outcome, serialize_process_batch, CoalescedLeaderCompletionGuard};
use dispatch::{Detachment, EntryDropGuard};
pub use health::evidence_context;
#[cfg(test)]
use health::executor_link_status;
#[cfg(test)]
use health::snapshot_work;
pub use listener::{
    ExecutorDisconnectOrigin, ExecutorHello, LinkRemediation, LinkStallBounds, LinkStallCause,
    ListenerRotationControl, ListenerRotationPendingMachine, ListenerRotationStatus,
    StalledLinkAbandonment,
};
#[cfg(test)]
use placement_facts::judge_process_evidence;
pub use purpose::default_wait_horizon_unix_ms;
pub use purpose::BlockedQuestion;
use purpose::{PurposeDebtsLoaded, PurposeJoiners};
#[cfg(test)]
pub(crate) use residency_routes::residency_placement_request_for_test;
#[cfg(test)]
use selection::pipe_health_rejection;

#[cfg(test)]
use cairn_common::executor_protocol::{
    CellExecutionMeta, ClaimedAttemptAccount, ExecutingCellRequest, ExecutorHealthStatus,
    ExecutorListenerAdvertisement, PersistentCellLifecycle, ProcessBatchExecution,
    ProjectCapability, RemoteAttachAttempt, ResidentProcessEventKind, RunnerCallback,
    RunnerCallbackResult, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS,
};
#[cfg(test)]
use cairn_config::fleet::PlacementStance;
#[cfg(test)]
use cairn_fleet::connection::kernel_kills_for_memory;
#[cfg(test)]
use cairn_fleet::connection::substrate_deadline_evidence;
#[cfg(test)]
use cairn_fleet::execution_lifetime::residency_core_failure;
#[cfg(test)]
use cairn_fleet::rollout_evidence::TELEMETRY_STALL_BOUNCE_SPACING_MS;
#[cfg(test)]
use purpose::{PurposeAdmissionGuard, PurposeGate};

use cairn_fleet::callback_sink::check_index_from_stream_id;

use cairn_fleet::RequestIdentity;

#[cfg(test)]
use cairn_fleet::execution_lifetime::{PendingDrainResult, PendingLifetimeResult};
use cairn_fleet::execution_lifetime::{PendingMemoryDiagnosticResult, PendingPolicyResult};

use cairn_domain::CheckResultIdentity;
#[cfg(test)]
use coalescing::{CoalescingKey, PlacementDemand};

type CoalescedSubscriber = coalescing::CoalescedSubscriber<CoalescedDelivery>;
type InFlightRegistry = coalescing::InFlightRegistry<CoalescedDelivery, PublicationCoordination>;

type InFlightExecution = coalescing::InFlightExecution<CoalescedDelivery, PublicationCoordination>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckDispatch {
    pub(crate) phase: CheckDispatchPhase,
    pub(crate) joined: Option<String>,
}

use cairn_fleet::placement_state::CheckDispatchPhase;
#[cfg(test)]
use cairn_fleet::placement_state::CheckPlacementCandidate;
#[cfg(test)]
use cairn_fleet::placement_state::{CheckCandidateStatus, PinnedPlacement};
#[cfg(test)]
use cairn_fleet::placement_state::{CheckDispatchDecline, CheckPlacementAccount};

pub(crate) type PublicationCoordination = coalescing::PublicationCoordination<CheckConsumerGuard>;
pub(crate) type PublicationRole = coalescing::PublicationRole<CheckConsumerGuard>;

#[derive(Clone)]
pub(crate) struct CoalescedCellOutcome {
    pub outcome: CellOutcome,
    pub publication: PublicationCoordination,
    pub account: CellAccount,
}

pub(crate) type CoalescedDelivery = Result<CoalescedCellOutcome, CoalescedWaitError>;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CoalescedWaitError {
    Refused(Box<CellOutcome>),
    Cancelled(CancelCause),
    LeaderVanished,
    Orphaned,
}

impl CoalescedWaitError {
    fn refused(outcome: CellOutcome) -> Self {
        Self::Refused(Box::new(outcome))
    }
}

// WHY: unboxed, because one is built per settlement and cloned per subscriber, so boxing would
// only add an allocation.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
enum LeaderSettlement {
    Settled {
        outcome: CellOutcome,
        account: CellAccount,
    },
    Vanished,
}

impl From<CellOutcome> for LeaderSettlement {
    fn from(outcome: CellOutcome) -> Self {
        Self::Settled {
            outcome,
            account: CellAccount::default(),
        }
    }
}

use cairn_fleet::execution_lifetime::{CancelCause, CellAccount};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdoptionOwner {
    MainCadence,
    CheckRequest,
    OperatorAct,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MeasurementBlindness {
    pub executor_id: String,
    pub name: String,
    pub reason: String,
    pub blind_for_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KnownMachinePlatform {
    pub executor_id: String,
    pub name: String,
    pub os: String,
    pub arch: String,
    pub toolchains: Option<Vec<String>>,
    pub role: MachineRole,
    pub publish_isolation: Option<PublishIsolationEvidence>,
    pub effective_isolation: Option<cairn_fleet::publishers::EffectivePublishIsolation>,
    pub publish_kinds: Vec<cairn_common::executor_protocol::PublicationKind>,
}

pub(crate) struct PureVerdictBatchItem {
    pub manual_request_id: Option<String>,
    pub result_identity: CheckResultIdentity,
    pub process: ProcessBatchItem,
}

async fn register_manual_check_publications(
    db: &cairn_core_base::storage::LocalDb,
    project_id: String,
    publications: Vec<(String, String)>,
) -> Result<(), String> {
    db.write(move |conn| {
        let project_id = project_id.clone();
        let publications = publications.clone();
        Box::pin(async move {
            for (handle, publication_id) in publications {
                let changed = cairn_db::storage::merge_queue::check_request_change_conn(
                    conn,
                    "UPDATE check_requests SET publication_id=?3
                     WHERE project_id=?1 AND id=?2
                       AND observation_id IS NULL AND outcome_json IS NULL",
                    cairn_db::turso::params![project_id.as_str(), handle.as_str(), publication_id],
                )
                .await?;
                if changed != 1 {
                    return Err(cairn_core_base::storage::DbError::internal(format!(
                        "manual check publication registration failed for {handle}"
                    )));
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[cfg(test)]
use cairn_fleet::resident_relay::ResidentProcessSubscription;

type JobResidencyObserver = Arc<dyn Fn(String) + Send + Sync>;

#[derive(Default)]
struct JobResidencyObservers {
    observers: Vec<JobResidencyObserver>,
    reported: HashMap<String, HashSet<String>>,
}

impl Fleet {
    pub(crate) fn subscribe_job_residency_observed(
        &self,
        observer: impl Fn(String) + Send + Sync + 'static,
    ) {
        self.job_residency_observers
            .lock()
            .unwrap()
            .observers
            .push(Arc::new(observer));
    }

    pub(super) fn note_reported_job_residencies(&self, executor_id: &str, jobs: HashSet<String>) {
        let (appeared, observers) = {
            let mut state = self.job_residency_observers.lock().unwrap();
            let previous = state
                .reported
                .insert(executor_id.to_string(), jobs.clone())
                .unwrap_or_default();
            let appeared = jobs.difference(&previous).cloned().collect::<Vec<_>>();
            (appeared, state.observers.clone())
        };
        for job in appeared {
            for observer in &observers {
                observer(job.clone());
            }
        }
    }
}

type HomeGrantObserver = Arc<dyn Fn(&str, &str) + Send + Sync>;

impl Fleet {
    pub(crate) fn subscribe_home_granted(
        &self,
        observer: impl Fn(&str, &str) + Send + Sync + 'static,
    ) {
        self.home_grant_observers
            .lock()
            .unwrap()
            .push(Arc::new(observer));
    }

    pub(crate) fn note_home_granted(&self, job_id: &str, request_id: &str) {
        let observers = self.home_grant_observers.lock().unwrap().clone();
        for observer in &observers {
            observer(job_id, request_id);
        }
    }

    pub(crate) async fn runner_stopped(&self) {
        self.runner_stop.stopped().await;
    }
}

pub(crate) mod node_scratch;
pub use inference::{build_presence, BuildPresence};
pub(crate) use node_scratch::NodeScratchEvent;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "application")]
pub enum DrainApplication {
    Published,
    Applied,
    HeldWithoutMachine { reason: String },
}

const RETIREMENT_CONFIRMATION_BUDGET: std::time::Duration = std::time::Duration::from_secs(120);

// WHY: the main cadence recognises a purpose hold by this text.
pub(crate) const PURPOSE_OWES_DEATH: &str = "still owes a confirmed death";

#[derive(Clone)]
struct ExecutorEnrollmentAdmission {
    sealed: Arc<std::sync::atomic::AtomicBool>,
    gate: Arc<tokio::sync::Mutex<ExecutorEnrollmentGate>>,
}

impl Default for ExecutorEnrollmentAdmission {
    fn default() -> Self {
        let gate = ExecutorEnrollmentGate::default();
        Self {
            sealed: gate.sealed.clone(),
            gate: Arc::new(tokio::sync::Mutex::new(gate)),
        }
    }
}

#[derive(Default)]
pub struct ExecutorEnrollmentGate {
    sealed: Arc<std::sync::atomic::AtomicBool>,
    colocated_sealed: bool,
    enrollment_mutations_sealed: bool,
    refusal_deadline: Option<tokio::time::Instant>,
    revoked_for_teardown: std::collections::BTreeSet<(String, String)>,
    refusal_delivered: std::collections::BTreeSet<(String, String)>,
    delivery_changed: Arc<tokio::sync::Notify>,
}

impl ExecutorEnrollmentGate {
    pub fn seal(&mut self) {
        self.sealed
            .store(true, std::sync::atomic::Ordering::Release);
        self.seal_enrollment_mutations();
    }

    pub fn seal_enrollment_mutations(&mut self) {
        self.enrollment_mutations_sealed = true;
    }

    pub fn enrollment_mutations_sealed(&self) -> bool {
        self.enrollment_mutations_sealed
    }

    pub fn seal_colocated(&mut self) {
        self.colocated_sealed = true;
    }

    pub fn is_colocated_sealed(&self) -> bool {
        self.is_sealed() || self.colocated_sealed
    }

    pub fn is_sealed(&self) -> bool {
        self.sealed.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn open_refusal_window(&mut self, deadline: tokio::time::Instant) {
        if self.is_sealed() {
            self.refusal_deadline = Some(deadline);
        }
    }

    pub fn refusal_deadline(&self) -> Option<tokio::time::Instant> {
        self.refusal_deadline
            .filter(|deadline| tokio::time::Instant::now() < *deadline)
    }

    pub fn record_teardown_revocation(&mut self, identity: (String, String)) {
        self.revoked_for_teardown.insert(identity);
    }

    pub fn was_revoked_for_teardown(&self, identity: &(String, String)) -> bool {
        self.revoked_for_teardown.contains(identity)
    }

    pub fn record_refusal_delivery(&mut self, identity: (String, String)) {
        if self.was_revoked_for_teardown(&identity) && self.refusal_delivered.insert(identity) {
            self.delivery_changed.notify_one();
        }
    }

    pub fn refusal_deliveries(&self) -> &std::collections::BTreeSet<(String, String)> {
        &self.refusal_delivered
    }

    pub fn delivery_changed(&self) -> Arc<tokio::sync::Notify> {
        self.delivery_changed.clone()
    }

    pub fn close_refusal_window(&mut self) {
        self.refusal_deadline = None;
    }
}

#[derive(Clone, Default)]
pub struct Fleet {
    pending_exact_scratch: Arc<Mutex<HashMap<String, PendingExactScratchProbe>>>,
    runtime: Arc<FleetRuntime<{ cfg!(test) }, assignments::SnapshotHook>>,
    listener_rotation_control: Arc<Mutex<Option<Arc<dyn ListenerRotationControl>>>>,
    disconnect_origins: Arc<Mutex<HashMap<(String, u64), ExecutorDisconnectOrigin>>>,
    merge_queue_room: merge_queue_readiness::MergeQueueRoomChanges,
    publisher_changes: publishers::PublisherChanges,
    // WHY: a coalesced leader answers for every joiner, so it runs on the fleet's runtime
    // rather than its opener's, which a `run_db_blocking`-style caller ends with the call.
    host_runtime: Option<tokio::runtime::Handle>,
    object_mirror_settings: Arc<Mutex<Option<BTreeMap<String, object_mirrors::MirrorOptIn>>>>,
    pub models: Arc<models::ModelPlacement>,
    job_residency_observers: Arc<Mutex<JobResidencyObservers>>,
    home_grant_observers: Arc<Mutex<Vec<HomeGrantObserver>>>,
    node_scratch_subscribers: Arc<Mutex<Vec<node_scratch::NodeScratchSubscriber>>>,
    purposes: Arc<Mutex<purpose::PurposeRegistry>>,
    purpose_quiesced: Arc<tokio::sync::Notify>,
    purpose_joiners: Arc<Mutex<PurposeJoiners>>,
    purpose_debts_loaded: PurposeDebtsLoaded,
    purpose_debt_journal_error: Arc<Mutex<Option<String>>>,
    in_flight: Arc<Mutex<InFlightRegistry>>,
    enrollment_gate_changed: Arc<tokio::sync::Notify>,
    enrollment_admission: ExecutorEnrollmentAdmission,
    management: Arc<management::ExecutorManagementState>,
    check_adoptions: Arc<Mutex<check_adoptions::CheckAdoptions>>,
    operator_adoptions: Arc<Mutex<operator_adoptions::OperatorAdoptions>>,
    deferred_acks: Arc<Mutex<HashMap<String, DeferredAttempts>>>,
    request_publication: Arc<Mutex<HashMap<String, ObservedPublication>>>,

    #[cfg(test)]
    result_ack_probe: Arc<Mutex<Option<ResultAckProbe>>>,
    #[cfg(test)]
    reseat_waiting_probe: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
}

impl std::ops::Deref for Fleet {
    type Target = FleetRuntime<{ cfg!(test) }, assignments::SnapshotHook>;

    fn deref(&self) -> &Self::Target {
        &self.runtime
    }
}

type DeferredAttempts = Vec<(String, String)>;
#[cfg(test)]
type ResultAckProbe = Arc<dyn Fn(&str, &str) + Send + Sync>;

pub struct DeferredResultAck {
    fleet: Fleet,
    request_id: String,
    retain: bool,
}

impl DeferredResultAck {
    pub(crate) fn retain(mut self) {
        self.retain = true;
    }
}

impl Drop for DeferredResultAck {
    fn drop(&mut self) {
        if self.retain || std::thread::panicking() {
            return;
        }
        if self
            .fleet
            .check_adoptions
            .lock()
            .unwrap()
            .claims
            .keys()
            .any(|identity| identity.0 == self.request_id)
        {
            return;
        }
        let delivered = self
            .fleet
            .deferred_acks
            .lock()
            .unwrap()
            .remove(&self.request_id)
            .unwrap_or_default();
        if delivered.is_empty() {
            self.fleet.settle_request_publication(&self.request_id);
        }
        for (attempt_id, executor_id) in delivered {
            self.fleet
                .send_result_ack(&executor_id, &self.request_id, &attempt_id);
        }
    }
}

use cairn_fleet::placement_dispatch::OfferAnswer;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedPublication {
    pub attempt_id: String,
    pub delta_bytes: Option<u64>,
    pub since_ms: i64,
}

impl Fleet {
    pub fn observe_result_upload(
        &self,
        request_id: &str,
        attempt_id: &str,
        delta_bytes: Option<u64>,
    ) {
        if self.replaced_attempt(request_id, attempt_id) {
            return;
        }
        let fresh = || ObservedPublication {
            attempt_id: attempt_id.to_owned(),
            delta_bytes,
            since_ms: chrono::Utc::now().timestamp_millis(),
        };
        let observed = {
            let mut requests = self.request_publication.lock().unwrap();
            let observed = requests.entry(request_id.to_owned()).or_insert_with(fresh);
            if observed.attempt_id != attempt_id {
                *observed = fresh();
            } else if delta_bytes.is_some() {
                observed.delta_bytes = delta_bytes;
            }
            observed.clone()
        };
        crate::runs::batches::detached::note_publishing(request_id, &observed);
    }

    pub fn observed_publication(&self, request_id: &str) -> Option<ObservedPublication> {
        let observed = self
            .request_publication
            .lock()
            .unwrap()
            .get(request_id)
            .cloned()?;
        (!self.replaced_attempt(request_id, &observed.attempt_id)).then_some(observed)
    }

    pub fn request_is_publishing(&self, request_id: &str) -> bool {
        self.observed_publication(request_id).is_some()
    }

    pub fn retire_attempt_publication(&self, request_id: &str, attempt_id: &str) {
        let mut requests = self.request_publication.lock().unwrap();
        if requests
            .get(request_id)
            .is_some_and(|observed| observed.attempt_id == attempt_id)
        {
            requests.remove(request_id);
        }
    }

    pub(crate) fn settle_request_publication(&self, request_id: &str) {
        self.request_publication.lock().unwrap().remove(request_id);
    }

    pub(crate) fn attach_queue_journal(
        &self,
        db: Arc<cairn_core_base::storage::LocalDb>,
        runner_incarnation: String,
    ) {
        queue::spawn_queue_journal(db, runner_incarnation, self.queue.clone());
    }

    pub fn placement_counters(&self) -> &counters::FleetCounters {
        &self.counters
    }

    pub(crate) fn spawn_placement_counter_log(&self) {
        counters::spawn_minute_log(&self.counters);
    }

    pub(crate) fn attach_runner_event_journal(
        &self,
        db: Arc<cairn_core_base::storage::LocalDb>,
        runner_incarnation: String,
    ) {
        if let Err(error) = self
            .runner_events
            .attach_journal(db.clone(), &runner_incarnation)
        {
            log::error!("runner event journal did not attach: {error}");
        }
        let _ = self.runner_incarnation.set(runner_incarnation);
    }

    pub fn runner_events(&self) -> &runner_events::RunnerEvents {
        &self.runner_events
    }

    pub fn runner_incarnation(&self) -> Option<&str> {
        self.runner_incarnation.get().map(String::as_str)
    }

    pub fn queue_journal_error(&self) -> Option<String> {
        self.queue.journal_error()
    }
}

pub(crate) struct CapacityMemoryReading {
    pub machine: String,
    pub remaining_bytes: Option<u64>,
    pub ceiling_bytes: Option<u64>,
}

impl Fleet {
    #[track_caller]
    fn lock_connections(&self) -> ConnectionsGuard<'_> {
        self.connections.lock()
    }

    pub(crate) fn capacity_memory_readings(&self) -> Vec<CapacityMemoryReading> {
        use cairn_fleet::connection::{
            capacity_memory_ceiling, capacity_memory_room_for_inference,
        };

        self.lock_connections()
            .values()
            .filter(|entry| entry.capacity_reservation.memory_bytes > 0)
            .map(|entry| CapacityMemoryReading {
                machine: cairn_fleet::connection::executor_public_name(entry),
                remaining_bytes: capacity_memory_room_for_inference(entry),
                ceiling_bytes: capacity_memory_ceiling(
                    entry,
                    entry.capacity_reservation.memory_bytes,
                ),
            })
            .collect()
    }

    fn occupancy_for_at(
        &self,
        scope: PlacementScope<'_>,
        now_unix_ms: u64,
    ) -> occupancy::MachineOccupancy {
        let connections = self.lock_connections();
        connections
            .values()
            .filter(|connection| candidate_rejection(connection, scope, now_unix_ms).is_none())
            .map(|connection| {
                occupancy::MachineOccupancy::read(
                    &connection.snapshot.executing_requests,
                    connection.health.predicted_relief_ms,
                )
            })
            .reduce(occupancy::MachineOccupancy::or_earlier)
            .unwrap_or(occupancy::MachineOccupancy::Unforecastable)
    }

    pub fn set_expected_executor_build_id(&self, executor_id: impl Into<String>, build_id: String) {
        self.expected_executor_build_ids
            .lock()
            .unwrap()
            .insert(executor_id.into(), build_id);
    }

    pub fn record_executor_artifact_build(
        &self,
        target: &str,
        build: Result<String, ArtifactUnavailable>,
    ) {
        self.executor_artifact_builds.lock().unwrap().insert(
            target.to_string(),
            match build {
                Ok(build_id) => rollout::ArtifactBuild::Resolved(build_id),
                Err(unavailable) => rollout::ArtifactBuild::Unavailable(unavailable),
            },
        );
    }

    pub fn remote_executor_targets(&self) -> std::collections::BTreeSet<&'static str> {
        let mut targets: std::collections::BTreeSet<&'static str> = self
            .lock_connections()
            .values()
            .filter(|entry| !entry.colocated)
            .filter_map(executor_artifact_target)
            .collect();
        targets.extend(
            self.enrolled_remotes
                .lock()
                .unwrap()
                .values()
                .filter_map(|record| enrolled_artifact_target(&record.os, &record.arch)),
        );
        targets
    }

    pub(crate) fn advance_self_update_rollout(
        &self,
        now_unix_ms: u64,
        persist: impl FnOnce(&[rollout::SelfUpdateDrain]) -> Result<(), String>,
    ) -> Result<Vec<rollout::OwnerNotice>, String> {
        self.runtime.advance_self_update_rollout(
            now_unix_ms,
            persist,
            |executor_id| {
                self.check_claims_for_machine(executor_id)
                    .into_iter()
                    .map(|(identity, _)| identity)
                    .collect()
            },
            || self.machine_facts_posted_all(),
        )
    }
}

// WHY: test modules keep their pre-split names, because the per-test outcome ledger and open
// incidents key tests by full module path.
#[cfg(test)]
mod process_fit_tests;

use cairn_fleet::rollout_runtime::{executor_artifact_target, rollout_candidate};

use cairn_fleet::runner_events;
use cairn_fleet::runtime::FleetRuntime;
use cairn_fleet::unix_time_ms;

#[cfg(test)]
const NOW: u64 = 1_000_000_000;

#[cfg(test)]
mod publication_gate_tests {
    use super::Fleet;

    #[tokio::test]
    async fn an_observed_upload_lives_until_its_result_is_acknowledged_or_lost() {
        let fleet = Fleet::default();
        fleet.observe_result_upload("publishing", "a1", None);
        let first = fleet.observed_publication("publishing").unwrap();
        fleet.observe_result_upload("publishing", "a1", Some(12_000_000));
        let sized = fleet.observed_publication("publishing").unwrap();
        assert_eq!(sized.delta_bytes, Some(12_000_000));
        assert_eq!(sized.since_ms, first.since_ms, "since is the first sight");
        fleet.observe_result_upload("publishing", "a1", None);
        assert_eq!(
            fleet
                .observed_publication("publishing")
                .unwrap()
                .delta_bytes,
            Some(12_000_000)
        );
        fleet.settle_request_publication("publishing");
        assert!(!fleet.request_is_publishing("publishing"));

        fleet.observe_result_upload("retried", "a1", Some(1));
        fleet.retire_attempt_publication("retried", "a1");
        assert!(
            !fleet.request_is_publishing("retried"),
            "lost with its wait"
        );
        fleet.observe_result_upload("retried", "a2", Some(2));
        fleet.retire_attempt_publication("retried", "a1");
        fleet.send_result_ack("disconnected", "retried", "a1");
        assert_eq!(
            fleet.observed_publication("retried").unwrap().attempt_id,
            "a2"
        );
        fleet.send_result_ack("disconnected", "retried", "a2");
        assert!(!fleet.request_is_publishing("retried"));

        let settlement = fleet.defer_result_ack("no-result");
        fleet.observe_result_upload("no-result", "attempt", None);
        drop(settlement);
        assert!(fleet.request_publication.lock().unwrap().is_empty());

        fleet.observe_result_upload("offline", "attempt", None);
        fleet.send_result_ack("disconnected", "offline", "attempt");
        assert!(fleet.request_publication.lock().unwrap().is_empty());

        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        fleet.observe_result_upload("colocated", "attempt", None);
        fleet.send_result_ack(super::COLOCATED_EXECUTOR_ID, "colocated", "attempt");
        assert!(fleet.request_publication.lock().unwrap().is_empty());
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Fleet {
    pub fn announce_room_for_test(&self, id: &str, generation: u64) {
        self.announce_room_with_memory_for_test(id, generation, None);
    }

    pub fn attach_announced_executor(
        &self,
        sender: tokio::sync::mpsc::UnboundedSender<
            cairn_common::executor_protocol::ExecutorMessage,
        >,
    ) -> u64 {
        let generation = self.attach_executor(sender);
        self.announce_room_for_test(COLOCATED_EXECUTOR_ID, generation);
        generation
    }

    pub fn attach_reported_remote_for_test(
        &self,
        id: &str,
        project: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>
    {
        self.attach_reported_remote_on_os_for_test(id, project, std::env::consts::OS)
    }

    pub fn attach_reported_remote_on_os_for_test(
        &self,
        id: &str,
        project: &str,
        os: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>
    {
        use cairn_common::executor_protocol::{
            ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
        };
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let advertisement = ExecutorAdvertisement {
            identity: ExecutorIdentity {
                device_id: format!("device-{id}"),
                executor_id: id.into(),
                display_name: id.into(),
            },
            capabilities: ExecutorCapabilities {
                cross_linux_targets: Vec::new(),
                os: os.into(),
                arch: std::env::consts::ARCH.into(),
                logical_cores: 8,
                concurrency_capacity: None,
                toolchains: Vec::new(),
                projects_served: vec![project.into()],
                fence_unavailable: None,
                disk_budget_bytes: None,
                memory_budget_bytes: None,
                sandbox: None,
                toolchain_detection: None,
                build_prerequisites: None,
                containment: None,
                page_call_programs: None,
                github_credential: None,
                publish_isolation: None,
                windows_isolation: None,
                machine_services: Vec::new(),
                credential_floor_service_residents: false,
                resident_output_end: false,
                terminal_command_hold: false,
                service_recovery: false,
                service_bounds: None,
            },
            current_load: 0,
            node_scratches: Vec::new(),
            observed_at_unix_ms: unix_time_ms(),
            liveness_observed_at_unix_ms: None,
            facts_stale_refresh_blocked: None,
            last_refresh: None,
        };
        let hello = listener::ExecutorHello::simulated(advertisement);
        let generation = self
            .attach_advertised_executor(hello, sender, false)
            .expect("a test machine attaches");
        self.set_executor_snapshot(id, generation, Default::default(), Default::default());
        assert_eq!(
            self.lock_connections().get(id).unwrap().snapshots_received,
            1
        );
        self.announce_room_for_test(id, generation);
        receiver
    }

    pub fn announce_room_with_memory_for_test(
        &self,
        id: &str,
        generation: u64,
        memory: Option<(u64, u64)>,
    ) {
        use cairn_common::executor_protocol::{
            Allowance, AnnouncedRoom, CompileSlots, DiskRoom, MemoryRoom,
        };
        const GIB: u64 = 1 << 30;
        let (available_bytes, total_bytes) = memory.unwrap_or((512 * GIB, 512 * GIB));
        let seq = self
            .lock_connections()
            .get(id)
            .and_then(|entry| entry.room.as_ref().map(|held| held.seq))
            .unwrap_or(0)
            + 1;
        self.record_room(
            id,
            generation,
            seq,
            AnnouncedRoom {
                slots: CompileSlots::of(64),
                compiling: 0,
                test_cores: 0,
                standing: Default::default(),
                cores: Allowance {
                    limit: 64,
                    committed: 0,
                },
                memory: Some(MemoryRoom {
                    available_bytes,
                    owed_bytes: 0,
                    total_bytes,
                }),
                memory_budget: None,
                disk: Some(DiskRoom {
                    free_bytes: 10_000 * GIB,
                    watermark_bytes: GIB,
                    reserved_bytes: 0,
                    inodes: None,
                }),
                disk_budget: None,
                reclaimable_memory_bytes: 0,
                alone: None,
                cell_room: None,
                provisioning: Vec::new(),
                holds: Vec::new(),
                closures: Vec::new(),
                transient_work: None,
            },
        );
    }
}

#[cfg(any(test, feature = "test-utils"))]
mod testing;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod loop_regressions;

#[cfg(test)]
mod dispatcher_properties;

#[cfg(test)]
mod handoff_tests;

#[cfg(any(test, feature = "test-utils"))]
impl Fleet {
    pub fn execution_meta_for_test(&self) -> cairn_common::executor_protocol::CellExecutionMeta {
        cairn_common::executor_protocol::CellExecutionMeta {
            stop: None,
            ..resource_profiles::oom_killed_for_test(0, None, 0, 1)
        }
    }
}

#[cfg(test)]
use cairn_fleet::residency_store::PredictedJobHome;

#[cfg(test)]
use cairn_fleet::execution_lifetime::LinkBoundResponse;

#[cfg(test)]
use cairn_fleet::execution_lifetime::RESIDENCY_RESPONSE_FLOOR_MS;

#[cfg(test)]
use cairn_fleet::placement_record::RECENT_PLACEMENT_DECISIONS;

use cairn_fleet::placement_dispatch::Placement;

use cairn_fleet::preparation::ActivePlacementPolicy;

struct PendingExactScratchProbe {
    executor_id: String,
    generation: u64,
    scratch_id: String,
    waiter: oneshot::Sender<Result<Vec<String>, String>>,
}

impl Fleet {
    pub(crate) async fn probe_exact_scratch(
        &self,
        executor_id: &str,
        device_id: &str,
        scratch_id: &str,
    ) -> Result<Vec<String>, String> {
        let (generation, sender) = {
            let connections = self.lock_connections();
            let entry = connections
                .get(executor_id)
                .ok_or("reconnect the executor and file again")?;
            if entry.identity.device_id != device_id {
                return Err(
                    "the executor changed devices; resolve its identity and file again".into(),
                );
            }
            (entry.generation, entry.sender.clone())
        };
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (waiter, rx) = oneshot::channel();
        self.pending_exact_scratch
            .lock()
            .unwrap()
            .retain(|_, probe| !probe.waiter.is_closed());
        self.pending_exact_scratch.lock().unwrap().insert(
            correlation_id.clone(),
            PendingExactScratchProbe {
                executor_id: executor_id.into(),
                generation,
                scratch_id: scratch_id.into(),
                waiter,
            },
        );
        let sent = sender.send(ExecutorMessage::ExactScratchProbe {
            correlation_id: correlation_id.clone(),
            executor_id: executor_id.into(),
            generation,
            scratch_id: scratch_id.into(),
        });
        let result = if sent.is_ok() {
            // WHY: the executor compares the scratch with its synced head, which reads every file
            // changed since its last snapshot.
            tokio::time::timeout(std::time::Duration::from_secs(30), rx)
                .await
                .ok()
                .and_then(Result::ok)
                .ok_or_else(|| {
                    "the executor did not answer; check its connection and file again".to_string()
                })
                .and_then(|result| result)
        } else {
            Err("the executor disconnected; reconnect it and file again".into())
        };
        self.pending_exact_scratch
            .lock()
            .unwrap()
            .remove(&correlation_id);
        result
    }
}
