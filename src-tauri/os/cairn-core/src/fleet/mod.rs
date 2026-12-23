#[cfg(test)]
use cairn_fleet::eligibility::ENVIRONMENT_LEASE_GRACE_MS;
use cairn_fleet::placement_record::executor_unavailable;
#[cfg(test)]
use cairn_fleet::placement_record::placement_decision;
pub mod absence;
mod assignments;
pub use cairn_fleet::placement_dispatch::ParkedRequest;
#[cfg(test)]
mod check_adoptions;
pub(crate) use cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY;
pub(crate) type CheckConsumerGuard = cairn_fleet::check_adoptions::CheckConsumerGuard<()>;
use cairn_fleet::coalescing;
pub(crate) use cairn_fleet::operator_adoptions::OperatorActRecovery;
pub use cairn_fleet::operator_adoptions::OperatorActStanding;
pub mod containment_gate;

#[cfg(test)]
use cairn_fleet::counters;
use cairn_fleet::dispatcher;
mod drain_projection;
pub mod executor_hosts;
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
mod run_batch_adapter;
use cairn_fleet::occupancy;
pub use run_batch_adapter::submit_run_batch;
pub(crate) mod operator_act;
use cairn_fleet::output_guard;
pub mod placement_default;
#[cfg(test)]
use cairn_fleet::placement_facts;
#[cfg(test)]
use cairn_fleet::placement_facts::unresolved_rationale;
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
#[cfg(test)]
use cairn_common::executor_protocol::PublishIsolationVerdict;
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
    PlacementOutcome, PlacementRejection, PlacementRejectionReason, ProcessBatchItem,
    RemoteConnectionTransition, RepositoryLocator, ResidencyAcquireRequest, ResidencyFailureKind,
    ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult, ResidencyRuntimeConfig,
    EXECUTOR_PROGRESS_FRESHNESS_MS, LOCAL_EXECUTOR_NAME, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
#[cfg(test)]
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellAdmissionKind;
use cairn_fleet::connection::{executor_public_name, ConnectionsGuard, ExecutorConnectionState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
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

pub(crate) use cairn_fleet::candidate_survey::UnplaceableReason;
pub(crate) use selection::PlacementStall;

#[cfg(test)]
use cairn_fleet::callback_sink::{BatchLink, RunnerContextExecutorBinding};
use cairn_fleet::callback_sink::{RunnerCallbackContext, RunnerContextEntry};
use cairn_fleet::candidate::HostedWork;
#[cfg(test)]
use cairn_fleet::candidate_survey::no_matching_executor_diagnostic;
#[cfg(test)]
use cairn_fleet::candidate_survey::survey_candidates;
use cairn_fleet::connection::{candidate_rejection, selected_executor, SelectedExecutor};
use cairn_fleet::connection::{matches_selector, selector_shortfall};
#[cfg(test)]
use cairn_fleet::eligibility::matches_sandbox_capability;
use cairn_fleet::eligibility::PlacementScope;
use cairn_fleet::eligibility::SelectorShortfall;
#[cfg(test)]
use cairn_fleet::eligibility::{
    account_from_journal, placement_rejection_line, PLACEMENT_REJECTION_REPORT_INTERVAL,
};
#[cfg(test)]
use cairn_fleet::eligibility::{containment_deficiency, nested_sandbox_fit, NestedSandboxFit};
#[cfg(test)]
use cairn_fleet::eligibility::{waits_on_machine, PlacementRejectionLog};
#[cfg(test)]
use cairn_fleet::execution_lifetime::outcome_matches;
#[cfg(test)]
use cairn_fleet::execution_lifetime::residency_queue_entry_id;
use cairn_fleet::execution_lifetime::CellStanding;
#[cfg(test)]
use cairn_fleet::execution_lifetime::ExecutedRequest;
#[cfg(test)]
use cairn_fleet::execution_lifetime::PlacementStop;
#[cfg(test)]
use cairn_fleet::execution_lifetime::RequestReport;
#[cfg(test)]
use cairn_fleet::execution_lifetime::WithdrawalCause;
use cairn_fleet::execution_lifetime::{selected_link_dispatch_error, withdraw_claim};
pub use cairn_fleet::health_snapshot::evidence_context;
#[cfg(test)]
use cairn_fleet::preparation::batch_runs_javascript;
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
use cairn_fleet::rollout_evidence::EXECUTOR_LINK_STALE_AFTER_MS;
#[cfg(test)]
use cairn_fleet::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
#[cfg(test)]
use cairn_fleet::{coalescing::restamp_outcome, preparation::with_cell_client_env};
pub use coalescing::CancelOutcome;
#[cfg(test)]
use dispatch::scrub_cell_outcome;
use dispatch::EntryDropGuard;
pub(crate) use dispatch::RunBatchHold;
#[cfg(test)]
use health::executor_link_status;
pub use listener::{
    ExecutorDisconnectOrigin, ExecutorHello, LinkRemediation, LinkStallBounds, LinkStallCause,
    ListenerRotationControl, ListenerRotationPendingMachine, ListenerRotationStatus,
    StalledLinkAbandonment,
};
pub use purpose::default_wait_horizon_unix_ms;
pub use purpose::BlockedQuestion;
#[cfg(test)]
pub(crate) use residency_routes::residency_placement_request_for_test;
#[cfg(test)]
use run_batch_adapter::serialize_process_batch;
#[cfg(test)]
use selection::pipe_health_rejection;

#[cfg(test)]
use cairn_common::executor_protocol::{
    CellExecutionMeta, ClaimedAttemptAccount, ExecutingCellRequest, ExecutorHealthStatus,
    ExecutorListenerAdvertisement, PersistentCellLifecycle, ProcessBatchExecution,
    ProjectCapability, RemoteAttachAttempt, ResidentProcessEventKind, RunnerCallback,
    RunnerCallbackResult,
};
#[cfg(test)]
use cairn_config::fleet::PlacementStance;
#[cfg(test)]
use cairn_fleet::connection::kernel_kills_for_memory;
#[cfg(test)]
use cairn_fleet::execution_lifetime::residency_core_failure;
#[cfg(test)]
use cairn_fleet::rollout_evidence::TELEMETRY_STALL_BOUNCE_SPACING_MS;
#[cfg(test)]
#[cfg(test)]
use purpose::PurposeGate;

use cairn_fleet::callback_sink::check_index_from_stream_id;

use cairn_fleet::RequestIdentity;

#[cfg(test)]
use cairn_fleet::execution_lifetime::{PendingDrainResult, PendingLifetimeResult};

use cairn_domain::CheckResultIdentity;
#[cfg(test)]
use coalescing::{CoalescingKey, PlacementDemand};

type CoalescedSubscriber = coalescing::CoalescedSubscriber<CoalescedDelivery>;

use cairn_fleet::placement_state::CheckDispatchPhase;
#[cfg(test)]
use cairn_fleet::placement_state::CheckPlacementCandidate;
#[cfg(test)]
use cairn_fleet::placement_state::{CheckCandidateStatus, PinnedPlacement};
#[cfg(test)]
use cairn_fleet::placement_state::{CheckDispatchDecline, CheckPlacementAccount};

pub(crate) type PublicationCoordination = coalescing::PublicationCoordination<CheckConsumerGuard>;
pub(crate) type PublicationRole = coalescing::PublicationRole<CheckConsumerGuard>;

pub(crate) type CoalescedCellOutcome = coalescing::CoalescedCellOutcome<()>;
pub(crate) type CoalescedDelivery = coalescing::CoalescedDelivery<()>;
pub(crate) use coalescing::CoalescedWaitError;

use cairn_fleet::execution_lifetime::{CancelCause, CellAccount};

#[cfg(test)]
pub(crate) use cairn_fleet::check_recovery::AdoptionOwner;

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

pub use cairn_fleet::model_room::{build_presence, BuildPresence};
pub(crate) use cairn_fleet::node_scratch::NodeScratchEvent;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "application")]
pub enum DrainApplication {
    Published,
    Applied,
    HeldWithoutMachine { reason: String },
}

pub(crate) use cairn_fleet::purpose::PURPOSE_OWES_DEATH;

pub use cairn_fleet::runtime::ExecutorEnrollmentGate;

pub type Fleet = cairn_fleet::Fleet<()>;

#[cfg(test)]
pub(crate) fn open_test_fleet() -> Fleet {
    Arc::new(FleetRuntime::default().open_admission_for_test())
}

pub(crate) struct FleetHooks<'a>(pub(crate) &'a Fleet);

impl std::ops::Deref for FleetHooks<'_> {
    type Target = Fleet;

    fn deref(&self) -> &Fleet {
        self.0
    }
}

pub type DeferredResultAck = cairn_fleet::check_adoptions::DeferredResultAck<()>;

use cairn_fleet::placement_dispatch::OfferAnswer;

pub use cairn_fleet::runtime::ObservedPublication;

pub(crate) trait CoreFleetInternal {
    fn with_publication_observer(self, observer: fn(&str, &ObservedPublication)) -> Self;
    fn with_facts_observer(self, observer: fn(cairn_fleet::host::FleetFactsChange<'_>)) -> Self;
}

impl CoreFleetInternal for Fleet {
    fn with_publication_observer(self, observer: fn(&str, &ObservedPublication)) -> Self {
        self.install_publication_observer(observer);
        self
    }

    fn with_facts_observer(self, observer: fn(cairn_fleet::host::FleetFactsChange<'_>)) -> Self {
        self.install_facts_observer(observer);
        self
    }
}

pub(crate) trait CoreFleetInternal2 {
    #[track_caller]
    fn lock_connections(&self) -> ConnectionsGuard<'_>;
    fn advance_self_update_rollout(
        &self,
        now_unix_ms: u64,
        persist: impl FnOnce(&[rollout::SelfUpdateDrain]) -> Result<(), String>,
    ) -> Result<Vec<rollout::OwnerNotice>, String>;
}

impl CoreFleetInternal2 for Fleet {
    #[track_caller]
    fn lock_connections(&self) -> ConnectionsGuard<'_> {
        self.connections.lock()
    }

    fn advance_self_update_rollout(
        &self,
        now_unix_ms: u64,
        persist: impl FnOnce(&[rollout::SelfUpdateDrain]) -> Result<(), String>,
    ) -> Result<Vec<rollout::OwnerNotice>, String> {
        self.as_ref().advance_self_update_rollout(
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

use cairn_fleet::rollout_runtime::rollout_candidate;

use cairn_fleet::runner_events;
use cairn_fleet::runtime::FleetRuntime;
use cairn_fleet::unix_time_ms;

#[cfg(test)]
const NOW: u64 = 1_000_000_000;

#[cfg(test)]
mod publication_gate_tests {
    use super::*;

    #[tokio::test]
    async fn an_observed_upload_lives_until_its_result_is_acknowledged_or_lost() {
        let fleet = crate::fleet::open_test_fleet();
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
        assert!(fleet.observed_publication("no-result").is_none());

        fleet.observe_result_upload("offline", "attempt", None);
        fleet.send_result_ack("disconnected", "offline", "attempt");
        assert!(fleet.observed_publication("offline").is_none());

        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        fleet.observe_result_upload("colocated", "attempt", None);
        fleet.send_result_ack(super::COLOCATED_EXECUTOR_ID, "colocated", "attempt");
        assert!(fleet.observed_publication("colocated").is_none());
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub trait CoreFleetExt {
    fn announce_room_for_test(&self, id: &str, generation: u64);
    fn attach_announced_executor(
        &self,
        sender: tokio::sync::mpsc::UnboundedSender<
            cairn_common::executor_protocol::ExecutorMessage,
        >,
    ) -> u64;
    fn attach_reported_remote_for_test(
        &self,
        id: &str,
        project: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>;
    fn attach_reported_remote_on_os_for_test(
        &self,
        id: &str,
        project: &str,
        os: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>;
    fn announce_room_with_memory_for_test(
        &self,
        id: &str,
        generation: u64,
        memory: Option<(u64, u64)>,
    );
}

#[cfg(any(test, feature = "test-utils"))]
impl CoreFleetExt for Fleet {
    fn announce_room_for_test(&self, id: &str, generation: u64) {
        self.announce_room_with_memory_for_test(id, generation, None);
    }

    fn attach_announced_executor(
        &self,
        sender: tokio::sync::mpsc::UnboundedSender<
            cairn_common::executor_protocol::ExecutorMessage,
        >,
    ) -> u64 {
        let generation = self.attach_executor(sender);
        self.announce_room_for_test(COLOCATED_EXECUTOR_ID, generation);
        generation
    }

    fn attach_reported_remote_for_test(
        &self,
        id: &str,
        project: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>
    {
        self.attach_reported_remote_on_os_for_test(id, project, std::env::consts::OS)
    }

    fn attach_reported_remote_on_os_for_test(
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

    fn announce_room_with_memory_for_test(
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
mod handoff_tests;

#[cfg(any(test, feature = "test-utils"))]
pub trait CoreFleetExt2 {
    fn execution_meta_for_test(&self) -> cairn_common::executor_protocol::CellExecutionMeta;
}

#[cfg(any(test, feature = "test-utils"))]
impl CoreFleetExt2 for Fleet {
    fn execution_meta_for_test(&self) -> cairn_common::executor_protocol::CellExecutionMeta {
        cairn_common::executor_protocol::CellExecutionMeta {
            stop: None,
            ..resource_profiles::oom_killed_for_test(0, None, 0, 1)
        }
    }
}

#[cfg(test)]
use cairn_fleet::residency_store::PredictedJobHome;

#[cfg(test)]
use cairn_fleet::placement_record::RECENT_PLACEMENT_DECISIONS;

use cairn_fleet::placement_dispatch::Placement;

use cairn_fleet::preparation::ActivePlacementPolicy;

#[cfg(any(test, feature = "test-utils"))]
pub use assignments::AssignmentsFleetExt;
pub(crate) use assignments::AssignmentsFleetInternal;
#[cfg(test)]
pub(crate) use assignments::AssignmentsFleetInternal2;
#[cfg(test)]
pub(crate) use check_adoptions::CheckAdoptionsFleetInternal;
pub use colocated::ColocatedFleetExt;
pub use dispatch::DispatchFleetExt;
pub(crate) use dispatch::DispatchFleetInternal;
pub use drain_projection::DrainProjectionFleetExt;
pub(crate) use drain_projection::DrainProjectionFleetInternal;
#[cfg(test)]
pub(crate) use executor_hosts::ExecutorHostsFleetInternal;
pub use health::HealthFleetExt;
pub use health::HealthFleetExt2;
#[cfg(test)]
pub(crate) use health::HealthFleetInternal;
pub(crate) use health::HealthFleetInternal2;
pub use leases::LeasesFleetExt;
pub use leases::LeasesFleetExt2;
pub use leases::LeasesFleetExt3;
#[cfg(test)]
pub(crate) use leases::LeasesFleetInternal;
#[cfg(test)]
pub(crate) use leases::LeasesFleetInternal2;
#[cfg(test)]
pub(crate) use leases::LeasesFleetInternal3;
pub use listener::ListenerFleetExt;
pub(crate) use management::ManagementFleetInternal;
pub(crate) use merge_queue_readiness::MergeQueueReadinessFleetInternal;
#[cfg(test)]
pub(crate) use merge_queue_readiness::MergeQueueReadinessFleetInternal2;
pub use models::ModelsFleetExt;
pub(crate) use models::ModelsFleetInternal;
pub use operator_act::OperatorActFleetExt;
pub(crate) use operator_act::OperatorActFleetInternal;
pub use publishers::PublishersFleetExt;
pub(crate) use publishers::PublishersFleetInternal;
pub(crate) use purpose::PurposeFleetInternal2;
#[cfg(any(test, feature = "test-utils"))]
pub use queue_testing::QueueTestingFleetExt;
pub use relay_authority::RelayAuthorityFleetExt;
pub(crate) use relay_authority::RelayAuthorityFleetInternal;
pub(crate) use requirements::RequirementsFleetInternal;
pub use residency_routes::ResidencyRoutesFleetExt;
pub(crate) use residency_routes::ResidencyRoutesFleetInternal;
pub(crate) use residency_routes::ResidencyRoutesFleetInternal2;
pub use selection::SelectionFleetExt;
pub(crate) use selection::SelectionFleetInternal;
#[cfg(any(test, feature = "test-utils"))]
pub use testing::TestingFleetExt;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) use testing::TestingFleetInternal;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) use testing::TestingFleetInternal2;
#[cfg(test)]
pub(crate) use tests::TestsFleetInternal;
