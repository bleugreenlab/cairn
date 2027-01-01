pub(crate) mod check_adoptions;
pub(crate) mod containment_gate;
pub(crate) mod handoff_tests;
pub(crate) mod initialization;
pub(crate) mod loop_regressions;
pub(crate) mod management;
pub(crate) mod models;
pub(crate) mod narrow_compile;
pub(crate) mod object_mirrors;
pub(crate) mod operator_act;
pub(crate) mod publication_gate_tests;
pub(crate) mod residency;
pub(crate) mod self_update;
pub(crate) mod tests;

pub(crate) use cairn_config::fleet::{
    FleetConfig, MachineRole, RemoteExecutorConfig, RemoteExecutorDeclaration, RemotePlatform,
    COLOCATED_EXECUTOR_ID,
};
pub(crate) use cairn_core::internal::fleet::*;
pub(crate) use cairn_fleet::enrollment::*;
pub(crate) use cairn_fleet::handle::*;
pub(crate) use cairn_fleet::Fleet;

type CoalescedCellOutcome = coalescing::CoalescedCellOutcome<()>;
type EntryDropGuard<'a> = cairn_fleet::execution_lifetime::EntryDropGuard<'a, ()>;
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CellOutcome, CellRequest, CellUnavailableReason,
    DeclineReason, ExecutionWarmth, ExecutorConfig, ExecutorHealthStatus, ExecutorMessage,
    ExecutorSelector, ExecutorSubstrateReport, ExecutorSubstrateState, FleetSnapshot,
    MachineModelResident, MachineSample, MutationPolicy, ObjectTransferCoordinate,
    PersistentCellState, PlacementMobility, PlacementOutcome, PlacementRejection,
    PlacementRejectionReason, PlacementWorkClass, ProcessBatch, ProcessBatchExecution,
    ProcessBatchItem, ProcessSandboxMode, RepositoryLocator, ResidencyAcquireRequest,
    ResidencyFailureKind, ResidencyHolder, ResidencyOperation, ResidencyResult,
    ResidencyRuntimeConfig, ResourceReservation, ResourceReservationSource, RunnerCallback,
    RunnerCallbackResult, SandboxCapabilityEvidence, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_config::fleet::PlacementStance;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_domain::CheckResultIdentity;
use cairn_fleet::callback_sink::{
    BatchLink, RunnerCallbackContext, RunnerContextEntry, RunnerContextExecutorBinding,
};
use cairn_fleet::candidate_survey::{survey_candidates, UnplaceableReason};
use cairn_fleet::check_recovery::AdoptionOwner;
use cairn_fleet::connection::{matches_selector, ExecutorConnectionState, SelectedExecutor};
use cairn_fleet::eligibility::{
    PlacementScope, ENVIRONMENT_LEASE_GRACE_MS, PLACEMENT_REJECTION_REPORT_INTERVAL,
};
use cairn_fleet::execution_lifetime::{
    residency_core_failure, residency_queue_entry_id, CancelCause, WithdrawalCause,
};
use cairn_fleet::placement_dispatch::Placement;
use cairn_fleet::placement_record::executor_unavailable;
use cairn_fleet::placement_state::{CheckCandidateStatus, CheckDispatchPhase, PinnedPlacement};
use cairn_fleet::preparation::ActivePlacementPolicy;
use cairn_fleet::reservation_plan::ReservationPlan;
use cairn_fleet::residency_store::{
    residency_placement_request, EnvironmentEviction, EvictionCause, HomePrices, ResidencyRoute,
};
use cairn_fleet::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
use cairn_fleet::rollout_runtime::rollout_candidate;
use cairn_fleet::{
    coalescing, host_memory, output_guard, queue, repair, resource_profiles, rollout, unix_time_ms,
    RequestIdentity,
};
use coalescing::{CancelOutcome, CoalescedWaitError, CoalescingKey, PlacementDemand};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
