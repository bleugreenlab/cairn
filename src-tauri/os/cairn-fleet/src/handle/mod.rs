mod assignments;
#[cfg(any(test, feature = "test-utils"))]
mod check_adoptions;
mod colocated;
mod dispatch;
mod drain_projection;
mod health;
mod leases;
mod listener;
mod models;
mod publishers;
#[cfg(any(test, feature = "test-utils"))]
mod queue_testing;
mod relay_authority;
mod requirements;
mod residency_routes;
mod selection;
#[cfg(any(test, feature = "test-utils"))]
mod testing;

#[cfg(any(test, feature = "test-utils"))]
pub use assignments::{AssignmentsFleetExt, AssignmentsFleetInternal2};
pub use assignments::{AssignmentsFleetInternal, RequestedSeatGuard};
#[cfg(any(test, feature = "test-utils"))]
pub use check_adoptions::CheckAdoptionsFleetInternal;
pub use colocated::ColocatedFleetExt;
use dispatch::EntryDropGuard;
pub use dispatch::{scrub_cell_outcome, DispatchFleetExt, DispatchFleetInternal, RunBatchHold};
pub use drain_projection::{DrainProjectionFleetExt, DrainProjectionFleetInternal};
pub use health::{HealthFleetExt, HealthFleetExt2, HealthFleetInternal, HealthFleetInternal2};
pub use leases::{
    record_lease_transition, LeasesFleetExt, LeasesFleetExt2, LeasesFleetExt3, LeasesFleetInternal,
    LeasesFleetInternal2, LeasesFleetInternal3,
};
pub use listener::{ListenerFleetExt, ListenerFleetInternal};
pub use models::{ModelsFleetExt, ModelsFleetInternal};
pub use publishers::{PublishersFleetExt, PublishersFleetInternal};
#[cfg(any(test, feature = "test-utils"))]
pub use queue_testing::QueueTestingFleetExt;
pub use relay_authority::{RelayAuthorityFleetExt, RelayAuthorityFleetInternal};
pub use requirements::RequirementsFleetInternal;
#[cfg(any(test, feature = "test-utils"))]
pub use residency_routes::residency_placement_request_for_test;
pub use residency_routes::{
    current_caller, Reattached, ResidencyRoutesFleetExt, ResidencyRoutesFleetInternal,
    ResidencyRoutesFleetInternal2, CALLER_JOB,
};
pub use selection::{PlacementStall, SelectionFleetExt, SelectionFleetInternal};
#[cfg(any(test, feature = "test-utils"))]
pub use testing::{
    TestingFleetExt, TestingFleetInternal, TestingFleetInternal2, TestsFleetInternal,
};

use crate::callback_sink::check_index_from_stream_id;
use crate::coalescing::CoalescedWaitError;
#[cfg(any(test, feature = "test-utils"))]
use crate::connection::ExecutorConnectionState;
use crate::connection::{
    executor_public_name, matches_selector, selected_executor, ConnectionsGuard, SelectedExecutor,
};
use crate::enrollment::{LinkStallCause, StalledLinkAbandonment};
use crate::execution_lifetime::{selected_link_dispatch_error, withdraw_claim};
use crate::node_scratch::NodeScratchEvent;
use crate::placement_dispatch::{OfferAnswer, Placement};
use crate::placement_record::executor_unavailable;
use crate::preparation::{runs_project_setup, ActivePlacementPolicy};
use crate::reservation_plan::ReservationPlan;
use crate::runtime::{FleetRuntime, ObservedPublication};
use crate::{
    coalescing, load, occupancy, output_guard, purpose, queue, rollout, seat, service_placement,
    RequestIdentity,
};
#[cfg(any(test, feature = "test-utils"))]
use crate::{dispatcher, link_clock, resource_profiles};
#[cfg(any(test, feature = "test-utils"))]
use crate::{enrollment::ExecutorHello, unix_time_ms};
use cairn_common::executor_protocol::{
    executor_names_match, CellOutcome, CellRequest, CellUnavailableReason, ExecutorSelector,
    ObjectTransferCoordinate, PlacementDecision, PlacementOutcome, PlacementRejection,
    PublishIsolationEvidence, RemoteConnectionTransition, RepositoryLocator,
    ResidencyAcquireRequest, ResidencyFailureKind, ResidencyHolder, ResidencyOperation,
    ResidencyResult, ResidencyRuntimeConfig, EXECUTOR_PROGRESS_FRESHNESS_MS, LOCAL_EXECUTOR_NAME,
    RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_common::wire_vocabulary::CellAdmissionKind;
#[cfg(any(test, feature = "test-utils"))]
use cairn_common::{
    executor_protocol::{ExecutorMessage, MutationPolicy, PlacementWorkClass},
    wire_vocabulary::CellPriority,
};
use cairn_config::fleet::{FleetConfig, MachineRole, COLOCATED_EXECUTOR_ID};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::mpsc;

type Fleet = crate::Fleet<()>;
type CheckConsumerGuard = crate::check_adoptions::CheckConsumerGuard<()>;

pub fn default_operator_executor(fleet: &Fleet) -> Result<String, String> {
    if fleet.without_colocated_executor() {
        return Err(format!(
            "{} Name the machine with `executor`.",
            fleet.colocated_executor_off_refusal()
        ));
    }
    Ok(desktop_executor().to_string())
}

pub const fn desktop_executor() -> &'static str {
    COLOCATED_EXECUTOR_ID
}

#[doc(hidden)]
pub type CoalescedSubscriber = coalescing::CoalescedSubscriber<CoalescedDelivery>;

#[doc(hidden)]
pub type PublicationCoordination = coalescing::PublicationCoordination<CheckConsumerGuard>;

#[doc(hidden)]
pub type CoalescedDelivery = coalescing::CoalescedDelivery<()>;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct KnownMachinePlatform {
    pub executor_id: String,
    pub name: String,
    pub os: String,
    pub arch: String,
    pub toolchains: Option<Vec<String>>,
    pub role: MachineRole,
    pub publish_isolation: Option<PublishIsolationEvidence>,
    pub effective_isolation: Option<crate::publishers::EffectivePublishIsolation>,
    pub publish_kinds: Vec<cairn_common::executor_protocol::PublicationKind>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn register_check_publications_for_test(
    db: &cairn_core_base::storage::LocalDb,
    project_id: String,
    publications: Vec<(String, String)>,
) -> Result<(), String> {
    register_manual_check_publications(db, project_id, publications).await
}

async fn register_manual_check_publications(
    db: &cairn_core_base::storage::LocalDb,
    project_id: String,
    publications: Vec<(String, String)>,
) -> Result<(), String> {
    let outcome = cairn_db::storage::check_request_payloads::outcome("check_requests");
    let sql = format!(
        "UPDATE check_requests SET publication_id=?3
         WHERE project_id=?1 AND id=?2
           AND observation_id IS NULL AND {outcome} IS NULL"
    );
    db.write(move |conn| {
        let project_id = project_id.clone();
        let publications = publications.clone();
        let sql = sql.clone();
        Box::pin(async move {
            for (handle, publication_id) in publications {
                let changed = cairn_db::storage::check_request_writes::check_request_change_conn(
                    conn,
                    &sql,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "application")]
pub enum DrainApplication {
    Published,
    Applied,
    HeldWithoutMachine { reason: String },
}

#[doc(hidden)]
pub struct FleetHooks<'a>(pub &'a Fleet);

impl std::ops::Deref for FleetHooks<'_> {
    type Target = Fleet;

    fn deref(&self) -> &Fleet {
        self.0
    }
}

pub type DeferredResultAck = crate::check_adoptions::DeferredResultAck<()>;

pub trait CoreFleetInternal {
    fn with_publication_observer(self, observer: fn(&str, &ObservedPublication)) -> Self;
    fn with_facts_observer(self, observer: fn(crate::host::FleetFactsChange<'_>)) -> Self;
}

impl CoreFleetInternal for Fleet {
    fn with_publication_observer(self, observer: fn(&str, &ObservedPublication)) -> Self {
        self.install_publication_observer(observer);
        self
    }

    fn with_facts_observer(self, observer: fn(crate::host::FleetFactsChange<'_>)) -> Self {
        self.install_facts_observer(observer);
        self
    }
}

#[doc(hidden)]
pub trait CoreFleetInternal2 {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const NOW: u64 = 1_000_000_000;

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
                isolated_bucket_projections: false,
                memory_limited_cargo_jobs: false,
                external_program_residents: false,
                node: None,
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
                command_cgroups: None,
            },
            current_load: 0,
            node_scratches: Vec::new(),
            observed_at_unix_ms: unix_time_ms(),
            liveness_observed_at_unix_ms: None,
            facts_stale_refresh_blocked: None,
            last_refresh: None,
        };
        let hello = ExecutorHello::simulated(advertisement);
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
