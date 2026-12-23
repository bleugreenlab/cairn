use super::coalescing::CoalescingKey;
use super::health::unexplained_facts_frozen_ms;
use super::listener::{
    ExecutorDisconnectOrigin, LinkRemediation, LinkStallBounds, LinkStallCause,
    StalledLinkAbandonment,
};
use super::selection::pipe_health_assessment;
use super::{link_clock, Fleet, LeaderSettlement, RequestIdentity};
#[cfg(target_os = "macos")]
use cairn_common::executor_protocol::CommandResourceIdentity;
use cairn_common::executor_protocol::{
    CellExecutionMeta, CellOutcome, CellUnavailableReason, ExecutorMessage, ExecutorSubstrateState,
    EXECUTOR_LINK_STALL_REMEDIATION_MS,
};
use cairn_common::pipe_health::PipeFloorWork;
#[cfg(target_os = "macos")]
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use cairn_fleet::connection::judge_link;
use cairn_fleet::connection::link_silence_ms;
use cairn_fleet::connection::SelectedExecutor;
#[cfg(target_os = "macos")]
use cairn_fleet::execution_lifetime::PendingTreeAdoptionResult;
use cairn_fleet::execution_lifetime::{CellAccount, CellPlacement};
#[cfg(target_os = "macos")]
use cairn_fleet::resource_profiles;
use cairn_fleet::rollout_evidence::TELEMETRY_STALL_BOUNCE_SPACING_MS;
use cairn_fleet::unix_time_ms;
use std::sync::Arc;
#[cfg(target_os = "macos")]
use std::time::Duration;
#[cfg(target_os = "macos")]
use tokio::sync::oneshot;

#[cfg(target_os = "macos")]
pub(super) const TREE_ADOPTION_RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

impl Fleet {
    pub fn shut_down_colocated_generation(&self, generation: u64, reason: &str) -> bool {
        let target = self
            .lock_connections()
            .iter()
            .find(|(_, entry)| entry.colocated && entry.generation == generation)
            .map(|(executor_id, entry)| (executor_id.clone(), entry.sender.clone()));
        let Some((executor_id, sender)) = target else {
            return false;
        };
        let _ = sender.send(ExecutorMessage::Shutdown {
            reason: reason.into(),
        });
        self.disconnect_advertised_executor_with_origin(
            &executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
        )
    }

    pub(super) fn colocated_pipe_floor_refuses(
        &self,
        work: PipeFloorWork,
        now_unix_ms: u64,
    ) -> bool {
        self.lock_connections()
            .values()
            .find(|entry| entry.colocated)
            .is_some_and(|entry| !pipe_health_assessment(entry, now_unix_ms).admits_work(work))
    }

    pub fn executor_pipe_health(
        &self,
        executor_id: &str,
    ) -> Option<cairn_common::pipe_health::PipeHealthAssessment> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| pipe_health_assessment(entry, unix_time_ms()))
    }

    pub fn colocated_executor_protocol(
        &self,
    ) -> Option<(String, cairn_common::executor_protocol::PeerProtocol)> {
        self.lock_connections()
            .iter()
            .find(|(_, entry)| entry.colocated && !entry.sender.is_closed())
            .map(|(id, entry)| (id.clone(), entry.peer_protocol))
    }

    pub fn executor_generation(&self) -> Option<u64> {
        self.lock_connections()
            .values()
            .find(|entry| entry.colocated && !entry.sender.is_closed())
            .map(|entry| entry.generation)
    }

    pub fn connected_generation(&self, executor_id: &str) -> Option<u64> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.generation)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn link_sender_for_test(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<tokio::sync::mpsc::UnboundedSender<ExecutorMessage>> {
        self.lock_connections()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.sender.clone())
    }

    pub fn link_clock(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<Arc<link_clock::LinkClock>> {
        self.lock_connections()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.link_clock.clone())
    }

    pub fn peer_silence_ms(&self, executor_id: &str, now_unix_ms: u64) -> Option<u64> {
        self.lock_connections()
            .get(executor_id)
            .and_then(|entry| link_silence_ms(entry, now_unix_ms))
    }

    pub fn assess_colocated_link(
        &self,
        now_unix_ms: u64,
        bounds: LinkStallBounds,
    ) -> LinkRemediation {
        let observed = self
            .lock_connections()
            .values()
            .find(|entry| entry.colocated)
            .map(|entry| {
                (
                    entry.identity.executor_id.clone(),
                    entry.generation,
                    judge_link(entry, now_unix_ms, bounds.silence_ms),
                    entry
                        .link_clock
                        .reader_silence_ms(link_clock::monotonic_now_ns()),
                    unexplained_facts_frozen_ms(entry, link_clock::monotonic_now_ns()),
                )
            });
        let Some((executor_id, generation, judgement, pump_silence_ms, frozen_ms)) = observed
        else {
            return LinkRemediation::Healthy;
        };
        match judgement {
            link_clock::LinkJudgement::PeerSilent { silence_ms } => {
                return LinkRemediation::Bounce {
                    executor_id,
                    generation,
                    cause: LinkStallCause::Silence {
                        silence_ms,
                        pump_silence_ms,
                    },
                };
            }
            link_clock::LinkJudgement::JudgeAbsent { .. } => return LinkRemediation::Healthy,
            link_clock::LinkJudgement::Fresh => {}
        }
        match frozen_ms {
            Some(frozen_ms) if frozen_ms > bounds.telemetry_ms => LinkRemediation::Bounce {
                executor_id,
                generation,
                cause: LinkStallCause::TelemetryFrozen { frozen_ms },
            },
            _ => LinkRemediation::Healthy,
        }
    }

    pub fn managed_telemetry_stall_ms(
        &self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
    ) -> Option<u64> {
        let connections = self.lock_connections();
        let entry = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)?;
        if !matches!(
            judge_link(entry, now_unix_ms, EXECUTOR_LINK_STALL_REMEDIATION_MS),
            link_clock::LinkJudgement::Fresh
        ) {
            return None;
        }
        unexplained_facts_frozen_ms(entry, link_clock::monotonic_now_ns())
    }

    pub fn claim_telemetry_stall_bounce(&self, now_unix_ms: u64) -> bool {
        let mut last = self.last_telemetry_bounce_unix_ms.lock().unwrap();
        if *last != 0 && now_unix_ms.saturating_sub(*last) < TELEMETRY_STALL_BOUNCE_SPACING_MS {
            return false;
        }
        *last = now_unix_ms;
        true
    }

    pub fn abandon_stalled_colocated_link(
        &self,
        executor_id: &str,
        generation: u64,
        cause: LinkStallCause,
    ) -> StalledLinkAbandonment {
        if !self
            .lock_connections()
            .get(executor_id)
            .is_some_and(|entry| entry.generation == generation)
        {
            return StalledLinkAbandonment::default();
        }
        let abandoned_leaders: Vec<RequestIdentity> =
            self.queue.identities_on_generation(executor_id, generation);
        let last_known_state = self
            .colocated_substrate()
            .map(|evidence| evidence.state)
            .or_else(|| {
                self.lock_connections()
                    .get(executor_id)
                    .and_then(|entry| entry.snapshot.substrate_state.clone())
                    .map(|evidence| evidence.state)
            });
        self.declare_colocated_substrate(ExecutorSubstrateState::SupervisorRespawning);
        let disconnected = self.disconnect_advertised_executor_with_origin(
            executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
        );
        let abandoned_in_flight =
            self.abandon_in_flight_for_leaders(executor_id, generation, &abandoned_leaders);
        log::warn!(
            "abandoned stalled executor link executor_id={executor_id} generation={generation} \
             cause={cause} disconnected={disconnected} \
             abandoned_attempts={} abandoned_in_flight={abandoned_in_flight} \
             last_known_state={last_known_state:?}",
            abandoned_leaders.len(),
            cause = cause.describe(),
        );
        StalledLinkAbandonment {
            disconnected,
            abandoned_attempts: abandoned_leaders.len(),
            abandoned_in_flight,
            last_known_state,
        }
    }

    pub(super) fn abandon_in_flight_for_leaders(
        &self,
        executor_id: &str,
        generation: u64,
        leaders: &[RequestIdentity],
    ) -> usize {
        let settlement = LeaderSettlement::Settled {
            outcome: CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic: format!(
                    "executor {executor_id} (generation {generation}): the build environment \
                     was reset while this attempt was in flight; it is being restored and a \
                     retry runs normally"
                ),
            },
            account: CellAccount {
                left_running: None,
                cancel_cause: None,
                placement: Some(CellPlacement {
                    verdict_target: None,
                    executor_id: executor_id.to_string(),
                    generation,
                    name: self.executor_name_for_text(executor_id),
                    platform: self.executor_platform(executor_id),
                }),
            },
        };
        let mut resolved = 0;
        for leader in leaders {
            let led: Vec<CoalescingKey> = self
                .in_flight
                .lock()
                .unwrap()
                .by_key
                .keys()
                .filter(|key| &key.leader == leader)
                .cloned()
                .collect();
            for key in led {
                if self.complete_coalesced_for_leader(&key, settlement.clone()) {
                    resolved += 1;
                }
            }
        }
        resolved
    }

    pub fn managed_generation(&self, executor_id: &str, device_id: &str) -> Option<u64> {
        self.lock_connections()
            .get(executor_id)
            .filter(|entry| {
                !entry.colocated
                    && entry.identity.device_id == device_id
                    && !entry.sender.is_closed()
            })
            .map(|entry| entry.generation)
    }

    pub fn shutdown_advertised_executor(
        &self,
        executor_id: &str,
        device_id: &str,
        generation: u64,
        reason: impl Into<String>,
    ) -> bool {
        let sender = self
            .lock_connections()
            .get(executor_id)
            .filter(|entry| entry.generation == generation && entry.identity.device_id == device_id)
            .map(|entry| entry.sender.clone());
        let Some(sender) = sender else { return false };
        let _ = sender.send(ExecutorMessage::Shutdown {
            reason: reason.into(),
        });
        self.disconnect_advertised_executor_with_origin(
            executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
        );
        true
    }

    pub fn begin_runner_shutdown(&self) -> bool {
        self.runner_stop.begin(unix_time_ms());
        let target = self
            .lock_connections()
            .iter()
            .find(|(_, entry)| entry.colocated)
            .map(|(executor_id, entry)| {
                (executor_id.clone(), entry.generation, entry.sender.clone())
            });
        let Some((executor_id, generation, sender)) = target else {
            return false;
        };
        let _ = sender.send(ExecutorMessage::Shutdown {
            reason: "Cairn's runner is stopping or restarting".into(),
        });
        self.disconnect_advertised_executor_with_origin(
            &executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
        )
    }

    // WHY: the adoption API serves only the macOS rebuild consumer, the one Cairn-owned tree
    // outside every cell, so it compiles only where that consumer does.

    #[cfg(target_os = "macos")]
    pub(crate) fn colocated_generation(&self) -> Option<u64> {
        self.lock_connections()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(|entry| entry.generation)
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn colocated_adopted_keys(&self, label: &str) -> Vec<String> {
        self.lock_connections()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(|entry| {
                entry
                    .snapshot
                    .executing_requests
                    .iter()
                    .filter(|request| {
                        request
                            .adopted
                            .as_ref()
                            .is_some_and(|tree| tree.label == label)
                    })
                    .map(|request| request.request_id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    #[cfg(target_os = "macos")]
    pub(crate) async fn change_process_tree_adoption(
        &self,
        expected_generation: u64,
        change: cairn_common::executor_protocol::ProcessTreeAdoptionChange,
    ) -> Result<cairn_common::executor_protocol::ProcessTreeAdoptionOutcome, String> {
        let sender = self
            .lock_connections()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated && entry.generation == expected_generation)
            .map(|entry| entry.sender.clone())
            .ok_or_else(|| "local executor connection generation is stale".to_string())?;
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.pending_tree_adoption.lock().unwrap().insert(
            correlation_id.clone(),
            PendingTreeAdoptionResult {
                generation: expected_generation,
                waiter: tx,
            },
        );
        let sent = sender.send(ExecutorMessage::ProcessTreeAdoptionRequest {
            correlation_id: correlation_id.clone(),
            expected_generation,
            change,
        });
        let result = match sent {
            Err(_) => Err("local executor disconnected before the adoption was sent".into()),
            Ok(()) => match tokio::time::timeout(TREE_ADOPTION_RESPONSE_TIMEOUT, rx).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err("local executor dropped the adoption response".into()),
                Err(_) => Err("local executor did not answer the adoption; an executor older than adoption drops it".into()),
            },
        };
        self.pending_tree_adoption
            .lock()
            .unwrap()
            .remove(&correlation_id);
        result
    }

    #[cfg(target_os = "macos")]
    pub(super) fn colocated_profile(
        &self,
    ) -> Option<(SelectedExecutor, resource_profiles::ProfileContext)> {
        let selected = self
            .lock_connections()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(cairn_fleet::connection::selected_executor)?;
        let context = selected.profile_context();
        Some((selected, context))
    }

    #[cfg(target_os = "macos")]
    pub(crate) async fn colocated_release_build_reservation(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        identity: &CommandResourceIdentity,
    ) -> Option<cairn_common::executor_protocol::ResourceReservation> {
        let (selected, context) = self.colocated_profile()?;
        let class = cairn_common::executor_protocol::CellCommandClass::ReleaseBuild;
        let resolved = resource_profiles::resolve_reservation(
            db,
            Some(identity),
            &context,
            resource_profiles::cold_start_prior(class, &selected.capabilities),
            selected.capabilities.memory_budget_bytes,
            resource_profiles::DurationContext {
                class,
                warmth: cairn_common::executor_protocol::ExecutionWarmth::default(),
                now_unix_ms: unix_time_ms(),
            },
        )
        .await;
        Some(cairn_common::executor_protocol::ResourceReservation {
            concurrency_units: 0,
            ..resolved.reservation
        })
    }

    #[cfg(target_os = "macos")]
    pub(crate) async fn observe_adopted_release(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        identity: &CommandResourceIdentity,
        measured: &cairn_common::executor_protocol::AdoptedTreeMeasurement,
        succeeded: bool,
    ) {
        let Some((selected, context)) = self.colocated_profile() else {
            return;
        };
        resource_profiles::observe_completed(
            db,
            Some(identity),
            cairn_common::executor_protocol::CellCommandClass::ReleaseBuild,
            &context,
            &adopted_release_metadata(&selected, measured),
            match succeeded {
                true => resource_profiles::CompletionKind::Succeeded,
                false => resource_profiles::CompletionKind::Failed,
            },
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }
}

// WHY: compiled on every platform so new metadata fields cannot break only the macOS adoption path,
// whose caller is platform-gated.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(super) fn adopted_release_metadata(
    selected: &SelectedExecutor,
    measured: &cairn_common::executor_protocol::AdoptedTreeMeasurement,
) -> CellExecutionMeta {
    CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        executor_id: selected.executor_id.clone(),
        executor_device_id: selected.device_id.clone(),
        executor_connection_generation: selected.generation,
        cell_id: String::new(),
        cell_epoch: 0,
        started_at_unix_ms: measured.started_at_unix_ms,
        finished_at_unix_ms: measured.finished_at_unix_ms,
        duration_ms: Some(measured.duration_ms),
        peak_rss_bytes: measured.peak_rss_bytes,
        peak_physical_footprint_bytes: None,
        peak_process: measured.peak_process.clone(),
        disk_delta_bytes: None,
        measurement_quality: Some(measured.measurement_quality.clone()),
        warmth: None,
        cell_origin: None,
        checkout_commit: None,
        load_context: None,
        allocation: None,
        cpu: None,
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        toolchain_fingerprint: None,
        verdict_environment_hash: None,
        sandbox: None,
        containment: None,
        stop: None,
        test_phase: None,
        build_job_processes: None,
    }
}
