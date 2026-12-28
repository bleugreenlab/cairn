use crate::coalescing::{CoalescingKey, LeaderSettlement};
use crate::connection::{judge_link, link_silence_ms, SelectedExecutor};
use crate::eligibility::pipe_health_assessment;
use crate::enrollment::{ExecutorDisconnectOrigin, StalledLinkAbandonment};
use crate::enrollment::{LinkRemediation, LinkStallBounds, LinkStallCause};
#[cfg(target_os = "macos")]
use crate::execution_lifetime::PendingTreeAdoptionResult;
use crate::execution_lifetime::{CellAccount, CellPlacement};
#[cfg(target_os = "macos")]
use crate::resource_profiles;
use crate::rollout_evidence::{unexplained_facts_frozen_ms, TELEMETRY_STALL_BOUNCE_SPACING_MS};
use crate::runtime::FleetRuntime;
use crate::RequestIdentity;
use crate::{link_clock, unix_time_ms};
#[cfg(target_os = "macos")]
use cairn_common::executor_protocol::CommandResourceIdentity;
use cairn_common::executor_protocol::{
    CellExecutionMeta, ExecutorMessage, EXECUTOR_LINK_STALL_REMEDIATION_MS,
};
use cairn_common::executor_protocol::{CellOutcome, CellUnavailableReason, ExecutorSubstrateState};
use cairn_common::pipe_health::PipeFloorWork;
#[cfg(target_os = "macos")]
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::sync::Arc;
#[cfg(target_os = "macos")]
use std::time::Duration;
#[cfg(target_os = "macos")]
use tokio::sync::oneshot;

#[cfg(target_os = "macos")]
const TREE_ADOPTION_RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

impl<H> FleetRuntime<H> {
    pub fn colocated_pipe_floor_refuses(&self, work: PipeFloorWork, now_unix_ms: u64) -> bool {
        self.connections
            .lock()
            .values()
            .find(|entry| entry.colocated)
            .is_some_and(|entry| {
                !pipe_health_assessment(entry.health.host.pipe_health.as_ref(), now_unix_ms)
                    .admits_work(work)
            })
    }

    pub fn executor_pipe_health(
        &self,
        executor_id: &str,
    ) -> Option<cairn_common::pipe_health::PipeHealthAssessment> {
        self.connections.lock().get(executor_id).map(|entry| {
            pipe_health_assessment(entry.health.host.pipe_health.as_ref(), unix_time_ms())
        })
    }

    pub fn colocated_executor_protocol(
        &self,
    ) -> Option<(String, cairn_common::executor_protocol::PeerProtocol)> {
        self.connections
            .lock()
            .iter()
            .find(|(_, entry)| entry.colocated && !entry.sender.is_closed())
            .map(|(id, entry)| (id.clone(), entry.peer_protocol))
    }

    pub fn executor_generation(&self) -> Option<u64> {
        self.connections
            .lock()
            .values()
            .find(|entry| entry.colocated && !entry.sender.is_closed())
            .map(|entry| entry.generation)
    }

    pub fn connected_generation(&self, executor_id: &str) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .map(|entry| entry.generation)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn link_sender_for_test(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<tokio::sync::mpsc::UnboundedSender<ExecutorMessage>> {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.sender.clone())
    }

    pub fn link_clock(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<Arc<link_clock::LinkClock>> {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.link_clock.clone())
    }

    pub fn peer_silence_ms(&self, executor_id: &str, now_unix_ms: u64) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .and_then(|entry| link_silence_ms(entry, now_unix_ms))
    }

    pub fn assess_colocated_link(
        &self,
        now_unix_ms: u64,
        bounds: LinkStallBounds,
    ) -> LinkRemediation {
        let observed = self
            .connections
            .lock()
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
                    unexplained_facts_frozen_ms(
                        &entry.advertisement,
                        &entry.link_clock,
                        link_clock::monotonic_now_ns(),
                    ),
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
        let connections = self.connections.lock();
        let entry = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)?;
        if !matches!(
            judge_link(entry, now_unix_ms, EXECUTOR_LINK_STALL_REMEDIATION_MS),
            link_clock::LinkJudgement::Fresh
        ) {
            return None;
        }
        unexplained_facts_frozen_ms(
            &entry.advertisement,
            &entry.link_clock,
            link_clock::monotonic_now_ns(),
        )
    }

    pub fn claim_telemetry_stall_bounce(&self, now_unix_ms: u64) -> bool {
        let mut last = self.last_telemetry_bounce_unix_ms.lock().unwrap();
        if *last != 0 && now_unix_ms.saturating_sub(*last) < TELEMETRY_STALL_BOUNCE_SPACING_MS {
            return false;
        }
        *last = now_unix_ms;
        true
    }

    pub fn managed_generation(&self, executor_id: &str, device_id: &str) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| {
                !entry.colocated
                    && entry.identity.device_id == device_id
                    && !entry.sender.is_closed()
            })
            .map(|entry| entry.generation)
    }

    // WHY: the adoption API serves only the macOS rebuild consumer, the one Cairn-owned tree
    // outside every cell, so it compiles only where that consumer does.

    #[cfg(target_os = "macos")]
    pub fn colocated_generation(&self) -> Option<u64> {
        self.connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(|entry| entry.generation)
    }

    #[cfg(target_os = "macos")]
    pub fn colocated_adopted_keys(&self, label: &str) -> Vec<String> {
        self.connections
            .lock()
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
    pub async fn change_process_tree_adoption(
        &self,
        expected_generation: u64,
        change: cairn_common::executor_protocol::ProcessTreeAdoptionChange,
    ) -> Result<cairn_common::executor_protocol::ProcessTreeAdoptionOutcome, String> {
        let sender = self
            .connections
            .lock()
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
    pub fn colocated_profile(
        &self,
    ) -> Option<(SelectedExecutor, resource_profiles::ProfileContext)> {
        let selected = self
            .connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(crate::connection::selected_executor)?;
        let context = selected.profile_context();
        Some((selected, context))
    }

    #[cfg(target_os = "macos")]
    pub async fn colocated_release_build_reservation(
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
            resource_profiles::cold_start_prior(
                class,
                &crate::reservation_plan::PricingFacts::from(&selected.capabilities),
            ),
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
    pub async fn observe_adopted_release(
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
pub fn adopted_release_metadata(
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
        cgroup_memory_peak_bytes: None,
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
        checkout_settlement: None,
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn shut_down_colocated_generation_observed(
        self: &Arc<Self>,
        generation: u64,
        reason: &str,
        publisher_changed: impl FnOnce(&str),
    ) -> bool {
        let target = self
            .connections
            .lock()
            .iter()
            .find(|(_, entry)| entry.colocated && entry.generation == generation)
            .map(|(executor_id, entry)| (executor_id.clone(), entry.sender.clone()));
        let Some((executor_id, sender)) = target else {
            return false;
        };
        let _ = sender.send(ExecutorMessage::Shutdown {
            reason: reason.into(),
        });
        self.disconnect_executor_observed(
            &executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
            || publisher_changed(&executor_id),
        )
    }

    pub fn abandon_stalled_colocated_link_observed(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        cause: LinkStallCause,
        publisher_changed: impl FnOnce(&str),
    ) -> StalledLinkAbandonment {
        if !self
            .connections
            .lock()
            .get(executor_id)
            .is_some_and(|entry| entry.colocated && entry.generation == generation)
        {
            return StalledLinkAbandonment::default();
        }
        let abandoned_leaders: Vec<RequestIdentity> =
            self.queue.identities_on_generation(executor_id, generation);
        let last_known_state = self
            .colocated_substrate()
            .map(|evidence| evidence.state)
            .or_else(|| {
                self.connections
                    .lock()
                    .get(executor_id)
                    .and_then(|entry| entry.snapshot.substrate_state.clone())
                    .map(|evidence| evidence.state)
            });
        self.declare_colocated_substrate(ExecutorSubstrateState::SupervisorRespawning);
        let disconnected = self.disconnect_executor_observed(
            executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
            || publisher_changed(executor_id),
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

    pub fn shutdown_advertised_executor_observed(
        self: &Arc<Self>,
        executor_id: &str,
        device_id: &str,
        generation: u64,
        reason: impl Into<String>,
        publisher_changed: impl FnOnce(&str),
    ) -> bool {
        let sender = self
            .connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation && entry.identity.device_id == device_id)
            .map(|entry| entry.sender.clone());
        let Some(sender) = sender else { return false };
        let _ = sender.send(ExecutorMessage::Shutdown {
            reason: reason.into(),
        });
        self.disconnect_executor_observed(
            executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
            || publisher_changed(executor_id),
        );
        true
    }

    pub fn begin_runner_shutdown_observed(
        self: &Arc<Self>,
        publisher_changed: impl FnOnce(&str),
    ) -> bool {
        self.runner_stop.begin(unix_time_ms());
        let target = self
            .connections
            .lock()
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
        self.disconnect_executor_observed(
            &executor_id,
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated,
            || publisher_changed(&executor_id),
        )
    }

    fn abandon_in_flight_for_leaders(
        self: &Arc<Self>,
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
}

#[cfg(test)]
mod telemetry_stall_tests {
    use super::*;
    use crate::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
    use crate::testing::fleet_entry_at;
    use cairn_common::executor_protocol::{
        ExecutorHealthStatus, ExecutorSubstrateReport, LivenessRefreshBlocked,
        LivenessRefreshPhase, EXECUTOR_PROGRESS_FRESHNESS_MS,
        EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS, LIVENESS_REFRESH_BOUND_MS,
    };
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

    use crate::connection::{candidate_rejection, substrate_deadline_evidence};
    use crate::eligibility::PlacementScope;
    use crate::health_snapshot::executor_link_status;
    use crate::rollout_evidence::EXECUTOR_LINK_STALE_AFTER_MS;
    use crate::testing::spillable_request;
    use cairn_common::executor_protocol::{
        ExecutorSubstrateEvidence, ExecutorSubstrateState, PlacementRejectionReason,
    };

    fn live_link() -> (FleetRuntime<()>, u64) {
        let pool = FleetRuntime::default();
        let (id, mut entry) =
            fleet_entry_at(COLOCATED_EXECUTOR_ID, "linux", 0, &[], unix_time_ms());
        entry.snapshots_received = 1;
        let generation = entry.generation;
        pool.connections.lock().insert(id, entry);
        (pool, generation)
    }

    fn facts_last_measured(pool: &FleetRuntime<()>, age_ms: u64) {
        let mut connections = pool.connections.lock();
        let entry = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
        entry.last_progress_unix_ms = unix_time_ms();
        entry.advertisement.make_mut().liveness_observed_at_unix_ms =
            Some(unix_time_ms().saturating_sub(age_ms));
        entry.link_clock.stage_facts_recomputed(age_ms);
    }

    fn refresh_blocked_in(pool: &FleetRuntime<()>, phase: LivenessRefreshPhase) {
        let mut connections = pool.connections.lock();
        let entry = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
        let began = unix_time_ms().saturating_sub(LIVENESS_REFRESH_BOUND_MS);
        entry.advertisement.make_mut().facts_stale_refresh_blocked = Some(LivenessRefreshBlocked {
            phase,
            pass_started_unix_ms: began,
            phase_entered_unix_ms: began,
        });
    }

    #[test]
    fn a_fact_freeze_the_executor_explains_is_not_bounced() {
        let (pool, generation) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS * 10);
        refresh_blocked_in(&pool, LivenessRefreshPhase::Snapshot);

        assert_eq!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Healthy
        );
        assert_eq!(
            pool.managed_telemetry_stall_ms(COLOCATED_EXECUTOR_ID, generation, unix_time_ms()),
            None,
            "a machine that named its wedge has already done what the bounce exists to provoke"
        );
    }

    #[test]
    fn an_explained_freeze_is_still_reported_as_stale_telemetry() {
        let (pool, _) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS * 10);
        refresh_blocked_in(&pool, LivenessRefreshPhase::Snapshot);

        let health = pool.executor_health(unix_time_ms()).remove(0);
        assert!(health.telemetry_stale);
        assert_eq!(health.status, ExecutorHealthStatus::Online);
        assert_eq!(
            health
                .advertisement
                .facts_stale_refresh_blocked
                .map(|blocked| blocked.phase),
            Some(LivenessRefreshPhase::Snapshot),
            "the phase has to survive to the surface an operator reads"
        );
    }

    #[test]
    fn silence_outranks_an_explained_fact_freeze() {
        let (pool, _) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS * 10);
        refresh_blocked_in(&pool, LivenessRefreshPhase::Snapshot);

        assert!(matches!(
            pool.assess_colocated_link(
                unix_time_ms() + EXECUTOR_LINK_STALL_REMEDIATION_MS + 1,
                LinkStallBounds::default(),
            ),
            LinkRemediation::Bounce {
                cause: LinkStallCause::Silence { .. },
                ..
            }
        ));
    }

    #[test]
    fn silence_outranks_frozen_facts_when_both_are_past_their_bounds() {
        let (pool, _) = live_link();
        facts_last_measured(&pool, 0);

        assert!(matches!(
            pool.assess_colocated_link(
                unix_time_ms() + EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1,
                LinkStallBounds::default(),
            ),
            LinkRemediation::Bounce {
                cause: LinkStallCause::Silence { .. },
                ..
            }
        ));
    }

    #[test]
    fn a_link_that_publishes_no_recompute_stamp_is_never_bounced_for_it() {
        let (pool, _) = live_link();

        assert_eq!(
            pool.assess_colocated_link(
                unix_time_ms() + EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS * 10,
                LinkStallBounds {
                    silence_ms: u64::MAX,
                    ..LinkStallBounds::default()
                },
            ),
            LinkRemediation::Healthy
        );
    }

    #[test]
    fn a_silent_managed_link_reports_no_telemetry_stall() {
        let (pool, generation) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1);

        assert_eq!(
            pool.managed_telemetry_stall_ms(
                COLOCATED_EXECUTOR_ID,
                generation,
                unix_time_ms() + EXECUTOR_LINK_STALL_REMEDIATION_MS + 1,
            ),
            None
        );
    }

    #[test]
    fn a_superseded_generation_reports_no_telemetry_stall() {
        let (pool, generation) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1);

        assert_eq!(
            pool.managed_telemetry_stall_ms(COLOCATED_EXECUTOR_ID, generation + 1, unix_time_ms(),),
            None
        );
    }

    #[test]
    fn an_ingest_backlog_is_never_read_as_frozen_telemetry() {
        let (pool, generation) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1);
        let clock = pool.link_clock(COLOCATED_EXECUTOR_ID, generation).unwrap();
        clock.stage(0, 0);
        let waiting = clock.heartbeat_received();

        assert_eq!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Healthy
        );
        assert_eq!(
            pool.managed_telemetry_stall_ms(COLOCATED_EXECUTOR_ID, generation, unix_time_ms()),
            None
        );

        clock.heartbeat_applied(waiting);
        assert!(matches!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Bounce {
                cause: LinkStallCause::TelemetryFrozen { .. },
                ..
            }
        ));
    }

    #[test]
    fn a_suspended_runner_does_not_charge_its_sleep_to_colocated_facts() {
        let (pool, generation) = live_link();
        {
            let mut connections = pool.connections.lock();
            let entry = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
            entry.last_progress_unix_ms = unix_time_ms();
            entry.advertisement.make_mut().liveness_observed_at_unix_ms =
                Some(unix_time_ms().saturating_sub(900_000));
            entry.link_clock.stage_facts_recomputed(10_000);
        }

        assert_eq!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Healthy
        );
        let frozen = pool
            .managed_telemetry_stall_ms(COLOCATED_EXECUTOR_ID, generation, unix_time_ms())
            .expect("a link with a recompute stamp reports how long it has been frozen");
        assert!((10_000..15_000).contains(&frozen), "{frozen}");
        assert!(
            pool.executor_health(unix_time_ms())
                .remove(0)
                .telemetry_stale,
            "facts measured before a sleep are still old facts"
        );

        pool.link_clock(COLOCATED_EXECUTOR_ID, generation)
            .unwrap()
            .stage_facts_recomputed(EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1_000);
        assert!(matches!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Bounce {
                cause: LinkStallCause::TelemetryFrozen { frozen_ms },
                ..
            } if frozen_ms > EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS
        ));
    }

    #[test]
    fn only_a_beat_whose_recompute_stamp_moved_restarts_the_freeze() {
        let (pool, generation) = live_link();
        facts_last_measured(&pool, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1_000);
        let beat = |liveness_observed_at_unix_ms: Option<u64>| {
            let mut advertisement = pool
                .connections
                .lock()
                .get(COLOCATED_EXECUTOR_ID)
                .unwrap()
                .advertisement
                .as_ref()
                .clone();
            advertisement.observed_at_unix_ms = unix_time_ms();
            advertisement.liveness_observed_at_unix_ms = liveness_observed_at_unix_ms;
            assert!(pool
                .update_advertisement_and_health(
                    COLOCATED_EXECUTOR_ID,
                    generation,
                    advertisement,
                    ExecutorSubstrateReport::default(),
                    None,
                    None,
                )
                .is_some());
        };
        let stamp = pool
            .connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .unwrap()
            .advertisement
            .liveness_observed_at_unix_ms;

        beat(stamp);
        assert!(matches!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Bounce {
                cause: LinkStallCause::TelemetryFrozen { .. },
                ..
            }
        ));

        beat(Some(unix_time_ms()));
        assert_eq!(
            pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
            LinkRemediation::Healthy
        );
    }

    #[test]
    fn telemetry_bounces_are_taken_one_machine_at_a_time() {
        let pool = FleetRuntime::<()>::default();
        let now = unix_time_ms();

        assert!(pool.claim_telemetry_stall_bounce(now));
        assert!(!pool.claim_telemetry_stall_bounce(now));
        assert!(!pool.claim_telemetry_stall_bounce(now + TELEMETRY_STALL_BOUNCE_SPACING_MS - 1));
        assert!(pool.claim_telemetry_stall_bounce(now + TELEMETRY_STALL_BOUNCE_SPACING_MS));
    }

    #[test]
    fn stall_bounds_stay_ordered_against_the_health_verdicts_they_follow() {
        let bounds = LinkStallBounds::default();
        assert!(bounds.telemetry_ms > bounds.silence_ms);
        assert!(bounds.telemetry_ms > EXECUTOR_TELEMETRY_STALE_AFTER_MS);
        assert!(bounds.silence_ms > EXECUTOR_PROGRESS_FRESHNESS_MS);
        assert!(
            TELEMETRY_STALL_BOUNCE_SPACING_MS < bounds.telemetry_ms,
            "pacing must not outlast the condition it paces"
        );
    }

    #[test]
    fn connected_stalled_is_observable_well_before_remediation_fires() {
        let (pool, generation) = live_link();
        let stalled_at = unix_time_ms() + EXECUTOR_PROGRESS_FRESHNESS_MS + 1;

        assert_eq!(
            substrate_deadline_evidence(
                stalled_at,
                pool.connections
                    .lock()
                    .get(COLOCATED_EXECUTOR_ID)
                    .unwrap()
                    .last_progress_unix_ms,
                ExecutorSubstrateEvidence::without_queue(
                    ExecutorSubstrateState::ExecutionRunning,
                    stalled_at,
                    stalled_at,
                ),
            )
            .state,
            ExecutorSubstrateState::ConnectedStalled
        );
        assert_eq!(
            pool.assess_colocated_link(stalled_at, LinkStallBounds::default()),
            LinkRemediation::Healthy
        );
        assert!(matches!(
            pool.assess_colocated_link(
                unix_time_ms() + EXECUTOR_LINK_STALL_REMEDIATION_MS + 1,
                LinkStallBounds::default(),
            ),
            LinkRemediation::Bounce {
                generation: bounced,
                cause: LinkStallCause::Silence { .. },
                ..
            } if bounced == generation
        ));
    }

    #[test]
    fn a_link_the_runner_was_not_listening_to_is_never_charged_with_silence() {
        let (pool, generation) = live_link();
        let clock = pool.link_clock(COLOCATED_EXECUTOR_ID, generation).unwrap();
        clock.stage(200_000, 200_000);
        let now = unix_time_ms();
        let request = spillable_request();

        let connections = pool.connections.lock();
        let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
        assert!(matches!(
            candidate_rejection(entry, PlacementScope::of(&request), now),
            Some(PlacementRejectionReason::RunnerNotListening {
                reader_silence_ms: 200_000..,
                ..
            })
        ));
        assert_eq!(
            executor_link_status(&entry.link_clock, &entry.advertisement, now),
            ExecutorHealthStatus::Online
        );
        drop(connections);
        assert_eq!(
            pool.assess_colocated_link(now, LinkStallBounds::default()),
            LinkRemediation::Healthy
        );
        assert_eq!(pool.peer_silence_ms(COLOCATED_EXECUTOR_ID, now), None);

        clock.reader_ticked();
        let connections = pool.connections.lock();
        let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
        assert_eq!(
            judge_link(entry, now, EXECUTOR_PROGRESS_FRESHNESS_MS),
            link_clock::LinkJudgement::Fresh,
            "a resumed reader gives the peer a full window before judging it"
        );
    }

    #[test]
    fn a_link_silent_while_the_runner_listened_is_stale_and_bounced() {
        let (pool, generation) = live_link();
        let clock = pool.link_clock(COLOCATED_EXECUTOR_ID, generation).unwrap();
        clock.stage(EXECUTOR_LINK_STALL_REMEDIATION_MS + 1_000, 0);
        let now = unix_time_ms();
        let request = spillable_request();
        {
            let connections = pool.connections.lock();
            let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
            assert!(matches!(
                candidate_rejection(entry, PlacementScope::of(&request), now),
                Some(PlacementRejectionReason::ConnectionStale { .. })
            ));
        }
        assert!(matches!(
            pool.assess_colocated_link(now, LinkStallBounds::default()),
            LinkRemediation::Bounce {
                cause: LinkStallCause::Silence {
                    pump_silence_ms: Some(0..=1_000),
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn a_link_delivering_frames_without_beats_is_stale() {
        let (pool, generation) = live_link();
        let clock = pool.link_clock(COLOCATED_EXECUTOR_ID, generation).unwrap();
        let beat_ago = EXECUTOR_LINK_STALE_AFTER_MS + 60_000;
        clock.stage_beats(beat_ago, 1_000, 0);
        let now = unix_time_ms();
        let request = spillable_request();
        {
            let connections = pool.connections.lock();
            let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
            assert!(matches!(
                candidate_rejection(entry, PlacementScope::of(&request), now),
                Some(PlacementRejectionReason::ConnectionStale { .. })
            ));
            assert_eq!(
                executor_link_status(&entry.link_clock, &entry.advertisement, now),
                ExecutorHealthStatus::Stale
            );
        }

        clock.stage_beats(beat_ago, 1_000, link_clock::READER_ABSENT_AFTER_MS + 1_000);
        let connections = pool.connections.lock();
        let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
        assert!(matches!(
            candidate_rejection(entry, PlacementScope::of(&request), now),
            Some(PlacementRejectionReason::RunnerNotListening { .. })
        ));
    }
}
