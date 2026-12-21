//! Ordered projection of committed drain records and independently owned fences.

use super::*;
use cairn_common::executor_protocol::DrainBlocker;
#[cfg(test)]
use cairn_common::executor_protocol::ExecutorDrainAdmissionEffect;
#[cfg(test)]
use cairn_fleet::admission_policy::{resident_work, validate_launch_frame};
#[cfg(test)]
use cairn_fleet::admission_policy::{serialized_frame_bytes, validate_launch_frame_limit};
use cairn_fleet::drain_projection::CommittedDrains;

use cairn_fleet::drain_projection::AdmissionFenceToken;
pub(super) type DrainProjection = cairn_fleet::drain_projection::DrainProjection<{ cfg!(test) }>;

#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::runtime::AdmissionSendError;

impl Fleet {
    /// Publish the committed durable projection while the settings mutation lock
    /// is held. This performs no disk, network waits or acknowledgement handling.
    pub fn publish_drain_projection(&self, config: &FleetConfig) {
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::Drains,
        );
        let committed = CommittedDrains::prepare(config);
        let mut projection = self.drain_projection.lock().unwrap();
        projection.install(committed, &config.drains);
        self.stamp_drain_projection(&projection);
    }

    /// Publish an initialization failure without opening admission.
    pub fn set_drain_initialization_error(&self, error: String) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.initialized = false;
        projection.initialization_error = Some(error);
        self.stamp_drain_projection(&projection);
    }

    pub fn drain_initialization_error(&self) -> Option<String> {
        self.drain_projection
            .lock()
            .unwrap()
            .initialization_error
            .clone()
    }

    /// Whether an authoritative load has published, i.e. admission may be open.
    pub fn drain_projection_initialized(&self) -> bool {
        self.drain_projection.lock().unwrap().initialized
    }

    /// A fence is independent of durable records and every other fence.
    pub fn fence_admission(&self, executor_id: &str) -> AdmissionFenceToken {
        self.fence_admission_owned(
            executor_id,
            "removal".into(),
            "machine removal in progress".into(),
        )
    }

    pub fn fence_admission_owned(
        &self,
        executor_id: &str,
        owner: String,
        reason: String,
    ) -> AdmissionFenceToken {
        let token = AdmissionFenceToken::new(executor_id);
        let mut projection = self.drain_projection.lock().unwrap();
        projection.insert_fence(token.clone(), owner, reason);
        self.stamp_drain_projection(&projection);
        token
    }

    pub fn fence_colocated_for_workspace_teardown(&self) {
        self.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            cairn_common::workspace_teardown::WORKSPACE_TEARDOWN_FENCE_OWNER.into(),
            "workspace teardown in progress".into(),
        );
    }

    pub fn lift_admission_fence(&self, token: &AdmissionFenceToken) -> bool {
        let mut projection = self.drain_projection.lock().unwrap();
        if !projection.remove_fence(token) {
            return false;
        }
        self.stamp_drain_projection(&projection);
        true
    }

    pub fn owned_drain_records(&self, executor_id: &str) -> Vec<cairn_config::drain::DrainRecord> {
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

    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn send_new_admission(
        &self,
        selected: &SelectedExecutor,
        request: &CellRequest,
        resident: bool,
        message: ExecutorMessage,
    ) -> Result<(), Box<AdmissionSendError>> {
        self.runtime
            .send_new_admission(selected, request, resident, message)
    }

    pub fn is_drained(&self, executor_id: &str) -> bool {
        !self
            .drain_projection
            .lock()
            .unwrap()
            .blockers(executor_id)
            .is_empty()
    }

    /// The committed owned records, read under the projection lock.
    pub(super) fn with_committed_drain_records<R>(
        &self,
        read: impl FnOnce(&HashMap<String, Vec<cairn_config::drain::DrainRecord>>) -> R,
    ) -> R {
        read(self.drain_projection.lock().unwrap().owned_records())
    }

    pub(super) fn stamp_drain_projection(&self, projection: &DrainProjection) {
        self.runtime.stamp_drain_projection(projection);
        self.machine_facts_posted_all();
    }

    #[cfg(test)]
    pub fn hydrate_drained(&self, executor_ids: impl IntoIterator<Item = String>) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.initialized = true;
        projection.records = executor_ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    vec![DrainBlocker {
                        refs: Vec::new(),
                        owner: "test".into(),
                        reason: "test drain".into(),
                        generation: 1,
                        incarnation: None,
                        estimate: None,
                        admission_effect: Default::default(),
                    }],
                )
            })
            .collect();
        self.stamp_drain_projection(&projection);
    }

    #[cfg(test)]
    pub async fn set_executor_drain_mode(
        &self,
        executor_id: &str,
        enabled: bool,
    ) -> DrainApplication {
        let mut projection = self.drain_projection.lock().unwrap();
        if enabled {
            projection.records.insert(
                executor_id.into(),
                vec![DrainBlocker {
                    refs: Vec::new(),
                    owner: "test".into(),
                    reason: "test drain".into(),
                    generation: 1,
                    incarnation: None,
                    estimate: None,
                    admission_effect: Default::default(),
                }],
            );
        } else {
            projection.records.remove(executor_id);
        }
        self.stamp_drain_projection(&projection);
        DrainApplication::HeldWithoutMachine {
            reason: "test publication does not await acknowledgement".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn launch_frames() -> Vec<ExecutorMessage> {
        use cairn_common::executor_protocol::*;
        use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
        let asset = || ResidentRuntimeAsset {
            path: "@cairn/sdk/quoted\"\\\n✓.js".into(),
            data: vec![0, 1, 9, 10, 99, 100, 255],
        };
        let config = ExecutorConfig {
            project_id: "p".into(),
            project_key: "quoted\"\\\n✓".into(),
            default_timeout_seconds: 30,
            setup_commands: Vec::new(),
            populate: Default::default(),
            population_source_root: None,
        };
        let grant = ExecutorMessage::Granted {
            entry_id: "entry".into(),
            config,
            request: super::super::tests::targeted_request("macos"),
            batch: Some(ProcessBatch {
                grant_widening: None,
                preview: None,
                files: Vec::new(),
                sequential: true,
                stop_on_error: true,
                sandbox_mode: ProcessSandboxMode::ReadOnlyCheckout,
                containment: None,
                timeout_bases: Vec::new(),
                items: Vec::new(),
                runtime_packages: vec![asset()],
                runner_context_id: None,
                execution_residency: None,
                node_scratch: None,
            }),
            object_routes: Vec::new(),
        };
        let mut process: ResidentProcessSpec =
            serde_json::from_value(serde_json::json!({"program": "bun"})).unwrap();
        process.runtime_assets.push(ResidentRuntimeAsset {
            path: "service/main.js".into(),
            data: vec![0],
        });
        process.runtime_packages.push(asset());
        let resident = ExecutorMessage::ResidencyRequest {
            correlation_id: "quoted\"\\\n✓".into(),
            config: ResidencyRuntimeConfig::NotRequired,
            operation: ResidencyOperation::StartProcess {
                fence: ResidencyFence {
                    holder: ResidencyHolder::Service {
                        service_id: "test".into(),
                    },
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 1,
                },
                process_key: "main".into(),
                kind: ResidentProcessKind::Service {
                    name: "test".into(),
                    role: "main".into(),
                },
                process: Box::new(process),
                reservation: None,
            },
            granted_entry_id: None,
            object_routes: Vec::new(),
        };
        vec![grant, resident]
    }

    #[test]
    fn launch_frame_count_matches_wire_and_exact_boundaries() {
        for message in launch_frames() {
            let bytes = serde_json::to_vec(&message).unwrap().len();
            assert_eq!(serialized_frame_bytes(&message).unwrap(), bytes);
            assert_eq!(
                cairn_common::executor_protocol::encode_executor_message(&message)
                    .unwrap()
                    .len(),
                bytes
            );
            assert!(validate_launch_frame(&message).is_ok());
            assert!(validate_launch_frame_limit(&message, bytes).is_ok());
            validate_launch_frame_limit(&message, bytes - 1).unwrap_err();
        }
    }

    #[test]
    fn launch_frame_measurement_fails_closed_and_paths_are_bounded() {
        use std::io::Write;
        let mut count = cairn_fleet::admission_policy::FrameByteCount(usize::MAX);
        assert!(count.write(&[0]).is_err());
        assert_eq!(count.0, usize::MAX);
        struct Unserializable;
        impl serde::Serialize for Unserializable {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("secret must not escape"))
            }
        }
        let diagnostic = serialized_frame_bytes(&Unserializable).unwrap_err();
        assert!(!diagnostic.contains("secret"));
    }

    #[test]
    fn oversized_launch_never_enters_admission_channel() {
        use cairn_common::executor_protocol::LINK_FRAME_BYTE_LIMIT;
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        while inbox.try_recv().is_ok() {}
        let selected =
            selected_executor(fleet.lock_connections().get(COLOCATED_EXECUTOR_ID).unwrap());
        let request = super::super::tests::targeted_request("macos");
        for mut message in launch_frames() {
            match &mut message {
                ExecutorMessage::Granted { entry_id, .. } => {
                    *entry_id = "x".repeat(LINK_FRAME_BYTE_LIMIT);
                }
                ExecutorMessage::ResidencyRequest { correlation_id, .. } => {
                    *correlation_id = "x".repeat(LINK_FRAME_BYTE_LIMIT);
                }
                _ => unreachable!(),
            }
            let error = fleet
                .send_new_admission(&selected, &request, true, message)
                .err()
                .unwrap();
            assert!(error.invalid_launch);
            assert!(error.blockers.is_empty());
            assert!(matches!(
                error.reason,
                PlacementRejectionReason::Declined {
                    reason: cairn_common::executor_protocol::DeclineReason::Constraint,
                    ..
                }
            ));
            assert!(inbox.try_recv().is_err());
        }
        for message in launch_frames() {
            let expected = serde_json::to_vec(&message).unwrap();
            assert!(fleet
                .send_new_admission(&selected, &request, true, message)
                .is_ok());
            assert_eq!(
                serde_json::to_vec(&inbox.try_recv().unwrap()).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn launch_frame_payload_cap_is_not_a_wire_budget() {
        use cairn_common::executor_protocol::ResidencyOperation;
        use cairn_common::wire_vocabulary::{
            ResidentRuntimeAsset, MAX_RESIDENT_RUNTIME_ASSETS_BYTES,
            MAX_RESIDENT_RUNTIME_ASSET_BYTES,
        };
        for mut message in launch_frames() {
            let assets: Vec<_> = (0..MAX_RESIDENT_RUNTIME_ASSETS_BYTES
                / MAX_RESIDENT_RUNTIME_ASSET_BYTES)
                .map(|index| ResidentRuntimeAsset {
                    path: format!("@cairn/sdk/bundle-{index}.js"),
                    data: vec![255; MAX_RESIDENT_RUNTIME_ASSET_BYTES],
                })
                .collect();
            match &mut message {
                ExecutorMessage::Granted {
                    batch: Some(batch), ..
                } => batch.runtime_packages = assets,
                ExecutorMessage::ResidencyRequest {
                    operation: ResidencyOperation::StartProcess { process, .. },
                    ..
                } => {
                    process.runtime_assets.clear();
                    process.runtime_packages = assets;
                }
                _ => unreachable!(),
            }
            validate_launch_frame(&message).unwrap_err();
        }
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
        let fleet = Fleet::default();
        fleet.drain_projection.lock().unwrap().initialized = false;
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        assert_eq!(last_drain(&mut inbox), Some(true));
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        fleet.set_drain_initialization_error("invalid drain document".into());
        // Still refusing: the diagnostic restamps without a repeated frame.
        assert_eq!(last_drain(&mut inbox), None);
        assert_eq!(
            fleet.drain_blockers(COLOCATED_EXECUTOR_ID)[0].reason,
            "invalid drain document"
        );
        fleet.publish_drain_projection(&FleetConfig::default());
        assert_eq!(last_drain(&mut inbox), Some(false));
        assert!(!fleet.is_drained(COLOCATED_EXECUTOR_ID));
        assert!(fleet.drain_initialization_error().is_none());
    }

    #[test]
    fn a_delayed_clear_acknowledgement_cannot_replace_a_newer_fence() {
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        let generation = fleet.attach_executor(sender);
        let (waiter, response) = oneshot::channel();
        fleet.pending_drain.lock().unwrap().insert(
            "old-clear".into(),
            PendingDrainResult {
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                generation,
                waiter,
            },
        );
        fleet.fence_admission(COLOCATED_EXECUTOR_ID);
        fleet.handle_executor_message(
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
                .lock_connections()
                .get(COLOCATED_EXECUTOR_ID)
                .unwrap()
                .drained
        );
    }

    #[test]
    fn hydration_cannot_erase_overlapping_fences_and_release_is_exact() {
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        let first = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "remove-a".into(),
            "first removal".into(),
        );
        let second = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "remove-b".into(),
            "second removal".into(),
        );
        fleet.publish_drain_projection(&FleetConfig::default());
        assert_eq!(last_drain(&mut inbox), Some(true));
        let fences = fleet.admission_fences(COLOCATED_EXECUTOR_ID);
        assert_eq!(fences.len(), 2);
        assert_ne!(fences[0].incarnation, fences[1].incarnation);
        assert!(fleet.lift_admission_fence(&first));
        assert!(!fleet.lift_admission_fence(&first));
        assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
        assert_eq!(last_drain(&mut inbox), None);
        assert!(fleet.lift_admission_fence(&second));
        assert_eq!(last_drain(&mut inbox), Some(false));
    }

    #[test]
    fn attach_publication_and_fence_interleavings_end_with_the_current_state() {
        for _ in 0..32 {
            let fleet = Fleet::default();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let (sender, mut inbox) = mpsc::unbounded_channel();
            let attaching = {
                let fleet = fleet.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    fleet.attach_executor(sender);
                })
            };
            barrier.wait();
            let fence = fleet.fence_admission(COLOCATED_EXECUTOR_ID);
            attaching.join().unwrap();
            assert_eq!(last_drain(&mut inbox), Some(true));
            fleet.publish_drain_projection(&FleetConfig::default());
            assert_eq!(last_drain(&mut inbox), None);
            assert!(fleet.is_drained(COLOCATED_EXECUTOR_ID));
            fleet.lift_admission_fence(&fence);
            assert_eq!(last_drain(&mut inbox), Some(false));
        }
    }

    #[test]
    fn a_final_refusal_preserves_the_same_attempts_earlier_wait() {
        let fleet = Fleet::default();
        let request = super::super::tests::targeted_request("macos");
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
        fleet.runtime.record_placement_decision(waiting.clone());
        fleet.runtime.record_placement_decision(refused.clone());
        let decisions = fleet.placements_naming(COLOCATED_EXECUTOR_ID);
        assert_eq!(decisions.len(), 2);
        assert!(decisions.contains(&waiting));
        assert!(decisions.contains(&refused));
    }

    #[test]
    fn forty_live_drain_waits_keep_batch_and_executor_evidence_after_history_eviction() {
        let fleet = Fleet::default();
        let (sender, _inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        let _fence = fleet.fence_admission_owned(
            COLOCATED_EXECUTOR_ID,
            "maintenance".into(),
            "storage repair".into(),
        );
        let mut waiters = Vec::new();
        for index in 0..40 {
            let mut request = super::super::tests::targeted_request("macos");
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
                        seat: cairn_fleet::seat::Seat::Ordinary,
                    },
                    unix_time_ms(),
                )
                .unwrap();
            waiters.push(waiter);
            fleet.runtime.record_placement_decision(placement_decision(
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
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        let selected =
            selected_executor(fleet.lock_connections().get(COLOCATED_EXECUTOR_ID).unwrap());
        let _first =
            fleet.fence_admission_owned(COLOCATED_EXECUTOR_ID, "a".into(), "reason a".into());
        let _second =
            fleet.fence_admission_owned(COLOCATED_EXECUTOR_ID, "b".into(), "reason b".into());
        let mut request = super::super::tests::targeted_request("macos");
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
                    seat: cairn_fleet::seat::Seat::Ordinary,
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
        let placements = fleet.placements_naming(COLOCATED_EXECUTOR_ID);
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

    /// cairn/6382's hold never reached the executor; its owned record keeps it
    /// that way. Only a hold refusing everything new flips the boolean, so an
    /// overlapping operator drain or fence still closes the executor itself.
    #[test]
    fn the_executor_boolean_is_set_only_by_a_hold_refusing_all_new_admission() {
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        let mut config = self_update_config(COLOCATED_EXECUTOR_ID);
        fleet.publish_drain_projection(&config);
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

        let fence = fleet.fence_admission(COLOCATED_EXECUTOR_ID);
        assert_eq!(last_drain(&mut inbox), Some(true));
        assert!(fleet.lift_admission_fence(&fence));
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
        fleet.publish_drain_projection(&config);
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
        // A link attaching now reads the same derived boolean.
        let (sender, mut reattached) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        assert_eq!(last_drain(&mut reattached), Some(true));
    }

    #[test]
    fn a_capacity_change_invalidates_a_previously_selected_resident_link() {
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        let selected =
            selected_executor(fleet.lock_connections().get(COLOCATED_EXECUTOR_ID).unwrap());
        {
            let mut projection = fleet.drain_projection.lock().unwrap();
            projection.set_capacity_reservation(COLOCATED_EXECUTOR_ID, 0, 1);
            fleet.stamp_drain_projection(&projection);
            projection.set_capacity_reservation(COLOCATED_EXECUTOR_ID, 0, 0);
            fleet.stamp_drain_projection(&projection);
        }
        let fresh = selected_executor(fleet.lock_connections().get(COLOCATED_EXECUTOR_ID).unwrap());
        let request = super::super::tests::targeted_request("macos");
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

    /// The admission gate applies the same effect placement does: a resident
    /// job's pinned batch is sent, while unpinned work and a pinned check lane
    /// are refused and journal the self-update blocker with its estimate.
    #[test]
    fn under_a_self_update_drain_only_resident_work_is_sent() {
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        fleet.publish_drain_projection(&self_update_config(COLOCATED_EXECUTOR_ID));
        let selected =
            selected_executor(fleet.lock_connections().get(COLOCATED_EXECUTOR_ID).unwrap());
        let frame = |id: &str| ExecutorMessage::DrainModeRequest {
            correlation_id: id.into(),
            enabled: false,
        };
        let mut resident = super::super::tests::targeted_request("macos");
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
        let placements = fleet.placements_naming(COLOCATED_EXECUTOR_ID);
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
}

#[cfg(test)]
mod owned_tests {
    use super::*;
    use cairn_common::identity::PrincipalRef;

    #[test]
    fn publishing_owned_records_preserves_other_owners_and_wire_union() {
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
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
        fleet.publish_drain_projection(&config);
        let view = fleet
            .lock_connections()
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
        fleet.publish_drain_projection(&config);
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
        fleet.publish_drain_projection(&config);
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

    /// A publication that leaves the executor's boolean alone sends nothing,
    /// yet still restamps the blockers and revision diagnostics read; a change
    /// of the boolean and a fresh attach are still told.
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
        let fleet = Fleet::default();
        let (sender, mut inbox) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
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
        fleet.publish_drain_projection(&config);
        assert_eq!(drain_frames(&mut inbox), vec![true]);

        // The same committed state again: nothing on the wire.
        fleet.publish_drain_projection(&config);
        assert!(drain_frames(&mut inbox).is_empty());

        // Owned facts change while the boolean holds: diagnostics restamp.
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
        fleet.publish_drain_projection(&config);
        assert!(drain_frames(&mut inbox).is_empty());
        {
            let connections = fleet.lock_connections();
            let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
            assert_eq!(entry.drain_blockers.len(), 2);
            assert_eq!(entry.drain_state.machine_revision, 2);
            assert_eq!(entry.drain_state.records.len(), 2);
        }

        // A fresh link is told its state at attach.
        let (sender, mut reattached) = mpsc::unbounded_channel();
        fleet.attach_executor(sender);
        assert_eq!(drain_frames(&mut reattached), vec![true]);

        // Clearing the only hold refusing everything flips the boolean.
        config
            .drains
            .clear_thread(COLOCATED_EXECUTOR_ID, "thread")
            .unwrap();
        fleet.publish_drain_projection(&config);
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
        fleet.publish_drain_projection(&config);
        let last = fleet.runner_events().recent().into_iter().last().unwrap();
        assert_eq!(last.detail["enabled"], false);
    }
}
