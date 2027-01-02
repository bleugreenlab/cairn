use cairn_common::executor_protocol::{
    CellRequest, DrainBlocker, ExecutorDrainAdmissionEffect, ExecutorMessage, PlacementWorkClass,
};

pub fn effective_effect(blockers: &[DrainBlocker]) -> Option<ExecutorDrainAdmissionEffect> {
    if blockers.is_empty() {
        None
    } else if blockers
        .iter()
        .any(|row| row.admission_effect == ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
    {
        Some(ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
    } else {
        Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments)
    }
}

pub fn protocol_refusal(blockers: &[DrainBlocker]) -> bool {
    effective_effect(blockers) == Some(ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
}

pub fn resident_scope(pinned_here: bool, work_class: PlacementWorkClass) -> bool {
    pinned_here && !work_class.is_check_lane()
}

pub fn resident_work(request: &CellRequest, executor_id: &str) -> bool {
    resident_scope(
        request.pinned_executor_id.as_deref() == Some(executor_id),
        request.placement_work_class,
    )
}

pub fn refusing(blockers: &[DrainBlocker], resident: bool) -> Vec<DrainBlocker> {
    blockers
        .iter()
        .filter(|row| {
            !(resident
                && row.admission_effect == ExecutorDrainAdmissionEffect::RefuseNewEnvironments)
        })
        .cloned()
        .collect()
}

#[derive(Default)]
pub struct FrameByteCount(pub usize);

impl std::io::Write for FrameByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("launch frame byte count overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn serialized_frame_bytes(value: &impl serde::Serialize) -> Result<usize, String> {
    let mut count = FrameByteCount::default();
    // WHY: serializer errors are withheld because a custom serializer may expose input.
    serde_json::to_writer(&mut count, value).map_err(|_| {
        "cannot measure launch frame; serialization or byte counting failed".to_string()
    })?;
    Ok(count.0)
}

fn launch_asset_path(path: &str) -> String {
    let mut display = String::new();
    for character in path.chars() {
        let escaped = character.escape_default().to_string();
        if display.len() + escaped.len() > 240 {
            display.push_str("...");
            break;
        }
        display.push_str(&escaped);
    }
    display
}

pub fn validate_launch_frame_limit(message: &ExecutorMessage, limit: usize) -> Result<(), String> {
    use cairn_common::executor_protocol::ResidencyOperation;
    use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
    let (assets, packages): (&[ResidentRuntimeAsset], &[ResidentRuntimeAsset]) = match message {
        ExecutorMessage::Granted { batch, .. } => (
            &[],
            batch
                .as_ref()
                .map_or(&[], |batch| batch.runtime_packages.as_slice()),
        ),
        ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::StartProcess { process, .. },
            ..
        } => (&process.runtime_assets, &process.runtime_packages),
        _ => return Ok(()),
    };
    let bytes = serialized_frame_bytes(message)?;
    if bytes <= limit {
        return Ok(());
    }
    let largest = assets
        .iter()
        .chain(packages.iter())
        .max_by_key(|asset| asset.data.len());
    let asset = largest.map_or_else(
        || "no runtime assets".to_string(),
        |asset| {
            format!(
                "largest runtime asset \"{}\": {} decoded payload bytes",
                launch_asset_path(&asset.path),
                asset.data.len()
            )
        },
    );
    Err(format!(
        "launch frame is {bytes} serialized bytes ({:.2} MiB), exceeding the {limit} byte ({:.2} MiB) link frame limit; {asset}",
        bytes as f64 / (1 << 20) as f64,
        limit as f64 / (1 << 20) as f64,
    ))
}

pub fn validate_launch_frame(message: &ExecutorMessage) -> Result<(), String> {
    validate_launch_frame_limit(
        message,
        cairn_common::executor_protocol::LINK_FRAME_BYTE_LIMIT,
    )
}

#[cfg(test)]
mod tests {
    use crate::connection::candidate_rejection;
    use crate::eligibility::PlacementScope;
    use crate::testing::{
        fleet_entry, place, published_drains_fixture, runtime_update_hold_fixture, NOW,
    };
    use cairn_common::executor_protocol::PlacementRejectionReason;
    use std::collections::HashMap;
    #[test]
    fn only_the_update_drain_admits_resident_work_and_only_alone() {
        let (executor_id, mut resident_home) = fleet_entry("bbs", "linux", 0, &[]);
        runtime_update_hold_fixture(&mut resident_home, true);
        assert!(!protocol_refusal(&resident_home.drain_blockers));
        let mut resident = targeted_request("linux");
        resident.pinned_executor_id = Some("bbs".into());
        let mut check = resident.clone();
        check.placement_work_class = PlacementWorkClass::WriteChecks;
        assert_eq!(
            candidate_rejection(&resident_home, PlacementScope::of(&check), NOW),
            Some(PlacementRejectionReason::UpdatePending {
                returns_by_unix_ms: None
            }),
            "a pinned check lane is a new environment"
        );

        published_drains_fixture(&mut resident_home, true, true);
        assert!(protocol_refusal(&resident_home.drain_blockers));
        assert_eq!(
            candidate_rejection(&resident_home, PlacementScope::of(&resident), NOW),
            Some(PlacementRejectionReason::Drained),
            "an operator drain refuses pinned work whatever stands beside it"
        );
        let connections = HashMap::from([(executor_id, resident_home)]);
        assert!(place(&connections, &resident)
            .map(|draft| draft.selected.is_none())
            .unwrap_or(true));

        let (_, mut operator_only) = fleet_entry("bbs", "linux", 0, &[]);
        published_drains_fixture(&mut operator_only, false, true);
        assert!(protocol_refusal(&operator_only.drain_blockers));
        assert_eq!(
            candidate_rejection(&operator_only, PlacementScope::of(&resident), NOW),
            Some(PlacementRejectionReason::Drained)
        );
    }

    use super::*;
    use crate::testing::targeted_request;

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
            request: targeted_request("macos"),
            batch: Some(ProcessBatch {
                bucket_projection: None,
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
    fn a_claimed_batch_is_granted_beside_a_reserving_model_and_not_a_starting_one() {
        for leased in [false, true] {
            claimed_batch_beside_a_model(leased);
        }
    }

    fn claimed_batch_beside_a_model(leased: bool) {
        use crate::{
            connection::selected_executor,
            runtime::FleetRuntime,
            testing::{fleet_entry_at, measured_at, model_resident},
        };
        use cairn_common::executor_protocol::{
            LiveUsageSubject, OwingWork, ResourceReservation, ResourceReservationSource,
        };
        const GIB: u64 = 1 << 30;
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let now = crate::unix_time_ms();
        let (id, mut entry) = fleet_entry_at("studio", "macos", 0, &[], now);
        measured_at(&mut entry, 0.1, 60 * GIB, 500 * GIB, now);
        let (sender, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        entry.sender = sender;
        entry.capacity_reservation.memory_bytes = if leased { GIB } else { 0 };
        let selected = selected_executor(&entry);
        fleet.connections.lock().insert(id.clone(), entry);
        let mut send = |phase: &str, held_gib: u64, own_gib: u64, demand_gib: u64| {
            let mut message = launch_frames().remove(0);
            let ExecutorMessage::Granted { request, .. } = &mut message else {
                unreachable!()
            };
            request.resource_reservation = ResourceReservation {
                memory_bytes: demand_gib * GIB,
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            };
            let request = request.clone();
            {
                let mut connections = fleet.connections.lock();
                let entry = connections.get_mut(&id).unwrap();
                entry.model_residents = vec![model_resident(phase, held_gib)];
                let admission = &mut std::sync::Arc::make_mut(&mut entry.health).admission;
                admission.owed_memory_bytes = Some(own_gib * GIB);
                admission.owing = vec![OwingWork {
                    subject: LiveUsageSubject::Command {
                        request_id: request.request_id.clone(),
                        attempt_id: request.attempt_id.clone(),
                    },
                    cell_id: "slot-1".into(),
                    command: None,
                    charge_bytes: own_gib * GIB,
                    resident_bytes: None,
                    phase: None,
                }];
            }
            let sent = fleet.send_new_admission(&selected, &request, false, message);
            assert_eq!(inbox.try_recv().is_ok(), sent.is_ok());
            sent.map_err(|error| error.no_room)
        };
        assert!(send("reserving", 50, 20, 20).is_ok());
        assert_eq!(send("starting", 50, 20, 20), Err(true));
        assert!(
            send("starting", 30, 20, 20).is_ok(),
            "30 GiB is left, and the 20 GiB owed is the batch's own"
        );
        assert_eq!(
            send("starting", 38, 20, 20),
            if leased { Err(true) } else { Ok(()) },
            "22 GiB is left, and a lease's floor and reservation take 3 of it"
        );
        assert!(send("healthy", 50, 20, 20).is_ok());
    }

    #[test]
    fn oversized_launch_never_enters_admission_channel() {
        use crate::{
            connection::selected_executor, runtime::FleetRuntime, testing::fleet_entry_at,
        };
        use cairn_common::executor_protocol::LINK_FRAME_BYTE_LIMIT;
        use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let (id, mut entry) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], 0);
        let (sender, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        entry.sender = sender;
        let selected = selected_executor(&entry);
        fleet.connections.lock().insert(id, entry);
        let request = targeted_request("macos");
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
                cairn_common::executor_protocol::PlacementRejectionReason::Declined {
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
        let mut count = FrameByteCount(usize::MAX);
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
}
