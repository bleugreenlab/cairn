use super::*;

#[test]
fn runtime_stop_evidence_preserves_unknowns_and_resident_reason() {
    let evidence = StorageStopEvidence {
        stage: StorageFailureStage::RuntimeGuard,
        kind: StorageFailureKind::AccountingUnavailable,
        volume_id: "volume".into(),
        sampled_root: "/tmp".into(),
        sampled_at_unix_ms: None,
        free_bytes: None,
        threshold_bytes: 4096,
        attempted_path: None,
        owned_bytes: None,
        attribution: StorageStopAttribution::ProtectiveUnknown,
        write_window: None,
        survivors: vec![StorageStopSurvivor {
            pid: 42,
            process_group_id: None,
            start_token: "observed-start-token".into(),
        }],
        unobservable_descendants: true,
        sample_gap_ms: Some(2500),
        scheduling_delay_ms: Some(1500),
        stop_latency_ms: None,
    };
    let wire = serde_json::to_value(&evidence).unwrap();
    assert!(wire["freeBytes"].is_null());
    assert!(wire["attemptedPath"].is_null());
    assert_eq!(wire["attribution"], "protectiveUnknown");
    assert!(!wire.as_object().unwrap().contains_key("writeWindow"));
    assert_eq!(wire["sampleGapMs"], 2500);
    assert_eq!(wire["schedulingDelayMs"], 1500);
    assert!(wire["survivors"][0]["processGroupId"].is_null());
    assert_eq!(wire["survivors"][0]["startToken"], "observed-start-token");
    assert_eq!(
        serde_json::from_value::<StorageStopEvidence>(wire.clone()).unwrap(),
        evidence
    );
    let observed = StorageStopEvidence {
        kind: StorageFailureKind::RuntimeFloor,
        attribution: StorageStopAttribution::WriteActivity,
        write_window: Some(StorageStopWriteWindow {
            bytes: 65537,
            interval_ms: 5000,
        }),
        ..evidence.clone()
    };
    let event = ResidentProcessEventKind::StorageStopped { evidence: observed };
    let wire = serde_json::to_value(&event).unwrap();
    assert_eq!(wire["event"], "storageStopped");
    assert_eq!(
        wire["evidence"]["writeWindow"],
        serde_json::json!({"bytes": 65537, "intervalMs": 5000})
    );
    assert_eq!(
        serde_json::from_value::<ResidentProcessEventKind>(wire).unwrap(),
        event
    );
    let status = ResidentProcessStatus::Exited {
        exit_signal: None,
        finished_at_unix_ms: 9,
        exit_code: Some(137),
        restartable: false,
        executor_lost: false,
        evidence: Some(evidence),
    };
    let wire = serde_json::to_value(&status).unwrap();
    assert_eq!(
        serde_json::from_value::<ResidentProcessStatus>(wire).unwrap(),
        status
    );
    let legacy = serde_json::json!({
        "status": "exited", "finishedAtUnixMs": 9,
        "restartable": false, "executorLost": false
    });
    assert!(matches!(
        serde_json::from_value::<ResidentProcessStatus>(legacy).unwrap(),
        ResidentProcessStatus::Exited { evidence: None, .. }
    ));
    let mut value = serde_json::to_value(CellOutcome::StorageFailure {
        request_id: "r".into(),
        attempt_id: "a".into(),
        stage: StorageFailureStage::Recovery,
        kind: StorageFailureKind::CleanupFailed,
        diagnostic: "cleanup".into(),
        slot_retired: false,
        evidence: None,
    })
    .unwrap();
    value.as_object_mut().unwrap().remove("evidence");
    assert!(matches!(
        serde_json::from_value::<CellOutcome>(value).unwrap(),
        CellOutcome::StorageFailure { evidence: None, .. }
    ));
}
