use super::*;

fn observation(sequence: u64) -> SharedMemoryObservation {
    SharedMemoryObservation {
        account_uid: Some(1000),
        sequence,
        start_boot_ms: sequence * 5000,
        end_boot_ms: sequence * 5000 + 10,
        domain: HostMemoryDomain {
            version: 1,
            host_id_hash: "hash".into(),
            boot_id: "boot".into(),
            kind: "linux-host-memavailable".into(),
            incarnation: "daemon".into(),
        },
        total_bytes: 128,
        used_bytes: 100,
        attributed_bytes: 80,
        daemon_bytes: 1,
        complete: true,
        basis: "linux-private-anonymous-resident-v1".into(),
        cgroup: None,
        transient: None,
        gap: None,
        preceding: Vec::new(),
    }
}

#[test]
fn the_collector_replays_its_last_observations_oldest_first() {
    let mut log = SharedMemoryCensusLog::new();
    assert!(log.latest().is_none());
    for sequence in 1..=5 {
        log.publish(observation(sequence));
    }
    let latest = log.latest().unwrap();
    assert_eq!(latest.sequence, 5);
    let order: Vec<_> = latest.in_order().map(|o| o.sequence).collect();
    assert_eq!(order, [3, 4, 5]);
    assert!(latest.preceding.iter().all(|o| o.preceding.is_empty()));
    log.publish(latest.clone());
    assert!(log
        .latest()
        .unwrap()
        .preceding
        .iter()
        .all(|o| o.preceding.is_empty()));

    let wire: SharedMemoryObservation =
        serde_json::from_slice(&serde_json::to_vec(&latest).unwrap()).unwrap();
    assert_eq!(wire, latest);
    let mut legacy = serde_json::to_value(&latest).unwrap();
    legacy.as_object_mut().unwrap().remove("preceding");
    let legacy: SharedMemoryObservation = serde_json::from_value(legacy).unwrap();
    assert_eq!(
        legacy.in_order().map(|o| o.sequence).collect::<Vec<_>>(),
        [5]
    );

    let malformed = |change: fn(&mut SharedMemoryObservation)| {
        let mut frame = latest.clone();
        change(&mut frame);
        frame.in_order().map(|o| o.sequence).collect::<Vec<_>>()
    };
    assert_eq!(malformed(|f| f.preceding.reverse()), [5]);
    assert_eq!(
        malformed(|f| f.preceding[0].domain.incarnation = "other".into()),
        [5]
    );
    assert_eq!(malformed(|f| f.preceding[1].account_uid = Some(1002)), [5]);
    assert_eq!(malformed(|f| f.preceding.insert(0, observation(2))), [5]);
    assert_eq!(
        malformed(|f| f.preceding[0].preceding.push(observation(1))),
        [5]
    );
}

#[test]
fn shared_memory_is_optional_and_legacy_samples_stay_conservative() {
    let legacy = serde_json::to_value(MachineSample::default()).unwrap();
    assert!(legacy.get("sharedMemory").is_none());
    let decoded: MachineSample = serde_json::from_value(legacy).unwrap();
    assert!(decoded.shared_memory.is_none());
    let sample = MachineSample {
        shared_memory: Some(observation(1)),
        ..MachineSample::default()
    };
    let encoded = serde_json::to_vec(&sample).unwrap();
    let decoded: MachineSample = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, sample);

    let mut miss = observation(2);
    miss.complete = false;
    miss.attributed_bytes = 0;
    miss.daemon_bytes = 0;
    miss.basis = SHARED_MEMORY_CGROUP_BASIS.into();
    miss.gap = Some("collector time budget".into());
    miss.transient = Some(SharedMemoryTransient::AttributionBudgetExceeded);
    let mut encoded = serde_json::to_value(&miss).unwrap();
    assert_eq!(encoded["transient"], "attributionBudgetExceeded");
    assert_eq!(
        serde_json::from_value::<SharedMemoryObservation>(encoded.clone()).unwrap(),
        miss
    );
    encoded.as_object_mut().unwrap().remove("transient");
    let legacy: SharedMemoryObservation = serde_json::from_value(encoded).unwrap();
    assert!(!legacy.complete);
    assert_eq!(legacy.transient, None);
}

#[test]
fn account_uid_is_optional_and_not_part_of_host_domain_identity() {
    let first = observation(1);
    let mut second = first.clone();
    second.account_uid = Some(1002);
    assert_eq!(first.domain, second.domain);
    assert_ne!(first.account_uid, second.account_uid);
    let mut legacy = serde_json::to_value(&first).unwrap();
    legacy.as_object_mut().unwrap().remove("accountUid");
    let decoded: SharedMemoryObservation = serde_json::from_value(legacy).unwrap();
    assert!(decoded.account_uid.is_none());
    assert_eq!(decoded.domain, first.domain);
}

#[test]
fn heartbeat_fallback_never_replaces_newer_shared_observation() {
    let mut report = ExecutorSubstrateReport::default();
    report.host.shared_memory = Some(observation(2));
    let older = MachineSample {
        shared_memory: Some(observation(1)),
        ..MachineSample::default()
    };
    report.adopt_newer_readings(&older);
    assert_eq!(report.host.shared_memory, Some(observation(2)));
    let mut gap = observation(3);
    gap.complete = false;
    gap.gap = Some("permission denied".into());
    let newer = MachineSample {
        shared_memory: Some(gap.clone()),
        ..MachineSample::default()
    };
    assert!(report.adopt_newer_readings(&newer));
    assert_eq!(MachineSample::of_report(&report).shared_memory, Some(gap));
    report.adopt_newer_readings(&MachineSample::default());
    assert_eq!(report.host.shared_memory.as_ref().unwrap().sequence, 3);
}
