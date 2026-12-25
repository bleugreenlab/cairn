use cairn_common::executor_protocol::StorageGuardReport;
use cairn_common::executor_protocol::StorageWriteOrigin;
use cairn_common::volume;
use cairn_core::internal::orchestrator::runner_storage::*;
use cairn_core_base::services::testing::CapturingEmitter;
use std::time::Duration;

#[test]
fn scripted_database_pressure_publishes_without_a_db_or_executor() {
    let storage = RunnerStorage::default();
    let emitter = CapturingEmitter::new();
    let sample = |device: &str, free_bytes| {
        storage.publish(
            Some((
                Reading {
                    device: device.into(),
                    total_bytes: 1_000,
                    free_bytes,
                    watermark: 200,
                },
                Origin::Unknown,
            )),
            Duration::ZERO,
            &emitter,
        );
    };

    sample("db-A", 130);
    assert!(!emitter.has_event(EVENT));
    sample("db-A", 120);
    let first = storage.0.read().unwrap().clone().unwrap();
    assert_eq!(first.level, Level::Warning);
    assert_eq!(first.floor_bytes, 100);
    sample("db-A", 99);
    sample("db-A", 101);
    sample("db-A", 130);
    assert_eq!(
        storage.0.read().unwrap().as_ref().unwrap().episode_id,
        first.episode_id
    );

    storage.publish(None, Duration::ZERO, &emitter);
    storage.publish(
        Some((
            Reading {
                device: "db-A".into(),
                total_bytes: 1_000,
                free_bytes: 900,
                watermark: 200,
            },
            Origin::Unknown,
        )),
        PERIOD + Duration::from_millis(1),
        &emitter,
    );
    assert_eq!(emitter.events_named(EVENT).len(), 4);
    assert_eq!(storage.0.read().unwrap().as_ref().unwrap().free_bytes, 130);
    sample("db-A", 131);
    assert!(storage.0.read().unwrap().is_none());

    sample("db-A", 80);
    sample("db-B", 80);
    let events = emitter.events_named(EVENT);
    assert!(events[4].is_null());
    assert_eq!(events[5]["level"], "critical");
    assert_eq!(events[6]["device"], "db-B");
    assert_ne!(events[5]["episodeId"], events[6]["episodeId"]);
    assert_eq!(events[6], serde_json::json!(*storage.0.read().unwrap()));
    assert_eq!(events[6]["origin"], "unknown");
}

#[test]
fn origin_needs_one_fresh_summary_for_the_same_volume_and_floor() {
    use cairn_common::executor_protocol::StorageWriteCoverage;
    let now = 1_000_000;
    let reading = || Reading {
        device: "dev:7".into(),
        total_bytes: 1_000,
        free_bytes: 90,
        watermark: 200,
    };
    let quiet = StorageWriteCoverage {
        volume_id: "dev:7".into(),
        watermark_bytes: 200,
        threshold_bytes: 100,
        observed_at_unix_ms: now - PERIOD.as_millis() as u64,
        origin: StorageWriteOrigin::NoMaterialWritesObserved,
    };
    let judge = |coverage: Vec<StorageWriteCoverage>| {
        let guard = StorageGuardReport {
            write_coverage: coverage,
            ..Default::default()
        };
        origin(Some(&guard), &reading(), now)
    };

    assert_eq!(judge(vec![quiet.clone()]), Origin::NoMaterialWritesObserved);
    let active = StorageWriteCoverage {
        origin: StorageWriteOrigin::ActivityObserved,
        ..quiet.clone()
    };
    assert_eq!(judge(vec![active.clone()]), Origin::CairnWriteActivity);

    assert_eq!(origin(None, &reading(), now), Origin::Unknown);
    assert_eq!(judge(vec![]), Origin::Unknown);
    for unmatched in [
        StorageWriteCoverage {
            volume_id: "dev:8".into(),
            ..quiet.clone()
        },
        StorageWriteCoverage {
            watermark_bytes: 300,
            ..quiet.clone()
        },
        StorageWriteCoverage {
            threshold_bytes: 99,
            ..quiet.clone()
        },
        StorageWriteCoverage {
            observed_at_unix_ms: now - PERIOD.as_millis() as u64 - 1,
            ..quiet.clone()
        },
        StorageWriteCoverage {
            observed_at_unix_ms: now + 1,
            ..quiet.clone()
        },
    ] {
        assert_eq!(
            judge(vec![unmatched.clone()]),
            Origin::Unknown,
            "{unmatched:?}"
        );
    }
    assert_eq!(judge(vec![quiet.clone(), active]), Origin::Unknown);

    let storage = RunnerStorage::default();
    let emitter = CapturingEmitter::new();
    storage.publish(
        Some((reading(), Origin::NoMaterialWritesObserved)),
        Duration::ZERO,
        &emitter,
    );
    assert_eq!(
        emitter.events_named(EVENT)[0]["origin"],
        "noMaterialWritesObserved"
    );
}

#[test]
fn probe_resolves_the_database_and_does_not_sample_a_missing_file() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("runner.db");
    assert!(probe(&file, 200).is_err());
    std::fs::write(&file, []).unwrap();
    let reading = probe(&file, 200).unwrap();
    assert_eq!(reading.device, volume::identity(temp.path()).unwrap());
    assert_eq!(reading.watermark, 200);
    assert!(reading.total_bytes > 0);
}
