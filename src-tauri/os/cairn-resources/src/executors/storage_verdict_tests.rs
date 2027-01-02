use super::machine::render_executor;
use super::tests::inspection;
use cairn_common::executor_protocol::{
    DiskHealthStatus, SkippedEntry, SkippedEntryOperation, SkippedEntryReason,
    StorageAlarmVerification, StorageReclamationAlarm, StorageReclamationHealth,
    StorageSweepStatus,
};

fn alarm(verification: StorageAlarmVerification) -> StorageReclamationAlarm {
    StorageReclamationAlarm {
        path: "/cairn/build-slots/acme/slot-3.quarantine-1750000000000".into(),
        first_permanent_unix_ms: 100_000,
        attempts: 7,
        bytes: 18 * 1024 * 1024 * 1024,
        last_error: "Permission denied (os error 13)".into(),
        survivors: "target/debug/build, .cargo-lock".into(),
        verification,
    }
}

#[test]
fn an_outstanding_alarm_degrades_an_otherwise_healthy_volume() {
    let mut executor = inspection("local", true);
    executor.health.disk.status = DiskHealthStatus::Ok;
    executor.health.disk.reclamation = Some(StorageReclamationHealth {
        outstanding: 2,
        alarms: vec![alarm(StorageAlarmVerification::Observed)],
    });

    let rendered = render_executor(&executor);
    assert!(
        rendered.contains("slot-3.quarantine-1750000000000"),
        "the operator needs the path to act on: {rendered}"
    );
    assert!(
        rendered.contains("Permission denied (os error 13)"),
        "the last error is what says why it is stuck: {rendered}"
    );
    assert!(rendered.contains("target/debug/build"), "{rendered}");
}

#[test]
fn a_partial_sweep_names_what_it_skipped() {
    let mut executor = inspection("local", true);
    executor.health.disk.status = DiskHealthStatus::Ok;
    executor.health.disk.sweep_status = StorageSweepStatus::Completed;
    executor.health.disk.reclamation = Some(StorageReclamationHealth::default());
    executor.health.disk.cleanup_skipped_entries = Some(3);
    executor.health.disk.cleanup_skipped = vec![
        SkippedEntry {
            path: "build-slots/p/slot-7.quarantine-1".into(),
            operation: SkippedEntryOperation::Remove,
            reason: SkippedEntryReason::PermissionDenied,
        },
        SkippedEntry {
            path: "build-slots/p/slot-8.quarantine-2".into(),
            operation: SkippedEntryOperation::Measure,
            reason: SkippedEntryReason::Other,
        },
    ];
    executor.health.disk.cleanup_skipped_truncated = 1;

    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "sweep Completed, partial: 3 skipped (`build-slots/p/slot-7.quarantine-1`, `build-slots/p/slot-8.quarantine-2`, …)\n"
            ),
            "{rendered}"
        );
    assert!(
        rendered.contains("`build-slots/p/slot-7.quarantine-1` (Remove, PermissionDenied)"),
        "{rendered}"
    );
    assert!(
        rendered.contains("`build-slots/p/slot-8.quarantine-2` (Measure, Other)"),
        "{rendered}"
    );
}

#[test]
fn a_latched_sweep_names_what_is_blocking_admission() {
    let mut executor = inspection("local", true);
    executor.health.disk.status = DiskHealthStatus::Ok;
    executor.health.disk.sweep_status = StorageSweepStatus::Completed;
    executor.health.disk.cleanup_blocked = true;
    executor.health.disk.cleanup_last_error = Some(
            "write executor state failed for /h/build-slots/.authority/slot-1/state.json: No space left on device"
                .into(),
        );
    executor.health.disk.cleanup_failing_path =
        Some("/h/build-slots/.authority/slot-1/state.json".into());

    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- Cleanup blocking admission: write executor state failed for /h/build-slots/.authority/slot-1/state.json: No space left on device (failing path `/h/build-slots/.authority/slot-1/state.json`)"
            ),
            "{rendered}"
        );
}
