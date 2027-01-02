use cairn_backup::backup::scheduler::testing::gated_tick;
use cairn_backup::backup::scheduler::{next_due_ms, secrets_failure_streak};
use cairn_core::security::secret_store_backup::SUBJECT_ID;
use cairn_core_base::quiesce::QuiesceGate;
use cairn_db::storage::backups::{
    self as records, BackupOutcome, BackupRun, BackupStream, BackupTrigger, RunFinish,
};
use std::time::Duration;

#[tokio::test]
async fn a_sealed_hold_requires_three_actual_failures_after_the_last_verified_run() {
    let db = cairn_core_base::storage::migrated_test_db("sealed-backup-hold").await;
    let record = |destination: &'static str, outcome| {
        let db = &db;
        async move {
            let id = records::start_run(
                db,
                destination,
                BackupStream::Secrets,
                SUBJECT_ID,
                BackupTrigger::Manual,
                1_000,
            )
            .await
            .unwrap();
            records::finish_run(db, id, &RunFinish::new(outcome), 2_000)
                .await
                .unwrap();
        }
    };
    record("sealed", BackupOutcome::Failed).await;
    record("sealed", BackupOutcome::Failed).await;
    record("sealed", BackupOutcome::Interrupted).await;
    record("elsewhere", BackupOutcome::Failed).await;
    assert_eq!(secrets_failure_streak(&db, "sealed").await.unwrap(), None);

    record("sealed", BackupOutcome::Failed).await;
    assert_eq!(
        secrets_failure_streak(&db, "sealed").await.unwrap(),
        Some(1_000)
    );
    record("sealed", BackupOutcome::Skipped).await;
    assert_eq!(secrets_failure_streak(&db, "sealed").await.unwrap(), None);
    record("sealed", BackupOutcome::Failed).await;
    record("sealed", BackupOutcome::Failed).await;
    record("sealed", BackupOutcome::Failed).await;
    assert_eq!(
        secrets_failure_streak(&db, "sealed").await.unwrap(),
        Some(1_000)
    );
}

fn run(started_at: i64, outcome: BackupOutcome) -> BackupRun {
    BackupRun {
        id: 1,
        destination: "default".into(),
        stream: BackupStream::Db,
        subject: "cairn.db".into(),
        trigger: "schedule".into(),
        started_at,
        finished_at: Some(started_at),
        outcome,
        detail: None,
        snapshot_id: None,
        generation: None,
        uncompressed_bytes: None,
        compressed_bytes: None,
        uploaded_bytes: None,
        lock_held_ms: None,
        pruned: None,
    }
}

#[tokio::test]
async fn a_backup_pass_skips_while_quiesced_and_holds_the_drain_once_admitted() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let gate = Arc::new(QuiesceGate::default());
    let ran = Arc::new(AtomicUsize::new(0));
    let pass = |ran: Arc<AtomicUsize>, hold: tokio::sync::oneshot::Receiver<()>| async move {
        ran.fetch_add(1, Ordering::SeqCst);
        vec![cairn_common::task::spawn(async move {
            let _ = hold.await;
        })]
    };
    let guard = gate.close().unwrap();
    let (_release, hold) = tokio::sync::oneshot::channel();
    assert!(gated_tick(&gate, pass(ran.clone(), hold)).await.is_none());
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    drop(guard);

    let (release, hold) = tokio::sync::oneshot::channel();
    assert!(gated_tick(&gate, pass(ran.clone(), hold)).await.is_some());
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    let _closing = gate.close().unwrap();
    assert!(!gate.drain(Duration::from_millis(50)).await);
    release.send(()).unwrap();
    assert!(gate.drain(Duration::from_secs(5)).await);
}

#[test]
fn due_follows_the_interval_and_backs_off_after_failures() {
    let hour = 3_600_000;
    let interval = Duration::from_secs(24 * 3600);
    assert_eq!(next_due_ms(interval, None, 0, None), None, "never run: due");
    let ok = run(0, BackupOutcome::Ok);
    assert_eq!(next_due_ms(interval, Some(&ok), 0, None), Some(24 * hour));
    let failed = run(30 * hour, BackupOutcome::Failed);
    let base = 15 * 60 * 1000;
    assert_eq!(
        next_due_ms(interval, Some(&ok), 1, Some(&failed)),
        Some(30 * hour + base)
    );
    assert_eq!(
        next_due_ms(interval, Some(&ok), 3, Some(&failed)),
        Some(30 * hour + 4 * base)
    );
    assert_eq!(
        next_due_ms(interval, Some(&ok), 40, Some(&failed)),
        Some(30 * hour + 24 * hour)
    );
    assert_eq!(
        next_due_ms(interval, None, 1, Some(&failed)),
        Some(30 * hour + base)
    );
}
