use cairn_core::internal::orchestrator::integrity_sweep::*;
use cairn_core::pressure::load_admission::LoadAdmission;
use cairn_core_base::storage::{
    integrity_sweep_due, integrity_sweep_since_last, IntegritySweepOutcome, LocalDb,
};
use std::time::Duration;
use tokio::sync::watch;

mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    const HIGH: f64 = 0.95;
    const LOW: f64 = 0.25;

    async fn due_db() -> LocalDb {
        let db =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("sweep.db"))
                .await
                .unwrap();
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = NULL WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn a_loaded_host_postpones_the_sweep_until_it_cools() {
        let db = due_db().await;
        let (_tx, mut shutdown) = watch::channel(false);
        let mut script = VecDeque::from([HIGH, HIGH, LOW]);
        let run = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || {
                std::future::ready(LoadAdmission::measured_for_test(
                    script.pop_front().expect("no CPU check after admission"),
                ))
            },
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(
            run,
            SweepRun::Swept {
                outcome: IntegritySweepOutcome::Clean,
                postponed_checks: 2
            }
        );
        assert!(script.is_empty());
        assert!(
            !integrity_sweep_due(&db).await.unwrap(),
            "the sweep is stamped"
        );
    }

    #[tokio::test]
    async fn a_sweep_that_is_not_due_reads_no_cpu() {
        let db = due_db().await;
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = unixepoch() WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        let (_tx, mut shutdown) = watch::channel(false);
        let reads = AtomicUsize::new(0);
        let run = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || {
                reads.fetch_add(1, Ordering::Relaxed);
                std::future::ready(LoadAdmission::measured_for_test(LOW))
            },
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(run, SweepRun::NotDue);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn shutdown_interrupts_an_in_flight_cpu_sample() {
        let db = due_db().await;
        let (tx, mut shutdown) = watch::channel(false);
        let run = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || {
                tx.send(true).unwrap();
                std::future::pending()
            },
            Duration::from_secs(3600),
        );
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, SweepRun::ShutDown);
    }

    #[tokio::test]
    async fn shutdown_ends_a_postponement_promptly_and_records_nothing() {
        let db = due_db().await;
        let (tx, mut shutdown) = watch::channel(false);
        let wait = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || std::future::ready(LoadAdmission::measured_for_test(HIGH)),
            Duration::from_secs(3600),
        );
        let mut wait = std::pin::pin!(wait);
        tokio::select! {
            _ = &mut wait => panic!("a loaded host must not admit the sweep"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        tx.send(true).unwrap();
        let run = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("shutdown must end the wait")
            .unwrap();
        assert_eq!(run, SweepRun::ShutDown);
        assert_eq!(
            integrity_sweep_since_last(&db).await.unwrap(),
            None,
            "a postponement never stamps the sweep"
        );
        assert!(integrity_sweep_due(&db).await.unwrap());
    }
}
