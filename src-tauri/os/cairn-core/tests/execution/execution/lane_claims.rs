use cairn_core::execution::lane_claims::*;
use std::sync::Arc;
use std::time::Duration;

mod tests {
    use super::*;

    const PATIENT: Duration = Duration::from_secs(10);

    fn key(check: &str, input: &str) -> LaneKey {
        LaneKey {
            project_id: "project-a".into(),
            check_name: check.into(),
            input_hash: input.into(),
        }
    }

    fn elsewhere(check: &str, commit: &str) -> ClaimedElsewhere {
        ClaimedElsewhere {
            check_name: check.into(),
            commit: commit.into(),
        }
    }

    async fn promptly<T>(wait: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .expect("the wait should have returned promptly")
    }

    #[tokio::test]
    async fn a_wave_never_waits_on_its_own_claims() {
        let registry = Arc::new(LaneClaims::default());
        let mut fold = registry.open_wave("job-a");
        fold.claim([key("migrations", "k2")], "h2");
        let seen =
            promptly(fold.await_other_waves_for_test(&[key("migrations", "k2")], PATIENT)).await;
        assert!(seen.is_empty());
    }

    #[tokio::test]
    async fn the_wait_ends_when_the_claimant_releases_and_names_its_commit() {
        let registry = Arc::new(LaneClaims::default());
        let mut head = registry.open_wave("job-a");
        head.claim([key("migrations", "k2")], "h2");
        let mut fold = registry.open_wave("job-a");
        fold.claim([key("migrations", "k1")], "h1");

        let released = cairn_common::task::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(head);
        });
        let seen =
            promptly(fold.await_other_waves_for_test(&[key("migrations", "k2")], PATIENT)).await;
        released.await.unwrap();
        assert_eq!(seen, vec![elsewhere("migrations", "h2")]);
    }

    #[tokio::test]
    async fn a_sibling_still_planning_is_waited_out() {
        let registry = Arc::new(LaneClaims::default());
        let mut head = registry.open_wave("job-a");
        let mut fold = registry.open_wave("job-a");
        fold.claim([], "h1");

        let planned = cairn_common::task::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            head.claim([key("migrations", "k2")], "h2");
            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(head);
        });
        let seen =
            promptly(fold.await_other_waves_for_test(&[key("migrations", "k2")], PATIENT)).await;
        planned.await.unwrap();
        assert_eq!(seen, vec![elsewhere("migrations", "h2")]);
    }

    #[tokio::test]
    async fn another_jobs_planning_is_not_waited_on() {
        let registry = Arc::new(LaneClaims::default());
        let _elsewhere = registry.open_wave("job-b");
        let mut fold = registry.open_wave("job-a");
        fold.claim([], "h1");
        assert!(
            promptly(fold.await_other_waves_for_test(&[key("migrations", "k2")], PATIENT))
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_released_claim_stops_blocking() {
        let registry = Arc::new(LaneClaims::default());
        let mut head = registry.open_wave("job-a");
        head.claim([key("migrations", "k2")], "h2");
        head.release_for_test(key("migrations", "k2"));
        let mut fold = registry.open_wave("job-a");
        fold.claim([], "h1");
        assert!(
            promptly(fold.await_other_waves_for_test(&[key("migrations", "k2")], PATIENT))
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn the_wait_is_bounded() {
        let registry = Arc::new(LaneClaims::default());
        let mut head = registry.open_wave("job-a");
        head.claim([key("migrations", "k2")], "h2");
        let mut fold = registry.open_wave("job-a");
        fold.claim([], "h1");
        let seen = promptly(
            fold.await_other_waves_for_test(&[key("migrations", "k2")], Duration::from_millis(40)),
        )
        .await;
        assert_eq!(seen, vec![elsewhere("migrations", "h2")]);
        drop(head);
    }

    #[tokio::test]
    async fn two_folds_waiting_on_each_other_do_not_deadlock() {
        let registry = Arc::new(LaneClaims::default());
        let mut first = registry.open_wave("job-a");
        first.claim([key("fmt", "a")], "h1");
        let mut second = registry.open_wave("job-b");
        second.claim([key("fmt", "b")], "h2");

        let one = cairn_common::task::spawn(async move {
            first
                .await_other_waves_for_test(&[key("fmt", "b")], Duration::from_secs(30))
                .await
        });
        let two = cairn_common::task::spawn(async move {
            second
                .await_other_waves_for_test(&[key("fmt", "a")], Duration::from_secs(30))
                .await
        });
        promptly(async {
            one.await.unwrap();
            two.await.unwrap();
        })
        .await;
    }
}
