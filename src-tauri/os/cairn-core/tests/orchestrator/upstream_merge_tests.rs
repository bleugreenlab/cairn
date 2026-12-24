use cairn_core::internal::orchestrator::upstream_merge::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

#[test]
fn a_pair_is_settled_only_by_what_would_block_it_again() {
    for state in [Blocked::Conflicted, Blocked::Unrelated] {
        assert!(Blocked::settles_its_pair(state.as_str(), true), "{state:?}");
    }
    assert!(
        !Blocked::settles_its_pair(Blocked::Failed.as_str(), false),
        "a failure is attempted again after a restart"
    );
    assert!(Blocked::settles_its_pair(Blocked::Policy.as_str(), false));
    assert!(
        !Blocked::settles_its_pair(Blocked::Policy.as_str(), true),
        "a policy block lifts with the policy"
    );
}

#[test]
fn only_a_readable_disabled_policy_lets_a_sync_land() {
    assert!(policy_lets_sync_land(r#"{"version":1,"state":"disabled"}"#));
    assert!(!policy_lets_sync_land(
        r#"{"version":1,"state":"enabled","approval_enrollment_id":"phone"}"#
    ));
    assert!(!policy_lets_sync_land("not json"));
}

#[tokio::test]
async fn upstream_sync_futures_stay_small() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    // WHY: measured; these bound future state, not total stack use, and each debug
    // poll frame pays about twice the sum of the child futures it awaits inline.
    const SYNC_STATE: usize = 8 * 1024;
    const ISSUE_CREATION_STATE: usize = 12 * 1024;
    fn check(name: &str, limit: usize, future: impl std::future::Future) {
        let bytes = std::mem::size_of_val(&future);
        assert!(
            bytes <= limit,
            "{name} holds {bytes} bytes of future state (limit {limit})"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(dir.path().join("sync.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(dir.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        dir.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .build();

    let consent = Consent {
        key: "p".into(),
        repo: dir.path().to_path_buf(),
        full_name: "up/repo".into(),
        branch: "main".into(),
        can_land: true,
    };
    let mut episode = EpisodeRow {
        id: "episode".into(),
        state: Blocked::Conflicted.as_str().into(),
        reason: String::new(),
        opened_at: 0,
        issue_id: None,
        posted_at: None,
        last_fork: "fork".into(),
        last_upstream: "upstream".into(),
        paths: vec![],
        issue_requested_at: None,
    };
    let pair = Pair {
        fork: "fork",
        upstream: "upstream",
    };
    check(
        "sync_issue",
        SYNC_STATE,
        sync_issue(
            &orch,
            &db,
            "p",
            &consent,
            "main",
            &episode,
            pair,
            &[],
            false,
        ),
    );
    check(
        "settle_effects",
        SYNC_STATE,
        settle_effects(
            &orch,
            &db,
            "p",
            &consent,
            "main",
            &mut episode,
            pair,
            &[],
            false,
        ),
    );
    check(
        "block",
        SYNC_STATE,
        block(
            &orch,
            &db,
            "p",
            &consent,
            "main",
            Blocked::Conflicted,
            String::new(),
            pair,
            &[],
        ),
    );
    check("attempt", SYNC_STATE, attempt(&orch, &db, "p"));
    check(
        "create_issue_in_project",
        ISSUE_CREATION_STATE,
        cairn_core::issues::mutations::create_issue_in_project(
            &orch,
            "p",
            String::new(),
            None,
            None,
            None,
            None,
            None,
            cairn_core_base::issues::authorship::installation_machine_authorship("installation", 1)
                .unwrap(),
        ),
    );
}
