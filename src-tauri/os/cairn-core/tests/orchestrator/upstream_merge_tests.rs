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

#[tokio::test]
async fn unchanged_conflicting_observation_repairs_only_linked_legacy_instructions() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;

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
    let before = "Human context and original observation.\n\n";
    let after = "\n\n## Upstreamed work\n\nKeep the fork's compatibility shim.";
    let legacy = "## What to do\n\n\
         Make the merge inside this issue's branch, resolve every conflicted path, and open \
         the pull request as usual. In the branch run\n\n\
         ```\njj new @ old-upstream\n```\n\n\
         (`jj new old-fork old-upstream` makes the same merge from the fork's tip). The commit is \
         already in the project's store as `main@upstream`.\n\n\
         ## How it lands\n\n\
         This issue's pull request lands on `main` as a two-parent merge whose second \
         parent is the upstream commit the branch merged, never as a squash, so upstream's \
         history stays an ancestor of `main` and the next sync merges only what is new. \
         A branch that does not merge upstream is refused with what to do.\n\n\
         If `main` advances before this lands, merge it into the branch as well \
         (`jj new @ main`), never rebase: upstream's commits are immutable in the store, \
         so the landing cannot carry a branch holding them onto a newer `main` (cairn/9039) \
         and refuses it until `main` is merged in.\n\n\
         When upstream advances again before this lands, Cairn adds a comment here naming the \
         new tip and its conflicted paths; you may merge that tip in too.";
    let description = format!("{before}{legacy}{after}");
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES ('p', 'default', 'Project', 'p', '/repo', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
            VALUES ('linked', 'p', 1, 'Sync with upstream', 'active', 1, 1),
                   ('unlinked', 'p', 2, 'Human issue', 'active', 1, 1);
         INSERT INTO upstream_sync_episodes
            (id, project_id, opened_at, state, reason, issue_id, issue_requested_at, posted_at,
             last_attempt_fork, last_attempt_upstream, fork_tip, upstream_tip)
            VALUES ('episode', 'p', 1, 'conflicted', '', 'linked', 1, 1,
                    'current-fork', 'current-upstream', 'current-fork', 'current-upstream');",
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE issues SET description = ?1, opening_text_is_operator = 1",
        params![description.as_str()],
    )
    .await
    .unwrap();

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
        opened_at: 1,
        issue_id: Some("linked".into()),
        posted_at: Some(1),
        last_fork: "current-fork".into(),
        last_upstream: "current-upstream".into(),
        paths: vec![],
        issue_requested_at: Some(1),
    };
    let pair = Pair {
        fork: "current-fork",
        upstream: "current-upstream",
    };
    let read_body = |issue: &'static str| {
        let db = &db;
        async move {
            db.query_opt_text(
                "SELECT description FROM issues WHERE id = ?1",
                params![issue],
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    let mut first_repair = None;
    for _ in 0..2 {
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
        )
        .await
        .unwrap();
        let body = read_body("linked").await;
        assert!(body.starts_with(before));
        assert!(body.ends_with(after));
        assert!(body.contains("cairn:~/upstream-sync"));
        assert!(!body.contains("jj new"));
        if let Some(first_repair) = &first_repair {
            assert_eq!(&body, first_repair);
        }
        first_repair = Some(body);
    }
    assert_eq!(read_body("unlinked").await, description);
    assert_eq!(
        db.query_opt_i64(
            "SELECT opening_text_is_operator FROM issues WHERE id = 'linked'",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(episode.issue_id.as_deref(), Some("linked"));
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM issues", ())
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM executions", ())
            .await
            .unwrap(),
        Some(0)
    );
}
