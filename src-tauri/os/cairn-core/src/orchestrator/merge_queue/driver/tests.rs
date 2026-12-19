use super::*;

#[test]
fn every_outbox_kind_round_trips_and_landing_follow_ups_are_phased() {
    for kind in OutboxKind::ALL {
        assert_eq!(OutboxKind::parse(kind.as_str()), Some(kind));
    }
    assert_eq!(
        OutboxKind::ConfirmedEjection.as_str(),
        store::CONFIRMED_EJECTION
    );
    assert_eq!(OutboxKind::AbortBatch.as_str(), store::ABORT_BATCH);
    let phase = |kind: OutboxKind| kind.phase();
    assert!(phase(OutboxKind::Promote) < phase(OutboxKind::FollowBaseAdvance));
    assert!(phase(OutboxKind::FollowBaseAdvance) < phase(OutboxKind::AcceptedReceipt));
    assert_eq!(
        phase(OutboxKind::AcceptedReceipt),
        phase(OutboxKind::RiskOutcome)
    );
    assert_eq!(phase(OutboxKind::Notice), None);
}

#[test]
fn infrastructure_backoff_doubles_from_thirty_seconds_to_half_an_hour() {
    assert_eq!(infrastructure_backoff_ms(1), 30_000);
    assert_eq!(infrastructure_backoff_ms(2), 60_000);
    assert_eq!(infrastructure_backoff_ms(6), 960_000);
    assert_eq!(infrastructure_backoff_ms(7), 1_800_000);
    assert_eq!(infrastructure_backoff_ms(40), 1_800_000);
    assert_eq!(redelivery_ms(0), 10_000);
    assert_eq!(redelivery_ms(30), 3_600_000);
}

#[test]
fn a_zero_context_diff_yields_paths_and_new_side_hunks() {
    let diff = parse_diff(
        "diff --git a/src/a.rs b/src/a.rs\n\
         --- a/src/a.rs\n\
         +++ b/src/a.rs\n\
         @@ -3 +3,2 @@ fn f() {\n\
         -x\n+y\n+z\n\
         diff --git a/gone.rs b/gone.rs\n\
         --- a/gone.rs\n\
         +++ /dev/null\n\
         @@ -1,2 +0,0 @@\n",
    );
    assert_eq!(
        diff.paths.iter().map(String::as_str).collect::<Vec<_>>(),
        ["gone.rs", "src/a.rs"]
    );
    assert_eq!(
        diff.hunks,
        vec![Hunk {
            path: "src/a.rs".into(),
            start: 3,
            end: 4
        }]
    );
}

#[test]
fn a_failure_names_its_platform_lane_or_the_shared_one() {
    use crate::config::project_settings::MergeQueueLaneRole;
    let lane = |platform: Option<&str>| super::super::scope::ScopedLane {
        suite: "rust-tests".into(),
        role: MergeQueueLaneRole::Heavy,
        selection: None,
        platform: platform.map(str::to_string),
    };
    let named = LaneRef {
        suite: "rust-tests".into(),
        platform: "windows".into(),
    };
    assert!(lane_matches(&lane(None), &named));
    assert!(lane_matches(&lane(Some("windows")), &named));
    assert!(!lane_matches(&lane(Some("macos")), &named));
}

#[tokio::test]
async fn legacy_scope_is_reclassified_persisted_and_planned_solo() {
    use crate::orchestrator::merge_queue::test_repo::Repo;
    use cairn_db::storage::merge_queue::{CheckIn, EntryPriority, NewEntry};

    let repo = Repo::new();
    let base = repo.commit("README.md", "base");
    let head = repo.commit("src-tauri/verification-specs/tests/specs.rs", "protected");
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("queue-risk").await);
    db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
    let new = NewEntry {
        project_id: "project".into(), issue_id: "issue".into(), branch: "agent/test".into(),
        head_sha: head, authorization_ref: "auth".into(), priority: EntryPriority::Ordinary,
        risk_tier: RiskTier::Ordinary, risk_reason: None,
        scope_json: Some(r#"{"pool":"m","allScopeBarrier":false,"lanes":[],"identifierRules":[],"proof":{"kind":"noLanes"}}"#.into()),
        reentry_of: None, fix_round: 0, publication_id: None, execution_id: None,
        node_id: None, submission_id: None, precondition: None, now_ms: 1,
    };
    let CheckIn::Inserted(id) = store::check_in(&db, &new).await.unwrap() else {
        panic!("check in")
    };
    let before = store::get_entry(&db, &id).await.unwrap().unwrap();
    let home = tempfile::tempdir().unwrap();
    let state = Arc::new(cairn_core_base::db::DbState::new(
        db.clone(),
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search.db"))
                .unwrap(),
        ),
    ));
    let orch = Orchestrator::builder(
        state,
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    let mut driver = Driver {
        orch: &orch,
        project_id: "project",
        db: db.clone(),
        repo_path: repo.work.to_string_lossy().into_owned(),
        git_dir: repo.git_dir(),
        default_branch: "main".into(),
        tip: base,
        settings: Default::default(),
        now_ms: 2,
        report: TickReport::default(),
    };
    let scope = driver
        .scopes(std::slice::from_ref(&before))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    assert!(scope.protected_risk);
    let persisted = store::get_entry(&db, &id).await.unwrap().unwrap();
    assert_eq!(persisted.risk_tier, RiskTier::High);
    assert_eq!(
        persisted.risk_reason.as_deref(),
        Some(store::PROTECTED_RISK_REASON)
    );
    let (current, scope) = planning_entry(before, scope);
    assert_eq!(current.risk_tier, RiskTier::High);
    assert_eq!(
        planner::solo_reason(&current, &scope),
        Some(planner::SoloReason::HighRisk)
    );
}
