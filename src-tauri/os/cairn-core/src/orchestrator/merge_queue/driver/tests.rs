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
        planner::solo_reason(&planner::project(&current), &scope),
        Some(planner::SoloReason::HighRisk)
    );
}

#[tokio::test]
async fn live_main_repair_holds_ordinary_pool_m_adoption_and_publication() {
    use crate::orchestrator::merge_queue::test_repo::Repo;
    use cairn_db::storage::merge_queue::{CheckIn, EntryPriority, NewEntry};

    let repo = Repo::new();
    let base = repo.commit("README.md", "base");
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("queue-repair-hold").await);
    db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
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
        tip: base.clone(),
        settings: Default::default(),
        now_ms: 2,
        report: TickReport::default(),
    };
    let mut batches = Vec::new();
    for (branch, pool, purpose) in [
        ("agent/repair", Pool::H, BatchPurpose::MainRedFix),
        ("agent/ordinary", Pool::M, BatchPurpose::Ordinary),
    ] {
        let CheckIn::Inserted(entry) = store::check_in(
            &db,
            &NewEntry {
                project_id: "project".into(),
                issue_id: branch.into(),
                branch: branch.into(),
                head_sha: base.clone(),
                authorization_ref: "auth".into(),
                priority: EntryPriority::Ordinary,
                risk_tier: RiskTier::Ordinary,
                risk_reason: None,
                scope_json: None,
                reentry_of: None,
                fix_round: 0,
                publication_id: None,
                execution_id: None,
                node_id: None,
                submission_id: None,
                precondition: None,
                now_ms: 1,
            },
        )
        .await
        .unwrap() else {
            panic!("check in")
        };
        let BatchAssembly::Created(batch) = store::create_batch(
            &db,
            &NewBatch {
                project_id: "project".into(),
                pool,
                purpose,
                parent_batch_id: None,
                incident_ref: None,
                base_sha: base.clone(),
                entry_ids: vec![entry],
                now_ms: 1,
            },
        )
        .await
        .unwrap() else {
            panic!("create batch")
        };
        batches.push(batch);
    }
    let ordinary = driver.batch(&batches[1]).await.unwrap();
    let repair = driver.batch(&batches[0]).await.unwrap();
    assert!(driver
        .holds_for_main_red_fix(ordinary.pool, ordinary.purpose)
        .await
        .unwrap());
    assert!(matches!(
        store::seal_candidate(
            &db,
            &repair.id,
            repair.claim_generation,
            "repair",
            "tree",
            "{}",
            2
        )
        .await
        .unwrap(),
        Fenced::Applied { .. }
    ));
    let repair = driver.batch(&repair.id).await.unwrap();
    assert!(driver
        .transition(BatchTransition {
            batch_id: repair.id.clone(),
            expected_generation: repair.claim_generation,
            to: BatchState::Running,
            wait: Some(BatchWait::AwaitingResults),
            reason: None,
            entries: Vec::new(),
            outbox: Vec::new(),
            incident: None,
            now_ms: 2,
        })
        .await
        .unwrap());
    driver.adopt_queued().await.unwrap();
    let still_queued = driver.batch(&ordinary.id).await.unwrap();
    assert_eq!(still_queued.state, BatchState::Queued);
    assert!(still_queued.sealed_json.is_none());

    assert!(matches!(
        store::seal_candidate(
            &db,
            &ordinary.id,
            ordinary.claim_generation,
            "ordinary",
            "tree",
            "{}",
            2
        )
        .await
        .unwrap(),
        Fenced::Applied { .. }
    ));
    let ordinary = driver.batch(&ordinary.id).await.unwrap();
    for (batch, wait) in [
        (ordinary.clone(), BatchWait::AwaitingResults),
        (
            driver.batch(&repair.id).await.unwrap(),
            BatchWait::Publishing,
        ),
    ] {
        assert!(driver
            .transition(BatchTransition {
                batch_id: batch.id,
                expected_generation: batch.claim_generation,
                to: BatchState::Running,
                wait: Some(wait),
                reason: None,
                entries: Vec::new(),
                outbox: Vec::new(),
                incident: None,
                now_ms: 2,
            })
            .await
            .unwrap());
        let ordinary = driver.batch(&ordinary.id).await.unwrap();
        driver.publish(&ordinary).await.unwrap();
        assert_eq!(
            driver.batch(&ordinary.id).await.unwrap().state,
            BatchState::Running
        );
    }
}

#[tokio::test]
async fn stale_pool_h_persists_open_lane_before_retiring_only_when_carry_is_proven() {
    use crate::orchestrator::merge_queue::test_repo::Repo;
    use cairn_db::storage::merge_queue::{CheckIn, EntryPriority, NewEntry};

    let repo = Repo::new();
    let base = repo.commit(
        ".cairn/config.yaml",
        r#"
checks:
  heavy:
    command: cargo test
    impact: ["src/**"]
    mergeQueue: { lane: heavy }
  auxiliary:
    command: cargo check
    impact: ["config/**", "src/member.rs"]
    mergeQueue: { lane: fast }
"#,
    );
    repo.branch_from(&base, "member");
    let head = repo.commit("src/member.rs", "member");
    repo.git(&["checkout", "main"]);
    let disjoint = repo.commit_files(&[
        ("README.md", Some("docs")),
        ("config/options", Some("new auxiliary input")),
    ]);
    let intersecting = repo.commit("src/base.rs", "changed");
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("queue-carry").await);
    db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    home.path().join("search.db"),
                )
                .unwrap(),
            ),
        )),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    let script = super::testing::install(&orch);
    let mut driver = Driver {
        orch: &orch,
        project_id: "project",
        db: db.clone(),
        repo_path: repo.work.to_string_lossy().into_owned(),
        git_dir: repo.git_dir(),
        default_branch: "main".into(),
        tip: base.clone(),
        settings: Default::default(),
        now_ms: 2,
        report: TickReport::default(),
    };
    let CheckIn::Inserted(entry_id) = store::check_in(
        &db,
        &NewEntry {
            project_id: "project".into(),
            issue_id: "issue".into(),
            branch: "agent/test".into(),
            head_sha: head,
            authorization_ref: "auth".into(),
            priority: EntryPriority::Ordinary,
            risk_tier: RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            reentry_of: None,
            fix_round: 0,
            publication_id: None,
            execution_id: None,
            node_id: None,
            submission_id: None,
            precondition: None,
            now_ms: 1,
        },
    )
    .await
    .unwrap() else {
        panic!("check in")
    };

    let mut carry = CarryCache::default();
    for (tip, compatible, red) in [
        (disjoint.clone(), true, false),
        (intersecting, false, false),
        (disjoint, true, true),
    ] {
        let BatchAssembly::Created(id) = store::create_batch(
            &db,
            &NewBatch {
                project_id: "project".into(),
                pool: Pool::H,
                purpose: BatchPurpose::Ordinary,
                parent_batch_id: None,
                incident_ref: None,
                base_sha: base.clone(),
                entry_ids: vec![entry_id.clone()],
                now_ms: 2,
            },
        )
        .await
        .unwrap() else {
            panic!("create batch")
        };
        let held = driver.held(&id).await.unwrap();
        let textual = driver.screen(&base, &held).await.unwrap();
        let scope = driver.admitted_scope(&base, &textual).await.unwrap();
        let seal = driver.build_seal(textual, scope).await.unwrap().unwrap();
        let lanes = ports::sealed_lanes(&seal.scope);
        let lane = lanes.iter().find(|lane| lane.suite == "heavy").unwrap();
        let aux = lanes.iter().find(|lane| lane.suite == "auxiliary").unwrap();
        assert!(matches!(
            store::seal_candidate(
                &db,
                &id,
                0,
                &seal.candidate_sha,
                &seal.tree_oid,
                &seal.sealed_json(),
                2,
            )
            .await
            .unwrap(),
            Fenced::Applied { .. }
        ));
        store::record_lane_request(&db, &id, &lane.lane_key, &format!("request-{id}"), 2)
            .await
            .unwrap();
        store::record_lane_request(&db, &id, &aux.lane_key, &format!("aux-{id}"), 2)
            .await
            .unwrap();
        let batch = driver.batch(&id).await.unwrap();
        assert!(driver
            .transition(BatchTransition {
                batch_id: id.clone(),
                expected_generation: batch.claim_generation,
                to: BatchState::Running,
                wait: Some(BatchWait::AwaitingResults),
                reason: None,
                entries: Vec::new(),
                outbox: Vec::new(),
                incident: None,
                now_ms: 2,
            })
            .await
            .unwrap());

        driver.tip = tip;
        script.with(|state| state.carry_compatible = compatible);
        script.settle(&id, &lane.lane_key, "running", None);
        if red {
            script.settle(&id, &aux.lane_key, "running", None);
        } else {
            let observation = format!("aux-{id}");
            super::testing::record_observation(
                &db,
                "project",
                &observation,
                &seal.candidate_sha,
                &aux.suite,
                &[],
            )
            .await;
            script.settle(&id, &aux.lane_key, "succeeded", Some(&observation));
        }
        driver.stale(&mut carry).await.unwrap();
        if compatible {
            assert_eq!(driver.batch(&id).await.unwrap().state, BatchState::Running);
            assert!(carry.batches.contains_key(&id));
            let observation = if red { "carried-red" } else { "carried-green" };
            let failures: &[&str] = if red { &["failed"] } else { &[] };
            let finished = if red { aux } else { lane };
            super::testing::record_observation(
                &db,
                "project",
                observation,
                &seal.candidate_sha,
                &finished.suite,
                failures,
            )
            .await;
            script.settle(&id, &finished.lane_key, "succeeded", Some(observation));
            if red {
                driver.stale(&mut carry).await.unwrap();
            } else {
                driver.settle_running().await.unwrap();
            }
            assert_eq!(
                store::batch_lanes(&db, &id)
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|row| row.0 == finished.lane_key)
                    .unwrap()
                    .2
                    .as_deref(),
                Some(observation),
            );
        }
        assert_eq!(driver.batch(&id).await.unwrap().state, BatchState::Aborted);
        let queued = store::get_entry(&db, &entry_id).await.unwrap().unwrap();
        assert_eq!(queued.state, EntryState::Queued);
        if compatible && !red {
            driver
                .assemble(Pool::H, BatchPurpose::Ordinary, vec![queued])
                .await
                .unwrap();
            let replacement = driver
                .live()
                .await
                .unwrap()
                .pop()
                .expect("replacement batch");
            assert_eq!(replacement.base_sha, driver.tip);
            assert_eq!(replacement.state, BatchState::Running);
            let replacement_sha = replacement.candidate_sha.as_deref().unwrap();
            assert_ne!(replacement_sha, seal.candidate_sha);
            assert_eq!(
                repo.git(&["rev-parse", &format!("{replacement_sha}^")]),
                driver.tip
            );
            assert!(script
                .submitted()
                .iter()
                .any(|(id, _, _)| id == &replacement.id));
            driver
                .abort_requeue(&replacement, "test cleanup", None)
                .await
                .unwrap();
        }
        assert!(!driver
            .report
            .effects
            .iter()
            .any(|effect| matches!(effect, Effect::Published { .. })));
    }
}

async fn platform_tick(
    driver: &mut Driver<'_>,
    ids: &[String],
    now_ms: i64,
) -> Vec<store::OutboxItem> {
    platform_tick_in_pool(driver, ids, now_ms, Pool::H)
        .await
        .into_iter()
        .filter(|item| item.kind == OutboxKind::PlatformWait.as_str())
        .collect()
}

async fn platform_tick_in_pool(
    driver: &mut Driver<'_>,
    ids: &[String],
    now_ms: i64,
    pool: Pool,
) -> Vec<store::OutboxItem> {
    use super::super::scope::ScopedLane;
    use crate::config::project_settings::MergeQueueLaneRole;

    let mut scoped = Vec::new();
    for (idx, id) in ids.iter().enumerate() {
        let entry = store::get_entry(&driver.db, id).await.unwrap().unwrap();
        let mut lanes = vec![
            ("executor-windows-check", "windows"),
            ("windows-tests", "windows"),
        ];
        if idx == 1 {
            lanes.push(("macos-compile", "macos"));
        }
        scoped.push((
            entry,
            EntryScope {
                pool: Some(pool),
                platform_lanes: lanes
                    .into_iter()
                    .map(|(suite, platform)| ScopedLane {
                        suite: suite.into(),
                        platform: Some(platform.into()),
                        role: if pool == Pool::M {
                            MergeQueueLaneRole::Fast
                        } else {
                            MergeQueueLaneRole::Heavy
                        },
                        selection: None,
                    })
                    .collect(),
                ..EntryScope::default()
            },
        ));
    }
    driver.now_ms = now_ms;
    driver.report = TickReport::default();
    let mut waits = BTreeMap::new();
    let held = driver
        .holds_for_main_red_fix(pool, BatchPurpose::Ordinary)
        .await
        .unwrap();
    driver
        .plan_pool(pool, &scoped, 1, &BTreeSet::new(), held, &mut waits)
        .await
        .unwrap();
    driver.notify_platform_waits(waits).await.unwrap();
    store::due_outbox(&driver.db, now_ms, 20).await.unwrap()
}

#[tokio::test]
async fn platform_waits_recover_beyond_the_cap_and_rate_limit_notices_by_platform() {
    use crate::orchestrator::merge_queue::test_repo::Repo;
    use cairn_db::storage::merge_queue::{CheckIn, EntryPriority, NewEntry};

    const GRACE: i64 = 300_000;
    const RENOTIFY: i64 = 1_800_000;
    let repo = Repo::new();
    let base = repo.commit("README.md", "base");
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("platform-wait").await);
    db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    home.path().join("search.db"),
                )
                .unwrap(),
            ),
        )),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    let script = super::testing::install(&orch);
    let mut driver = Driver {
        orch: &orch,
        project_id: "project",
        db: db.clone(),
        repo_path: repo.work.to_string_lossy().into_owned(),
        git_dir: repo.git_dir(),
        default_branch: "main".into(),
        tip: base.clone(),
        settings: Default::default(),
        now_ms: 0,
        report: TickReport::default(),
    };
    let mut ids = Vec::new();
    for idx in 0..5 {
        let branch = format!("agent/{idx}");
        repo.branch_from(&base, &branch);
        let head = repo.commit(&format!("entry-{idx}.txt"), "change");
        let CheckIn::Inserted(id) = store::check_in(
            &db,
            &NewEntry {
                project_id: "project".into(),
                issue_id: format!("issue-{idx}"),
                branch,
                head_sha: head,
                authorization_ref: "auth".into(),
                priority: EntryPriority::Ordinary,
                risk_tier: RiskTier::Ordinary,
                risk_reason: None,
                scope_json: None,
                reentry_of: None,
                fix_round: 0,
                publication_id: None,
                execution_id: None,
                node_id: None,
                submission_id: None,
                precondition: None,
                now_ms: idx,
            },
        )
        .await
        .unwrap() else {
            panic!("check in")
        };
        ids.push(id);
    }
    script.with(|script| script.ready = false);
    assert!(platform_tick(&mut driver, &ids[..3], 100).await.is_empty());
    assert_eq!(driver.report.next_wake_ms, Some(100 + GRACE));
    for id in &ids[..3] {
        let entry = store::get_entry(&db, id).await.unwrap().unwrap();
        assert_eq!(entry.wait, Some(EntryWait::AwaitingPlatform));
        assert_eq!(entry.wait_since_ms, Some(100));
    }

    script.with(|script| script.ready = true);
    assert!(platform_tick(&mut driver, &ids[..3], 60_100)
        .await
        .is_empty());
    for id in &ids[1..3] {
        let entry = store::get_entry(&db, id).await.unwrap().unwrap();
        assert_eq!(entry.state, EntryState::Queued);
        assert_eq!((entry.wait, entry.wait_since_ms), (None, None));
    }

    store::set_entry_wait(
        &db,
        &ids[1],
        Some(EntryWait::AwaitingPlatform),
        None,
        61_000,
    )
    .await
    .unwrap();
    script.with(|script| {
        script
            .busy_lanes
            .insert("executor-windows-check@windows".into());
    });
    for now in [61_001, 61_001 + GRACE] {
        assert!(platform_tick(&mut driver, &ids[1..3], now).await.is_empty());
        for id in &ids[1..3] {
            let entry = store::get_entry(&db, id).await.unwrap().unwrap();
            assert_eq!((entry.wait, entry.wait_since_ms), (None, None));
        }
    }
    script.with(|script| script.busy_lanes.clear());

    let outage = 500_000;
    script.with(|script| script.ready = false);
    assert!(platform_tick(&mut driver, &ids[1..3], outage)
        .await
        .is_empty());
    let first = outage + GRACE;
    assert!(platform_tick(&mut driver, &ids[1..3], first - 1)
        .await
        .is_empty());
    let notices = platform_tick(&mut driver, &ids[1..3], first).await;
    assert_eq!(notices.len(), 2);
    assert_eq!(driver.report.next_wake_ms, Some(first + RENOTIFY));
    let windows = notices
        .iter()
        .find(|item| item.subject_id == "windows")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<NoticePayload>(&windows.payload_json).unwrap().text,
        "Merge queue: 2 queued entries have been waiting 5m+ for a host for windows (executor-windows-check@windows, windows-tests@windows). Read cairn:@/merge-queue for details."
    );
    assert!(notices.iter().any(|item| item.subject_id == "macos"));
    for notice in notices {
        store::mark_outbox_delivered(&db, notice.id, first)
            .await
            .unwrap();
    }
    for id in &ids[1..3] {
        let entry = store::get_entry(&db, id).await.unwrap().unwrap();
        assert_eq!(entry.wait_notified_ms, Some(first));
    }

    assert!(platform_tick(&mut driver, &ids[1..4], first + 1)
        .await
        .is_empty());
    assert!(platform_tick(&mut driver, &ids[1..4], first + GRACE + 1)
        .await
        .is_empty());
    assert_eq!(driver.report.next_wake_ms, Some(first + RENOTIFY));
    let joined = store::get_entry(&db, &ids[3]).await.unwrap().unwrap();
    assert_eq!(joined.wait_notified_ms, Some(first));
    assert!(platform_tick(&mut driver, &ids[1..4], first + RENOTIFY - 1)
        .await
        .is_empty());
    let repeated = platform_tick(&mut driver, &ids[1..4], first + RENOTIFY).await;
    assert_eq!(repeated.len(), 2);
    let windows = repeated
        .iter()
        .find(|item| item.subject_id == "windows")
        .unwrap();
    assert!(windows.payload_json.contains("3 queued entries"));
    for notice in repeated {
        store::mark_outbox_delivered(&db, notice.id, first + RENOTIFY)
            .await
            .unwrap();
    }

    let held_at = first + RENOTIFY * 2;
    let BatchAssembly::Created(repair) = store::create_batch(
        &db,
        &NewBatch {
            project_id: "project".into(),
            pool: Pool::H,
            purpose: BatchPurpose::MainRedFix,
            parent_batch_id: None,
            incident_ref: None,
            base_sha: base,
            entry_ids: vec![ids[4].clone()],
            now_ms: held_at,
        },
    )
    .await
    .unwrap() else {
        panic!("create main-red fix")
    };
    let before = script.submitted();
    script.with(|script| {
        script.ready_lanes.insert(
            "executor-windows-check@windows".into(),
            Err("cannot place lane".into()),
        );
    });
    let notices = platform_tick_in_pool(&mut driver, &ids[1..4], held_at, Pool::M).await;
    assert!(notices
        .iter()
        .all(|item| item.kind != OutboxKind::PlatformWait.as_str()
            && item.kind != OutboxKind::Notice.as_str()));
    script.with(|script| script.ready_lanes.clear());
    let notices = platform_tick_in_pool(&mut driver, &ids[1..4], held_at + GRACE, Pool::M).await;
    assert!(notices
        .iter()
        .all(|item| item.kind != OutboxKind::PlatformWait.as_str()));

    script.with(|script| script.ready = true);
    platform_tick_in_pool(&mut driver, &ids[1..4], held_at + GRACE + 1, Pool::M).await;
    for id in &ids[1..4] {
        let entry = store::get_entry(&db, id).await.unwrap().unwrap();
        assert_eq!(entry.state, EntryState::Queued);
        assert_eq!((entry.wait, entry.wait_since_ms), (None, None));
    }
    assert!(driver
        .live()
        .await
        .unwrap()
        .iter()
        .any(|batch| batch.id == repair));
    assert_eq!(script.submitted(), before);
}
