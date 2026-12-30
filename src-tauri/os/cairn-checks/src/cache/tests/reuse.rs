use super::*;

#[tokio::test]
async fn a_lane_keeps_the_verdict_over_a_newer_attempt_that_produced_none() {
    async fn frontend_lanes(db: &LocalDb) -> Vec<crate::verdict::LaneRow> {
        db.read(|conn| {
            Box::pin(async move {
                let input_hashes = std::collections::HashMap::from([(
                    "frontend".to_string(),
                    "input".to_string(),
                )]);
                let governing = ConfigRevision::InTreeCommit("commit".into());
                list_check_results_for_inputs_conn(
                    conn,
                    "project-a",
                    &Default::default(),
                    HeadVerdictKeys {
                        base_lint: None,
                        tree_hash: "tree",
                        input_hashes: &input_hashes,
                        job_id: "job-1",
                        commit_sha: "commit",
                        base_commit: None,
                        earlier_builds: &[],
                        governing_revision: &governing,
                        expected_toolchain: "",
                    },
                )
                .await
            })
        })
        .await
        .unwrap()
    }
    use cairn_db::storage::retention::{run_rules, Eviction, EvictorBudget, EvictorState};
    for (pass_at, infra_at) in [(100, 200), (200, 100)] {
        let db = cache_db().await;
        db.execute_script(
            "INSERT INTO jobs (id,project_id,status,uri_segment,node_name,created_at,updated_at)
                VALUES ('job-1','project-a','running','b','b',1,1);",
        )
        .await
        .unwrap();
        db.execute_script(format!(
            "
                INSERT INTO check_result_cache
                   (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                    output_tail, duration_ms, ran_at, job_id, cached, failure_kind,
                    environment_fingerprint)
                 VALUES
                   ('project-a', 'tree', 'input', 'frontend', 0, 1, 'ok', 10, {pass_at},
                    'job-1', 0, NULL, 'env-local'),
                   ('project-a', 'tree', 'input', 'frontend', 1, 0,
                    'cloud catalog lookup returned HTTP 404', 10, {infra_at}, 'job-1', 0,
                    'infrastructure', 'env-fedora');
                "
        ))
        .await
        .unwrap();

        let report = run_rules(
            &db,
            chrono::Utc::now().timestamp(),
            EvictorBudget::PRODUCTION,
            &mut EvictorState::default(),
            &[Eviction::OldCheckCache],
        )
        .await;
        assert!(report.rules[0].error.is_none(), "{report}");
        let lanes = frontend_lanes(&db).await;
        assert_eq!(lanes.len(), 1);
        assert!(lanes[0].row.passed, "the pass answers the lane");
        assert_eq!(lanes[0].row.failure_kind, None);
        assert_eq!(
            lanes[0]
                .newer_attempt
                .as_ref()
                .map(|attempt| attempt.ran_at),
            (infra_at > pass_at).then_some(infra_at),
            "only an attempt newer than the verdict is noted"
        );
        db.execute_script("UPDATE jobs SET status='complete' WHERE id='job-1';")
            .await
            .unwrap();
        let report = run_rules(
            &db,
            chrono::Utc::now().timestamp(),
            EvictorBudget::PRODUCTION,
            &mut EvictorState::default(),
            &[Eviction::OldCheckCache],
        )
        .await;
        assert!(report.rules[0].error.is_none(), "{report}");
        assert!(frontend_lanes(&db).await.is_empty());
    }
}
#[tokio::test]
async fn pass_is_monotonic_and_preserves_provenance_against_late_red() {
    let db = cache_db().await;
    let mut pass = test_result("project-a", "input-monotonic", "rust");
    pass.executor_id = Some("executor-a".to_string());
    pass.executor_device_id = Some("device-a".to_string());
    pass.executor_connection_generation = Some(7);
    pass.executor_cell_id = Some("slot-a".to_string());
    pass.executor_lease_epoch = Some(9);
    pass.executor_started_at_unix_ms = Some(100);
    pass.executor_finished_at_unix_ms = Some(200);
    pass.toolchain_fingerprint = Some("rustc=test;bun=test".to_string());
    store_check_result(db.clone(), pass).unwrap();

    let mut red = test_result("project-a", "input-monotonic", "rust");
    red.passed = false;
    red.exit_code = 1;
    red.output_tail = "late failure".to_string();
    red.executor_id = Some("executor-b".to_string());
    store_check_result(db.clone(), red).unwrap();

    let row = get_check_result(db.clone(), "project-a", "rust", "input-monotonic")
        .unwrap()
        .expect("pass remains reusable");
    assert!(row.passed);
    assert_eq!(row.executor_id.as_deref(), Some("executor-a"));
    assert_eq!(row.executor_device_id.as_deref(), Some("device-a"));
    assert_eq!(row.executor_connection_generation, Some(7));
    assert_eq!(row.executor_cell_id.as_deref(), Some("slot-a"));
    assert_eq!(row.executor_lease_epoch, Some(9));
    assert_eq!(row.executor_started_at_unix_ms, Some(100));
    assert_eq!(row.executor_finished_at_unix_ms, Some(200));
    assert_eq!(
        row.toolchain_fingerprint.as_deref(),
        Some("rustc=test;bun=test")
    );

    let attributed =
        list_check_results_for_executor_generation(db, "project-a", "executor-a", 7).unwrap();
    assert_eq!(attributed.len(), 1);
    assert_eq!(attributed[0].input_hash, "input-monotonic");
}
#[tokio::test]
async fn reusable_lookup_honors_declared_platform_and_returns_source_identity() {
    let db = cache_db().await;
    let source = observation("obs-trust", "commit-trust", "declared-env");
    record_fresh_check_observation(db.clone(), source).unwrap();

    let reused = get_reusable_check_result(
        db,
        ReusableCheckLookup {
            governing_revision: &ConfigRevision::InTreeCommit("test".into()),
            project_id: "project-a",
            check_name: "rust",
            input_hash: "input-rust",
            verdict_platforms: &["macos".into(), "linux".into()],
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: "declared-env",
            result_schema_version: 1,
        },
    )
    .unwrap()
    .expect("linux is in the declared trust set");
    assert_eq!(reused.source_observation_id, "obs-trust");
    assert_eq!(reused.environment_fingerprint, "declared-env");
}
#[tokio::test]
async fn a_qualified_platform_is_answered_only_by_its_recorded_architecture() {
    for (recorded, qualified_answers) in [
        (Some("x86_64"), true),
        (Some("aarch64"), false),
        (None, false),
    ] {
        let db = cache_db().await;
        let mut source = observation("obs-arch", "commit-a", "declared-env");
        source.verdict_platform = Some("linux".into());
        source.verdict_arch = recorded.map(str::to_string);
        record_fresh_check_observation(db.clone(), source).unwrap();
        let revision = ConfigRevision::InTreeCommit("commit-a".into());
        let answers = |platforms: &[&str]| {
            let platforms: Vec<String> = platforms.iter().map(|p| p.to_string()).collect();
            let lookup = || ReusableCheckLookup {
                governing_revision: &revision,
                project_id: "project-a",
                check_name: "rust",
                input_hash: "input-rust",
                verdict_platforms: &platforms,
                executor_ids: None,
                check_semantics_id: cairn_checkenv::check_semantics_identity(),
                verdict_environment_hash: "declared-env",
                result_schema_version: 1,
            };
            (
                get_reusable_check_result(db.clone(), lookup())
                    .unwrap()
                    .is_some(),
                get_exact_check_observation(db.clone(), lookup(), "commit-a", "tree-commit-a")
                    .unwrap()
                    .is_some(),
            )
        };
        assert_eq!(answers(&["linux"]), (true, true), "{recorded:?}");
        for platforms in [&["linux/x86_64"][..], &["linux/x86_64", "macos"]] {
            assert_eq!(
                answers(platforms),
                (qualified_answers, qualified_answers),
                "{recorded:?} for {platforms:?}"
            );
        }
    }
}

async fn reused_by_key_and_exactly(
    runner_build: Option<&str>,
    semantics: Option<&str>,
) -> (Arc<LocalDb>, Option<String>, bool) {
    let db = cache_db().await;
    let mut source = observation("obs-build", "commit-a", "declared-env");
    source.environment_fingerprint = "older-executor-fingerprint".into();
    source.runner_build_id = runner_build.map(str::to_string);
    source.check_semantics_id = semantics.map(str::to_string);
    record_fresh_check_observation(db.clone(), source).unwrap();
    let revision = ConfigRevision::InTreeCommit("commit-a".into());
    let platforms = ["linux".to_string()];
    let lookup = || ReusableCheckLookup {
        governing_revision: &revision,
        project_id: "project-a",
        check_name: "rust",
        input_hash: "input-rust",
        verdict_platforms: &platforms,
        executor_ids: None,
        check_semantics_id: cairn_checkenv::check_semantics_identity(),
        verdict_environment_hash: "declared-env",
        result_schema_version: 1,
    };
    let by_key = get_reusable_check_result(db.clone(), lookup())
        .unwrap()
        .map(|reused| reused.source_observation_id);
    let exact = get_exact_check_observation(db.clone(), lookup(), "commit-a", "tree-commit-a")
        .unwrap()
        .is_some();
    (db, by_key, exact)
}

#[tokio::test]
async fn another_build_with_the_same_check_semantics_answers() {
    let (_, by_key, exact) = reused_by_key_and_exactly(
        Some("source-v1:another-build"),
        Some(cairn_checkenv::check_semantics_identity()),
    )
    .await;
    assert_eq!(by_key.as_deref(), Some("obs-build"));
    assert!(exact, "the exact-head gate reads the same identity");
}

#[tokio::test]
async fn the_same_build_under_other_check_semantics_does_not_answer() {
    let (_, by_key, exact) = reused_by_key_and_exactly(
        Some(cairn_checkenv::implementation_identity()),
        Some("semantics-v1:other"),
    )
    .await;
    assert_eq!(by_key, None);
    assert!(!exact);
}

#[tokio::test]
async fn a_row_without_check_semantics_is_surfaced_only_through_its_build() {
    let (db, by_key, exact) = reused_by_key_and_exactly(Some("source-v1:legacy-build"), None).await;
    assert_eq!(by_key, None);
    assert!(!exact);
    assert_eq!(
        earlier_semantics_at_tree(db, "project-a", "tree-commit-a", "commit-a").unwrap(),
        vec!["source-v1:legacy-build".to_string()]
    );
}

#[tokio::test]
async fn reusable_lookup_honors_a_requested_platform_and_machine() {
    let db = cache_db().await;
    let mut source = observation("obs-mac", "commit-mac", "declared-env");
    source.verdict_platform = Some("macos".into());
    source.executor_id = Some("executor-mac".into());
    record_fresh_check_observation(db.clone(), source).unwrap();
    let lookup = |platforms: &'static [&'static str], ids: Option<Vec<String>>| {
        let platforms: Vec<String> = platforms.iter().map(|p| p.to_string()).collect();
        get_reusable_check_result(
            db.clone(),
            ReusableCheckLookup {
                governing_revision: &ConfigRevision::InTreeCommit("test".into()),
                project_id: "project-a",
                check_name: "rust",
                input_hash: "input-rust",
                verdict_platforms: &platforms,
                executor_ids: ids.as_deref(),
                check_semantics_id: cairn_checkenv::check_semantics_identity(),
                verdict_environment_hash: "declared-env",
                result_schema_version: 1,
            },
        )
        .unwrap()
        .map(|reused| reused.source_observation_id)
    };

    assert_eq!(
        lookup(&["linux", "macos"], None).as_deref(),
        Some("obs-mac")
    );
    assert_eq!(
        lookup(&["linux"], None),
        None,
        "a Linux request ignores macOS evidence"
    );
    assert_eq!(
        lookup(&["linux", "macos"], Some(vec!["executor-mac".into()])).as_deref(),
        Some("obs-mac")
    );
    assert_eq!(
        lookup(&["linux", "macos"], Some(vec!["executor-other".into()])),
        None,
        "a named machine is not answered by its sibling"
    );
    assert_eq!(
        lookup(&["linux", "macos"], Some(Vec::new())),
        None,
        "a name no machine carries admits nothing"
    );
}
