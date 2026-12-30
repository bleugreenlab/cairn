use super::*;

#[tokio::test]
async fn shared_publication_has_one_immutable_source() {
    let db = cache_db().await;
    let mut source = observation("publication-source", "commit-1", "env-a");
    source.publication_id = Some(uuid::Uuid::new_v4().to_string());
    record_fresh_check_observation(db.clone(), source.clone()).unwrap();
    record_fresh_check_observation(db.clone(), source.clone()).unwrap();
    let mut conflicting = source.clone();
    conflicting.id = "another-source".into();
    conflicting.public_handle = "another-public-handle".into();
    assert!(record_fresh_check_observation(db.clone(), conflicting).is_err());
    let rows = db
        .query_all(
            "SELECT id FROM check_result_observations WHERE publication_id IS NOT NULL",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(rows, vec!["publication-source".to_string()]);
}
#[tokio::test]
async fn an_observation_write_never_holds_the_address_counter() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-first", "commit-1", "env-a"))
        .unwrap();

    let holder = db.connect().await.unwrap();
    holder.execute("BEGIN CONCURRENT", ()).await.unwrap();
    holder
        .execute(
            "UPDATE address_counters SET last = last + 1
                  WHERE kind = 'check_observation' AND scope = 'project-a'",
            (),
        )
        .await
        .unwrap();
    let parsed = many_passes_result(500);
    write_fresh_check_observation(&db, red_observation("obs-held", "env-b", &parsed), 40)
        .await
        .unwrap();
    holder.execute("COMMIT", ()).await.unwrap();
    drop(holder);

    record_fresh_check_observation(db.clone(), observation("obs-after", "commit-2", "env-a"))
        .unwrap();
    let numbers = db
        .query_all(
            "SELECT id || ':' || number FROM check_result_observations ORDER BY number",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(numbers, ["obs-first:1", "obs-after:3", "obs-held:40"]);
}
fn red_observation(
    id: &str,
    environment: &str,
    parsed: &crate::check_parsers::ParsedCheckResult,
) -> FreshCheckObservationWrite {
    let mut write = observation(id, &format!("commit-{id}"), environment);
    write.exit_code = 1;
    write.verdict = "failed".to_string();
    write.selection = Some(parsed.selection.clone());
    write.target_results_json = Some(serde_json::to_string(parsed).unwrap());
    write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
    write
}
#[tokio::test]
async fn a_stored_verdict_keeps_counts_and_non_passes_but_no_plain_pass() {
    use crate::check_parsers::ParsedCheckResult;
    let db = cache_db().await;
    let parsed = many_passes_result(2_000);
    let full = serde_json::to_string(&parsed).unwrap();
    assert!(full.len() > 250_000, "{} bytes", full.len());
    record_fresh_check_observation(db.clone(), red_observation("obs-slim", "env-a", &parsed))
        .unwrap();
    let mut legacy = test_result("project-a", "input-legacy", "rust");
    legacy.target_results_json = Some(full);
    store_check_result(db.clone(), legacy).unwrap();

    for input in ["input-rust", "input-legacy"] {
        let stored = db
            .query_one(
                "SELECT target_results_json FROM check_result_cache WHERE input_hash = ?1",
                (input.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert!(stored.len() < 2_048, "{input}: {} bytes", stored.len());
        assert!(
            !stored.contains("passes_"),
            "{input}: a plain pass was kept"
        );
        let kept: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
        assert_eq!((kept.passed, kept.failed, kept.skipped), (2_001, 1, 1));
        assert_eq!(kept.failures, parsed.failures);
        let ids: Vec<&str> = kept.tests.iter().map(|test| test.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "cairn-core execution::cache::testing::breaks",
                "cairn-core decide::flaky",
                "cairn-core sandbox::nested"
            ],
            "{input}"
        );
        assert_eq!(
            kept.verdict_facts(),
            parsed.verdict_facts(),
            "{input}: every verdict surface reads the same facts"
        );
    }
}
#[tokio::test]
async fn verdicts_stored_before_and_after_the_slim_shape_are_both_served() {
    use crate::cached_result_slimming::{slim_cached_results, SlimmingBudget};
    use crate::check_parsers::ParsedCheckResult;
    let db = cache_db().await;
    let parsed = many_passes_result(300);
    let full = serde_json::to_string(&parsed).unwrap();
    for (id, environment) in [("obs-before", "env-before"), ("obs-after", "env-after")] {
        record_fresh_check_observation(db.clone(), red_observation(id, environment, &parsed))
            .unwrap();
    }
    db.execute(
        "UPDATE check_result_cache SET target_results_json = ?1
              WHERE source_observation_id = 'obs-before'",
        params![full.as_str()],
    )
    .await
    .unwrap();

    let parsed = &parsed;
    let served = |environment: &'static str| {
        let db = db.clone();
        async move {
            let hit = get_exact_reusable_check_result(
                db,
                "project-a",
                "rust",
                "input-rust",
                environment,
                1,
            )
            .unwrap()
            .unwrap_or_else(|| panic!("{environment}: the verdict is served"));
            let json = hit.target_results_json.unwrap();
            let result: ParsedCheckResult = serde_json::from_str(&json).unwrap();
            assert_eq!(
                result.verdict_facts(),
                parsed.verdict_facts(),
                "{environment}"
            );
            assert_eq!(result.failures, parsed.failures, "{environment}");
            json.len()
        }
    };
    assert_eq!(served("env-before").await, full.len());
    assert!(served("env-after").await < 2_048);

    let walk = slim_cached_results(
        &db,
        SlimmingBudget {
            pause: std::time::Duration::ZERO,
            ..SlimmingBudget::PRODUCTION
        },
    )
    .await
    .unwrap();
    assert_eq!((walk.rewritten, walk.completed), (1, true));
    assert!(served("env-before").await < 2_048);
    assert!(served("env-after").await < 2_048);
}
#[tokio::test]
async fn reusable_observation_rejects_divergent_sealed_coordinate() {
    let db = cache_db().await;
    let mut write = observation("obs-divergent", "commit-sealed", "env-a");
    write.tree_hash = "tree-from-dirty-checkout".to_string();

    record_fresh_check_observation(db.clone(), write.clone())
        .expect_err("mixed sealed and loose coordinates must not become reusable evidence");
    write.reusable = false;
    record_fresh_check_observation(db, write)
        .expect_err("diagnostic InTree writes must also match their seal");
}
#[tokio::test]
async fn an_observation_keeps_where_its_minutes_went() {
    use crate::check_parsers::CheckPhasePass;
    let db = cache_db().await;
    let mut write = observation("obs-phases", "commit-phases", "env-phases");
    write.duration_ms = 571_214;
    write.execution_warmth = Some("repositoryOnly".to_string());
    write.cell_origin = Some(ObservedCellOrigin {
        kind: "clone".to_string(),
        distance_files: Some(12),
        distance_crates: Some(3),
        class_age_ms: Some(840_000),
    });
    write.phases = Some(CheckPhases {
        origin: "executor".to_string(),
        setup_ms: 12_000,
        compile_ms: 408_000,
        test_ms: 149_735,
        doctest_ms: 0,
        publish_ms: 1_479,
        compiled_units: Some(37),
        passes: vec![CheckPhasePass {
            name: "full".to_string(),
            wall_ms: 557_735,
            compile_ms: 408_000,
            test_ms: 149_735,
            compiled_units: 37,
            local_units: None,
            compiled_crates: vec!["cairn-core".to_string()],
            summary_ms: Some(144_635),
        }],
    });
    write.build_jobs = Some(cairn_common::executor_protocol::BuildJobs {
        jobs: 4,
        ..cairn_common::executor_protocol::BuildJobs::new(8)
    });
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    let held_lanes = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM check_result_observations WHERE build_jobs = 4",
            (),
        )
        .await
        .unwrap();
    assert_eq!(held_lanes, Some(1));

    let mut divergent = write.clone();
    divergent.phases.as_mut().unwrap().test_ms += 1;
    record_fresh_check_observation(db.clone(), divergent).unwrap_err();

    let compile_share = db
        .query_opt_i64(
            "SELECT 100 * SUM(phase_compile_ms) / SUM(duration_ms)
                   FROM check_result_observations
                  WHERE phase_compile_ms IS NOT NULL AND executor_id = 'executor-1'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(compile_share, Some(71));

    let by_handle =
        get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
            .unwrap()
            .unwrap();
    assert_eq!(by_handle.phases, write.phases);
    assert_eq!(
        by_handle.execution_warmth.as_deref(),
        Some("repositoryOnly")
    );
    assert_eq!(by_handle.cell_origin, write.cell_origin);
    assert_eq!(by_handle.build_jobs, write.build_jobs);
    let mut wider = write.clone();
    wider.build_jobs = Some(cairn_common::executor_protocol::BuildJobs::new(8));
    record_fresh_check_observation(db.clone(), wider).unwrap_err();
    let mut moved_cell = write.clone();
    moved_cell.cell_origin.as_mut().unwrap().distance_files = Some(13);
    record_fresh_check_observation(db.clone(), moved_cell).unwrap_err();
    let by_commit = get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-phases",
        "rust",
        "env-phases",
        1,
        None,
        None,
        Some(10),
        0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(by_commit.phases, write.phases);
    assert_eq!(by_commit.build_jobs, write.build_jobs);

    let unmeasured = observation("obs-unmeasured", "commit-unmeasured", "env-phases");
    record_fresh_check_observation(db.clone(), unmeasured.clone()).unwrap();
    let read = get_check_result_observation_by_handle(db, "project-a", &unmeasured.public_handle)
        .unwrap()
        .unwrap();
    assert_eq!(read.build_jobs, None);
    assert_eq!(
        (read.phases, read.execution_warmth, read.cell_origin),
        (None, None, None)
    );
}
#[tokio::test]
async fn an_audited_observation_keeps_its_state_and_findings_queryable() {
    let db = cache_db().await;
    let mut write = observation("obs-audit", "commit-audit", "env-audit");
    write.plan_audit_state = Some("not-evaluated".to_string());
    write.plan_audit_note = Some("the allowlist did not parse".to_string());
    write.audit_findings.push(CheckAuditFindingRow {
        finding_id: "a.rs|wide-scan|events|aa".to_string(),
        status: "failed".to_string(),
        rule: "wide-scan".to_string(),
        table_name: "events".to_string(),
        file: "a.rs".to_string(),
        statement: "aa".to_string(),
        issue: None,
        known_shape: None,
        excerpt: Some("Rewind; Next".to_string()),
    });
    write.audit_findings.push(CheckAuditFindingRow {
        finding_id: "b.rs|range-past-blob|events|bb".to_string(),
        status: "reported".to_string(),
        rule: "range-past-blob".to_string(),
        table_name: "events".to_string(),
        file: "b.rs".to_string(),
        statement: "bb".to_string(),
        issue: None,
        known_shape: None,
        excerpt: None,
    });
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();

    let projection =
        get_check_result_observation_by_handle(db.clone(), &write.project_id, &write.public_handle)
            .unwrap()
            .expect("the observation is addressable by handle");
    assert_eq!(
        projection.plan_audit_state.as_deref(),
        Some("not-evaluated")
    );
    assert_eq!(
        projection.plan_audit_note.as_deref(),
        Some("the allowlist did not parse")
    );
    assert_eq!(
        projection.audit_findings,
        vec![write.audit_findings[0].clone()]
    );
    assert_eq!(projection.audit_reported, 1);
}
#[tokio::test]
async fn a_recorded_run_stores_rows_only_for_what_did_not_plainly_pass() {
    let db = cache_db().await;
    let mut write = observation("obs-split", "commit-split", "env-split");
    write.verdict = "failed".into();
    write.exit_code = 100;
    write.reusable = false;
    let row = |id: &str, status: &str| CheckTestResultRow {
        test_id: id.to_string(),
        status: status.to_string(),
        duration_ms: Some(400),
        attempt_count: Some(1),
        failure_excerpt: None,
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: Some(7),
        duration_approximate: false,
    };
    let plain = 40;
    write.tests = (0..plain)
        .map(|n| row(&format!("crate::pass_{n:02}"), "passed"))
        .collect();
    let kept = [
        CheckTestResultRow {
            failure_excerpt: Some("boom".into()),
            ..row("crate::z_fails", "failed")
        },
        CheckTestResultRow {
            skip_reason: Some("jj-unavailable".into()),
            duration_ms: None,
            started_offset_ms: None,
            ..row("crate::z_skips", "skipped")
        },
        CheckTestResultRow {
            flaky: true,
            attempt_count: Some(2),
            ..row("crate::z_flaky", "passed")
        },
    ];
    write.tests.extend(kept.iter().cloned());
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();

    let rows = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM check_test_results WHERE observation_id='obs-split'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        Some(kept.len() as i64),
        "M rows, none for a plain pass"
    );
    let set = db
        .query_opt_i64(
            "SELECT passed FROM check_observation_passes WHERE observation_id='obs-split'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(set, Some(plain as i64), "one row holds the N plain passes");

    let loaded =
        get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
            .unwrap()
            .unwrap();
    assert_eq!(
        loaded.persisted_counts,
        ObservationTestCounts {
            passed: plain + 1,
            failed: 1,
            skipped: 1,
            deferred: 0,
            self_skipped: 1
        }
    );
    assert_eq!(loaded.tests.len(), plain + kept.len());
    for test in &loaded.tests {
        match kept.iter().find(|kept| kept.test_id == test.test_id) {
            Some(kept) => assert_eq!(test, kept),
            None => {
                assert_eq!(test.status, "passed");
                assert!(test.duration_approximate);
                let duration = test.duration_ms.unwrap();
                assert!((380..=420).contains(&duration), "{duration} ms");
            }
        }
    }
    let passed_page = get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-split",
        &write.check_name,
        "env-split",
        write.result_schema_version,
        Some("passed"),
        Some("pass_1"),
        Some(5),
        2,
    )
    .unwrap()
    .unwrap();
    assert_eq!(passed_page.test_total, 10, "pass_10 to pass_19");
    let names: Vec<&str> = passed_page
        .tests
        .iter()
        .map(|t| t.test_id.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "crate::pass_12",
            "crate::pass_13",
            "crate::pass_14",
            "crate::pass_15",
            "crate::pass_16"
        ]
    );

    record_fresh_check_observation(db.clone(), write).unwrap();
}
#[tokio::test]
async fn a_fast_tier_observation_keeps_its_deferrals_out_of_test_results() {
    let db = cache_db().await;
    let mut write = observation("obs-fast", "commit-fast", "env-fast");
    write.selection = Some("fast".to_string());
    write.deferred_count = 1;
    write.tests.push(CheckTestResultRow {
        test_id: "crate::slow".to_string(),
        status: "deferred".to_string(),
        duration_ms: Some(1_001),
        attempt_count: Some(1),
        failure_excerpt: None,
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: None,
        duration_approximate: false,
    });
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();

    let in_results = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM check_test_results WHERE observation_id='obs-fast' AND test_id='crate::slow'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(in_results, Some(0), "a deferral is not a test result");
    let passed = db
        .query_opt_i64(
            "SELECT passed FROM check_observation_passes WHERE observation_id='obs-fast'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(passed, Some(1), "the plain pass is in the pass set");

    let by_handle =
        get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
            .unwrap()
            .expect("the observation is citable by its handle");
    assert_eq!(by_handle.selection.as_deref(), Some("fast"));
    assert_eq!(by_handle.deferred_count, 1);
    assert_eq!(by_handle.persisted_counts.passed, 1);
    assert_eq!(by_handle.persisted_counts.deferred, 1);
    assert_eq!(by_handle.persisted_counts.total(), 2);
    let statuses: Vec<_> = by_handle
        .tests
        .iter()
        .map(|t| (t.test_id.as_str(), t.status.as_str()))
        .collect();
    assert_eq!(
        statuses,
        vec![("crate::passes", "passed"), ("crate::slow", "deferred")]
    );

    let deferred_page = get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-fast",
        "rust",
        "env-fast",
        1,
        Some("deferred"),
        None,
        Some(10),
        0,
    )
    .unwrap()
    .expect("the commit coordinate resolves");
    assert_eq!(deferred_page.persisted_counts, by_handle.persisted_counts);
    assert_eq!(deferred_page.test_total, 1);
    assert_eq!(deferred_page.tests[0].test_id, "crate::slow");

    let error = db
        .execute_script(
            "INSERT INTO check_test_results(observation_id, test_id, status, flaky)
                 VALUES ('obs-fast', 'crate::slow', 'passed', 0);",
        )
        .await
        .expect_err("a deferred test cannot also pass");
    assert!(error.to_string().contains("deferred"), "{error}");
}

#[tokio::test]
async fn fresh_observation_records_tests_alias_and_hot_identity_atomically() {
    let db = cache_db().await;
    let observation = observation("obs-1", "commit-1", "env-a");
    let public_handle = observation.public_handle.clone();
    record_fresh_check_observation(db.clone(), observation).unwrap();
    let loaded = get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-1",
        "rust",
        "env-a",
        1,
        None,
        None,
        Some(100),
        0,
    )
    .unwrap()
    .expect("fresh alias");
    assert_eq!(loaded.disposition, "fresh");
    assert_eq!(loaded.observation_id, "obs-1");
    let permalink = get_check_result_observation_by_handle(db.clone(), "project-a", &public_handle)
        .unwrap()
        .expect("the public handle resolves the exact immutable row");
    assert_eq!(permalink.observation_id, "obs-1");
    assert_eq!(loaded.tests.len(), 1);
    assert_eq!(loaded.tests[0].test_id, "crate::passes");
    assert_eq!(
        get_reusable_check_observation_id(
            db.clone(),
            "project-a",
            "rust",
            "input-rust",
            "env-a",
            1
        )
        .unwrap()
        .as_deref(),
        Some("obs-1")
    );
    assert!(get_reusable_check_observation_id(
        db.clone(),
        "project-a",
        "rust",
        "input-rust",
        "env-b",
        1
    )
    .unwrap()
    .is_none());
    assert!(
        get_reusable_check_observation_id(db, "project-a", "rust", "input-rust", "env-a", 2)
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn check_result_transfer_notice_and_every_outcome_survive_recording() {
    use crate::check_parsers::parse_check_output;
    let db = cache_db().await;
    let notice = "Check result transfer: 1 excerpts truncated; 102400 bytes dropped; result bound 4194304 bytes";
    let tests: Vec<_> = (0..300).map(|index| serde_json::json!({
        "id": format!("crate case::{index:05}"),
        "status": if index == 299 { "failed" } else { "passed" },
        "durationMs": index,
        "failureMessage": if index == 299 { Some("panic\n… 102400 bytes elided …\nassertion tail") } else { None }
    })).collect();
    let artifact = serde_json::json!({
        "schemaVersion": 1, "parser": "nextest", "complete": true,
        "selection": "full", "tests": tests, "report": notice
    });
    let parsed = parse_check_output(
        "bun run test:rust",
        &format!("CAIRN_CHECK_RESULT_JSON={artifact}"),
    )
    .unwrap();
    let mut write = observation("obs-transfer", "commit-transfer", "env-a");
    write.exit_code = 1;
    write.verdict = "failed".into();
    write.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
    let handle = write.public_handle.clone();
    record_fresh_check_observation(db.clone(), write).unwrap();
    let loaded = get_check_result_observation_by_handle(db, "project-a", &handle)
        .unwrap()
        .unwrap();
    assert_eq!(loaded.tests.len(), 300);
    assert_eq!(loaded.persisted_counts.passed, 299);
    assert_eq!(loaded.persisted_counts.failed, 1);
    assert_eq!(
        loaded.verdict_result.as_ref().unwrap().transfer_notice(),
        Some(notice)
    );
    let mut stored: Vec<_> = loaded
        .tests
        .iter()
        .map(|row| (row.test_id.clone(), row.status.clone(), row.duration_ms))
        .collect();
    stored.sort();
    let mut expected: Vec<_> = parsed
        .tests
        .iter()
        .map(|row| CheckTestResultRow::from(row).as_stored())
        .map(|row| (row.test_id, row.status, row.duration_ms))
        .collect();
    expected.sort();
    assert_eq!(stored, expected);
    assert!(loaded.tests.iter().any(|row| row
        .failure_excerpt
        .as_deref()
        .is_some_and(|excerpt| excerpt.contains("bytes elided"))));
}
#[tokio::test]
async fn global_observation_counts_name_self_skips_separately_from_ignored_rows() {
    let db = cache_db().await;
    let mut write = observation("obs-self-skips", "commit-self-skips", "env-a");
    let mut ignored = write.tests[0].clone();
    ignored.test_id = "crate::ignored".into();
    ignored.status = "skipped".into();
    write.tests[0].status = "skipped".into();
    write.tests[0].skip_reason = Some("team-schema-replay".into());
    write.tests.push(ignored);
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    let by_handle =
        get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
            .unwrap()
            .unwrap();
    let empty_page = get_check_result_observation(
        db,
        "project-a",
        "commit-self-skips",
        "rust",
        "env-a",
        1,
        Some("passed"),
        None,
        Some(1),
        100,
    )
    .unwrap()
    .unwrap();
    assert!(empty_page.tests.is_empty());
    assert_eq!(empty_page.test_total, 0);
    assert_eq!(empty_page.persisted_counts, by_handle.persisted_counts);
    assert_eq!(
        empty_page.persisted_counts,
        ObservationTestCounts {
            skipped: 2,
            self_skipped: 1,
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn main_incident_source_is_atomic_with_the_canonical_observation() {
    let db = cache_db().await;
    let mut invalid = observation("main-invalid", "commit-invalid", "env-a");
    invalid.cadence = "main".into();
    invalid.tests[0].status = "unknown".into();
    assert!(record_fresh_check_observation(db.clone(), invalid).is_err());
    assert_eq!(
        db.query_one("SELECT COUNT(*) FROM main_incident_sources", (), |row| row
            .i64(0))
            .await
            .unwrap(),
        0
    );

    db.execute_batch(
        "CREATE TRIGGER reject_main_source BEFORE INSERT ON main_incident_sources
             BEGIN SELECT RAISE(ABORT,'source write failure'); END;",
    )
    .await
    .unwrap();
    let mut blocked = observation("main-source-blocked", "commit-blocked", "env-a");
    blocked.cadence = "main".into();
    assert!(record_fresh_check_observation(db.clone(), blocked).is_err());
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM check_result_observations WHERE id='main-source-blocked'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        0,
        "source failure must roll back canonical observation"
    );
    db.execute_batch("DROP TRIGGER reject_main_source;")
        .await
        .unwrap();

    let mut valid = observation("main-valid", "commit-valid", "env-a");
    valid.cadence = "main".into();
    record_fresh_check_observation(db.clone(), valid.clone()).unwrap();
    record_fresh_check_observation(db.clone(), valid).unwrap();
    let sources = crate::incident_sources::pending_sources(&db, 10, i64::MAX)
        .await
        .unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(
        sources[0].draft.observation_id.as_deref(),
        Some("main-valid")
    );
    db.execute(
        "DELETE FROM check_result_observations WHERE id='main-valid'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM check_result_observations WHERE id='main-valid'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        1,
        "pending source retains its canonical observation"
    );
    crate::incident_sources::finish_source(&db, "project-a", "observation:main-valid", None, 99)
        .await
        .unwrap();
    db.execute(
        "DELETE FROM check_result_observations WHERE id='main-valid'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM check_result_observations WHERE id='main-valid'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        0,
        "processed source no longer holds retention"
    );
}
#[tokio::test]
async fn invalid_test_row_rolls_back_entire_fresh_observation() {
    let db = cache_db().await;
    let mut invalid = observation("obs-invalid", "commit-invalid", "env-a");
    invalid.tests[0].status = "unknown".to_string();
    assert!(record_fresh_check_observation(db.clone(), invalid).is_err());
    assert!(get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-invalid",
        "rust",
        "env-a",
        1,
        None,
        None,
        Some(100),
        0,
    )
    .unwrap()
    .is_none());
    assert!(
        get_reusable_check_observation_id(db, "project-a", "rust", "input-rust", "env-a", 1,)
            .unwrap()
            .is_none()
    );
}
