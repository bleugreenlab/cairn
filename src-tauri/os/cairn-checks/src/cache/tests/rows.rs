use super::*;

#[tokio::test]
async fn a_rerun_lane_persists_its_flaky_and_repeat_failures_with_both_attempts() {
    use crate::check_evidence::{reconcile_evidence, rerun_fixture, EvidenceClass, EvidenceInputs};
    let db = cache_db().await;
    let parsed = crate::check_parsers::parse_check_output(
        "bun run test:rust",
        &rerun_fixture::lane_output(&rerun_fixture::artifact(2)),
    )
    .unwrap();
    let mut write = observation("obs-rerun", "commit-rerun", "env-rerun");
    write.selection = Some("full".to_string());
    write.verdict = "failed".into();
    write.exit_code = 100;
    write.reusable = false;
    write.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
    record_fresh_check_observation(db.clone(), write.clone()).unwrap();

    for (id, status, flaky) in [
        (rerun_fixture::FLAKY, "passed", 1),
        (rerun_fixture::FAILS, "failed", 0),
    ] {
        let stored = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM check_test_results WHERE observation_id='obs-rerun' AND test_id=?1 AND status=?2 AND flaky=?3 AND attempt_count=2",
                (id, status, flaky),
            )
            .await
            .unwrap();
        assert_eq!(
            stored,
            Some(1),
            "{id} is stored {status}, flaky={flaky}, on attempt 2"
        );
    }
    let projection =
        get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
            .unwrap()
            .unwrap();
    let evidence = reconcile_evidence(EvidenceInputs {
        parsed: projection.verdict_result.as_ref(),
        failure_kind: projection.failure_kind.as_deref(),
        expects_enumeration: Some(true),
        persisted: Some(&projection.persisted_counts),
        reused_from: None,
        retained_tally_mismatch: None,
    });
    assert_eq!(evidence.class, EvidenceClass::Accounted, "{evidence:#?}");
    assert!(evidence.findings.is_empty());
}

#[tokio::test]
async fn an_observation_read_reconciles_its_accounting_against_the_stored_rows() {
    use crate::check_evidence::{reconcile_evidence, EvidenceClass, EvidenceInputs};
    let db = cache_db().await;
    let artifact = serde_json::json!({
        "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": "full",
        "undeclaredSkips": 0,
        "tests": [
            {"id": "crate::passes", "status": "passed", "attempts": 1, "retried": false, "flaky": false},
            {"id": "crate::also", "status": "passed", "attempts": 1, "retried": false, "flaky": false},
        ],
        "accounting": {
            "version": 1,
            "inventory": {"state": "unavailable", "reason": "nextest enumerates at run time"},
            "passes": [{
                "pass": "full", "processes": 1, "started": 2,
                "enumerated": {"passed": 2, "failed": 0, "skipped": 0, "deferred": 0},
                "unresolved": 0, "unresolvedIds": [],
                "runner": {"source": "nextest-summary", "total": 2, "passed": 2, "failed": 0, "skipped": 0, "timedOut": 0},
                "runnerReconciled": true
            }],
            "transfers": {"selfSkips": 0, "ledgerOnlySkips": 0, "tierOverlap": 0},
            "final": {"passed": 2, "failed": 0, "skipped": 0, "deferred": 0, "rows": 2, "duplicateIds": 0}
        }
    });
    let parsed = crate::check_parsers::parse_check_output(
        "bun run test:rust",
        &format!(
            "{}{artifact}",
            cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER
        ),
    )
    .unwrap();
    let row = |id: &str| CheckTestResultRow {
        test_id: id.to_string(),
        status: "passed".to_string(),
        duration_ms: Some(1),
        attempt_count: Some(1),
        failure_excerpt: None,
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: None,
        duration_approximate: false,
    };
    let mut whole = observation("obs-accounted", "commit-accounted", "env-accounted");
    whole.selection = Some("full".to_string());
    whole.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    whole.tests = vec![row("crate::also"), row("crate::passes")];
    let mut short = observation("obs-short", "commit-short", "env-short");
    short.selection = whole.selection.clone();
    short.target_results_json = whole.target_results_json.clone();
    short.tests = vec![row("crate::passes")];
    let mut flipped = observation("obs-flipped", "commit-flipped", "env-flipped");
    flipped.selection = whole.selection.clone();
    flipped.target_results_json = whole.target_results_json.clone();
    flipped.tests = vec![
        CheckTestResultRow {
            status: "failed".to_string(),
            ..row("crate::also")
        },
        row("crate::passes"),
    ];
    for write in [&whole, &short, &flipped] {
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    }

    let classify = |handle: &str| {
        let projection = get_check_result_observation_by_handle(db.clone(), "project-a", handle)
            .unwrap()
            .unwrap();
        let accounting = projection
            .verdict_result
            .as_ref()
            .and_then(|parsed| parsed.accounting.as_ref())
            .is_some();
        let evidence = reconcile_evidence(EvidenceInputs {
            parsed: projection.verdict_result.as_ref(),
            failure_kind: projection.failure_kind.as_deref(),
            expects_enumeration: None,
            persisted: Some(&projection.persisted_counts),
            reused_from: None,
            retained_tally_mismatch: None,
        });
        (accounting, evidence)
    };
    let (accounting, evidence) = classify(&whole.public_handle);
    assert!(accounting, "the compact column keeps the accounting");
    assert_eq!(evidence.class, EvidenceClass::Accounted, "{evidence:#?}");
    assert_eq!((evidence.ingested, evidence.persisted), (Some(2), Some(2)));

    let (_, evidence) = classify(&short.public_handle);
    assert_eq!(evidence.class, EvidenceClass::LostEvidence, "{evidence:#?}");
    assert_eq!((evidence.ingested, evidence.persisted), (Some(2), Some(1)));

    let (_, evidence) = classify(&flipped.public_handle);
    assert_eq!(evidence.class, EvidenceClass::Incomplete, "{evidence:#?}");
    assert_eq!((evidence.ingested, evidence.persisted), (Some(2), Some(2)));
    assert!(evidence
        .findings
        .iter()
        .any(|finding| finding.contains("status by status")));
}
#[tokio::test]
async fn a_non_cairn_projects_printed_reports_persist_every_row() {
    use crate::check_evidence::{reconcile_evidence, EvidenceInputs};
    use crate::check_parsers::parse_check_output;
    let db = cache_db().await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('arb', 'default', 'arb', 'ARB', '/tmp/arb', 1, 1);",
    )
    .await
    .unwrap();
    let reports = [
        (
            "cargo-test",
            "cargo test --test schema",
            "running 2 tests\ntest the_committed_schema_is_the_derived_one ... ok\ntest the_schema_names_its_root_and_definitions ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.03s\n\n\n\nstderr:\n   Compiling arbiter v0.1.0 (/slot)\n     Running tests/schema.rs (target/debug/deps/schema-3f589f9331f9e383)\n",
        ),
        (
            "nextest",
            "cargo nextest run",
            "        PASS [   0.004s] (1/3) arbiter tests::a\n        PASS [   0.004s] (2/3) arbiter tests::b\n        FAIL [   0.004s] (3/3) arbiter tests::c\n     Summary [   0.010s] 3 tests run: 2 passed, 1 failed, 0 skipped\n        FAIL [   0.004s] (3/3) arbiter tests::c\nerror: test run failed\n",
        ),
        (
            "vitest",
            "bunx vitest run --reporter=verbose",
            " ✓ src/a.test.ts > a > works 1ms\n × src/a.test.ts > a > breaks 2ms\n   → expected 1 to be 2\n ↓ src/a.test.ts > a > later\n\n Test Files  1 failed (1)\n      Tests  1 failed | 1 passed | 1 skipped (3)\n",
        ),
    ];
    for (name, command, output) in reports {
        let parsed = parse_check_output(command, output).unwrap();
        assert!(parsed.complete && !parsed.tests.is_empty(), "{name}");
        let mut write = observation(&format!("obs-arb-{name}"), &format!("c-{name}"), "env-arb");
        write.project_id = "arb".to_string();
        write.check_name = name.to_string();
        write.exit_code = i32::from(parsed.failed > 0);
        write.verdict = if parsed.failed > 0 {
            "failed"
        } else {
            "passed"
        }
        .to_string();
        write.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();

        let projection =
            get_check_result_observation_by_handle(db.clone(), "arb", &write.public_handle)
                .unwrap()
                .unwrap();
        let stored: Vec<&str> = projection
            .tests
            .iter()
            .map(|t| t.test_id.as_str())
            .collect();
        let mut expected: Vec<&str> = parsed.tests.iter().map(|t| t.id.as_str()).collect();
        expected.sort();
        assert_eq!(stored, expected, "{name}: every test reads back");
        let evidence = reconcile_evidence(EvidenceInputs {
            parsed: projection.verdict_result.as_ref(),
            failure_kind: projection.failure_kind.as_deref(),
            expects_enumeration: None,
            persisted: Some(&projection.persisted_counts),
            reused_from: None,
            retained_tally_mismatch: None,
        });
        let rows = Some(parsed.tests.len());
        assert_eq!(
            (evidence.ingested, evidence.persisted),
            (rows, rows),
            "{name}"
        );
        assert!(evidence.findings.is_empty(), "{name}: {evidence:#?}");
        assert!(projection.complete && projection.reusable, "{name}");
    }
}
#[tokio::test]
async fn rows_the_store_cannot_hold_revoke_the_authority_reuse_reads() {
    let db = cache_db().await;
    let claimed = r#"{"parser":"bun-test","complete":true,"selection":"unknown","passed":6,"failed":0,"skipped":0,"failures":[]}"#;
    let row = |id: String| CheckTestResultRow {
        test_id: id,
        status: "passed".to_string(),
        duration_ms: None,
        attempt_count: Some(1),
        failure_excerpt: None,
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: None,
        duration_approximate: false,
    };
    let title = "seed guards > rejects unsafe configuration";
    let mut collided = observation("obs-collided", "commit-collided", "env-collided");
    collided.check_name = "api".to_string();
    collided.target_results_json = Some(claimed.to_string());
    collided.tests = (0..6).map(|_| row(title.to_string())).collect();
    let mut distinct = observation("obs-distinct", "commit-distinct", "env-distinct");
    distinct.check_name = "api".to_string();
    distinct.target_results_json = Some(claimed.to_string());
    distinct.tests = (1..=6).map(|n| row(format!("{title} (#{n})"))).collect();
    for write in [&collided, &distinct] {
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
    }

    let reusable = |environment: &str| {
        get_reusable_check_observation_id(
            db.clone(),
            "project-a",
            "api",
            "input-rust",
            environment,
            1,
        )
        .unwrap()
    };
    assert_eq!(reusable("env-collided"), None);
    assert_eq!(reusable("env-distinct").as_deref(), Some("obs-distinct"));

    let recorded = db
        .query_all(
            "SELECT complete, reusable, non_reusable_reason FROM check_result_observations
                  WHERE id='obs-collided'",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    let (complete, reusable, reason) = recorded[0].clone();
    assert_eq!((complete, reusable), (0, 0));
    assert!(
        reason.starts_with("evidence is lost evidence: the store holds 1 rows; ingestion kept 6"),
        "{reason}"
    );

    record_fresh_check_observation(db.clone(), collided).unwrap();
}

#[tokio::test]
async fn non_reusable_fresh_result_is_visible_but_cannot_be_reused() {
    let db = cache_db().await;
    let mut failed = observation("obs-failed", "commit-failed", "env-a");
    failed.exit_code = 1;
    failed.verdict = "failed".to_string();
    failed.reusable = false;
    failed.non_reusable_reason = Some("failed verdict".to_string());
    record_fresh_check_observation(db.clone(), failed).unwrap();

    let visible = list_check_results(db.clone(), "project-a", "tree-commit-failed").unwrap();
    assert_eq!(visible.len(), 1);
    assert!(!visible[0].passed);
    assert!(
        get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1,)
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn complete_genuine_red_is_an_exact_reusable_verdict() {
    let db = cache_db().await;
    let mut failed = observation("obs-failed", "commit-failed", "env-a");
    failed.exit_code = 1;
    failed.verdict = "failed".to_string();
    failed.reusable = true;
    failed.output_tail = "assertion failed".to_string();
    record_fresh_check_observation(db.clone(), failed).unwrap();

    let hit = get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1)
        .unwrap()
        .expect("a complete genuine red is a verdict");
    assert!(!hit.passed);
    assert_eq!(hit.output_tail, "assertion failed");
}
#[tokio::test]
async fn source_observations_and_aliases_are_immutable() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();
    assert!(db
        .execute(
            "UPDATE check_result_observations SET output_tail='changed' WHERE id='obs-1'",
            ()
        )
        .await
        .is_err());
    assert!(db.execute("UPDATE check_result_commit_aliases SET disposition='cached' WHERE source_observation_id='obs-1'", ()).await.is_err());
}
#[tokio::test]
async fn deleting_a_project_cascades_observation_history() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();
    db.execute("DELETE FROM projects WHERE id='project-a'", ())
        .await
        .unwrap();
    assert!(get_check_result_observation(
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
    .is_none());
    assert!(
        get_reusable_check_observation_id(db, "project-a", "rust", "input-rust", "env-a", 1,)
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn check_result_cache_round_trips_job_id_and_cached_stamp() {
    let db = cache_db().await;
    let mut write = test_result("project-a", "input-a", "rust");
    write.job_id = Some("job-1".to_string());
    write.cached = Some(false);
    store_check_result(db.clone(), write).unwrap();

    let row = get_check_result(db.clone(), "project-a", "rust", "input-a")
        .unwrap()
        .expect("stored result should be cached");
    assert_eq!(row.job_id.as_deref(), Some("job-1"));
    assert_eq!(row.cached, Some(false));

    let mut restamp = test_result("project-a", "tree-2", "rust");
    restamp.input_hash = "input-a".to_string();
    restamp.job_id = Some("job-1".to_string());
    restamp.cached = Some(true);
    store_check_result(db.clone(), restamp).unwrap();

    let row = get_check_result(db, "project-a", "rust", "input-a")
        .unwrap()
        .expect("restamped result should remain cached");
    assert_eq!(row.cached, Some(true));
}
#[tokio::test]
async fn restamp_moves_tree_pointer_for_listing() {
    let db = cache_db().await;
    let mut r1 = test_result("project-a", "tree-1", "rust");
    r1.input_hash = "IH".to_string();
    store_check_result(db.clone(), r1).unwrap();
    assert_eq!(
        list_check_results(db.clone(), "project-a", "tree-1")
            .unwrap()
            .len(),
        1
    );

    let mut r2 = test_result("project-a", "tree-2", "rust");
    r2.input_hash = "IH".to_string();
    store_check_result(db.clone(), r2).unwrap();

    assert!(list_check_results(db.clone(), "project-a", "tree-1")
        .unwrap()
        .is_empty());
    let rows = list_check_results(db, "project-a", "tree-2").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].check_name, "rust");
}
#[tokio::test]
async fn store_check_result_replaces_red_with_later_red() {
    let db = cache_db().await;
    let mut initial = test_result("project-a", "input-a", "rust");
    initial.exit_code = 2;
    initial.passed = false;
    initial.output_tail = "first failure".to_string();
    store_check_result(db.clone(), initial).unwrap();

    let mut replacement = test_result("project-a", "input-a", "rust");
    replacement.exit_code = 1;
    replacement.passed = false;
    replacement.output_tail = "failed".to_string();
    replacement.duration_ms = 456;
    replacement.target_results_json = Some("{\"targets\":[]}".to_string());
    store_check_result(db.clone(), replacement).unwrap();

    assert!(get_check_result(db.clone(), "project-a", "rust", "input-a")
        .unwrap()
        .is_none());
    let row = list_check_results(db, "project-a", "input-a")
        .unwrap()
        .into_iter()
        .next()
        .expect("replacement should remain visible");
    assert_eq!(row.exit_code, 1);
    assert!(!row.passed);
    assert_eq!(row.output_tail, "failed");
    assert_eq!(row.duration_ms, 456);
    assert_eq!(row.target_results_json.as_deref(), Some("{\"targets\":[]}"));
}
async fn insert_row(
    db: &LocalDb,
    project_id: &str,
    tree_hash: &str,
    check_name: &str,
    passed: bool,
    output_tail: &str,
    ran_at: i64,
) {
    db.execute_script(format!(
        "INSERT INTO check_result_cache
               (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                output_tail, duration_ms, ran_at)
             VALUES ('{project_id}', '{tree_hash}', '{tree_hash}', '{check_name}', {exit}, {passed},
                '{output_tail}', 10, {ran_at});",
        exit = if passed { 0 } else { 1 },
        passed = if passed { 1 } else { 0 },
    ))
    .await
    .unwrap();
}
#[tokio::test]
async fn latest_per_check_picks_newest_tree_and_isolates_projects() {
    let db = cache_db().await;
    insert_row(&db, "project-a", "tree-old", "rust", false, "old fail", 100).await;
    insert_row(&db, "project-a", "tree-new", "rust", true, "new pass", 200).await;
    insert_row(&db, "project-a", "tree-new", "frontend", true, "fe", 150).await;
    insert_row(&db, "project-b", "tree-new", "rust", true, "other", 999).await;

    let rows = list_latest_check_results_for_project(db, "project-a").unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].check_name, "frontend");
    assert_eq!(rows[1].check_name, "rust");
    assert_eq!(rows[1].tree_hash, "tree-new");
}
#[tokio::test]
async fn latest_per_check_breaks_ran_at_ties_deterministically() {
    let db = cache_db().await;
    insert_row(&db, "project-a", "tree-aaa", "rust", false, "a", 500).await;
    insert_row(&db, "project-a", "tree-bbb", "rust", true, "b", 500).await;

    let rows = list_latest_check_results_for_project(db, "project-a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tree_hash, "tree-bbb");
}
