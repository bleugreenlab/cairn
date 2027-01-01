use cairn_checks::failure::CheckFailureKind;
use cairn_checks::status::lane::lane_existence;
use cairn_checks::status::lane::row_evidence;
use cairn_checks::status::lane::test_status;
use cairn_checks::status::lane::with_unsupported_lanes;
use cairn_checks::status::lane::NodeCheckState;
use cairn_checks::status::lane::NodeCheckStatus;
use cairn_checks::status::lane::WaveCadence;
use cairn_checks::status::range::attribute_reuse;
use cairn_checks::status::wake::format_check_wake_body;
use cairn_checks::status::wording::format_status_annotation;
use cairn_checks::status::wording::observation_citations;
use cairn_checks::status::wording::observation_citations_sql;
use cairn_checks::status::wording::status_from_row;
use cairn_checks::status::wording::unrecorded_output_tail;
use cairn_checks::verdict::testing::{died_row, parsed_json, verdict_row};
use cairn_config::project_source::ConfigRevision;
use cairn_core::config::project_settings::CheckPolicy;
use cairn_core::config::project_settings::CheckWhen;
use cairn_core::execution::cache::CheckResultCacheEntry;
use cairn_core::execution::check_parsers::ParsedCheckResult;
use cairn_core::execution::checks_status::*;
use cairn_core::execution::checks_turn_end::WavePlan;
use cairn_core_base::storage::RowExt;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn wake_reports_a_recorded_lint_result_without_a_base_verdict() {
    use cairn_checks::lint_baseline::fixture::{record_unverified_lint_observation, REASON};

    let db = cairn_core::execution::cache::testing::cache_db().await;
    record_unverified_lint_observation(&db);
    let observation = cairn_core::execution::cache::get_check_result_observation_by_id(
        db,
        "project-a",
        "obs-lint",
    )
    .unwrap()
    .unwrap();
    let row = CheckResultCacheEntry::standing_for_observation("project-a", (&observation).into());
    let wake = wake([row]).unwrap();
    assert!(
        wake.contains(&format!("⊘ rust-lint — unverified — {REASON}")),
        "{wake}"
    );
}

#[tokio::test]
async fn citations_name_each_numbered_observation_of_the_project_only() {
    let db = cairn_core_base::storage::migrated_test_db("citations.db").await;
    const COLUMNS: &str =
        "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,
            check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,
            parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail) VALUES";
    db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','cairn','/unused',1,1),('q','w','Q','other','/unused',1,1);
             {COLUMNS} ('red','p','060f1aee6d1690b4a17493abe12558ad51027309','t','rust-tests','i','e',1,'failed',1,1,1,1,1,1,'review',''),
                     ('foreign','q','060f1aee6d1690b4a17493abe12558ad51027309','t','rust-tests','i','e',0,'passed',1,1,1,1,1,1,'review','');"
        ))
        .await
        .unwrap();
    for chunk in 0..4 {
        let rows = (0..500)
            .map(|i| {
                format!(
                    "('o{}','p','sha','t','rust-tests','i','e',0,'passed',1,1,1,1,1,1,'review','')",
                    chunk * 500 + i
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        db.execute_script(format!("{COLUMNS} {rows};"))
            .await
            .unwrap();
    }
    db.execute_script(format!(
            "DROP TRIGGER check_result_observations_number;
             {COLUMNS} ('unnumbered','p','060f1aee6d1690b4a17493abe12558ad51027309','t','rust-tests','i','e',0,'passed',1,1,1,1,1,1,'review','');"
        ))
        .await
        .unwrap();
    let number: i64 = db
        .query_one(
            "SELECT number FROM check_result_observations WHERE id='red'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let citations = observation_citations(
        &db,
        "p",
        "cairn",
        vec![
            "red".into(),
            "foreign".into(),
            "unnumbered".into(),
            "absent".into(),
        ],
    )
    .await;
    assert_eq!(
        citations,
        HashMap::from([(
            "red".to_string(),
            format!("[rust-tests@060f1aee6d16](cairn://p/cairn/check-observations/{number})")
        )])
    );
    let plan = db
        .query_all(
            format!("EXPLAIN QUERY PLAN {}", observation_citations_sql(3)),
            cairn_db::turso::params!["p", "red", "foreign", "unnumbered"],
            |row| row.text(3),
        )
        .await
        .unwrap()
        .join("\n");
    assert!(
        plan.contains("USING INDEX sqlite_autoindex_check_result_observations_1 (id=?)"),
        "{plan}"
    );
    assert!(
        !plan.contains("idx_check_result_observations_number"),
        "{plan}"
    );
}

#[test]
fn a_new_review_wave_never_reads_a_retained_previous_wave_log() {
    let previous_wave_log = "previous head: test failed";
    for started in [false, true] {
        assert_eq!(
            unrecorded_output_tail(CheckWhen::Review, started, || {
                panic!("must not read retained log: {previous_wave_log}")
            }),
            None
        );
    }
    assert_eq!(
        unrecorded_output_tail(CheckWhen::Write, false, || panic!("not started")),
        None
    );
    assert_eq!(
        unrecorded_output_tail(CheckWhen::Write, true, || Some(
            "current write output".into()
        )),
        Some("current write output".into())
    );
    let mut current = verdict_row("rust", false);
    current.output_tail = "current head: test failed".into();
    current.passed = false;
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &current,
        None,
        None,
    );
    assert!(status
        .output_tail
        .unwrap()
        .contains("current head: test failed"));
}

#[test]
fn a_check_this_build_cannot_run_is_an_unsupported_lane_with_its_notice() {
    let mut older = cairn_core::models::CheckVocabulary::this_build();
    older.when.retain(|word| word != "landing");
    let declared: serde_yaml::Value =
        serde_yaml::from_str("command: cargo check\nwhen: landing\npolicy: gate\n").unwrap();
    let cairn_core::models::DeclaredCheck::Unsupported(unsupported) =
        cairn_core::models::read_declared_check(declared, &older).unwrap()
    else {
        panic!("`when: landing` is unsupported without the variant");
    };
    let set = BTreeMap::from([("landing-compile".to_string(), unsupported)]);

    let lanes = with_unsupported_lanes(Vec::new(), "job", &set);
    assert_eq!(lanes.len(), 1);
    let lane = &lanes[0];
    assert_eq!(lane.state, NodeCheckState::Unsupported);
    assert_eq!(lane.when, "landing");
    assert_eq!(lane.policy, "gate");
    let notice = format_status_annotation(lane).unwrap();
    let json = serde_json::to_value(lane).unwrap();
    assert_eq!(json["state"], "unsupported");
    assert_eq!(json["notice"], serde_json::Value::String(notice));
}

#[test]
fn a_recorded_wave_plan_keeps_the_checks_this_build_cannot_run() {
    let mut older = cairn_core::models::CheckVocabulary::this_build();
    older.when.retain(|word| word != "landing");
    let declared: serde_yaml::Value =
        serde_yaml::from_str("command: cargo check\nwhen: landing\npolicy: gate\n").unwrap();
    let cairn_core::models::DeclaredCheck::Unsupported(unsupported) =
        cairn_core::models::read_declared_check(declared, &older).unwrap()
    else {
        panic!("`when: landing` is unsupported without the variant");
    };
    let plan = WavePlan {
        changed_paths: None,
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: "head".to_string(),
        base: "base".to_string(),
        tree_hash: "tree".to_string(),
        checks: Default::default(),
        applicable_names: Default::default(),
        whole_suite_hashes: Default::default(),
        input_hashes: Default::default(),
        expected_toolchain: "rustc=r;bun=1.4.4".to_string(),
        unsupported: BTreeMap::from([("landing-compile".to_string(), unsupported)]),
    };

    let recorded: WavePlan = serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
    assert_eq!(recorded, plan);

    let before_the_field: WavePlan = serde_json::from_str(
            r#"{"head":"h","base":"b","treeHash":"t","checks":{},"applicableNames":[],"inputHashes":{}}"#,
        )
        .unwrap();
    assert!(before_the_field.unsupported.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_live_polls_for_one_job_compute_once() {
    let cache = Arc::new(NodeCheckStatusCache::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(11));
    let mut readers = Vec::new();
    for _ in 0..11 {
        let cache = cache.clone();
        let calls = calls.clone();
        let barrier = barrier.clone();
        readers.push(cairn_common::task::spawn(async move {
            barrier.wait().await;
            cache
                .get_or_compute_live("job", || {
                    let calls = calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Some(Vec::new())
                    }
                })
                .await
        }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Some(Vec::new()));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    cache.invalidate("job", "check-settlement");
    cache
        .get_or_compute("job", || {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Some(Vec::new())
            }
        })
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn settled_projection_coalesces_concurrent_misses_and_reuses_warm_value() {
    let cache = Arc::new(NodeCheckStatusCache::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for _ in 0..16 {
        let cache = cache.clone();
        let calls = calls.clone();
        readers.push(cairn_common::task::spawn(async move {
            cache
                .get_or_compute("job", || {
                    let calls = calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        tokio::task::yield_now().await;
                        Some(Vec::new())
                    }
                })
                .await
        }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap(), Some(Vec::new()));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    assert_eq!(
        cache
            .get_or_compute("job", || async {
                panic!("warm projection recomputed");
            })
            .await,
        Some(Vec::new())
    );
}

#[tokio::test]
async fn invalidation_during_compute_retries_new_generation() {
    let cache = Arc::new(NodeCheckStatusCache::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let reader = {
        let cache = cache.clone();
        let calls = calls.clone();
        let entered = entered.clone();
        let release = release.clone();
        cairn_common::task::spawn(async move {
            cache
                .get_or_compute("job", || {
                    let calls = calls.clone();
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        let call = calls.fetch_add(1, Ordering::SeqCst);
                        if call == 0 {
                            entered.notify_one();
                            release.notified().await;
                        }
                        Some(Vec::new())
                    }
                })
                .await
        })
    };
    entered.notified().await;
    cache.invalidate("job", "test-boundary");
    release.notify_one();
    assert_eq!(reader.await.unwrap(), Some(Vec::new()));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn project_result_invalidates_every_bound_job_but_not_other_projects() {
    let cache = NodeCheckStatusCache::default();
    let calls = AtomicUsize::new(0);
    for (job, project) in [("a", "project"), ("b", "project"), ("c", "other")] {
        cache.bind_project(job, project);
        cache
            .get_or_compute(job, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Some(Vec::new())
            })
            .await;
    }
    cache.invalidate_project_results("project");
    for job in ["a", "b", "c"] {
        cache
            .get_or_compute(job, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Some(Vec::new())
            })
            .await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 5);
}

#[test]
fn a_lane_names_the_observation_its_verdict_row_projects() {
    let mut row = verdict_row("rust-tests", false);
    row.source_observation_id = Some("obs-1".to_string());
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &row,
        None,
        None,
    );
    assert_eq!(status.observation_id.as_deref(), Some("obs-1"));
    assert_eq!(
        serde_json::to_value(&status).unwrap()["observationId"],
        "obs-1"
    );

    let infra = verdict_row("rust-tests", false);
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &infra,
        None,
        None,
    );
    assert_eq!(status.observation_id, None);
    assert!(!format_status_annotation(&status)
        .unwrap_or_default()
        .contains("evicted"));

    for passed in [false, true] {
        let mut retained = rust_lint_row(passed, true, &[]);
        retained.source_observation_evicted = true;
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &retained,
            None,
            None,
        );
        assert_eq!(status.observation_id, None);
        assert_eq!(
            status.state,
            if passed {
                NodeCheckState::Passed
            } else {
                NodeCheckState::Failed
            }
        );
        assert!(format_status_annotation(&status)
            .unwrap()
            .contains("source observation evicted by retention"));
    }
}

fn wake(rows: impl IntoIterator<Item = CheckResultCacheEntry>) -> Option<String> {
    let lanes: Vec<LaneRow> = rows.into_iter().map(LaneRow::from).collect();
    format_check_wake_body(&lanes, &[], &[], &BTreeMap::new(), &HashMap::new(), None)
}

#[test]
fn a_lane_that_named_no_failure_carries_its_output_tail() {
    let mut failing = verdict_row("typecheck", false);
    failing.output_tail =
        "src/a.ts(3,1): error TS2322: Type 'string' is not assignable.".to_string();

    let body = wake([failing]).unwrap();

    assert!(
        body.contains("    src/a.ts(3,1): error TS2322"),
        "the tail is indented under its lane: {body}"
    );
}

#[test]
fn an_open_submission_lane_is_counted_beside_a_failing_one() {
    let lanes = [LaneRow::from(verdict_row("typecheck", false))];
    let open = ("rust-tests".to_string(), "how it stands".to_string());

    let body = format_check_wake_body(
        &lanes,
        &[open],
        &[],
        &BTreeMap::new(),
        &HashMap::new(),
        None,
    )
    .unwrap();

    assert!(
        body.contains("1 of 2 failing, 1 without a verdict"),
        "{body}"
    );
    assert!(
        body.contains("\u{2298} rust-tests \u{2014} how it stands"),
        "{body}"
    );
}

#[test]
fn a_clean_run_says_so_in_one_line() {
    wake([verdict_row("lint", true), verdict_row("api", true)]).unwrap();

    assert!(
        wake([]).is_none(),
        "no recorded verdict leaves the caller its reference-only line"
    );
}

#[test]
fn an_unverified_status_carries_the_reason_its_verdict_gave() {
    for (parser, selection, complete, passed, skipped, declared, expected) in [
        (
            "vitest",
            "full",
            false,
            7_692,
            8,
            None,
            "test enumeration was incomplete",
        ),
        (
            "vitest",
            "full",
            true,
            0,
            8,
            None,
            "no tests ran; 8 skipped",
        ),
        ("vitest", "full", true, 0, 0, None, "no tests ran"),
        (
            "vitest",
            "empty",
            true,
            0,
            0,
            None,
            "no tests matched the selection",
        ),
        (
            "rust-lint",
            "full",
            false,
            0,
            0,
            None,
            "the lint did not run to completion",
        ),
        (
            "vitest",
            "full",
            false,
            7_692,
            8,
            Some("ran on a stale checkout"),
            "ran on a stale checkout",
        ),
    ] {
        let mut row = verdict_row("lane", true);
        let mut parsed: ParsedCheckResult =
            serde_json::from_str(&parsed_json(passed, &[])).unwrap();
        parsed.parser = parser.to_string();
        parsed.selection = selection.to_string();
        parsed.complete = complete;
        parsed.skipped = skipped;
        parsed.unverified = declared.map(str::to_string);
        row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());

        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        assert_eq!(status.state, NodeCheckState::Unverified);
        assert_eq!(
            format_status_annotation(&status),
            Some(format!("unverified \u{2014} {expected}"))
        );
        assert_eq!(
            serde_json::to_value(&status).unwrap()["unverifiedReason"],
            serde_json::json!(expected)
        );
    }
}

#[test]
fn a_declared_unverified_green_is_its_own_non_verdict_and_a_red_stays_red() {
    let declared = "runtime bun 1.3.13 ≠ pinned 1.4.4";
    let reason = || UnverifiedReason::Declared(declared.to_string());
    let parsed: ParsedCheckResult = serde_json::from_str(&format!(
            r#"{{"parser":"bun-test","passed":0,"failed":0,"skipped":0,"failures":[],"unverified":"{declared}"}}"#
        ))
        .unwrap();

    let mut row = verdict_row("api", true);
    row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Write,
        &row,
        None,
        None,
    );
    assert_eq!(status.state, NodeCheckState::Unverified);
    assert_eq!(status.declared_unverified.as_deref(), Some(declared));
    assert_eq!(
        lane_existence(&status, WaveCadence::default()),
        Some(LaneExistence::Unverified(reason())),
        "the lane projection keeps the declaration"
    );
}

#[test]
fn a_lane_row_carries_the_shared_evidence_classification() {
    let mut row = verdict_row("rust-tests", true);
    let parsed: ParsedCheckResult = serde_json::from_str(&parsed_json(0, &[])).unwrap();
    row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    let evidence = row_evidence(&row, Some(&parsed), Some(true));
    assert!(evidence.fresh);
    row.cached = Some(true);
    let reused = row_evidence(&row, Some(&parsed), Some(true));
    assert!(!reused.fresh);
    assert_eq!(reused.class, evidence.class);
    let value = serde_json::to_value(&reused).unwrap();
    assert_eq!(value["fresh"], serde_json::json!(false));
    assert!(value["class"].is_string());
}

#[test]
fn exit_code_only_status_distinguishes_non_test_commands_from_test_runners() {
    use cairn_core::execution::check_evidence::EvidenceClass;

    for (command, passed, state, class, annotation) in [
        (
            "bun run fmt && cargo clippy --workspace --all-targets",
            true,
            NodeCheckState::Passed,
            EvidenceClass::NoEnumerationExpected,
            Some("1.0s"),
        ),
        (
            "cargo test -p cairn-core --lib",
            true,
            NodeCheckState::Unverified,
            EvidenceClass::NoResultAuthority,
            Some("unverified — the command produced no structured coverage result"),
        ),
        (
            "bun run fmt && cargo clippy --workspace --all-targets",
            false,
            NodeCheckState::Failed,
            EvidenceClass::NoEnumerationExpected,
            None,
        ),
    ] {
        let row = verdict_row("lane", passed);
        let status = status_from_row(
            "job",
            None,
            Some(command),
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        assert_eq!(status.state, state, "{command}");
        assert_eq!(status.evidence.as_ref().unwrap().class, class, "{command}");
        assert_eq!(status.duration_ms, Some(1_000));
        assert_eq!(format_status_annotation(&status).as_deref(), annotation);
        assert_eq!(
            status.passed, None,
            "exit status must not invent test counts"
        );
    }
}

#[test]
fn non_test_command_expectation_preserves_structured_warnings_and_unattempted_status() {
    let mut declared = verdict_row("lint", true);
    declared.target_results_json = Some(
            r#"{"parser":"tsc","passed":0,"failed":0,"skipped":0,"failures":[],"unverified":"unfit environment"}"#
                .to_string(),
        );
    let mut incomplete_test = verdict_row("tests", true);
    let mut parsed: ParsedCheckResult = serde_json::from_str(&parsed_json(3, &[])).unwrap();
    parsed.complete = false;
    incomplete_test.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    let mut unattempted = verdict_row("lint", false);
    unattempted.failure_kind = Some(CheckFailureKind::NotPlaceable.as_str().to_string());
    for row in [
        rust_lint_row(true, false, &[]),
        declared,
        incomplete_test,
        unattempted,
    ] {
        let status = status_from_row(
            "job",
            None,
            Some("cargo clippy"),
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        assert_eq!(status.state, NodeCheckState::Unverified, "{status:?}");
        if row.failure_kind.is_some() {
            assert_eq!(status.duration_ms, None);
        }
    }
}

#[test]
fn a_success_without_a_canonical_result_is_unverified_but_tsc_is_verified() {
    let row = verdict_row("lint", true);
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &row,
        None,
        None,
    );
    assert_eq!(status.state, NodeCheckState::Unverified);

    let mut tsc = verdict_row("typecheck", true);
    let parsed = ParsedCheckResult {
        schema_version: 1,
        complete: true,
        selection: "full".into(),
        tests: vec![],
        undeclared_skips: 0,
        parser: "tsc".into(),
        passed: 0,
        failed: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        skipped: 0,
        failures: vec![],
        unverified: None,
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    };
    tsc.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &tsc,
        None,
        None,
    );
    assert_eq!(status.state, NodeCheckState::Passed);
}

fn rust_lint_row(passed: bool, complete: bool, failures: &[&str]) -> CheckResultCacheEntry {
    let mut row = verdict_row("rust-lint", passed);
    row.target_results_json = Some(
        serde_json::to_string(&ParsedCheckResult {
            schema_version: 1,
            complete,
            selection: "unknown".to_string(),
            tests: vec![],
            undeclared_skips: 0,
            parser: cairn_core::execution::check_parsers::RUST_LINT_PARSER.to_string(),
            passed: 0,
            failed: failures.len(),
            skipped: 0,
            suite_failures: 0,
            phases: None,
            deferred: 0,
            report: Some("✓ clippy: no findings in files your diff changed".to_string()),
            failures: failures
                .iter()
                .map(|name| cairn_core::execution::check_parsers::CheckFailure {
                    name: name.to_string(),
                    message: None,
                })
                .collect(),
            unverified: None,
            lint_findings: None,
            target_triple: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        })
        .unwrap(),
    );
    row
}

fn annotate(row: &CheckResultCacheEntry) -> (NodeCheckState, String) {
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        row,
        None,
        None,
    );
    let annotation = format_status_annotation(&status).unwrap_or_default();
    (status.state, annotation)
}

#[test]
fn unknown_executor_name_is_a_warning_and_does_not_borrow_an_older_green() {
    let mut green = verdict_row("lint", true);
    green.ran_at = 1;
    let cause = "Configuration error: Unknown executor.name 'old-name'. Enrolled names: new-name.";
    let mut warning = died_row("lint", CheckFailureKind::UnknownExecutorName, 2);
    warning.output_tail = cause.into();
    let lane = select_lane_row([green.clone(), warning.clone()]).unwrap();
    assert_eq!(lane.row, warning);
    assert_eq!(
        annotate(&warning),
        (NodeCheckState::Unverified, cause.to_string())
    );
    let rollup = wake([warning.clone()]).unwrap();
    assert!(rollup.contains(cause), "{rollup}");
    assert!(rollup.contains("no lane holds a verdict"), "{rollup}");
    assert!(!rollup.contains("not placeable"), "{rollup}");
    green.ran_at = 3;
    assert_eq!(
        select_lane_row([green.clone(), warning]).unwrap().row,
        green
    );
}

#[test]
fn a_complete_rust_lint_pass_reads_as_a_pass() {
    let (state, annotation) = annotate(&rust_lint_row(true, true, &[]));
    assert_eq!(state, NodeCheckState::Passed);
    assert_eq!(annotation, "1.0s");
}

#[test]
fn a_passing_typecheck_stays_verified_and_reads_as_its_duration() {
    let mut row = verdict_row("typecheck", true);
    row.target_results_json = Some(
        r#"{"parser":"tsc","complete":false,"passed":0,"failed":0,"skipped":0,"failures":[]}"#
            .to_string(),
    );
    let (state, annotation) = annotate(&row);
    assert_eq!(state, NodeCheckState::Passed);
    assert_eq!(annotation, "1.0s");
}

const LINT_REPORT: &str = "❌ clippy: 1 finding(s) in files your diff changed (lint every file you touch)\n  b.rs:2  clippy::needless_clone  redundant clone\n  ℹ 15 finding(s) in files your diff did not change (not gating)\n❌ rustfmt: formatting drift in 1 file(s) — run `bun run fmt` to fix.\n  a.rs:1";

fn rust_lint_red_with_report(lead: &str) -> CheckResultCacheEntry {
    let mut row = rust_lint_row(
        false,
        true,
        &["b.rs:2 clippy::needless_clone", "a.rs:1 rustfmt"],
    );
    let mut parsed: ParsedCheckResult =
        serde_json::from_str(row.target_results_json.as_deref().unwrap()).unwrap();
    parsed.report = Some(LINT_REPORT.to_string());
    row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
    row.output_tail = format!(
            "{lead}{LINT_REPORT}\n\nFinal output:\n    Checking crate-7 v0.1.0\nerror: script \"check:rust\" exited with code 1"
        );
    row
}

#[test]
fn a_rust_lint_red_renders_its_report_on_checks_and_the_wake() {
    let row = rust_lint_red_with_report("");
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &row,
        None,
        None,
    );
    assert_eq!(status.output_tail.as_deref(), Some(LINT_REPORT));
}

#[test]
fn a_classified_rust_lint_red_keeps_its_evidence_ahead_of_the_report() {
    let lead = "sccache corruption\nEvidence:\nmemory map must have a non-zero length\n\n";
    let row = rust_lint_red_with_report(lead);
    let status = status_from_row(
        "job",
        None,
        None,
        CheckPolicy::Advisory,
        CheckWhen::Review,
        &row,
        None,
        None,
    );
    let excerpt = status.output_tail.unwrap();
    assert!(
        excerpt.starts_with("sccache corruption\nEvidence:"),
        "{excerpt}"
    );
    assert!(excerpt.ends_with("  a.rs:1"), "{excerpt}");
    assert!(!excerpt.contains("Final output:"), "{excerpt}");
}

#[test]
fn a_verdict_from_another_tree_renders_cached_and_one_from_this_tree_does_not() {
    let mut foreign_green = verdict_row("rust-lint", true);
    foreign_green.tree_hash = "tree-source".to_string();
    let mut foreign_red = verdict_row("lint", false);
    foreign_red.tree_hash = "tree-source".to_string();
    let mut own = verdict_row("rust-tests", true);
    own.tree_hash = "tree-head".to_string();

    let rows: Vec<CheckResultCacheEntry> = attribute_reuse(
        vec![foreign_green.into(), foreign_red.into(), own.into()],
        "tree-head",
    )
    .into_iter()
    .map(|lane| lane.row)
    .collect();
    assert_eq!(rows[1].cached, Some(true));
    assert_eq!(
        rows[2].cached,
        Some(false),
        "this head's own run stays fresh"
    );
}

#[test]
fn a_row_becomes_suppressed_only_at_the_bound() {
    let mut row = CheckResultCacheEntry {
        source_observation_id: None,
        source_observation_evicted: false,
        project_id: "project-a".to_string(),
        tree_hash: "tree".to_string(),
        input_hash: "ih".to_string(),
        check_name: "rust".to_string(),
        exit_code: 1,
        passed: false,
        output_tail: "sccache died".to_string(),
        duration_ms: 1,
        ran_at: 1,
        target_results_json: None,
        job_id: None,
        cached: None,
        failure_kind: Some("infrastructure".to_string()),
        infra_failure_streak: cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND - 1,
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        toolchain_fingerprint: None,
        defined_by_commit_sha: Some("commit-a".to_string()),
        governing_revision: Some(ConfigRevision::InTreeCommit("commit-a".to_string())),
    };
    assert_eq!(
        status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None
        )
        .suppressed_after,
        None
    );

    row.infra_failure_streak = cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND;
    assert_eq!(
        status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None
        )
        .suppressed_after,
        Some(cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND)
    );
}

fn lane(name: &str, state: NodeCheckState) -> NodeCheckStatus {
    test_status(name, "advisory", "review", state)
}

fn with_tests(mut lane: NodeCheckStatus, selection: &str, passed: usize) -> NodeCheckStatus {
    lane.parser = Some("nextest".into());
    lane.selection = Some(selection.into());
    lane.complete = Some(true);
    lane.passed = Some(passed);
    lane.failed = Some(0);
    lane.skipped = Some(0);
    lane
}

fn rust_lint(selection: &str, complete: bool) -> NodeCheckStatus {
    let mut lane = lane("rust-lint", NodeCheckState::Unverified);
    lane.parser = Some("rust-lint".into());
    lane.selection = Some(selection.into());
    lane.complete = Some(complete);
    lane.passed = Some(0);
    lane.failed = Some(0);
    lane.skipped = Some(0);
    lane
}

#[test]
fn every_lane_state_maps_to_its_existence() {
    let idle = WaveCadence::default();
    let reviewing = WaveCadence::reviewing_for_test();
    let died = |kind: &str, after: Option<i64>| {
        let mut lane = lane("rust-tests", NodeCheckState::Failed);
        lane.failure_kind = Some(kind.into());
        lane.suppressed_after = after;
        lane
    };
    let incomplete = {
        let mut lane = with_tests(lane("rust-tests", NodeCheckState::Unverified), "full", 4);
        lane.complete = Some(false);
        lane
    };
    let cases: Vec<(NodeCheckStatus, WaveCadence, Option<LaneExistence>)> = vec![
        (
            with_tests(lane("rust-tests", NodeCheckState::Passed), "full", 3),
            idle,
            Some(LaneExistence::Complete),
        ),
        (
            lane("rust-tests", NodeCheckState::Failed),
            idle,
            Some(LaneExistence::Complete),
        ),
        (
            lane("migrations", NodeCheckState::Unverified),
            idle,
            Some(LaneExistence::Complete),
        ),
        (
            lane("rust-tests", NodeCheckState::Pending),
            idle,
            Some(LaneExistence::Absent),
        ),
        (
            lane("rust-tests", NodeCheckState::Pending),
            reviewing,
            Some(LaneExistence::Pending { running: false }),
        ),
        (
            lane("rust-tests", NodeCheckState::Running),
            reviewing,
            Some(LaneExistence::Pending { running: true }),
        ),
        (
            died("infrastructure", None),
            idle,
            Some(LaneExistence::Died {
                kind: "infrastructure".into(),
            }),
        ),
        (
            died("infrastructure", Some(3)),
            idle,
            Some(LaneExistence::Breaker { after: 3 }),
        ),
        (
            with_tests(lane("rust-tests", NodeCheckState::Unverified), "empty", 0),
            idle,
            Some(LaneExistence::Empty),
        ),
        (
            incomplete,
            idle,
            Some(LaneExistence::Incomplete(
                UnverifiedReason::IncompleteEnumeration,
            )),
        ),
        (
            rust_lint("empty", false),
            idle,
            Some(LaneExistence::NoSelectableWork),
        ),
        (
            rust_lint("unknown", false),
            idle,
            Some(LaneExistence::Incomplete(UnverifiedReason::IncompleteLint)),
        ),
        (
            lane("rust-tests", NodeCheckState::NotApplicable),
            idle,
            None,
        ),
        (lane("next-check", NodeCheckState::Unsupported), idle, None),
    ];
    for (status, cadence, expected) in cases {
        let shown = format!("{status:?}");
        assert_eq!(lane_existence(&status, cadence), expected, "{shown}");
    }
}

#[test]
fn only_a_wave_of_the_lanes_own_cadence_makes_it_pending() {
    assert_eq!(
        lane_existence(
            &lane("rust-tests", NodeCheckState::Pending),
            WaveCadence::writing_for_test()
        ),
        Some(LaneExistence::Absent)
    );
}
