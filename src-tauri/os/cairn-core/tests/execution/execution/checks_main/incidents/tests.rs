use cairn_checks::cadence_rows::*;
use cairn_checks::corroboration;
use cairn_checks::incident_attribution::*;
use cairn_checks::incident_signatures::*;
use cairn_checks::main_bouts::Bracket;
use cairn_checks::main_cadence::incidents::*;
use cairn_checks::main_cadence::*;
use cairn_checks::main_report::*;
use cairn_config::project_source::ConfigRevision;
use cairn_core::execution::main_incidents_store;
use cairn_core_base::storage::DbResult;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::path::Path;

async fn fixture() -> (tempfile::TempDir, LocalDb) {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("ingestion.db"))
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','Project','proj','/tmp/repo',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('testing-thread','p','testing',1,1),('execution-thread','p','execution',1,1),
                     ('feature-thread','p','feature',1,1);",
    )
    .await
    .unwrap();
    (temp, db)
}

async fn observation(
    db: &LocalDb,
    id: &str,
    host: &str,
    tests: &[(&str, &str, &str)],
) -> CadenceRow {
    let tests: Vec<_> = tests
        .iter()
        .map(|(test, status, excerpt)| (*test, *status, *excerpt, None))
        .collect();
    observation_at(db, id, host, &format!("commit-{id}"), &tests).await
}

type TimedTest<'a> = (&'a str, &'a str, &'a str, Option<(i64, i64)>);

async fn observation_at(
    db: &LocalDb,
    id: &str,
    host: &str,
    commit: &str,
    tests: &[TimedTest<'_>],
) -> CadenceRow {
    let failed = tests.iter().any(|(_, status, ..)| *status == "failed");
    let observed_at = (count(db, "check_result_observations").await + 1) * 1000;
    db.execute(
            "INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              cadence,output_tail,executor_id,verdict_platform,verdict_arch,toolchain_fingerprint,
              runner_build_id,selection)
             VALUES(?1,'p',?2,?3,'rust-tests','input','env',?4,?5,1,0,1,1,?7,17,
                    'main','retained lane log',?6,'linux','x86_64','rust-runtime','runner','full')",
            params![id,commit,format!("tree-{id}"),if failed {100} else {0},
                if failed {"failed"} else {"passed"},host,observed_at],
        ).await.unwrap();
    for (test, status, excerpt, span) in tests {
        db.execute(
            "INSERT INTO check_test_results
                 (observation_id,test_id,status,failure_excerpt,started_offset_ms,duration_ms)
                 VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                id,
                *test,
                *status,
                *excerpt,
                span.map(|(start, _)| start),
                span.map(|(_, duration)| duration)
            ],
        )
        .await
        .unwrap();
    }
    load_row(db, "proj", id, &names).await.unwrap()
}

fn names(executor: &str) -> String {
    executor.to_string()
}

async fn record_at(
    db: &LocalDb,
    verdict: &CadenceVerdict,
    comparison: &Comparison,
    now_ms: i64,
) -> DbResult<Recorded> {
    let report = CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "linux",
        kind: LaneVerdict::PerTest,
        commit: Some("requested-tip"),
        verdict,
        comparison,
        bracket: &Bracket::default(),
        now_ms,
        rearmed: None,
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        db,
        "p",
        "proj",
        "testing",
        &report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        None,
        &names,
        None,
    )
    .await
}

async fn record_verdict(
    db: &LocalDb,
    verdict: &CadenceVerdict,
    comparison: &Comparison,
    bracket: &Bracket,
) -> DbResult<String> {
    record_verdict_in_home(db, verdict, comparison, bracket, None).await
}

async fn record_verdict_in_home(
    db: &LocalDb,
    verdict: &CadenceVerdict,
    comparison: &Comparison,
    bracket: &Bracket,
    home: Option<&Path>,
) -> DbResult<String> {
    let report = CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "linux",
        kind: LaneVerdict::PerTest,
        commit: Some("requested-tip"),
        verdict,
        comparison,
        bracket,
        now_ms: 10_000,
        rearmed: None,
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        db,
        "p",
        "proj",
        "testing",
        &report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        None,
        &names,
        home,
    )
    .await
    .map(|recorded| recorded.note)
}

async fn count(db: &LocalDb, table: &str) -> i64 {
    db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
        .await
        .unwrap()
}

async fn body(db: &LocalDb) -> String {
    db.query_one(
        "SELECT body FROM main_incident_evidence ORDER BY created_at LIMIT 1",
        (),
        |r| r.text(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn workspace_config_red_is_not_a_tree_failure_without_a_prior_green() {
    let (_temp, db) = fixture().await;
    use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
    let home = tempfile::tempdir().unwrap();
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: "fixture-device".into(),
    };
    let store = ProjectConfigStore::initialize(home.path(), "p", &principal).unwrap();
    let initial = store.snapshot().unwrap();
    let old = store
            .transaction(
                initial.sha(),
                &principal,
                "initial config",
                &[StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: b"checks:\n  other:\n    command: 'true'\n  rust-tests:\n    command: 'true'\n  exit-check:\n    command: 'true'\n".to_vec(),
                }],
            )
            .unwrap();
    let added = store.transaction(old.sha(), &principal, "add rust check", &[StoreEffect::Write { path: "config.yaml".into(), bytes: b"checks:\n  other:\n    command: 'true'\n  rust-tests:\n    command: 'false'\n  exit-check:\n    command: 'false'\n".to_vec() }]).unwrap();
    let unrelated = store.transaction(added.sha(), &principal, "change other check", &[StoreEffect::Write { path: "config.yaml".into(), bytes: b"checks:\n  other:\n    command: 'false'\n  rust-tests:\n    command: 'false'\n  exit-check:\n    command: 'false'\n".to_vec() }]).unwrap();
    let recipe = store
        .transaction(
            unrelated.sha(),
            &principal,
            "add recipe",
            &[StoreEffect::Write {
                path: "recipes/example.yaml".into(),
                bytes: b"name: example\n".to_vec(),
            }],
        )
        .unwrap();

    let mut before = observation(
        &db,
        "before-config",
        "host",
        &[("binary$older-test", "failed", "assertion failed: older")],
    )
    .await;
    record_verdict_in_home(
        &db,
        &CadenceVerdict::Complete(before.clone()),
        &Comparison::Baseline,
        &Bracket::default(),
        Some(home.path()),
    )
    .await
    .unwrap();
    before.governing_revision = Some(ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: old.sha().into(),
    });
    let mut after = observation_at(
        &db,
        "after-config",
        "host",
        &before.commit,
        &[(
            "binary$new-test",
            "failed",
            "assertion failed: newly configured",
            None,
        )],
    )
    .await;
    after.input_hash = "changed-effective-inputs".into();
    after.governing_revision = Some(ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: added.sha().into(),
    });
    assert!(!same_configuration_for_host_inference(&after, &before));
    assert!(same_configuration_for_host_inference(&after, &after));
    let comparison = Comparison::OtherExecutor {
        previous: before.clone(),
    };
    let verdict = CadenceVerdict::Complete(after.clone());

    record_verdict_in_home(
        &db,
        &verdict,
        &comparison,
        &Bracket::default(),
        Some(home.path()),
    )
    .await
    .unwrap();
    let mut still = observation_at(
        &db,
        "still-red",
        "host",
        &before.commit,
        &[
            (
                "binary$older-test",
                "failed",
                "assertion failed: older",
                None,
            ),
            (
                "binary$new-test",
                "failed",
                "assertion failed: newly configured",
                None,
            ),
        ],
    )
    .await;
    still.governing_revision = after.governing_revision.clone();
    still.input_hash = after.input_hash.clone();
    record_verdict_in_home(
        &db,
        &CadenceVerdict::Complete(still),
        &comparison,
        &Bracket::default(),
        Some(home.path()),
    )
    .await
    .unwrap();
    let classes = db
        .query_all(
            "SELECT identity,class FROM main_incidents ORDER BY identity",
            (),
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        classes,
        vec![
            ("binary$new-test".into(), "configuration-failure".into()),
            ("binary$older-test".into(), "test-failure".into())
        ]
    );
    assert_eq!(
        count(&db, "issues").await,
        2,
        "old red retains its existing incident"
    );
    let evidence = db
        .query_one(
            "SELECT body FROM main_incident_evidence WHERE observation_id='after-config' LIMIT 1",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert!(evidence.contains(old.sha()) && evidence.contains(added.sha()));
    assert!(!evidence.contains("Bracket-derived suspected introduction"));
    let bracket = Bracket::default();
    let mut report = CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "linux",
        kind: LaneVerdict::PerTest,
        commit: None,
        verdict: &verdict,
        comparison: &comparison,
        bracket: &bracket,
        now_ms: 10_000,
        rearmed: None,
    };
    assert!(newly_observed_red(&report, Some("binary$new-test")));
    assert!(!newly_observed_red(&report, Some("binary$older-test")));
    assert!(
        !newly_observed_red(&report, None),
        "an already-red exit lane is not newly config-red"
    );
    let mut green = before.clone();
    green.verdict_passed = true;
    green.tests.clear();
    green.ran_at_ms = 1_796_829_485_631;
    let exit_comparison = Comparison::OtherExecutor { previous: green };
    let mut exit_row = after.clone();
    exit_row.ran_at_ms = 1_796_829_486_631;
    exit_row.output_tail = "CONFIG-EXIT-DIAGNOSTIC".into();
    let exit_verdict = CadenceVerdict::Complete(exit_row);
    let exit_report = CadenceReport {
        counts: &[],
        check: "exit-check",
        kind: LaneVerdict::Exit,
        verdict: &exit_verdict,
        comparison: &exit_comparison,
        ..report
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        &db,
        "p",
        "proj",
        "testing",
        &exit_report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        None,
        &names,
        Some(home.path()),
    )
    .await
    .unwrap();
    let lane_body = db.query_one(
            "SELECT body FROM main_incident_evidence WHERE body LIKE '%Identity: `exit-check:linux`%'",
            (), |r| r.text(0),
        ).await.unwrap();
    assert_eq!(
        lane_body.matches("Last comparison:").count(),
        1,
        "{lane_body}"
    );
    assert!(lane_body.contains("complete lane verdict"), "{lane_body}");
    assert!(
        !lane_body.contains("not observed on that row"),
        "{lane_body}"
    );
    assert!(
        !lane_body.contains("Attribution is unavailable"),
        "{lane_body}"
    );
    assert!(
        lane_body.contains("Attribution is to the configuration write"),
        "{lane_body}"
    );
    assert_eq!(
        lane_body
            .matches("Attribution is to the configuration write")
            .count(),
        1
    );
    assert!(!lane_body.contains("can be attributed"), "{lane_body}");
    assert!(lane_body.contains("Code is unchanged."), "{lane_body}");
    assert!(lane_body.contains("2026-12-09 15:18:05 UTC"), "{lane_body}");
    assert!(lane_body.contains("2026-12-09 15:18:06 UTC"), "{lane_body}");
    assert!(!lane_body.contains("1796829485631"), "{lane_body}");
    assert!(!lane_body.contains("1796829486631"), "{lane_body}");
    assert_eq!(lane_body.matches("CONFIG-EXIT-DIAGNOSTIC").count(), 1);
    let initial_comment = db.query_one(
            "SELECT c.content FROM comments c JOIN issues i ON i.id=c.issue_id WHERE i.title='Main configuration-failure: exit-check:linux'",
            (), |r| r.text(0),
        ).await.unwrap();
    assert!(initial_comment.contains("issue description"));
    assert!(!initial_comment.contains("Main-cadence incident evidence"));
    let mut unrelated_row = observation_at(
        &db,
        "unrelated-config-flake",
        "host",
        &before.commit,
        &[(
            "binary$unrelated-flake",
            "failed",
            "assertion failed: flake",
            None,
        )],
    )
    .await;
    unrelated_row.governing_revision = after.governing_revision.clone();
    unrelated_row.input_hash = before.input_hash.clone();
    let unrelated_verdict = CadenceVerdict::Complete(unrelated_row);
    let unrelated_report = CadenceReport {
        counts: &[],
        verdict: &unrelated_verdict,
        ..report
    };
    let transition = configuration_change(&unrelated_report).unwrap();
    assert!(!transition.0);
    assert!(transition.1.contains("effective inputs are unchanged"));
    let mut rendered = String::new();
    render_basis(
        &mut rendered,
        &unrelated_report,
        unrelated_verdict.row().unwrap(),
    );
    assert!(
        rendered.contains("effective inputs are unchanged"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("governing definition changed"),
        "{rendered}"
    );
    record_verdict_in_home(
        &db,
        &unrelated_verdict,
        &comparison,
        &Bracket::default(),
        Some(home.path()),
    )
    .await
    .unwrap();
    let unrelated_class = db
        .query_one(
            "SELECT class FROM main_incidents WHERE identity='binary$unrelated-flake'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert_eq!(unrelated_class, "test-failure");
    let mut instrumented = observation_at(
        &db,
        "baseline-config-flake",
        "host",
        &before.commit,
        &[(
            "binary$baseline-flake",
            "failed",
            "assertion failed: baseline flake",
            None,
        )],
    )
    .await;
    instrumented.input_hash = "new-lint-baseline-evidence".into();
    instrumented.governing_revision = Some(ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: recipe.sha().into(),
    });
    let mut same_definition = before.clone();
    same_definition.governing_revision = Some(ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: added.sha().into(),
    });
    let instrument_comparison = Comparison::OtherExecutor {
        previous: same_definition,
    };
    let instrument_verdict = CadenceVerdict::Complete(instrumented);
    let instrument_report = CadenceReport {
        counts: &[],
        verdict: &instrument_verdict,
        comparison: &instrument_comparison,
        ..report
    };
    assert!(
        !configuration_attribution(&db, "p", &instrument_report, Some(home.path()))
            .await
            .unwrap()
            .unwrap()
            .0
    );
    record_verdict_in_home(
        &db,
        &instrument_verdict,
        &instrument_comparison,
        &Bracket::default(),
        Some(home.path()),
    )
    .await
    .unwrap();
    let instrument_class = db
        .query_one(
            "SELECT class FROM main_incidents WHERE identity=\'binary$baseline-flake\'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert_eq!(instrument_class, "test-failure");
    after.commit = "different-code".into();
    let changed = CadenceVerdict::Complete(after);
    report.verdict = &changed;
    let change = configuration_change(&report).unwrap();
    assert!(!change.0);
    assert!(change.1.contains("Both code and configuration changed"));
    before.governing_revision = None;
    let unknown = Comparison::OtherExecutor { previous: before };
    report.comparison = &unknown;
    assert!(configuration_change(&report).is_none());
    for (before_sha, after_sha, expected) in [
        (initial.sha(), added.sha(), true),
        (old.sha(), added.sha(), true),
        (added.sha(), unrelated.sha(), false),
        (unrelated.sha(), recipe.sha(), false),
        (&"f".repeat(40), recipe.sha(), false),
    ] {
        let mut row = changed.row().unwrap().clone();
        row.governing_revision = Some(ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: after_sha.into(),
        });
        db.execute("INSERT OR REPLACE INTO workspace_config_cadence_passes(project_id,code_sha,config_sha,previous_code_sha,previous_config_sha) VALUES('p',?1,?2,?1,?3)", (row.commit.clone(), after_sha.to_string(), before_sha.to_string())).await.unwrap();
        let baseline = CadenceVerdict::Complete(row);
        let baseline_report = CadenceReport {
            counts: &[],
            verdict: &baseline,
            comparison: &Comparison::Baseline,
            ..report
        };
        let attribution = configuration_attribution(&db, "p", &baseline_report, Some(home.path()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(attribution.0, expected);
        if before_sha == "f".repeat(40) {
            assert!(
                attribution.1.contains("Definition continuity is unknown"),
                "{}",
                attribution.1
            );
        } else if !expected {
            assert!(
                attribution.1.contains("unchanged lane configuration"),
                "{}",
                attribution.1
            );
        }
    }
}

#[tokio::test]
async fn ingestion_to_issue_boundary_deduplicates_concurrent_host_rows_and_preserves_actual_evidence(
) {
    let (_temp, db) = fixture().await;
    let a = CadenceVerdict::Complete(
        observation(
            &db,
            "a",
            "host-a",
            &[(
                "binary$module::test",
                "failed",
                "assertion failed: expected 1, got 2",
            )],
        )
        .await,
    );
    let b = CadenceVerdict::Complete(
        observation(
            &db,
            "b",
            "host-b",
            &[(
                "binary$module::test",
                "failed",
                "assertion failed: expected 1, got 2",
            )],
        )
        .await,
    );
    let comparison = Comparison::Baseline;
    let bracket = Bracket::default();
    let (first, second) = tokio::join!(
        record_verdict(&db, &a, &comparison, &bracket),
        record_verdict(&db, &b, &comparison, &bracket)
    );
    first.unwrap();
    second.unwrap();
    record_verdict(&db, &a, &comparison, &bracket)
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    assert_eq!(count(&db, "main_incidents").await, 1);
    assert_eq!(count(&db, "main_incident_evidence").await, 2);
    assert_eq!(count(&db, "comments").await, 2);
    assert_eq!(count(&db, "executions").await, 0);
    let body = body(&db).await;
    for expected in [
        "binary$module::test",
        "tree-",
        "commit-",
        "rust-runtime",
        "x86_64",
        "runner",
        "assertion failed",
    ] {
        assert!(body.contains(expected), "missing {expected}: {body}");
    }
    assert!(!body.contains("Actual commit: `requested-tip`"));
    let (status, parent) = db
        .query_one("SELECT status,parent_thread_id FROM issues", (), |r| {
            Ok((r.text(0)?, r.text(1)?))
        })
        .await
        .unwrap();
    assert_eq!(
        (status.as_str(), parent.as_str()),
        ("backlog", "testing-thread")
    );
}

#[tokio::test]
async fn changed_assertion_values_are_preserved_without_grouping_unrelated_tests() {
    let (_temp, db) = fixture().await;
    let a = CadenceVerdict::Complete(
        observation(
            &db,
            "a",
            "host",
            &[
                (
                    "binary$module::test",
                    "failed",
                    "assertion failed: expected 1, got 2",
                ),
                (
                    "binary$unrelated::test",
                    "failed",
                    "assertion failed: expected 1, got 2",
                ),
            ],
        )
        .await,
    );
    record_verdict(&db, &a, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    let b = CadenceVerdict::Complete(
        observation(
            &db,
            "b",
            "host",
            &[(
                "binary$module::test",
                "failed",
                "assertion failed: expected 1, got 3",
            )],
        )
        .await,
    );
    record_verdict(&db, &b, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    assert_eq!(count(&db, "main_incidents").await, 3);
    assert_eq!(count(&db, "main_incident_evidence").await, 3);
}

#[tokio::test]
async fn disk_full_has_one_infrastructure_incident_with_explicit_population_and_timeouts_wait_for_a_second_host(
) {
    let (_temp, db) = fixture().await;
    let disk = CadenceVerdict::Complete(
        observation(
            &db,
            "disk",
            "host",
            &[
                (
                    "binary$one",
                    "failed",
                    "No space left on device (os error 28)",
                ),
                ("binary$two", "failed", "write: No space left on device"),
                ("binary$pass", "passed", ""),
            ],
        )
        .await,
    );
    record_verdict(&db, &disk, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    let (class,parent) = db.query_one(
            "SELECT m.class,i.parent_thread_id FROM main_incidents m JOIN issues i ON i.id=m.issue_id",
            (),|r|Ok((r.text(0)?,r.text(1)?))).await.unwrap();
    assert_eq!(
        (class.as_str(), parent.as_str()),
        ("infrastructure", "execution-thread")
    );
    let body = body(&db).await;
    assert!(body.contains("binary$one") && body.contains("binary$two"));
    let timed = CadenceVerdict::Complete(
        observation(
            &db,
            "timed",
            "host",
            &[
                ("binary$one", "failed", "TIMEOUT: test timed out in 5000ms"),
                ("binary$two", "failed", "TIMEOUT: test timed out in 5000ms"),
            ],
        )
        .await,
    );
    record_verdict(&db, &timed, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "main_incidents").await, 1);
}

const TIMEOUT: &str = "TIMEOUT: nextest terminated this test at its slow-timeout bound (src-tauri/.config/nextest.toml)\nran 663s before termination";

async fn issue_titles(db: &LocalDb) -> Vec<String> {
    db.query_all("SELECT title FROM issues ORDER BY number", (), |r| {
        r.text(0)
    })
    .await
    .unwrap()
}

async fn evidence_bodies(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT body FROM main_incident_evidence ORDER BY created_at, event_key",
        (),
        |r| r.text(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_single_host_timeout_is_held_then_filed_when_another_host_fails_it_at_the_same_tree() {
    let (_temp, db) = fixture().await;
    let test = "binary$slow::case";
    let fedora = observation_at(
        &db,
        "fedora-row",
        "fedora",
        "c1",
        &[(test, "failed", TIMEOUT, None)],
    )
    .await;
    let held = record_at(
        &db,
        &CadenceVerdict::Complete(fedora.clone()),
        &Comparison::Baseline,
        10_000,
    )
    .await
    .unwrap();
    assert_eq!(count(&db, "issues").await, 0);
    assert_eq!(count(&db, "main_incident_evidence").await, 0);
    assert_eq!(
        held.held_until_ms,
        Some(fedora.ran_at_ms + corroboration::CORROBORATION_BOUND_MS)
    );

    let sp2 = observation_at(
        &db,
        "sp2-row",
        "sp2",
        "c1",
        &[(test, "failed", TIMEOUT, None)],
    )
    .await;
    let second = record_at(
        &db,
        &CadenceVerdict::Complete(sp2),
        &Comparison::Baseline,
        20_000,
    )
    .await
    .unwrap();
    assert_eq!(second.held_until_ms, None);
    assert_eq!(count(&db, "issues").await, 1);

    let first = record_at(
        &db,
        &CadenceVerdict::Complete(fedora),
        &Comparison::Baseline,
        20_000,
    )
    .await
    .unwrap();
    assert_eq!(first.held_until_ms, None);
    assert_eq!(count(&db, "issues").await, 1);
    assert_eq!(count(&db, "main_incident_evidence").await, 2);
    assert_eq!(
        issue_titles(&db).await,
        vec![format!("Main test-failure: {test}")]
    );
}

#[tokio::test]
async fn a_held_timeout_is_released_when_another_host_passes_it_at_the_same_tree() {
    let (_temp, db) = fixture().await;
    let test = "binary$slow::case";
    let fedora = observation_at(
        &db,
        "fedora-row",
        "fedora",
        "c1",
        &[(test, "failed", TIMEOUT, None)],
    )
    .await;
    observation_at(&db, "sp2-row", "sp2", "c1", &[(test, "passed", "", None)]).await;
    let recorded = record_at(
        &db,
        &CadenceVerdict::Complete(fedora),
        &Comparison::Baseline,
        10_000,
    )
    .await
    .unwrap();
    assert_eq!(recorded.held_until_ms, None, "released, not held");
    assert_eq!(count(&db, "issues").await, 0);
    assert_eq!(count(&db, "main_incident_evidence").await, 0);
    assert!(
            recorded.note.contains(&format!("- `{test}` — released: passed on `sp2` at the same commit (cairn://p/proj/check-observations/2), a difference between hosts, not the tree")),
            "{}",
            recorded.note
        );
}

#[tokio::test]
async fn a_held_timeout_files_as_single_host_uncorroborated_when_its_wait_ends() {
    let (_temp, db) = fixture().await;
    let test = "binary$slow::case";
    let fedora = observation_at(
        &db,
        "fedora-row",
        "fedora",
        "c1",
        &[(test, "failed", TIMEOUT, None)],
    )
    .await;
    let verdict = CadenceVerdict::Complete(fedora.clone());
    let held = record_at(&db, &verdict, &Comparison::Baseline, 10_000)
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 0);
    let until = held.held_until_ms.unwrap();
    let filed = record_at(&db, &verdict, &Comparison::Baseline, until)
        .await
        .unwrap();
    assert_eq!(filed.held_until_ms, None);
    assert_eq!(
        issue_titles(&db).await,
        vec![format!(
            "Main test-failure (single-host, uncorroborated): {test}"
        )]
    );
    let body = evidence_bodies(&db).await.remove(0);
    assert!(
            body.contains("**single-host, uncorroborated**: its 6h wait ended, and no other host's row at `c1` observed it"),
            "{body}"
        );
    assert!(
        filed
            .note
            .contains("filed as single-host, uncorroborated: its 6h wait ended"),
        "{}",
        filed.note
    );

    let (_temp, db) = fixture().await;
    let first = observation_at(
        &db,
        "first",
        "fedora",
        "c1",
        &[(test, "failed", TIMEOUT, None)],
    )
    .await;
    observation_at(
        &db,
        "next",
        "fedora",
        "c2",
        &[(test, "failed", TIMEOUT, None)],
    )
    .await;
    let filed = record_at(
        &db,
        &CadenceVerdict::Complete(first),
        &Comparison::Baseline,
        10_000,
    )
    .await
    .unwrap();
    assert_eq!(filed.held_until_ms, None);
    assert_eq!(
        issue_titles(&db).await,
        vec![format!(
            "Main test-failure (single-host, uncorroborated): {test}"
        )]
    );
    assert!(
            filed.note.contains("filed as single-host, uncorroborated: `fedora`'s next row (cairn://p/proj/check-observations/2, at `c2`) failed it again"),
            "{}",
            filed.note
        );
}

#[tokio::test]
async fn a_deterministic_assertion_red_files_at_once_from_one_host_beside_a_held_timeout() {
    let (_temp, db) = fixture().await;
    let row = observation_at(
        &db,
        "fedora-row",
        "fedora",
        "c1",
        &[
            (
                "binary$math::adds",
                "failed",
                "assertion `left == right` failed\n  left: 1\n right: 2",
                None,
            ),
            ("binary$slow::case", "failed", TIMEOUT, None),
        ],
    )
    .await;
    let recorded = record_at(
        &db,
        &CadenceVerdict::Complete(row),
        &Comparison::Baseline,
        10_000,
    )
    .await
    .unwrap();
    assert_eq!(
        issue_titles(&db).await,
        vec!["Main test-failure: binary$math::adds".to_string()]
    );
    assert!(recorded.held_until_ms.is_some());
}

#[tokio::test]
async fn reds_inside_a_stall_window_are_never_filed_as_test_failures() {
    let (_temp, db) = fixture().await;
    let tests = [
        "crate::main$alpha::one",
        "crate::main$beta::two",
        "crate::main$gamma::three",
        "crate::main$delta::four",
    ];
    let passing: Vec<_> = tests
        .iter()
        .map(|test| (*test, "passed", "", None))
        .collect();
    let previous = observation_at(&db, "prev", "fedora", "c0", &passing).await;
    let current = observation_at(
        &db,
        "stalled",
        "fedora",
        "c1",
        &[
            (tests[0], "failed", TIMEOUT, Some((1_000, 600_000))),
            (tests[1], "failed", TIMEOUT, Some((2_000, 600_000))),
            (
                tests[2],
                "failed",
                "assertion failed: froze",
                Some((5_000, 1_000)),
            ),
            (
                tests[3],
                "failed",
                "assertion failed: real",
                Some((3_600_000, 10)),
            ),
        ],
    )
    .await;
    let comparison = Comparison::SameExecutor {
        previous,
        neighbour: None,
        peer: None,
        unread: Unread::default(),
    };
    let verdict = CadenceVerdict::Complete(current);
    let held = record_at(&db, &verdict, &comparison, 10_000).await.unwrap();
    assert_eq!(
        issue_titles(&db).await,
        vec![format!("Main test-failure: {}", tests[3])]
    );
    let ended = record_at(&db, &verdict, &comparison, held.held_until_ms.unwrap())
        .await
        .unwrap();
    assert_eq!(ended.held_until_ms, None);
    assert_eq!(count(&db, "issues").await, 1);
}

#[tokio::test]
async fn unknown_assertion_and_compile_no_verdict_create_diagnosis_not_fabricated_test_failures() {
    let (_temp, db) = fixture().await;
    let unknown = CadenceVerdict::Complete(
        observation(
            &db,
            "unknown",
            "host",
            &[("binary$unknown", "failed", "unrecognized runner output")],
        )
        .await,
    );
    record_verdict(&db, &unknown, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    let class = db
        .query_one("SELECT class FROM main_incidents", (), |r| r.text(0))
        .await
        .unwrap();
    assert_eq!(class, "evidence-gap");
    let compile = CadenceVerdict::NoVerdict {
        row: Some(observation(&db, "compile", "host", &[]).await),
        cause: "test targets did not compile; assertion unavailable".into(),
    };
    record_verdict(&db, &compile, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "main_incidents").await, 2);
    assert_eq!(count(&db, "check_test_results").await, 1);
    let lane_body = db.query_one(
            "SELECT e.body FROM main_incident_evidence e JOIN main_incidents m
             ON m.project_id=e.project_id AND m.fingerprint=e.fingerprint WHERE m.class='no-verdict'",
            (),|r|r.text(0)).await.unwrap();
    assert!(lane_body.contains("retained lane log"));
}

#[tokio::test]
async fn single_merge_owner_requires_same_host_environment_and_a_passing_test() {
    let (_temp, db) = fixture().await;
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
             VALUES('intro','p',1,'Feature','merged','feature-thread',1,1);
             UPDATE projects SET next_issue_number=2 WHERE id='p';"
        ).await.unwrap();
    let previous = observation(&db, "prior", "host", &[("binary$test", "passed", "")]).await;
    let comparison = Comparison::SameExecutor {
        previous: previous.clone(),
        neighbour: None,
        peer: None,
        unread: Unread::default(),
    };
    let bracket = bracket_from_log(
        &db,
        "p",
        "proj",
        "merge\tbase\tfeature proj/1 (#42)\n",
        "base",
        "merge",
    )
    .await;
    db.execute_script(
            "INSERT INTO merge_requests
             (id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at,github_pr_number)
             VALUES('mr','pr-node','p','intro','Feature','feature','main','merged',1,1,42);"
        ).await.unwrap();
    let resolved = bracket_from_log(
        &db,
        "p",
        "proj",
        "merge\tbase\tfeature (#42)\n",
        "base",
        "merge",
    )
    .await;
    assert_eq!(bracket.merges[0].issue, resolved.merges[0].issue);
    let current = CadenceVerdict::Complete(
        observation(
            &db,
            "red",
            "host",
            &[("binary$test", "failed", "assertion failed")],
        )
        .await,
    );
    let report = CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "linux",
        kind: LaneVerdict::PerTest,
        commit: Some("tip"),
        verdict: &current,
        comparison: &comparison,
        bracket: &bracket,
        now_ms: 10_000,
        rearmed: None,
    };
    assert_eq!(
        bracket_owner(&db, "p", "proj", &report, "binary$test", "env")
            .await
            .unwrap()
            .as_deref(),
        Some("cairn://p/proj/t/feature")
    );
    assert!(
        bracket_owner(&db, "p", "proj", &report, "binary$test", "different-env")
            .await
            .unwrap()
            .is_none()
    );
    let resolved_report = CadenceReport {
        counts: &[],
        bracket: &resolved,
        ..report
    };
    assert_eq!(
        bracket_owner(&db, "p", "proj", &resolved_report, "binary$test", "env")
            .await
            .unwrap()
            .as_deref(),
        Some("cairn://p/proj/t/feature")
    );
    for changed_inputs in [false, true] {
        let mut prior = previous.clone();
        prior.governing_revision = Some(ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "store-before".into(),
        });
        let mut red = current.row().unwrap().clone();
        red.governing_revision = Some(ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "store-after".into(),
        });
        if changed_inputs {
            red.input_hash = "changed-code-inputs".into();
        }
        let compared = Comparison::SameExecutor {
            previous: prior,
            neighbour: None,
            peer: None,
            unread: Unread::default(),
        };
        let verdict = CadenceVerdict::Complete(red);
        let moved = CadenceReport {
            counts: &[],
            verdict: &verdict,
            comparison: &compared,
            ..report
        };
        let attribution = configuration_attribution(&db, "p", &moved, Some(_temp.path()))
            .await
            .unwrap()
            .unwrap();
        assert!(!attribution.0);
        assert!(attribution.1.contains("Definition continuity is unknown"));
        assert_eq!(
            bracket_owner(&db, "p", "proj", &moved, "binary$test", "env")
                .await
                .unwrap()
                .as_deref(),
            Some("cairn://p/proj/t/feature")
        );
    }
    let cross = Comparison::OtherExecutor { previous };
    let cross_report = CadenceReport {
        counts: &[],
        comparison: &cross,
        ..report
    };
    assert!(
        bracket_owner(&db, "p", "proj", &cross_report, "binary$test", "env")
            .await
            .unwrap()
            .is_none()
    );
    record_verdict(&db, &current, &comparison, &bracket)
        .await
        .unwrap();
    let parent = db
        .query_one(
            "SELECT parent_thread_id FROM issues WHERE number=2",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert_eq!(parent, "feature-thread");

    db.execute_script(
        "INSERT INTO threads(id,project_id,parent_thread_id,name,created_at,updated_at)
           VALUES('child-thread','p','feature-thread','rollout',1,1);
         UPDATE issues SET parent_thread_id='child-thread' WHERE id='intro';",
    )
    .await
    .unwrap();
    assert_eq!(
        bracket_owner(&db, "p", "proj", &report, "binary$test", "env")
            .await
            .unwrap()
            .as_deref(),
        Some("cairn://p/proj/t/feature/rollout")
    );
}

#[tokio::test]
async fn known_main_red_is_attached_and_green_does_not_close_repair_then_new_red_recurs() {
    let (_temp, db) = fixture().await;
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
             VALUES('known','p',1,'Fix `binary$known`','active','feature-thread',1,1);
             UPDATE projects SET next_issue_number=2 WHERE id='p';"
        ).await.unwrap();
    let red = CadenceVerdict::Complete(
        observation(
            &db,
            "red",
            "host",
            &[("binary$known", "failed", "assertion failed")],
        )
        .await,
    );
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    let green = CadenceVerdict::Complete(
        observation(&db, "green", "host", &[("binary$known", "passed", "")]).await,
    );
    record_verdict(&db, &green, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    let status = db
        .query_one("SELECT status FROM issues WHERE id='known'", (), |r| {
            r.text(0)
        })
        .await
        .unwrap();
    assert_eq!(status, "active");
    db.execute(
        "UPDATE issues SET status='closed',closed_at=2 WHERE id='known'",
        (),
    )
    .await
    .unwrap();
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    let recurrence = CadenceVerdict::Complete(
        observation(
            &db,
            "recurrence",
            "host",
            &[("binary$known", "failed", "assertion failed")],
        )
        .await,
    );
    record_verdict(&db, &recurrence, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    assert_eq!(count(&db, "main_incidents").await, 2);
}

#[tokio::test]
async fn durable_ingestion_recovers_after_issue_comment_write_interruption() {
    let (temp, db) = fixture().await;
    let red = CadenceVerdict::Complete(
        observation(
            &db,
            "red",
            "host",
            &[("binary$test", "failed", "assertion failed")],
        )
        .await,
    );
    db.execute_script(
        "CREATE TRIGGER reject_comment BEFORE INSERT ON comments
            BEGIN SELECT RAISE(ABORT,'fixture interruption'); END;",
    )
    .await
    .unwrap();
    assert!(
        record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
            .await
            .is_err()
    );
    assert_eq!(count(&db, "issues").await, 0);
    assert_eq!(
        main_incidents_store::pending_status(&db, "p")
            .await
            .unwrap()
            .count,
        1
    );
    db.execute_script("DROP TRIGGER reject_comment;")
        .await
        .unwrap();
    drop(db);
    let db = LocalDb::open_migrated_for_test(temp.path().join("ingestion.db"))
        .await
        .unwrap();
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    assert_eq!(count(&db, "comments").await, 1);
    assert_eq!(
        main_incidents_store::pending_status(&db, "p")
            .await
            .unwrap()
            .count,
        0
    );
}

#[tokio::test]
async fn passing_mentions_and_unnamed_compile_diagnostics_do_not_claim_failures() {
    let (_temp, db) = fixture().await;
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,description,status,created_at,updated_at)
             VALUES('feature','p',1,'Add feature','Acceptance: `binary$test` passes','backlog',1,1),
                   ('compile','p',2,'Main test targets do not compile','error[E0061]: function expects 3 arguments but 2 supplied','active',1,1),
                   ('marker','p',3,'Existing infrastructure','Main incident fingerprint: explicit-fp','active',1,1);
             UPDATE projects SET next_issue_number=4 WHERE id='p';"
        ).await.unwrap();
    assert!(existing_issue(
        &db,
        "p",
        "binary$test",
        "assertion failed",
        "fp",
        "test-failure",
        None
    )
    .await
    .unwrap()
    .is_none());
    assert_eq!(
        existing_issue(
            &db,
            "p",
            "rust-tests:linux",
            "error[E0061]: function expects 3 arguments but 2 supplied",
            "compile-fp",
            "lane-failure",
            None
        )
        .await
        .unwrap()
        .as_deref(),
        None
    );
    assert_eq!(
        existing_issue(
            &db,
            "p",
            "rust-tests:linux",
            "unknown",
            "explicit-fp",
            "lane-failure",
            None
        )
        .await
        .unwrap()
        .as_deref(),
        Some("cairn://p/proj/3")
    );
    db.execute(
        "UPDATE issues SET description=?1 WHERE id='compile'",
        (
            "rust-tests:linux\nerror[E0061]: function expects 3 arguments but 2 supplied"
                .to_string(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        existing_issue(
            &db,
            "p",
            "rust-tests:linux",
            "error[E0061]: function expects 3 arguments but 2 supplied",
            "compile-fp",
            "lane-failure",
            None
        )
        .await
        .unwrap()
        .as_deref(),
        Some("cairn://p/proj/2")
    );
    assert!(existing_issue(
        &db,
        "p",
        "rust-tests:linux-other",
        "error[E0061]: function expects 3 arguments but 2 supplied",
        "compile-fp",
        "lane-failure",
        None
    )
    .await
    .unwrap()
    .is_none());
    let row = observation(
        &db,
        "red",
        "host",
        &[("binary$test", "failed", "assertion failed")],
    )
    .await;
    record_verdict(
        &db,
        &CadenceVerdict::Complete(row),
        &Comparison::Baseline,
        &Bracket::default(),
    )
    .await
    .unwrap();
    assert_eq!(count(&db, "issues").await, 4);
}

#[tokio::test]
async fn generic_lane_prose_does_not_capture_execution_owned_death() {
    let (_temp, db) = fixture().await;
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,description,status,parent_thread_id,created_at,updated_at)
             VALUES('other-lane','p',1,'Fix compile failure','error[E0061]: function expects 3 arguments but 2 supplied','active','feature-thread',1,1);
             UPDATE projects SET next_issue_number=2 WHERE id='p';"
        ).await.unwrap();
    let death = CadenceVerdict::Death {
        row: Some(observation(&db, "death", "host", &[]).await),
        cause: "error[E0061]: function expects 3 arguments but 2 supplied".into(),
    };
    record_verdict(&db, &death, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    let (parent, class, number) = db
        .query_one(
            "SELECT i.parent_thread_id,m.class,i.number FROM main_incidents m
             JOIN issues i ON i.id=m.issue_id",
            (),
            |r| Ok((r.text(0)?, r.text(1)?, r.i64(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        (parent.as_str(), class.as_str(), number),
        ("execution-thread", "infrastructure", 2)
    );

    db.execute(
            "INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              cadence,output_tail,executor_id,verdict_platform,verdict_arch,toolchain_fingerprint,
              runner_build_id,failure_kind)
             VALUES('spawn','p','commit-spawn','tree-spawn','external-host','input','env',-1,'failed',
                    1,0,1,1,9000,0,'main',?1,'host','linux','x86_64','rust-runtime','runner',
                    'infrastructure')",
            (
                "Failing step:\nSpawn: publish process event: runner callback abandoned: link_lost"
                    .to_string(),
            ),
        )
        .await
        .unwrap();
    let spawn = LaneVerdict::Exit.classify(load_row(&db, "proj", "spawn", &names).await.unwrap());
    let report = CadenceReport {
        counts: &[],
        check: "external-host",
        platform: "linux",
        kind: LaneVerdict::Exit,
        commit: Some("requested-tip"),
        verdict: &spawn,
        comparison: &Comparison::Baseline,
        bracket: &Bracket::default(),
        now_ms: 10_000,
        rearmed: None,
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        &db,
        "p",
        "proj",
        "testing",
        &report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        None,
        &names,
        None,
    )
    .await
    .unwrap();
    let filed = db
        .query_all(
            "SELECT i.parent_thread_id,m.class,i.title FROM main_incidents m
             JOIN issues i ON i.id=m.issue_id WHERE m.identity='external-host:linux'",
            (),
            |r| Ok((r.text(0)?, r.text(1)?, r.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        filed,
        vec![(
            "execution-thread".to_string(),
            "infrastructure".to_string(),
            "Main infrastructure: external-host:linux".to_string()
        )]
    );
}

#[test]
fn signature_keeps_assertion_values_and_identity_lookup_is_exact() {
    assert_eq!(
        assertion_signature("thread 'test' (123) panicked at a.rs:2:\nassertion failed"),
        assertion_signature("thread 'test' (456) panicked at a.rs:3:\nassertion failed")
    );
    assert!(!names_identity("Fix `binary$test_extra`", "binary$test"));
}

fn unplaceable(wanted: &str, known: &str) -> String {
    format!(
            "infrastructure: No machine enrolled in this fleet, attached or not, satisfies {wanted}. Known machines: {known}. Not attempted: it runs on the first wave after a machine that satisfies it attaches."
        )
}

const SEATBELT: &str = "os macos with toolchains bun, rust with measured macOS nested Seatbelt write capability on macos";

fn live_inventories() -> [String; 3] {
    let list = |halo: &str, win: &str| {
        format!(
                "bbs (linux; bun, cairn-cli, node, npm, rust), {halo}, bginf-sp1 (linux; bun, cairn-cli, node, npm, rust), bgsrv-mac (macos; bun, cairn-cli, node, npm, rust), bgsrv-win ({win}), local (macos; bun, cairn-cli, node, npm, rust)"
            )
    };
    [
        list("bginf-halo (linux; not attached)", "windows; not attached"),
        list(
            "bginf-halo (linux; not attached)",
            "windows; bun, cairn-cli, node, npm, rust",
        ),
        list(
            "fedora (linux; not attached)",
            "windows; bun, cairn-cli, node, npm, rust",
        ),
    ]
}

#[test]
fn infrastructure_signature_keeps_structured_shape_not_diagnostic_prose() {
    assert_ne!(
        infrastructure_signature(Some("draining"), Some("infrastructure")),
        infrastructure_signature(Some("machine_unreachable"), Some("infrastructure")),
    );
    assert_ne!(
        infrastructure_signature(None, Some("infrastructure")),
        infrastructure_signature(None, Some("storage")),
    );
    assert_eq!(
        infrastructure_signature(None, None),
        "infra-shape-v1:substrate:unrecorded;kind:unknown"
    );
}

async fn record_placement_death(
    db: &LocalDb,
    cause: String,
    attempt: &str,
    at_ms: i64,
) -> DbResult<String> {
    let verdict = CadenceVerdict::Death { row: None, cause };
    let report = CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "macos",
        kind: LaneVerdict::PerTest,
        commit: Some("requested-tip"),
        verdict: &verdict,
        comparison: &Comparison::Baseline,
        bracket: &Bracket::default(),
        now_ms: at_ms,
        rearmed: None,
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        db,
        "p",
        "proj",
        "testing",
        &report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        Some((attempt, at_ms)),
        &names,
        None,
    )
    .await
    .map(|recorded| recorded.note)
}

#[tokio::test]
async fn unchanged_placement_cause_with_moved_inventory_attaches_one_incident_across_restart() {
    let (temp, db) = fixture().await;
    let [first, attached, renamed] = live_inventories();
    record_placement_death(&db, unplaceable(SEATBELT, &first), "attempt-1", 10_000)
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    drop(db);
    let db = LocalDb::open_migrated_for_test(temp.path().join("ingestion.db"))
        .await
        .unwrap();
    record_placement_death(&db, unplaceable(SEATBELT, &attached), "attempt-2", 20_000)
        .await
        .unwrap();
    record_placement_death(&db, unplaceable(SEATBELT, &renamed), "attempt-3", 30_000)
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    assert_eq!(count(&db, "main_incidents").await, 1);
    assert_eq!(count(&db, "main_incident_evidence").await, 3);
    let (identity, class, parent) = db
        .query_one(
            "SELECT m.identity,m.class,i.parent_thread_id FROM main_incidents m
                 JOIN issues i ON i.id=m.issue_id",
            (),
            |r| Ok((r.text(0)?, r.text(1)?, r.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        (identity.as_str(), class.as_str(), parent.as_str()),
        ("rust-tests:macos", "infrastructure", "execution-thread")
    );
    let bodies = db
        .query_all("SELECT body FROM main_incident_evidence", (), |r| r.text(0))
        .await
        .unwrap()
        .join("\n");
    for raw in [
        "bgsrv-win (windows; not attached)",
        "bgsrv-win (windows; bun, cairn-cli, node, npm, rust)",
        "fedora (linux; not attached)",
    ] {
        assert!(bodies.contains(raw), "missing {raw}: {bodies}");
    }

    record_placement_death(
        &db,
        "the operator deliberately took this host offline; differently worded blocker".into(),
        "attempt-4",
        40_000,
    )
    .await
    .unwrap();
    assert_eq!(count(&db, "main_incidents").await, 1);

    async fn legacy_owner(db: &LocalDb, id: &str, number: i64, identity: &str) {
        db.execute(
                "INSERT INTO issues(id,project_id,number,title,description,status,parent_thread_id,created_at,updated_at)
                 VALUES(?1,'p',?2,'Main infrastructure: legacy lane','old evidence','active','execution-thread',1,1)",
                params![id, number],
            ).await.unwrap();
        db.execute(
                "INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
                 VALUES('p',?1,1,?2,'legacy blocker prose','infrastructure',?3,1)",
                params![format!("old-{id}"), identity, id],
            ).await.unwrap();
        db.execute(
            "UPDATE projects SET next_issue_number=MAX(next_issue_number,?1) WHERE id='p'",
            params![number + 1],
        )
        .await
        .unwrap();
    }
    legacy_owner(&db, "legacy-linux", 2, "rust-tests:linux").await;
    for (id, shape, prose) in [
        ("drain-a", "draining", "operator is taking this host home"),
        (
            "drain-b",
            "draining",
            "new blocker text: machine deliberately offline",
        ),
        (
            "lost",
            "machine_unreachable",
            "the undrained machine went dark",
        ),
    ] {
        db.execute(
            "INSERT INTO check_result_observations
                 (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                  exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                  duration_ms,cadence,output_tail,executor_id,verdict_platform,selection,
                  substrate_shape,failure_kind,failure_signature)
                 VALUES(?1,'p',?1,?1,'rust-tests','input','env',1,'failed',1,0,1,1,1000,
                        17,'main',?2,'host','linux','full',?3,'infrastructure',?2)",
            params![id, prose, shape],
        )
        .await
        .unwrap();
        let row = load_row(&db, "proj", id, &names).await.unwrap();
        record_verdict(
            &db,
            &CadenceVerdict::Death {
                row: Some(row),
                cause: prose.into(),
            },
            &Comparison::Baseline,
            &Bracket::default(),
        )
        .await
        .unwrap();
    }
    assert_eq!(
            count(&db, "main_incidents").await,
            4,
            "one legacy and one structured draining fingerprint share an issue; real loss stays distinct"
        );
    assert_eq!(
        count(&db, "issues").await,
        3,
        "upgrade creates no new alarm"
    );
    let draining_owner = db.query_one(
            "SELECT issue_id FROM main_incidents WHERE signature=?1 AND identity='rust-tests:linux'",
            params![infrastructure_signature(Some("draining"), Some("infrastructure"))],
            |r| r.text(0),
        ).await.unwrap();
    assert_eq!(draining_owner, "legacy-linux");
    let lost_owner = db.query_one(
            "SELECT issue_id FROM main_incidents WHERE signature=?1 AND identity='rust-tests:linux'",
            params![infrastructure_signature(Some("machine_unreachable"), Some("infrastructure"))],
            |r| r.text(0),
        ).await.unwrap();
    assert_ne!(
        lost_owner, draining_owner,
        "legacy evidence cannot absorb different known shapes"
    );

    legacy_owner(&db, "legacy-a", 101, "ambiguous:linux").await;
    legacy_owner(&db, "legacy-b", 100, "ambiguous:linux").await;
    let verdict = CadenceVerdict::Death {
        row: None,
        cause: "blocker".into(),
    };
    let comparison = Comparison::Baseline;
    let bracket = Bracket::default();
    let report = CadenceReport {
        counts: &[],
        check: "ambiguous",
        platform: "linux",
        kind: LaneVerdict::PerTest,
        commit: Some("tip"),
        verdict: &verdict,
        comparison: &comparison,
        bracket: &bracket,
        now_ms: 50_000,
        rearmed: None,
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        &db,
        "p",
        "proj",
        "testing",
        &report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        Some(("ambiguous-upgrade", 50_000)),
        &names,
        None,
    )
    .await
    .unwrap();
    assert_eq!(count(&db, "issues").await, 5);
    let owner = db
        .query_one(
            "SELECT issue_id FROM main_incidents WHERE identity='ambiguous:linux' AND signature=?1",
            params![infrastructure_signature(None, None)],
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        owner, "legacy-b",
        "the lowest open issue number owns the upgrade"
    );
    assert_eq!(db.query_one(
            "SELECT COUNT(*) FROM main_incident_evidence WHERE event_key='ambiguous-upgrade' AND filed_at IS NOT NULL",
            (), |r| r.i64(0),
        ).await.unwrap(), 1, "duplicate legacy owners cannot leave filing pending");
}

async fn labelled_issue(db: &LocalDb, number: i64, status: &str, label: &str) {
    db.execute(
            "INSERT INTO issues(id,project_id,number,title,description,status,parent_thread_id,created_at,updated_at)
             VALUES(?1,'p',?2,'Owner without identity prose','nothing here',?3,'feature-thread',1,1)",
            params![format!("lab-{number}"), number, status],
        ).await.unwrap();
    db.execute(
        "INSERT OR IGNORE INTO labels(id,workspace_id,name,color,created_at,updated_at)
             VALUES(?1,'w',?1,'#000',1,1)",
        params![label],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES(?1,?2,1)",
        params![format!("lab-{number}"), label],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE projects SET next_issue_number=?1 WHERE id='p'",
        params![number + 1],
    )
    .await
    .unwrap();
}

async fn red_on(db: &LocalDb, id: &str, test: &str) -> CadenceVerdict {
    CadenceVerdict::Complete(
        observation(
            db,
            id,
            "host",
            &[(test, "failed", "assertion failed: boom")],
        )
        .await,
    )
}

#[tokio::test]
async fn labelled_owner_takes_attachment_even_when_failed_and_unrelated_prose() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "failed", "incident:test-failure:binary$labelled").await;
    let red = red_on(&db, "red", "binary$labelled").await;
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    let number = db
        .query_one(
            "SELECT i.number FROM main_incidents m JOIN issues i ON i.id=m.issue_id",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(number, 1);
    assert_eq!(count(&db, "comments").await, 1);
}

#[tokio::test]
async fn unlabelled_identity_files_a_new_issue_and_other_labels_do_not_own() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "active", "incident:test-failure:binary$other").await;
    let red = red_on(&db, "red", "binary$labelled").await;
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    assert_eq!(count(&db, "main_incidents").await, 1);
}

async fn rowless_macos_death(db: &LocalDb, cause: &str, attempt: &str) -> DbResult<String> {
    let verdict = CadenceVerdict::Death {
        row: None,
        cause: cause.into(),
    };
    let report = CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "macos",
        kind: LaneVerdict::PerTest,
        commit: Some("tip"),
        verdict: &verdict,
        comparison: &Comparison::Baseline,
        bracket: &Bracket::default(),
        now_ms: 10_000,
        rearmed: None,
    };
    record(
        &cairn_core::checks_host::IssueFiling,
        db,
        "p",
        "proj",
        "testing",
        &report,
        cairn_core_base::issues::authorship::installation_machine_authorship("fixture-device", 1)
            .unwrap(),
        Some((attempt, 5)),
        &names,
        None,
    )
    .await
    .map(|recorded| recorded.note)
}

#[tokio::test]
async fn rowless_macos_death_attaches_to_its_labelled_owner_and_refuses_two() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "failed", "incident:infrastructure:rust-tests:macos").await;
    rowless_macos_death(&db, "No machine satisfies os macos", "attempt-1")
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    let (number, class) = db
        .query_one(
            "SELECT i.number,m.class FROM main_incidents m JOIN issues i ON i.id=m.issue_id",
            (),
            |r| Ok((r.i64(0)?, r.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!((number, class.as_str()), (1, "infrastructure"));
    labelled_issue(&db, 2, "active", "incident:infrastructure:rust-tests:macos").await;
    rowless_macos_death(&db, "a different cause", "attempt-2")
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    assert_eq!(count(&db, "main_incidents").await, 1);

    let (_other_temp, other_db) = fixture().await;
    labelled_issue(
        &other_db,
        1,
        "failed",
        "incident:infrastructure:rust-tests:macos",
    )
    .await;
    labelled_issue(
        &other_db,
        2,
        "active",
        "incident:infrastructure:rust-tests:macos",
    )
    .await;
    rowless_macos_death(&other_db, "No machine satisfies os macos", "attempt-3")
        .await
        .unwrap_err();
    assert_eq!(count(&other_db, "issues").await, 2);
    assert_eq!(count(&other_db, "main_incidents").await, 0);
}

#[tokio::test]
async fn durable_link_beats_later_labels_and_ambiguity_for_the_same_fingerprint() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "active", "incident:test-failure:binary$labelled").await;
    let first = red_on(&db, "first", "binary$labelled").await;
    record_verdict(&db, &first, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    labelled_issue(&db, 2, "active", "incident:test-failure:binary$labelled").await;
    labelled_issue(&db, 3, "active", "incident:test-failure:binary$labelled").await;
    let second = red_on(&db, "second", "binary$labelled").await;
    record_verdict(&db, &second, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 3);
    let bodies_on_one = db
        .query_one(
            "SELECT COUNT(*) FROM comments c JOIN issues i ON i.id=c.issue_id WHERE i.number=1",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(bodies_on_one, 2);
}

#[tokio::test]
async fn infrastructure_label_does_not_capture_other_lane_classes_on_the_same_identity() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "failed", "incident:infrastructure:rust-tests:linux").await;
    let no_verdict = CadenceVerdict::NoVerdict {
        row: Some(observation(&db, "nv", "host", &[]).await),
        cause: "test targets did not compile; assertion unavailable".into(),
    };
    record_verdict(&db, &no_verdict, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    let class = db
            .query_one(
                "SELECT m.class FROM main_incidents m JOIN issues i ON i.id=m.issue_id WHERE i.number=2",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
    assert_eq!(class, "no-verdict");
}

#[tokio::test]
async fn titled_lane_failure_owner_is_not_captured_by_infrastructure_prose() {
    let (_temp, db) = fixture().await;
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,description,status,parent_thread_id,created_at,updated_at)
             VALUES('lane','p',1,'Fix rust-tests:macos compile failure','compile','active','feature-thread',1,1);
             UPDATE projects SET next_issue_number=2 WHERE id='p';
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
             VALUES('p','older-lane-fp',1,'rust-tests:macos','error','lane-failure','lane',1);",
        )
        .await
        .unwrap();
    rowless_macos_death(&db, "No machine satisfies os macos", "attempt-1")
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
}

#[tokio::test]
async fn titled_infrastructure_owner_with_persisted_rows_is_not_captured_by_prose() {
    let (_temp, db) = fixture().await;
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,description,status,parent_thread_id,created_at,updated_at)
             VALUES('infra','p',1,'Fix rust-tests:linux placement failure','placement','active','execution-thread',1,1);
             UPDATE projects SET next_issue_number=2 WHERE id='p';
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
             VALUES('p','older-infra-fp',1,'rust-tests:linux','placement','infrastructure','infra',1);",
        )
        .await
        .unwrap();
    let no_verdict = CadenceVerdict::NoVerdict {
        row: Some(observation(&db, "nv", "host", &[]).await),
        cause: "test targets did not compile; assertion unavailable".into(),
    };
    record_verdict(&db, &no_verdict, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
}

async fn historical_link_case(with_open_generation: bool) {
    let (_temp, db) = fixture().await;
    let fingerprint = digest(&[
        "test-failure",
        "rust-tests",
        "binary$hist",
        "assertion failed: boom",
    ]);
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,closed_at,created_at,updated_at)
             VALUES('a','p',1,'Old owner A','closed',100,1,1),
                   ('b','p',2,'New owner B','active',NULL,1,1);
             UPDATE projects SET next_issue_number=3 WHERE id='p';",
    )
    .await
    .unwrap();
    for (generation, issue) in [(1, "a"), (2, "b")] {
        if generation == 2 && !with_open_generation {
            continue;
        }
        db.execute(
                "INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
                 VALUES('p',?1,?2,'binary$hist','s','test-failure',?3,1)",
                params![fingerprint.clone(), generation, issue],
            )
            .await
            .unwrap();
    }
    labelled_issue(&db, 3, "active", "incident:test-failure:binary$hist").await;
    labelled_issue(&db, 4, "active", "incident:test-failure:binary$hist").await;
    let late = red_on(&db, "late", "binary$hist").await;
    record_verdict(&db, &late, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 4);
    let on_a = db
        .query_one(
            "SELECT COUNT(*) FROM comments c JOIN issues i ON i.id=c.issue_id WHERE i.number=1",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(on_a, 1);
}

#[tokio::test]
async fn delayed_evidence_follows_the_historical_generation_despite_ambiguous_labels() {
    historical_link_case(true).await;
    historical_link_case(false).await;
}

#[tokio::test]
async fn resolved_labelled_owner_is_ignored_and_new_event_after_resolution_files_anew() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "active", "incident:test-failure:binary$labelled").await;
    let red = red_on(&db, "red", "binary$labelled").await;
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    db.execute(
        "UPDATE issues SET status='merged',merged_at=1 WHERE id='lab-1'",
        (),
    )
    .await
    .unwrap();
    let recurrence = red_on(&db, "recurrence", "binary$labelled").await;
    record_verdict(&db, &recurrence, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    assert_eq!(count(&db, "main_incidents").await, 2);
    let new_owner = db
        .query_one(
            "SELECT i.number FROM main_incidents m JOIN issues i ON i.id=m.issue_id
                 WHERE m.generation=2",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(new_owner, 2);
}

const PUBLICATION_REPLAY: [(i64, &str); 9] = [
        (6505, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (4158988) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at 72d7d213c4e4d6138b0868a8041735a06a91f533, origin at fed7cc02181a1c0678ab6980ad1802e6e3697dcc); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6560, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (2645238) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at 589093f7443343aaba7e50f1fdb706d01e049fd3, origin at c253ed2fef2a224c6919f2b13dd187a05d9dfee6); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6590, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (1779193) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at 00f3a5aedb0ed9d9092489e9c444981a55b55e0d, origin at e5a347bbbd4e8b8018f47e968e64ab17863d7237); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6602, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (3271138) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at c7a4a5c43b7ec8b294409f2002e1762775361956, origin at cd46ad1133d103761c3b3049cbbe068b26d63687); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6617, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (3744700) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at f87532637f74a0eb84771110277bd891ca6972be, origin at 2e8e6332cde296f0ffb414260ee3760a45f06648); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6626, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (1481723) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at 3dc00e3452a0df694007044acf27680fe4ab46ab, origin at 96d3c2aba068ba28a46cfb75842671444d322c6d); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6644, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (1342811) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at fdd36b9c6e590a3cb2293bf082cded85240b4fc4, origin at 990264328d693dfab5120a37ab4bd66df411e6aa); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6653, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (3861649) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at 756b592a899d18c23719b071792a693efedb7195, origin at 2eb29281c67a0c1b00a563379615739c009ef284); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6661, "test orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip has been running for over 60 seconds\n\nthread 'orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip' (3182373) panicked at os/cairn-core/src/orchestrator/base_branch_sync_tests.rs:1229:13:\nthe replayed parent's publication was never recorded (store at abdad88beec4fdac7a74646f8d3c0a6f018f54f2, origin at 085142238b56637dbe420db14f9e65c2ff414594); publishing now says: Ok(())\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
    ];
const STALE_BOUNDARY: [(i64, &str); 9] = [
        (6524, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (3938272) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794139560)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6576, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (2411162) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794132975)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6587, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (1620598) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794180836)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6603, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (3087501) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794187119)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6620, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (3560732) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794193613)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6628, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (1286476) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794199948)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6642, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (1082753) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794205616)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6651, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (3641400) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794214509)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
        (6662, "thread 'backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts' (3010261) panicked at os/cairn-core/src/backends/claude.rs:1055:9:\nassertion `left == right` failed\n  left: Some(1794225841)\n right: None\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"),
    ];

fn test_fingerprint(test: &str, excerpt: &str) -> String {
    digest(&[
        "test-failure",
        "rust-tests",
        test,
        &assertion_signature(excerpt),
    ])
}

#[test]
fn carried_red_diagnostics_keep_one_fingerprint_per_test_and_mechanism() {
    for (test, excerpts, signature) in [
            (
                "cairn-core::cairn_core$orchestrator::base_branch_sync::tests::a_base_advance_replay_of_a_published_parent_is_published_over_its_old_tip",
                PUBLICATION_REPLAY,
                "the replayed parent's publication was never recorded (store at <id>, origin at <id>); publishing now says: Ok(())",
            ),
            (
                "cairn-core::cairn_core$backends::claude::account_reach_tests::a_stale_boundary_rearms_instead_of_burning_launch_attempts",
                STALE_BOUNDARY,
                "assertion `left == right` failed | left: Some(<unix-time>) | right: None",
            ),
        ] {
            for (issue, excerpt) in excerpts {
                assert_eq!(assertion_signature(excerpt), signature, "cairn/{issue}");
            }
            let fingerprints: std::collections::BTreeSet<_> = excerpts
                .iter()
                .map(|(_, excerpt)| test_fingerprint(test, excerpt))
                .collect();
            assert_eq!(fingerprints.len(), 1, "{test}: {fingerprints:?}");
        }
    let (_, replay) = PUBLICATION_REPLAY[0];
    assert_ne!(
        test_fingerprint("t", replay),
        test_fingerprint(
            "t",
            &replay.replace(
                "publishing now says: Ok(())",
                "publishing now says: Err(Drift)"
            )
        ),
    );
    let (_, stale) = STALE_BOUNDARY[0];
    assert_ne!(
        test_fingerprint("t", stale),
        test_fingerprint("t", &stale.replace("right: None", "right: Some(3)")),
    );
    assert_ne!(
        assertion_signature("expected 3 rows, got 2"),
        assertion_signature("expected 3 rows, got 4")
    );
    assert_ne!(
        assertion_signature("os error 2147500037"),
        assertion_signature("os error 2147942405")
    );
}

#[test]
fn run_nonces_and_harness_lines_leave_the_signature_wherever_they_appear() {
    let run = |dir: &str, sha: &str, uuid: &str, pid: u32, port: u16, tid: u32| {
        format!(
                "        SLOW [> 60.000s] crate::bin some::test\n\
                 --- STDERR:              crate::bin some::test ---\n\
                 serving on 127.0.0.1:{port} for pid {pid}\n\
                 thread 'some::test' ({tid}) panicked at src/lib.rs:{tid}:9:\n\
                 clone of {dir}/repo at {sha} for job {uuid} failed: 3 of 4 refs\n\
                 note: Some details are omitted, run with `RUST_BACKTRACE=full` for a verbose backtrace."
            )
    };
    let a = run(
        "/tmp/.tmpAb12Cd",
        "0123456789abcdef0123",
        "aabbccdd-1111-2222-3333-444444444444",
        41,
        40001,
        7,
    );
    let b = run(
        "/private/var/folders/x1/T/.tmpZz99Yy",
        "fedcba98765432100000",
        "11223344-5555-6666-7777-888888888888",
        52,
        52002,
        8,
    );
    assert_eq!(assertion_signature(&a), assertion_signature(&b));
    for operator in ["==", "!="] {
        for message in ["", ": got 3 rows"] {
            let excerpt = |tid: u32, right: &str| {
                format!(
                    "thread 'eq' ({tid}) panicked at src/a.rs:{tid}:9:\nassertion `left {operator} right` failed{message}\n left: 1\n right: {right}"
                )
            };
            let first = assertion_signature(&excerpt(7, "2"));
            assert_eq!(
                first,
                format!("assertion `left {operator} right` failed{message} | left: 1 | right: 2")
            );
            assert_eq!(first, assertion_signature(&excerpt(8, "2")));
            assert_ne!(first, assertion_signature(&excerpt(8, "3")));
            assert_eq!(
                assertion_signature(&excerpt(7, "/tmp/.tmpAb12Cd")),
                assertion_signature(&excerpt(8, "/tmp/.tmpZz99Yy"))
            );
            let huge = assertion_signature(&excerpt(7, &"界".repeat(500)));
            assert!(huge.chars().count() <= 607, "{huge}");
            assert!(huge.ends_with('…'));
            assert_eq!(
                cairn_checks::main_report::failure_signature(&excerpt(7, &"界".repeat(500))),
                huge
            );
        }
    }
    assert_eq!(
        cairn_checks::main_report::failure_signature(
            "thread 't' (7) panicked at src/a.rs:1:2:\nexpected 3 rows, got 2\nleft: ignored"
        ),
        "expected 3 rows, got 2"
    );
    assert_eq!(
        assertion_signature(
            "assertion `left == right` failed\n  left: Rect {\n    right: 10,\n  }\n right: 12"
        ),
        "assertion `left == right` failed | left: Rect { | right: 12"
    );
    let overflow = |tid: u32, addr: &str| {
        format!(
                "thread 'served resource read within a 1048576-byte stack' ({tid}) has overflowed its stack\n\
                 fatal runtime error: stack overflow, aborting at {addr}"
            )
    };
    assert_eq!(
            assertion_signature(&overflow(851609, "0x7ffd5e2a9c40")),
            "thread 'served resource read within a 1048576-byte stack' (<tid>) has overflowed its stack\n\
             fatal runtime error: stack overflow, aborting at <addr>"
        );
    assert_eq!(
        assertion_signature(&overflow(851609, "0x7ffd5e2a9c40")),
        assertion_signature(&overflow(3480612, "0xffff8b31d0a0"))
    );
    assert_ne!(
        assertion_signature("flags 0x1f"),
        assertion_signature("flags 0x2f")
    );
    assert_eq!(
            assertion_signature(
                "test some::test has been running for over 60 seconds\nnote: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"
            ),
            ""
        );
}

#[tokio::test]
async fn an_open_incident_owns_its_test_identity_when_the_signature_changes() {
    let (_temp, db) = fixture().await;
    let test = "binary$carried::red";
    let first = CadenceVerdict::Complete(
        observation(
            &db,
            "first",
            "host",
            &[(test, "failed", "assertion failed: replay never recorded")],
        )
        .await,
    );
    record_verdict(&db, &first, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 1);
    db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at)
             VALUES('human','p',2,'Fix failing `{test}`','backlog','feature-thread',1,1);
             UPDATE projects SET next_issue_number=3 WHERE id='p';"
        ))
        .await
        .unwrap();
    let changed = CadenceVerdict::Complete(
        observation(
            &db,
            "changed",
            "host",
            &[(
                test,
                "failed",
                "assertion `left == right` failed: replay recorded twice\n  left: 2\n right: 1",
            )],
        )
        .await,
    );
    record_verdict(&db, &changed, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    let owners = db
        .query_all(
            "SELECT DISTINCT i.number FROM main_incidents m JOIN issues i ON i.id=m.issue_id",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(owners, vec![1]);
    assert_eq!(count(&db, "main_incidents").await, 2);
    let comment = db
        .query_one(
            "SELECT c.content FROM comments c JOIN issues i ON i.id=c.issue_id
                 WHERE i.number=1 AND c.content LIKE '%Signature changed from%'",
            (),
            |r| r.text(0),
        )
        .await
        .unwrap();
    assert!(
        comment.contains("assertion failed: replay never recorded")
            && comment.contains("replay recorded twice"),
        "{comment}"
    );
}

#[tokio::test]
async fn resolved_second_labelled_owner_does_not_make_ownership_ambiguous() {
    let (_temp, db) = fixture().await;
    labelled_issue(&db, 1, "active", "incident:test-failure:binary$labelled").await;
    labelled_issue(&db, 2, "closed", "incident:test-failure:binary$labelled").await;
    db.execute("UPDATE issues SET closed_at=1 WHERE id='lab-2'", ())
        .await
        .unwrap();
    let red = red_on(&db, "red", "binary$labelled").await;
    record_verdict(&db, &red, &Comparison::Baseline, &Bracket::default())
        .await
        .unwrap();
    assert_eq!(count(&db, "issues").await, 2);
    let number = db
        .query_one(
            "SELECT i.number FROM main_incidents m JOIN issues i ON i.id=m.issue_id",
            (),
            |r| r.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(number, 1);
}
