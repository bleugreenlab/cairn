use cairn_checks::cadence_rows::{BaseMatch, TestRate};
use cairn_checks::main_ancestry::MainChain;
use cairn_checks::main_report::{failure_signature, CadenceRow, TestOutcome};
use cairn_core::execution::cache::CheckResultCacheEntry;
use cairn_core::execution::check_parsers::ParsedCheckResult;
use cairn_core::execution::checks_base::{
    attribute_on_chain, complete_red_failures, failing_tests, known_signature, partition, BaseAt,
    BaseAttribution, BaseRow, BranchFailure, FailingDifferently, Ledger, OtherJobFailure,
    RateOnMain,
};
use cairn_core_base::storage::LocalDb;
use std::collections::HashMap;

mod tests {
    use super::*;
    use cairn_checks::main_report::Failure;
    use cairn_core::execution::checks_base::tests::{failures, main_row};

    fn names(tests: &[&str]) -> Vec<String> {
        tests.iter().map(|test| test.to_string()).collect()
    }

    fn texts(attribution: &BaseAttribution) -> Vec<String> {
        attribution.line_texts()
    }

    const BASE: &str = "4a52d52e0000";

    fn found(row: &CadenceRow) -> Result<Option<(&CadenceRow, BaseMatch)>, String> {
        Ok(Some((row, BaseMatch::Commit)))
    }

    #[test]
    fn at_the_base_each_failure_lands_by_what_the_row_recorded() {
        let row = main_row(
            BASE,
            &[
                ("core red", "failed"),
                ("core b", "passed"),
                ("core skipped", "skipped"),
            ],
        );
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core red", "core b", "core skipped", "core new"]),
            found(&row),
        );
        assert_eq!(attribution.red_at_base, names(&["core red"]));
        assert_eq!(attribution.green_at_base, names(&["core b"]));
        assert_eq!(
            attribution.unknown_at_base,
            names(&["core skipped", "core new"])
        );
        assert!(!attribution.accounted_by_base());

        let only_reds = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core red"]),
            found(&row),
        );
        assert!(only_reds.accounted_by_base());
    }

    #[test]
    fn without_a_row_at_the_base_every_failure_is_unknown() {
        for read in [Ok(None), Err("database is locked".to_string())] {
            let attribution = partition(
                BASE,
                "macos",
                "rust-tests",
                &failures(&["core a", "core b"]),
                read,
            );
            assert!(attribution.red_at_base.is_empty() && attribution.green_at_base.is_empty());
            assert_eq!(attribution.unknown_at_base, names(&["core a", "core b"]));
            assert!(!attribution.accounted_by_base());
        }
    }

    #[test]
    fn every_base_row_state_says_what_it_compared() {
        let row = main_row(BASE, &[("core red", "failed"), ("core green", "passed")]);
        let lane = failures(&["core red", "core green", "core new"]);
        let commit = partition(BASE, "linux", "rust-tests", &lane, found(&row));
        assert_eq!(
            commit.headline(),
            "1 failed here, passed at base on linux; 1 unknown at base (not run at base); \
             1 red at base"
        );
        assert_eq!(
            commit.compared(),
            "main `4a52d52e0000` on linux (cairn://p/cairn/check-observations/e884003b)"
        );
        assert_eq!(
            commit.line_texts()[0],
            "compared against main `4a52d52e0000` on linux \
             (cairn://p/cairn/check-observations/e884003b)"
        );
        assert!(commit
            .lines()
            .iter()
            .all(|line| line.observation.as_deref() == Some(row.reference.as_str())));

        let other = main_row("6bfe8619aaaabbbb", &[("core red", "failed")]);
        let tree = partition(
            BASE,
            "linux",
            "rust-tests",
            &lane,
            Ok(Some((&other, BaseMatch::Tree))),
        );
        assert_eq!(
            tree.compared(),
            "main `6bfe8619aaaa` on linux (cairn://p/cairn/check-observations/e884003b), \
             same tree as base `4a52d52e0000`"
        );

        let absent = partition(BASE, "macos", "frontend-tests", &lane, Ok(None));
        assert_eq!(
            absent.headline(),
            "3 unknown at base (no complete run at base on macos)"
        );
        assert_eq!(
            absent.compared(),
            "base `4a52d52e0000` on macos, no qualifying row"
        );
        let remedy = "For an answer, request the suite at the base: write cairn:~/checks \
                      {suite:\"frontend-tests\", revision:\"4a52d52e0000\"}";
        let line = &absent.lines()[0];
        assert_eq!(line.remedy.as_deref(), Some(remedy));
        assert!(line.observation.is_none());
        assert!(!line.text.contains("cairn:~/checks"), "{}", line.text);
        assert!(absent.line_texts()[1].ends_with(remedy));

        let mut tree_unread = partition(BASE, "macos", "frontend-tests", &lane, Ok(None));
        tree_unread.base_tree_unread = true;
        assert_eq!(
            tree_unread.headline(),
            "3 unknown at base (no complete run at base on macos; base tree unread)"
        );

        let unread = partition(
            BASE,
            "macos",
            "rust-tests",
            &lane,
            Err("no such table: check_test_results".to_string()),
        );
        assert_eq!(
            unread.headline(),
            "3 unknown at base (main's runs at base on macos could not be read)"
        );
        assert!(unread.line_texts()[1].contains("no such table"));

        for attribution in [&commit, &tree, &absent, &tree_unread, &unread] {
            let rendered = format!(
                "{}\n{}\n{}",
                attribution.headline(),
                attribution.line_texts().join("\n"),
                serde_json::to_string(attribution).unwrap()
            );
            for stale in ["not observed", "unattributed", "base unobserved", "nearest"] {
                assert!(!rendered.contains(stale), "{stale}: {rendered}");
            }
        }
    }

    #[test]
    fn a_main_intermittent_green_at_the_base_is_named_with_its_rate() {
        let row = main_row(
            BASE,
            &[
                ("core flaky", "passed"),
                ("core mine", "passed"),
                ("core unrated", "passed"),
            ],
        );
        let rates = HashMap::from([
            ("core flaky".to_string(), TestRate { red: 3, ran: 10 }),
            ("core mine".to_string(), TestRate { red: 0, ran: 10 }),
        ]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core flaky", "core mine", "core unrated"]),
            found(&row),
        )
        .with_main_rates(Ok(rates.clone()));

        assert_eq!(
            attribution.green_at_base,
            names(&["core mine", "core unrated"])
        );
        assert_eq!(
            attribution.intermittent_on_main,
            vec![RateOnMain {
                name: "core flaky".to_string(),
                red: 3,
                ran: 10
            }]
        );
        assert!(attribution.main_rate_unread.is_none());

        let all_intermittent = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core flaky"]),
            found(&row),
        )
        .with_main_rates(Ok(rates));
        assert!(all_intermittent.accounted_by_base());
    }

    #[test]
    fn an_unread_rate_leaves_intermittence_unknown() {
        let row = main_row(BASE, &[("core a", "passed")]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core a"]),
            found(&row),
        )
        .with_main_rates(Err("database is locked".to_string()));
        assert_eq!(attribution.green_at_base, names(&["core a"]));
        assert_eq!(
            attribution.main_rate_unread.as_deref(),
            Some("database is locked")
        );

        let red = main_row(BASE, &[("core a", "failed")]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core a"]),
            found(&red),
        )
        .with_main_rates(Err("database is locked".to_string()));
        assert!(attribution.main_rate_unread.is_none());
    }

    #[test]
    fn a_different_failure_signature_at_the_base_is_kept_apart() {
        let mut row = main_row(
            BASE,
            &[
                ("core a", "failed"),
                ("core b", "failed"),
                ("core c", "failed"),
            ],
        );
        let overflow = |tid: u32| {
            format!(
                "thread 'served resource read within a 1048576-byte stack' ({tid}) has overflowed its stack\n\
                 fatal runtime error: stack overflow, aborting"
            )
        };
        let rows = |got: u32| {
            format!("thread 'core e' (17) panicked at src/e.rs:3:5:\nexpected 3 rows, got {got}")
        };
        let equality = |tid: u32, right: u32| {
            format!("thread 'eq' ({tid}) panicked at src/e.rs:3:5:\nassertion `left == right` failed\n  left: 1\n right: {right}")
        };
        for (test, excerpt) in [
            ("core d", overflow(3480612)),
            ("core e", rows(2)),
            ("core f", equality(17, 2)),
            ("core g", equality(17, 2)),
        ] {
            row.tests.insert(
                test.to_string(),
                TestOutcome::Failed(Failure {
                    signature: failure_signature(&excerpt),
                    host_condition: None,
                    ending: None,
                    span: None,
                }),
            );
        }
        let from_excerpt = |name: &str, excerpt: String| BranchFailure {
            name: name.to_string(),
            signature: known_signature(&failure_signature(&excerpt)),
        };
        let lane = vec![
            from_excerpt("core d", overflow(851609)),
            from_excerpt("core e", rows(4)),
            from_excerpt("core f", equality(39, 3)),
            from_excerpt("core g", equality(39, 2)),
            BranchFailure {
                name: "core a".to_string(),
                signature: Some("left: 2 right: 1".to_string()),
            },
            BranchFailure {
                name: "core b".to_string(),
                signature: Some("boom".to_string()),
            },
            BranchFailure {
                name: "core c".to_string(),
                signature: None,
            },
        ];
        let attribution = partition(BASE, "linux", "rust-tests", &lane, found(&row));
        assert_eq!(
            attribution.failing_differently,
            vec![
                FailingDifferently {
                    name: "core e".to_string(),
                    here: "expected 3 rows, got 4".to_string(),
                    at_base: "expected 3 rows, got 2".to_string(),
                },
                FailingDifferently {
                    name: "core f".to_string(),
                    here: "assertion `left == right` failed | left: 1 | right: 3".to_string(),
                    at_base: "assertion `left == right` failed | left: 1 | right: 2".to_string(),
                },
                FailingDifferently {
                    name: "core a".to_string(),
                    here: "left: 2 right: 1".to_string(),
                    at_base: "boom".to_string(),
                },
            ]
        );
        assert_eq!(
            attribution.red_at_base,
            names(&["core d", "core g", "core b", "core c"])
        );
    }

    #[test]
    fn a_plan_audit_failure_is_read_against_the_bases_audit() {
        use cairn_checks::main_report::{AuditFinding, RowAudit};
        let audited = |evaluated: bool| {
            let mut row = main_row(BASE, &[("t", "passed")]);
            row.plan_audit = Some(RowAudit {
                evaluated,
                note: None,
                findings: [
                    ("red", "failed"),
                    ("expired", "stale"),
                    ("known", "allowlisted"),
                ]
                .into_iter()
                .map(|(id, status)| {
                    (
                        id.to_string(),
                        AuditFinding {
                            status: status.to_string(),
                            issue: None,
                            excerpt: None,
                        },
                    )
                })
                .collect(),
            });
            row
        };
        let lane = failures(&[
            "plan-audit red",
            "plan-audit expired",
            "plan-audit known",
            "plan-audit new",
            "t",
        ]);

        let audited_row = audited(true);
        let attribution = partition(BASE, "linux", "rust-tests", &lane, found(&audited_row));
        assert_eq!(
            attribution.red_at_base,
            names(&["plan-audit red", "plan-audit expired"])
        );
        assert_eq!(
            attribution.green_at_base,
            names(&["plan-audit known", "plan-audit new", "t"])
        );
        assert!(attribution.unknown_at_base.is_empty());

        for row in [audited(false), main_row(BASE, &[("t", "passed")])] {
            let attribution = partition(BASE, "linux", "rust-tests", &lane, found(&row));
            assert!(attribution.red_at_base.is_empty());
            assert_eq!(attribution.green_at_base, names(&["t"]));
            assert_eq!(attribution.unknown_at_base.len(), 4);
        }
    }

    #[test]
    fn a_complete_red_names_its_failures_with_their_signatures() {
        let parsed: ParsedCheckResult = serde_json::from_value(serde_json::json!({
            "schemaVersion": 1, "complete": true, "selection": "full",
            "parser": "nextest", "passed": 5, "failed": 1, "skipped": 0,
            "tests": [{"id": "core a", "status": "failed",
                       "failureMessage": "thread 'a' (7) panicked at a.rs:1:\nleft: 2 right: 1"}],
            "failures": [{"name": "core a"}, {"name": "plan-audit a.rs|wide-scan|events|aa"}],
        }))
        .unwrap();
        assert_eq!(
            complete_red_failures(false, false, None, Some(&parsed)),
            Some(vec![
                BranchFailure {
                    name: "core a".to_string(),
                    signature: Some("left: 2 right: 1".to_string()),
                },
                BranchFailure {
                    name: "plan-audit a.rs|wide-scan|events|aa".to_string(),
                    signature: None,
                },
            ])
        );
    }

    #[test]
    fn the_structured_result_carries_the_rendered_headline_and_lines() {
        let row = main_row(BASE, &[("core a", "passed")]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core a"]),
            found(&row),
        )
        .with_other_jobs(Ok(vec![OtherJobFailure {
            name: "core a".to_string(),
            observation: "cairn://p/cairn/check-observations/other".to_string(),
            commit: "6bfe8619aaaabbbb".to_string(),
            platform: "linux".to_string(),
            cadence: "review".to_string(),
            signature: "left: 2 right: 1".to_string(),
            same_failure: None,
            job: "job-secret".to_string(),
        }]))
        .with_elsewhere(Err("no such table".to_string()));
        let json = serde_json::to_value(&attribution).unwrap();
        assert_eq!(json["greenAtBase"], serde_json::json!(["core a"]));
        assert_eq!(json["check"], "rust-tests");
        assert_eq!(json["baseRow"]["state"], "found");
        assert_eq!(json["baseRow"]["matched"], "commit");
        assert_eq!(json["baseRow"]["observation"], row.reference.as_str());
        assert_eq!(json["compared"], attribution.compared());
        assert_eq!(json["accountedByBase"], false);
        assert_eq!(json["elsewhereUnread"], "no such table");
        assert_eq!(json["lines"][0]["kind"], "greenAtBase");
        assert_eq!(json["lines"][0]["observation"], row.reference.as_str());
        assert_eq!(json["lines"][1]["kind"], "unread");
        assert_eq!(
            json["lines"][0]["text"],
            serde_json::Value::String(texts(&attribution)[1].clone())
        );
        assert!(texts(&attribution)[1].ends_with(
            "core a (also red on 1 row of 1 other job: cairn://p/cairn/check-observations/other \
             at `6bfe8619aaaa` on linux, a review row, `left: 2 right: 1`)"
        ));
        assert!(!json.to_string().contains("job-secret"));
    }

    #[test]
    fn only_a_test_runners_complete_red_is_attributed() {
        let row = |parser: &str, passed: bool, kind: Option<&str>| CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            project_id: "p".to_string(),
            tree_hash: "t".to_string(),
            input_hash: "i".to_string(),
            check_name: "rust-tests".to_string(),
            exit_code: if passed { 0 } else { 100 },
            passed,
            output_tail: String::new(),
            duration_ms: 1,
            ran_at: 1,
            target_results_json: Some(
                serde_json::json!({
                    "schemaVersion": 1, "complete": true, "selection": "full",
                    "parser": parser, "passed": 5, "failed": 1, "skipped": 0,
                    "failures": [{"name": "core a"}],
                })
                .to_string(),
            ),
            job_id: Some("job".to_string()),
            cached: Some(false),
            failure_kind: kind.map(str::to_string),
            infra_failure_streak: 0,
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: None,
            governing_revision: None,
        };
        assert_eq!(
            failing_tests(&row("nextest", false, None)),
            Some(failures(&["core a"]))
        );
        assert_eq!(failing_tests(&row("nextest", true, None)), None);
        assert_eq!(
            failing_tests(&row("rust-lint", false, None)),
            None,
            "a lint subtracts its own base"
        );
        assert_eq!(
            failing_tests(&row("nextest", false, Some("timed_out"))),
            None,
            "a death names no failure main could hold"
        );
    }

    struct Observation<'a> {
        id: &'a str,
        commit: &'a str,
        platform: &'a str,
        job: &'a str,
        cadence: &'a str,
        ran_at: i64,
        tests: &'a [(&'a str, &'a str, &'a str)],
    }

    async fn ledger_db(temp: &tempfile::TempDir) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(temp.path().join("attribution.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        db
    }

    async fn observe(db: &LocalDb, row: Observation<'_>) {
        observe_tree(db, row, None).await
    }

    async fn observe_tree(db: &LocalDb, row: Observation<'_>, tree: Option<&str>) {
        let Observation {
            id,
            commit,
            platform,
            job,
            cadence,
            ran_at,
            tests,
        } = row;
        let (exit_code, verdict) = if tests.iter().any(|(_, status, _)| *status == "failed") {
            (100, "failed")
        } else {
            (0, "passed")
        };
        let tree = tree.map_or_else(|| format!("t-{id}"), str::to_string);
        let mut script = format!(
            "INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms, job_id,
                cadence, output_tail, executor_id, verdict_platform, public_handle, selection)
             VALUES('{id}','p','{commit}','{tree}','rust-tests','i-{id}','env',{exit_code},
                    '{verdict}',1,1,1,1,{ran_at},5,'{job}','{cadence}','','host','{platform}',
                    'h-{id}','full');"
        );
        for (test, status, excerpt) in tests {
            script.push_str(&format!(
                "INSERT INTO check_test_results (observation_id, test_id, status, failure_excerpt)
                 VALUES('{id}','{test}','{status}','{excerpt}');"
            ));
        }
        db.execute_script(script).await.unwrap();
    }

    fn ledger<'a>(platform: &'a str) -> Ledger<'a> {
        Ledger {
            project_id: "p",
            project_key: "cairn",
            job_id: "job-branch",
            check: "rust-tests",
            platform,
        }
    }

    fn chain(depth: usize) -> MainChain {
        let commits: Vec<String> = std::iter::once("base".to_string())
            .chain((1..=depth).map(|depth| format!("c{depth}")))
            .collect();
        MainChain::from_log(&commits.join("\n"))
    }

    const BASE_TREE: &str = "tree-of-base";

    async fn attribute_at(
        db: &LocalDb,
        platform: &str,
        chain: &MainChain,
        tree: Option<&str>,
        lane: &[BranchFailure],
    ) -> BaseAttribution {
        attribute_trusting(db, platform, &[platform], chain, tree, lane).await
    }

    async fn attribute_trusting(
        db: &LocalDb,
        platform: &str,
        trusted: &[&str],
        chain: &MainChain,
        tree: Option<&str>,
        lane: &[BranchFailure],
    ) -> BaseAttribution {
        let names = |executor: &str| executor.to_string();
        let base = BaseAt {
            commit: "base",
            tree,
            chain,
        };
        let trusted: Vec<String> = trusted
            .iter()
            .map(|platform| platform.to_string())
            .collect();
        attribute_on_chain(db, ledger(platform), base, Some(&trusted), lane, &names).await
    }

    async fn attribute(
        db: &LocalDb,
        platform: &str,
        chain: &MainChain,
        lane: &[BranchFailure],
    ) -> BaseAttribution {
        attribute_at(db, platform, chain, Some(BASE_TREE), lane).await
    }

    const NOTIFICATION_TESTS: [&str; 4] = [
        "notification_center::tests::badge_counts_unread",
        "notification_center::tests::dismiss_clears_badge",
        "notification_center::tests::groups_by_thread",
        "notification_center::tests::mutes_hide_rows",
    ];

    fn red_rows(tests: &[&'static str]) -> Vec<(&'static str, &'static str, &'static str)> {
        tests.iter().map(|test| (*test, "failed", "boom")).collect()
    }

    #[tokio::test]
    async fn a_qualified_lane_is_compared_with_its_own_architecture() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let insert = |id: &str, commit: &str, arch: &str, ran_at: i64, verdict: &str| {
            let (exit_code, status) = if verdict == "passed" {
                (0, "passed")
            } else {
                (100, "failed")
            };
            format!(
                "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, verdict_arch,
                    public_handle, selection)
                 VALUES('{id}','p','{commit}','{BASE_TREE}','rust-tests','i-{id}','env',{exit_code},
                        '{verdict}',1,1,1,1,{ran_at},5,'main:p','main','','host','linux','{arch}',
                        'h-{id}','full');
                 INSERT INTO check_test_results (observation_id, test_id, status, failure_excerpt)
                 VALUES('{id}','core a','{status}','boom');"
            )
        };
        db.execute_script(insert("arm", "base", "aarch64", 9, "failed"))
            .await
            .unwrap();
        let lane = failures(&["core a"]);
        let on = |trusted: &'static str| {
            let (db, lane) = (&db, &lane);
            async move {
                attribute_trusting(db, "linux", &[trusted], &chain(1), Some(BASE_TREE), lane).await
            }
        };
        assert_eq!(on("linux").await.red_at_base, names(&["core a"]));
        assert_eq!(
            on("linux/x86_64").await.base_row,
            BaseRow::Absent,
            "an aarch64 red is not this lane's base, by commit or by tree"
        );
        db.execute_script(insert("x86", "base", "x86_64", 2, "passed"))
            .await
            .unwrap();
        let qualified = on("linux/x86_64").await;
        assert_eq!(qualified.green_at_base, names(&["core a"]));
        assert!(qualified.red_at_base.is_empty());
    }

    #[tokio::test]
    async fn the_887889f3_pair_reads_red_at_base_on_linux_and_unknown_on_macos() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 2,
                tests: &red_rows(&NOTIFICATION_TESTS),
            },
        )
        .await;
        observe(
            &db,
            Observation {
                id: "mac-old",
                commit: "c1",
                platform: "macos",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("other", "passed", "")],
            },
        )
        .await;
        let lane = failures(&NOTIFICATION_TESTS);

        let linux = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(linux.red_at_base, names(&NOTIFICATION_TESTS));
        assert_eq!(linux.headline(), "4 red at base on linux");
        assert!(linux.accounted_by_base());
        assert_eq!(
            linux.compared(),
            "main `base` on linux (cairn://p/cairn/check-observations/1)"
        );

        let macos = attribute(&db, "macos", &chain(1), &lane).await;
        assert_eq!(macos.base_row, BaseRow::Absent);
        assert_eq!(macos.unknown_at_base, names(&NOTIFICATION_TESTS));
        assert!(!macos.accounted_by_base());
        assert_eq!(
            macos.headline(),
            "4 unknown at base (no complete run at base on macos)"
        );
        let tests = NOTIFICATION_TESTS.join(", ");
        assert_eq!(
            texts(&macos),
            vec![
                "compared against base `base` on macos, no qualifying row".to_string(),
                format!(
                    "4 unknown at base: no complete rust-tests run at base on macos: {tests}. \
                     For an answer, request the suite at the base: write cairn:~/checks \
                     {{suite:\"rust-tests\", revision:\"base\"}}"
                ),
                format!(
                    "4 red at base on linux, another platform's run and not a macos verdict: \
                     {tests} (cairn://p/cairn/check-observations/1)"
                ),
            ]
        );
        let rendered = format!(
            "{}\n{}\n{}",
            macos.headline(),
            texts(&macos).join("\n"),
            serde_json::to_string(&macos).unwrap()
        );
        for stale in ["c1", "check-observations/2", "not observed", "unattributed"] {
            assert!(!rendered.contains(stale), "{stale}: {rendered}");
        }
    }

    #[tokio::test]
    async fn a_trusted_platforms_row_at_the_base_answers_for_another_platforms_lane() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &red_rows(&NOTIFICATION_TESTS),
            },
        )
        .await;
        let lane = failures(&NOTIFICATION_TESTS);
        let either = attribute_trusting(
            &db,
            "macos",
            &["macos", "linux"],
            &chain(1),
            Some(BASE_TREE),
            &lane,
        )
        .await;
        assert_eq!(either.red_at_base, names(&NOTIFICATION_TESTS));
        assert_eq!(either.headline(), "4 red at base on linux");
        assert_eq!(
            either.compared(),
            "main `base` on linux (cairn://p/cairn/check-observations/1)"
        );
        assert!(either.red_at_base_elsewhere.is_empty());

        let scoped = attribute(&db, "macos", &chain(1), &lane).await;
        assert_eq!(scoped.base_row, BaseRow::Absent);
        assert_eq!(
            scoped.headline(),
            "4 unknown at base (no complete run at base on macos)"
        );

        let empty = tempfile::tempdir().unwrap();
        let empty = ledger_db(&empty).await;
        let neither = attribute_trusting(
            &empty,
            "macos",
            &["macos", "linux"],
            &chain(1),
            Some(BASE_TREE),
            &lane,
        )
        .await;
        assert_eq!(
            neither.headline(),
            "4 unknown at base (no complete run at base on macos or linux)"
        );
        assert_eq!(
            neither.compared(),
            "base `base` on macos or linux, no qualifying row"
        );
    }

    #[tokio::test]
    async fn an_older_row_that_failed_the_same_tests_is_never_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "mac-old",
                commit: "c1",
                platform: "macos",
                job: "main:p",
                cadence: "main",
                ran_at: 3,
                tests: &red_rows(&NOTIFICATION_TESTS),
            },
        )
        .await;
        let attribution = attribute(&db, "macos", &chain(1), &failures(&NOTIFICATION_TESTS)).await;
        assert_eq!(attribution.base_row, BaseRow::Absent);
        assert_eq!(attribution.unknown_at_base, names(&NOTIFICATION_TESTS));
        assert!(attribution.red_at_base.is_empty());
        assert!(attribution.red_at_base_elsewhere.is_empty());
        assert!(!texts(&attribution)
            .join("\n")
            .contains("check-observations/1"));
    }

    #[tokio::test]
    async fn a_tree_matched_row_answers_for_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        for (id, commit, job, cadence, ran_at, status) in [
            ("other", "other", "main:p", "main", 1, "failed"),
            ("mine", "head", "job-branch", "review", 2, "passed"),
        ] {
            observe_tree(
                &db,
                Observation {
                    id,
                    commit,
                    platform: "linux",
                    job,
                    cadence,
                    ran_at,
                    tests: &[("a", status, "boom")],
                },
                Some(BASE_TREE),
            )
            .await;
        }
        let lane = failures(&["a"]);
        let attribution = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(attribution.red_at_base, names(&["a"]));
        let row = attribution.base_row.found().expect("a tree-matched row");
        assert_eq!(
            (row.commit.as_str(), row.matched),
            ("other", BaseMatch::Tree)
        );
        assert_eq!(
            texts(&attribution)[0],
            "compared against main `other` on linux (cairn://p/cairn/check-observations/1), \
             same tree as base `base`"
        );

        let unread = attribute_at(&db, "linux", &chain(1), None, &lane).await;
        assert_eq!(unread.base_row, BaseRow::Absent);
        assert_eq!(
            unread.headline(),
            "1 unknown at base (no complete run at base on linux; base tree unread)"
        );
    }

    #[tokio::test]
    async fn a_test_the_base_row_did_not_run_is_unknown_not_passed() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "skipped", ""), ("z", "passed", "")],
            },
        )
        .await;
        let attribution = attribute(&db, "linux", &chain(1), &failures(&["a", "new"])).await;
        assert!(attribution.green_at_base.is_empty());
        assert_eq!(attribution.unknown_at_base, names(&["a", "new"]));
        assert_eq!(
            attribution.headline(),
            "2 unknown at base on linux (not run at base)"
        );
        assert_eq!(
            texts(&attribution)[1],
            "2 unknown at base: the run at base did not run them (new on this branch, or \
             skipped there): a, new"
        );
    }

    #[tokio::test]
    async fn an_unread_base_row_is_unknown_and_says_why() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
        )
        .await;
        db.execute_script("DROP TABLE check_test_results;")
            .await
            .unwrap();
        let attribution = attribute(&db, "linux", &chain(1), &failures(&["a"])).await;
        assert!(
            matches!(attribution.base_row, BaseRow::Unread { .. }),
            "{attribution:?}"
        );
        assert_eq!(attribution.unknown_at_base, names(&["a"]));
        assert_eq!(
            attribution.headline(),
            "1 unknown at base (main's runs at base on linux could not be read)"
        );
        assert!(
            texts(&attribution)[1].contains("check_test_results"),
            "{:?}",
            texts(&attribution)
        );
    }

    #[tokio::test]
    async fn the_exact_base_on_this_platform_answers_green_and_red() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 2,
                tests: &[("red", "failed", "boom"), ("green", "passed", "")],
            },
        )
        .await;
        observe(
            &db,
            Observation {
                id: "mac-base",
                commit: "base",
                platform: "macos",
                job: "main:p",
                cadence: "main",
                ran_at: 3,
                tests: &[("green", "failed", "boom")],
            },
        )
        .await;
        let attribution = attribute(&db, "linux", &chain(2), &failures(&["red", "green"])).await;
        assert_eq!(attribution.red_at_base, names(&["red"]));
        assert_eq!(attribution.green_at_base, names(&["green"]));
        assert_eq!(
            attribution.base_row.found().map(|row| row.matched),
            Some(BaseMatch::Commit)
        );
        assert!(attribution.red_at_base_elsewhere.is_empty());
        assert!(attribution.main_rate_unread.is_none());
    }

    #[tokio::test]
    async fn an_alias_at_the_base_does_not_make_an_older_row_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "source",
                commit: "c1",
                platform: "linux",
                job: "main:p",
                cadence: "manual",
                ran_at: 1,
                tests: &[("a", "passed", "")],
            },
        )
        .await;
        db.execute_script(
            "INSERT INTO check_result_commit_aliases (
                project_id, commit_sha, check_name, environment_fingerprint,
                result_schema_version, source_observation_id, tree_hash, input_hash,
                disposition, evaluated_at)
             VALUES ('p', 'base', 'rust-tests', 'env', 1, 'source', 't-base', 'i-source',
                     'cached', 2);",
        )
        .await
        .unwrap();
        let attribution = attribute(&db, "linux", &chain(1), &failures(&["a"])).await;
        assert_eq!(attribution.base_row, BaseRow::Absent);
        assert!(attribution.green_at_base.is_empty());
        assert_eq!(attribution.unknown_at_base, names(&["a"]));
    }

    #[tokio::test]
    async fn a_suite_no_run_at_base_can_answer_is_unknown_without_a_remedy() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
        )
        .await;
        let names_of = |executor: &str| executor.to_string();
        let base = BaseAt {
            commit: "base",
            tree: Some(BASE_TREE),
            chain: &chain(1),
        };
        let lane = failures(&["a"]);
        let not_at_base =
            attribute_on_chain(&db, ledger("linux"), base, None, &lane, &names_of).await;
        let untrusted =
            attribute_on_chain(&db, ledger("linux"), base, Some(&[]), &lane, &names_of).await;
        for (attribution, state, headline, line) in [
            (
                &not_at_base,
                BaseRow::NotAtBase,
                "1 unknown at base (rust-tests is not a check at base)",
                "1 unknown at base: the checks contract at base does not define rust-tests, so \
                 no run at the base answers for it: a",
            ),
            (
                &untrusted,
                BaseRow::Untrusted,
                "1 unknown at base (rust-tests trusts no platform's verdict)",
                "1 unknown at base: rust-tests declares an empty verdictPlatforms, so no \
                 platform's run is its verdict: a",
            ),
        ] {
            assert_eq!(attribution.base_row, state);
            assert_eq!(attribution.unknown_at_base, names(&["a"]));
            assert!(attribution.red_at_base.is_empty());
            assert_eq!(attribution.headline(), headline);
            let lines = attribution.lines();
            assert_eq!(lines[0].text, line);
            assert!(lines.iter().all(|line| line.remedy.is_none()), "{lines:?}");
            assert!(!texts(attribution).join("\n").contains("cairn:~/checks"));
        }
    }

    #[tokio::test]
    async fn a_full_tree_read_without_a_verdict_is_inconclusive_not_absent() {
        use cairn_checks::cadence_rows::TREE_CANDIDATE_SCAN;
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let empty_ids: Vec<String> = (0..TREE_CANDIDATE_SCAN)
            .map(|n| format!("empty-{n}"))
            .collect();
        for (n, id) in empty_ids.iter().enumerate() {
            observe_tree(
                &db,
                Observation {
                    id,
                    commit: id,
                    platform: "linux",
                    job: "main:p",
                    cadence: "manual",
                    ran_at: 10 + n as i64,
                    tests: &[],
                },
                Some(BASE_TREE),
            )
            .await;
        }
        observe_tree(
            &db,
            Observation {
                id: "past",
                commit: "past",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
            Some(BASE_TREE),
        )
        .await;
        let lane = failures(&["a"]);
        let bounded = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(
            bounded.base_row,
            BaseRow::Inconclusive {
                platforms: vec!["linux".to_string()]
            }
        );
        assert_eq!(bounded.unknown_at_base, names(&["a"]));
        assert_eq!(
            bounded.headline(),
            "1 unknown at base (inconclusive: no complete run within the bounded reads at base \
             on linux)"
        );
        assert!(bounded.lines()[0].text.contains("older runs were not read"));
        assert!(bounded.lines()[0].remedy.is_some());

        db.execute_script("DELETE FROM check_result_observations WHERE id = 'empty-0';")
            .await
            .unwrap();
        let answered = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(answered.red_at_base, names(&["a"]));
        assert_eq!(
            answered.base_row.found().map(|row| row.commit.as_str()),
            Some("past")
        );
    }

    #[tokio::test]
    async fn a_full_commit_seek_moves_on_to_the_next_trusted_platform() {
        use cairn_checks::cadence_rows::BASE_CANDIDATE_SCAN;
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let mut script = String::new();
        for n in 0..BASE_CANDIDATE_SCAN {
            script.push_str(&format!(
                "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, public_handle,
                    selection)
                 VALUES('mac-{n}','p','base','t-mac-{n}','rust-tests','i-mac-{n}','env',0,
                        'passed',1,1,1,1,{},5,'main:p','manual','','host','macos',
                        'h-mac-{n}','full');",
                10 + n
            ));
        }
        db.execute_script(&script).await.unwrap();
        let lane = failures(&["a"]);
        let trusting = ["macos", "linux"];
        let inconclusive =
            attribute_trusting(&db, "macos", &trusting, &chain(1), Some(BASE_TREE), &lane).await;
        assert_eq!(
            inconclusive.base_row,
            BaseRow::Inconclusive {
                platforms: vec!["macos".to_string()]
            }
        );
        assert_eq!(inconclusive.unknown_at_base, names(&["a"]));

        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
        )
        .await;
        let answered =
            attribute_trusting(&db, "macos", &trusting, &chain(1), Some(BASE_TREE), &lane).await;
        assert_eq!(answered.red_at_base, names(&["a"]));
        let row = answered.base_row.found().expect("linux's row at the base");
        assert_eq!(
            (row.platform.as_str(), row.matched),
            ("linux", BaseMatch::Commit)
        );
    }

    #[tokio::test]
    async fn other_jobs_failures_corroborate_without_exempting() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let rows: [(&str, &str, &str, &str, &str, i64, &str); 4] = [
            ("base", "base", "linux", "main:p", "main", 1, "passed"),
            ("same", "x1", "linux", "job-other", "review", 5, "failed"),
            ("differ", "x2", "macos", "job-third", "write", 4, "failed"),
            ("mine", "x3", "linux", "job-branch", "review", 6, "failed"),
        ];
        for (id, commit, platform, job, cadence, ran_at, status) in rows {
            let excerpt = if id == "differ" {
                "other failure"
            } else {
                "left: 2 right: 1"
            };
            observe(
                &db,
                Observation {
                    id,
                    commit,
                    platform,
                    job,
                    cadence,
                    ran_at,
                    tests: &[("a", status, excerpt), ("z", "passed", "")],
                },
            )
            .await;
        }
        let lane = vec![BranchFailure {
            name: "a".to_string(),
            signature: Some("left: 2 right: 1".to_string()),
        }];
        let attribution = attribute(&db, "linux", &chain(1), &lane).await;

        assert_eq!(attribution.green_at_base, names(&["a"]));
        assert!(
            attribution.intermittent_on_main.is_empty(),
            "{attribution:?}"
        );
        let cited: Vec<(&str, Option<bool>)> = attribution
            .other_jobs
            .iter()
            .map(|row| (row.observation.as_str(), row.same_failure))
            .collect();
        assert_eq!(
            cited,
            vec![
                ("cairn://p/cairn/check-observations/2", Some(true)),
                ("cairn://p/cairn/check-observations/3", Some(false)),
            ]
        );
        let line = &texts(&attribution)[1];
        assert!(
            line.contains("a (also red on 2 rows of 2 other jobs: "),
            "{line}"
        );
        assert!(
            line.contains("at `x1` on linux, a review row, the same failure"),
            "{line}"
        );
        assert!(
            line.contains("at `x2` on macos, a write row, `other failure`"),
            "{line}"
        );
        assert_eq!(
            attribution.headline(),
            "1 failed here, passed at base on linux"
        );
    }
}
