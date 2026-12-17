use super::*;
use cairn_db::storage::check_promotions::{record, LedgerWrite};

const SCHEMA: i64 = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;

fn names(executor: &str) -> String {
    executor.to_string()
}

// --- judge: every refusal, without a store. ---

fn row(selection: &str) -> CadenceRow {
    CadenceRow {
        id: "mq".into(),
        reference: "cairn://p/cairn/check-observations/1".into(),
        commit: "batch".into(),
        governing_revision: Some(ConfigRevision::InTreeCommit("batch".into())),
        input_hash: "lane-input".into(),
        cadence: MERGE_QUEUE_CADENCE.into(),
        platform: "linux".into(),
        executor_id: Some("bbs".into()),
        executor: Some("bbs".into()),
        ran_at_ms: 10,
        verdict_passed: true,
        exit_code: 0,
        complete: true,
        selection: Some(selection.into()),
        tests: BTreeMap::from([("a".to_string(), TestOutcome::Passed)]),
        output_tail: String::new(),
        failure_kind: None,
        lane_started_at_ms: None,
        plan_audit: None,
    }
}

fn source(check: &str, selection: &str) -> Source {
    Source {
        row: row(selection),
        check: check.into(),
        tree_hash: "tree".into(),
        environment_fingerprint: "env".into(),
        verdict_environment_hash: Some("venv".into()),
        result_schema_version: SCHEMA,
        reusable: true,
        deferred_count: 0,
        retried_tests: 0,
    }
}

fn seal(verdict: LaneVerdict) -> Seal {
    Seal {
        verdict,
        platforms: vec!["linux".into()],
        input_hash: "lane-input".into(),
        verdict_environment_hash: "venv".into(),
        governing_revision: ConfigRevision::InTreeCommit("landed".into()),
        landed_tree: "tree".into(),
        receipt_tree: "tree".into(),
    }
}

fn outcome(result: Result<Kind, PromotionError>) -> String {
    match result {
        Ok(Kind::Full) => "full".into(),
        Ok(Kind::Filtered) => "filtered".into(),
        Err(PromotionError::ContractSealMismatch { field, .. }) => format!("seal:{field:?}"),
        Err(PromotionError::TreeMismatch { .. }) => "tree".into(),
        Err(PromotionError::Incomplete { .. }) => "incomplete".into(),
        Err(PromotionError::NotGreen { .. }) => "not-green".into(),
        Err(PromotionError::NotReusable { .. }) => "not-reusable".into(),
        Err(other) => format!("{other:?}"),
    }
}

#[test]
fn judge_promotes_only_a_strict_green_of_the_whole_sealed_lane() {
    let per_test = || (source("rust-tests", "full"), seal(LaneVerdict::PerTest));
    let exit = |check: &str, selection: &str| (source(check, selection), seal(LaneVerdict::Exit));
    type Case = (&'static str, (Source, Seal), &'static str);
    let edit = |(mut source, mut seal): (Source, Seal), f: &dyn Fn(&mut Source, &mut Seal)| {
        f(&mut source, &mut seal);
        (source, seal)
    };
    let cases: Vec<Case> = vec![
        ("a full green per-test row", per_test(), "full"),
        (
            "a filtered green row",
            edit(per_test(), &|s, _| {
                s.row.selection = Some("filtered".into())
            }),
            "filtered",
        ),
        (
            "a filtered row's key never equals the lane's",
            edit(per_test(), &|s, _| {
                s.row.selection = Some("filtered".into());
                s.row.input_hash = "scoped".into();
            }),
            "filtered",
        ),
        (
            "an exit lane's matching key does not attest its scope",
            exit("typecheck", "unknown"),
            "incomplete",
        ),
        (
            "an exit lane with no selection",
            exit("typecheck", ""),
            "incomplete",
        ),
        (
            "rust-lint must declare full",
            exit("rust-lint", "unknown"),
            "incomplete",
        ),
        (
            "rust-lint declaring full",
            exit("rust-lint", "full"),
            "full",
        ),
        (
            "a filtered exit lane is a receipt, not refused as a slice",
            exit("rust-lint", "filtered"),
            "filtered",
        ),
        (
            "a filtered row that failed a test",
            edit(per_test(), &|s, _| {
                s.row.selection = Some("filtered".into());
                s.row.tests.insert(
                    "b".into(),
                    TestOutcome::Failed(Failure::from_excerpt("boom")),
                );
            }),
            "not-green",
        ),
        (
            "a filtered per-test row that ran nothing",
            edit(per_test(), &|s, _| {
                s.row.selection = Some("filtered".into());
                s.row.tests.clear();
            }),
            "incomplete",
        ),
        (
            "receipt tree is not the landed tree",
            edit(per_test(), &|_, k| k.receipt_tree = "other".into()),
            "tree",
        ),
        (
            "source tree is not the landed tree",
            edit(per_test(), &|s, _| s.tree_hash = "other".into()),
            "tree",
        ),
        (
            "input key differs",
            edit(per_test(), &|s, _| s.row.input_hash = "other".into()),
            "seal:InputHash",
        ),
        (
            "platform not the lane's",
            edit(per_test(), &|s, _| s.row.platform = "macos".into()),
            "seal:Platform",
        ),
        (
            "environment differs",
            edit(per_test(), &|s, _| {
                s.verdict_environment_hash = Some("other".into())
            }),
            "seal:Environment",
        ),
        (
            "InTree config defined by another commit",
            edit(per_test(), &|s, _| {
                s.row.governing_revision = Some(ConfigRevision::InTreeCommit("elsewhere".into()))
            }),
            "seal:ConfigRevision",
        ),
        (
            "Workspace store differs",
            edit(per_test(), &|s, k| {
                k.governing_revision = ConfigRevision::WorkspaceCommit {
                    project_id: "p".into(),
                    sha: "landed-store".into(),
                };
                s.row.governing_revision = Some(ConfigRevision::WorkspaceCommit {
                    project_id: "p".into(),
                    sha: "old-store".into(),
                });
            }),
            "seal:ConfigRevision",
        ),
        (
            "Workspace store matches",
            edit(per_test(), &|s, k| {
                k.governing_revision = ConfigRevision::WorkspaceCommit {
                    project_id: "p".into(),
                    sha: "store".into(),
                };
                s.row.governing_revision = Some(k.governing_revision.clone());
            }),
            "full",
        ),
        (
            "incomplete enumeration",
            edit(per_test(), &|s, _| s.row.complete = false),
            "incomplete",
        ),
        (
            "deferred tests",
            edit(per_test(), &|s, _| s.deferred_count = 3),
            "incomplete",
        ),
        (
            "partial selection",
            edit(per_test(), &|s, _| s.row.selection = Some("partial".into())),
            "incomplete",
        ),
        (
            "empty selection",
            edit(per_test(), &|s, _| s.row.selection = Some("empty".into())),
            "incomplete",
        ),
        (
            "unknown per-test selection",
            edit(per_test(), &|s, _| s.row.selection = Some("unknown".into())),
            "incomplete",
        ),
        (
            "no tests",
            edit(per_test(), &|s, _| s.row.tests.clear()),
            "incomplete",
        ),
        (
            "failed verdict",
            edit(per_test(), &|s, _| {
                s.row.verdict_passed = false;
                s.row.exit_code = 100;
            }),
            "not-green",
        ),
        (
            "nonzero exit",
            edit(per_test(), &|s, _| s.row.exit_code = 1),
            "not-green",
        ),
        (
            "a failing test",
            edit(per_test(), &|s, _| {
                s.row.tests.insert(
                    "b".into(),
                    TestOutcome::Failed(Failure::from_excerpt("boom")),
                );
            }),
            "not-green",
        ),
        (
            "a gating audit finding",
            edit(per_test(), &|s, _| {
                s.row.plan_audit = Some(RowAudit {
                    evaluated: true,
                    note: None,
                    findings: BTreeMap::from([(
                        "f".to_string(),
                        AuditFinding {
                            status: "failed".into(),
                            issue: None,
                            excerpt: None,
                        },
                    )]),
                });
            }),
            "not-green",
        ),
        (
            "a retry-flake pass",
            edit(per_test(), &|s, _| s.retried_tests = 1),
            "not-green",
        ),
        (
            "marked not reusable",
            edit(per_test(), &|s, _| s.reusable = false),
            "not-reusable",
        ),
        (
            "stale schema",
            edit(per_test(), &|s, _| s.result_schema_version = SCHEMA - 1),
            "not-reusable",
        ),
    ];
    for (name, (source, seal), expected) in cases {
        assert_eq!(outcome(judge(&source, &seal)), expected, "{name}");
    }
}

#[test]
fn only_a_merge_with_a_receipt_under_its_revision_defers() {
    let governing = ConfigRevision::InTreeCommit("landed".into());
    let receipt = LedgerEntry {
        source_observation_id: "mq".into(),
        landed_commit_sha: "landed".into(),
        landed_revision: stored_revision(&governing).unwrap(),
    };
    assert!(merge_deferred_by_receipt(
        Trigger::Merge.into(),
        Some(&receipt),
        &governing
    ));
    for trigger in [
        Trigger::Heartbeat,
        Trigger::Startup,
        Trigger::ConfigChanged,
        Trigger::DebtSettled,
        Trigger::ScheduledBackstop,
    ] {
        assert!(
            !merge_deferred_by_receipt(trigger.into(), Some(&receipt), &governing),
            "{trigger:?}"
        );
    }
    assert!(
        !merge_deferred_by_receipt(
            Reason {
                trigger: Trigger::Merge,
                independent: true
            },
            Some(&receipt),
            &governing
        ),
        "a merge that absorbed the backstop owes independent coverage"
    );
    assert!(
        !merge_deferred_by_receipt(Trigger::Merge.into(), None, &governing),
        "a direct merge has no receipt and runs"
    );
    assert!(!merge_deferred_by_receipt(
        Trigger::Merge.into(),
        Some(&receipt),
        &ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "s".into()
        }
    ));
}

#[test]
fn rejections_are_told_from_retryable_failures() {
    assert!(!PromotionError::Unavailable("store busy".into()).is_rejection());
    assert!(PromotionError::ObservationNotFound.is_rejection());
    assert!(PromotionError::TargetNotLanded {
        reason: String::new()
    }
    .is_rejection());
}

// --- The ledger and main's readers, against a migrated database. ---

async fn ledger_db(temp: &tempfile::TempDir) -> LocalDb {
    let db = LocalDb::open_migrated_for_test(temp.path().join("promotion.db"))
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

/// A reusable green row sealed like the lane, on commit `commit`.
async fn observe(
    db: &LocalDb,
    id: &str,
    check: &str,
    commit: &str,
    cadence: &str,
    selection: &str,
) {
    db.execute_script(format!(
        "INSERT INTO check_result_observations
           (id, project_id, commit_sha, tree_hash, check_name, input_hash,
            environment_fingerprint, exit_code, verdict, complete, reusable,
            parser_version, result_schema_version, ran_at, duration_ms, job_id,
            cadence, output_tail, executor_id, verdict_platform, public_handle,
            selection, deferred_count, verdict_environment_hash, config_source,
            defined_by_commit_sha)
         VALUES('{id}','p','{commit}','tree','{check}','lane-input','env',0,'passed',1,1,
                1,{SCHEMA},10,5,'mq','{cadence}','','bbs','linux','h-{id}',
                '{selection}',0,'venv','in_tree','{commit}');
         INSERT INTO check_test_results (observation_id, test_id, status)
           VALUES('{id}','a','passed');"
    ))
    .await
    .unwrap();
}

fn write(kind_source: &str, check: &str, landed: &str) -> LedgerWrite {
    LedgerWrite {
        project_id: "p".into(),
        landed_commit_sha: landed.into(),
        check_name: check.into(),
        verdict_platform: "linux".into(),
        source_observation_id: kind_source.into(),
        tree_hash: "tree".into(),
        input_hash: "lane-input".into(),
        environment_fingerprint: "env".into(),
        verdict_environment_hash: "venv".into(),
        result_schema_version: SCHEMA,
        landed_revision: stored_revision(&ConfigRevision::InTreeCommit(landed.into())).unwrap(),
        base_commit_sha: "base".into(),
        publication_id: "pub".into(),
        promoted_at: 20,
    }
}

fn lane(check: &str, verdict: LaneVerdict) -> CadenceLane {
    CadenceLane {
        check: check.into(),
        platform: "linux".into(),
        notify: String::new(),
        verdict,
    }
}

async fn main_row(
    db: &LocalDb,
    lane: &CadenceLane,
    chain: &MainChain,
    include_promoted: bool,
) -> Option<CadenceRow> {
    latest_complete_row(
        db,
        "p",
        "cairn",
        lane,
        RowFilter {
            input_hash: Some("lane-input"),
            main_chain: Some(chain),
            include_promoted,
            ..RowFilter::default()
        },
        &names,
    )
    .await
    .unwrap()
}

/// The control and the projection for both landing shapes: before promotion
/// neither landing is covered, not even a fast-forward whose batch row sits on
/// main's chain; after it, main's readers return the source row at the landed
/// commit under the landed revision, and a backstop asking for genuine runs
/// sees neither.
#[tokio::test]
async fn a_promoted_landing_answers_mains_readers_at_the_landed_commit() {
    for (shape, batch) in [("different SHA", "batch"), ("fast-forward", "landed")] {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(&db, "mq", "rust-tests", batch, MERGE_QUEUE_CADENCE, "full").await;
        let tests = lane("rust-tests", LaneVerdict::PerTest);
        let chain = MainChain::from_log("landed\nbase\n");
        assert!(
            main_row(&db, &tests, &chain, true).await.is_none(),
            "{shape}: a queue row is never main's as itself"
        );
        assert!(
            rates_on_chain(&db, "p", "rust-tests", "linux", &chain, &["a".into()])
                .await
                .unwrap()
                .is_empty(),
            "{shape}"
        );
        assert!(
            main_row(&db, &tests, &chain, false).await.is_none(),
            "{shape}"
        );

        assert!(!record(
            &db,
            LedgerKind::Promotion,
            write("mq", "rust-tests", "landed")
        )
        .await
        .unwrap());
        let row = main_row(&db, &tests, &chain, true).await.expect(shape);
        assert_eq!(row.id, "mq", "{shape}: the witness is the source itself");
        assert_eq!(row.commit, "landed", "{shape}");
        assert_eq!(
            row.governing_revision,
            Some(ConfigRevision::InTreeCommit("landed".into())),
            "{shape}"
        );
        assert!(
            main_row(&db, &tests, &chain, false).await.is_none(),
            "{shape}"
        );

        let base_chain = MainChain::from_log("landed\nbase\n");
        // A branch based at the landed commit is judged by the promoted row.
        let BaseRowRead::Found(at_base, how) = row_at_base(
            &db,
            "p",
            "cairn",
            "rust-tests",
            &["linux".to_string()],
            "landed",
            None,
            "branch-job",
            &names,
        )
        .await
        .unwrap() else {
            panic!("{shape}: the promoted row answers for the base");
        };
        assert_eq!(
            (at_base.id.as_str(), at_base.commit.as_str(), how),
            ("mq", "landed", BaseMatch::Commit),
            "{shape}"
        );
        let rates = rates_on_chain(&db, "p", "rust-tests", "linux", &base_chain, &["a".into()])
            .await
            .unwrap();
        assert_eq!(
            rates.get("a"),
            Some(&TestRate { red: 0, ran: 1 }),
            "{shape}: counted once"
        );

        // A second call writes nothing.
        assert!(record(
            &db,
            LedgerKind::Promotion,
            write("mq", "rust-tests", "landed")
        )
        .await
        .unwrap());
        assert_eq!(
            check_promotions::recorded(&db, "p", "mq", "landed")
                .await
                .unwrap(),
            Some(LedgerKind::Promotion)
        );
    }
}

/// An exit lane's queue row is never main's by cadence, even on main's own
/// commit; the promotion is its authority.
#[tokio::test]
async fn an_exit_lane_is_covered_only_through_its_promotion() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger_db(&temp).await;
    observe(
        &db,
        "mq",
        "typecheck",
        "landed",
        MERGE_QUEUE_CADENCE,
        "full",
    )
    .await;
    let typecheck = lane("typecheck", LaneVerdict::Exit);
    let chain = MainChain::from_log("landed\n");
    assert!(main_row(&db, &typecheck, &chain, true).await.is_none());
    record(
        &db,
        LedgerKind::Promotion,
        write("mq", "typecheck", "landed"),
    )
    .await
    .unwrap();
    assert_eq!(
        main_row(&db, &typecheck, &chain, true).await.unwrap().id,
        "mq"
    );
    assert!(main_row(&db, &typecheck, &chain, false).await.is_none());
}

/// A filtered batch run is a receipt only: no reader of main's result sees
/// it, the source keeps its selection, and the database refuses to hold it,
/// or a red, as a promotion.
#[tokio::test]
async fn a_filtered_row_stays_a_receipt_and_the_database_refuses_to_promote_it() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger_db(&temp).await;
    observe(
        &db,
        "scoped",
        "rust-tests",
        "batch",
        MERGE_QUEUE_CADENCE,
        "filtered",
    )
    .await;
    assert!(
        record(
            &db,
            LedgerKind::Promotion,
            write("scoped", "rust-tests", "landed")
        )
        .await
        .is_err(),
        "a filtered source never enters main's ledger"
    );
    assert!(!record(
        &db,
        LedgerKind::FilteredReceipt,
        write("scoped", "rust-tests", "landed")
    )
    .await
    .unwrap());
    assert!(record(
        &db,
        LedgerKind::FilteredReceipt,
        write("scoped", "rust-tests", "landed")
    )
    .await
    .unwrap());
    let receipt = check_promotions::filtered_receipt_on(&db, "p", "landed", "rust-tests", "linux")
        .await
        .unwrap()
        .unwrap();
    assert!(merge_deferred_by_receipt(
        Trigger::Merge.into(),
        Some(&receipt),
        &ConfigRevision::InTreeCommit("landed".into())
    ));
    let tests = lane("rust-tests", LaneVerdict::PerTest);
    let chain = MainChain::from_log("landed\nbatch\n");
    assert!(main_row(&db, &tests, &chain, true).await.is_none());
    assert!(matches!(
        row_at_base(
            &db,
            "p",
            "cairn",
            "rust-tests",
            &["linux".to_string()],
            "landed",
            None,
            "branch-job",
            &names,
        )
        .await
        .unwrap(),
        BaseRowRead::Absent
    ));
    assert!(
        rates_on_chain(&db, "p", "rust-tests", "linux", &chain, &["a".into()])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT selection FROM check_result_observations WHERE id='scoped'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("filtered")
    );
    assert_eq!(
        db.query_opt("SELECT COUNT(*) FROM check_main_promotions", (), |row| row
            .i64(0))
            .await
            .unwrap(),
        Some(0)
    );

    db.execute_script(
        "UPDATE check_result_observations SET verdict='failed', exit_code=100 WHERE id='scoped'",
    )
    .await
    .unwrap_err();
    db.execute_script(format!(
        "INSERT INTO check_result_observations
           (id, project_id, commit_sha, tree_hash, check_name, input_hash,
            environment_fingerprint, exit_code, verdict, complete, reusable,
            parser_version, result_schema_version, ran_at, duration_ms, job_id,
            cadence, output_tail, executor_id, verdict_platform, public_handle,
            selection, deferred_count, verdict_environment_hash, config_source,
            defined_by_commit_sha)
         VALUES('red','p','batch','tree','rust-tests','lane-input','env',100,'failed',1,1,
                1,{SCHEMA},10,5,'mq','{MERGE_QUEUE_CADENCE}','','bbs','linux','h-red',
                'full',0,'venv','in_tree','batch');"
    ))
    .await
    .unwrap();
    assert!(
        record(
            &db,
            LedgerKind::Promotion,
            write("red", "rust-tests", "landed")
        )
        .await
        .is_err(),
        "a red source never enters main's ledger"
    );
    observe(
        &db,
        "green",
        "rust-tests",
        "batch",
        MERGE_QUEUE_CADENCE,
        "full",
    )
    .await;
    let mut resealed = write("green", "rust-tests", "landed");
    resealed.input_hash = "other".into();
    assert!(
        record(&db, LedgerKind::Promotion, resealed).await.is_err(),
        "a seal that differs from its source is refused"
    );
    observe(&db, "main-own", "rust-tests", "landed", "main", "full").await;
    assert!(
        record(
            &db,
            LedgerKind::Promotion,
            write("main-own", "rust-tests", "landed")
        )
        .await
        .is_err(),
        "only a merge-queue observation is promoted"
    );
}

#[tokio::test]
async fn only_this_projects_merge_queue_observations_are_found() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger_db(&temp).await;
    observe(
        &db,
        "mq",
        "rust-tests",
        "batch",
        MERGE_QUEUE_CADENCE,
        "full",
    )
    .await;
    observe(&db, "own", "rust-tests", "batch", "main", "full").await;
    assert!(load_source(&db, "p", "cairn", "mq", &names).await.is_ok());
    for (project, id) in [("other", "mq"), ("p", "own"), ("p", "missing")] {
        assert_eq!(
            load_source(&db, project, "cairn", id, &names)
                .await
                .unwrap_err(),
            PromotionError::ObservationNotFound,
            "{project}/{id}"
        );
    }
}

// --- The landing, against a real store. ---

/// A landing main holds is on the default branch's first-parent chain with
/// the base among its ancestors. A commit main has not reached yet is a wait;
/// anything else is a refusal.
#[tokio::test]
#[serial_test::serial(jj)]
async fn only_a_landing_main_holds_yields_its_tree() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path();
    cairn_core_base::jj::tests::init_project(repo);
    let git = |args: &[&str]| {
        let out = cairn_platform::env::git()
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
    };
    let head = || cairn_core_base::jj::tests::git_stdout(repo, &["rev-parse", "HEAD"]);
    let commit = |file: &str| {
        std::fs::write(repo.join(file), file).unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-q", "-m", file]);
        head()
    };
    let base = head();
    git(&["checkout", "-q", "-b", "side"]);
    let side = commit("side.rs");
    git(&["checkout", "-q", "main"]);
    let landed = commit("landed.rs");
    git(&["checkout", "-q", "-b", "ahead"]);
    let ahead = commit("ahead.rs");
    git(&["checkout", "-q", "main"]);

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let store = cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
    let receipt = |base: &str, landed: &str| TargetReceipt {
        base_oid: base.into(),
        landed_oid: landed.into(),
        tree_oid: String::new(),
        publication_id: "pub".into(),
    };
    assert_eq!(
        landed_tree(&jj, &store, "main", &receipt(&base, &landed))
            .await
            .unwrap(),
        cairn_core_base::jj::logical_tree_hash(&jj, &store, &landed).unwrap()
    );
    assert!(
        matches!(
            landed_tree(&jj, &store, "main", &receipt(&side, &landed)).await,
            Err(PromotionError::TargetNotLanded { .. })
        ),
        "a base that is not the landing's ancestor"
    );
    assert!(
        matches!(
            landed_tree(&jj, &store, "main", &receipt(&base, &side)).await,
            Err(PromotionError::TargetNotLanded { .. })
        ),
        "a commit off main's chain"
    );
    assert!(
        matches!(
            landed_tree(&jj, &store, "main", &receipt(&base, &ahead)).await,
            Err(PromotionError::Unavailable(_))
        ),
        "main has not reached it yet"
    );
}

// --- The entry point, end to end. ---

/// A real batch row on a real landing, sealed by the lane contract the main
/// cadence resolves at the landed commit, goes through project routing, the
/// store, the governing revision and persistence: a full row is promoted once,
/// a filtered one is recorded once, and a receipt naming another tree is
/// refused.
#[tokio::test]
#[serial_test::serial(jj)]
async fn the_entry_point_promotes_a_real_batch_row_and_records_a_filtered_one_once() {
    use cairn_common::identity::PrincipalRef;
    use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};

    let mut fixture = crate::projects::default_branch::testing::fixture().await;
    fixture.orch.jj_binary_path =
        cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for the landing");
    let repo = fixture.repo.clone();
    let git = |args: &[&str]| crate::projects::default_branch::testing::git(args, &repo);
    let head = || cairn_core_base::jj::tests::git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&["commit", "--allow-empty", "-q", "-m", "base"]);
    let base = head();
    std::fs::write(repo.join("landed.rs"), "landed\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "the batch lands"]);
    let landed = head();
    let orch = &fixture.orch;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let repository =
        cairn_core_base::jj::coordinate_repository(&jj, &orch.config_dir, &repo).unwrap();
    let db = &orch.db.local;

    // No machine knows this platform, so resolving the lane never places it.
    let platform = if std::env::consts::OS == "linux" {
        "macos"
    } else {
        "linux"
    };
    let principal = PrincipalRef::Machine {
        device_id: "promotion-test".into(),
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    let seeded = store
        .transaction(
            store.snapshot().unwrap().sha(),
            &principal,
            "seed",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: format!(
                    "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n"
                )
                .into_bytes(),
            }],
        )
        .unwrap();
    db.execute(
        "UPDATE projects SET config_source='workspace' WHERE id='p'",
        (),
    )
    .await
    .unwrap();
    let revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: seeded.sha().to_string(),
    };
    let repo_path = repo.to_string_lossy().into_owned();
    let context = PassContext {
        project_id: "p",
        project_key: "demo",
        repo_path: &repo_path,
        default_branch: "main",
        repository: &repository,
        commit: &landed,
        governing_revision: &revision,
        trigger: Trigger::Merge,
        independent: false,
    };
    let contract = resolve_lane_contract(
        orch,
        db.clone(),
        &context,
        &CadenceLane {
            check: "unit".into(),
            platform: platform.into(),
            notify: String::new(),
            verdict: LaneVerdict::Exit,
        },
    )
    .await
    .unwrap();
    let (environment, _) = contract.reuse_seal();
    let tree = cairn_core_base::jj::logical_tree_hash(&jj, &repository, &landed).unwrap();
    for (id, input, selection) in [
        ("mq", contract.context.input_hash.as_str(), "full"),
        ("scoped", "scoped-key", "filtered"),
    ] {
        db.execute(
            format!(
                "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, public_handle,
                    selection, deferred_count, verdict_environment_hash, config_source,
                    config_project_id, config_store_sha)
                 VALUES('{id}','p','batch-commit',?1,'unit',?2,'environment',0,'passed',1,1,
                        'parser',{SCHEMA},1,1,'queue','{MERGE_QUEUE_CADENCE}','','executor',?3,
                        'h-{id}','{selection}',0,?4,'workspace','p',?5)"
            ),
            (
                tree.clone(),
                input.to_string(),
                platform,
                environment.clone(),
                seeded.sha().to_string(),
            ),
        )
        .await
        .unwrap();
    }
    let receipt = TargetReceipt {
        base_oid: base.clone(),
        landed_oid: landed.clone(),
        tree_oid: tree.clone(),
        publication_id: "pub".into(),
    };
    for already_present in [false, true] {
        assert_eq!(
            promote_landed_batch_observation(orch, "p", "mq", receipt.clone()).await,
            Ok(PromotionDisposition::PromotedFull {
                authoritative_observation_id: "mq".into(),
                already_present,
            })
        );
        assert_eq!(
            promote_landed_batch_observation(orch, "p", "scoped", receipt.clone()).await,
            Ok(PromotionDisposition::RecordedFilteredBatch {
                observation_id: "scoped".into(),
                already_present,
            })
        );
    }
    let stored = check_promotions::promotion(db, "mq", &landed)
        .await
        .unwrap()
        .expect("the promotion is committed");
    assert_eq!(
        landed_revision(&stored.landed_revision).unwrap(),
        revision,
        "the landed governing revision is stored with it"
    );
    assert!(
        check_promotions::filtered_receipt_on(db, "p", &landed, "unit", platform)
            .await
            .unwrap()
            .is_some()
    );
    let other_tree = TargetReceipt {
        tree_oid: "another-tree".into(),
        ..receipt.clone()
    };
    assert!(matches!(
        promote_landed_batch_observation(
            orch,
            "p",
            "scoped",
            TargetReceipt {
                landed_oid: base.clone(),
                ..other_tree
            }
        )
        .await,
        Err(PromotionError::TreeMismatch { .. })
    ));
}
