use super::*;

/// One observation row of suite `rust-tests` on linux, as a fixture writes it.
pub(crate) struct Obs<'a> {
    pub(crate) id: &'a str,
    pub(crate) commit: &'a str,
    pub(crate) cadence: &'a str,
    pub(crate) ran_at: i64,
    pub(crate) complete: bool,
    pub(crate) selection: Option<&'a str>,
    pub(crate) failure_kind: Option<&'a str>,
    pub(crate) exit_code: i64,
    pub(crate) compile: Option<&'a str>,
    /// The lane contract's input key and verdict environment it ran under.
    pub(crate) input: &'a str,
    pub(crate) environment: &'a str,
    /// (test, status, attempt_count, flaky)
    pub(crate) tests: &'a [(&'a str, &'a str, i64, bool)],
}

impl<'a> Obs<'a> {
    /// A complete whole-suite main row that passed `a` and `b`.
    pub(crate) fn green(id: &'a str, commit: &'a str) -> Self {
        Self {
            id,
            commit,
            cadence: "main",
            ran_at: 1,
            complete: true,
            selection: Some("full"),
            failure_kind: None,
            exit_code: 0,
            compile: None,
            input: "input",
            environment: "venv",
            tests: &[("a", "passed", 1, false), ("b", "passed", 1, false)],
        }
    }

    /// A complete whole-suite main row that failed `a`.
    pub(crate) fn red(id: &'a str, commit: &'a str) -> Self {
        Self {
            exit_code: 100,
            tests: &[("a", "failed", 1, false), ("b", "passed", 1, false)],
            ..Self::green(id, commit)
        }
    }
}

/// A migrated database holding project `p` (key `cairn`).
pub(crate) async fn ledger(temp: &tempfile::TempDir) -> LocalDb {
    let db = LocalDb::open_migrated_for_test(temp.path().join("evidence.db"))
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

fn sql_text(value: Option<&str>) -> String {
    value.map_or_else(|| "NULL".to_string(), |value| format!("'{value}'"))
}

pub(crate) async fn record(db: &LocalDb, obs: Obs<'_>) {
    let Obs {
        id,
        commit,
        cadence,
        ran_at,
        complete,
        selection,
        failure_kind,
        exit_code,
        compile,
        input,
        environment,
        tests,
    } = obs;
    let verdict = if exit_code == 0 { "passed" } else { "failed" };
    let mut script = format!(
        "INSERT INTO check_result_observations
           (id, project_id, commit_sha, tree_hash, check_name, input_hash,
            environment_fingerprint, exit_code, verdict, complete, reusable,
            parser_version, result_schema_version, ran_at, duration_ms, job_id,
            cadence, output_tail, executor_id, verdict_platform, public_handle, selection,
            failure_kind, compile_diagnostic_json, verdict_environment_hash)
         VALUES('{id}','p','{commit}','t-{commit}','rust-tests','{input}','env',{exit_code},
                '{verdict}',{complete},1,1,1,{ran_at},5,'main:p','{cadence}','','host','linux',
                'h-{id}',{selection},{failure_kind},{compile},'{environment}');",
        complete = i64::from(complete),
        selection = sql_text(selection),
        failure_kind = sql_text(failure_kind),
        compile = sql_text(compile),
    );
    for (test, status, attempts, flaky) in tests {
        script.push_str(&format!(
            "INSERT INTO check_test_results
               (observation_id, test_id, status, attempt_count, failure_excerpt, flaky)
             VALUES('{id}','{test}','{status}',{attempts},'boom',{flaky});",
            flaky = i64::from(*flaky),
        ));
    }
    db.execute_script(script).await.unwrap();
}

fn identity(kind: FailureKind) -> FailureIdentity {
    FailureIdentity {
        suite: "rust-tests".into(),
        platform: "linux".into(),
        kind,
    }
}

pub(crate) fn test_failure(id: &str) -> FailureIdentity {
    identity(FailureKind::Test { id: id.into() })
}

/// A test lane whose build broke: stored incomplete, no failure kind, with
/// rustc's structured error.
const COMPILE_BREAK: &str = r#"{"kind":"failed","command":"cargo nextest run","diagnostics":[{"code":"E0061","message":"m","package":"cairn-core","primary":{"file":"src-tauri/os/cairn-core/src/lib.rs","line":5}}]}"#;

async fn verdict_of(db: &LocalDb, id: &str) -> LaneVerdict {
    lane_verdict(db, Some(id)).await.unwrap()
}

#[tokio::test]
async fn a_complete_green_with_no_retry_is_strict_green() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger(&temp).await;
    record(&db, Obs::green("green", "c")).await;
    assert_eq!(verdict_of(&db, "green").await, LaneVerdict::StrictGreen);
}

#[tokio::test]
async fn a_green_with_a_retried_or_flaky_test_is_flaky_green() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger(&temp).await;
    record(
        &db,
        Obs {
            tests: &[
                ("a", "passed", 2, false),
                ("b", "passed", 1, true),
                ("c", "passed", 1, false),
            ],
            ..Obs::green("flaky", "c")
        },
    )
    .await;
    assert_eq!(
        verdict_of(&db, "flaky").await,
        LaneVerdict::FlakyGreen {
            retried_tests: BTreeSet::from(["a".to_string(), "b".to_string()]),
        }
    );
}

#[tokio::test]
async fn a_red_names_its_failed_tests_and_its_compile_errors() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger(&temp).await;
    record(&db, Obs::red("red", "c")).await;
    record(
        &db,
        Obs {
            complete: false,
            selection: None,
            exit_code: 101,
            compile: Some(COMPILE_BREAK),
            tests: &[],
            ..Obs::green("broken", "c")
        },
    )
    .await;
    assert_eq!(
        verdict_of(&db, "red").await,
        LaneVerdict::Red {
            failures: BTreeSet::from([test_failure("a")]),
        }
    );
    assert_eq!(
        verdict_of(&db, "broken").await,
        LaneVerdict::Red {
            failures: BTreeSet::from([identity(FailureKind::Compile {
                krate: "cairn-core".into(),
                code: Some("E0061".into()),
                primary_span: Some("src-tauri/os/cairn-core/src/lib.rs:5".into()),
            })]),
        }
    );
}

#[tokio::test]
async fn a_lane_without_an_answer_about_the_code_is_infrastructure() {
    let temp = tempfile::tempdir().unwrap();
    let db = ledger(&temp).await;
    record(
        &db,
        Obs {
            failure_kind: Some("infrastructure"),
            exit_code: 1,
            tests: &[],
            ..Obs::green("infra", "c")
        },
    )
    .await;
    record(
        &db,
        Obs {
            complete: false,
            ..Obs::green("incomplete", "c")
        },
    )
    .await;
    let infrastructure = |verdict: LaneVerdict| {
        assert!(
            matches!(verdict, LaneVerdict::Infrastructure { .. }),
            "{verdict:?}"
        )
    };
    infrastructure(lane_verdict(&db, None).await.unwrap());
    infrastructure(verdict_of(&db, "never-recorded").await);
    infrastructure(verdict_of(&db, "infra").await);
    infrastructure(verdict_of(&db, "incomplete").await);
}
