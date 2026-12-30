use cairn_attention::wakes::measures::*;
use cairn_attention::wakes::rebuild::unstamped_build_wait;
use cairn_attention::wakes::rebuild::Containment;
use cairn_attention::wakes::rebuild::RunnerBoot;
use cairn_attention::wakes::rebuild::STAMPED_BOOT_SOURCE;
use cairn_attention::wakes::rebuild::UNSTAMPED_BUILD_CAUSE;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_db::storage::RowExt;
use cairn_db::turso::params;
use futures_util::future::BoxFuture;
use std::sync::Arc;

fn orchestrator_over(db: Arc<DbState>) -> Orchestrator {
    OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

async fn fixture(name: &str) -> (Arc<DbState>, String) {
    let local = cairn_core_base::storage::migrated_test_db(name).await;
    local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('issue-7','p',7,'Judged change','active',1,1);
                 INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                   VALUES('thread','p','general','active','none',1,1);
                 CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT);
                 CREATE TABLE retired(id INTEGER PRIMARY KEY);
                 INSERT INTO samples(id, label) VALUES (1, 'alpha'), (2, 'beta');",
            )
            .await
            .unwrap();
    let job_id = local
        .write(|conn| {
            Box::pin(async move {
                let job_id =
                    cairn_core::threads::ensure_thread_session_conn(conn, "thread", None).await?;
                conn.execute(
                    "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                         VALUES('measure-run','p',?1,'live',1,1)",
                    params![job_id.as_str()],
                )
                .await?;
                Ok(job_id)
            })
        })
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    (Arc::new(DbState::new(Arc::new(local), search)), job_id)
}

#[tokio::test]
async fn filing_refuses_writes_and_statements_that_do_not_prepare() {
    let (db, _) = fixture("measure-validate.db").await;
    let orch = orchestrator_over(db);
    validate_measure_sql(
        &cairn_core::attention_host::measurements(&orch),
        APP_DB_SOURCE,
        "SELECT count(*) FROM samples;",
    )
    .await
    .unwrap();
    for (sql, expected) in [
        ("DELETE FROM samples", "Unsupported SQL statement 'DELETE'"),
        (
            "WITH x AS (SELECT 1) INSERT INTO samples SELECT * FROM x",
            "not read-only",
        ),
        ("SELECT label FROM samples WHERE", "does not prepare"),
        ("SELECT * FROM no_such_table", "does not prepare"),
    ] {
        let error = validate_measure_sql(
            &cairn_core::attention_host::measurements(&orch),
            APP_DB_SOURCE,
            sql,
        )
        .await
        .unwrap_err();
        assert!(error.message.contains(expected), "{sql}: {error}");
    }
    let missing = |sql: &'static str| {
        let orch = &orch;
        async move {
            validate_measure_sql(
                &cairn_core::attention_host::measurements(orch),
                APP_DB_SOURCE,
                sql,
            )
            .await
            .unwrap_err()
            .missing
        }
    };
    assert_eq!(
        missing("SELECT * FROM no_such_table").await,
        Some(MissingSchema {
            kind: SchemaKind::Table,
            name: "no_such_table".to_string()
        })
    );
    assert_eq!(
        missing("SELECT s.done_at FROM samples s").await,
        Some(MissingSchema {
            kind: SchemaKind::Column,
            name: "s.done_at".to_string()
        })
    );
    assert_eq!(missing("SELECT label FROM samples WHERE").await, None);
    assert_eq!(missing("DELETE FROM samples").await, None);
    let search = canonical_source("cairn:@/search", "p").unwrap();
    assert_eq!(search, "cairn://p/p/search");
    validate_measure_sql(
        &cairn_core::attention_host::measurements(&orch),
        &search,
        "SELECT count(*) FROM documents",
    )
    .await
    .unwrap();
    validate_measure_sql(
        &cairn_core::attention_host::measurements(&orch),
        &search,
        "DELETE FROM documents",
    )
    .await
    .unwrap_err();
    canonical_source("cairn:~/db", "p").unwrap_err();
    assert!(validate_measure_issue(
        &cairn_core::attention_host::measurements(&orch),
        "cairn://p/p/7"
    )
    .await
    .is_ok());
    validate_measure_issue(
        &cairn_core::attention_host::measurements(&orch),
        "cairn://p/p/8",
    )
    .await
    .unwrap_err();
}

const MERGED: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CONTAINING: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const OLDER: &str = "cccccccccccccccccccccccccccccccccccccccc";
const UNDEPLOYED_SQL: &str = "SELECT s.done_at FROM samples s";

struct Graph;

impl Containment for Graph {
    fn contains<'a>(
        &'a self,
        _project: &'a str,
        target_commit: &'a str,
        boot_commit: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Result<bool, String>> {
        let answer =
            target_commit == boot_commit || (target_commit == MERGED && boot_commit == CONTAINING);
        Box::pin(async move { Ok(answer) })
    }
}

const DONE_AT_PATCH: &str = "diff --git a/src-tauri/turso_migrations/0999_done_at.sql b/src-tauri/turso_migrations/0999_done_at.sql
new file mode 100644
index 0000000..1111111
--- /dev/null
+++ b/src-tauri/turso_migrations/0999_done_at.sql
@@ -0,0 +1 @@
+ALTER TABLE samples ADD COLUMN done_at INTEGER;
";

struct Patch(&'static str);

impl MergePatch for Patch {
    fn patch<'a>(
        &'a self,
        _project: &'a str,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        assert_eq!(commit, MERGED, "only the issue's merge commit is read");
        Box::pin(async move { Ok(self.0.to_string()) })
    }
}

struct OpenPatch;

impl MergePatch for OpenPatch {
    fn open_patch<'a>(
        &'a self,
        project: &'a str,
        number: i32,
    ) -> BoxFuture<'a, Result<String, String>> {
        assert_eq!((project, number), ("p", 8));
        Box::pin(async { Ok(DONE_AT_PATCH.to_string()) })
    }

    fn patch<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, Result<String, String>> {
        panic!("filing against an open issue must read its branch, not a merge")
    }
}

async fn file_on_open_issue(orch: &Orchestrator) -> WakeMeasure {
    let issue = "cairn://p/p/8";
    let deferred = validate_measure_filing(
        &cairn_core::attention_host::measurements(orch),
        APP_DB_SOURCE,
        UNDEPLOYED_SQL,
        Some(issue),
        Some(&boot(OLDER)),
        &Graph,
        &OpenPatch,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(deferred
        .describe()
        .contains("waiting for p/8 to merge and reach a build"));
    let typo = validate_measure_filing(
        &cairn_core::attention_host::measurements(orch),
        APP_DB_SOURCE,
        "SELECT labell FROM samples",
        Some(issue),
        Some(&boot(OLDER)),
        &Graph,
        &OpenPatch,
    )
    .await
    .unwrap_err();
    assert!(
        typo.contains("does not add `labell`") && typo.contains("`samples.label`"),
        "{typo}"
    );
    create_wake_measure(
        &orch.db.local,
        "thread",
        MeasureSpec {
            due_at: chrono::Utc::now().timestamp() + 60,
            source: APP_DB_SOURCE.to_string(),
            sql: UNDEPLOYED_SQL.to_string(),
            reason: "adoption of done_at".to_string(),
            issue_uri: Some(issue.to_string()),
            validation: MeasureValidation::Pending,
        },
        "agent",
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn an_open_issue_measure_waits_for_merge_and_then_validates() {
    let (orch, _) = merged_fixture("measure-open-merge.db").await;
    let measure = file_on_open_issue(&orch).await;
    assert_eq!(
        fire_wake_measure(
            &cairn_core::attention_host::measurements(&orch),
            &measure,
            measure.due_at
        )
        .await
        .unwrap(),
        MeasureFiring::Waiting,
    );
    orch.db
        .local
        .execute_script(
            "UPDATE merge_requests SET issue_id = 'issue-8' WHERE id = 'mr';
             UPDATE issues SET status = 'merged' WHERE id = 'issue-8';
             ALTER TABLE samples ADD COLUMN done_at INTEGER;",
        )
        .await
        .unwrap();
    let pass = validate_pending_measures(
        &cairn_core::attention_host::measurements(&orch),
        &boot(CONTAINING),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(pass.validated, 1);
    assert_eq!(listed(&orch).await.validation, MeasureValidation::Validated);
    assert!(validation_pushes(&orch).await.is_empty());
}

#[tokio::test]
async fn closing_an_open_issue_cancels_its_measure_once() {
    let (orch, _) = merged_fixture("measure-open-close.db").await;
    let measure = file_on_open_issue(&orch).await;
    orch.db
        .local
        .execute(
            "UPDATE issues SET status = 'closed' WHERE id = 'issue-8'",
            (),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        settle_closed_issue(
            &cairn_core::attention_host::measurements(&orch),
            "cairn://p/p/8",
        )
        .await
        .unwrap();
    }
    let state = describe_measure_state(&listed(&orch).await);
    assert!(
        state.starts_with("cancelled:") && state.contains("without merging"),
        "{state}"
    );
    let pushes = validation_pushes(&orch).await;
    assert_eq!(pushes.len(), 1, "{pushes:?}");
    assert!(pushes[0].contains(&measure.id) && pushes[0].contains("cancelled"));
}

async fn file_live(orch: &Orchestrator, target: &str, delay_secs: i64) -> WakeMeasure {
    create_live_wake_measure(
        &orch.db.local,
        "thread",
        MeasureSpec {
            due_at: 1,
            source: APP_DB_SOURCE.to_string(),
            sql: "SELECT count(*) FROM samples".to_string(),
            reason: "measure after production boot".to_string(),
            issue_uri: None,
            validation: MeasureValidation::Validated,
        },
        "agent",
        target,
        "p",
        delay_secs,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn live_measure_deadline_survives_reopen_and_never_relatches() {
    let (db, _) = fixture("measure-live-latch.db").await;
    let path = db.local.path().to_path_buf();
    let orch = orchestrator_over(db);
    let live_at = boot(CONTAINING).booted_at;
    let measure = file_live(&orch, "cairn://p/p/7", 900).await;
    assert!(
        !fire_due_measures(&cairn_core::attention_host::measurements(&orch), live_at)
            .await
            .unwrap()
    );
    assert_eq!(listed(&orch).await.state, "pending");
    drop(orch);

    let db = cairn_core_base::storage::LocalDb::open(&path)
        .await
        .unwrap();
    assert_eq!(
        pending_live_measures(&db).await.unwrap(),
        vec![measure.clone()]
    );
    assert_eq!(next_measure_due(&db).await.unwrap(), None);
    assert!(latch_live_measure(&db, &measure.id, live_at).await.unwrap());
    drop(db);

    let db = cairn_core_base::storage::LocalDb::open(&path)
        .await
        .unwrap();
    assert!(!latch_live_measure(&db, &measure.id, live_at + 300)
        .await
        .unwrap());
    assert!(pending_live_measures(&db).await.unwrap().is_empty());
    let due_at = live_at + 900;
    assert_eq!(next_measure_due(&db).await.unwrap(), Some(due_at));
    let measures = list_wake_measures(&db, "thread").await.unwrap();
    assert_eq!(measures[0].live_at, Some(live_at));
    assert_eq!(measures[0].due_at, due_at);
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = orchestrator_over(Arc::new(DbState::new(Arc::new(db), search)));
    orch.db
        .local
        .execute(
            "UPDATE threads SET status = 'closed' WHERE id = 'thread'",
            (),
        )
        .await
        .unwrap();
    assert!(
        !fire_due_measures(&cairn_core::attention_host::measurements(&orch), due_at - 1)
            .await
            .unwrap()
    );
    assert_eq!(listed(&orch).await.state, "pending");
    assert!(
        !fire_due_measures(&cairn_core::attention_host::measurements(&orch), due_at)
            .await
            .unwrap()
    );
    assert_eq!(listed(&orch).await.fired_at, Some(due_at));
    assert_eq!(next_measure_due(&orch.db.local).await.unwrap(), None);
}

#[tokio::test]
async fn closing_live_anchor_cancels_already_validated_measure_without_comment_issue() {
    let (orch, _) = merged_fixture("measure-live-close.db").await;
    let measure = file_live(&orch, "cairn://p/p/8", 0).await;
    orch.db
        .local
        .execute(
            "UPDATE issues SET status = 'closed' WHERE id = 'issue-8'",
            (),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        settle_closed_issue(
            &cairn_core::attention_host::measurements(&orch),
            "cairn://p/p/8",
        )
        .await
        .unwrap();
    }
    let saved = listed(&orch).await;
    assert_eq!(saved.validation, MeasureValidation::Validated);
    assert_eq!(saved.outcome.as_deref(), Some("closed"));
    assert!(saved
        .live_cancel_reason
        .unwrap()
        .contains("without merging"));
    assert!(pending_live_measures(&orch.db.local)
        .await
        .unwrap()
        .is_empty());
    assert!(!latch_live_measure(&orch.db.local, &measure.id, 100)
        .await
        .unwrap());
    let pushes = validation_pushes(&orch).await;
    assert_eq!(pushes.len(), 1);
    assert!(pushes[0].contains(&measure.id) && pushes[0].contains(&measure.reason));
}

fn boot(source_commit: &str) -> RunnerBoot {
    RunnerBoot {
        booted_at: 1_800_000_000,
        version: "0.13.9".to_string(),
        build_id: "content-v2:test".to_string(),
        source_commit: Some(source_commit.to_string()),
        build_change: None,
    }
}

async fn merged_fixture(name: &str) -> (Orchestrator, String) {
    let (db, job_id) = fixture(name).await;
    db.local
        .execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('issue-8','p',8,'Unmerged','active',1,1);
                 INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                            target_branch, status, opened_at, updated_at,
                                            merged_commit, merged_at)
                   VALUES ('mr', '{job_id}', 'p', 'issue-7', 'Judged', 'agent/b', 'main',
                           'merged', 1, 5, '{MERGED}', 5);"
        ))
        .await
        .unwrap();
    (orchestrator_over(db), job_id)
}

async fn file_pending(orch: &Orchestrator) -> WakeMeasure {
    let deferred = validate_measure_filing(
        &cairn_core::attention_host::measurements(orch),
        APP_DB_SOURCE,
        UNDEPLOYED_SQL,
        Some("cairn://p/p/7"),
        Some(&boot(OLDER)),
        &Graph,
        &Patch(DONE_AT_PATCH),
    )
    .await
    .unwrap()
    .expect("accepted pending validation");
    assert_eq!(deferred.missing, "s.done_at");
    let reply = deferred.describe();
    for expected in [
        "`s.done_at`",
        "predates p/7's merge",
        "adds it in `src-tauri/turso_migrations/0999_done_at.sql`",
        "first boot",
    ] {
        assert!(reply.contains(expected), "{expected:?} in {reply}");
    }
    create_wake_measure(
        &orch.db.local,
        "thread",
        MeasureSpec {
            due_at: chrono::Utc::now().timestamp() + 14 * 86_400,
            source: APP_DB_SOURCE.to_string(),
            sql: UNDEPLOYED_SQL.to_string(),
            reason: "adoption of done_at".to_string(),
            issue_uri: Some("cairn://p/p/7".to_string()),
            validation: MeasureValidation::Pending,
        },
        "agent",
    )
    .await
    .unwrap()
}

async fn listed(orch: &Orchestrator) -> WakeMeasure {
    let mut measures = list_wake_measures(&orch.db.local, "thread").await.unwrap();
    assert_eq!(measures.len(), 1);
    measures.remove(0)
}

async fn validation_pushes(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT m.content FROM attention_pushes ap
                   JOIN message_recipients mr ON mr.recipient_job_id = ap.recipient
                   JOIN messages m ON m.id = mr.message_id
                  WHERE ap.key LIKE 'measure-validation:%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn an_undeployed_issue_s_column_is_accepted_pending_and_validated_silently() {
    let (orch, _) = merged_fixture("measure-pending-ok.db").await;
    file_pending(&orch).await;
    assert_eq!(
        describe_measure_state(&listed(&orch).await),
        "pending, unvalidated until a build contains p/7"
    );

    let pass = validate_pending_measures(
        &cairn_core::attention_host::measurements(&orch),
        &boot(OLDER),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(pass.waiting, 1, "{pass:?}");
    assert_eq!(listed(&orch).await.validation, MeasureValidation::Pending);

    orch.db
        .local
        .execute("ALTER TABLE samples ADD COLUMN done_at INTEGER", ())
        .await
        .unwrap();
    let pass = validate_pending_measures(
        &cairn_core::attention_host::measurements(&orch),
        &boot(CONTAINING),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(pass.validated, 1, "{pass:?}");
    let measure = listed(&orch).await;
    assert_eq!(measure.validation, MeasureValidation::Validated);
    assert_eq!(describe_measure_state(&measure), "pending");
    assert!(validation_pushes(&orch).await.is_empty());
}

#[tokio::test]
async fn a_pending_query_that_still_fails_at_its_boot_wakes_the_filer_once() {
    let (orch, _) = merged_fixture("measure-pending-fail.db").await;
    let measure = file_pending(&orch).await;
    for _ in 0..2 {
        validate_pending_measures(
            &cairn_core::attention_host::measurements(&orch),
            &boot(CONTAINING),
            &Graph,
        )
        .await
        .unwrap();
    }
    let pushes = validation_pushes(&orch).await;
    assert_eq!(pushes.len(), 1, "{pushes:?}");
    for expected in [measure.id.as_str(), "no such column", "p/7", UNDEPLOYED_SQL] {
        assert!(
            pushes[0].contains(expected),
            "{expected:?} in {}",
            pushes[0]
        );
    }
    let listed = listed(&orch).await;
    assert_eq!(listed.validation, MeasureValidation::Failed);
    assert_eq!(listed.state, "pending", "still runs at its due time");
    assert!(
        describe_measure_state(&listed).starts_with("pending, does not prepare"),
        "{}",
        describe_measure_state(&listed)
    );
}

#[tokio::test]
async fn every_other_unprepared_query_is_refused_as_before() {
    let (orch, _) = merged_fixture("measure-pending-refuse.db").await;
    let refusal = |sql: &'static str, issue: Option<&'static str>, at: &'static str| {
        let orch = &orch;
        async move {
            validate_measure_filing(
                &cairn_core::attention_host::measurements(orch),
                APP_DB_SOURCE,
                sql,
                issue,
                Some(&boot(at)),
                &Graph,
                &Patch(DONE_AT_PATCH),
            )
            .await
            .unwrap_err()
        }
    };
    let hint = "naming in issue the open or merged issue that adds it";

    let no_issue = refusal(UNDEPLOYED_SQL, None, OLDER).await;
    assert!(no_issue.contains("no such column"), "{no_issue}");
    assert!(no_issue.contains(hint), "{no_issue}");

    let deployed = refusal(UNDEPLOYED_SQL, Some("cairn://p/p/7"), CONTAINING).await;
    assert!(deployed.contains("already contains p/7"), "{deployed}");
    assert!(deployed.contains(hint), "{deployed}");

    let unmerged = refusal(UNDEPLOYED_SQL, Some("cairn://p/p/8"), OLDER).await;
    assert!(unmerged.contains("p/8 has not merged"), "{unmerged}");

    for sql in ["SELECT label FROM samples WHERE", "DELETE FROM samples"] {
        let error = refusal(sql, Some("cairn://p/p/7"), OLDER).await;
        assert!(
            error.starts_with("payload.measure.sql is refused"),
            "{error}"
        );
        assert!(!error.contains(hint), "{sql}: {error}");
    }
}

#[tokio::test]
async fn a_name_the_merged_issue_does_not_add_is_refused_with_the_nearest_existing() {
    let (orch, _) = merged_fixture("measure-not-added.db").await;
    let refusal = |sql: &'static str| {
        let orch = &orch;
        async move {
            validate_measure_filing(
                &cairn_core::attention_host::measurements(orch),
                APP_DB_SOURCE,
                sql,
                Some("cairn://p/p/7"),
                Some(&boot(OLDER)),
                &Graph,
                &Patch(DONE_AT_PATCH),
            )
            .await
            .unwrap_err()
        }
    };
    let not_rewritten = "The query is not rewritten";

    let table = refusal("SELECT count(*) FROM check_observations o").await;
    for expected in [
        "no such table",
        "p/7 is merged and not yet deployed",
        "does not add `check_observations`",
        "Nearest existing tables: `check_result_observations`",
        not_rewritten,
    ] {
        assert!(table.contains(expected), "{expected:?} in {table}");
    }

    let column = refusal("SELECT s.labels FROM samples s").await;
    for expected in [
        "no such column",
        "does not add `labels`",
        "Nearest existing columns: `samples.label`",
    ] {
        assert!(column.contains(expected), "{expected:?} in {column}");
    }

    let unlike = refusal("SELECT s.zzz FROM samples s").await;
    assert!(
        unlike.contains("`samples` has columns id, label."),
        "{unlike}"
    );
}

const WIDGETS_PATCH: &str = "diff --git a/src-tauri/turso_migrations/0999_widgets.sql b/src-tauri/turso_migrations/0999_widgets.sql
new file mode 100644
index 0000000..1111111
--- /dev/null
+++ b/src-tauri/turso_migrations/0999_widgets.sql
@@ -0,0 +1 @@
+CREATE TABLE widgets(id INTEGER PRIMARY KEY);
";

#[tokio::test]
async fn an_unstamped_build_accepts_a_table_its_merged_issue_adds_pending() {
    let (orch, _) = merged_fixture("measure-unstamped.db").await;
    let unstamped = RunnerBoot {
        source_commit: None,
        ..boot(OLDER)
    };
    let file = |sql: &'static str, issue: &'static str| {
        let (orch, unstamped) = (&orch, &unstamped);
        async move {
            validate_measure_filing(
                &cairn_core::attention_host::measurements(orch),
                APP_DB_SOURCE,
                sql,
                Some(issue),
                Some(unstamped),
                &Graph,
                &Patch(WIDGETS_PATCH),
            )
            .await
        }
    };

    let deferred = file("SELECT count(*) FROM widgets", "cairn://p/p/7")
        .await
        .unwrap()
        .expect("accepted pending validation");
    assert!(deferred.build_unstamped);
    let reply = deferred.describe();
    let wait = unstamped_build_wait();
    for expected in ["`widgets`", "first stamped boot", wait.as_str()] {
        assert!(reply.contains(expected), "{expected:?} in {reply}");
    }

    let typo = file("SELECT count(*) FROM gadgets", "cairn://p/p/7")
        .await
        .unwrap_err();
    assert!(typo.contains("does not add `gadgets`"), "{typo}");
    let unmerged = file("SELECT count(*) FROM widgets", "cairn://p/p/8")
        .await
        .unwrap_err();
    assert!(unmerged.contains("p/8 has not merged"), "{unmerged}");

    let measure = create_wake_measure(
        &orch.db.local,
        "thread",
        MeasureSpec {
            due_at: chrono::Utc::now().timestamp() + 14 * 86_400,
            source: APP_DB_SOURCE.to_string(),
            sql: "SELECT count(*) FROM widgets".to_string(),
            reason: "adoption of widgets".to_string(),
            issue_uri: Some("cairn://p/p/7".to_string()),
            validation: MeasureValidation::Pending,
        },
        "agent",
    )
    .await
    .unwrap();
    let failed = MeasureResult {
        failed: true,
        text: "no such table: widgets".to_string(),
    };
    let due_report = render_report(&measure, &failed, true);
    for expected in [
        UNSTAMPED_BUILD_CAUSE,
        "ran without being validated against a build that contains p/7",
        STAMPED_BOOT_SOURCE,
    ] {
        assert!(
            due_report.contains(expected),
            "{expected:?} in {due_report}"
        );
    }
    assert!(!due_report.contains("waits"), "{due_report}");
    let stamped_report = render_report(&measure, &failed, false);
    assert!(
        stamped_report.contains("validation was still pending")
            && !stamped_report.contains(UNSTAMPED_BUILD_CAUSE),
        "{stamped_report}"
    );

    for still_waiting in [&unstamped, &boot(OLDER)] {
        let pass = validate_pending_measures(
            &cairn_core::attention_host::measurements(&orch),
            still_waiting,
            &Graph,
        )
        .await
        .unwrap();
        assert_eq!(pass.waiting, 1, "{pass:?}");
        assert_eq!(listed(&orch).await.validation, MeasureValidation::Pending);
    }
    orch.db
        .local
        .execute("CREATE TABLE widgets(id INTEGER PRIMARY KEY)", ())
        .await
        .unwrap();
    let pass = validate_pending_measures(
        &cairn_core::attention_host::measurements(&orch),
        &boot(CONTAINING),
        &Graph,
    )
    .await
    .unwrap();
    assert_eq!(pass.validated, 1, "{pass:?}");
    assert_eq!(listed(&orch).await.validation, MeasureValidation::Validated);
}

#[test]
fn a_merge_adds_a_name_only_on_an_added_line_that_declares_it_or_a_migration_naming_it() {
    let table = |name: &str| MissingSchema {
        kind: SchemaKind::Table,
        name: name.to_string(),
    };
    let column = |name: &str| MissingSchema {
        kind: SchemaKind::Column,
        name: name.to_string(),
    };
    let patch = "diff --git a/src/store.rs b/src/store.rs
--- a/src/store.rs
+++ b/src/store.rs
@@ -1,3 +1,3 @@
-    conn.execute(\"CREATE TABLE gone(id)\")
     // reads lane_notes
+    conn.execute(\"CREATE TABLE IF NOT EXISTS \\\"Lane_Runs\\\"(id INTEGER)\")
+    // writes lane_notes and lane_owner
diff --git a/src-tauri/turso_migrations/1000_lanes.sql b/src-tauri/turso_migrations/1000_lanes.sql
--- /dev/null
+++ b/src-tauri/turso_migrations/1000_lanes.sql
@@ -0,0 +3 @@
+CREATE TABLE lane_notes (
+  lane_owner TEXT NOT NULL
+);
";
    let rust = Some("src/store.rs".to_string());
    let migration = Some("src-tauri/turso_migrations/1000_lanes.sql".to_string());
    assert_eq!(schema_added_in(patch, &table("lane_runs")), rust);
    assert_eq!(schema_added_in(patch, &table("lane_notes")), migration);
    assert_eq!(schema_added_in(patch, &column("l.lane_owner")), migration);
    assert_eq!(
        schema_added_in(patch, &table("gone")),
        None,
        "a removed line adds nothing"
    );
    assert_eq!(
        schema_added_in(patch, &column("x.lane_status")),
        None,
        "a name no added line carries"
    );
}

#[test]
fn the_due_time_is_in_the_future_and_bounded() {
    let now = 1_000_000;
    assert_eq!(parse_due(None, Some("1s"), now), Ok(now + 1));
    assert_eq!(parse_due(None, Some("14d"), now), Ok(now + 14 * 86_400));
    assert_eq!(
        parse_due(Some("1970-01-12T13:46:41Z"), None, now),
        Ok(now + 1)
    );
    parse_due(Some("1970-01-01T00:00:00Z"), None, now).unwrap_err();
    parse_due(None, Some("181d"), now).unwrap_err();
    parse_due(Some("2026-12-18"), None, now).unwrap_err();
    parse_due(Some("1970-01-12T13:46:41Z"), Some("1s"), now).unwrap_err();
    parse_due(None, None, now).unwrap_err();
}

#[tokio::test]
async fn validation_failure_for_a_different_live_target_has_no_wall_clock_deadline() {
    let (orch, _) = merged_fixture("measure-live-validation-fail.db").await;
    create_live_wake_measure(
        &orch.db.local,
        "thread",
        MeasureSpec {
            due_at: 0,
            source: APP_DB_SOURCE.to_string(),
            sql: UNDEPLOYED_SQL.to_string(),
            reason: "measure after a different deployment".to_string(),
            issue_uri: Some("cairn://p/p/7".to_string()),
            validation: MeasureValidation::Pending,
        },
        "agent",
        "cairn://p/p/8",
        "p",
        900,
    )
    .await
    .unwrap();
    validate_pending_measures(
        &cairn_core::attention_host::measurements(&orch),
        &boot(CONTAINING),
        &Graph,
    )
    .await
    .unwrap();
    let pushes = validation_pushes(&orch).await;
    assert_eq!(pushes.len(), 1);
    assert!(pushes[0].contains("contains p/7 now"), "{pushes:?}");
    assert!(
        pushes[0].contains("waiting for a live build containing cairn://p/p/8"),
        "{pushes:?}"
    );
    assert!(pushes[0].contains("900s soak"), "{pushes:?}");
    assert_eq!(next_measure_due(&orch.db.local).await.unwrap(), None);
}

#[tokio::test]
async fn a_stalled_live_boot_probe_does_not_hold_the_scheduler_or_other_targets() {
    use cairn_core::internal::orchestrator::wakes::{self, live::LiveWakeResolver};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    const STALLED: &str = "1111111111111111111111111111111111111111";
    const READY: &str = "2222222222222222222222222222222222222222";

    #[derive(Default)]
    struct SelectiveStore {
        stalled_reads: AtomicUsize,
        release: tokio::sync::Notify,
    }

    impl Containment for SelectiveStore {
        fn contains<'a>(
            &'a self,
            _project: &'a str,
            target: &'a str,
            _boot: &'a str,
        ) -> BoxFuture<'a, Result<bool, String>> {
            Box::pin(async move {
                if target == STALLED {
                    self.stalled_reads.fetch_add(1, Ordering::Relaxed);
                    self.release.notified().await;
                    return Ok(false);
                }
                assert_eq!(target, READY);
                Ok(true)
            })
        }
    }

    let (orch, _) = merged_fixture("live-wake-isolation.db").await;
    file_live(&orch, STALLED, 0).await;
    let resolver = LiveWakeResolver::default();
    let store = Arc::new(SelectiveStore::default());
    let boot = boot(CONTAINING);
    assert!(resolver.kick(&orch, Some(&boot), store.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.stalled_reads.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let ready = file_live(&orch, READY, 900).await;
    let cancel = wakes::create_live_wake_schedule(
        &orch.db.local,
        "thread",
        "cancel while another probe hangs",
        "agent",
        "cairn://p/p/8",
        "p",
        0,
    )
    .await
    .unwrap();
    orch.db
        .local
        .execute("UPDATE issues SET status='closed' WHERE id='issue-8'", ())
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            resolver.kick(&orch, Some(&boot), store.clone());
            let due = next_measure_due(&orch.db.local).await.unwrap();
            let schedules = wakes::list_wake_schedules(&orch.db.local, "thread")
                .await
                .unwrap();
            if due == Some(boot.booted_at + 900)
                && schedules
                    .iter()
                    .any(|schedule| schedule.id == cancel.id && schedule.state == "cancelled")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    assert_eq!(store.stalled_reads.load(Ordering::Relaxed), 1);
    let measures = list_wake_measures(&orch.db.local, "thread").await.unwrap();
    assert!(measures
        .iter()
        .any(|measure| measure.id == ready.id && measure.live_at == Some(boot.booted_at)));
    assert!(measures.iter().any(
        |measure| measure.live_target.as_deref() == Some(STALLED) && measure.live_at.is_none()
    ));
    store.release.notify_one();
}
