//! Project metrics through the real resource surface: a definition is
//! validated by the database and by one trial read as its definer, a
//! scheduled read runs as the owner thread's own read-only `cairn://db` read,
//! and the collection and the metric render what was kept.

use cairn_core::internal::db::DbState;
use cairn_core::internal::orchestrator::wakes::measures::thread_read_request;
use cairn_core::internal::orchestrator::wakes::metrics::*;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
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

/// Project `p` with an active thread `execution` that has a run, and a
/// `samples` table with two rows.
async fn fixture(name: &str) -> (Orchestrator, Arc<LocalDb>) {
    let local = cairn_core::internal::storage::migrated_test_db(name).await;
    local
        .execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','p','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-exec','p','execution','active','none',1,1);
             CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT);
             INSERT INTO samples(id, label) VALUES (1, 'alpha'), (2, 'beta');",
        )
        .await
        .unwrap();
    local
        .write(|conn| {
            Box::pin(async move {
                let job =
                    cairn_core::threads::ensure_thread_session_conn(conn, "t-exec", None).await?;
                conn.execute(
                    "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                     VALUES('run-exec','p',?1,'live',1,1)",
                    params![job.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let local = Arc::new(local);
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = orchestrator_over(Arc::new(DbState::new(local.clone(), search)));
    (orch, local)
}

fn sql_definition(name: &str, sql: &str) -> Definition {
    Definition {
        name: name.into(),
        source: SourceSpec::Sql {
            sql: sql.into(),
            cadence_seconds: 300,
            issue: None,
        },
        unit: Some("rows".into()),
        description: None,
        alert: None,
        owner: None,
    }
}

#[tokio::test]
async fn an_sql_metric_is_checked_when_defined_and_read_as_its_owner_on_schedule() {
    let (orch, db) = fixture("metrics-sql.db").await;
    let request = thread_read_request("run-exec");
    let owner = Actor::Thread {
        id: "t-exec".into(),
        name: "execution".into(),
    };
    for (sql, refusal) in [
        ("DELETE FROM samples", "DELETE"),
        ("SELECT count(*) FROM no_such_table", "no such table"),
        ("SELECT label FROM samples WHERE id = 1", "text"),
        ("SELECT id FROM samples", "more than one row"),
    ] {
        let error = define_metric(
            &orch,
            &request,
            "p",
            &owner,
            sql_definition("m", sql),
            false,
        )
        .await
        .unwrap_err();
        assert!(error.contains(refusal), "{sql}: {error}");
    }
    // The trial read is not stored.
    define_metric(
        &orch,
        &request,
        "p",
        &owner,
        sql_definition("samples.count", "SELECT count(*), count(*) FROM samples"),
        false,
    )
    .await
    .unwrap();
    let readings = || async {
        db.query_all(
            "SELECT status, value, n, error FROM metric_readings ORDER BY id",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_f64(1)?,
                    row.opt_i64(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .unwrap()
    };
    assert!(readings().await.is_empty());

    let now = now_ms();
    let admission = admit(&db, now).await.unwrap();
    assert_eq!(admission.started.len(), 1);
    evaluate(orch.clone(), db.clone(), admission.started[0].clone()).await;
    assert_eq!(
        readings().await,
        vec![("ok".to_string(), Some(2.0), Some(2), None)]
    );

    // A statement that would write is refused at evaluation too, and writes
    // nothing: the read is the owner's own read-only read, never more.
    db.execute(
        "UPDATE metrics SET sql = 'DELETE FROM samples', next_due_at_ms = 0 WHERE name = 'samples.count'",
        (),
    )
    .await
    .unwrap();
    let admission = admit(&db, now_ms()).await.unwrap();
    evaluate(orch.clone(), db.clone(), admission.started[0].clone()).await;
    let last = readings().await.pop().unwrap();
    assert_eq!(last.0, "failed");
    assert!(last.3.unwrap().contains("DELETE"));
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM samples", ())
            .await
            .unwrap(),
        Some(2)
    );

    let list = orch
        .resources()
        .read_resource(&orch, &request, "cairn://p/p/metrics")
        .await;
    assert!(
        list.contains("samples.count") && list.contains("2 rows"),
        "{list}"
    );
    assert!(list.contains("last read failed"), "{list}");
    let own = orch
        .resources()
        .read_resource(&orch, &request, "cairn://p/p/execution/metrics")
        .await;
    assert!(own.contains("samples.count"), "{own}");
    let item = orch
        .resources()
        .read_resource(
            &orch,
            &request,
            "cairn://p/p/metrics/samples.count?format=json",
        )
        .await;
    let item: serde_json::Value =
        serde_json::from_str(item.lines().find(|line| line.starts_with('{')).unwrap()).unwrap();
    assert_eq!(item["readings"].as_array().unwrap().len(), 2, "{item}");
    assert_eq!(item["latestOk"]["value"], 2.0);
    assert_eq!(item["latestAttempt"]["status"], "failed");
}

#[tokio::test]
async fn metric_projection_bounds_trends_and_seeks_past_reading_ties() {
    let (orch, db) = fixture("metrics-projection.db").await;
    let request = thread_read_request("run-exec");
    let owner = Actor::Thread {
        id: "t-exec".into(),
        name: "execution".into(),
    };
    for name in ["alpha", "beta", "empty"] {
        define_metric(
            &orch,
            &request,
            "p",
            &owner,
            sql_definition(name, "SELECT 1"),
            false,
        )
        .await
        .unwrap();
    }
    db.execute_script(
        "WITH RECURSIVE samples(i) AS (
            SELECT 1 UNION ALL SELECT i + 1 FROM samples WHERE i < 25
         )
         INSERT INTO metric_readings(metric_id, generation, status, at_ms, recorded_at_ms, value, n, error)
         SELECT id, generation, CASE WHEN i = 25 THEN 'failed' ELSE 'ok' END,
                1234, 1234, CASE WHEN i < 25 THEN i END,
                CASE WHEN i = 24 THEN 0 END, CASE WHEN i = 25 THEN 'bad read' END
         FROM metrics CROSS JOIN samples WHERE name = 'alpha';
         INSERT INTO metric_readings(metric_id, generation, status, at_ms, recorded_at_ms, value)
         SELECT id, generation, 'ok', 1234, 1234, 100 FROM metrics WHERE name = 'beta';",
    ).await.unwrap();

    async fn read(orch: &Orchestrator, suffix: &str) -> serde_json::Value {
        let raw = orch
            .resources()
            .read_resource(
                orch,
                &thread_read_request("run-exec"),
                &format!("cairn://p/p/metrics{suffix}"),
            )
            .await;
        serde_json::from_str(
            raw.lines()
                .find(|line| line.starts_with('{'))
                .unwrap_or(&raw),
        )
        .unwrap_or_else(|error| panic!("{error}: {raw}"))
    }

    let default = read(&orch, "?format=json").await;
    assert!(default["metrics"][0].get("trend").is_none());

    let page = read(&orch, "?format=json&limit=2&trend=true").await;
    assert_eq!(page["after"], "beta");
    let alpha = &page["metrics"][0];
    let trend = alpha["trend"].as_array().unwrap();
    assert_eq!(alpha["ownerUri"], "cairn://p/p/execution");
    assert_eq!(trend.len(), 24);
    assert_eq!(trend[0]["status"], "failed");
    assert_eq!(trend[1]["n"], 0);
    assert_eq!(trend[23]["value"], 2.0);
    let beta = page["metrics"][1]["trend"].as_array().unwrap();
    assert_eq!(beta.len(), 1);
    assert_eq!(beta[0]["value"], 100.0);

    let next = read(&orch, "?format=json&limit=2&after=beta&trend=true").await;
    assert!(next["after"].is_null());
    assert_eq!(next["metrics"][0]["trend"], serde_json::json!([]));

    let range =
        "/alpha?format=json&since=1970-01-01T00:00:01.234Z&until=1970-01-01T00:00:01.235Z&limit=2";
    let latest = read(&orch, range).await;
    let cursor = latest["cursor"].as_str().unwrap();
    let older = read(&orch, &format!("{range}&cursor={cursor}")).await;
    assert_eq!(older["readings"][0]["value"], 23.0);
    assert_eq!(older["readings"][1]["value"], 22.0);

    // Retired metrics still expose their recorded events, without inventing a
    // current rule. Ties are resolved by event ID, independent of chart range.
    db.execute_script(
        "UPDATE metrics SET status = 'retired', retired_at_ms = 9999 WHERE name = 'beta';
         WITH RECURSIVE events(i) AS (
            SELECT 1 UNION ALL SELECT i + 1 FROM events WHERE i < 51
         )
         INSERT INTO metric_alert_events(metric_id, transition, reading_id, reading_at_ms,
             recorded_at_ms, generation, alert_op, alert_threshold, alert_consecutive)
         SELECT id, 'onset', i, 1234, created_at_ms + 1, generation, '>', 100, 2
         FROM metrics CROSS JOIN events WHERE name = 'beta';",
    )
    .await
    .unwrap();
    let item = read(
        &orch,
        "/beta?format=json&alerts=true&since=2099-01-01T00:00:00Z",
    )
    .await;
    assert_eq!(item["status"], "retired");
    assert!(item["alert"].is_null());
    assert_eq!(item["readings"], serde_json::json!([]));
    assert!(item["alerts"]["coverageStartedAtMs"].is_number());
    let events = item["alerts"]["events"].as_array().unwrap();
    assert_eq!(events.len(), 50);
    assert_eq!(events[0]["readingId"], 51);
    assert_eq!(events[0]["transition"], "onset");
    assert_eq!(events[0]["rule"]["threshold"], 100.0);
    let cursor = item["alerts"]["cursor"].as_str().unwrap();
    let next = read(
        &orch,
        &format!("/beta?format=json&alerts=true&alert_cursor={cursor}"),
    )
    .await;
    assert_eq!(next["alerts"]["events"].as_array().unwrap().len(), 1);
    assert_eq!(next["alerts"]["events"][0]["readingId"], 1);
    assert!(next["alerts"]["cursor"].is_null());
}

/// A thread's service pushes as its owning thread by stable id: after the
/// owner is renamed and another thread takes its old name, the service can
/// push only to its own thread's metric, never to the new namesake's.
#[tokio::test]
async fn a_services_push_follows_its_owner_by_id_not_by_name() {
    use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
    use cairn_core::internal::project_services::authority::{ServiceRun, ServiceRunRole};
    use cairn_core::internal::project_services::ServiceOwner;

    let (orch, db) = fixture("metrics-service-owner.db").await;
    let request = thread_read_request("run-exec");
    let push_metric = |name: &str| Definition {
        name: name.into(),
        source: SourceSpec::Push,
        unit: None,
        description: None,
        alert: None,
        owner: None,
    };
    let exec = Actor::Thread {
        id: "t-exec".into(),
        name: "execution".into(),
    };
    define_metric(&orch, &request, "p", &exec, push_metric("ours"), false)
        .await
        .unwrap();
    db.execute_script(
        "UPDATE threads SET name = 'execution-old' WHERE id = 't-exec';
         INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('t-new','p','execution','active','none',1,1);",
    )
    .await
    .unwrap();
    let namesake = Actor::Thread {
        id: "t-new".into(),
        name: "execution".into(),
    };
    define_metric(
        &orch,
        &request,
        "p",
        &namesake,
        push_metric("theirs"),
        false,
    )
    .await
    .unwrap();

    // The service's run still carries the owner's old name beside its id.
    orch.project_services.runs.insert(
        "service-run",
        ServiceRun {
            project_id: "p".into(),
            project_key: "p".into(),
            owner: ServiceOwner::Thread {
                id: "t-exec".into(),
                home: cairn_uri::ThreadHome::top("execution"),
            },
            service: "puller".into(),
            generation: 1,
            default_branch: "main".into(),
            role: ServiceRunRole::Standing,
        },
    );
    let service = thread_read_request("service-run");
    let push = |metric: &str| ChangeItem {
        target: format!("cairn://p/p/metrics/{metric}"),
        mode: ChangeMode::Append,
        payload: Some(serde_json::json!({"value": 3})),
    };
    let stolen = orch
        .resources()
        .dispatch_change(&orch, &service, 0, &push("theirs"), false, None)
        .await;
    assert!(
        stolen.is_err(),
        "a stale name must not reach the namesake's metric"
    );
    let own = orch
        .resources()
        .dispatch_change(&orch, &service, 0, &push("ours"), false, None)
        .await;
    assert!(
        own.is_ok(),
        "{:?}",
        own.err().map(|failure| format!("{failure:?}"))
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM metric_readings", ())
            .await
            .unwrap(),
        Some(1)
    );
}

/// Only the desktop operator's origin writes as the operator: a request with
/// no run, or an unverified local one, may neither define nor push.
#[tokio::test]
async fn only_the_desktop_operator_writes_without_a_run() {
    use cairn_common::protocol::DispatchOrigin;
    use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};

    let (orch, db) = fixture("metrics-operator.db").await;
    let as_origin = |origin: Option<DispatchOrigin>| {
        let mut request = thread_read_request("unused");
        request.run_id = None;
        request.origin = origin;
        request
    };
    let define = ChangeItem {
        target: "cairn://p/p/metrics".into(),
        mode: ChangeMode::Append,
        payload: Some(serde_json::json!({
            "name": "operator.defined", "push": true, "owner": "cairn://p/p/execution"
        })),
    };
    let push = ChangeItem {
        target: "cairn://p/p/metrics/operator.defined".into(),
        mode: ChangeMode::Append,
        payload: Some(serde_json::json!({"value": 1})),
    };
    for origin in [None, Some(DispatchOrigin::UnverifiedLocal)] {
        let request = as_origin(origin.clone());
        let refused = orch
            .resources()
            .dispatch_change(&orch, &request, 0, &define, false, None)
            .await;
        assert!(refused.is_err(), "{origin:?} defined a metric");
    }
    let operator = as_origin(Some(DispatchOrigin::DesktopOperator));
    let defined = orch
        .resources()
        .dispatch_change(&orch, &operator, 0, &define, false, None)
        .await;
    assert!(
        defined.is_ok(),
        "{:?}",
        defined.err().map(|f| format!("{f:?}"))
    );
    for origin in [None, Some(DispatchOrigin::UnverifiedLocal)] {
        let request = as_origin(origin.clone());
        let refused = orch
            .resources()
            .dispatch_change(&orch, &request, 0, &push, false, None)
            .await;
        assert!(refused.is_err(), "{origin:?} pushed a reading");
    }
    let pushed = orch
        .resources()
        .dispatch_change(&orch, &operator, 0, &push, false, None)
        .await;
    assert!(
        pushed.is_ok(),
        "{:?}",
        pushed.err().map(|f| format!("{f:?}"))
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM metric_readings", ())
            .await
            .unwrap(),
        Some(1)
    );
}

mod pending_validation {
    use super::*;
    use cairn_core::internal::orchestrator::wakes::{Containment, RunnerBoot};
    use cairn_db::storage::metrics::{self as store, NewMetric, SourceKind, Validation};
    use std::future::Future;
    use std::pin::Pin;

    const MERGED: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const CONTAINING: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const OLDER: &str = "cccccccccccccccccccccccccccccccccccccccc";

    /// `CONTAINING` contains `MERGED`; `OLDER` contains nothing.
    struct Graph;

    impl Containment for Graph {
        fn contains<'a>(
            &'a self,
            _project: &'a str,
            target_commit: &'a str,
            boot_commit: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
            let answer = target_commit == boot_commit
                || (target_commit == MERGED && boot_commit == CONTAINING);
            Box::pin(async move { Ok(answer) })
        }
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

    /// The metrics fixture, with issue 7 merged as `MERGED`.
    async fn merged_fixture(name: &str) -> (Orchestrator, Arc<LocalDb>) {
        let (orch, db) = fixture(name).await;
        let job = db
            .query_opt_text("SELECT id FROM jobs WHERE thread_id = 't-exec'", ())
            .await
            .unwrap()
            .unwrap();
        db.execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES('issue-7','p',7,'Adds later','merged',1,1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at,
                                        merged_commit, merged_at)
               VALUES ('mr', '{job}', 'p', 'issue-7', 'Adds later', 'agent/b', 'main',
                       'merged', 1, 5, '{MERGED}', 5);"
        ))
        .await
        .unwrap();
        (orch, db)
    }

    /// Accepted as a definition naming issue 7 is when the running build
    /// lacks what `sql` reads.
    async fn insert_pending(db: &LocalDb, name: &str, sql: &str) -> i64 {
        let new = NewMetric {
            project_id: "p".into(),
            name: name.into(),
            owner_thread_id: "t-exec".into(),
            owner_name: "execution".into(),
            source: SourceKind::Sql,
            sql: Some(sql.into()),
            cadence_seconds: Some(7 * 86_400),
            unit: None,
            description: None,
            validation_issue_uri: Some("cairn://p/p/7".into()),
            validation: Validation::Pending,
            alert: None,
            created_by: "agent".into(),
        };
        db.exclusive(move |conn| {
            let new = new.clone();
            Box::pin(async move { store::insert_metric_conn(conn, &new, now_ms()).await })
        })
        .await
        .unwrap()
        .unwrap()
    }

    async fn readings(db: &LocalDb) -> Vec<(String, Option<f64>)> {
        db.query_all(
            "SELECT status, value FROM metric_readings ORDER BY id",
            (),
            |row| Ok((row.text(0)?, row.opt_f64(1)?)),
        )
        .await
        .unwrap()
    }

    async fn validation(db: &LocalDb, name: &str) -> (String, Option<i64>) {
        db.query_all(
            "SELECT validation, next_due_at_ms FROM metrics WHERE name = ?1",
            (name.to_string(),),
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
        .remove(0)
    }

    async fn owner_messages(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT m.content FROM messages m
               JOIN message_recipients mr ON mr.message_id = m.id
               JOIN jobs j ON j.id = mr.recipient_job_id
              WHERE m.id LIKE 'reconcile:metric-validation:%' AND j.thread_id = 't-exec'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    async fn read(orch: &Orchestrator, uri: &str) -> String {
        orch.resources()
            .read_resource(orch, &thread_read_request("run-exec"), uri)
            .await
    }

    struct OpenBranch;
    impl cairn_core::internal::orchestrator::wakes::measures::MergePatch for OpenBranch {
        fn open_patch<'a>(
            &'a self,
            project: &'a str,
            issue: i32,
        ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
            assert_eq!((project, issue), ("p", 7));
            Box::pin(async {
                Ok("diff --git a/migrations/new.sql b/migrations/new.sql\n+++ b/migrations/new.sql\n@@ -0,0 +1 @@\n+CREATE TABLE later(id INTEGER PRIMARY KEY);".into())
            })
        }

        fn patch<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
            panic!("filing has no merge to read")
        }
    }

    struct At(i64);
    impl cairn_core::internal::services::Clock for At {
        fn now(&self) -> i64 {
            self.0
        }
        fn now_u64(&self) -> u64 {
            self.0 as u64
        }
    }

    /// The real SQL resource reads only after deployment and captures the
    /// frozen criterion's baseline in the same write as the first reading.
    #[tokio::test]
    async fn a_pending_metric_baselines_its_frozen_criterion_on_the_first_reading() {
        use cairn_core::internal::orchestrator::wakes::measures::{
            validate_measure_filing, APP_DB_SOURCE,
        };
        use cairn_core::issues::{criteria, crud};
        use cairn_core::transitions::Resolution;
        let (orch, db) = fixture("metrics-open-criterion.db").await;
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
            VALUES('issue-7','p',7,'Adds later','active',1,1);",
        )
        .await
        .unwrap();
        let sql = "SELECT count(*), count(*) FROM later";
        let deferred = validate_measure_filing(
            &orch,
            APP_DB_SOURCE,
            sql,
            Some("cairn://p/p/7"),
            Some(&boot(OLDER)),
            &Graph,
            &OpenBranch,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(deferred.issue_open);
        let refusal = validate_measure_filing(
            &orch,
            APP_DB_SOURCE,
            "SELECT count(*) FROM sampless",
            Some("cairn://p/p/7"),
            Some(&boot(OLDER)),
            &Graph,
            &OpenBranch,
        )
        .await
        .unwrap_err();
        assert!(
            refusal.contains("Nearest existing tables: `samples`"),
            "{refusal}"
        );
        insert_pending(&db, "later.count", sql).await;
        async fn projection(orch: &Orchestrator) -> serde_json::Value {
            let raw = read(
                orch,
                "cairn://p/p/metrics/later.count?format=json&predictions=true",
            )
            .await;
            serde_json::from_str(
                raw.lines()
                    .find(|line| line.starts_with('{'))
                    .unwrap_or(&raw),
            )
            .unwrap_or_else(|error| panic!("{error}: {raw}"))
        }

        let edits = criteria::payload::parse_success(&serde_json::json!([
            {"metric":"later.count","comparison":">=","threshold":1,"within":"14d","starts":"merge"}
        ]))
        .unwrap();
        criteria::apply(&orch, &Default::default(), "p", 7, edits.value, false)
            .await
            .unwrap();
        assert_eq!(
            validation(&db, "later.count").await,
            ("pending".into(), None)
        );
        let pending = projection(&orch).await;
        assert_eq!(pending["validation"], "pending");
        assert_eq!(pending["validationIssue"], "cairn://p/p/7");
        assert_eq!(pending["predictions"]["items"].as_array().unwrap().len(), 1);
        let prediction = &pending["predictions"]["items"][0];
        assert_eq!(prediction["issueUri"], "cairn://p/p/7");
        assert_eq!(prediction["issueTitle"], "Adds later");
        assert_eq!(prediction["state"], "pending_baseline");
        assert_eq!(prediction["spec"]["starts"], "merge");
        assert!(prediction["startAtMs"].is_null());
        assert!(prediction["freeze"].is_null());

        assert!(admit(&db, now_ms()).await.unwrap().started.is_empty());
        assert!(readings(&db).await.is_empty());
        for uri in ["cairn://p/p/metrics", "cairn://p/p/metrics/later.count"] {
            let page = read(&orch, uri).await;
            assert!(
                page.contains("waiting for a build that contains p/7"),
                "{page}"
            );
            assert!(!page.contains("last read failed"), "{page}");
        }

        db.execute(
            "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
              target_branch, status, opened_at, updated_at, merged_commit, merged_at)
             SELECT 'mr', id, 'p', 'issue-7', 'Adds later', 'agent/b', 'main', 'merged', 1, 5, ?1, 5
             FROM jobs WHERE thread_id = 't-exec' LIMIT 1",
            params![MERGED],
        )
        .await
        .unwrap();
        crud::resolve(
            &db,
            &At(now_ms() / 1_000),
            "issue-7",
            Resolution::Merged,
            "device",
        )
        .await
        .unwrap();
        assert_eq!(db.query_opt_i64(
            "SELECT COUNT(*) FROM issue_criteria WHERE state = 'judging' AND baseline_at_ms IS NULL", (),
        ).await.unwrap(), Some(1));
        assert_eq!(
            validate_pending_metrics(&orch, &boot(OLDER), &Graph)
                .await
                .unwrap(),
            0
        );

        db.execute_script(
            "CREATE TABLE later(id INTEGER PRIMARY KEY); INSERT INTO later VALUES (1), (2), (3);",
        )
        .await
        .unwrap();
        assert_eq!(
            validate_pending_metrics(&orch, &boot(CONTAINING), &Graph)
                .await
                .unwrap(),
            1
        );
        let (state, due) = validation(&db, "later.count").await;
        assert_eq!(state, "validated");
        let admission = admit(&db, due.expect("due at once")).await.unwrap();
        assert_eq!(admission.started.len(), 1);
        evaluate(orch.clone(), db.clone(), admission.started[0].clone()).await;
        assert_eq!(readings(&db).await, vec![("ok".to_string(), Some(3.0))]);
        assert_eq!(db.query_opt_i64(
            "SELECT COUNT(*) FROM issue_criteria WHERE state = 'judging' AND baseline_value = 3", (),
        ).await.unwrap(), Some(1));
        let observed = projection(&orch).await;
        let prediction = &observed["predictions"]["items"][0];
        assert_eq!(prediction["state"], "judging");
        assert_eq!(prediction["freeze"]["startKind"], "merge");
        assert!(prediction["startAtMs"].is_number());
        assert_eq!(prediction["startAtMs"], prediction["freeze"]["frozenAtMs"]);
        assert_eq!(prediction["baseline"]["value"], 3.0);
        assert!(prediction["judgedValue"].is_null());
        assert!(owner_messages(&db).await.is_empty());
    }

    /// At the boot containing its issue, a query that still does not prepare,
    /// or that prepares but whose trial read fails, is marked invalid, tells
    /// its owner once with the error, and is never read.
    #[tokio::test]
    async fn a_pending_metric_still_invalid_at_its_boot_tells_its_owner_once() {
        let (orch, db) = merged_fixture("metrics-pending-fail.db").await;
        insert_pending(&db, "later.count", "SELECT count(*) FROM later").await;
        insert_pending(&db, "shapes.label", "SELECT label FROM shapes").await;
        db.execute_script("CREATE TABLE shapes(label TEXT); INSERT INTO shapes VALUES ('x');")
            .await
            .unwrap();
        for _ in 0..2 {
            validate_pending_metrics(&orch, &boot(CONTAINING), &Graph)
                .await
                .unwrap();
        }
        let messages = owner_messages(&db).await;
        assert_eq!(messages.len(), 2, "{messages:?}");
        let missing = messages
            .iter()
            .find(|m| m.contains("`later.count`"))
            .unwrap();
        assert!(missing.contains("no such table"), "{missing}");
        let shape = messages
            .iter()
            .find(|m| m.contains("`shapes.label`"))
            .unwrap();
        assert!(shape.contains("a trial read failed"), "{shape}");
        for name in ["later.count", "shapes.label"] {
            assert_eq!(validation(&db, name).await, ("failed".into(), None));
        }
        assert!(admit(&db, now_ms() + 30 * 86_400_000)
            .await
            .unwrap()
            .started
            .is_empty());
        assert!(readings(&db).await.is_empty());
        let page = read(&orch, "cairn://p/p/metrics/later.count").await;
        assert!(
            page.contains("**invalid** on a build containing p/7"),
            "{page}"
        );
    }
}
