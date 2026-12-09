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
        Arc::new(cairn_resources::ResourcesHost),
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

/// A thread's service pushes as its owning thread by stable id: after the
/// owner is renamed and another thread takes its old name, the service can
/// push only to its own thread's metric, never to the new namesake's.
#[tokio::test]
async fn a_services_push_follows_its_owner_by_id_not_by_name() {
    use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode};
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
    use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode};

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
