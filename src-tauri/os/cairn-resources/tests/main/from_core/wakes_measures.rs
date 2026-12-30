use cairn_attention::wakes::measures::*;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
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

async fn fixture(name: &str) -> (Arc<DbState>, String) {
    let local = cairn_core_base::storage::migrated_test_db(name).await;
    local
        .execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp',1,1);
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

async fn file(db: &LocalDb, sql: &str, issue: Option<&str>) -> WakeMeasure {
    file_as(db, sql, issue, MeasureValidation::Validated).await
}

async fn file_as(
    db: &LocalDb,
    sql: &str,
    issue: Option<&str>,
    validation: MeasureValidation,
) -> WakeMeasure {
    let now = chrono::Utc::now().timestamp();
    create_wake_measure(
        db,
        "thread",
        MeasureSpec {
            due_at: parse_due(None, Some("1s"), now).unwrap(),
            source: APP_DB_SOURCE.to_string(),
            sql: sql.to_string(),
            reason: "adoption of samples".to_string(),
            issue_uri: issue.map(str::to_string),
            validation,
        },
        "agent",
    )
    .await
    .unwrap()
}

async fn delivered(db: &LocalDb, job_id: &str) -> Vec<String> {
    let pushes = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient = ?1 AND key LIKE 'measure:%'",
            (job_id.to_string(),),
        )
        .await
        .unwrap()
        .unwrap_or(0);
    let ids = db
        .query_all(
            "SELECT message_id FROM message_recipients WHERE recipient_job_id = ?1",
            (job_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(pushes as usize, ids.len(), "one message per push");
    let mut contents = Vec::new();
    for id in ids {
        let message = cairn_core_base::messages::get_message_by_id_async(db, &id)
            .await
            .unwrap()
            .unwrap();
        contents.push(message.content);
    }
    contents
}

async fn comments(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT content FROM comments WHERE issue_id = 'issue-7'",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn due_measures_deliver_rows_or_their_error_and_fire_once() {
    let (db, job_id) = fixture("measure-fire.db").await;
    let (measure, broken) = {
        let before_restart = orchestrator_over(db.clone());
        (
            file(
                &before_restart.db.local,
                "SELECT label FROM samples ORDER BY id",
                Some("cairn://p/p/7"),
            )
            .await,
            file(&before_restart.db.local, "SELECT id FROM retired", None).await,
        )
    };
    db.local.execute("DROP TABLE retired", ()).await.unwrap();
    let orch = orchestrator_over(db.clone());
    let first_due = measure.due_at.min(broken.due_at);
    let last_due = measure.due_at.max(broken.due_at);
    assert_eq!(
        next_measure_due(&orch.db.local).await.unwrap(),
        Some(first_due)
    );
    assert!(!fire_due_measures(
        &cairn_core::attention_host::measurements(&orch),
        first_due - 1
    )
    .await
    .unwrap());
    assert!(
        delivered(&db.local, &job_id).await.is_empty(),
        "not due yet"
    );

    for _ in 0..2 {
        assert!(
            !fire_due_measures(&cairn_core::attention_host::measurements(&orch), last_due)
                .await
                .unwrap()
        );
    }
    let pushes = delivered(&db.local, &job_id).await;
    assert_eq!(pushes.len(), 2, "{pushes:?}");
    let push = pushes
        .iter()
        .find(|push| push.contains("FROM samples"))
        .unwrap();
    for expected in [
        "adoption of samples",
        "SELECT label FROM samples ORDER BY id",
        "alpha\nbeta",
        "Re-run: read `cairn://db?sql=",
        "Recorded as a comment on cairn://p/p/7.",
    ] {
        assert!(push.contains(expected), "{expected:?} in {push}");
    }
    let comments = comments(&db.local).await;
    assert_eq!(comments.len(), 1, "{comments:?}");
    assert!(comments[0].contains("alpha\nbeta"), "{}", comments[0]);

    let failed = pushes
        .iter()
        .find(|push| push.contains("FROM retired"))
        .unwrap();
    assert!(failed.contains("The query failed"), "{failed}");
    assert!(failed.contains("no such table"), "{failed}");

    let outcomes: Vec<_> = list_wake_measures(&db.local, "thread")
        .await
        .unwrap()
        .into_iter()
        .map(|listed| (listed.id, listed.state, listed.outcome))
        .collect();
    for (id, outcome) in [(&measure.id, "rows"), (&broken.id, "error")] {
        assert!(
            outcomes.contains(&(id.clone(), "fired".into(), Some(outcome.into()))),
            "{outcomes:?}"
        );
    }
    assert_eq!(next_measure_due(&db.local).await.unwrap(), None);
}

#[tokio::test]
async fn a_team_measure_cannot_read_installation_database_rows() {
    let (db, job_id) = fixture("team-measure.db").await;
    db.local
        .execute("UPDATE projects SET workspace_id = 'w' WHERE id = 'p'", ())
        .await
        .unwrap();
    let measure = file(&db.local, "SELECT label FROM samples", None).await;
    let orch = orchestrator_over(db.clone());
    fire_due_measures(
        &cairn_core::attention_host::measurements(&orch),
        measure.due_at,
    )
    .await
    .unwrap();

    let pushes = delivered(&db.local, &job_id).await;
    let [report] = pushes.as_slice() else {
        panic!("expected one measurement report, got {pushes:?}");
    };
    assert!(report.contains("installation operator"), "{report}");
    assert!(!report.contains("alpha"), "{report}");
}

#[tokio::test]
async fn a_due_unvalidated_measure_runs_and_delivers_its_rows_or_error() {
    let (db, job_id) = fixture("measure-unvalidated-fire.db").await;
    db.local
        .execute_script(format!(
            "UPDATE issues SET status = 'merged' WHERE id = 'issue-7';
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at, merged_commit)
               VALUES ('mr', '{job_id}', 'p', 'issue-7', 'Judged change', 'agent/b', 'main',
                       'merged', 1, 5, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');"
        ))
        .await
        .unwrap();
    let orch = orchestrator_over(db.clone());
    let arrived = file_as(
        &db.local,
        "SELECT label, done_at FROM samples ORDER BY id",
        Some("cairn://p/p/7"),
        MeasureValidation::Pending,
    )
    .await;
    let absent = file_as(
        &db.local,
        "SELECT id FROM not_yet_deployed",
        Some("cairn://p/p/7"),
        MeasureValidation::Pending,
    )
    .await;
    db.local
        .execute("ALTER TABLE samples ADD COLUMN done_at INTEGER", ())
        .await
        .unwrap();

    fire_due_measures(
        &cairn_core::attention_host::measurements(&orch),
        arrived.due_at.max(absent.due_at),
    )
    .await
    .unwrap();
    let pushes = delivered(&db.local, &job_id).await;
    assert_eq!(pushes.len(), 2, "{pushes:?}");
    let rows = pushes.iter().find(|p| p.contains("done_at")).unwrap();
    assert!(rows.contains("alpha"), "{rows}");
    let error = pushes
        .iter()
        .find(|p| p.contains("not_yet_deployed"))
        .unwrap();
    assert!(error.contains("The query failed"), "{error}");

    let outcomes: Vec<_> = list_wake_measures(&db.local, "thread")
        .await
        .unwrap()
        .into_iter()
        .map(|listed| (listed.id, listed.outcome))
        .collect();
    assert!(
        outcomes.contains(&(arrived.id, Some("rows".into()))),
        "{outcomes:?}"
    );
    assert!(
        outcomes.contains(&(absent.id, Some("error".into()))),
        "{outcomes:?}"
    );
}
