use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::storage::{migrated_test_db, LocalDb, RowExt};
use cairn_db::turso::params;

use super::{make_open_child_live, thread_fixture, DONE_CHILD, NOW, OPEN_CHILD};
use crate::thread_seed::children::load::{
    child_activity_sql, load_children, thread_rows, CHILDREN_SQL, CHILD_ACTIVITY_SQL,
    CHILD_CHECKS_SQL, CHILD_NODES_SQL, CHILD_PRS_SQL, CHILD_QUESTIONS_SQL,
};
use crate::thread_seed::children::render_children;

const CENSUS_STATEMENTS: [(&str, &str); 6] = [
    ("children", CHILDREN_SQL),
    ("nodes", CHILD_NODES_SQL),
    ("prs", CHILD_PRS_SQL),
    ("questions", CHILD_QUESTIONS_SQL),
    ("checks", CHILD_CHECKS_SQL),
    ("activity", CHILD_ACTIVITY_SQL),
];

async fn census_plan(db: &LocalDb, sql: &str) -> Vec<String> {
    cairn_core_base::storage::query_plan(db, sql, vec![cairn_db::turso::Value::Text("x".into())])
        .await
        .lines()
        .map(str::to_string)
        .collect()
}

#[tokio::test]
async fn census_statements_seek_from_the_threads_children() {
    let db = migrated_test_db("thread-census-plan.db").await;
    for (label, sql) in CENSUS_STATEMENTS {
        let plan = census_plan(&db, sql).await;
        assert!(
            !plan.iter().any(|step| step.starts_with("SCAN")),
            "{label}: no table or index is scanned: {plan:#?}"
        );
        assert_eq!(
            plan.first().map(String::as_str),
            Some("SEARCH child USING INDEX idx_issues_parent_thread_id (parent_thread_id=?)"),
            "{label}: the drive starts from the thread's children: {plan:#?}"
        );
    }

    let checks = census_plan(&db, CHILD_CHECKS_SQL).await;
    assert!(
        checks.iter().any(|step| step
            .starts_with("SEARCH o USING COVERING INDEX idx_check_result_observations_job")),
        "checks: verdicts come from the covering job index, never an observation row: {checks:#?}"
    );
    let activity = census_plan(&db, CHILD_ACTIVITY_SQL).await;
    assert!(
        activity
            .iter()
            .any(|step| step.contains("idx_events_run_sequence (run_id=?)")),
        "activity: each run's newest event is one seek of its sequence: {activity:#?}"
    );
    assert!(
        !activity
            .iter()
            .any(|step| cairn_core_base::storage::plan_has_sort(step)),
        "activity: ordering down to the newest event needs no sort: {activity:#?}"
    );
    let nodes = census_plan(&db, CHILD_NODES_SQL).await;
    assert!(
        !nodes
            .iter()
            .any(|step| step.contains("sqlite_autoindex_executions_1")),
        "nodes: an execution's seq is read from an index, never its snapshot-carrying row: {nodes:#?}"
    );
}

#[tokio::test]
async fn last_activity_is_the_newest_event_of_any_of_a_childs_runs() {
    let db = thread_fixture("thread-seed-last-activity.db").await;
    make_open_child_live(&db).await;
    db.execute_script(
        "INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-early','job-open-build','i-open','exited',1,1);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-early-1','run-early',1,9000,'assistant','{}',9000);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-early-2','run-early',2,9500,'assistant','{}',9500);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-late','job-open-review','i-open','running',2,2);
             INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-late-1','run-late',1,9200,'assistant','{}',9200);",
    )
    .await
    .unwrap();

    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let child = children
        .iter()
        .find(|child| child.uri == OPEN_CHILD)
        .unwrap();
    assert_eq!(child.last_activity_at, Some(9500));
}

#[tokio::test]
async fn an_archived_child_run_keeps_its_activity_time() {
    use cairn_core_base::storage::history_pack::testing::{
        archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
    };

    let db = migrated_test_db("thread-seed-archived-activity.db").await;
    seed_fixture_execution(&db, "thread-seed-archived-activity").await;
    resolve_fixture_issue(&db, 1).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('th', 'p', 'general', 1, 1);
             UPDATE issues SET parent_thread_id = 'th' WHERE id = 'issue-1';
             UPDATE runs SET issue_id = 'issue-1';",
    )
    .await
    .unwrap();
    let reopened_activity = |status: &'static str| {
        let db = &db;
        async move {
            db.execute(
                "UPDATE issues SET status = ?1 WHERE id = 'issue-1'",
                params![status],
            )
            .await
            .unwrap();
            let mut rows = thread_rows(db, child_activity_sql(db), "th", |row| {
                Ok(Some((row.text(0)?, row.opt_i64(1)?)))
            })
            .await
            .unwrap();
            rows.sort();
            rows
        }
    };

    let before = reopened_activity("active").await;
    assert_eq!(
        before,
        vec![
            ("issue-1".to_string(), Some(13)),
            ("issue-1".to_string(), Some(20)),
        ]
    );
    reopened_activity("merged").await;
    publish_for_test(&db, "exec-1").await;
    archive_for_test(&db).await;
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM events", ())
            .await
            .unwrap(),
        Some(0),
        "the real evictor drained the child's events"
    );
    assert_eq!(reopened_activity("active").await, before);
}

#[tokio::test]
async fn no_facet_statement_reads_a_resolved_child() {
    let db = thread_fixture("thread-seed-resolved-facets.db").await;
    make_open_child_live(&db).await;
    const FACETS: [(&str, &str); 5] = [
        ("nodes", CHILD_NODES_SQL),
        ("prs", CHILD_PRS_SQL),
        ("questions", CHILD_QUESTIONS_SQL),
        ("checks", CHILD_CHECKS_SQL),
        ("activity", CHILD_ACTIVITY_SQL),
    ];
    for (label, sql) in FACETS {
        let live = thread_rows(&db, sql, &db.thread_id, |_| Ok(Some(())))
            .await
            .unwrap();
        assert!(!live.is_empty(), "{label}: reads a live child");
    }
    for status in ["merged", "closed"] {
        db.execute(
            "UPDATE issues SET status = ?1 WHERE id = 'i-open'",
            params![status],
        )
        .await
        .unwrap();
        for (label, sql) in FACETS {
            let resolved = thread_rows(&db, sql, &db.thread_id, |_| Ok(Some(())))
                .await
                .unwrap();
            assert!(resolved.is_empty(), "{label}: skips a {status} child");
        }
    }
    db.execute(
        "UPDATE issues SET status = 'failed' WHERE id = 'i-open'",
        (),
    )
    .await
    .unwrap();
    for (label, sql) in FACETS {
        let failed = thread_rows(&db, sql, &db.thread_id, |_| Ok(Some(())))
            .await
            .unwrap();
        assert!(
            !failed.is_empty(),
            "{label}: a failed child can be live again through a held rerun"
        );
    }
}

#[tokio::test]
async fn resolved_children_are_listed_by_when_they_resolved() {
    let db = thread_fixture("thread-seed-resolved-order.db").await;
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id, merged_at)
               VALUES ('i-merged','p',30,'Merged','merged','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'),500);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id, closed_at, completed_at)
               VALUES ('i-closed','p',31,'Closed','closed','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'),900,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id, completed_at)
               VALUES ('i-failed','p',32,'Failed','failed','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'),700);",
    )
    .await
    .unwrap();

    let children = load_children(&db, Some(&db.thread_id), &WorkObserver::nothing())
        .await
        .unwrap();
    let rendered = render_children(&children, NOW);
    let at = |uri: &str| {
        rendered
            .find(uri)
            .unwrap_or_else(|| panic!("{uri} is listed: {rendered}"))
    };
    assert!(
        at("cairn://p/prj/31`") < at("cairn://p/prj/32`"),
        "{rendered}"
    );
    assert!(
        at("cairn://p/prj/32`") < at("cairn://p/prj/30`"),
        "{rendered}"
    );
    assert!(at("cairn://p/prj/30`") < at(DONE_CHILD), "{rendered}");
}

#[tokio::test]
async fn a_job_outside_any_thread_has_an_empty_census() {
    let db = thread_fixture("thread-seed-no-thread.db").await;
    assert!(load_children(&db, None, &WorkObserver::nothing())
        .await
        .unwrap()
        .is_empty());
}
