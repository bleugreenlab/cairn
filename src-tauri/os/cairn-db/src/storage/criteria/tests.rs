use super::*;
use crate::storage::metrics::{
    at_revision_conn, window_conn, REVISION_AGGREGATE, WINDOW_AGGREGATE,
};
use crate::storage::{migrated_test_db, query_plan, LocalDb};

const NOW: i64 = 1_800_000_000_000;
const REV_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const REV_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

async fn seeded(name: &str) -> LocalDb {
    let db = migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
         INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','w','P','prj','/tmp/p',1,1);
         INSERT INTO threads (id,project_id,name,status,attention,created_at,updated_at)
             VALUES ('t','p','harness','active','none',1,1);
         INSERT INTO issues (id,project_id,number,title,created_at,updated_at)
             VALUES ('i','p',1,'one',1,1);
         INSERT INTO metrics (id,project_id,name,owner_thread_id,owner_name,source_kind,
             created_by,created_at_ms,updated_at_ms)
             VALUES (7,'p','harness.refused','t','harness','push','agent',1,1);",
    )
    .await
    .unwrap();
    db
}

async fn reading(
    db: &LocalDb,
    status: &str,
    at: i64,
    value: Option<f64>,
    n: Option<i64>,
    generation: i64,
    revision: Option<&str>,
) {
    let error = (status == "failed").then_some("boom");
    db.execute(
        "INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,started_at_ms,value,n,revision,error) \
         VALUES (7,?1,?2,?3,?3,?3,?4,?5,?6,?7)",
        (generation, status, at, value, n, revision, error),
    )
    .await
    .unwrap();
}

fn spec() -> CriterionSpec {
    CriterionSpec {
        comparison: AlertOp::Le,
        threshold: 0.0,
        within_seconds: 14 * 86_400,
        starts: Starts::Live,
        min_n: None,
        confidence: Some(0.8),
    }
}

fn new_criterion() -> NewCriterion {
    NewCriterion {
        project_id: "p".into(),
        issue_id: "i".into(),
        metric_name: "harness.refused".into(),
        metric_id: Some(7),
        recipient_thread_id: Some("t".into()),
        created_by: r#"{"kind":"user"}"#.into(),
        filed_recipe: None,
        filed_model: None,
        filed_effort: None,
        spec: spec(),
        state: CriterionState::Open,
        reason: None,
        baseline: None,
    }
}

async fn write<T: Send + 'static>(
    db: &LocalDb,
    f: impl for<'c> Fn(
            &'c TrackedConnection,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<T>> + Send + 'c>>
        + Send
        + Sync
        + 'static,
) -> T {
    db.write(move |conn| f(conn)).await.unwrap()
}

#[tokio::test]
async fn a_window_counts_evidence_failures_and_generations_and_skips_running() {
    let db = seeded("criteria-window.db").await;
    reading(&db, "ok", NOW, Some(4.0), None, 1, None).await;
    reading(&db, "ok", NOW + 1, Some(2.0), Some(3), 1, None).await;
    // n = 0 is measured and empty: never evidence.
    reading(&db, "ok", NOW + 2, Some(100.0), Some(0), 1, None).await;
    reading(&db, "failed", NOW + 3, None, None, 2, None).await;
    db.execute(
        "INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,started_at_ms) \
         VALUES (7,9,'running',?1,?1,?1)",
        (NOW + 4,),
    )
    .await
    .unwrap();
    // Outside the window on either side.
    reading(&db, "ok", NOW - 1, Some(50.0), None, 1, None).await;
    reading(&db, "ok", NOW + 10, Some(50.0), None, 1, None).await;

    let window = write(&db, |conn| {
        Box::pin(window_conn(conn, 7, NOW, NOW + 10, None))
    })
    .await;
    assert_eq!(window.evidence, 2);
    assert_eq!(window.mean, Some(3.0));
    assert_eq!(window.failed, 1);
    assert_eq!(
        (window.min_generation, window.max_generation),
        (Some(1), Some(2))
    );

    // min_n raises the floor: the n = 3 reading no longer counts.
    let floored = write(&db, |conn| {
        Box::pin(window_conn(conn, 7, NOW, NOW + 10, Some(5)))
    })
    .await;
    assert_eq!((floored.evidence, floored.mean), (1, Some(4.0)));

    let empty = write(&db, |conn| {
        Box::pin(window_conn(conn, 7, NOW + 20, NOW + 30, None))
    })
    .await;
    assert_eq!(empty, WindowAggregate::default());
}

#[tokio::test]
async fn a_revision_aggregate_reads_only_that_revision() {
    let db = seeded("criteria-revision.db").await;
    reading(&db, "ok", NOW, Some(10.0), Some(4), 1, Some(REV_A)).await;
    reading(&db, "ok", NOW + 1, Some(20.0), Some(4), 1, Some(REV_A)).await;
    reading(&db, "ok", NOW + 2, Some(99.0), Some(4), 1, Some(REV_B)).await;
    let at_a = write(&db, |conn| Box::pin(at_revision_conn(conn, 7, REV_A, None))).await;
    assert_eq!((at_a.evidence, at_a.mean), (2, Some(15.0)));
    let floored = write(&db, |conn| {
        Box::pin(at_revision_conn(conn, 7, REV_A, Some(5)))
    })
    .await;
    assert_eq!(floored.evidence, 0);
    assert_eq!(floored.mean, None);
}

#[tokio::test]
async fn a_criterion_moves_once_and_keeps_what_was_first_filed() {
    let db = seeded("criteria-moves.db").await;
    let id = write(&db, |conn| {
        Box::pin(async move { insert_conn(conn, &new_criterion(), NOW).await })
    })
    .await;
    let mut criterion = write(&db, move |conn| {
        Box::pin(async move { criterion_conn(conn, id).await })
    })
    .await
    .unwrap();
    assert_eq!(criterion.state, CriterionState::Open);
    assert_eq!(criterion.first_threshold, 0.0);

    criterion.spec.threshold = 5.0;
    let edited = criterion.clone();
    assert!(
        write(&db, move |conn| {
            let edited = edited.clone();
            Box::pin(async move { save_edit_conn(conn, &edited, NOW + 1).await })
        })
        .await
    );
    let after = write(&db, move |conn| {
        Box::pin(async move { criterion_conn(conn, id).await })
    })
    .await
    .unwrap();
    assert_eq!(
        (
            after.spec.threshold,
            after.first_threshold,
            after.edit_count
        ),
        (5.0, 0.0, 1)
    );
    assert!(after.moved_since_filing());

    // Only one live criterion per metric on an issue.
    let duplicate = db
        .write(|conn| Box::pin(async move { insert_conn(conn, &new_criterion(), NOW).await }))
        .await;
    assert!(
        duplicate.is_err(),
        "a second live criterion on the metric was stored"
    );

    let frozen = Frozen {
        freeze: Freeze {
            frozen_at_ms: NOW + 5,
            start_kind: Some(StartKind::Merge),
            ..Freeze::default()
        },
        state: CriterionState::Judging,
        reason: None,
        metric_id: Some(7),
        baseline: None,
        start_at_ms: Some(NOW + 5),
        deadline_at_ms: Some(NOW + 100),
        metric_generation: Some(1),
    };
    let first = frozen.clone();
    assert!(
        write(&db, move |conn| {
            let first = first.clone();
            Box::pin(async move { freeze_conn(conn, id, &first).await })
        })
        .await
    );
    assert!(
        !write(&db, move |conn| {
            let again = frozen.clone();
            Box::pin(async move { freeze_conn(conn, id, &again).await })
        })
        .await,
        "a criterion froze twice"
    );
    // Frozen, it is no longer editable or withdrawable.
    assert!(
        !write(&db, move |conn| Box::pin(async move {
            withdraw_conn(conn, id, "late", NOW + 6).await
        }))
        .await
    );

    let verdict = Verdict {
        state: CriterionState::Met,
        judged: Some(WindowAggregate {
            evidence: 3,
            mean: Some(0.0),
            failed: 0,
            min_generation: Some(1),
            max_generation: Some(1),
        }),
        reason: None,
        baseline: None,
        at_ms: NOW + 200,
    };
    let once = verdict.clone();
    assert!(
        write(&db, move |conn| {
            let once = once.clone();
            Box::pin(async move { verdict_conn(conn, id, &once).await })
        })
        .await
    );
    assert!(
        !write(&db, move |conn| {
            let twice = Verdict {
                state: CriterionState::Missed,
                ..verdict.clone()
            };
            Box::pin(async move { verdict_conn(conn, id, &twice).await })
        })
        .await,
        "a criterion was judged twice"
    );
    let judged = write(&db, move |conn| {
        Box::pin(async move { criterion_conn(conn, id).await })
    })
    .await
    .unwrap();
    assert_eq!(
        (judged.state, judged.judged_readings),
        (CriterionState::Met, Some(3))
    );
}

#[tokio::test]
async fn metric_predictions_page_stored_criteria_by_project_and_name() {
    let db = seeded("criteria-reverse.db").await;
    db.execute_script(
        "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('q','w','Q','other','/tmp/q',1,1);
         INSERT INTO issues (id,project_id,number,title,created_at,updated_at) VALUES
             ('merge','p',2,'Merge verdict',1,1),
             ('live','p',3,'Live verdict',1,1),
             ('revision','p',4,'Revision verdict',1,1),
             ('waiting','p',5,'Waiting for start',1,1),
             ('foreign','q',1,'Foreign prediction',1,1);
         INSERT INTO issue_criteria
             (id,project_id,issue_id,metric_name,metric_id,created_by,created_at_ms,updated_at_ms,
              comparison,threshold,within_seconds,starts,first_comparison,first_threshold,
              first_within_seconds,state)
         VALUES
             (1,'p','i','harness.refused',NULL,'agent',11,11,'<=',1,3600,'live','<=',1,3600,'pending_baseline'),
             (2,'p','merge','harness.refused',7,'agent',12,12,'<=',1,3600,'merge','<=',1,3600,'met'),
             (3,'p','live','harness.refused',7,'agent',12,12,'<=',1,3600,'live','<=',1,3600,'missed'),
             (4,'p','revision','harness.refused',7,'agent',12,12,'<=',1,3600,'revision','<',0,7200,'insufficient'),
             (5,'p','waiting','harness.refused',NULL,'agent',10,10,'<=',1,3600,'live','<=',1,3600,'awaiting_start'),
             (6,'q','foreign','harness.refused',NULL,'agent',12,12,'<=',1,3600,'live','<=',1,3600,'open'),
             (7,'p','i','harness.other',NULL,'agent',12,12,'<=',1,3600,'live','<=',1,3600,'open');
         UPDATE issue_criteria SET frozen_at_ms = 20, merge_commit = 'head', base_commit = 'base',
             deadline_at_ms = 22 WHERE id BETWEEN 2 AND 5;
         UPDATE issue_criteria SET start_kind = 'merge', start_at_ms = 20 WHERE id = 2;
         UPDATE issue_criteria SET start_kind = 'runner_boot', start_at_ms = 21 WHERE id = 3;
         UPDATE issue_criteria SET start_kind = 'revision', reason = 'no readings',
             verdict_at_ms = 23, judged_readings = 0, judged_failed = 2, edit_count = 1,
             baseline_from_ms = 1, baseline_to_ms = 20, baseline_at_ms = 21,
             baseline_value = 2, baseline_readings = 3, baseline_failed = 1 WHERE id = 4;",
    )
    .await
    .unwrap();

    write(&db, |conn| {
        Box::pin(async move {
            let mut before = None;
            let mut found = Vec::new();
            loop {
                let page = metric_criteria_conn(conn, "p", "harness.refused", before, 2).await?;
                assert!(page.len() <= 2);
                let Some(last) = page.last() else { break };
                before = Some((last.criterion.created_at_ms, last.criterion.id));
                for row in page {
                    assert_eq!(
                        Some(&row.criterion),
                        criterion_conn(conn, row.criterion.id).await?.as_ref()
                    );
                    found.push(row);
                }
                assert!(found.len() <= 5, "paging repeated or admitted foreign rows");
            }
            assert_eq!(
                found
                    .iter()
                    .map(|row| (
                        row.criterion.id,
                        row.issue_number,
                        row.issue_title.as_str(),
                        row.criterion.state
                    ))
                    .collect::<Vec<_>>(),
                vec![
                    (4, 4, "Revision verdict", CriterionState::Insufficient),
                    (3, 3, "Live verdict", CriterionState::Missed),
                    (2, 2, "Merge verdict", CriterionState::Met),
                    (1, 1, "one", CriterionState::PendingBaseline),
                    (5, 5, "Waiting for start", CriterionState::AwaitingStart),
                ]
            );
            let revision = &found[0].criterion;
            assert!(revision.moved_since_filing());
            assert_eq!(revision.start_at_ms, None);
            assert_eq!(
                revision.freeze.as_ref().unwrap().start_kind,
                Some(StartKind::Revision)
            );
            assert_eq!(found[3].criterion.metric_id, None);
            assert_eq!(found[4].criterion.start_at_ms, None);
            Ok(())
        })
    })
    .await;
}

async fn assert_plan(db: &LocalDb, sql: &str, binds: usize, index: &str) {
    let binds = (0..binds).map(|_| Value::Integer(1)).collect();
    let plan = query_plan(db, sql, binds).await;
    assert!(plan.contains(index), "{sql}\nwants {index}:\n{plan}");
    assert!(!plan.contains("SORTER"), "{sql} sorts:\n{plan}");
    for table in ["issue_criteria", "metric_readings"] {
        assert!(
            !plan
                .lines()
                .any(|line| line.trim() == format!("SCAN {table}")),
            "{sql} scans {table}:\n{plan}"
        );
    }
}

fn select(filter: &str) -> String {
    format!("SELECT {CRITERION_COLUMNS} FROM issue_criteria {filter}")
}

/// The criteria table is narrow, so the wide-row audit cannot see a scan of
/// it: each statement pins its index here.
#[tokio::test]
async fn every_criterion_statement_seeks_its_index() {
    let db = seeded("criteria-plans.db").await;
    assert_plan(
        &db,
        &select(ISSUE_CRITERIA),
        1,
        "idx_issue_criteria_issue_metric",
    )
    .await;
    assert_plan(
        &db,
        &select(ISSUE_METRIC),
        2,
        "idx_issue_criteria_issue_metric",
    )
    .await;
    assert_plan(&db, &select(DUE), 2, "idx_issue_criteria_due").await;
    assert_plan(&db, NEXT_DUE, 0, "idx_issue_criteria_due").await;
    assert_plan(&db, &select(AWAITING_BOOT), 0, "idx_issue_criteria_due").await;
    assert_plan(&db, &select(PENDING_START), 0, "idx_issue_criteria_due").await;
    assert_plan(&db, &select(WAITING), 2, "idx_issue_criteria_waiting").await;
    assert_plan(&db, WINDOW_AGGREGATE, 4, "idx_metric_readings_metric_at").await;
    assert_plan(
        &db,
        REVISION_AGGREGATE,
        3,
        "idx_metric_readings_metric_revision",
    )
    .await;
}

/// Witnesses that the assertions above can fail: without its index each of
/// the scheduler's due selection and a reading's capture lookup scans the
/// table, and the issue read loses its order.
#[tokio::test]
async fn the_criterion_statements_scan_without_their_indexes() {
    let db = seeded("criteria-plans-dropped.db").await;
    db.execute_batch(
        "DROP INDEX idx_issue_criteria_due; DROP INDEX idx_issue_criteria_waiting; \
         DROP INDEX idx_issue_criteria_issue_metric;",
    )
    .await
    .unwrap();
    let read = query_plan(&db, &select(ISSUE_CRITERIA), vec![Value::Integer(1)]).await;
    assert!(!read.contains("idx_issue_criteria_issue_metric"), "{read}");
    assert!(
        read.contains("SORTER") || read.contains("SCAN issue_criteria"),
        "{read}"
    );
    for (sql, binds, index) in [
        (select(DUE), 2, "idx_issue_criteria_due"),
        (select(WAITING), 2, "idx_issue_criteria_waiting"),
    ] {
        let plan = query_plan(&db, &sql, (0..binds).map(|_| Value::Integer(1)).collect()).await;
        assert!(!plan.contains(index), "{plan}");
        assert!(plan.contains("SCAN issue_criteria"), "{sql}:\n{plan}");
    }
}
