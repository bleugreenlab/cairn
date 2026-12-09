use super::*;
use crate::storage::{migrated_test_db, query_plan, LocalDb};

const NOW: i64 = 1_800_000_000_000;

fn rule(op: AlertOp, threshold: f64, consecutive: i64) -> AlertRule {
    AlertRule {
        op,
        threshold,
        consecutive,
        recipients: None,
    }
}

/// Feed `readings` of `(value, n)` one minute apart and collect what fired.
fn run(rule: &AlertRule, readings: &[(f64, Option<i64>)]) -> (AlertState, Vec<Transition>) {
    let mut state = AlertState::default();
    let mut fired = Vec::new();
    for (index, (value, n)) in readings.iter().enumerate() {
        let (next, transition) = step(rule, state, *value, *n, NOW + index as i64 * 60_000);
        state = next;
        fired.extend(transition);
    }
    (state, fired)
}

#[test]
fn two_matches_fire_once_and_the_first_miss_recovers_once() {
    let above = rule(AlertOp::Gt, 600.0, 2);
    let (state, fired) = run(
        &above,
        &[
            (700.0, Some(5)),
            (720.0, Some(5)),
            (800.0, Some(5)),
            (900.0, None),
            (540.0, Some(5)),
            (500.0, Some(5)),
        ],
    );
    assert_eq!(fired, [Transition::Onset, Transition::Recovery]);
    assert!(!state.alerting);
    // A single match then a miss never fires a two-reading rule.
    let (_, fired) = run(&above, &[(700.0, None), (100.0, None), (700.0, None)]);
    assert!(fired.is_empty());
}

#[test]
fn an_empty_reading_is_no_evidence_in_either_direction() {
    let above = rule(AlertOp::Gt, 600.0, 2);
    // n = 0 between two matches neither resets the streak nor counts.
    let (state, fired) = run(
        &above,
        &[(700.0, Some(3)), (0.0, Some(0)), (700.0, Some(3))],
    );
    assert_eq!(fired, [Transition::Onset]);
    assert!(state.alerting);
    // n = 0 while alerting does not clear it; the next real miss does.
    let (state, fired) = run(
        &above,
        &[(700.0, None), (700.0, None), (0.0, Some(0)), (0.0, Some(0))],
    );
    assert_eq!(fired, [Transition::Onset]);
    assert!(state.alerting);
}

#[test]
fn a_backfilled_reading_is_kept_out_of_the_alert() {
    let above = rule(AlertOp::Gt, 600.0, 1);
    let (state, transition) = step(&above, AlertState::default(), 700.0, None, NOW);
    assert_eq!(transition, Some(Transition::Onset));
    // Observed an hour earlier: history, not evidence.
    let (later, transition) = step(&above, state, 100.0, None, NOW - 3_600_000);
    assert_eq!((later, transition), (state, None));
    // Observed at the same instant counts (ties go by acceptance order).
    let (_, transition) = step(&above, state, 100.0, None, NOW);
    assert_eq!(transition, Some(Transition::Recovery));
}

#[test]
fn every_operator_and_name_rule() {
    assert!(AlertOp::Le.holds(5.0, 5.0) && !AlertOp::Lt.holds(5.0, 5.0));
    assert!(AlertOp::Ge.holds(5.0, 5.0) && !AlertOp::Gt.holds(5.0, 5.0));
    assert!(AlertOp::Eq.holds(5.0, 5.0) && !AlertOp::Eq.holds(5.1, 5.0));
    for good in ["execution.queue-wait-p95", "a", "x1.y-2.z"] {
        assert_eq!(metric_name_refusal(good), None, "{good}");
    }
    for bad in [
        "",
        "Upper",
        "a..b",
        ".a",
        "a-",
        "a_b",
        "a/b",
        &"a".repeat(129),
    ] {
        assert!(metric_name_refusal(bad).is_some(), "{bad}");
    }
    let long = "é".repeat(400);
    let cut = bounded_error(&long);
    assert!(cut.len() <= MAX_ERROR_BYTES && cut.ends_with('…'));
}

async fn seeded(name: &str) -> LocalDb {
    let db = migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
         INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','w','P','prj','/tmp/p',1,1);
         INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('q','w','Q','other','/tmp/q',1,1);
         INSERT INTO threads (id,project_id,name,status,attention,created_at,updated_at)
             VALUES ('t-exec','p','execution','active','none',1,1);
         INSERT INTO threads (id,project_id,name,status,attention,created_at,updated_at)
             VALUES ('t-other','p','storage','active','none',1,1);",
    )
    .await
    .unwrap();
    db
}

fn new_metric(name: &str, source: SourceKind) -> NewMetric {
    NewMetric {
        project_id: "p".into(),
        name: name.into(),
        owner_thread_id: "t-exec".into(),
        owner_name: "execution".into(),
        source,
        sql: (source == SourceKind::Sql).then(|| "SELECT 1.0".to_string()),
        cadence_seconds: (source == SourceKind::Sql).then_some(300),
        unit: Some("seconds".into()),
        description: None,
        validation_issue_uri: None,
        validation: Validation::Validated,
        alert: Some(rule(AlertOp::Gt, 600.0, 2)),
        created_by: "agent".into(),
    }
}

async fn insert(db: &LocalDb, new: NewMetric) -> Result<i64, String> {
    db.exclusive(move |conn| {
        let new = new.clone();
        Box::pin(async move { insert_metric_conn(conn, &new, NOW).await })
    })
    .await
    .unwrap()
}

async fn metric(db: &LocalDb, id: i64) -> Metric {
    db.read(move |conn| Box::pin(async move { metric_by_id_conn(conn, id).await }))
        .await
        .unwrap()
        .unwrap()
}

async fn begin(db: &LocalDb, id: i64, at: i64) -> i64 {
    db.exclusive(move |conn| {
        Box::pin(async move {
            let metric = metric_by_id_conn(conn, id).await?.unwrap();
            begin_attempt_conn(conn, &metric, at).await
        })
    })
    .await
    .unwrap()
}

async fn finish(
    db: &LocalDb,
    attempt: i64,
    outcome: Result<(f64, Option<i64>), String>,
    at: i64,
) -> Option<Recorded> {
    db.write(move |conn| {
        let outcome = outcome.clone();
        Box::pin(async move { finish_attempt_conn(conn, attempt, &outcome, at).await })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn an_attempt_finishes_once_and_late_or_fenced_results_commit_nothing() {
    let db = seeded("metrics-lifecycle.db").await;
    let id = insert(&db, new_metric("execution.queue-wait-p95", SourceKind::Sql))
        .await
        .unwrap();
    assert_eq!(
        metric(&db, id).await.next_due_at_ms,
        Some(NOW),
        "due at once"
    );

    let first = begin(&db, id, NOW).await;
    let held = metric(&db, id).await;
    assert_eq!(held.current_attempt_id, Some(first));
    assert_eq!(held.next_due_at_ms, Some(NOW + ATTEMPT_LEASE_MS));
    let recorded = finish(&db, first, Ok((720.0, Some(9))), NOW + 1_000)
        .await
        .expect("the running attempt finishes");
    assert_eq!(recorded.reading.status, ReadingStatus::Ok);
    assert_eq!(recorded.transition, None, "one match of two");
    assert_eq!(
        recorded.metric.next_due_at_ms,
        Some(NOW + 1_000 + 300_000),
        "a cadence after completion"
    );
    assert!(finish(&db, first, Ok((1.0, None)), NOW + 2_000)
        .await
        .is_none());

    // A failure is recorded, does not count, and leaves the streak alone.
    let failed = begin(&db, id, NOW + 400_000).await;
    let recorded = finish(&db, failed, Err("no such table: x".into()), NOW + 401_000)
        .await
        .unwrap();
    assert_eq!(recorded.reading.status, ReadingStatus::Failed);
    assert_eq!(recorded.metric.alert_state.streak, 1);
    let second = begin(&db, id, NOW + 800_000).await;
    let recorded = finish(&db, second, Ok((730.0, Some(9))), NOW + 801_000)
        .await
        .unwrap();
    assert_eq!(recorded.transition, Some(Transition::Onset));

    // Lease expiry fails the attempt as interrupted; its late result is refused.
    let stranded = begin(&db, id, NOW + 1_200_000).await;
    let expired = db
        .write(|conn| {
            Box::pin(async move {
                // An unexpired claim is left alone.
                assert_eq!(
                    expire_stale_attempts_conn(conn, NOW + 1_200_000 + 1).await?,
                    0
                );
                expire_stale_attempts_conn(conn, NOW + 1_200_000 + ATTEMPT_LEASE_MS + 1).await
            })
        })
        .await
        .unwrap();
    assert_eq!(expired, 1);
    assert!(finish(&db, stranded, Ok((1.0, None)), NOW + 1_400_000)
        .await
        .is_none());
    let after = metric(&db, id).await;
    assert_eq!(after.current_attempt_id, None);
    assert!(
        after.alert_state.alerting,
        "an interruption never moves the alert"
    );

    // A patch fences the running attempt and the worker's result is refused.
    let fenced = begin(&db, id, NOW + 2_000_000).await;
    let held = metric(&db, id).await;
    let changed = db
        .write(move |conn| {
            let held = held.clone();
            Box::pin(async move {
                let change = MetricChange {
                    unit: Some(Some("s".into())),
                    ..MetricChange::default()
                };
                apply_change_conn(conn, &held, &change, NOW + 2_000_500).await
            })
        })
        .await
        .unwrap();
    assert_eq!(
        changed.generation, 1,
        "a unit label changes no reading, so no new generation"
    );
    assert!(
        changed.alert_state.alerting,
        "a unit change keeps the alert"
    );
    let recadenced = db
        .write(move |conn| {
            let changed = changed.clone();
            Box::pin(async move {
                let change = MetricChange {
                    cadence_seconds: Some(changed.cadence_seconds.unwrap_or(300) + 300),
                    ..MetricChange::default()
                };
                apply_change_conn(conn, &changed, &change, NOW + 2_000_600).await
            })
        })
        .await
        .unwrap();
    assert_eq!(
        recadenced.generation, 2,
        "a new cadence changes what is read"
    );
    assert!(finish(&db, fenced, Ok((1.0, None)), NOW + 2_001_000)
        .await
        .is_none());
    let budget = db
        .read(|conn| Box::pin(async move { start_budget_conn(conn, NOW + 2_001_000).await }))
        .await
        .unwrap();
    assert_eq!(budget.running, 0, "no attempt is left running");
}

#[tokio::test]
async fn names_are_unique_and_definitions_are_capped_per_source() {
    let db = seeded("metrics-names.db").await;
    insert(&db, new_metric("a", SourceKind::Push))
        .await
        .unwrap();
    let taken = insert(&db, new_metric("a", SourceKind::Push))
        .await
        .unwrap_err();
    assert!(taken.contains("already an existing metric"), "{taken}");
    for index in 1..MAX_METRICS_PER_SOURCE {
        insert(&db, new_metric(&format!("p{index}"), SourceKind::Push))
            .await
            .unwrap();
    }
    let full = insert(&db, new_metric("one-more", SourceKind::Push))
        .await
        .unwrap_err();
    assert!(full.contains("the most it may hold"), "{full}");
    // The SQL allowance is separate.
    insert(&db, new_metric("s", SourceKind::Sql)).await.unwrap();
}

#[tokio::test]
async fn pushes_are_held_to_their_budgets_and_refused_with_a_retry_time() {
    let db = seeded("metrics-push.db").await;
    let id = insert(&db, new_metric("cloudflare.errors", SourceKind::Push))
        .await
        .unwrap();
    let push = |at_ms: i64, value: f64| {
        let db = &db;
        async move {
            db.exclusive(move |conn| {
                Box::pin(async move {
                    let metric = metric_by_id_conn(conn, id).await?.unwrap();
                    let push = Push {
                        value,
                        n: None,
                        at_ms: None,
                        revision: None,
                    };
                    accept_push_conn(conn, &metric, &push, at_ms).await
                })
            })
            .await
            .unwrap()
        }
    };
    assert!(push(NOW, 700.0).await.is_ok());
    let second = push(NOW + 10_000, 700.0).await.unwrap();
    assert_eq!(second.transition, Some(Transition::Onset));
    let refused = push(NOW + 20_000, 1.0).await.unwrap_err();
    assert!(refused.contains("Retry in 40 s"), "{refused}");
    assert!(
        push(NOW + BUDGET_WINDOW_MS + 1, 1.0).await.is_ok(),
        "the window moved"
    );

    // The project ceiling counts every push metric, retired ones included.
    let mut ids = Vec::new();
    for index in 0..6 {
        ids.push(
            insert(&db, new_metric(&format!("m{index}"), SourceKind::Push))
                .await
                .unwrap(),
        );
    }
    let at = NOW + 10 * BUDGET_WINDOW_MS;
    let mut accepted = 0;
    for metric_id in ids.iter().cycle().take(14) {
        let metric_id = *metric_id;
        let outcome = db
            .exclusive(move |conn| {
                Box::pin(async move {
                    let metric = metric_by_id_conn(conn, metric_id).await?.unwrap();
                    let push = Push {
                        value: 1.0,
                        n: Some(1),
                        at_ms: Some(at - 5_000),
                        revision: None,
                    };
                    accept_push_conn(conn, &metric, &push, at).await
                })
            })
            .await
            .unwrap();
        accepted += usize::from(outcome.is_ok());
    }
    assert_eq!(accepted as i64, MAX_PROJECT_PUSHES_PER_WINDOW);
}

#[tokio::test]
async fn deleting_the_owner_keeps_the_definition_and_its_history() {
    let db = seeded("metrics-owner-delete.db").await;
    let id = insert(&db, new_metric("kept", SourceKind::Push))
        .await
        .unwrap();
    db.execute(
        "INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,value) \
         VALUES (?1,1,'ok',?2,?2,1.0)",
        (id, NOW),
    )
    .await
    .unwrap();
    db.execute("DELETE FROM threads WHERE id = 't-exec'", ())
        .await
        .unwrap();
    let kept = metric(&db, id).await;
    assert_eq!(kept.owner_thread_id, None);
    assert_eq!(kept.owner_name, "execution");
    let readings = db
        .query_opt_i64("SELECT COUNT(*) FROM metric_readings", ())
        .await
        .unwrap();
    assert_eq!(readings, Some(1));
}

#[tokio::test]
async fn the_reading_checks_refuse_impossible_rows() {
    let db = seeded("metrics-checks.db").await;
    let id = insert(&db, new_metric("checked", SourceKind::Push))
        .await
        .unwrap();
    for (status, value, error) in [
        ("ok", "NULL", "NULL"),
        ("ok", "9e999", "NULL"),
        ("ok", "1.0", "'x'"),
        ("failed", "1.0", "'x'"),
        ("failed", "NULL", "NULL"),
        ("running", "NULL", "NULL"),
    ] {
        let inserted = db
            .execute_script(format!(
                "INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,value,error) \
                 VALUES ({id},1,'{status}',1,1,{value},{error})"
            ))
            .await;
        assert!(inserted.is_err(), "{status} {value} {error} was accepted");
    }
}

async fn seed_plan_rows(db: &LocalDb) -> i64 {
    let id = insert(db, new_metric("planned", SourceKind::Sql))
        .await
        .unwrap();
    for index in 0..40 {
        db.execute(
            "INSERT INTO metric_readings (metric_id,generation,status,at_ms,recorded_at_ms,started_at_ms,value,revision) \
             VALUES (?1,1,'ok',?2,?2,?2,1.0,'abc')",
            (id, NOW + index),
        )
        .await
        .unwrap();
    }
    id
}

async fn assert_plan(db: &LocalDb, sql: &str, binds: usize, indexes: &[&str]) {
    let binds = (0..binds).map(|_| Value::Integer(1)).collect();
    let plan = query_plan(db, sql, binds).await;
    for index in indexes {
        assert!(plan.contains(index), "{sql}\nwants {index}:\n{plan}");
    }
    assert!(
        !crate::storage::plan_has_sort(&plan),
        "{sql} sorts:\n{plan}"
    );
    for table in ["metrics", "metric_readings"] {
        assert!(
            !plan
                .lines()
                .any(|line| line.trim() == format!("SCAN {table}")),
            "{sql} scans {table}:\n{plan}"
        );
    }
}

/// The metric tables are narrow, so the production wide-row audit cannot see
/// a scan of them: every statement pins its index here, and none sorts.
#[tokio::test]
async fn every_metric_statement_seeks_its_index() {
    let db = seeded("metrics-plans.db").await;
    seed_plan_rows(&db).await;
    let metrics = |filter: &str| format!("SELECT {METRIC_COLUMNS} FROM metrics {filter}");
    let readings = |filter: &str| format!("SELECT {READING_COLUMNS} FROM metric_readings {filter}");
    assert_plan(&db, &metrics(DUE_METRICS), 2, &["idx_metrics_due"]).await;
    assert_plan(&db, NEXT_DUE, 0, &["idx_metrics_due"]).await;
    assert_plan(
        &db,
        &metrics(METRIC_BY_NAME),
        2,
        &["idx_metrics_project_name"],
    )
    .await;
    assert_plan(&db, COUNT_DEFINITIONS, 2, &["idx_metrics_project_source"]).await;
    assert_plan(&db, OWNER_RUNNING, 2, &["idx_metrics_project_owner"]).await;
    assert_plan(&db, OWNER_FREE_AT, 2, &["idx_metrics_project_owner"]).await;
    assert_plan(&db, RUNNING_COUNT, 0, &["idx_metric_readings_running"]).await;
    assert_plan(&db, STALE_ATTEMPTS, 2, &["idx_metric_readings_running"]).await;
    assert_plan(&db, STARTS_SINCE, 1, &["idx_metric_readings_started"]).await;
    assert_plan(&db, OLDEST_START_SINCE, 1, &["idx_metric_readings_started"]).await;
    assert_plan(
        &db,
        PROJECT_PUSHES_SINCE,
        2,
        &[
            "idx_metrics_project_source",
            "idx_metric_readings_metric_recorded",
        ],
    )
    .await;
    assert_plan(
        &db,
        METRIC_PUSHES_SINCE,
        2,
        &["idx_metric_readings_metric_recorded"],
    )
    .await;
    assert_plan(
        &db,
        OLDEST_PUSH_SINCE,
        2,
        &["idx_metric_readings_metric_recorded"],
    )
    .await;
    assert_plan(
        &db,
        &readings(LATEST_READING),
        1,
        &["idx_metric_readings_metric_at"],
    )
    .await;
    assert_plan(
        &db,
        &readings(LATEST_OK),
        1,
        &["idx_metric_readings_metric_at"],
    )
    .await;
    let history = query_plan(
        &db,
        &readings(HISTORY),
        (0..5).map(|_| Value::Integer(1)).collect(),
    )
    .await;
    assert!(
        history.contains("idx_metric_readings_metric_at (metric_id=? AND at_ms>? AND at_ms<?)")
            || history
                .contains("idx_metric_readings_metric_at (metric_id=? AND at_ms>=? AND at_ms<=?)"),
        "the cursor is a seek, not a post-filter:\n{history}"
    );
    assert!(!crate::storage::plan_has_sort(&history), "{history}");
}

/// A witness that the assertions above can fail: without the due index the
/// scheduler's due query scans and sorts.
#[tokio::test]
async fn the_due_query_scans_without_its_index() {
    let db = seeded("metrics-plans-dropped.db").await;
    db.execute_batch("DROP INDEX idx_metrics_due")
        .await
        .unwrap();
    let plan = query_plan(
        &db,
        &format!("SELECT {METRIC_COLUMNS} FROM metrics {DUE_METRICS}"),
        vec![Value::Integer(1), Value::Integer(1)],
    )
    .await;
    assert!(!plan.contains("idx_metrics_due"), "{plan}");
}

/// The execution thread's acceptance metric (docs/metrics.md): nearest-rank
/// p95 placement queue wait, in seconds, over this project's batches started
/// in the last hour, with the count beside it.
pub(crate) const QUEUE_WAIT_P95_SQL: &str = "SELECT COALESCE((
    SELECT MAX(0, started_ms - received_ms) / 1000.0 AS wait_s
    FROM run_batch_requests
    WHERE project_id = (SELECT id FROM projects WHERE key = 'cairn')
        AND started_ms IS NOT NULL
        AND started_ms >= (unixepoch('now') - 3600) * 1000
        AND started_ms <= unixepoch('now') * 1000
        AND COALESCE(label, '') NOT LIKE 'cairn://mcp/' || '%'
        AND COALESCE(label, '') NOT LIKE 'cairn://models/' || '%'
        AND COALESCE(label, '') NOT LIKE 'cairn://responses/' || '%'
    ORDER BY wait_s
    LIMIT 1 OFFSET (
      SELECT MAX(0, (95 * COUNT(*) + 99) / 100 - 1)
      FROM run_batch_requests
      WHERE project_id = (SELECT id FROM projects WHERE key = 'cairn')
        AND started_ms IS NOT NULL
        AND started_ms >= (unixepoch('now') - 3600) * 1000
        AND started_ms <= unixepoch('now') * 1000
        AND COALESCE(label, '') NOT LIKE 'cairn://mcp/' || '%'
        AND COALESCE(label, '') NOT LIKE 'cairn://models/' || '%'
        AND COALESCE(label, '') NOT LIKE 'cairn://responses/' || '%'
    )
  ), 0.0) AS value,
  (
    SELECT COUNT(*) FROM run_batch_requests
    WHERE project_id = (SELECT id FROM projects WHERE key = 'cairn')
        AND started_ms IS NOT NULL
        AND started_ms >= (unixepoch('now') - 3600) * 1000
        AND started_ms <= unixepoch('now') * 1000
        AND COALESCE(label, '') NOT LIKE 'cairn://mcp/' || '%'
        AND COALESCE(label, '') NOT LIKE 'cairn://models/' || '%'
        AND COALESCE(label, '') NOT LIKE 'cairn://responses/' || '%'
  ) AS n";

async fn p95(db: &LocalDb) -> (Value, Value) {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(QUEUE_WAIT_P95_SQL, ()).await?;
            let row = rows.next().await?.unwrap();
            Ok((row.get_value(0)?, row.get_value(1)?))
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn the_queue_wait_p95_counts_started_placements_in_its_project_and_window() {
    let db = migrated_test_db("metrics-queue-wait.db").await;
    db.execute_script(
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
         INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('pc','w','cairn','cairn','/tmp/c',1,1);
         INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('po','w','other','other','/tmp/o',1,1);",
    )
    .await
    .unwrap();
    let now_ms = chrono::Utc::now().timestamp() * 1_000;
    let mut next = 0;
    let mut batch = |project: &str, started: Option<i64>, wait_ms: i64, label: Option<&str>| {
        next += 1;
        let received = started.map(|at| at - wait_ms).unwrap_or(now_ms - 10_000);
        format!(
            "INSERT INTO run_batch_requests (request_id,job_id,run_id,project_id,received_ms,started_ms,label) \
             VALUES ('r{next}','j','r','{project}',{received},{started},{label});",
            started = started.map_or("NULL".to_string(), |at| at.to_string()),
            label = label.map_or("NULL".to_string(), |label| format!("'{label}'")),
        )
    };
    // Noise that must never count: no start, started before the window or
    // after now, another project, and calls that are not placements (MCP,
    // models, responses) however long they waited.
    let noise = [
        batch("pc", None, 0, None),
        batch("pc", Some(now_ms - 3_700_000), 2_400_000, None),
        batch("pc", Some(now_ms + 120_000), 2_400_000, None),
        batch("po", Some(now_ms - 60_000), 2_400_000, None),
        batch(
            "pc",
            Some(now_ms - 60_000),
            2_400_000,
            Some("cairn://mcp/axon/click"),
        ),
        batch(
            "pc",
            Some(now_ms - 60_000),
            2_400_000,
            Some("cairn://models/complete"),
        ),
        batch(
            "pc",
            Some(now_ms - 60_000),
            2_400_000,
            Some("cairn://responses/r1"),
        ),
    ];
    db.execute_script(noise.concat()).await.unwrap();
    assert_eq!(
        p95(&db).await,
        (Value::Real(0.0), Value::Integer(0)),
        "no evidence"
    );

    db.execute_script(batch("pc", Some(now_ms - 60_000), 2_500, None))
        .await
        .unwrap();
    assert_eq!(p95(&db).await, (Value::Real(2.5), Value::Integer(1)));

    // Twenty samples: a clock-negative wait clamps to zero, a skill script is
    // a placement, and a long wait received before the window still counts
    // because the window is on the start.
    let mut rows = vec![
        batch(
            "pc",
            Some(now_ms - 60_000),
            -5_000,
            Some("cairn://skills/terminal/scripts/x"),
        ),
        batch("pc", Some(now_ms - 60_000), -1_000, None),
    ];
    for seconds in 3..=18 {
        rows.push(batch(
            "pc",
            Some(now_ms - 60_000),
            seconds * 1_000,
            Some("command"),
        ));
    }
    rows.push(batch("pc", Some(now_ms - 30_000), 7_200_000, None));
    db.execute_script(rows.concat()).await.unwrap();
    // Sorted waits: 0, 0, 2.5, 3..18, 7200; nearest rank ceil(0.95 * 20) = 19.
    assert_eq!(p95(&db).await, (Value::Real(18.0), Value::Integer(20)));

    let plan = query_plan(&db, QUEUE_WAIT_P95_SQL, Vec::new()).await;
    assert_eq!(
        plan.matches("idx_run_batch_requests_project_started")
            .count(),
        3,
        "{plan}"
    );
    assert!(!plan.contains("SCAN run_batch_requests"), "{plan}");
}
