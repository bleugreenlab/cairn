use super::payload::Patch;
use super::*;
use crate::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_db::storage::metrics::{AlertOp, ReadingStatus};

const CADENCE_MS: i64 = 300_000;

fn orchestrator_over(db: Arc<DbState>) -> Orchestrator {
    OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build()
}

/// Project `p` with four threads: `execution` (active, with a run),
/// `storage` (active, never run), `old` (closed, with a session and a run)
/// and `idle` (active, never run).
async fn fixture(name: &str) -> (Orchestrator, Arc<LocalDb>) {
    let local = cairn_core_base::storage::migrated_test_db(name).await;
    local
        .execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','p','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-exec','p','execution','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-storage','p','storage','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-old','p','old','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-idle','p','idle','active','none',1,1);",
        )
        .await
        .unwrap();
    local
        .write(|conn| {
            Box::pin(async move {
                for (thread, run) in [("t-exec", "run-exec"), ("t-old", "run-old")] {
                    let job =
                        crate::threads::ensure_thread_session_conn(conn, thread, None).await?;
                    conn.execute(
                        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                         VALUES(?1,'p',?2,'live',1,1)",
                        params![run, job.as_str()],
                    )
                    .await?;
                }
                conn.execute(
                    "UPDATE threads SET status = 'closed' WHERE id = 't-old'",
                    (),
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

fn sql_metric(name: &str, owner: &str, recipients: Option<Vec<&str>>) -> NewMetric {
    NewMetric {
        project_id: "p".into(),
        name: name.into(),
        owner_thread_id: owner.into(),
        owner_name: owner.trim_start_matches("t-").into(),
        source: SourceKind::Sql,
        sql: Some("SELECT 1.0".into()),
        cadence_seconds: Some(CADENCE_MS / 1_000),
        unit: Some("seconds".into()),
        description: None,
        validation_issue_uri: None,
        validation: Validation::Validated,
        alert: Some(AlertRule {
            op: AlertOp::Gt,
            threshold: 600.0,
            consecutive: 2,
            recipients: recipients.map(|ids| ids.into_iter().map(str::to_string).collect()),
        }),
        created_by: "agent".into(),
    }
}

async fn insert(db: &LocalDb, new: NewMetric, now: i64) -> i64 {
    db.exclusive(move |conn| {
        let new = new.clone();
        Box::pin(async move { store::insert_metric_conn(conn, &new, now).await })
    })
    .await
    .unwrap()
    .unwrap()
}

async fn metric(db: &LocalDb, id: i64) -> Metric {
    db.read(move |conn| Box::pin(async move { store::metric_by_id_conn(conn, id).await }))
        .await
        .unwrap()
        .unwrap()
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql.to_string(), ())
        .await
        .unwrap()
        .unwrap_or(0)
}

/// The alert messages stored, as (recipient thread name, wake, content).
async fn alert_messages(db: &LocalDb) -> Vec<(String, String, String)> {
    db.query_all(
        "SELECT t.name, p.wake, m.content FROM messages m
           JOIN message_recipients r ON r.message_id = m.id
           JOIN jobs j ON j.id = r.recipient_job_id
           JOIN threads t ON t.id = j.thread_id
           JOIN attention_pushes p ON p.recipient = j.id AND p.key = 'direct:' || m.id
          WHERE m.id LIKE 'reconcile:metric:%' ORDER BY m.rowid",
        (),
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
    )
    .await
    .unwrap()
}

/// One scheduled read of `id` at `at` that returns `value`.
async fn read_once(orch: &Orchestrator, db: &Arc<LocalDb>, at: i64, value: f64, n: Option<i64>) {
    let admission = admit(db, at).await.unwrap();
    assert_eq!(admission.started.len(), 1, "one due read starts at {at}");
    let started = &admission.started[0];
    assert_eq!(
        started.run_id, "run-exec",
        "the read acts as the owner's run"
    );
    record_attempt(orch, db, started.attempt, Ok((value, n)), at + 1_000)
        .await
        .unwrap()
        .expect("the attempt was current");
}

/// The acceptance case's alert, end to end through message storage: two
/// readings over the threshold fire once to each recipient (waking an active
/// one, passive to a closed one, stored without a turn for one that never
/// ran); continuing matches and empty readings say nothing; the first miss
/// recovers once, passively; and a retried completion repeats nothing.
#[tokio::test]
async fn the_alert_fires_once_recovers_once_and_never_repeats() {
    let (orch, db) = fixture("metrics-alert.db").await;
    let t0 = 1_800_000_000_000;
    let id = insert(
        &db,
        sql_metric(
            "execution.queue-wait-p95",
            "t-exec",
            Some(vec!["t-exec", "t-storage", "t-old"]),
        ),
        t0,
    )
    .await;
    let runs_before = count(&db, "SELECT COUNT(*) FROM runs").await;

    read_once(&orch, &db, t0, 700.0, Some(58)).await;
    assert!(alert_messages(&db).await.is_empty(), "one match of two");

    let at = metric(&db, id).await.next_due_at_ms.unwrap();
    assert_eq!(at, t0 + 1_000 + CADENCE_MS, "a cadence after completion");
    let admission = admit(&db, at).await.unwrap();
    let attempt = admission.started[0].attempt;
    let recorded = record_attempt(&orch, &db, attempt, Ok((720.0, Some(58))), at + 1_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recorded.transition, Some(Transition::Onset));
    let onset = "execution.queue-wait-p95 is 720 seconds, above 600 seconds for 2 consecutive readings. cairn://p/p/metrics/execution.queue-wait-p95";
    assert_eq!(
        alert_messages(&db).await,
        vec![
            ("execution".into(), "wake".into(), onset.into()),
            ("storage".into(), "wake".into(), onset.into()),
            ("old".into(), "passive".into(), onset.into()),
        ]
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM runs").await,
        runs_before,
        "no turn or run is started to deliver it"
    );

    // A retried completion of the same attempt (a crash between commit and
    // nudge, then a second finish) commits nothing and repeats nothing.
    assert!(
        record_attempt(&orch, &db, attempt, Ok((720.0, Some(58))), at + 2_000)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(alert_messages(&db).await.len(), 3);

    // Holding, then empty readings and a failure: nothing is sent.
    let mut at = metric(&db, id).await.next_due_at_ms.unwrap();
    for outcome in [
        Ok((900.0, Some(58))),
        Ok((0.0, Some(0))),
        Err("no such table: run_batch_requests".to_string()),
    ] {
        let admission = admit(&db, at).await.unwrap();
        record_attempt(
            &orch,
            &db,
            admission.started[0].attempt,
            outcome,
            at + 1_000,
        )
        .await
        .unwrap()
        .unwrap();
        at = metric(&db, id).await.next_due_at_ms.unwrap();
    }
    assert_eq!(alert_messages(&db).await.len(), 3);
    assert!(metric(&db, id).await.alert_state.alerting);

    read_once(&orch, &db, at, 540.0, Some(40)).await;
    let recovery = "execution.queue-wait-p95 recovered: 540 seconds, no longer above 600 seconds. cairn://p/p/metrics/execution.queue-wait-p95";
    let messages = alert_messages(&db).await;
    assert_eq!(messages.len(), 6);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM metric_alert_events").await,
        2,
        "the ledger records transitions, not deliveries"
    );
    for (_, wake, content) in &messages[3..] {
        assert_eq!((wake.as_str(), content.as_str()), ("passive", recovery));
    }
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM metric_readings WHERE status = 'failed'"
        )
        .await,
        1,
        "the failed read is kept as a diagnostic"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM metric_readings WHERE status = 'ok'"
        )
        .await,
        5
    );
}

#[tokio::test]
async fn admission_holds_its_limits_and_owner_states() {
    let (_orch, db) = fixture("metrics-admission.db").await;
    let t0 = 1_800_000_000_000;
    for name in ["a", "b", "c"] {
        insert(&db, sql_metric(name, "t-exec", None), t0).await;
    }
    let waiting = insert(&db, sql_metric("waits", "t-idle", None), t0).await;
    let orphan = insert(&db, sql_metric("orphan", "t-old", None), t0).await;
    let runs_before = count(&db, "SELECT COUNT(*) FROM runs").await;

    let admission = admit(&db, t0).await.unwrap();
    assert_eq!(admission.started.len(), 2, "two per owner");
    let third = db
        .query_opt(
            "SELECT next_due_at_ms, scheduled_due_at_ms FROM metrics \
             WHERE owner_thread_id = 't-exec' AND current_attempt_id IS NULL",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        third,
        (t0 + store::ATTEMPT_LEASE_MS, t0),
        "the third waits for its owner's first slot, its due time kept"
    );
    let waits = metric(&db, waiting).await;
    assert_eq!(waits.next_due_at_ms, Some(t0 + store::OWNER_WAIT_MS));
    assert_eq!(
        waits.scheduled_due_at_ms,
        Some(t0),
        "lateness still counts from due"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM runs").await,
        runs_before,
        "no turn started"
    );
    let orphan = metric(&db, orphan).await;
    assert_eq!(orphan.status, MetricStatus::OwnerUnavailable);
    assert_eq!(orphan.unavailable_since_ms, Some(t0));

    // The start budget is the persisted starts, so a restart (a new
    // admission over the same rows) does not replenish it.
    db.execute_script(format!(
        "WITH RECURSIVE k(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM k WHERE i < 24)
         INSERT INTO metric_readings (metric_id, generation, status, at_ms, recorded_at_ms, started_at_ms, completed_at_ms, value)
         SELECT {waiting}, 1, 'ok', {t}, {t}, {t}, {t}, 1.0 FROM k",
        t = t0 + 10_000
    ))
    .await
    .unwrap();
    let later = t0 + 20_000;
    // Something must be due for the budget to block it: the third metric,
    // as if its owner's slot had freed.
    db.execute(
        "UPDATE metrics SET next_due_at_ms = ?1 \
         WHERE owner_thread_id = 't-exec' AND current_attempt_id IS NULL",
        (later,),
    )
    .await
    .unwrap();
    let blocked = admit(&db, later).await.unwrap();
    assert!(blocked.started.is_empty());
    assert_eq!(
        blocked.blocked_until_ms,
        Some(t0 + store::BUDGET_WINDOW_MS),
        "the window frees when its oldest start (this pass's, at t0) leaves it"
    );

    // Past the lease, the two running attempts are interrupted and free.
    let after = t0 + store::ATTEMPT_LEASE_MS + store::BUDGET_WINDOW_MS + 20_000;
    admit(&db, after).await.unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM metric_readings WHERE status = 'failed' AND error LIKE 'interrupted%'"
        )
        .await,
        2
    );
}

/// The scheduler wakes at a held metric's next eligibility, which is exactly
/// its attempt's lease: that attempt expires then, and a row that still
/// holds an attempt while due is skipped, never aborting the batch.
#[tokio::test]
async fn an_attempt_expires_at_exactly_its_lease_and_a_held_row_never_aborts_admission() {
    let (_orch, db) = fixture("metrics-lease-boundary.db").await;
    let t0 = 1_800_000_000_000;
    let held = insert(&db, sql_metric("held", "t-exec", None), t0).await;
    let first = admit(&db, t0).await.unwrap().started[0].attempt;
    let boundary = t0 + store::ATTEMPT_LEASE_MS;
    assert_eq!(metric(&db, held).await.next_due_at_ms, Some(boundary));
    // Admission at the lease succeeds, records the attempt interrupted, and
    // reschedules the metric a cadence after recovery (never at once).
    let again = admit(&db, boundary).await.unwrap();
    assert!(again.started.is_empty());
    let status = db
        .query_opt_text("SELECT status FROM metric_readings WHERE id = ?1", (first,))
        .await
        .unwrap();
    assert_eq!(status.as_deref(), Some("failed"));
    let recovered = metric(&db, held).await;
    assert_eq!(recovered.current_attempt_id, None);
    let next = boundary + CADENCE_MS;
    assert_eq!(recovered.next_due_at_ms, Some(next));

    // A due row still holding an unexpired attempt is skipped; a free one
    // beside it still starts.
    assert_eq!(admit(&db, next).await.unwrap().started.len(), 1);
    let free = insert(&db, sql_metric("free", "t-exec", None), next).await;
    db.execute(
        "UPDATE metrics SET next_due_at_ms = ?1 WHERE id = ?2",
        (next, held),
    )
    .await
    .unwrap();
    let admission = admit(&db, next + 1).await.unwrap();
    let started: Vec<i64> = admission.started.iter().map(|s| s.metric.id).collect();
    assert_eq!(started, vec![free]);
}

#[tokio::test]
async fn definitions_pushes_and_transfers_follow_ownership() {
    let (orch, db) = fixture("metrics-ownership.db").await;
    let request = measures::thread_read_request("run-exec");
    let exec = Actor::Thread {
        id: "t-exec".into(),
        name: "execution".into(),
    };
    let storage = Actor::Thread {
        id: "t-storage".into(),
        name: "storage".into(),
    };
    let push_def = |owner: Option<&str>| Definition {
        name: "cloudflare.errors".into(),
        source: SourceSpec::Push,
        unit: None,
        description: None,
        alert: Some(AlertSpec {
            comparison: AlertOp::Ge,
            threshold: 10.0,
            consecutive: 1,
            recipients: None,
        }),
        owner: owner.map(str::to_string),
    };
    let refused = define_metric(
        &orch,
        &request,
        "p",
        &exec,
        push_def(Some("cairn://p/p/storage")),
        false,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("operator's to give"), "{refused}");
    let refused = define_metric(
        &orch,
        &request,
        "p",
        &Actor::Operator,
        push_def(None),
        false,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("name the owning thread"), "{refused}");
    define_metric(&orch, &request, "p", &exec, push_def(None), false)
        .await
        .unwrap();

    let push = |value: f64| Push {
        value,
        n: None,
        at_ms: None,
        revision: None,
    };
    let foreign = push_reading(&orch, "p", "cloudflare.errors", &storage, push(1.0), false)
        .await
        .unwrap_err();
    assert!(
        foreign.contains("only its owner or the operator"),
        "{foreign}"
    );
    let fired = push_reading(&orch, "p", "cloudflare.errors", &exec, push(12.0), false)
        .await
        .unwrap();
    assert!(fired.contains("its alert started holding"), "{fired}");
    assert_eq!(
        alert_messages(&db).await.len(),
        1,
        "the default recipient is the owner"
    );

    // A transfer hands the rights and the default recipient to the new owner.
    let patch = ItemPatch::Change(Patch {
        owner: Some("cairn://p/p/storage".into()),
        ..Patch::default()
    });
    patch_metric(
        &orch,
        &request,
        "p",
        "cloudflare.errors",
        &exec,
        patch,
        false,
    )
    .await
    .unwrap();
    push_reading(&orch, "p", "cloudflare.errors", &exec, push(1.0), false)
        .await
        .unwrap_err();
    push_reading(&orch, "p", "cloudflare.errors", &storage, push(1.0), false)
        .await
        .unwrap();
    let messages = alert_messages(&db).await;
    assert_eq!(
        messages.len(),
        2,
        "the transfer kept the alert, so this recovers"
    );
    assert_eq!(messages[1].0, "storage");

    // A closed owner is visible on the read and stops pushes; the operator
    // transfers it back into service.
    db.execute(
        "UPDATE threads SET status = 'closed' WHERE id = 't-storage'",
        (),
    )
    .await
    .unwrap();
    let (views, _) = list_metrics(
        &orch,
        "p",
        &ListFilter {
            limit: 10,
            ..ListFilter::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(views[0].metric.status, MetricStatus::OwnerUnavailable);
    let stopped = push_reading(
        &orch,
        "p",
        "cloudflare.errors",
        &Actor::Operator,
        push(1.0),
        false,
    )
    .await
    .unwrap_err();
    assert!(stopped.contains("owner is unavailable"), "{stopped}");
    let patch = ItemPatch::Change(Patch {
        owner: Some("cairn://p/p/execution".into()),
        ..Patch::default()
    });
    patch_metric(
        &orch,
        &request,
        "p",
        "cloudflare.errors",
        &Actor::Operator,
        patch,
        false,
    )
    .await
    .unwrap();
    // Two pushes were accepted within this minute; age them out of the
    // per-metric budget rather than wait for the clock.
    db.execute(
        "UPDATE metric_readings SET recorded_at_ms = recorded_at_ms - 120000",
        (),
    )
    .await
    .unwrap();
    push_reading(&orch, "p", "cloudflare.errors", &exec, push(1.0), false)
        .await
        .unwrap();

    // Retired is terminal: no pushes, the name stays taken.
    patch_metric(
        &orch,
        &request,
        "p",
        "cloudflare.errors",
        &exec,
        ItemPatch::Retire,
        false,
    )
    .await
    .unwrap();
    push_reading(&orch, "p", "cloudflare.errors", &exec, push(1.0), false)
        .await
        .unwrap_err();
    let taken = define_metric(&orch, &request, "p", &exec, push_def(None), false)
        .await
        .unwrap_err();
    assert!(taken.contains("retired names are not reused"), "{taken}");
    let readings = db
        .query_all(
            "SELECT status FROM metric_readings ORDER BY id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        readings.len(),
        3,
        "history is kept through transfer and retirement"
    );
    assert!(readings
        .iter()
        .all(|status| status == ReadingStatus::Ok.as_str()));
}

#[test]
fn a_query_reads_as_one_finite_number_and_an_optional_count() {
    let rows = |columns: usize, rows: Vec<Vec<Value>>, more: bool| TypedRows {
        columns: (0..columns).map(|i| format!("c{i}")).collect(),
        rows,
        more,
    };
    assert_eq!(
        reading_from_rows(&rows(
            2,
            vec![vec![Value::Real(18.0), Value::Integer(20)]],
            false
        )),
        Ok((18.0, Some(20)))
    );
    assert_eq!(
        reading_from_rows(&rows(1, vec![vec![Value::Integer(3)]], false)),
        Ok((3.0, None))
    );
    for (shape, why) in [
        (rows(1, vec![], false), "no rows"),
        (
            rows(1, vec![vec![Value::Integer(1)]], true),
            "more than one row",
        ),
        (
            rows(3, vec![vec![Value::Integer(1); 3]], false),
            "3 columns",
        ),
        (rows(1, vec![vec![Value::Null]], false), "NULL"),
        (rows(1, vec![vec![Value::Text("1".into())]], false), "text"),
        (
            rows(2, vec![vec![Value::Integer(1), Value::Integer(-1)]], false),
            "count",
        ),
    ] {
        let error = reading_from_rows(&shape).unwrap_err();
        assert!(error.contains(why), "{why}: {error}");
    }
}

fn alert_count(db: &LocalDb) -> impl std::future::Future<Output = i64> + '_ {
    count(
        db,
        "SELECT COUNT(*) FROM messages WHERE id LIKE 'reconcile:metric:%'",
    )
}

/// A transfer that commits between a write's preflight and its commit:
/// the former owner's push, patch and retirement are each refused at the
/// commit, against the row that transaction reads, and change nothing.
#[tokio::test]
async fn a_former_owner_cannot_commit_after_a_transfer() {
    let (_orch, db) = fixture("metrics-transfer-race.db").await;
    let t0 = 1_800_000_000_000;
    let mut new = sql_metric("raced", "t-exec", None);
    new.source = SourceKind::Push;
    new.sql = None;
    new.cadence_seconds = None;
    let id = insert(&db, new, t0).await;
    let former = Actor::Thread {
        id: "t-exec".into(),
        name: "execution".into(),
    };
    let preflight = metric(&db, id).await;
    assert!(former.may_change(&preflight), "the preflight passes");

    // The transfer commits now, after the preflight.
    let transfer = MetricChange {
        owner: Some(("t-storage".into(), "storage".into())),
        ..MetricChange::default()
    };
    commit_patch(
        &db,
        id,
        preflight.generation,
        &Actor::Operator,
        transfer,
        t0,
    )
    .await
    .unwrap()
    .unwrap();

    let push = Push {
        value: 900.0,
        n: None,
        at_ms: None,
        revision: None,
    };
    let refused = commit_push(&db, id, &former, push, t0 + 1).await.unwrap();
    assert!(refused.unwrap_err().contains("now belongs to storage"));
    let edit = MetricChange {
        unit: Some(Some("ms".into())),
        ..MetricChange::default()
    };
    let refused = commit_patch(&db, id, preflight.generation, &former, edit.clone(), t0 + 2)
        .await
        .unwrap();
    assert!(refused.unwrap_err().contains("now belongs to storage"));
    let refused = commit_retire(&db, id, &former, t0 + 3).await.unwrap();
    assert!(refused.unwrap_err().contains("now belongs to storage"));

    // A transfer changes no reading, so it starts no generation: the new
    // owner's patch, checked before it, still commits (ownership is checked
    // again inside the commit).
    let owner = Actor::Thread {
        id: "t-storage".into(),
        name: "storage".into(),
    };
    commit_patch(&db, id, preflight.generation, &owner, edit, t0 + 4)
        .await
        .unwrap()
        .unwrap();
    // A change to what is read does start one, and a patch checked against
    // the definition before it is refused.
    let recadence = MetricChange {
        cadence_seconds: Some(600),
        ..MetricChange::default()
    };
    commit_patch(&db, id, preflight.generation, &owner, recadence, t0 + 5)
        .await
        .unwrap()
        .unwrap();
    let late = MetricChange {
        unit: Some(Some("s".into())),
        ..MetricChange::default()
    };
    let stale = commit_patch(&db, id, preflight.generation, &owner, late, t0 + 6)
        .await
        .unwrap();
    assert!(stale.unwrap_err().contains("changed while this patch"));

    let after = metric(&db, id).await;
    assert_eq!(after.status, MetricStatus::Active);
    assert_eq!(after.unit.as_deref(), Some("ms"));
    assert_eq!(after.owner_thread_id.as_deref(), Some("t-storage"));
    assert_eq!(count(&db, "SELECT COUNT(*) FROM metric_readings").await, 0);
}

/// The owner closed or deleted while its read was running, with no read of
/// the metric in between: the result is recorded failed, the alert does not
/// move and nobody is told.
#[tokio::test]
async fn an_owner_lost_mid_read_freezes_the_alert() {
    for (name, lose) in [
        (
            "metrics-owner-closed.db",
            "UPDATE threads SET status = 'closed' WHERE id = 't-exec'",
        ),
        // What deleting the owner thread does to this row (its key is ON
        // DELETE SET NULL; storage::metrics pins that the definition and
        // history survive the delete itself).
        (
            "metrics-owner-deleted.db",
            "UPDATE metrics SET owner_thread_id = NULL",
        ),
    ] {
        let (orch, db) = fixture(name).await;
        let t0 = 1_800_000_000_000;
        let mut new = sql_metric("frozen", "t-exec", Some(vec!["t-storage"]));
        new.alert.as_mut().unwrap().consecutive = 1;
        let id = insert(&db, new, t0).await;
        let attempt = admit(&db, t0).await.unwrap().started[0].attempt;
        db.execute(lose, ()).await.unwrap();

        let recorded = record_attempt(&orch, &db, attempt, Ok((900.0, Some(5))), t0 + 1_000)
            .await
            .unwrap();
        assert!(recorded.is_none(), "{name}: the attempt was fenced");
        let after = metric(&db, id).await;
        assert_eq!(after.status, MetricStatus::OwnerUnavailable, "{name}");
        assert!(!after.alert_state.alerting, "{name}");
        assert_eq!(after.alert_state.streak, 0, "{name}");
        assert_eq!(alert_count(&db).await, 0, "{name}: nobody was told");
        let status = db
            .query_opt_text(
                "SELECT status FROM metric_readings WHERE id = ?1",
                (attempt,),
            )
            .await
            .unwrap();
        assert_eq!(status.as_deref(), Some("failed"), "{name}");
    }
}

/// One owner's backlog filling the due page cannot keep another owner's due
/// work from the free slots.
#[tokio::test]
async fn one_owners_backlog_does_not_hide_another_owners_due_work() {
    let (orch, db) = fixture("metrics-fair-admission.db").await;
    db.write(|conn| {
        Box::pin(async move {
            let job = crate::threads::ensure_thread_session_conn(conn, "t-storage", None).await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                 VALUES('run-storage','p',?1,'live',1,1)",
                params![job.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let t0 = 1_800_000_000_000;
    for index in 0..40 {
        insert(
            &db,
            sql_metric(&format!("a{index:02}"), "t-exec", None),
            t0 - 10_000 + index,
        )
        .await;
    }
    let theirs = insert(&db, sql_metric("b", "t-storage", None), t0).await;

    let admission = admit(&db, t0).await.unwrap();
    let owners: Vec<&str> = admission
        .started
        .iter()
        .map(|started| started.metric.owner_thread_id.as_deref().unwrap())
        .collect();
    assert_eq!(owners.iter().filter(|owner| **owner == "t-exec").count(), 2);
    assert!(
        admission
            .started
            .iter()
            .any(|started| started.metric.id == theirs),
        "the other owner's due metric starts in the same pass: {owners:?}"
    );
    let deferred = count(
        &db,
        "SELECT COUNT(*) FROM metrics WHERE owner_thread_id = 't-exec' AND current_attempt_id IS NULL AND next_due_at_ms > scheduled_due_at_ms",
    )
    .await;
    assert_eq!(
        deferred, 38,
        "the rest wait for a slot, their due time kept"
    );

    // A finished read frees a slot and makes the owner's backlog eligible.
    let first = admission
        .started
        .iter()
        .find(|started| started.metric.owner_thread_id.as_deref() == Some("t-exec"))
        .unwrap()
        .attempt;
    record_attempt(&orch, &db, first, Ok((1.0, None)), t0 + 1_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM metrics WHERE owner_thread_id = 't-exec' AND current_attempt_id IS NULL AND next_due_at_ms > scheduled_due_at_ms",
        )
        .await,
        0,
        "a freed slot makes the owner's backlog due again at once"
    );
}

/// The lifecycle map's evaluator definitions (`docs/execution-lifecycle-map.md`,
/// "Evaluator definitions") as `(name, sql)`, copied verbatim: that document
/// is not published to the public mirror, so a test cannot include it.
fn documented_queue_metrics() -> Vec<(String, String)> {
    const WINDOW: &str = "WITH day AS (
  SELECT unixepoch('now', 'start of day', '-1 day') AS starts_at,
         unixepoch('now', 'start of day') AS ends_at
), runner AS (
  SELECT runner_id FROM queue_coverage
  ORDER BY observed_through DESC, started_at DESC LIMIT 1
), project AS (
  SELECT id FROM projects WHERE key = 'cairn'
), covered AS (
  SELECT CASE WHEN seconds >= 82080 THEN seconds ELSE 0 END AS n FROM (
    SELECT COALESCE(sum(min(c.observed_through, d.ends_at)
                      - max(c.started_at, d.starts_at)), 0) AS seconds
    FROM queue_coverage c, runner r, day d
    WHERE c.runner_id = r.runner_id AND c.started_at < d.ends_at
      AND c.observed_through > d.starts_at
  )
)";
    [
        (
            "harness.queue-stops-with-waiter-seated-24h",
            "SELECT (
  SELECT count(*) FROM (
    SELECT DISTINCT s.runner_id, s.loss_decision_id, s.membership_id
    FROM queue_turn_stops s, runner r, day d
    WHERE s.runner_id = r.runner_id AND s.project_id IN (SELECT id FROM project)
      AND s.stopped_at >= d.starts_at AND s.stopped_at < d.ends_at
      AND s.cause = 'seat_displacement' AND s.seated_external_at_decision > 0
  )
) AS value, n FROM covered;",
        ),
        (
            "harness.queue-unseated-wakes-24h",
            "SELECT (
  SELECT count(*)
  FROM queue_unseated_wakes w, runner r, day d
  WHERE w.runner_id = r.runner_id AND w.project_id IN (SELECT id FROM project)
    AND w.ready_at >= d.starts_at AND w.ready_at < d.ends_at
) AS value, n FROM covered;",
        ),
        (
            "Longest completed unseated wake",
            "SELECT (
  SELECT COALESCE(max(w.seated_at - w.ready_at), 0)
  FROM queue_unseated_wakes w, runner r, day d
  WHERE w.runner_id = r.runner_id AND w.project_id IN (SELECT id FROM project)
    AND w.ready_at >= d.starts_at AND w.ready_at < d.ends_at
) AS value, n FROM covered;",
        ),
    ]
    .into_iter()
    .map(|(name, query)| (name.to_owned(), format!("{WINDOW}\n{query}")))
    .collect()
}

/// Each documented definition is one read-only statement the typed evaluator
/// accepts. A covered day counts only a displacement whose decision left a
/// waiter seated, and `n` is the day's covered seconds: summed across
/// intervals, so a twenty-minute restart keeps the day, while six hours
/// asleep leaves it under 95 percent and reads `n = 0`, which is not evidence.
#[tokio::test]
async fn documented_queue_metrics_read_through_the_typed_evaluator() {
    let (_, db) = fixture("queue-metric-evaluator.db").await;
    db.execute_script(
        "UPDATE projects SET key='cairn' WHERE id='p';
         INSERT INTO queue_turn_stops(runner_id,project_id,membership_id,loss_decision_id,
             turn_id,stopped_at,cause,seated_external_at_decision)
         VALUES('runner','p','member',1,'turn',unixepoch('now','start of day','-1 day'),
             'seat_displacement',1),
               ('runner','p','own',2,'demoted',unixepoch('now','start of day','-1 day')+1,
             'self_demotion',1),
               ('runner','p','lawful',3,'all-working',unixepoch('now','start of day','-1 day')+2,
             'seat_displacement',0);
         INSERT INTO queue_decisions(seq,runner_id,observed_at,cause,cap,
             prior_seated_external,seated_external)
         VALUES(1,'runner',unixepoch('now','start of day','-1 day'),'settle',1,0,0);
         INSERT INTO queue_unseated_wakes(runner_id,project_id,membership_id,wait_cycle,
             ready_at,seated_at)
         VALUES('runner','p','member',1,unixepoch('now','start of day','-1 day'),
             unixepoch('now','start of day','-1 day')+42);",
    )
    .await
    .unwrap();
    let definitions = documented_queue_metrics();
    let read = |sql: String| {
        let db = db.clone();
        async move {
            crate::resource_support::sql_policy::validate_read_only_sql(&sql).unwrap();
            let read = cairn_core_base::storage::AdHocRead {
                bound: std::time::Duration::from_secs(5),
                on_behalf_of: None,
            };
            let rows = crate::resource_support::sql_values::read_typed_rows(&db, read, &sql, 1)
                .await
                .unwrap();
            reading_from_rows(&rows).unwrap()
        }
    };
    // Intervals as offsets from the start of the previous UTC day.
    let day = 86_400;
    for (label, intervals, covered) in [
        ("whole day", vec![(-600, day + 60)], 86_400),
        (
            "twenty-minute restart",
            vec![(-600, 30_000), (31_200, day + 60)],
            85_200,
        ),
        (
            "six hours asleep",
            vec![(-600, 20_000), (41_600, day + 60)],
            0,
        ),
    ] {
        db.execute("DELETE FROM queue_coverage", ()).await.unwrap();
        for (started, through) in intervals {
            db.execute(
                "INSERT INTO queue_coverage(runner_id,started_at,observed_through)
                 VALUES('runner', unixepoch('now','start of day','-1 day')+?1,
                        unixepoch('now','start of day','-1 day')+?2)",
                (started, through),
            )
            .await
            .unwrap();
        }
        for ((name, sql), expected) in definitions.iter().zip([1.0, 1.0, 42.0]) {
            let reading = read(sql.clone()).await;
            println!("{label}: {name}: {reading:?}");
            assert_eq!(reading, (expected, Some(covered)), "{label}: {name}");
        }
    }
    db.execute("DELETE FROM queue_coverage", ()).await.unwrap();
    for (name, sql) in &definitions {
        assert_eq!(read(sql.clone()).await, (0.0, Some(0)), "{name} uncovered");
    }
}

/// A metric accepted pending its issue's deployment is not promised a read
/// now: its reply says when it will be read instead.
#[test]
fn a_pending_definition_is_not_promised_a_read_now() {
    let week = 7 * 86_400;
    assert_eq!(
        schedule_phrase(SourceKind::Sql, Some(week), Validation::Validated),
        "read every 7d, first now"
    );
    let pending = schedule_phrase(SourceKind::Sql, Some(week), Validation::Pending);
    assert_eq!(pending, "read every 7d once validated");
    assert!(PENDING_READS.contains("records no reading"));
}
