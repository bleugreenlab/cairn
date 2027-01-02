use std::future::Future;
use std::panic::Location;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_platform::runtime_regions;
use tokio::time::sleep;
use turso::Connection;

use crate::storage::{DbResult, RowExt};

use super::super::checkpoint::report::DrainBudget;
use super::super::holder::{
    DbCall, Holder, HolderActivity, HolderKind, MaintenanceRead, STATEMENT_REGION,
};
use super::super::LocalDb;
use super::{ad_hoc, assert_checkpoint_wins, query_i64, test_db, RUNAWAY_COUNT, TEST_READ_BOUND};

#[tokio::test]
async fn a_maintenance_read_is_open_while_its_connection_lives() {
    let db = test_db().await.unwrap();
    assert_eq!(db.maintenance_read_open(), None);
    let plain = db.connect().await.unwrap();
    assert_eq!(
        db.maintenance_read_open(),
        None,
        "a plain connect is not one"
    );

    let sweep = db
        .connect_maintenance(MaintenanceRead::IntegritySweep)
        .await
        .unwrap();
    assert_eq!(
        db.maintenance_read_open(),
        Some(MaintenanceRead::IntegritySweep)
    );
    let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    let labelled: Vec<_> = held
        .iter()
        .filter_map(|holder| holder.maintenance)
        .collect();
    assert_eq!(labelled, vec![MaintenanceRead::IntegritySweep], "{held:?}");
    assert!(held.iter().all(|holder| holder.kind == HolderKind::Connect));

    drop(sweep);
    assert_eq!(db.maintenance_read_open(), None);
    drop(plain);
}

#[tokio::test]
async fn overdue_holders_report_once_then_after_the_rewarn_interval() {
    let db = test_db().await.unwrap();
    let connect_line = line!() + 1;
    let reader = db.connect().await.unwrap();
    reader.execute(db.concurrent_begin(), ()).await.unwrap();
    let threshold = Duration::from_millis(10);
    let rewarn = Duration::from_millis(300);
    assert!(db
        .overdue_holders(Duration::from_secs(60), rewarn)
        .is_empty());

    sleep(Duration::from_millis(30)).await;
    let first = db.overdue_holders(threshold, rewarn);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].kind, HolderKind::Connect);
    assert_eq!(
        (first[0].caller.file(), first[0].caller.line()),
        (file!(), connect_line)
    );
    assert!(first[0].statement.contains("BEGIN"), "{:?}", first[0]);
    assert!(db.overdue_holders(threshold, rewarn).is_empty());

    sleep(rewarn + Duration::from_millis(50)).await;
    assert_eq!(db.overdue_holders(threshold, rewarn).len(), 1);

    drop(reader);
    assert!(db.overdue_holders(threshold, Duration::ZERO).is_empty());
}

#[tokio::test]
async fn shared_engines_still_name_their_callers_line() {
    fn at(line: u32) -> String {
        format!("{}:{line}", file!())
    }
    fn named(label: &str, line: u32) -> bool {
        label == at(line) || label.starts_with(&format!("{} ", at(line)))
    }

    let db = Arc::new(test_db().await.unwrap());
    db.execute_script("CREATE TABLE sites (x INTEGER)")
        .await
        .unwrap();

    macro_rules! names_its_line {
        ($call:expr) => {{
            let line = line!();
            let call = $call;
            let label = call.holder.statement();
            assert!(named(&label, line), "{label} does not name {}", at(line));
            call.await.unwrap()
        }};
    }
    names_its_line!(db.execute("INSERT INTO sites VALUES (?1)", [1]));
    names_its_line!(db.execute_script("INSERT INTO sites VALUES (2)"));
    names_its_line!(db.query_all("SELECT x FROM sites", (), |row| row.i64(0)));
    names_its_line!(db.query_opt("SELECT x FROM sites", (), |row| row.i64(0)));
    names_its_line!(db.query_one("SELECT x FROM sites", (), |row| row.i64(0)));
    names_its_line!(db.query_text("SELECT 'a'", ()));
    names_its_line!(db.query_opt_text("SELECT 'a'", ()));
    names_its_line!(db.query_opt_i64("SELECT 1", ()));
    names_its_line!(db.exclusive(|_| Box::pin(async { Ok(()) })));
    names_its_line!(db.read_ad_hoc(ad_hoc(TEST_READ_BOUND), |_| Box::pin(async { Ok(()) })));

    let gate_sees = |db: &LocalDb| {
        db.overdue_holders(Duration::ZERO, Duration::ZERO)
            .into_iter()
            .map(|holder| (holder.caller.file(), holder.caller.line()))
            .collect::<Vec<_>>()
    };
    let inner = db.clone();
    let write_line = line!() + 2;
    let seen = db
        .write(move |conn| {
            let db = inner.clone();
            Box::pin(async move {
                let holders = gate_sees(&db);
                let line = line!() + 1;
                let running = conn.execute("INSERT INTO sites VALUES (?1)", [3]);
                let label = conn.slot.holder.statement();
                assert!(named(&label, line), "{label}");
                running.await?;
                let line = line!() + 1;
                let running = conn.execute_batch("INSERT INTO sites VALUES (4)");
                let label = conn.slot.holder.statement();
                assert!(named(&label, line), "{label}");
                running.await?;
                Ok(holders)
            })
        })
        .await
        .unwrap();
    assert!(seen.contains(&(file!(), write_line)), "{seen:?}");

    let inner = db.clone();
    let read_line = line!() + 2;
    let seen = db
        .read(move |conn| {
            let db = inner.clone();
            Box::pin(async move {
                let holders = gate_sees(&db);
                let line = line!() + 1;
                let running = conn.query("SELECT x FROM sites", ());
                let label = conn.slot.holder.statement();
                assert!(named(&label, line), "{label}");
                drop(running.await?);
                let line = line!() + 1;
                let running = conn.prepare("SELECT x FROM sites");
                let label = conn.slot.holder.statement();
                assert!(named(&label, line), "{label}");
                running.await?;
                Ok(holders)
            })
        })
        .await
        .unwrap();
    assert!(seen.contains(&(file!(), read_line)), "{seen:?}");
}

#[tokio::test]
async fn generic_query_rows_preserve_the_caller_and_in_flight_guard() {
    use crate::storage::QueryConn;

    #[track_caller]
    fn forward<'a, C: QueryConn + ?Sized>(
        conn: &'a C,
        sql: &'a str,
    ) -> impl Future<Output = DbResult<crate::storage::QueryRows>> + Send + 'a {
        conn.query_rows(sql, ())
    }

    let db = test_db().await.unwrap();
    let conn = db.connect().await.unwrap();
    let line = line!() + 1;
    let pending = forward(&conn, "SELECT 7 AS value UNION ALL SELECT 8");
    assert_eq!(
        &*conn.slot.holder.statement(),
        format!("{}:{line} SELECT 7 AS value UNION ALL SELECT 8", file!())
    );
    assert!(conn.slot.holder.activity().executing);
    let mut rows = pending.await.unwrap();
    assert_eq!(rows.column_names(), vec!["value".to_string()]);
    assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 7);
    assert!(conn.slot.holder.activity().executing);
    drop(rows);
    assert!(!conn.slot.holder.activity().executing);

    let line = line!() + 1;
    let pending = crate::storage::query_opt_i64_conn(&conn, "SELECT 9", ());
    assert_eq!(
        &*conn.slot.holder.statement(),
        format!("{}:{line} SELECT 9", file!())
    );
    drop(pending);
    assert!(!conn.slot.holder.activity().executing);
}

async fn count_counters(conn: &Connection) -> i64 {
    let mut rows = conn
        .query("SELECT COUNT(*) FROM counters", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().i64(0).unwrap()
}

#[tokio::test]
async fn a_parked_connect_holder_is_reported_parked_and_not_cut() {
    let db = test_db().await.unwrap().with_read_bound(TEST_READ_BOUND);
    db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
        .await
        .unwrap();
    let conn = db.connect().await.unwrap();
    conn.execute(db.concurrent_begin(), ()).await.unwrap();
    let line = line!() + 1;
    assert_eq!(count_counters(&conn).await, 1);

    sleep(TEST_READ_BOUND * 2).await;
    let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0].kind, HolderKind::Connect);
    assert_eq!(
        held[0].activity,
        HolderActivity {
            executing: false,
            in_transaction: Some(true),
        }
    );
    let site = format!("{}:{line} (raw connection", file!());
    assert!(held[0].statement.starts_with(&site), "{:?}", held[0]);

    assert_eq!(count_counters(&conn).await, 1, "the holder was cut");
    conn.execute("ROLLBACK", ()).await.unwrap();
    let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    assert_eq!(held[0].activity.in_transaction, Some(false), "{held:?}");

    drop(conn);
    assert_eq!(db.live_connections(), 0);
    assert_checkpoint_wins(&db).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_executing_connect_holder_is_reported_executing() {
    let db = Arc::new(test_db().await.unwrap());
    let conn = db.connect().await.unwrap();
    conn.conn.set_query_timeout(Duration::from_secs(2)).unwrap();
    let runner = tokio::spawn(async move {
        let outcome = async {
            let mut rows = conn.query(RUNAWAY_COUNT, ()).await?;
            rows.next().await?;
            turso::Result::Ok(())
        }
        .await;
        (conn, outcome)
    });

    let started = Instant::now();
    let _ = loop {
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        if held.first().is_some_and(|holder| holder.activity.executing) {
            break held;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{held:?}");
        sleep(Duration::from_millis(5)).await;
    };

    let (conn, outcome) = runner.await.unwrap();
    assert!(outcome.is_err(), "the runaway count ended on its own");
    let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    assert!(!held[0].activity.executing, "{held:?}");
    drop(conn);
    assert_eq!(db.live_connections(), 0);
}

#[test]
fn a_statement_started_mid_poll_renames_the_running_region() {
    const RUNTIME: &str = "cairn-db-midpoll-region-test";
    let region = std::thread::spawn(|| {
        runtime_regions::register_runtime_thread(RUNTIME);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let db = test_db().await.unwrap();
            db.read(|conn| {
                Box::pin(async move {
                    let rows = conn.query("SELECT 42", ());
                    let region = runtime_regions::runtime_threads(RUNTIME)
                        .into_iter()
                        .find_map(|report| report.region);
                    drop(rows);
                    Ok(region)
                })
            })
            .await
            .unwrap()
        })
    })
    .join()
    .unwrap()
    .expect("the polling thread must report a region");
    assert_eq!(region.label, STATEMENT_REGION);
    let detail = region
        .detail
        .expect("a db.statement region carries its statement");
    assert!(
        detail.starts_with(file!()) && detail.ends_with(" SELECT 42"),
        "{detail}"
    );
}

#[test]
fn a_stepping_statement_is_named_in_its_runtime_region() {
    const RUNTIME: &str = "cairn-db-region-test";
    let holder = Holder::new(Location::caller(), Some("SELECT  42\n\t FROM   t"));
    let region = std::thread::spawn(move || {
        runtime_regions::register_runtime_thread(RUNTIME);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime
            .block_on(DbCall::new(holder, || async {
                Ok(runtime_regions::runtime_threads(RUNTIME)
                    .into_iter()
                    .find_map(|report| report.region))
            }))
            .unwrap()
    })
    .join()
    .unwrap()
    .expect("the polling thread must report a region");
    assert_eq!(region.label, "db.statement");
}

#[tokio::test]
async fn an_abandoned_query_leaves_no_transaction_open() {
    let db = test_db().await.unwrap();
    for i in 0..200 {
        db.execute(
            "INSERT INTO counters(id, value) VALUES (?1, ?2)",
            (format!("abandon-{i}"), i64::from(i)),
        )
        .await
        .unwrap();
    }

    let first = db
        .query_opt("SELECT value FROM counters ORDER BY id", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    assert!(first.is_some());

    db.query_all("SELECT value FROM counters LIMIT 5", (), |row| row.i64(0))
        .await
        .unwrap();
    db.query_opt_i64("SELECT value FROM counters LIMIT 1", ())
        .await
        .unwrap();
    db.query_opt_text("SELECT id FROM counters LIMIT 1", ())
        .await
        .unwrap();
    query_i64(&db, "SELECT COUNT(*) FROM counters")
        .await
        .unwrap();

    assert_eq!(db.live_connections(), 0);
    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert!(
        report.succeeded() && report.drain.drained,
        "mixed hot-path traffic left something holding a transaction: {report}"
    );
    assert_eq!(report.attempts, 1, "{report}");
}

#[tokio::test]
async fn a_live_result_set_holds_a_transaction_open() {
    let db = test_db().await.unwrap();
    for i in 0..200 {
        db.execute(
            "INSERT INTO counters(id, value) VALUES (?1, ?2)",
            (format!("live-{i}"), i64::from(i)),
        )
        .await
        .unwrap();
    }

    let conn = db.connect().await.unwrap();
    let mut rows = conn
        .query("SELECT value FROM counters ORDER BY id", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap();

    let blocked = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert!(
        !blocked.succeeded(),
        "a checkpoint should not win against a live result set: {blocked}"
    );

    drop(rows);
    drop(conn);
    assert_eq!(db.live_connections(), 0);

    let unblocked = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert!(
        unblocked.succeeded() && unblocked.drain.drained,
        "dropping the result set should have freed the checkpoint: {unblocked}"
    );
}
