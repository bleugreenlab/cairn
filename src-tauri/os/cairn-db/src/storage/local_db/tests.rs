mod ad_hoc;
mod checkpoint;
mod commit;
mod files;
mod holders;
mod lifecycle;
mod pool;
mod transactions;
mod write_path;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tempfile::tempdir;
use tokio::sync::{Notify, Semaphore};
use tokio::time::sleep;

use crate::storage::migration::{Migration, MigrationRunner};
use crate::storage::{DbError, DbResult, RowExt};

use super::checkpoint::report::DrainBudget;
use super::checkpoint::{AttemptBounds, CheckpointAttempt};
use super::holder::{AdHoc, AdHocRead, DbCall, HolderKind};
use super::{Caller, LocalDb};

const DRAIN_BUDGET: DrainBudget = DrainBudget::fixed(Duration::from_secs(5));

const ATTEMPTS_FOR_TESTS: usize = 4;

const TEST_SCHEMA: &[Migration] = &[Migration::new(
    "0001",
    "storage_kernel",
    "
            CREATE TABLE counters (
                id TEXT PRIMARY KEY NOT NULL,
                value INTEGER NOT NULL
            );

            CREATE TABLE unrelated_writes (
                id TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            );

            CREATE TABLE counter_notes (
                id TEXT PRIMARY KEY NOT NULL,
                counter_id TEXT NOT NULL REFERENCES counters(id)
            );

            CREATE TABLE hot_row (
                id TEXT PRIMARY KEY NOT NULL,
                cursor INTEGER NOT NULL,
                health_state TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE issues (
                id TEXT PRIMARY KEY NOT NULL,
                project_id TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE search_outbox (
                id TEXT PRIMARY KEY NOT NULL,
                source_table TEXT NOT NULL,
                source_id TEXT NOT NULL,
                content_type TEXT NOT NULL,
                op TEXT NOT NULL CHECK (op IN ('upsert', 'delete')),
                status TEXT NOT NULL CHECK (status IN ('pending', 'applied')),
                created_at INTEGER NOT NULL
            );

            CREATE INDEX idx_search_outbox_status_created
                ON search_outbox(status, created_at);

            CREATE TRIGGER search_issues_insert AFTER INSERT ON issues BEGIN
                INSERT INTO search_outbox(
                    id, source_table, source_id, content_type, op, status, created_at
                )
                VALUES (
                    'search:' || NEW.id || ':' || NEW.updated_at,
                    'issues',
                    NEW.id,
                    'issue',
                    'upsert',
                    'pending',
                    NEW.updated_at
                );
            END;
        ",
)];

async fn test_db() -> DbResult<LocalDb> {
    let temp = tempdir()?;
    let path = temp.keep().join("cairn-turso-test.db");
    let db = LocalDb::open(path).await?;
    MigrationRunner::new(TEST_SCHEMA.to_vec()).run(&db).await?;
    Ok(db)
}

async fn query_i64(db: &LocalDb, sql: &'static str) -> DbResult<i64> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("missing integer row".to_string()))?;
            row.i64(0)
        })
    })
    .await
}

async fn query_text(db: &LocalDb, sql: &'static str) -> DbResult<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("missing text row".to_string()))?;
            row.text(0)
        })
    })
    .await
}

const RUNAWAY_COUNT: &str =
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";

const TEST_READ_BOUND: Duration = Duration::from_millis(200);

fn read_bound_exceeded(error: &DbError) -> (Caller, Duration, Arc<str>) {
    match error {
        DbError::ReadBoundExceeded {
            caller,
            elapsed,
            statement,
            ..
        } => (*caller, *elapsed, statement.clone()),
        other => panic!("expected ReadBoundExceeded, got {other:?}"),
    }
}

async fn assert_checkpoint_wins(db: &LocalDb) {
    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(200)),
        )
        .await
        .unwrap();
    assert!(report.drain.drained && report.succeeded(), "{report}");
}

const AD_HOC_REQUESTER: &str = "cairn://p/proj/1/1/builder";

fn ad_hoc(bound: Duration) -> AdHocRead {
    AdHocRead {
        bound,
        on_behalf_of: Some(AD_HOC_REQUESTER.into()),
    }
}

async fn run_ad_hoc(db: &LocalDb, read: AdHocRead, sql: &'static str) -> DbResult<()> {
    staged_ad_hoc(db, read, &Arc::default(), vec![sql])
        .await
        .map(|read| read.value)
}

fn staged_ad_hoc<'s>(
    db: &'s LocalDb,
    read: AdHocRead,
    attempts: &Arc<AtomicUsize>,
    stages: Vec<&'static str>,
) -> DbCall<'s, AdHoc<()>> {
    let attempts = attempts.clone();
    db.read_ad_hoc(read, move |conn| {
        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
        let sql = stages[attempt.min(stages.len() - 1)];
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            rows.next().await?;
            Ok(())
        })
    })
}

const ENDLESS_THEN_QUICK: &[&str] = &[RUNAWAY_COUNT, "SELECT 1"];

fn spawn_staged(
    db: &Arc<LocalDb>,
    read: AdHocRead,
    attempts: &Arc<AtomicUsize>,
    stages: &'static [&'static str],
) -> tokio::task::JoinHandle<DbResult<AdHoc<()>>> {
    let db = db.clone();
    let attempts = attempts.clone();
    tokio::spawn(async move { staged_ad_hoc(&db, read, &attempts, stages.to_vec()).await })
}

fn live_pooled_writes(db: &LocalDb) -> usize {
    db.gate
        .lock()
        .live
        .values()
        .filter(|live| live.kind == HolderKind::PooledWrite)
        .count()
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        sleep(Duration::from_millis(5)).await;
    }
}

fn parked_write(
    db: &Arc<LocalDb>,
    release: &Arc<Semaphore>,
    id: &'static str,
) -> tokio::task::JoinHandle<DbResult<()>> {
    let (db, release) = (db.clone(), release.clone());
    tokio::spawn(async move {
        db.write(move |conn| {
            let release = release.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO counters(id, value) VALUES (?1, 1)", (id,))
                    .await?;
                release.acquire().await.expect("open").forget();
                Ok(())
            })
        })
        .await
    })
}

fn held_attempt() -> (CheckpointAttempt, Arc<Notify>, std::sync::mpsc::Sender<()>) {
    let entered = Arc::new(Notify::new());
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let attempt: CheckpointAttempt = {
        let entered = entered.clone();
        Arc::new(move |_conn| {
            entered.notify_one();
            let _ = released.lock().unwrap().recv();
            Ok(())
        })
    };
    (attempt, entered, release)
}

const UNREACHED: AttemptBounds = AttemptBounds {
    slow_after: Duration::from_secs(86_400),
    backstop: Duration::from_secs(2 * 86_400),
};
