use std::sync::Arc;
use std::time::Duration;

use tokio::time::sleep;

use super::super::checkpoint::observer::CHECKPOINT_LIFECYCLE_PREFIX;
use super::super::LocalDb;
use super::{held_attempt, test_db, DRAIN_BUDGET, UNREACHED};

fn lifecycle_events(db: &LocalDb) -> Vec<serde_json::Value> {
    let observer = db.checkpoint_observer.get().expect("observed");
    let lines = observer.lines.lock().unwrap();
    lines
        .iter()
        .map(|line| {
            let json = line
                .strip_prefix(CHECKPOINT_LIFECYCLE_PREFIX)
                .expect("every line carries the protocol prefix");
            serde_json::from_str(json).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn an_observed_pass_heartbeats_while_its_checkpoint_is_pending() {
    let db = Arc::new(test_db().await.unwrap());
    tokio::time::pause();
    db.observe_checkpoints();
    let (attempt, entered, release) = held_attempt();
    let checkpointing = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint_bounded(1, Duration::ZERO, DRAIN_BUDGET, UNREACHED, attempt)
                .await
                .unwrap()
        })
    };
    entered.notified().await;
    let mut cancelled = Box::pin(db.query_all("SELECT 0", (), |row| Ok(row.get::<i64>(0)?)));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    assert_eq!(db.gate.lock().admission_waiters.len(), 1);
    drop(cancelled);
    assert!(db.gate.lock().admission_waiters.is_empty());
    let mut read = Box::pin(db.query_all("SELECT 1", (), |row| Ok(row.get::<i64>(0)?)));
    assert!(futures_util::poll!(&mut read).is_pending());
    assert_eq!(db.gate.lock().admission_waiters.len(), 1);
    sleep(Duration::from_millis(3_500)).await;
    let while_pending = lifecycle_events(&db);
    release.send(()).unwrap();
    assert!(checkpointing.await.unwrap().succeeded());
    assert_eq!(read.await.unwrap(), vec![1]);
    assert!(db.gate.lock().admission_waiters.is_empty());
    sleep(Duration::from_millis(1_500)).await;
    let events = lifecycle_events(&db);

    assert_eq!(events[0]["event"], "ready");
    assert_eq!(events[0]["phase"], "monitor");
    assert!(events.iter().all(|e| e["version"] == 1));
    assert!(events
        .iter()
        .all(|e| e["owner_id"] == events[0]["owner_id"]));
    let start = events.iter().find(|e| e["event"] == "start").unwrap();
    let pass = start["pass_id"].clone();
    assert!(pass.is_string());
    assert!(start["phase"].as_str().unwrap().contains("lifecycle.rs:"));

    let running: Vec<_> = while_pending
        .iter()
        .filter(|e| e["event"] == "heartbeat" && e["pass_id"] == pass)
        .collect();
    assert!(running.len() >= 3, "{while_pending:#?}");
    assert!(running.iter().all(|e| e["outcome"] == "running"
        && e["in_engine"] == true
        && e["started_unix_ms"] == start["started_unix_ms"]));
    let elapsed: Vec<u64> = running
        .iter()
        .map(|e| e["elapsed_ms"].as_u64().unwrap())
        .collect();
    assert!(elapsed.windows(2).all(|w| w[0] < w[1]), "{elapsed:?}");
    assert!(*elapsed.last().unwrap() >= 2_000, "{elapsed:?}");

    let end_at = events.iter().position(|e| e["event"] == "end").unwrap();
    assert_eq!(events[end_at]["pass_id"], pass);
    assert_eq!(events[end_at]["outcome"], "succeeded");
    assert_eq!(events[end_at]["in_engine"], false);
    assert!(events[end_at]["gate_closed_ms"].as_u64().unwrap() >= 3500);
    let waiter = &events[end_at]["longest_pending_waiter"];
    assert_eq!(waiter["kind"], "pooled_read");
    assert!(waiter["caller"].as_str().unwrap().contains("lifecycle.rs:"));
    assert!(waiter["wait_ms"].as_u64().unwrap() >= 3500);
    let after = &events[end_at + 1..];
    assert!(after.iter().all(|e| e["pass_id"].is_null()));
    assert!(after
        .iter()
        .any(|e| e["event"] == "heartbeat" && e["outcome"] == "idle"));
}

#[tokio::test]
async fn a_cancelled_pass_ends_failed_and_reports_the_engine_until_it_leaves() {
    let db = Arc::new(test_db().await.unwrap());
    tokio::time::pause();
    db.observe_checkpoints();
    let (attempt, entered, release) = held_attempt();
    let checkpointing = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint_bounded(1, Duration::ZERO, DRAIN_BUDGET, UNREACHED, attempt)
                .await
        })
    };
    entered.notified().await;
    checkpointing.abort();
    assert!(checkpointing.await.unwrap_err().is_cancelled());
    sleep(Duration::from_millis(1_500)).await;
    let cancelled = lifecycle_events(&db);
    let end_at = cancelled.iter().position(|e| e["event"] == "end").unwrap();
    assert_eq!(cancelled[end_at]["outcome"], "failed");
    assert_eq!(cancelled[end_at]["in_engine"], true);
    let idle_in_engine = &cancelled[end_at + 1..];
    assert!(!idle_in_engine.is_empty());
    assert!(idle_in_engine
        .iter()
        .all(|e| e["outcome"] == "idle" && e["in_engine"] == true));

    release.send(()).unwrap();
    for _ in 0..10_000 {
        if !db.checkpoint_in_flight() {
            break;
        }
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(!db.checkpoint_in_flight());
    sleep(Duration::from_millis(1_500)).await;
    let last = lifecycle_events(&db).pop().unwrap();
    assert_eq!(last["outcome"], "idle");
    assert_eq!(last["in_engine"], false);
}

#[tokio::test]
async fn every_pass_on_an_observed_database_reports_its_call_site() {
    let unobserved = test_db().await.unwrap();
    assert!(unobserved
        .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap()
        .succeeded());
    assert!(unobserved.checkpoint_observer.get().is_none());

    let db = Arc::new(test_db().await.unwrap());
    db.observe_checkpoints();
    db.observe_checkpoints();
    let line = line!() + 1;
    let pass = db.checkpoint(1, Duration::ZERO, DRAIN_BUDGET);
    let report = pass.await.unwrap();
    assert!(report.succeeded(), "{report}");
    let events = lifecycle_events(&db);
    assert_eq!(events.iter().filter(|e| e["event"] == "ready").count(), 1);
    let start = events.iter().find(|e| e["event"] == "start").unwrap();
    let end = events.iter().find(|e| e["event"] == "end").unwrap();
    assert_eq!(start["pass_id"], end["pass_id"]);
    assert_eq!(start["phase"], format!("{}:{line}", file!()));
    assert_eq!(end["phase"], start["phase"]);
    assert_eq!(end["outcome"], "succeeded");

    db.stop_observing_checkpoints();
    let stopped = lifecycle_events(&db).len();
    assert_eq!(lifecycle_events(&db)[stopped - 1]["event"], "stopped");
    db.checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert_eq!(lifecycle_events(&db).len(), stopped);
}
