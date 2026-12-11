//! The daily stop and wake-cohort readings documented in
//! `docs/execution-lifecycle-map.md`, run against the migrated private chain.

use chrono::{FixedOffset, TimeZone};
use turso::Value;

use super::{LocalDb, RowExt};

/// Verbatim from the lifecycle map's daily stop reading.
const DAILY_STOPS_SQL: &str = "SELECT count(*) AS value FROM (
  SELECT DISTINCT runner_id, loss_decision_id, membership_id
  FROM queue_turn_stops
  WHERE project_id = :project_id AND runner_id = :runner_id
    AND stopped_at >= :from AND stopped_at < :to
    AND cause = 'seat_displacement' AND seated_external_at_decision > 0
) HAVING (
  SELECT COALESCE(sum(min(observed_through, :to) - max(started_at, :from)), 0)
  FROM queue_coverage WHERE runner_id = :runner_id
    AND started_at < :to AND observed_through > :from
) * 20 >= (:to - :from) * 19;";

/// The wake cohort as the map words it: rows grouped by the day containing
/// `ready_at`, completed waits as `seated_at - ready_at`, closure reported
/// separately, and still-open intervals censored at the reading time.
const WAKE_COHORT_SQL: &str = "SELECT
  count(seated_at),
  COALESCE(sum(seated_at - ready_at), 0),
  sum(CASE WHEN seated_at IS NULL AND closed_at IS NOT NULL THEN 1 ELSE 0 END),
  sum(CASE WHEN seated_at IS NULL AND closed_at IS NULL THEN 1 ELSE 0 END),
  COALESCE(sum(CASE WHEN seated_at IS NULL AND closed_at IS NULL THEN :reading - ready_at END), 0)
  FROM queue_unseated_wakes
  WHERE project_id = :project_id AND runner_id = :runner_id
    AND ready_at >= :from AND ready_at < :to";

const WAKE_ROWS_SQL: &str = "SELECT membership_id,
  CASE WHEN seated_at IS NOT NULL THEN 'seated'
       WHEN closed_at IS NOT NULL THEN 'closed' ELSE 'open' END,
  CASE WHEN seated_at IS NOT NULL THEN seated_at - ready_at
       WHEN closed_at IS NOT NULL THEN closed_at - ready_at
       ELSE :reading - ready_at END
  FROM queue_unseated_wakes
  WHERE project_id = :project_id AND runner_id = :runner_id
    AND ready_at >= :from AND ready_at < :to
  ORDER BY ready_at";

/// 2026-12-09 in America/Los_Angeles (PST, UTC-8), as Unix seconds.
fn pacific_day() -> (i64, i64) {
    let from = FixedOffset::west_opt(8 * 3600)
        .unwrap()
        .with_ymd_and_hms(2026, 12, 9, 0, 0, 0)
        .unwrap()
        .timestamp();
    (from, from + 86_400)
}

fn named(pairs: &[(&str, Value)]) -> Vec<(String, Value)> {
    pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect()
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

async fn private_db(name: &str) -> (tempfile::TempDir, LocalDb) {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join(format!("{name}.db")))
        .await
        .unwrap();
    (temp, db)
}

async fn decision(db: &LocalDb, seq: i64, at: i64) {
    db.execute(
        "INSERT INTO queue_decisions(seq,runner_id,observed_at,cause,cap,prior_seated_external,seated_external)
         VALUES(?1,'r1',?2,'settle',2,1,1)",
        (seq, at),
    )
    .await
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn stop(
    db: &LocalDb,
    turn: &str,
    runner: &str,
    project: &str,
    member: &str,
    loss: i64,
    at: i64,
    cause: &str,
    waiters: i64,
) {
    db.execute(
        "INSERT OR IGNORE INTO queue_turn_stops(turn_id,runner_id,project_id,membership_id,
           loss_decision_id,stopped_at,cause,seated_external_at_decision)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        (
            turn.to_string(),
            runner.to_string(),
            project.to_string(),
            member.to_string(),
            loss,
            at,
            cause.to_string(),
            waiters,
        ),
    )
    .await
    .unwrap();
}

async fn coverage(db: &LocalDb, rows: &[(&str, i64, i64)]) {
    db.execute("DELETE FROM queue_coverage", ()).await.unwrap();
    for (runner, started, through) in rows {
        db.execute(
            "INSERT INTO queue_coverage(runner_id,started_at,observed_through) VALUES(?1,?2,?3)",
            (runner.to_string(), *started, *through),
        )
        .await
        .unwrap();
    }
}

async fn daily_stops(db: &LocalDb, project: &str, from: i64, to: i64) -> Option<i64> {
    db.query_opt(
        DAILY_STOPS_SQL,
        named(&[
            (":project_id", text(project)),
            (":runner_id", text("r1")),
            (":from", Value::Integer(from)),
            (":to", Value::Integer(to)),
        ]),
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

/// One displacement is counted once however many jobs' turns it stopped; own
/// slice trades, a mover demoting its own entry, decisions that left no waiter
/// seated, other projects, runners and days are not counted; and a reading
/// exists only when this runner's intervals, clipped to the day and summed,
/// cover 95 percent of it, so an observed zero differs from no data. Spans
/// split by a twenty-minute restart add up; six hours asleep voids the day.
#[tokio::test]
async fn daily_stop_reading_counts_covered_distinct_displacements() {
    let (_temp, db) = private_db("stops").await;
    let (from, to) = pacific_day();
    for (turn, runner, project, member, loss, at, cause, waiters) in [
        // Two jobs of one membership stopped by one loss decision.
        (
            "t1",
            "r1",
            "p1",
            "m1",
            10,
            from + 100,
            "seat_displacement",
            2,
        ),
        (
            "t2",
            "r1",
            "p1",
            "m1",
            10,
            from + 160,
            "seat_displacement",
            2,
        ),
        (
            "t3",
            "r1",
            "p1",
            "m2",
            10,
            from + 200,
            "seat_displacement",
            1,
        ),
        ("t4", "r1", "p1", "m3", 11, from + 300, "own_slice_trade", 3),
        ("t10", "r1", "p1", "m9", 17, from + 350, "self_demotion", 2),
        // A cap cut that took every waiter first.
        (
            "t5",
            "r1",
            "p1",
            "m4",
            12,
            from + 400,
            "seat_displacement",
            0,
        ),
        ("t6", "r1", "p1", "m5", 13, to, "seat_displacement", 1),
        ("t7", "r1", "p1", "m6", 14, from - 1, "seat_displacement", 1),
        (
            "t8",
            "r1",
            "p2",
            "m7",
            15,
            from + 500,
            "seat_displacement",
            1,
        ),
        (
            "t9",
            "r2",
            "p1",
            "m8",
            16,
            from + 600,
            "seat_displacement",
            1,
        ),
    ] {
        stop(&db, turn, runner, project, member, loss, at, cause, waiters).await;
    }
    // A replayed outbox publication of t1 is ignored by the ledger's key.
    stop(
        &db,
        "t1",
        "r1",
        "p1",
        "m1",
        10,
        from + 100,
        "seat_displacement",
        2,
    )
    .await;

    let mut readings = Vec::new();
    for (label, spans) in [
        ("none", vec![]),
        // 82,079 covered seconds, one short of 95 percent.
        ("stale", vec![("r1", from - 600, to - 4_321)]),
        ("threshold", vec![("r1", from + 4_320, to + 60)]),
        (
            "restart_20m",
            vec![
                ("r1", from - 600, from + 30_000),
                ("r1", from + 31_200, to + 60),
            ],
        ),
        (
            "asleep_6h",
            vec![
                ("r1", from - 600, from + 20_000),
                ("r1", from + 41_600, to + 60),
            ],
        ),
        ("other_runner", vec![("r2", from - 600, to + 60)]),
        ("full", vec![("r1", from - 600, to + 60)]),
        ("exact", vec![("r1", from, to)]),
    ] {
        coverage(&db, &spans).await;
        readings.push((label, daily_stops(&db, "p1", from, to).await));
    }
    let quiet = daily_stops(&db, "p3", from, to).await;
    println!("daily stop readings: {readings:?}; covered quiet project: {quiet:?}");

    assert_eq!(
        readings,
        vec![
            ("none", None),
            ("stale", None),
            ("threshold", Some(2)),
            ("restart_20m", Some(2)),
            ("asleep_6h", None),
            ("other_runner", None),
            ("full", Some(2)),
            ("exact", Some(2)),
        ]
    );
    assert_eq!(
        quiet,
        Some(0),
        "a covered day with no stops is an observed zero"
    );
}

/// Seated, closed and still-open wake intervals are reported apart: only
/// seated rows are completed waits, a closure is counted on its own, and an
/// open interval is censored at the reading time.
#[tokio::test]
async fn wake_cohort_separates_seated_closed_and_open_intervals() {
    let (_temp, db) = private_db("wakes").await;
    let (from, to) = pacific_day();
    let reading = from + 50_000;
    for seq in 1..=7 {
        decision(&db, seq, from).await;
    }
    for (project, member, cycle, ready, seated, closed) in [
        ("p1", "m1", 1, from + 100, Some(from + 400), None),
        // Seated at the wake itself, as the runtime records it.
        ("p1", "m2", 2, from + 200, Some(from + 200), None),
        ("p1", "m3", 3, from + 300, None, Some(from + 900)),
        ("p1", "m4", 4, from + 1000, None, None),
        // A second wait cycle of the same membership.
        ("p1", "m1", 5, from + 2000, Some(from + 2600), None),
        // Ready the previous day: still open, but not in this day's cohort.
        ("p1", "m5", 6, from - 10, None, None),
        ("p2", "m6", 7, from + 100, Some(from + 150), None),
    ] {
        db.execute(
            "INSERT INTO queue_unseated_wakes(runner_id,project_id,membership_id,wait_cycle,ready_at,seated_at,closed_at)
             VALUES('r1',?1,?2,?3,?4,?5,?6)",
            (
                project.to_string(),
                member.to_string(),
                cycle as i64,
                ready,
                seated.map_or(Value::Null, Value::Integer),
                closed.map_or(Value::Null, Value::Integer),
            ),
        )
        .await
        .unwrap();
    }
    let params = || {
        named(&[
            (":project_id", text("p1")),
            (":runner_id", text("r1")),
            (":from", Value::Integer(from)),
            (":to", Value::Integer(to)),
            (":reading", Value::Integer(reading)),
        ])
    };
    let cohort = db
        .query_one(WAKE_COHORT_SQL, params(), |row| {
            Ok((
                row.i64(0)?,
                row.i64(1)?,
                row.i64(2)?,
                row.i64(3)?,
                row.i64(4)?,
            ))
        })
        .await
        .unwrap();
    let rows = db
        .query_all(WAKE_ROWS_SQL, params(), |row| {
            Ok((row.text(0)?, row.text(1)?, row.i64(2)?))
        })
        .await
        .unwrap();
    println!("wake cohort (seated, seated_wait_sum, closed, open, open_censored_sum): {cohort:?}");
    println!("wake rows: {rows:?}");

    assert_eq!(cohort, (3, 900, 1, 1, 49_000));
    let rows: Vec<_> = rows
        .iter()
        .map(|(member, outcome, span)| (member.as_str(), outcome.as_str(), *span))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("m1", "seated", 300),
            ("m2", "seated", 0),
            ("m3", "closed", 600),
            ("m4", "open", 49_000),
            ("m1", "seated", 600),
        ]
    );
}

/// Pruning deletes `queue_decisions` rows on every settle. The engine's
/// foreign-key counter finds a child only through an index on exactly its key
/// column; a composite primary key leading with that column is scanned, which
/// would walk the whole child table per deleted decision.
#[tokio::test]
async fn deleting_a_queue_decision_seeks_every_child() {
    let (_temp, db) = private_db("decision-delete").await;
    let program = db
        .query_all(
            "EXPLAIN DELETE FROM queue_decisions WHERE seq = 1",
            (),
            |row| Ok((row.text(1)?, row.text(7)?)),
        )
        .await
        .unwrap();
    let scans: Vec<_> = program
        .iter()
        .filter(|(opcode, _)| opcode == "Rewind")
        .collect();
    assert!(scans.is_empty(), "a child is scanned: {program:#?}");
    for index in [
        "idx_queue_seat_losses_decision",
        "idx_queue_thread_pressure_seq",
        "idx_queue_unseated_wakes_cycle",
    ] {
        assert!(
            program
                .iter()
                .any(|(opcode, comment)| opcode == "OpenRead" && comment.contains(index)),
            "{index} is not sought: {program:#?}"
        );
    }
}
