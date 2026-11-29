use tempfile::{tempdir, TempDir};

use super::*;

const NOW: i64 = 1_800_000_000;

async fn private_db() -> (TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("census.db"))
        .await
        .unwrap();
    (temp, db)
}

async fn bare_db() -> (TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("bare.db")).await.unwrap();
    (temp, db)
}

/// `count` rows of `width`-byte text, ids `start, start + step, ...`.
async fn fill(db: &LocalDb, table: &str, start: i64, step: i64, count: i64, width: usize) {
    let value = "x".repeat(width);
    let mut id = start;
    let mut left = count;
    while left > 0 {
        let batch = left.min(400);
        let rows: Vec<String> = (0..batch)
            .map(|i| format!("({}, '{value}')", id + i * step))
            .collect();
        db.execute_script(format!(
            "INSERT INTO {table}(id, body) VALUES {}",
            rows.join(", ")
        ))
        .await
        .unwrap();
        id += batch * step;
        left -= batch;
    }
}

/// Exact rows and payload, by the same definition the census estimates.
async fn exact_of(db: &LocalDb, table: &str) -> (i64, i64) {
    let payload = payload_expr(&columns(db, table).await.unwrap());
    db.query_opt(
        format!("SELECT count(*), coalesce(sum({payload}), 0) FROM {table}"),
        (),
        |row| Ok((row.i64(0)?, row.i64(1)?)),
    )
    .await
    .unwrap()
    .unwrap()
}

fn within(estimate: i64, actual: i64, tolerance: f64) -> bool {
    ((estimate - actual) as f64).abs() <= tolerance * actual as f64
}

#[test]
fn payload_counts_text_and_blob_bytes_numbers_and_a_header() {
    let columns = [Column::new("id", "INTEGER"), Column::new("body", "TEXT")];
    assert_eq!(
        payload_expr(&columns),
        "6 + (CASE WHEN \"id\" IS NULL THEN 0 ELSE 4 END) + coalesce(length(CAST(\"body\" AS BLOB)), 0)"
    );
}

#[test]
fn strata_scale_each_window_by_its_density_and_width() {
    let stratum = |start: i64, density: Option<f64>, rows: i64, bytes: i64| Stratum {
        start,
        end: start + 100,
        rows: (0..rows).map(|i| (start + i, bytes)).collect(),
        density,
    };
    // Dense, half-full, empty, and one whose window could not measure a
    // density, which takes the mean of the others (0.5).
    let (rows, bytes, newest) = estimate(&[
        stratum(0, Some(1.0), 10, 10),
        stratum(100, Some(0.5), 10, 30),
        stratum(200, Some(0.0), 0, 0),
        stratum(300, None, 1, 20),
    ]);
    assert_eq!(rows, 100.0 + 50.0 + 0.0 + 50.0);
    assert_eq!(bytes, 100.0 * 10.0 + 50.0 * 30.0 + 50.0 * 20.0);
    assert_eq!(newest, Some(20.0));
}

#[test]
fn an_interval_read_whole_counts_its_rows_and_a_cut_one_ends_on_its_last() {
    let rows = |ids: &[i64]| ids.iter().map(|id| (*id, 1)).collect::<Vec<_>>();
    // Three rows in [100, 400), under the limit: the interval was read whole.
    assert_eq!(
        interval_density(100, 400, 8, &rows(&[150, 250, 350])),
        3.0 / 300.0
    );
    // The limit cut the read at rowid 103: four rows over [100, 103].
    assert_eq!(
        interval_density(100, 400, 4, &rows(&[100, 101, 102, 103])),
        1.0
    );
    // From a starting row, density is gaps: 3 gaps over 30 rowids.
    assert_eq!(gap_density(&rows(&[10, 20, 30, 40])), Some(0.1));
    assert_eq!(gap_density(&rows(&[10])), None);
}

#[tokio::test]
async fn a_small_table_is_read_whole_and_reported_exactly() {
    let (_temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE small(id INTEGER PRIMARY KEY, body TEXT); CREATE TABLE vacant(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "small", 1, 3, 40, 50).await;
    let mut clock = Clock::new();
    let measured = measure_table(&db, "small", 7, &mut clock).await.unwrap();
    assert!(measured.exact);
    assert_eq!(
        (measured.rows, measured.bytes),
        exact_of(&db, "small").await
    );
    assert_eq!((measured.low, measured.high), (Some(1), Some(118)));

    let vacant = measure_table(&db, "vacant", 7, &mut clock).await.unwrap();
    assert!(vacant.exact);
    assert_eq!((vacant.rows, vacant.bytes, vacant.high), (0, 0, None));
}

#[tokio::test]
async fn a_large_table_is_estimated_from_windows_without_reading_it() {
    let (_temp, db) = bare_db().await;
    db.execute_batch(
        "CREATE TABLE dense(id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE sparse(id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE evicted(id INTEGER PRIMARY KEY, body TEXT);",
    )
    .await
    .unwrap();
    db.execute_batch("CREATE TABLE scattered(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "dense", 1, 1, 6_000, 200).await;
    fill(&db, "sparse", 1, 7, 6_000, 200).await;
    // An upserted table: a fresh rowid per update leaves a few rows spread
    // over a huge rowid range.
    fill(&db, "scattered", 1, 25_000, 3_000, 200).await;
    // A journal whose oldest two thirds an evictor deleted.
    fill(&db, "evicted", 1, 1, 6_000, 200).await;
    db.execute("DELETE FROM evicted WHERE id <= 4000", ())
        .await
        .unwrap();

    for table in ["dense", "sparse", "evicted", "scattered"] {
        let mut clock = Clock::new();
        let measured = measure_table(&db, table, 11, &mut clock).await.unwrap();
        let (rows, bytes) = exact_of(&db, table).await;
        assert!(!measured.exact, "{table}");
        assert!(
            within(measured.rows, rows, 0.02),
            "{table}: {} rows estimated, {rows} actual",
            measured.rows
        );
        assert!(
            within(measured.bytes, bytes, 0.02),
            "{table}: {} bytes estimated, {bytes} actual",
            measured.bytes
        );
        assert!(
            // The survey's window, the newest row, one window per stratum.
            measured.sampled_rows as usize <= (STRATA as usize + 1) * MAX_WINDOW_ROWS + 1,
            "{table}: the sample is bounded whatever the table's size, sampled {}",
            measured.sampled_rows
        );
        assert!(
            clock.reads <= STRATA as u64 + 2,
            "{table}: {} reads",
            clock.reads
        );
    }
}

#[tokio::test]
async fn wide_rows_get_short_windows() {
    let (_temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE wide(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "wide", 1, 1, 400, 200_000).await;
    let mut clock = Clock::new();
    let measured = measure_table(&db, "wide", 3, &mut clock).await.unwrap();
    assert!(!measured.exact);
    // A row wider than a window is read alone, and the table's byte budget
    // buys the minimum strata: one row to learn the width, the newest row,
    // and a one-row window per stratum.
    assert_eq!(
        (measured.sampled_rows, measured.strata),
        (2 + MIN_STRATA as u32, MIN_STRATA as u32)
    );
    let (rows, bytes) = exact_of(&db, "wide").await;
    assert!(within(measured.rows, rows, 0.02));
    assert!(within(measured.bytes, bytes, 0.02));
}

/// The oldest rows of a table can be far narrower than its newest. Windows
/// are sized by the mean width of every row read so far, so the first window
/// to meet the wide rows can read a run of them, and every window after it is
/// shorter.
#[tokio::test]
async fn windows_after_a_run_of_wide_rows_are_shorter() {
    let (_temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE widening(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "widening", 1, 1, 200, 100).await;
    fill(&db, "widening", 201, 1, 200, 100_000).await;
    let mut clock = Clock::new();
    let measured = measure_table(&db, "widening", 9, &mut clock).await.unwrap();
    assert!(!measured.exact);
    // 64 narrow rows from the start and the newest row, then windows that
    // would each read 64 rows had none of them shrunk.
    let full = 64 + 1 + 64 * measured.strata;
    assert!(
        measured.sampled_rows < full,
        "sampled {} of {full}",
        measured.sampled_rows
    );
    let (_, bytes) = exact_of(&db, "widening").await;
    assert!(
        within(measured.bytes, bytes, 0.5),
        "{} bytes estimated, {bytes} actual",
        measured.bytes
    );
}

/// One huge newest row among narrow ones is one row of the sample, not its
/// width: on 11-13 a 780 KB newest row cut `execution_queue`'s sample to the
/// minimum strata of one row each.
#[tokio::test]
async fn one_huge_newest_row_does_not_cut_the_sample_to_a_row_per_stratum() {
    let (_temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE journal(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "journal", 1, 1, 2_000, 1_000).await;
    fill(&db, "journal", 2_001, 1, 1, 700_000).await;
    let mut clock = Clock::new();
    let measured = measure_table(&db, "journal", 5, &mut clock).await.unwrap();
    assert!(!measured.exact);
    assert!(
        measured.strata > MIN_STRATA as u32 && measured.estimate_rows > 3 * MIN_STRATA as u32,
        "{} strata read {} rows",
        measured.strata,
        measured.estimate_rows
    );
    let (rows, _) = exact_of(&db, "journal").await;
    assert!(within(measured.rows, rows, 0.05));
}

fn sampled(rows: i64, bytes: i64, low: i64, high: i64, sampled: u32) -> TableCensus {
    TableCensus {
        table: "t".to_string(),
        low_water: Some(low),
        high_water: Some(high),
        rows,
        bytes,
        sampled_rows: sampled,
        estimate_rows: sampled,
        ..TableCensus::default()
    }
}

/// A sampled table's density and row width are each the median of the last
/// days' samples, applied to today's span. One stray day does not move the
/// figure; it is marked shifting instead. An exact table carries nothing.
#[test]
fn sampled_estimates_settle_on_the_median_of_the_last_days() {
    let mut first = sampled(500, 50_000, 1, 1_000, 40);
    settle(&mut first, &[]);
    assert_eq!((first.rows, first.bytes), (500, 50_000));
    assert_eq!((first.day_rows, first.day_bytes), (Some(500), Some(50_000)));
    assert_eq!(
        (first.confidence, first.settled_days),
        (Confidence::Provisional, 1)
    );

    // The next day the span moved up by 1,000 rowids (an eviction) and the
    // windows read denser, wider rows: the median of two days is their mean.
    let mut second = sampled(1_000, 300_000, 1_001, 2_000, 40);
    settle(&mut second, &[&first]);
    assert_eq!(second.rows, 750);
    assert_eq!(second.bytes, 750 * 200);
    assert_eq!(second.day_rows, Some(1_000));

    // Five ordinary days, then one whose windows read rows ten times wider:
    // the median holds, and the figure says it may be shifting.
    let ordinary: Vec<TableCensus> = (0..5)
        .map(|_| {
            let mut day = sampled(500, 50_000, 1_001, 2_000, 40);
            day.day_rows = Some(500);
            day.day_bytes = Some(50_000);
            day
        })
        .collect();
    let history: Vec<&TableCensus> = ordinary.iter().collect();
    let mut stray = sampled(500, 500_000, 1_001, 2_000, 40);
    settle(&mut stray, &history);
    assert_eq!((stray.rows, stray.bytes), (500, 50_000));
    assert_eq!(stray.confidence, Confidence::Shifting);
    assert_eq!(stray.settled_days, 6);

    let mut steady = sampled(520, 52_000, 1_001, 2_000, 40);
    settle(&mut steady, &history);
    assert_eq!(steady.confidence, Confidence::Settled);

    let mut exact = sampled(10, 100, 1, 10, 10);
    exact.exact = true;
    settle(&mut exact, &[&second]);
    assert_eq!(
        (exact.rows, exact.day_rows, exact.confidence),
        (10, None, Confidence::Exact)
    );
}

/// Two consecutive censuses of the same data, each landing its windows
/// elsewhere, agree on the payload total within 15%: the second settles on
/// the median of both days rather than restarting from its own windows.
#[tokio::test]
async fn two_consecutive_censuses_of_the_same_data_agree_within_15_percent() {
    let (temp, db) = bare_db().await;
    db.execute_batch(
        "CREATE TABLE mixed(id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE gappy(id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE steady(id INTEGER PRIMARY KEY, body TEXT);",
    )
    .await
    .unwrap();
    // Runs of narrow rows broken by runs of wide ones, the shape that made a
    // day's windows land high or low.
    let mut id = 1;
    for run in 0..24 {
        let width = if run % 4 == 3 { 6_000 } else { 300 };
        fill(&db, "mixed", id, 1, 250, width).await;
        id += 250;
    }
    fill(&db, "gappy", 1, 13, 4_000, 900).await;
    fill(&db, "steady", 1, 1, 5_000, 400).await;

    let budget = Duration::from_secs(60);
    let first = take_after(&db, NOW, temp.path(), budget, &[])
        .await
        .unwrap();
    let second = take_after(
        &db,
        NOW + DAY_S,
        temp.path(),
        budget,
        std::slice::from_ref(&first),
    )
    .await
    .unwrap();
    let (a, b) = (first.payload_bytes as f64, second.payload_bytes as f64);
    assert!(
        (a - b).abs() / a.max(b) < 0.15,
        "{a} then {b}: {:?}",
        second
            .tables
            .iter()
            .map(|t| (&t.table, t.day_bytes, t.bytes))
            .collect::<Vec<_>>()
    );
}

#[test]
fn the_history_constant_pools_by_event_rows() {
    let first = HistoryCalibration {
        event_rows: 1_000,
        bytes_per_event_row: 2_000.0,
        pool_weight: 1_000.0,
        ..HistoryCalibration::default()
    };
    let mut second = HistoryCalibration {
        event_rows: 250,
        bytes_per_event_row: 3_000.0,
        ..HistoryCalibration::default()
    };
    second.pool(Some(&first));
    let carried = POOL_DECAY * 1_000.0;
    assert_eq!(second.day_bytes_per_event_row, 3_000.0);
    assert_eq!(
        second.bytes_per_event_row,
        (250.0 * 3_000.0 + carried * 2_000.0) / (250.0 + carried)
    );
    assert_eq!(second.pool_weight, 250.0 + carried);
}

#[tokio::test]
async fn a_declared_rowid_column_leaves_the_table_unsized() {
    let (_temp, db) = bare_db().await;
    db.execute_batch(
        "CREATE TABLE shadowed(rowid TEXT, value TEXT); INSERT INTO shadowed VALUES ('r', 'v');",
    )
    .await
    .unwrap();
    let measured = measure_table(&db, "shadowed", 1, &mut Clock::new())
        .await
        .unwrap();
    assert!(measured.rowid_hidden);
}

/// `(addr, opcode, p2)` of each instruction in `sql`'s compiled program.
async fn program(db: &LocalDb, sql: &str) -> Vec<(i64, String, i64)> {
    db.query_all(format!("EXPLAIN {sql}"), (), |row| {
        Ok((row.i64(0)?, row.text(1)?, row.i64(3)?))
    })
    .await
    .unwrap()
}

/// Whether a program loops over rows with no early exit: a `Next`/`Prev`
/// back-edge whose body has no `Goto` past it.
fn iterates_rows(program: &[(i64, String, i64)]) -> bool {
    program.iter().any(|(edge, op, start)| {
        (op == "Next" || op == "Prev")
            && !program
                .iter()
                .any(|(at, inner, to)| inner == "Goto" && (*start..*edge).contains(at) && to > edge)
    })
}

async fn query_plan(db: &LocalDb, sql: &str) -> String {
    db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), (), |row| row.text(3))
        .await
        .unwrap()
        .join("\n")
}

/// The bounds are seeks to either end of the table, and a window is a seek to
/// its first rowid: no census statement walks a table.
#[tokio::test]
async fn bounds_and_windows_seek_rather_than_scan() {
    let (_temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE big(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    let quoted = quote_identifier("big");
    for sql in [min_rowid_sql(&quoted), max_rowid_sql(&quoted)] {
        let program = program(&db, &sql).await;
        assert!(!iterates_rows(&program), "{sql}: {program:?}");
    }
    let window = window_sql(&quoted, "1");
    let plan = query_plan(&db, &window).await;
    assert!(plan.contains("SEARCH"), "{window}: {plan}");
    assert!(!plan.contains("SORT"), "{window}: {plan}");
    let program = program(&db, &window).await;
    assert!(
        program.iter().any(|(_, op, _)| op.starts_with("Seek")),
        "{program:?}"
    );
}

/// The calibration pages a run's events through the unique `(run_id,
/// sequence)` index: a two-column seek, so a page never walks the run's
/// earlier rows.
#[tokio::test]
async fn history_event_pages_seek_the_run_sequence_index() {
    let (_temp, db) = private_db().await;
    let sql = history_events_sql("1");
    let plan = query_plan(&db, &sql).await;
    assert!(plan.contains("idx_events_run_sequence"), "{plan}");
    assert!(!plan.contains("SORT"), "{plan}");
}

async fn seed_project(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES ('proj','ws','P','p','/nonexistent','main',1,1);",
    )
    .await
    .unwrap();
}

/// An issue created at `created`, resolved at `completed`, with one job, one
/// run, one session and `events` events of `event_bytes` text each, plus one
/// tool invocation.
async fn seed_issue(
    db: &LocalDb,
    n: i64,
    created: i64,
    completed: i64,
    events: i64,
    event_bytes: usize,
) {
    db.execute_script(format!(
        "INSERT INTO issues(id, project_id, number, title, status, completed_at, created_at, updated_at)
           VALUES ('i{n}','proj',{n},'T','merged',{completed},{created},{created});
         INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('x{n}','r','complete',{created});
         INSERT INTO jobs(id, execution_id, project_id, issue_id, status, created_at, updated_at)
           VALUES ('j{n}','x{n}','proj','i{n}','complete',{created},{created});
         INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r{n}','j{n}','proj','exited',{created},{created});"
    ))
    .await
    .unwrap();
    // Valid JSON: the home-prose index evaluates `json_type(data)` on insert.
    let data = format!(r#"{{"content":"{}"}}"#, "d".repeat(event_bytes));
    for sequence in 0..events {
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES (?1, ?2, ?3, ?3, 'assistant', ?4, ?3)",
            (
                format!("e{n}-{sequence}"),
                format!("r{n}"),
                sequence,
                data.clone(),
            ),
        )
        .await
        .unwrap();
    }
}

/// Deleted issues leave rowid gaps; the search for the lookback's first issue
/// must still end, on the first issue created at or after the cutoff.
#[tokio::test]
async fn the_lookback_search_ends_across_rowid_gaps() {
    let (_temp, db) = private_db().await;
    seed_project(&db).await;
    for n in 1..=40 {
        seed_issue(&db, n, n * 1_000, n * 1_000, 0, 0).await;
    }
    db.execute_script(
        "DELETE FROM runs; DELETE FROM jobs; DELETE FROM executions;
         DELETE FROM issues WHERE number BETWEEN 5 AND 9 OR number BETWEEN 21 AND 33 OR number = 40;",
    )
    .await
    .unwrap();
    let rowid_of = |number: i64| {
        let db = &db;
        async move {
            db.query_opt(
                "SELECT rowid FROM issues WHERE number = ?1",
                (number,),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let (low, high) = rowid_bounds(&db, "issues").await.unwrap();
    let (low, end) = (low.unwrap(), high.unwrap() + 1);
    for (cutoff, first) in [
        (0, Some(1)),
        (4_500, Some(10)),
        (20_001, Some(34)),
        (39_500, None),
    ] {
        let mut clock = Clock::new();
        let found = first_issue_created_after(&db, low, end, cutoff, &mut clock, deadline)
            .await
            .unwrap();
        let expected = match first {
            Some(number) => Some(rowid_of(number).await),
            None => None,
        };
        assert_eq!(found, expected, "cutoff {cutoff}");
        assert!(clock.reads < 16, "cutoff {cutoff}: {} reads", clock.reads);
    }
}

fn table(name: &str, rows: i64, bytes: i64, high: i64) -> TableCensus {
    TableCensus {
        table: name.to_string(),
        rule: rule_summary(name).0,
        high_water: Some(high),
        rows,
        bytes,
        ..TableCensus::default()
    }
}

fn census_at(taken_at: i64, tables: Vec<TableCensus>) -> CensusReport {
    CensusReport {
        taken_at,
        payload_bytes: tables.iter().map(|t| t.bytes).sum(),
        tables,
        tokens_per_day: Some(2e9),
        ..CensusReport::default()
    }
}

/// A growing table projects forward at its row trend times its row size; an
/// evicted journal inserts as fast but keeps a flat trend, so it projects
/// flat.
#[test]
fn the_projection_follows_kept_rows_not_inserted_ones() {
    let census = |day: i64| {
        census_at(
            NOW + day * DAY_S,
            vec![
                // 1,000 rows a day kept, 100 B each.
                table(
                    "events",
                    10_000 + day * 1_000,
                    (10_000 + day * 1_000) * 100,
                    10_000 + day * 1_000,
                ),
                // 50,000 rows a day inserted and evicted.
                table("effect_outbox", 50_000, 5_000_000, 50_000 + day * 50_000),
            ],
        )
    };
    let previous = vec![census(1), census(0)];
    assert_eq!(
        project(&census(1), &[census(0)]),
        None,
        "two censuses are not enough"
    );

    let projection = project(&census(2), &previous).unwrap();
    assert_eq!(projection.censuses, 3);
    assert_eq!(projection.span_days, 2.0);
    let events = projection
        .fastest
        .iter()
        .find(|t| t.table == "events")
        .unwrap();
    assert!(
        (events.bytes_per_day - 100_000.0).abs() < 1e-6,
        "{events:?}"
    );
    assert_eq!(events.projected_bytes, 1_200_000 + 9_000_000);
    let outbox = projection
        .fastest
        .iter()
        .find(|t| t.table == "effect_outbox")
        .unwrap();
    assert_eq!(outbox.bytes_per_day, 0.0);
    assert_eq!(outbox.projected_bytes, 5_000_000);
    // Packed history is archived by the evictor, so `events` grows under
    // `evict` beside the static outbox.
    assert_eq!(
        projection.by_rule["evict"].bytes_per_day,
        events.bytes_per_day
    );
    assert!(!projection.by_rule.contains_key("tiered"));
    // 100 KB a day against two billion tokens a day.
    assert!((projection.mb_per_billion_tokens.unwrap() - 0.05).abs() < 1e-9);
}

#[test]
fn censuses_older_than_the_lookback_do_not_enter_the_projection() {
    let census = |day: i64| census_at(NOW + day * DAY_S, vec![table("events", 1, 1, 1)]);
    assert_eq!(project(&census(0), &[census(-40), census(-50)]), None);
}

#[tokio::test]
async fn a_census_that_runs_out_of_time_names_what_it_did_not_reach() {
    let (temp, db) = private_db().await;
    let report = take_within(&db, NOW, temp.path(), Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(report.unmeasured.len(), report.tables.len());
    assert!(report.tables.iter().all(|t| t.error.is_some()));
    assert_eq!(report.payload_bytes, 0);
}

/// The rules that delete rows group their tables' backlog over budget and the
/// rowids they vacated; a kept table's rule is not among them.
#[test]
fn deleting_rules_report_their_backlog_and_their_deletions() {
    let mut chunks = table(
        "message_stream_chunks",
        11_000_000,
        1_400_000_000,
        11_500_000,
    );
    chunks.budget_mb = 256;
    chunks.vacated_per_day = Some(0.0);
    let mut streams = table("message_streams", 650_000, 160_000_000, 650_000);
    streams.budget_mb = 64;
    streams.vacated_per_day = Some(10.0);
    let rules = deleting_rules(&[chunks, streams, table("jobs", 1, 1, 1)]);
    assert_eq!(rules.len(), 1, "{rules:?}");
    let rule = &rules[0];
    assert_eq!(rule.rule, "evicted: terminal_streams");
    assert_eq!(rule.tables, ["message_stream_chunks", "message_streams"]);
    assert_eq!(rule.over_budget_bytes, 1_144_000_000 + 96_000_000);
    assert_eq!(rule.vacated_per_day, Some(10.0));
}

/// The census records the file's exact used and free bytes, and the budget
/// the runner holds them to.
#[tokio::test]
async fn the_census_measures_used_pages_exactly() {
    let (temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "t", 1, 1, 400, 2_000).await;
    fold(&db).await;
    let mut report = take_within(&db, NOW, temp.path(), Duration::from_secs(60))
        .await
        .unwrap();
    let (pages, free, size) = (
        report.page_count.unwrap(),
        report.freelist_count.unwrap(),
        report.page_size.unwrap(),
    );
    assert_eq!(report.used_bytes, Some((pages - free) * size));
    assert_eq!(report.free_bytes, Some(free * size));
    report.attach_budget(30_000_000_000);
    assert_eq!(report.summary(1)["budget_bytes"], 30_000_000_000i64);
}

#[test]
fn tables_over_their_budget_are_summarised() {
    let mut over = table("events", 10, 9_000_000_000, 10);
    over.budget_mb = 8_000;
    over.over_budget = true;
    let report = census_at(NOW, vec![over, table("jobs", 1, 1, 1)]);
    let summary = report.summary(1);
    assert_eq!(summary["over_budget"][0]["table"], "events");
    assert_eq!(summary["largest"].as_array().unwrap().len(), 1);
}

#[test]
fn a_clone_tool_refuses_a_live_directory_and_its_archive() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home");
    let cairn = home.join(".cairn");
    std::fs::create_dir_all(cairn.join("archive/objects")).unwrap();
    std::fs::create_dir_all(cairn.join("scratch/node")).unwrap();
    let moved = temp.path().join("moved-home");
    std::fs::create_dir_all(&moved).unwrap();
    let elsewhere = temp.path().join("Builds");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let live = live_directories(Some(home.clone()), None, None).unwrap();

    let refused = |path: PathBuf| live_directory_refusal(&path, &live).is_err();
    assert!(refused(cairn.join("cairn.db")), "the data directory");
    assert!(refused(cairn.join("archive/cairn.db")), "the archive");
    assert!(
        refused(cairn.join("archive/objects/cairn.db")),
        "beneath the archive"
    );
    assert!(
        refused(elsewhere.join("missing/cairn.db")),
        "an unresolvable directory fails closed"
    );
    assert!(!refused(cairn.join("scratch/node/cairn.db")), "scratch");
    assert!(!refused(elsewhere.join("cairn.db")), "another volume");

    // A sealed process's HOME has moved; its ceilings still name the live home.
    let ceilings = std::env::join_paths([&cairn]).unwrap();
    let sealed = live_directories(Some(moved), None, Some(ceilings)).unwrap();
    assert!(live_directory_refusal(&cairn.join("cairn.db"), &sealed).is_err());

    let explicit = live_directories(Some(temp.path().into()), Some(cairn.clone()), None).unwrap();
    assert!(live_directory_refusal(&cairn.join("cairn.db"), &explicit).is_err());

    assert!(
        live_directories(None, None, None).is_err(),
        "no HOME fails closed"
    );
}

/// The table that went unmeasured for a week (cairn/7252): small rows for two
/// thirds of its rowids, then rows thirty times wider with a few of 700 KB,
/// the newest among them, after days of censuses that saw only the small
/// rows. One huge newest row used to cut the sample to a row per stratum.
/// The day the rows grow, today's own sample sees it and the settled figure
/// is marked shifting; once the grown days are the median's majority, the
/// settled figure follows.
#[tokio::test]
async fn a_table_whose_rows_grew_is_flagged_the_day_they_grow_and_settles_on_them() {
    let (temp, db) = bare_db().await;
    db.execute_batch("CREATE TABLE journal(id INTEGER PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    fill(&db, "journal", 1, 1, 1_000, 2_000).await;
    let budget = Duration::from_secs(60);
    let mut previous: Vec<CensusReport> = Vec::new();
    for day in (1..=4).rev() {
        let report = take_after(&db, NOW - day * DAY_S, temp.path(), budget, &previous)
            .await
            .unwrap();
        previous.insert(0, report);
    }

    fill(&db, "journal", 1_001, 1, 499, 60_000).await;
    let huge = "x".repeat(700_000);
    for id in [1_100, 1_250, 1_400] {
        db.execute(
            "UPDATE journal SET body = ?1 WHERE id = ?2",
            (huge.clone(), id),
        )
        .await
        .unwrap();
    }
    db.execute(
        "INSERT INTO journal(id, body) VALUES (1500, ?1)",
        (huge.clone(),),
    )
    .await
    .unwrap();

    let (_, exact) = exact_of(&db, "journal").await;
    let within_2x = |bytes: i64| bytes * 2 >= exact && bytes <= exact * 2;
    let report = take_after(&db, NOW, temp.path(), budget, &previous)
        .await
        .unwrap();
    let journal = report.tables.iter().find(|t| t.table == "journal").unwrap();
    let day_bytes = journal.day_bytes.unwrap();
    assert!(
        within_2x(day_bytes),
        "{day_bytes} bytes sampled, {exact} exact: {journal:?}"
    );
    assert_eq!(journal.confidence, Confidence::Shifting, "{journal:?}");
    previous.insert(0, report);

    for day in 1..=3 {
        let report = take_after(&db, NOW + day * DAY_S, temp.path(), budget, &previous)
            .await
            .unwrap();
        previous.insert(0, report);
    }
    let journal = previous[0]
        .tables
        .iter()
        .find(|t| t.table == "journal")
        .unwrap();
    assert!(
        within_2x(journal.bytes),
        "{} bytes settled, {exact} exact: {journal:?}",
        journal.bytes
    );
}

async fn fold(db: &LocalDb) {
    let report = db
        .checkpoint(
            3,
            Duration::from_millis(250),
            crate::storage::DrainBudget::PRODUCTION,
        )
        .await
        .unwrap();
    assert!(report.succeeded(), "{report}");
}

/// The alarm that does not depend on the sampler: a file whose pages are
/// mostly payload no table accounts for. A declared `rowid` column leaves a
/// table unsized, so its overflow pages are exactly such payload.
#[tokio::test]
async fn a_file_mostly_of_unmeasured_payload_is_flagged() {
    let (temp, db) = bare_db().await;
    db.execute_batch(
        "CREATE TABLE seen(id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE hidden(rowid TEXT, body TEXT);",
    )
    .await
    .unwrap();
    fill(&db, "seen", 1, 1, 200, 5_000).await;
    fold(&db).await;
    let report = take_within(&db, NOW, temp.path(), Duration::from_secs(60))
        .await
        .unwrap();
    let unaccounted = report.unaccounted_bytes.unwrap();
    assert!(
        !report.mostly_unaccounted,
        "{unaccounted} unaccounted of {} payload",
        report.payload_bytes
    );

    let body = "y".repeat(50_000);
    for row in 0..60 {
        db.execute(
            "INSERT INTO hidden(rowid, body) VALUES (?1, ?2)",
            (row.to_string(), body.clone()),
        )
        .await
        .unwrap();
    }
    fold(&db).await;
    let report = take_within(&db, NOW, temp.path(), Duration::from_secs(60))
        .await
        .unwrap();
    assert!(report.unmeasured.contains(&"hidden".to_string()));
    let unaccounted = report.unaccounted_bytes.unwrap();
    assert!(
        report.mostly_unaccounted && unaccounted >= 60 * 50_000,
        "{unaccounted} unaccounted of {} payload",
        report.payload_bytes
    );
    let summary = report.summary(3);
    assert_eq!(summary["unaccounted_bytes"], unaccounted);
    assert_eq!(summary["mostly_unaccounted"], true);
}
