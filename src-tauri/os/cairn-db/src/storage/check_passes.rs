//! A check run's plain passes, kept as one row per observation rather than one
//! `check_test_results` row per passing test (cairn/7717).
//!
//! A *plain pass* passed on its first attempt, is not flaky, and carries no
//! failure excerpt, skip reason or skip declaration: everything it says is that
//! it ran and passed, in so many milliseconds ([`is_plain_pass`], the row-level
//! twin of `CheckTestResult::is_plain_pass`, which `check_result_cache` keeps by).
//! Every other outcome keeps its full row.
//!
//! Membership stays exact, because the readers need it: the main cadence tells a
//! test that went red from one born since the row it compares with, and the
//! base-rate window and corroboration count the rows that ran a test. A test ran
//! in an observation when it has a row there or is in the observation's plain
//! passes, and the two never overlap: the writer splits them, and the fold
//! deletes each row in the transaction that adds it here.
//!
//! The storage is `check_test_roster`, which numbers each test id of a
//! (project, check) once, and `check_observation_passes`, one row per
//! observation holding a bitmap over those numbers and a duration byte per set
//! bit (see the migration `check_observation_passes` for the layout). A
//! duration byte is a log-scale bucket about 10% wide, so a plain pass's
//! duration reads back approximate, and its start offset and attempt count not
//! at all.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::sql::{placeholders, IN_LIST_CHUNK};
use crate::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::Value;

/// [`is_plain_pass`] over the columns of `check_test_results`, unqualified.
pub const PLAIN_PASS_ROW: &str = "status = 'passed' AND flaky = 0 \
     AND (attempt_count IS NULL OR attempt_count <= 1) \
     AND failure_excerpt IS NULL AND skip_reason IS NULL AND declaration_source IS NULL";

/// Whether a test outcome is a plain pass: passed on its first attempt, not
/// flaky, and nothing beyond its identity and timing.
pub fn is_plain_pass(
    status: &str,
    attempt_count: Option<i64>,
    flaky: bool,
    failure_excerpt: Option<&str>,
    skip_reason: Option<&str>,
    declaration_source: Option<&str>,
) -> bool {
    status == "passed"
        && !flaky
        && attempt_count.is_none_or(|attempts| attempts <= 1)
        && failure_excerpt.is_none()
        && skip_reason.is_none()
        && declaration_source.is_none()
}

/// The duration byte for a run that recorded none.
const UNRECORDED: u8 = u8::MAX;

/// A bucket is a tenth wider than the one below it.
const BUCKET_BASE: f64 = 1.1;

/// `ms` as its duration byte: `round(ln(1 + ms) / ln(1.1))`, about 10%
/// resolution from 0 ms to far beyond any test.
pub fn duration_bucket(ms: Option<i64>) -> u8 {
    match ms {
        None => UNRECORDED,
        Some(ms) => {
            let bucket = ((1.0 + ms.max(0) as f64).ln() / BUCKET_BASE.ln()).round();
            bucket.min(f64::from(UNRECORDED - 1)) as u8
        }
    }
}

/// The duration a bucket stands for, at its centre: `1.1^b - 1` ms. `None` for
/// a run that recorded none.
pub fn bucket_duration_ms(bucket: u8) -> Option<i64> {
    (bucket != UNRECORDED).then(|| (BUCKET_BASE.powi(i32::from(bucket)) - 1.0).round() as i64)
}

/// Whether bit `ordinal` is set in a stored bitmap.
pub fn bit_is_set(bitmap: &[u8], ordinal: i64) -> bool {
    usize::try_from(ordinal).is_ok_and(|ordinal| {
        bitmap
            .get(ordinal / 8)
            .is_some_and(|byte| byte & (1 << (ordinal % 8)) != 0)
    })
}

/// One observation's plain passes, by roster ordinal, each with its duration
/// byte.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassSet {
    entries: BTreeMap<i64, u8>,
}

impl PassSet {
    /// The stored form, read leniently: a duration blob whose length does not
    /// match the bitmap reads as no durations recorded.
    pub fn decode(bitmap: &[u8], durations: &[u8]) -> Self {
        let ordinals: Vec<i64> = bitmap
            .iter()
            .enumerate()
            .flat_map(|(index, byte)| {
                (0..8)
                    .filter(move |bit| byte & (1 << bit) != 0)
                    .map(move |bit| (index * 8 + bit) as i64)
            })
            .collect();
        let aligned = durations.len() == ordinals.len();
        let entries = ordinals
            .into_iter()
            .enumerate()
            .map(|(rank, ordinal)| {
                let bucket = if aligned { durations[rank] } else { UNRECORDED };
                (ordinal, bucket)
            })
            .collect();
        Self { entries }
    }

    /// `(passed, bitmap, durations)` as `check_observation_passes` stores them.
    pub fn encode(&self) -> (i64, Vec<u8>, Vec<u8>) {
        let mut bitmap = Vec::new();
        let mut durations = Vec::with_capacity(self.entries.len());
        for (&ordinal, &bucket) in &self.entries {
            let ordinal = ordinal as usize;
            if bitmap.len() <= ordinal / 8 {
                bitmap.resize(ordinal / 8 + 1, 0);
            }
            bitmap[ordinal / 8] |= 1 << (ordinal % 8);
            durations.push(bucket);
        }
        (self.entries.len() as i64, bitmap, durations)
    }

    /// Add a plain pass; a later duration for the same ordinal replaces the
    /// earlier one.
    pub fn insert(&mut self, ordinal: i64, duration_ms: Option<i64>) {
        self.entries.insert(ordinal, duration_bucket(duration_ms));
    }

    pub fn contains(&self, ordinal: i64) -> bool {
        self.entries.contains_key(&ordinal)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Each ordinal with its approximate duration, in ordinal order.
    pub fn iter(&self) -> impl Iterator<Item = (i64, Option<i64>)> + '_ {
        self.entries
            .iter()
            .map(|(&ordinal, &bucket)| (ordinal, bucket_duration_ms(bucket)))
    }
}

/// A plain pass as a reader reconstructs it: the test and its approximate
/// duration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainPass {
    pub test_id: String,
    pub duration_ms: Option<i64>,
}

/// The roster ordinals `tests` already hold in `(project, check)`.
async fn roster_ordinals(
    conn: &TrackedConnection,
    project: &str,
    check: &str,
    tests: &[&str],
) -> DbResult<HashMap<String, i64>> {
    let mut found = HashMap::new();
    for chunk in tests.chunks(IN_LIST_CHUNK - 2) {
        let mut bound = vec![
            Value::Text(project.to_string()),
            Value::Text(check.to_string()),
        ];
        bound.extend(chunk.iter().map(|test| Value::Text((*test).to_string())));
        let mut rows = conn
            .query(
                &format!(
                    "SELECT test_id, ordinal FROM check_test_roster
                      WHERE project_id = ? AND check_name = ? AND test_id IN ({})",
                    placeholders(chunk.len())
                ),
                bound,
            )
            .await?;
        while let Some(row) = rows.next().await? {
            found.insert(row.text(0)?, row.i64(1)?);
        }
    }
    Ok(found)
}

/// The ordinal each of `tests` holds in the roster of `(project, check)`,
/// numbering each id it has never seen next. Runs inside the caller's write, so
/// two writers cannot take one number.
async fn assign_ordinals(
    conn: &TrackedConnection,
    project: &str,
    check: &str,
    tests: &[&str],
) -> DbResult<HashMap<String, i64>> {
    let mut ordinals = roster_ordinals(conn, project, check, tests).await?;
    let mut unseen: Vec<&str> = tests
        .iter()
        .copied()
        .filter(|test| !ordinals.contains_key(*test))
        .collect();
    if unseen.is_empty() {
        return Ok(ordinals);
    }
    unseen.sort_unstable();
    unseen.dedup();
    let mut rows = conn
        .query(
            "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM check_test_roster
              WHERE project_id = ?1 AND check_name = ?2",
            vec![
                Value::Text(project.to_string()),
                Value::Text(check.to_string()),
            ],
        )
        .await?;
    let mut next = match rows.next().await? {
        Some(row) => row.i64(0)?,
        None => 0,
    };
    drop(rows);
    for test in unseen {
        conn.execute(
            "INSERT INTO check_test_roster (project_id, check_name, ordinal, test_id)
             VALUES (?1, ?2, ?3, ?4)",
            vec![
                Value::Text(project.to_string()),
                Value::Text(check.to_string()),
                Value::Integer(next),
                Value::Text(test.to_string()),
            ],
        )
        .await?;
        ordinals.insert(test.to_string(), next);
        next += 1;
    }
    Ok(ordinals)
}

/// The stored set of one observation, if it has one.
async fn stored_set(conn: &TrackedConnection, observation_id: &str) -> DbResult<Option<PassSet>> {
    let mut rows = conn
        .query(
            "SELECT bitmap, durations FROM check_observation_passes WHERE observation_id = ?1",
            vec![Value::Text(observation_id.to_string())],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(PassSet::decode(&row.blob(0)?, &row.blob(1)?))),
        None => Ok(None),
    }
}

/// Add `passes` (test id, duration) to the plain passes of `observation_id`,
/// a check `check` of `project`, inside the caller's write. Adding to a set
/// already stored merges with it, which is how the fold carries one
/// observation's rows across pages.
pub async fn record_plain_passes(
    conn: &TrackedConnection,
    observation_id: &str,
    project: &str,
    check: &str,
    passes: &[(String, Option<i64>)],
) -> DbResult<()> {
    if passes.is_empty() {
        return Ok(());
    }
    let tests: Vec<&str> = passes.iter().map(|(test, _)| test.as_str()).collect();
    let ordinals = assign_ordinals(conn, project, check, &tests).await?;
    let mut set = stored_set(conn, observation_id).await?.unwrap_or_default();
    for (test, duration_ms) in passes {
        set.insert(ordinals[test.as_str()], *duration_ms);
    }
    let (passed, bitmap, durations) = set.encode();
    conn.execute(
        "INSERT INTO check_observation_passes (observation_id, passed, bitmap, durations)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(observation_id) DO UPDATE SET
             passed = excluded.passed, bitmap = excluded.bitmap, durations = excluded.durations",
        vec![
            Value::Text(observation_id.to_string()),
            Value::Integer(passed),
            Value::Blob(bitmap),
            Value::Blob(durations),
        ],
    )
    .await?;
    Ok(())
}

/// How many tests plainly passed in `observation_id`.
pub async fn plain_pass_count(conn: &TrackedConnection, observation_id: &str) -> DbResult<usize> {
    let mut rows = conn
        .query(
            "SELECT passed FROM check_observation_passes WHERE observation_id = ?1",
            vec![Value::Text(observation_id.to_string())],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => usize::try_from(row.i64(0)?).unwrap_or(0),
        None => 0,
    })
}

/// Every test that plainly passed in `observation_id`, in test-id order, with
/// its approximate duration.
pub async fn plain_passes_of(
    conn: &TrackedConnection,
    observation_id: &str,
) -> DbResult<Vec<PlainPass>> {
    let mut rows = conn
        .query(
            "SELECT p.bitmap, p.durations, o.project_id, o.check_name
               FROM check_observation_passes p
               JOIN check_result_observations o ON o.id = p.observation_id
              WHERE p.observation_id = ?1",
            vec![Value::Text(observation_id.to_string())],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(Vec::new());
    };
    let set = PassSet::decode(&row.blob(0)?, &row.blob(1)?);
    let (project, check) = (row.text(2)?, row.text(3)?);
    drop(rows);
    if set.is_empty() {
        return Ok(Vec::new());
    }
    // The roster of one check is tens of thousands of short rows, read by its
    // key prefix in one range, cheaper than seeking each ordinal.
    let mut roster = conn
        .query(
            "SELECT ordinal, test_id FROM check_test_roster
              WHERE project_id = ?1 AND check_name = ?2",
            vec![Value::Text(project), Value::Text(check)],
        )
        .await?;
    let durations: HashMap<i64, Option<i64>> = set.iter().collect();
    let mut passes = Vec::with_capacity(set.len());
    while let Some(row) = roster.next().await? {
        let ordinal = row.i64(0)?;
        if let Some(duration_ms) = durations.get(&ordinal) {
            passes.push(PlainPass {
                test_id: row.text(1)?,
                duration_ms: *duration_ms,
            });
        }
    }
    passes.sort_by(|a, b| a.test_id.cmp(&b.test_id));
    Ok(passes)
}

/// Which of `tests` plainly passed in each of `observations`, every one of them
/// a run of `check` in `project`: the `(observation, test)` pairs.
pub async fn plain_passes_among(
    conn: &TrackedConnection,
    project: &str,
    check: &str,
    observations: &[String],
    tests: &[&str],
) -> DbResult<HashSet<(String, String)>> {
    let mut found = HashSet::new();
    if observations.is_empty() || tests.is_empty() {
        return Ok(found);
    }
    let ordinals = roster_ordinals(conn, project, check, tests).await?;
    if ordinals.is_empty() {
        return Ok(found);
    }
    for chunk in observations.chunks(IN_LIST_CHUNK) {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT observation_id, bitmap FROM check_observation_passes
                      WHERE observation_id IN ({})",
                    placeholders(chunk.len())
                ),
                chunk.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            let observation = row.text(0)?;
            let bitmap = row.blob(1)?;
            for (test, &ordinal) in &ordinals {
                if bit_is_set(&bitmap, ordinal) {
                    found.insert((observation.clone(), test.clone()));
                }
            }
        }
    }
    Ok(found)
}

/// The page size the backlog walk starts at.
pub const BACKLOG_START_ROWS: usize = 100;

/// Plain passes one backlog page folds at most.
pub const BACKLOG_PAGE_ROWS: usize = 500;

/// The smallest page the walk shrinks to.
pub const BACKLOG_FLOOR_ROWS: usize = 25;

/// The write hold a page aims for. A page at or under it grows the next by
/// half, up to [`BACKLOG_PAGE_ROWS`]; one over it halves the next, down to
/// [`BACKLOG_FLOOR_ROWS`]. The size is chosen by what this store's writes
/// actually cost, because an idle copy (2 to 6 ms a 500-row page) and the live
/// store (1.5 to 23 s, 12-09) disagree by three orders of magnitude.
pub const BACKLOG_HOLD_TARGET: Duration = Duration::from_millis(250);

/// A page at the floor that holds longer than this stops the walk for
/// [`BACKLOG_STALL_PAUSE_S`]: something outside the page is making writes slow,
/// and the walk is the one writer that can wait.
pub const BACKLOG_STALL_HOLD: Duration = Duration::from_secs(2);
pub const BACKLOG_STALL_PAUSE_S: i64 = 600;

/// Rowids one backlog page looks across at most. Where the history is already
/// folded a window holds a few hundred kept rows, so a page stays short however
/// sparse the plain passes are.
pub const BACKLOG_WINDOW_ROWIDS: i64 = 20_000;

/// The next page's size after a page of `rows` that held its write `hold`, and
/// whether that page stalls the walk.
pub fn next_backlog_rows(rows: usize, hold: Duration) -> (usize, bool) {
    if hold <= BACKLOG_HOLD_TARGET {
        ((rows + rows / 2).min(BACKLOG_PAGE_ROWS), false)
    } else {
        let stalled = rows <= BACKLOG_FLOOR_ROWS && hold > BACKLOG_STALL_HOLD;
        ((rows / 2).max(BACKLOG_FLOOR_ROWS), stalled)
    }
}

/// The plain-pass rows in one rowid window, `(?1, ?2]`, at most `?3`, each with
/// its observation's project and check.
pub fn backlog_walk_sql() -> String {
    format!(
        "SELECT t.rowid, t.observation_id, t.test_id, t.duration_ms, o.project_id, o.check_name
           FROM check_test_results t
           JOIN check_result_observations o ON o.id = t.observation_id
          WHERE t.rowid > ?1 AND t.rowid <= ?2 AND {PLAIN_PASS_ROW}
          ORDER BY t.rowid LIMIT ?3"
    )
}

/// A page's passes grouped by observation, project and check, each pass a test
/// with its duration.
type PagePasses = Vec<((String, String, String), Vec<(String, Option<i64>)>)>;

/// Where the backlog walk stands, as `check_pass_backlog_state` holds it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BacklogState {
    pub cursor_rowid: i64,
    pub folded: i64,
    pub pages: i64,
    pub completed: bool,
    /// The size of the next page.
    pub page_rows: i64,
    pub max_hold_ms: i64,
    pub pages_over_250ms: i64,
    pub pages_over_1s: i64,
    /// Unix seconds before which a stalled walk does not page.
    pub resume_at: Option<i64>,
}

pub async fn backlog_state(db: &LocalDb) -> DbResult<BacklogState> {
    db.query_one(
        "SELECT cursor_rowid, folded, pages, completed_at IS NOT NULL, page_rows,
                max_hold_ms, pages_over_250ms, pages_over_1s, resume_at
           FROM check_pass_backlog_state WHERE id = 1",
        (),
        |row| {
            Ok(BacklogState {
                cursor_rowid: row.i64(0)?,
                folded: row.i64(1)?,
                pages: row.i64(2)?,
                completed: row.i64(3)? != 0,
                page_rows: row.i64(4)?,
                max_hold_ms: row.i64(5)?,
                pages_over_250ms: row.i64(6)?,
                pages_over_1s: row.i64(7)?,
                resume_at: row.opt_i64(8)?,
            })
        },
    )
    .await
}

/// What one backlog page did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BacklogPage {
    /// Plain-pass rows folded into pass sets and deleted.
    pub folded: usize,
    /// The page size it was run at.
    pub rows_asked: usize,
    /// Observations whose pass sets the page wrote.
    pub observations: usize,
    /// The observation with the most rows in the page.
    pub largest_observation: Option<String>,
    /// The cursor after the page.
    pub cursor: i64,
    /// The walk has reached the end of the table, in this page or before.
    pub completed: bool,
    /// The walk is stalled until its `resume_at`; nothing was read.
    pub paused: bool,
    /// This page stalled the walk.
    pub stalled: bool,
    /// How long the page held its write.
    pub write: Duration,
}

/// One page of the walk that folds the plain-pass rows written before
/// cairn/7717 (see the migration `check_pass_backlog`). In ONE write: read the
/// plain passes in the next rowid window after the stored cursor (at most the
/// stored page size, across at most [`BACKLOG_WINDOW_ROWIDS`]), add each to its
/// observation's pass set, delete their rows, and move the cursor past them.
/// Reading inside the write means a row the observation evictor removed
/// meanwhile is simply not there, and a restart resumes at the stored cursor
/// without folding anything twice. Once the cursor passes the table's last row
/// the walk is complete and every later page is one read: writers store no
/// plain-pass rows, so none can appear behind it.
///
/// A second one-row write then records the page's hold and the next page size
/// ([`next_backlog_rows`]), so both callers, the startup drain and the retention
/// rule, share one control, and a stall stops both.
pub async fn fold_backlog_page(db: &LocalDb) -> DbResult<BacklogPage> {
    let started = Instant::now();
    let mut page = db
        .write(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT cursor_rowid, completed_at IS NOT NULL, page_rows,
                                COALESCE(resume_at > unixepoch(), 0)
                           FROM check_pass_backlog_state WHERE id = 1",
                        (),
                    )
                    .await?;
                let (after, completed, page_rows, paused) = match rows.next().await? {
                    Some(row) => (row.i64(0)?, row.i64(1)? != 0, row.i64(2)?, row.i64(3)? != 0),
                    None => (0, true, 0, false),
                };
                drop(rows);
                if completed || paused {
                    return Ok(BacklogPage {
                        cursor: after,
                        completed,
                        paused,
                        ..BacklogPage::default()
                    });
                }
                let limit = usize::try_from(page_rows)
                    .unwrap_or(BACKLOG_START_ROWS)
                    .clamp(BACKLOG_FLOOR_ROWS, BACKLOG_PAGE_ROWS);
                let mut rows = conn
                    .query("SELECT MAX(rowid) FROM check_test_results", ())
                    .await?;
                let end = match rows.next().await? {
                    Some(row) => row.opt_i64(0)?.unwrap_or(0),
                    None => 0,
                };
                drop(rows);
                let upper = after.saturating_add(BACKLOG_WINDOW_ROWIDS);
                let mut rows = conn
                    .query(
                        &backlog_walk_sql(),
                        vec![
                            Value::Integer(after),
                            Value::Integer(upper),
                            Value::Integer(limit as i64),
                        ],
                    )
                    .await?;
                let mut rowids = Vec::new();
                let mut folds: PagePasses = Vec::new();
                while let Some(row) = rows.next().await? {
                    rowids.push(row.i64(0)?);
                    let key = (row.text(1)?, row.text(4)?, row.text(5)?);
                    let pass = (row.text(2)?, row.opt_i64(3)?);
                    match folds.iter_mut().find(|(seen, _)| *seen == key) {
                        Some((_, passes)) => passes.push(pass),
                        None => folds.push((key, vec![pass])),
                    }
                }
                drop(rows);
                let cursor = if rowids.len() == limit {
                    *rowids.last().expect("a full page has a last row")
                } else {
                    upper
                };
                for ((observation, project, check), passes) in &folds {
                    record_plain_passes(conn, observation, project, check, passes).await?;
                }
                for chunk in rowids.chunks(IN_LIST_CHUNK) {
                    conn.execute(
                        &format!(
                            "DELETE FROM check_test_results WHERE rowid IN ({})",
                            placeholders(chunk.len())
                        ),
                        chunk
                            .iter()
                            .copied()
                            .map(Value::Integer)
                            .collect::<Vec<_>>(),
                    )
                    .await?;
                }
                let done = cursor >= end;
                conn.execute(
                    "UPDATE check_pass_backlog_state
                        SET cursor_rowid = ?1, folded = folded + ?2, pages = pages + 1,
                            completed_at = CASE WHEN ?3 THEN unixepoch() END
                      WHERE id = 1",
                    vec![
                        Value::Integer(cursor),
                        Value::Integer(rowids.len() as i64),
                        Value::Integer(i64::from(done)),
                    ],
                )
                .await?;
                Ok(BacklogPage {
                    folded: rowids.len(),
                    rows_asked: limit,
                    observations: folds.len(),
                    largest_observation: folds
                        .iter()
                        .max_by_key(|(_, passes)| passes.len())
                        .map(|((observation, ..), _)| observation.clone()),
                    cursor,
                    completed: done,
                    paused: false,
                    stalled: false,
                    write: Duration::ZERO,
                })
            })
        })
        .await?;
    page.write = started.elapsed();
    if page.rows_asked == 0 {
        return Ok(page);
    }
    let (next, stalled) = next_backlog_rows(page.rows_asked, page.write);
    page.stalled = stalled;
    let hold_ms = i64::try_from(page.write.as_millis()).unwrap_or(i64::MAX);
    db.execute(
        "UPDATE check_pass_backlog_state
            SET page_rows = ?1, max_hold_ms = MAX(max_hold_ms, ?2),
                pages_over_250ms = pages_over_250ms + (?2 > 250),
                pages_over_1s = pages_over_1s + (?2 > 1000),
                resume_at = CASE WHEN ?3 THEN unixepoch() + ?4 END
          WHERE id = 1",
        (
            next as i64,
            hold_ms,
            i64::from(stalled),
            BACKLOG_STALL_PAUSE_S,
        ),
    )
    .await?;
    if stalled {
        log::warn!(
            "check pass backlog: a {}-row page held its write {} ms at rowid {} \
             (observation {}); the walk stops for {} s",
            page.rows_asked,
            hold_ms,
            page.cursor,
            page.largest_observation.as_deref().unwrap_or("none"),
            BACKLOG_STALL_PAUSE_S,
        );
    }
    Ok(page)
}

/// How the startup drain paces itself between pages.
#[derive(Debug, Clone, Copy)]
pub struct DrainPacing {
    /// The least rest after a page. The rest is at least the page's own hold,
    /// so the walk holds a write slot at most half the time.
    pub min_rest: Duration,
    /// How long the walk stands aside, before looking again, while a pooled
    /// write is queued for a slot or a fold is in the engine.
    pub yield_pause: Duration,
    /// How often a stalled walk looks whether its pause has run out.
    pub paused_poll: Duration,
}

impl DrainPacing {
    pub const PRODUCTION: Self = Self {
        min_rest: Duration::from_millis(50),
        yield_pause: Duration::from_millis(250),
        paused_poll: Duration::from_secs(30),
    };
}

/// What one [`drain_backlog`] call did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DrainReport {
    pub pages: usize,
    pub folded: usize,
    pub longest_write: Duration,
    /// Times the walk stood aside for another write or a fold.
    pub yields: usize,
    pub stalls: usize,
    pub folds: usize,
    /// The walk has reached the end, in this call or an earlier one.
    pub completed: bool,
}

/// Whether another writer should go first: a pooled write is queued for a
/// slot, or a fold is in the engine.
fn writer_wanted(db: &LocalDb) -> bool {
    db.write_path().pooled_writes_waiting > 0 || db.checkpoint_in_engine()
}

/// Page the backlog from the stored cursor to the end: stand aside while
/// another write wants the path, run one [`fold_backlog_page`], fold the log by
/// the shared rule, rest at least as long as the page held, and wait out a
/// stall. `after_page` sees each page and the running report, and returns
/// whether to go on; the startup task logs progress there and a clone probe
/// samples memory and bounds the run.
pub async fn drain_backlog(
    db: &LocalDb,
    pacing: DrainPacing,
    mut after_page: impl FnMut(&BacklogPage, &DrainReport) -> bool,
) -> DbResult<DrainReport> {
    use crate::storage::{fold_if_due, FoldTally, FOLD_AT_LOG_BYTES};
    let mut report = DrainReport::default();
    let mut tally = FoldTally::default();
    loop {
        while writer_wanted(db) {
            report.yields += 1;
            tokio::time::sleep(pacing.yield_pause).await;
        }
        let page = fold_backlog_page(db).await?;
        if page.completed {
            report.completed = true;
        }
        if page.paused {
            tokio::time::sleep(pacing.paused_poll).await;
        } else {
            report.pages += usize::from(page.rows_asked > 0);
            report.folded += page.folded;
            report.longest_write = report.longest_write.max(page.write);
            report.stalls += usize::from(page.stalled);
        }
        if report.completed || !after_page(&page, &report) {
            break;
        }
        if !page.paused {
            fold_if_due(db, FOLD_AT_LOG_BYTES, &mut tally, "check pass backlog").await;
            tokio::time::sleep(page.write.max(pacing.min_rest)).await;
        }
    }
    report.folds = tally.folds;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backlog_page_grows_while_cheap_halves_when_slow_and_stalls_only_at_the_floor() {
        let cheap = BACKLOG_HOLD_TARGET;
        let slow = BACKLOG_HOLD_TARGET + Duration::from_millis(1);
        let mut rows = BACKLOG_START_ROWS;
        let mut grown = Vec::new();
        while rows < BACKLOG_PAGE_ROWS {
            rows = next_backlog_rows(rows, cheap).0;
            grown.push(rows);
        }
        assert_eq!(grown, [150, 225, 337, 500]);
        assert_eq!(next_backlog_rows(500, cheap), (500, false), "capped");
        assert_eq!(next_backlog_rows(500, slow), (250, false));
        assert_eq!(next_backlog_rows(30, slow), (25, false), "floored");
        let stall = BACKLOG_STALL_HOLD + Duration::from_millis(1);
        assert_eq!(
            next_backlog_rows(50, stall),
            (25, false),
            "above the floor it halves"
        );
        assert_eq!(next_backlog_rows(25, stall), (25, true));
        assert_eq!(next_backlog_rows(25, BACKLOG_STALL_HOLD), (25, false));
    }

    #[test]
    fn a_duration_reads_back_within_a_bucket() {
        assert_eq!(duration_bucket(None), UNRECORDED);
        assert_eq!(bucket_duration_ms(UNRECORDED), None);
        assert_eq!(bucket_duration_ms(duration_bucket(Some(0))), Some(0));
        for ms in [1, 7, 99, 250, 999, 4_630, 663_979, 3_600_000] {
            let back = bucket_duration_ms(duration_bucket(Some(ms))).unwrap() as f64;
            let error = (back - ms as f64).abs() / (1.0 + ms as f64);
            assert!(error <= 0.06, "{ms} ms read back as {back}");
        }
    }

    #[test]
    fn a_set_round_trips_through_its_stored_form() {
        let mut set = PassSet::default();
        set.insert(9, Some(120));
        set.insert(0, None);
        set.insert(17, Some(3));
        let (passed, bitmap, durations) = set.encode();
        assert_eq!(passed, 3);
        assert_eq!(bitmap, vec![0b0000_0001, 0b0000_0010, 0b0000_0010]);
        assert_eq!(durations.len(), 3);
        assert_eq!(PassSet::decode(&bitmap, &durations), set);
        assert!(bit_is_set(&bitmap, 9) && !bit_is_set(&bitmap, 10));
        assert!(!bit_is_set(&bitmap, 4_000), "past the end is unset");
        assert!(!bit_is_set(&bitmap, -1));
        let misaligned = PassSet::decode(&bitmap, &durations[..1]);
        assert!(misaligned.iter().all(|(_, duration)| duration.is_none()));
    }

    #[test]
    fn only_a_first_attempt_clean_pass_is_plain() {
        let pass = |attempts, flaky, text: [Option<&str>; 3]| {
            is_plain_pass("passed", attempts, flaky, text[0], text[1], text[2])
        };
        assert!(pass(Some(1), false, [None; 3]));
        assert!(pass(None, false, [None; 3]));
        assert!(!pass(Some(2), false, [None; 3]), "retried");
        assert!(!pass(Some(1), true, [None; 3]), "flaky");
        assert!(!pass(Some(1), false, [Some(""), None, None]), "excerpt");
        assert!(!pass(Some(1), false, [None, Some("jj"), None]), "reason");
        assert!(!pass(Some(1), false, [None, None, Some("manifest")]));
        assert!(!is_plain_pass("failed", Some(1), false, None, None, None));
        assert!(!is_plain_pass("skipped", Some(1), false, None, None, None));
    }
}
