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

use crate::sql::{placeholders, IN_LIST_CHUNK};
use crate::storage::{DbResult, RowExt, TrackedConnection};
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

#[cfg(test)]
mod tests {
    use super::*;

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
