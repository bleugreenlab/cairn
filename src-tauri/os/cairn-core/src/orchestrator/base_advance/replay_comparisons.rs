use std::path::Path;

use cairn_db::turso::params;

use super::ReplayComparison;
use cairn_core_base::storage::{LocalDb, RowExt};

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
    before: Option<&str>,
    after: Option<&str>,
    comparison: &ReplayComparison,
) -> Result<(), String> {
    let (outcome, reason) = match comparison {
        ReplayComparison::Unchanged => ("unchanged", None),
        ReplayComparison::Changed { .. } | ReplayComparison::RegenerableOnly => ("changed", None),
        ReplayComparison::Unreadable { reason } => ("unreadable", Some(reason.as_str())),
    };
    let regenerable_only = i64::from(*comparison == ReplayComparison::RegenerableOnly);
    let gained_paths = (outcome == "changed")
        .then(|| serde_json::to_string(comparison.gained_paths()))
        .transpose()
        .map_err(|error| format!("encode the paths a replay gained: {error}"))?;
    db.execute(
        "INSERT INTO replay_comparisons
         (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms,
          regenerable_only, gained_paths)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![project_id, store.to_string_lossy().as_ref(), branch, before, after,
                outcome, reason, chrono::Utc::now().timestamp_millis(), regenerable_only,
                gained_paths],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record replay comparison: {error}"))
}

#[derive(Debug, Default)]
pub struct Health {
    #[doc(hidden)]
    pub comparisons: i64,
    #[doc(hidden)]
    pub unreadable: i64,
    #[doc(hidden)]
    pub unreadable_day: i64,
    recent: Vec<Unreadable>,
    gained: Vec<Gained>,
}

#[derive(Debug)]
struct Gained {
    branch: String,
    before: Option<String>,
    after: Option<String>,
    paths: String,
    observed_ms: i64,
}

#[derive(Debug)]
struct Unreadable {
    branch: String,
    before: Option<String>,
    after: Option<String>,
    reason: String,
    observed_ms: i64,
}

pub async fn health(
    db: &LocalDb,
    project_id: &str,
    branch: Option<&str>,
    now_ms: i64,
) -> Result<Health, String> {
    let rows = db
        .query_all(
            "WITH scoped AS (
            SELECT * FROM replay_comparisons
            WHERE project_id = ?1 AND (?2 IS NULL OR bookmark = ?2)
         ), totals AS (
            SELECT COUNT(*) AS comparisons,
                   COALESCE(SUM(outcome = 'unreadable'), 0) AS unreadable,
                   COALESCE(SUM(outcome = 'unreadable' AND observed_ms >= ?3), 0) AS unreadable_day
            FROM scoped
         ), recent AS (
            SELECT * FROM scoped WHERE outcome = 'unreadable'
            ORDER BY observed_ms DESC, id DESC LIMIT 5
         )
         SELECT totals.comparisons, totals.unreadable, totals.unreadable_day,
                recent.bookmark, recent.before_commit, recent.after_commit,
                recent.reason, recent.observed_ms
         FROM totals LEFT JOIN recent ON 1 = 1
         ORDER BY recent.observed_ms DESC, recent.id DESC",
            params![project_id, branch, now_ms.saturating_sub(86_400_000)],
            |row| {
                Ok((
                    row.get::<i64>(0)?,
                    row.get::<i64>(1)?,
                    row.get::<i64>(2)?,
                    match row.opt_text(3)? {
                        Some(branch) => Some(Unreadable {
                            branch,
                            before: row.opt_text(4)?,
                            after: row.opt_text(5)?,
                            reason: row.text(6)?,
                            observed_ms: row.get(7)?,
                        }),
                        None => None,
                    },
                ))
            },
        )
        .await
        .map_err(|error| format!("read replay comparison health: {error}"))?;
    let mut health = Health::default();
    for (comparisons, unreadable, unreadable_day, recent) in rows {
        health.comparisons = comparisons;
        health.unreadable = unreadable;
        health.unreadable_day = unreadable_day;
        health.recent.extend(recent);
    }
    health.gained = db
        .query_all(
            "SELECT bookmark, before_commit, after_commit, gained_paths, observed_ms
               FROM replay_comparisons
              WHERE project_id = ?1 AND (?2 IS NULL OR bookmark = ?2)
                AND gained_paths IS NOT NULL AND gained_paths <> '[]'
              ORDER BY observed_ms DESC, id DESC LIMIT 5",
            params![project_id, branch],
            |row| {
                Ok(Gained {
                    branch: row.text(0)?,
                    before: row.opt_text(1)?,
                    after: row.opt_text(2)?,
                    paths: row.text(3)?,
                    observed_ms: row.get(4)?,
                })
            },
        )
        .await
        .map_err(|error| format!("read the replays that gained paths: {error}"))?;
    Ok(health)
}

fn observed_at(observed_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(observed_ms)
        .map(|time| time.to_rfc3339())
        .unwrap_or_else(|| observed_ms.to_string())
}

fn one_line(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn render(result: &Result<Health, String>) -> String {
    let health = match result {
        Ok(health) => health,
        Err(error) => {
            return format!(
                "Replay comparison health: unknown ({}) — this is not a zero unreadable count.\n",
                one_line(error)
            )
        }
    };
    let mut out = format!(
        "Replay comparison health: {} unreadable in the last 24 hours; {} unreadable of {} actual comparisons since recording began.\n",
        health.unreadable_day, health.unreadable, health.comparisons
    );
    if health.comparisons == 0 {
        out.push_str(
            "No comparisons recorded; patch equality has not been established by this history.\n",
        );
    }
    if !health.recent.is_empty() {
        out.push_str("\nRecent unreadable comparisons (newest first, at most 5):\n");
        for row in &health.recent {
            let time = observed_at(row.observed_ms);
            out.push_str(&format!(
                "- {time}: {} ({} → {}): {}\n",
                one_line(&row.branch),
                row.before.as_deref().unwrap_or("missing tip"),
                row.after.as_deref().unwrap_or("missing tip"),
                one_line(&row.reason),
            ));
        }
        out.push_str("\nUnreadable keeps the running wave at its original tree; it never proves equality or carries verdicts to the new head.\n");
    }
    if !health.gained.is_empty() {
        out.push_str(
            "\nRecent clean carries that added files to a branch's patch (newest first, at most 5):\n",
        );
        for row in &health.gained {
            let paths = serde_json::from_str::<Vec<String>>(&row.paths)
                .map(|paths| super::name_paths(&paths))
                .unwrap_or_else(|_| one_line(&row.paths));
            out.push_str(&format!(
                "- {}: {} ({} → {}): {paths}\n",
                observed_at(row.observed_ms),
                one_line(&row.branch),
                row.before.as_deref().unwrap_or("missing tip"),
                row.after.as_deref().unwrap_or("missing tip"),
            ));
        }
    }
    out
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn record(
        db: &LocalDb,
        project_id: &str,
        store: &Path,
        branch: &str,
        before: Option<&str>,
        after: Option<&str>,
        comparison: &ReplayComparison,
    ) -> Result<(), String> {
        super::record(db, project_id, store, branch, before, after, comparison).await
    }
}
