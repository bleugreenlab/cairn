//! Which committed snapshots a retention policy keeps.
//!
//! Buckets are calendar windows counted back from `now`, in UTC: `hourly: 24`
//! keeps the newest committed snapshot in each of the 24 clock hours ending
//! with the current one, `daily: 14` the newest in each of the 14 days ending
//! today, and `weekly: 8` the newest in each of the 8 ISO weeks ending this
//! one. The newest `minimum` committed snapshots are kept whatever their age,
//! so a machine that stopped backing up for months still has its last good
//! snapshots.
//!
//! Snapshots without a committed manifest are never kept or deleted as
//! snapshots. Those older than [`ORPHAN_GRACE`] are listed as orphans for the
//! caller to sweep; younger ones may be a pass still uploading.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Duration, Utc};
use serde::{Deserialize, Serialize};

/// How old a manifest-less snapshot or an unreferenced object must be before
/// it is swept.
pub const ORPHAN_GRACE: Duration = Duration::hours(24);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPolicy {
    pub hourly: u32,
    pub daily: u32,
    pub weekly: u32,
    pub minimum: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            hourly: 24,
            daily: 14,
            weekly: 8,
            minimum: 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub id: String,
    pub created_at: DateTime<Utc>,
    pub committed: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionPlan {
    /// Committed snapshots kept, newest first.
    pub keep: Vec<String>,
    /// Committed snapshots to delete, newest first.
    pub delete: Vec<String>,
    /// Manifest-less snapshots past the grace period.
    pub orphans: Vec<String>,
}

pub fn plan(snapshots: &[Candidate], policy: RetentionPolicy, now: DateTime<Utc>) -> RetentionPlan {
    let mut committed: Vec<&Candidate> = snapshots.iter().filter(|s| s.committed).collect();
    committed.sort_by(|a, b| (b.created_at, &b.id).cmp(&(a.created_at, &a.id)));

    let mut keep: BTreeSet<&str> = committed
        .iter()
        .take(policy.minimum as usize)
        .map(|s| s.id.as_str())
        .collect();

    let hour = |t: DateTime<Utc>| t.timestamp().div_euclid(3600);
    let day = |t: DateTime<Utc>| t.date_naive().num_days_from_ce() as i64;
    let week = |t: DateTime<Utc>| {
        let date = t.date_naive();
        (date.num_days_from_ce() as i64 - date.weekday().num_days_from_monday() as i64)
            .div_euclid(7)
    };
    type Bucket<'a> = &'a dyn Fn(DateTime<Utc>) -> i64;
    let windows: [(u32, Bucket); 3] = [
        (policy.hourly, &hour),
        (policy.daily, &day),
        (policy.weekly, &week),
    ];
    for (count, bucket) in windows {
        if count == 0 {
            continue;
        }
        let current = bucket(now);
        let oldest = current - i64::from(count) + 1;
        let mut newest_in: BTreeMap<i64, &str> = BTreeMap::new();
        // Newest first, so the first snapshot seen in a bucket is its newest.
        for snapshot in &committed {
            let at = bucket(snapshot.created_at);
            if (oldest..=current).contains(&at) {
                newest_in.entry(at).or_insert(snapshot.id.as_str());
            }
        }
        keep.extend(newest_in.into_values());
    }

    let (kept, deleted): (Vec<&Candidate>, Vec<&Candidate>) = committed
        .into_iter()
        .partition(|s| keep.contains(s.id.as_str()));
    let mut orphans: Vec<String> = snapshots
        .iter()
        .filter(|s| !s.committed && now - s.created_at > ORPHAN_GRACE)
        .map(|s| s.id.clone())
        .collect();
    orphans.sort();
    RetentionPlan {
        keep: kept.into_iter().map(|s| s.id.clone()).collect(),
        delete: deleted.into_iter().map(|s| s.id.clone()).collect(),
        orphans,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(id: &str, t: DateTime<Utc>) -> Candidate {
        Candidate {
            id: id.into(),
            created_at: t,
            committed: true,
        }
    }

    fn now() -> DateTime<Utc> {
        // A Wednesday.
        Utc.with_ymd_and_hms(2026, 12, 9, 12, 30, 0).unwrap()
    }

    #[test]
    fn hourly_daily_and_weekly_buckets_keep_their_newest() {
        let now = now();
        let snapshots = vec![
            at("h0-new", now - Duration::minutes(5)),
            at("h0-old", now - Duration::minutes(25)),
            at("h1", now - Duration::minutes(65)),
            at("h3", now - Duration::hours(3)),
            // Yesterday, twice: only the newer survives as yesterday's daily.
            at("d1-new", now - Duration::hours(20)),
            at("d1-old", now - Duration::hours(30)),
            // Last week (Mon 2026-11-30 .. Sun 12-06): the newest is Saturday.
            at(
                "w1-sat",
                Utc.with_ymd_and_hms(2026, 12, 5, 10, 0, 0).unwrap(),
            ),
            at(
                "w1-tue",
                Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap(),
            ),
            // Outside every window.
            at("ancient", now - Duration::weeks(30)),
        ];
        let policy = RetentionPolicy {
            hourly: 4,
            daily: 2,
            weekly: 2,
            minimum: 1,
        };
        let plan = plan(&snapshots, policy, now);
        assert_eq!(
            plan.keep,
            vec!["h0-new", "h1", "h3", "d1-new", "w1-sat"],
            "{plan:?}"
        );
        assert_eq!(plan.delete, vec!["h0-old", "d1-old", "w1-tue", "ancient"]);
        assert!(plan.orphans.is_empty());
    }

    #[test]
    fn the_minimum_holds_when_everything_is_old() {
        let now = now();
        let snapshots: Vec<Candidate> = (0..5)
            .map(|n| at(&format!("old-{n}"), now - Duration::weeks(52 + n)))
            .collect();
        let policy = RetentionPolicy {
            hourly: 0,
            daily: 0,
            weekly: 0,
            minimum: 2,
        };
        let plan = plan(&snapshots, policy, now);
        assert_eq!(plan.keep, vec!["old-0", "old-1"]);
        assert_eq!(plan.delete, vec!["old-2", "old-3", "old-4"]);
    }

    #[test]
    fn uncommitted_snapshots_are_orphans_only_after_the_grace() {
        let now = now();
        let mut fresh = at("fresh", now - Duration::hours(2));
        fresh.committed = false;
        let mut stale = at("stale", now - Duration::hours(30));
        stale.committed = false;
        let plan = plan(
            &[fresh, stale, at("good", now - Duration::hours(40))],
            RetentionPolicy::default(),
            now,
        );
        assert_eq!(plan.keep, vec!["good"]);
        assert!(plan.delete.is_empty());
        assert_eq!(plan.orphans, vec!["stale"]);
    }
}
