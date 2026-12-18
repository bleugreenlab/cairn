use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::local_db::{CheckpointReport, DrainHolder, HolderKind, Site, WritePathSnapshot};

pub const FOLDS_FAILING_STREAK: u32 = 8;

pub const FOLDS_FAILING_LOG_BYTES: u64 = 2 * 1024 * 1024 * 1024;

pub const FOLDS_FAILING_LOG_FOR: Duration = Duration::from_secs(5 * 60);

const HOLDER_SITES_KEPT: usize = 16;

pub(crate) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldBlocker {
    Holder {
        site: String,
        kind: HolderKind,
        ad_hoc: bool,
        age_ms: u64,
    },
    Engine,
    InEngine,
}

impl FoldBlocker {
    pub fn of_holder(holder: &DrainHolder) -> Self {
        Self::Holder {
            site: Site(holder.caller).to_string(),
            kind: holder.kind,
            ad_hoc: holder.ad_hoc,
            age_ms: holder.age.as_millis() as u64,
        }
    }

    pub(crate) fn of_report(report: &CheckpointReport) -> Self {
        if report.in_engine {
            Self::InEngine
        } else if !report.drain.drained {
            report
                .drain
                .oldest
                .as_ref()
                .map_or(Self::Engine, Self::of_holder)
        } else {
            Self::Engine
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderTally {
    pub site: String,
    pub kind: HolderKind,
    pub ad_hoc: bool,
    pub count: u32,
    pub max_age_ms: u64,
}

impl HolderTally {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "site": self.site,
            "kind": self.kind.as_str(),
            "ad_hoc": self.ad_hoc,
            "count": self.count,
            "max_age_ms": self.max_age_ms,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldEdge {
    Failing {
        clause: FoldsFailingClause,
        at_ms: u64,
        snapshot: FoldHealthSnapshot,
    },
    Recovered {
        at_ms: u64,
        failing_for_ms: u64,
        folds_failed_during: u64,
        peak_log_bytes: u64,
        log_bytes_after: u64,
        holders: Vec<HolderTally>,
    },
}

#[derive(Debug)]
struct OpenEpisode {
    since_ms: u64,
    failures_before: u64,
    peak_log_bytes: u64,
}

const EDGES_KEPT: usize = 64;

#[derive(Debug, Default)]
pub struct FoldStreak {
    streak: u32,
    failing_since_ms: Option<u64>,
    streak_reached_at_ms: Option<u64>,
    required_failures_total: u64,
    success_seq: u64,
    last_success_at_ms: Option<u64>,
    last_success_log_bytes_after: Option<u64>,
    holders: Vec<HolderTally>,
    other_holders: u32,
    engine_failures: u32,
    in_engine_failures: u32,
    log_over_since_ms: Option<u64>,
    last_log_bytes: u64,
    episode: Option<OpenEpisode>,
    edges: std::collections::VecDeque<FoldEdge>,
}

impl FoldStreak {
    pub fn folded(&mut self, now_ms: u64, log_bytes_after: u64) -> u32 {
        self.latch(now_ms);
        if let Some(episode) = self.episode.take() {
            let holders = self.snapshot(self.last_log_bytes).holders;
            self.push_edge(FoldEdge::Recovered {
                at_ms: now_ms,
                failing_for_ms: now_ms.saturating_sub(episode.since_ms),
                folds_failed_during: self
                    .required_failures_total
                    .saturating_sub(episode.failures_before),
                peak_log_bytes: episode.peak_log_bytes.max(self.last_log_bytes),
                log_bytes_after,
                holders,
            });
        }
        self.streak = 0;
        self.failing_since_ms = None;
        self.streak_reached_at_ms = None;
        self.success_seq += 1;
        self.last_success_at_ms = Some(now_ms);
        self.last_success_log_bytes_after = Some(log_bytes_after);
        self.holders.clear();
        self.other_holders = 0;
        self.engine_failures = 0;
        self.in_engine_failures = 0;
        self.log_over_since_ms = None;
        self.last_log_bytes = log_bytes_after;
        0
    }

    pub fn failed(
        &mut self,
        now_ms: u64,
        required: bool,
        log_bytes: u64,
        blocker: FoldBlocker,
    ) -> u32 {
        self.latch(now_ms);
        self.last_log_bytes = log_bytes;
        if !required {
            self.latch(now_ms);
            return self.streak;
        }
        self.streak = self.streak.saturating_add(1);
        self.required_failures_total += 1;
        self.failing_since_ms.get_or_insert(now_ms);
        if self.streak == FOLDS_FAILING_STREAK {
            self.streak_reached_at_ms = Some(now_ms);
        }
        match blocker {
            FoldBlocker::Engine => self.engine_failures += 1,
            FoldBlocker::InEngine => self.in_engine_failures += 1,
            FoldBlocker::Holder {
                site,
                kind,
                ad_hoc,
                age_ms,
            } => {
                if let Some(tally) = self.holders.iter_mut().find(|tally| tally.site == site) {
                    tally.count += 1;
                    tally.max_age_ms = tally.max_age_ms.max(age_ms);
                } else if self.holders.len() < HOLDER_SITES_KEPT {
                    self.holders.push(HolderTally {
                        site,
                        kind,
                        ad_hoc,
                        count: 1,
                        max_age_ms: age_ms,
                    });
                } else {
                    self.other_holders += 1;
                }
            }
        }
        self.latch(now_ms);
        self.streak
    }

    pub fn observe_log(&mut self, now_ms: u64, log_bytes: u64, maintenance_read_open: bool) {
        self.last_log_bytes = log_bytes;
        if maintenance_read_open || log_bytes < FOLDS_FAILING_LOG_BYTES {
            self.log_over_since_ms = None;
        } else {
            self.log_over_since_ms.get_or_insert(now_ms);
        }
        self.latch(now_ms);
    }

    pub fn take_edges(&mut self) -> Vec<FoldEdge> {
        self.edges.drain(..).collect()
    }

    pub fn streak(&self) -> u32 {
        self.streak
    }

    pub fn success_seq(&self) -> u64 {
        self.success_seq
    }

    pub fn last_log_bytes(&self) -> u64 {
        self.last_log_bytes
    }

    fn latch(&mut self, now_ms: u64) {
        if let Some(episode) = &mut self.episode {
            episode.peak_log_bytes = episode.peak_log_bytes.max(self.last_log_bytes);
            return;
        }
        let snapshot = self.snapshot(self.last_log_bytes);
        let Some(clause) = snapshot.failing(now_ms) else {
            return;
        };
        let at_ms = snapshot
            .clause_held_since_ms(clause)
            .unwrap_or(now_ms)
            .min(now_ms);
        self.episode = Some(OpenEpisode {
            since_ms: at_ms,
            failures_before: self
                .required_failures_total
                .saturating_sub(u64::from(self.streak)),
            peak_log_bytes: self.last_log_bytes,
        });
        self.push_edge(FoldEdge::Failing {
            clause,
            at_ms,
            snapshot,
        });
    }

    fn push_edge(&mut self, edge: FoldEdge) {
        if self.edges.len() == EDGES_KEPT {
            self.edges.pop_front();
        }
        self.edges.push_back(edge);
    }

    pub fn snapshot(&self, logical_log_bytes: u64) -> FoldHealthSnapshot {
        let mut holders = self.holders.clone();
        holders.sort_by(|a, b| b.count.cmp(&a.count).then(b.max_age_ms.cmp(&a.max_age_ms)));
        FoldHealthSnapshot {
            fold_streak: self.streak,
            failing_since_ms: self.failing_since_ms,
            streak_reached_at_ms: self.streak_reached_at_ms,
            required_failures_total: self.required_failures_total,
            success_seq: self.success_seq,
            last_fold_succeeded_at_ms: self.last_success_at_ms,
            last_success_log_bytes_after: self.last_success_log_bytes_after,
            logical_log_bytes,
            log_over_since_ms: self.log_over_since_ms,
            holders,
            other_holders: self.other_holders,
            engine_failures: self.engine_failures,
            in_engine_failures: self.in_engine_failures,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldsFailingClause {
    ConsecutiveFailures,
    LogSize,
}

impl FoldsFailingClause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConsecutiveFailures => "consecutive_failures",
            Self::LogSize => "log_size",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FoldHealthSnapshot {
    pub fold_streak: u32,
    pub failing_since_ms: Option<u64>,
    pub streak_reached_at_ms: Option<u64>,
    pub required_failures_total: u64,
    pub success_seq: u64,
    pub last_fold_succeeded_at_ms: Option<u64>,
    pub last_success_log_bytes_after: Option<u64>,
    pub logical_log_bytes: u64,
    pub log_over_since_ms: Option<u64>,
    pub holders: Vec<HolderTally>,
    pub other_holders: u32,
    pub engine_failures: u32,
    pub in_engine_failures: u32,
}

const MIB: u64 = 1024 * 1024;

impl FoldHealthSnapshot {
    pub fn failing(&self, now_ms: u64) -> Option<FoldsFailingClause> {
        if self.fold_streak >= FOLDS_FAILING_STREAK {
            Some(FoldsFailingClause::ConsecutiveFailures)
        } else if self.log_over_since_ms.is_some_and(|since| {
            now_ms.saturating_sub(since) >= FOLDS_FAILING_LOG_FOR.as_millis() as u64
        }) {
            Some(FoldsFailingClause::LogSize)
        } else {
            None
        }
    }

    pub fn clause_held_since_ms(&self, clause: FoldsFailingClause) -> Option<u64> {
        match clause {
            FoldsFailingClause::ConsecutiveFailures => {
                self.streak_reached_at_ms.or(self.failing_since_ms)
            }
            FoldsFailingClause::LogSize => self
                .log_over_since_ms
                .map(|since| since + FOLDS_FAILING_LOG_FOR.as_millis() as u64),
        }
    }

    pub fn failing_sentence(&self, now_ms: u64) -> Option<String> {
        self.failing(now_ms)
            .map(|_| format!("database log not folding: {}", self.describe(now_ms)))
    }

    pub fn describe(&self, now_ms: u64) -> String {
        let minutes = |since: u64| now_ms.saturating_sub(since) / 60_000;
        let run = match self.failing_since_ms {
            Some(since) if self.fold_streak > 0 => format!(
                "{} folds in a row failed over {} min",
                self.fold_streak,
                minutes(since)
            ),
            _ => "no fold has failed since the last success".to_owned(),
        };
        let over = self
            .log_over_since_ms
            .map(|since| {
                format!(
                    ", over {} MiB for {} min",
                    FOLDS_FAILING_LOG_BYTES / MIB,
                    minutes(since)
                )
            })
            .unwrap_or_default();
        let mut blockers: Vec<String> = self
            .holders
            .iter()
            .map(|tally| {
                let file = tally.site.rsplit('/').next().unwrap_or(&tally.site);
                let ad_hoc = if tally.ad_hoc { " (ad hoc)" } else { "" };
                format!("{file} ×{}{ad_hoc}", tally.count)
            })
            .collect();
        for (label, count) in [
            ("other holders", self.other_holders),
            ("engine refused", self.engine_failures),
            ("attempt still in engine", self.in_engine_failures),
        ] {
            if count > 0 {
                blockers.push(format!("{label} ×{count}"));
            }
        }
        let blockers = if blockers.is_empty() {
            String::new()
        } else {
            format!("; holders {}", blockers.join(", "))
        };
        format!(
            "{run}; log {} MiB{over}{blockers}",
            self.logical_log_bytes / MIB
        )
    }
}

pub fn degraded_reason(
    write_path: &WritePathSnapshot,
    folds: &FoldHealthSnapshot,
    now_ms: u64,
) -> Option<String> {
    write_path
        .stuck_reason_sentence()
        .or_else(|| folds.failing_sentence(now_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQUIRED: bool = true;

    fn holder(site: &str, ad_hoc: bool, age_ms: u64) -> FoldBlocker {
        FoldBlocker::Holder {
            site: site.to_owned(),
            kind: if ad_hoc {
                HolderKind::PooledRead
            } else {
                HolderKind::PooledWrite
            },
            ad_hoc,
            age_ms,
        }
    }

    #[test]
    fn a_required_failure_counts_and_an_unrequired_one_changes_nothing() {
        let mut streak = FoldStreak::default();
        assert_eq!(streak.failed(1_000, REQUIRED, 0, FoldBlocker::Engine), 1);
        let before = streak.snapshot(0);
        assert_eq!(
            streak.failed(2_000, !REQUIRED, 0, holder("read.rs:992", true, 22_000)),
            1
        );
        assert_eq!(streak.snapshot(0), before);
        assert_eq!(before.failing_since_ms, Some(1_000));
        assert_eq!(before.engine_failures, 1);
        assert_eq!(before.required_failures_total, 1);
    }

    #[test]
    fn a_success_of_any_size_ends_the_run_and_advances_the_sequence() {
        let mut streak = FoldStreak::default();
        for at in 1..=FOLDS_FAILING_STREAK as u64 {
            streak.failed(at, REQUIRED, 0, holder("recompute.rs:2606", false, at));
        }
        streak.observe_log(5, FOLDS_FAILING_LOG_BYTES, false);
        let failing = streak.snapshot(FOLDS_FAILING_LOG_BYTES);
        assert_eq!(failing.fold_streak, FOLDS_FAILING_STREAK);
        assert_eq!(
            failing.streak_reached_at_ms,
            Some(FOLDS_FAILING_STREAK as u64)
        );
        assert_eq!(
            failing.failing(10),
            Some(FoldsFailingClause::ConsecutiveFailures)
        );

        assert_eq!(streak.folded(100, 3 * MIB), 0);
        let folded = streak.snapshot(3 * MIB);
        assert_eq!(folded.fold_streak, 0);
        assert_eq!(folded.success_seq, failing.success_seq + 1);
        assert_eq!(folded.last_fold_succeeded_at_ms, Some(100));
        assert_eq!(folded.last_success_log_bytes_after, Some(3 * MIB));
        assert!(folded.holders.is_empty());
        assert_eq!(folded.failing_since_ms, None);
        assert_eq!(folded.log_over_since_ms, None);
        assert_eq!(
            folded.required_failures_total,
            u64::from(FOLDS_FAILING_STREAK)
        );
        assert_eq!(folded.failing(u64::MAX), None);
    }

    #[test]
    fn holders_are_tallied_most_frequent_first_and_capped() {
        let mut streak = FoldStreak::default();
        streak.failed(1, REQUIRED, 0, holder("read.rs:992", true, 22_000));
        for age in [4_000, 14_852] {
            streak.failed(2, REQUIRED, 0, holder("recompute.rs:2606", false, age));
        }
        for site in 0..HOLDER_SITES_KEPT + 3 {
            streak.failed(3, REQUIRED, 0, holder(&format!("site.rs:{site}"), false, 1));
        }
        let snapshot = streak.snapshot(0);
        assert_eq!(snapshot.holders.len(), HOLDER_SITES_KEPT);
        assert_eq!(snapshot.other_holders, 5);
        assert_eq!(snapshot.holders[0].site, "recompute.rs:2606");
        assert_eq!(snapshot.holders[0].count, 2);
        assert_eq!(snapshot.holders[0].max_age_ms, 14_852);
        assert_eq!(snapshot.holders[0].kind, HolderKind::PooledWrite);
        assert_eq!(snapshot.holders[1].site, "read.rs:992");
        assert!(snapshot.holders[1].ad_hoc);
        let sentence = snapshot.describe(60_003);
        assert!(
            sentence.contains("holders recompute.rs:2606 ×2, read.rs:992 ×1 (ad hoc)"),
            "{sentence}"
        );
        assert!(sentence.ends_with("other holders ×5"), "{sentence}");
    }

    #[test]
    fn the_size_clock_starts_pauses_for_a_maintenance_read_and_resets_on_success() {
        let five_minutes = FOLDS_FAILING_LOG_FOR.as_millis() as u64;
        let mut streak = FoldStreak::default();
        streak.observe_log(0, FOLDS_FAILING_LOG_BYTES - 1, false);
        assert_eq!(streak.snapshot(0).log_over_since_ms, None);

        streak.observe_log(1_000, FOLDS_FAILING_LOG_BYTES, false);
        streak.observe_log(2_000, FOLDS_FAILING_LOG_BYTES * 2, false);
        let over = streak.snapshot(FOLDS_FAILING_LOG_BYTES * 2);
        assert_eq!(over.log_over_since_ms, Some(1_000));
        assert_eq!(over.failing(1_000 + five_minutes - 1), None);
        assert_eq!(
            over.failing(1_000 + five_minutes),
            Some(FoldsFailingClause::LogSize)
        );
        assert_eq!(
            over.clause_held_since_ms(FoldsFailingClause::LogSize),
            Some(1_000 + five_minutes)
        );
        assert!(over
            .failing_sentence(1_000 + five_minutes)
            .unwrap()
            .starts_with("database log not folding: no fold has failed since the last success; log 4096 MiB, over 2048 MiB for 5 min"));

        streak.observe_log(3_000, FOLDS_FAILING_LOG_BYTES * 2, true);
        assert_eq!(streak.snapshot(0).log_over_since_ms, None);
        streak.observe_log(4_000, FOLDS_FAILING_LOG_BYTES * 2, false);
        assert_eq!(streak.snapshot(0).log_over_since_ms, Some(4_000));

        streak.folded(5_000, 0);
        assert_eq!(streak.snapshot(0).log_over_since_ms, None);
    }

    fn kinds(edges: &[FoldEdge]) -> Vec<&'static str> {
        edges
            .iter()
            .map(|edge| match edge {
                FoldEdge::Failing { .. } => "failing",
                FoldEdge::Recovered { .. } => "recovered",
            })
            .collect()
    }

    #[test]
    fn an_episode_that_opens_and_closes_between_looks_yields_both_edges() {
        let mut streak = FoldStreak::default();
        let k = u64::from(FOLDS_FAILING_STREAK);
        for at in 1..=k {
            streak.failed(at * 1_000, REQUIRED, 900 * MIB, FoldBlocker::Engine);
        }
        streak.folded(k * 1_000 + 500, 2 * MIB);
        let edges = streak.take_edges();
        assert_eq!(kinds(&edges), vec!["failing", "recovered"]);
        let FoldEdge::Failing {
            clause,
            at_ms,
            snapshot,
        } = &edges[0]
        else {
            unreachable!()
        };
        assert_eq!(*clause, FoldsFailingClause::ConsecutiveFailures);
        assert_eq!(*at_ms, k * 1_000);
        assert_eq!(snapshot.fold_streak, FOLDS_FAILING_STREAK);
        assert_eq!(snapshot.logical_log_bytes, 900 * MIB);
        assert_eq!(
            edges[1],
            FoldEdge::Recovered {
                at_ms: k * 1_000 + 500,
                failing_for_ms: 500,
                folds_failed_during: k,
                peak_log_bytes: 900 * MIB,
                log_bytes_after: 2 * MIB,
                holders: Vec::new(),
            }
        );
        assert!(streak.take_edges().is_empty());
    }

    #[test]
    fn an_open_episode_closes_at_the_first_success_however_the_looks_land() {
        let mut streak = FoldStreak::default();
        let k = u64::from(FOLDS_FAILING_STREAK);
        for at in 1..=k {
            streak.failed(at, REQUIRED, 0, holder("recompute.rs:2606", false, 1));
        }
        assert_eq!(kinds(&streak.take_edges()), vec!["failing"]);

        streak.failed(100, REQUIRED, 0, holder("read.rs:992", true, 52_232));
        streak.folded(200, 5 * MIB);
        streak.folded(300, MIB);
        streak.failed(400, REQUIRED, 0, holder("overlap.rs:580", false, 1));
        let edges = streak.take_edges();
        assert_eq!(kinds(&edges), vec!["recovered"]);
        let FoldEdge::Recovered {
            at_ms,
            folds_failed_during,
            log_bytes_after,
            holders,
            ..
        } = &edges[0]
        else {
            unreachable!()
        };
        assert_eq!(*at_ms, 200);
        assert_eq!(*folds_failed_during, k + 1);
        assert_eq!(*log_bytes_after, 5 * MIB);
        let sites: Vec<&str> = holders.iter().map(|tally| tally.site.as_str()).collect();
        assert_eq!(sites, vec!["recompute.rs:2606", "read.rs:992"]);
        assert_eq!(streak.streak(), 1);
    }

    #[test]
    fn a_size_deadline_passed_before_the_kth_failure_names_the_size_crossing() {
        let for_ms = FOLDS_FAILING_LOG_FOR.as_millis() as u64;
        let big = FOLDS_FAILING_LOG_BYTES + MIB;
        let mut streak = FoldStreak::default();
        streak.observe_log(0, big, false);
        for at in 1..u64::from(FOLDS_FAILING_STREAK) {
            streak.failed(at * 1_000, REQUIRED, big, FoldBlocker::Engine);
        }
        assert!(streak.take_edges().is_empty());
        streak.failed(for_ms + 30_000, REQUIRED, big, FoldBlocker::Engine);
        let edges = streak.take_edges();
        assert_eq!(kinds(&edges), vec!["failing"]);
        assert!(matches!(
            edges[0],
            FoldEdge::Failing { clause: FoldsFailingClause::LogSize, at_ms, .. } if at_ms == for_ms
        ));
    }

    #[test]
    fn a_size_crossing_between_looks_opens_before_the_fold_closes_it() {
        let for_ms = FOLDS_FAILING_LOG_FOR.as_millis() as u64;
        let mut streak = FoldStreak::default();
        streak.observe_log(1_000, FOLDS_FAILING_LOG_BYTES, false);
        assert!(streak.take_edges().is_empty());
        streak.folded(1_000 + 6 * 60_000, 0);
        let edges = streak.take_edges();
        assert_eq!(kinds(&edges), vec!["failing", "recovered"]);
        assert!(matches!(
            edges[0],
            FoldEdge::Failing { clause: FoldsFailingClause::LogSize, at_ms, .. } if at_ms == 1_000 + for_ms
        ));
    }

    #[test]
    fn a_stuck_write_path_is_the_reason_before_folds_failing() {
        let mut folds = FoldHealthSnapshot {
            fold_streak: FOLDS_FAILING_STREAK,
            failing_since_ms: Some(0),
            logical_log_bytes: 1_975 * MIB,
            ..FoldHealthSnapshot::default()
        };
        let write_path = WritePathSnapshot {
            oldest_pooled_write: None,
            pooled_write_ages_ms: Vec::new(),
            folds_blocked_since_oldest: 0,
            pooled_writes_held: 0,
            pooled_writes_waiting: 0,
            oldest_waiter_age: None,
            slots: 32,
            logical_log_bytes: 0,
        };
        assert_eq!(
            degraded_reason(&write_path, &folds, 23 * 60_000).as_deref(),
            Some("database log not folding: 8 folds in a row failed over 23 min; log 1975 MiB")
        );
        let mut stuck = write_path.clone();
        stuck.oldest_waiter_age = Some(Duration::from_secs(31));
        assert!(degraded_reason(&stuck, &folds, 0)
            .unwrap()
            .starts_with("database writes stuck: "));
        folds.fold_streak = FOLDS_FAILING_STREAK - 1;
        assert_eq!(degraded_reason(&write_path, &folds, 0), None);
    }
}
