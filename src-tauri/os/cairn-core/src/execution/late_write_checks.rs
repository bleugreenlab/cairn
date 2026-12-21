use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

const FOLDED_COMMITS_NAMED: usize = 8;

pub(crate) const SHORT_COMMIT_LEN: usize = 12;

#[derive(Debug, Default)]
struct JobWaves {
    open: usize,
    newest_planned: Option<u64>,
    newest_finished: bool,
    lane_verdicts: HashMap<String, u64>,
    superseded: SupersededWaves,
}

impl JobWaves {
    fn is_current(&self, failure: &FoldedFailure) -> bool {
        self.lane_verdicts.get(&failure.lane) == Some(&failure.seq)
    }
}

#[derive(Debug, Default)]
struct State {
    next_wave: u64,
    jobs: HashMap<String, JobWaves>,
}

#[derive(Debug, Default)]
pub(crate) struct LateWriteChecks {
    state: Mutex<State>,
}

impl LateWriteChecks {
    pub(crate) fn open(self: &Arc<Self>, job_id: &str, wave_id: &str) -> WaveTicket {
        self.open_ordered(job_id, wave_id, None)
    }

    pub(crate) fn open_recovered(
        self: &Arc<Self>,
        job_id: &str,
        wave_id: &str,
        order: i64,
    ) -> WaveTicket {
        self.open_ordered(job_id, wave_id, Some(order as u64))
    }

    fn open_ordered(
        self: &Arc<Self>,
        job_id: &str,
        wave_id: &str,
        restored: Option<u64>,
    ) -> WaveTicket {
        let mut state = self.lock();
        let seq = restored.unwrap_or_else(|| {
            state
                .next_wave
                .max(chrono::Utc::now().timestamp_millis() as u64)
        });
        state.next_wave = state.next_wave.max(seq + 1);
        state.jobs.entry(job_id.to_string()).or_default().open += 1;
        drop(state);
        WaveTicket {
            registry: self.clone(),
            job_id: job_id.to_string(),
            wave_id: wave_id.to_string(),
            seq,
            opened_at_ms: seq as i64,
            commit: OnceLock::new(),
            failed: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct SupersededWaves {
    pub(crate) commits: Vec<String>,
    pub(crate) total: usize,
    pub(crate) failures: Vec<FoldedFailure>,
}

impl SupersededWaves {
    fn push(&mut self, commit: Option<&str>, failures: Vec<FoldedFailure>) {
        self.total += 1;
        if let (Some(commit), true) = (commit, self.commits.len() < FOLDED_COMMITS_NAMED) {
            self.commits.push(short_commit(commit).to_string());
        }
        self.failures.extend(failures);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FoldedFailure {
    pub(crate) commit: Option<String>,
    pub(crate) lane: String,
    seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaneVerdict {
    Passed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LateDisposition {
    Superseded,
    Deliver(Option<SupersededWaves>),
}

#[derive(Debug)]
pub(crate) struct WaveTicket {
    registry: Arc<LateWriteChecks>,
    job_id: String,
    wave_id: String,
    seq: u64,
    opened_at_ms: i64,
    commit: OnceLock<String>,
    failed: Mutex<Vec<String>>,
}

impl WaveTicket {
    pub(crate) fn recorded<'a>(&self, verdicts: impl IntoIterator<Item = (&'a str, LaneVerdict)>) {
        let mut failed = Vec::new();
        let mut state = self.registry.lock();
        let job = state.jobs.entry(self.job_id.clone()).or_default();
        for (lane, verdict) in verdicts {
            let newest = job
                .lane_verdicts
                .entry(lane.to_string())
                .or_insert(self.seq);
            *newest = (*newest).max(self.seq);
            if verdict == LaneVerdict::Failed {
                failed.push(lane.to_string());
            }
        }
        drop(state);
        self.failed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(failed);
    }

    fn current_failures(&self, job: &JobWaves) -> Vec<FoldedFailure> {
        self.failed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|lane| FoldedFailure {
                commit: self.commit().map(|commit| short_commit(commit).to_string()),
                lane: lane.clone(),
                seq: self.seq,
            })
            .filter(|failure| job.is_current(failure))
            .collect()
    }

    pub(crate) fn planned(&self, commit: &str) {
        let _ = self.commit.set(commit.to_string());
        let mut state = self.registry.lock();
        let job = state.jobs.entry(self.job_id.clone()).or_default();
        if job.newest_planned.is_none_or(|newest| newest < self.seq) {
            job.newest_planned = Some(self.seq);
            job.newest_finished = false;
        }
    }

    pub(crate) fn settle_late(&self) -> LateDisposition {
        let mut state = self.registry.lock();
        let Some(job) = state.jobs.get_mut(&self.job_id) else {
            return LateDisposition::Deliver(None);
        };
        let failures = self.current_failures(job);
        if job.newest_planned.is_some_and(|newest| newest > self.seq) {
            if !job.newest_finished {
                job.superseded.push(self.commit(), failures);
                return LateDisposition::Superseded;
            }
            if failures.is_empty() {
                return LateDisposition::Superseded;
            }
        }
        if job.newest_planned == Some(self.seq) {
            job.newest_finished = true;
        }
        let mut superseded = std::mem::take(&mut job.superseded);
        superseded
            .failures
            .retain(|failure| job.is_current(failure));
        LateDisposition::Deliver((superseded.total > 0).then_some(superseded))
    }

    pub(crate) fn commit(&self) -> Option<&str> {
        self.commit.get().map(String::as_str)
    }

    pub(crate) fn restore_finished(&self) {
        let mut state = self.registry.lock();
        if let Some(job) = state.jobs.get_mut(&self.job_id) {
            if job.newest_planned == Some(self.seq) {
                job.newest_finished = true;
            }
        }
    }

    pub(crate) fn opened_at_ms(&self) -> i64 {
        self.opened_at_ms
    }

    pub(crate) fn wave_id(&self) -> &str {
        &self.wave_id
    }

    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }
}

impl Drop for WaveTicket {
    fn drop(&mut self) {
        let mut state = self.registry.lock();
        if let Some(job) = state.jobs.get_mut(&self.job_id) {
            if job.newest_planned == Some(self.seq) {
                job.newest_finished = true;
            }
            job.open = job.open.saturating_sub(1);
            if job.open == 0 {
                state.jobs.remove(&self.job_id);
            }
        }
    }
}

pub(crate) fn short_commit(commit: &str) -> &str {
    commit.get(..SHORT_COMMIT_LEN).unwrap_or(commit)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(n: usize) -> String {
        format!("{n:0>40}")
    }

    #[test]
    fn a_burst_of_eight_sends_only_the_newest_wave_naming_the_rest() {
        let registry = Arc::new(LateWriteChecks::default());
        let tickets: Vec<_> = (0..8)
            .map(|n| {
                let ticket = registry.open("job-a", &format!("toolu_{n}"));
                ticket.planned(&commit(n));
                ticket
            })
            .collect();
        let dispositions: Vec<_> = tickets.iter().map(WaveTicket::settle_late).collect();
        assert!(dispositions[..7]
            .iter()
            .all(|d| *d == LateDisposition::Superseded));
        assert_eq!(
            dispositions[7],
            LateDisposition::Deliver(Some(SupersededWaves {
                commits: (0..7).map(|n| commit(n)[..12].to_string()).collect(),
                total: 7,
                failures: Vec::new(),
            }))
        );
    }

    #[test]
    fn an_older_wave_settling_after_the_newest_is_still_superseded() {
        let registry = Arc::new(LateWriteChecks::default());
        let older = registry.open("job-a", "toolu_old");
        older.planned(&commit(1));
        let newer = registry.open("job-a", "toolu_new");
        newer.planned(&commit(2));
        assert_eq!(newer.settle_late(), LateDisposition::Deliver(None));
        assert_eq!(older.settle_late(), LateDisposition::Superseded);
    }

    #[test]
    fn a_newer_wave_that_planned_nothing_supersedes_nothing() {
        let registry = Arc::new(LateWriteChecks::default());
        let older = registry.open("job-a", "toolu_old");
        older.planned(&commit(1));
        let _docs_only = registry.open("job-a", "toolu_docs");
        assert_eq!(older.settle_late(), LateDisposition::Deliver(None));
    }

    #[test]
    fn another_jobs_waves_supersede_nothing() {
        let registry = Arc::new(LateWriteChecks::default());
        let mine = registry.open("job-a", "toolu_a");
        mine.planned(&commit(1));
        let theirs = registry.open("job-b", "toolu_b");
        theirs.planned(&commit(2));
        assert_eq!(mine.settle_late(), LateDisposition::Deliver(None));
    }

    #[test]
    fn a_jobs_state_ends_with_its_last_open_wave() {
        let registry = Arc::new(LateWriteChecks::default());
        let older = registry.open("job-a", "toolu_old");
        older.planned(&commit(1));
        let inline = registry.open("job-a", "toolu_inline");
        inline.planned(&commit(2));
        assert_eq!(older.settle_late(), LateDisposition::Superseded);
        drop(older);
        drop(inline);

        let later = registry.open("job-a", "toolu_later");
        later.planned(&commit(3));
        assert_eq!(later.settle_late(), LateDisposition::Deliver(None));
    }

    fn failed_lanes(disposition: &LateDisposition) -> Vec<(Option<String>, String)> {
        let LateDisposition::Deliver(Some(folded)) = disposition else {
            panic!("expected a delivery with a fold, got {disposition:?}");
        };
        folded
            .failures
            .iter()
            .map(|failure| (failure.commit.clone(), failure.lane.clone()))
            .collect()
    }

    #[test]
    fn a_superseded_failure_no_newer_verdict_covers_is_folded_by_name() {
        let registry = Arc::new(LateWriteChecks::default());
        let a = registry.open("job-a", "toolu_a");
        a.planned(&commit(1));
        let b = registry.open("job-a", "toolu_b");
        b.planned(&commit(2));
        a.recorded([
            ("rust-fmt", LaneVerdict::Failed),
            ("rust-lint", LaneVerdict::Passed),
        ]);
        assert_eq!(a.settle_late(), LateDisposition::Superseded);
        let delivered = b.settle_late();
        assert_eq!(
            failed_lanes(&delivered),
            vec![(Some(commit(1)[..12].to_string()), "rust-fmt".to_string())]
        );
    }

    #[test]
    fn a_newer_verdict_on_the_lane_retires_a_superseded_failure() {
        for b_records_first in [false, true] {
            let registry = Arc::new(LateWriteChecks::default());
            let a = registry.open("job-a", "toolu_a");
            a.planned(&commit(1));
            let b = registry.open("job-a", "toolu_b");
            b.planned(&commit(2));
            if b_records_first {
                b.recorded([("rust-fmt", LaneVerdict::Passed)]);
                a.recorded([("rust-fmt", LaneVerdict::Failed)]);
                assert_eq!(a.settle_late(), LateDisposition::Superseded);
            } else {
                a.recorded([("rust-fmt", LaneVerdict::Failed)]);
                assert_eq!(a.settle_late(), LateDisposition::Superseded);
                b.recorded([("rust-fmt", LaneVerdict::Passed)]);
            }
            assert!(failed_lanes(&b.settle_late()).is_empty());
        }
    }

    #[test]
    fn a_lane_failed_by_two_superseded_waves_is_named_once() {
        let registry = Arc::new(LateWriteChecks::default());
        let tickets: Vec<_> = (0..3)
            .map(|n| {
                let ticket = registry.open("job-a", &format!("toolu_{n}"));
                ticket.planned(&commit(n));
                ticket
            })
            .collect();
        tickets[0].recorded([("rust-fmt", LaneVerdict::Failed)]);
        tickets[1].recorded([("rust-fmt", LaneVerdict::Failed)]);
        tickets[0].settle_late();
        tickets[1].settle_late();
        assert_eq!(
            failed_lanes(&tickets[2].settle_late()),
            vec![(Some(commit(1)[..12].to_string()), "rust-fmt".to_string())]
        );
    }

    #[test]
    fn a_current_failure_settling_after_the_newest_finished_is_sent_on_its_own() {
        let registry = Arc::new(LateWriteChecks::default());
        let failing = registry.open("job-a", "toolu_failing");
        failing.planned(&commit(1));
        let passing = registry.open("job-a", "toolu_passing");
        passing.planned(&commit(2));
        let newest = registry.open("job-a", "toolu_newest");
        newest.planned(&commit(3));
        failing.recorded([("rust-fmt", LaneVerdict::Failed)]);
        passing.recorded([("rust-lint", LaneVerdict::Passed)]);
        assert_eq!(newest.settle_late(), LateDisposition::Deliver(None));
        assert_eq!(passing.settle_late(), LateDisposition::Superseded);
        assert_eq!(failing.settle_late(), LateDisposition::Deliver(None));
    }
    #[test]
    fn a_recovered_delivered_pass_covers_an_older_failure_arriving_after_restart() {
        let registry = Arc::new(LateWriteChecks::default());
        let old = registry.open_recovered("job", "old", 10);
        old.planned("old-commit");
        let newer = registry.open_recovered("job", "new", 20);
        newer.planned("new-commit");
        newer.recorded([("suite", LaneVerdict::Passed)]);
        newer.restore_finished();
        old.recorded([("suite", LaneVerdict::Failed)]);
        assert_eq!(old.settle_late(), LateDisposition::Superseded);
        let latest = registry.open_recovered("job", "latest", 30);
        latest.planned("latest-commit");
        let again = registry.open_recovered("job", "new", 20);
        again.planned("new-commit");
        again.recorded([("suite", LaneVerdict::Passed)]);
        again.restore_finished();
        latest.recorded([("suite", LaneVerdict::Failed)]);
        assert!(matches!(latest.settle_late(), LateDisposition::Deliver(_)));
    }
}
