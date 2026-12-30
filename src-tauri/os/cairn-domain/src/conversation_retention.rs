use std::time::Duration;

const HOUR_SECS: u64 = 60 * 60;
const DAY_SECS: u64 = 24 * HOUR_SECS;

pub const REOPEN_GRACE: Duration = Duration::from_secs(DAY_SECS);

pub const ORPHAN_MIN_AGE: Duration = Duration::from_secs(7 * DAY_SECS);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionFacts {
    pub status: String,
    pub terminal_reason: Option<String>,
    pub reopenable: bool,
    pub closed_at: Option<i64>,
    pub has_live_run: bool,
    pub has_unlaunched_child: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Keep {
    Open,
    Failed,
    LiveRun,
    PendingFork,
    Grace,
    RecentOrphan,
}

impl Keep {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Failed => "failed",
            Self::LiveRun => "live_run",
            Self::PendingFork => "pending_fork",
            Self::Grace => "grace",
            Self::RecentOrphan => "recent_orphan",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeleteReason {
    Rotation(Option<String>),
    ResolutionPastGrace(String),
    Orphan,
}

impl DeleteReason {
    pub fn label(&self) -> String {
        match self {
            Self::Rotation(reason) => reason.clone().unwrap_or_else(|| "unrecorded".to_string()),
            Self::ResolutionPastGrace(reason) => reason.clone(),
            Self::Orphan => "orphan".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Keep(Keep),
    Delete(DeleteReason),
}

pub fn verdict(facts: &[SessionFacts], last_written: i64, now: i64) -> Verdict {
    if facts.is_empty() {
        return if last_written < now - ORPHAN_MIN_AGE.as_secs() as i64 {
            Verdict::Delete(DeleteReason::Orphan)
        } else {
            Verdict::Keep(Keep::RecentOrphan)
        };
    }
    let unclosed: Vec<&SessionFacts> = facts.iter().filter(|f| f.status != "closed").collect();
    if !unclosed.is_empty() {
        return Verdict::Keep(if unclosed.iter().all(|f| f.status == "failed") {
            Keep::Failed
        } else {
            Keep::Open
        });
    }
    if facts.iter().any(|f| f.has_live_run) {
        return Verdict::Keep(Keep::LiveRun);
    }
    if facts.iter().any(|f| f.has_unlaunched_child) {
        return Verdict::Keep(Keep::PendingFork);
    }
    let grace_start = now - REOPEN_GRACE.as_secs() as i64;
    if facts
        .iter()
        .any(|f| f.reopenable && f.closed_at.unwrap_or(last_written) > grace_start)
    {
        return Verdict::Keep(Keep::Grace);
    }
    match facts.iter().find(|f| f.reopenable) {
        Some(resolved) => Verdict::Delete(DeleteReason::ResolutionPastGrace(
            resolved.terminal_reason.clone().unwrap_or_default(),
        )),
        None => Verdict::Delete(DeleteReason::Rotation(
            facts.iter().find_map(|f| f.terminal_reason.clone()),
        )),
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct Tally {
    pub count: usize,
    pub bytes: u64,
}

impl Tally {
    pub fn add(&mut self, bytes: u64) {
        self.count += 1;
        self.bytes += bytes;
    }
}

impl std::iter::Sum for Tally {
    fn sum<I: Iterator<Item = Self>>(tallies: I) -> Self {
        tallies.fold(Self::default(), |total, tally| Self {
            count: total.count + tally.count,
            bytes: total.bytes + tally.bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;
    const MINUTE: i64 = 60;
    const HOUR: i64 = HOUR_SECS as i64;
    const DAY: i64 = DAY_SECS as i64;

    fn closed(reason: Option<&str>, reopenable: bool, closed_at: i64) -> SessionFacts {
        SessionFacts {
            status: "closed".into(),
            terminal_reason: reason.map(str::to_string),
            reopenable,
            closed_at: Some(closed_at),
            has_live_run: false,
            has_unlaunched_child: false,
        }
    }

    fn with_status(status: &str) -> SessionFacts {
        SessionFacts {
            status: status.into(),
            closed_at: None,
            ..closed(None, false, 0)
        }
    }

    #[test]
    fn what_a_session_may_still_replay_is_kept() {
        let old = NOW - 400 * DAY;
        let cases = [
            (vec![with_status("open")], old, Keep::Open),
            (vec![with_status("failed")], old, Keep::Failed),
            (
                vec![closed(Some("issue_merged"), true, NOW - 23 * HOUR)],
                old,
                Keep::Grace,
            ),
            (
                vec![SessionFacts {
                    has_live_run: true,
                    ..closed(Some("issue_merged"), true, NOW - 30 * DAY)
                }],
                old,
                Keep::LiveRun,
            ),
            (
                vec![SessionFacts {
                    has_unlaunched_child: true,
                    ..closed(Some("rotated_reseed"), false, NOW - 30 * DAY)
                }],
                old,
                Keep::PendingFork,
            ),
            (
                vec![
                    closed(Some("rotated_message_replacement"), false, NOW - 30 * DAY),
                    with_status("open"),
                ],
                old,
                Keep::Open,
            ),
            (vec![], NOW - 6 * DAY, Keep::RecentOrphan),
            (
                vec![SessionFacts {
                    closed_at: None,
                    ..closed(Some("issue_closed"), true, 0)
                }],
                NOW - 23 * HOUR,
                Keep::Grace,
            ),
        ];
        for (facts, last_written, keep) in cases {
            assert_eq!(
                verdict(&facts, last_written, NOW),
                Verdict::Keep(keep),
                "{facts:?}"
            );
        }
    }

    #[test]
    fn what_nothing_will_replay_is_deleted() {
        for reason in [
            Some("rotated_cache_expiry"),
            Some("rotated_reseed"),
            Some("rotated_compaction"),
            Some("operator_compact"),
            Some("provider_change"),
            Some("provider_silence_already_terminal_reconciled"),
            Some("superseded"),
            Some("turn_settled"),
            None,
        ] {
            assert_eq!(
                verdict(&[closed(reason, false, NOW - MINUTE)], NOW, NOW),
                Verdict::Delete(DeleteReason::Rotation(reason.map(str::to_string))),
                "{reason:?}"
            );
        }
        for reason in [
            "issue_merged",
            "issue_done",
            "issue_closed",
            "node_removed",
            "job_cancelled",
        ] {
            assert_eq!(
                verdict(&[closed(Some(reason), true, NOW - 25 * HOUR)], NOW, NOW),
                Verdict::Delete(DeleteReason::ResolutionPastGrace(reason.to_string())),
                "{reason}"
            );
        }
        assert_eq!(
            verdict(&[], NOW - 8 * DAY, NOW),
            Verdict::Delete(DeleteReason::Orphan)
        );
    }
}
