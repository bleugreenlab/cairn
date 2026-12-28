use crate::IssueStatus;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoadmapStatus {
    Active,
    Paused,
    Done,
    Closed,
}

impl RoadmapStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Done => "done",
            Self::Closed => "closed",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "done" => Ok(Self::Done),
            "closed" => Ok(Self::Closed),
            other => Err(format!(
                "unknown roadmap status `{other}`: expected active, paused, done or closed"
            )),
        }
    }

    pub fn is_ended(self) -> bool {
        matches!(self, Self::Done | Self::Closed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SliceState {
    Dropped,
    Done,
    InProgress,
    Blocked,
    Ready,
}

impl SliceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dropped => "dropped",
            Self::Done => "done",
            Self::InProgress => "in_progress",
            Self::Blocked => "blocked",
            Self::Ready => "ready",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SliceFacts {
    pub dropped: bool,
    pub upstream: Vec<usize>,
    pub issues: Vec<IssueStatus>,
}

fn is_done(slice: &SliceFacts) -> bool {
    !slice.dropped
        && !slice.issues.is_empty()
        && slice
            .issues
            .iter()
            .all(|status| matches!(status, IssueStatus::Merged | IssueStatus::Done))
}

fn is_running(status: &IssueStatus) -> bool {
    match status {
        IssueStatus::Active
        | IssueStatus::Queued
        | IssueStatus::Waiting
        | IssueStatus::Complete => true,
        IssueStatus::Backlog
        | IssueStatus::Parked
        | IssueStatus::Failed
        | IssueStatus::Merged
        | IssueStatus::Closed
        | IssueStatus::Done => false,
    }
}

pub fn slice_states(slices: &[SliceFacts]) -> Vec<SliceState> {
    slices
        .iter()
        .map(|slice| {
            if slice.dropped {
                SliceState::Dropped
            } else if is_done(slice) {
                SliceState::Done
            } else if slice.issues.iter().any(is_running) {
                SliceState::InProgress
            } else if slice
                .upstream
                .iter()
                .any(|index| !slices[*index].dropped && !is_done(&slices[*index]))
            {
                SliceState::Blocked
            } else {
                SliceState::Ready
            }
        })
        .collect()
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoadmapProgress {
    pub done: usize,
    pub total: usize,
    pub in_progress: usize,
    pub ready: usize,
    pub blocked: usize,
    pub dropped: usize,
}

impl RoadmapProgress {
    pub fn of(states: &[SliceState]) -> Self {
        let mut progress = Self::default();
        for state in states {
            match state {
                SliceState::Dropped => progress.dropped += 1,
                SliceState::Done => progress.done += 1,
                SliceState::InProgress => progress.in_progress += 1,
                SliceState::Blocked => progress.blocked += 1,
                SliceState::Ready => progress.ready += 1,
            }
        }
        progress.total = states.len() - progress.dropped;
        progress
    }

    pub fn is_complete(&self) -> bool {
        self.total > 0 && self.done == self.total
    }
}

pub fn dependency_cycle(upstream: &[Vec<usize>]) -> Option<Vec<usize>> {
    #[derive(Clone, Copy, PartialEq)]
    enum Mark {
        New,
        Open,
        Closed,
    }
    let mut marks = vec![Mark::New; upstream.len()];
    for root in 0..upstream.len() {
        if marks[root] != Mark::New {
            continue;
        }
        marks[root] = Mark::Open;
        let mut path = vec![(root, 0)];
        while let Some((node, next)) = path.last_mut() {
            let Some(&target) = upstream[*node].get(*next) else {
                marks[*node] = Mark::Closed;
                path.pop();
                continue;
            };
            *next += 1;
            match marks[target] {
                Mark::Closed => {}
                Mark::New => {
                    marks[target] = Mark::Open;
                    path.push((target, 0));
                }
                Mark::Open => {
                    let mut cycle: Vec<usize> = path
                        .iter()
                        .map(|(node, _)| *node)
                        .skip_while(|node| *node != target)
                        .collect();
                    cycle.push(target);
                    return Some(cycle);
                }
            }
        }
    }
    None
}

pub fn is_roadmap_slug(slug: &str) -> bool {
    slug.len() <= 64
        && slug.split('-').all(|run| {
            !run.is_empty()
                && run
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slice(upstream: &[usize], issues: &[IssueStatus]) -> SliceFacts {
        SliceFacts {
            dropped: false,
            upstream: upstream.to_vec(),
            issues: issues.to_vec(),
        }
    }

    #[test]
    fn one_issue_of_each_status_derives_the_slice_state() {
        for status in IssueStatus::ALL {
            let expected = match status {
                IssueStatus::Merged | IssueStatus::Done => SliceState::Done,
                IssueStatus::Active
                | IssueStatus::Queued
                | IssueStatus::Waiting
                | IssueStatus::Complete => SliceState::InProgress,
                IssueStatus::Backlog
                | IssueStatus::Parked
                | IssueStatus::Failed
                | IssueStatus::Closed => SliceState::Ready,
            };
            assert_eq!(
                slice_states(&[slice(&[], std::slice::from_ref(&status))]),
                [expected],
                "{status}"
            );
        }
    }

    #[test]
    fn every_attached_issue_must_land_for_a_slice_to_be_done() {
        use IssueStatus::*;
        let state = |issues: &[IssueStatus]| slice_states(&[slice(&[], issues)])[0];
        assert_eq!(state(&[Merged, Done]), SliceState::Done);
        assert_eq!(state(&[Merged, Closed]), SliceState::Ready);
        assert_eq!(state(&[Merged, Backlog]), SliceState::Ready);
        assert_eq!(state(&[Merged, Active]), SliceState::InProgress);
        assert_eq!(state(&[]), SliceState::Ready);
    }

    #[test]
    fn an_unfinished_upstream_blocks_and_a_dropped_one_does_not() {
        let mut slices = [
            slice(&[], &[]),
            slice(&[0], &[]),
            slice(&[0], &[IssueStatus::Active]),
        ];
        assert_eq!(
            slice_states(&slices),
            [
                SliceState::Ready,
                SliceState::Blocked,
                SliceState::InProgress
            ]
        );
        slices[0].dropped = true;
        assert_eq!(
            slice_states(&slices),
            [
                SliceState::Dropped,
                SliceState::Ready,
                SliceState::InProgress
            ]
        );
        slices[0] = slice(&[], &[IssueStatus::Merged]);
        assert_eq!(slice_states(&slices)[1], SliceState::Ready);
    }

    #[test]
    fn progress_counts_live_slices_and_an_empty_roadmap_is_not_complete() {
        use SliceState::*;
        let progress = RoadmapProgress::of(&[Done, Dropped, Ready]);
        assert_eq!((progress.done, progress.total, progress.dropped), (1, 2, 1));
        assert!(!progress.is_complete());
        assert!(RoadmapProgress::of(&[Done, Dropped]).is_complete());
        assert!(!RoadmapProgress::of(&[Dropped]).is_complete());
        assert!(!RoadmapProgress::of(&[]).is_complete());
    }

    #[test]
    fn a_cycle_is_named_and_a_diamond_is_not_one() {
        assert_eq!(
            dependency_cycle(&[vec![], vec![0], vec![0], vec![1, 2]]),
            None
        );
        assert_eq!(dependency_cycle(&[vec![0]]), Some(vec![0, 0]));
        assert_eq!(
            dependency_cycle(&[vec![], vec![0, 3], vec![1], vec![2]]),
            Some(vec![1, 3, 2, 1])
        );
    }

    #[test]
    fn slugs_are_lowercase_runs_joined_by_single_hyphens() {
        for slug in ["a", "slice-2b", "0"] {
            assert!(is_roadmap_slug(slug), "{slug}");
        }
        for slug in ["", "-a", "a-", "a--b", "A", "a b", "a/b", &"a".repeat(65)] {
            assert!(!is_roadmap_slug(slug), "{slug}");
        }
    }
}
