use cairn_common::protocol::CallbackRequest;

use super::ContributionRef;
use crate::models::{ContributionTarget, ForkSource, UpstreamCut};

pub const FORK_COMMIT_TRAILER: &str = "Cairn-Fork-Commit";

pub fn fork_commit_trailer(source: &ForkSource) -> String {
    format!(
        "{FORK_COMMIT_TRAILER}: {} {}",
        source.commit, source.issue_ref
    )
}

#[derive(Debug, Clone)]
pub struct CheckedContribution {
    pub project_id: String,
    pub target: ContributionTarget,
    pub title: String,
    pub head_sha: String,
    pub origin_owner: String,
}

impl CheckedContribution {
    pub fn adopting(&self) -> String {
        format!(
            "Adopting {} '{}': head {}:{} at {}, base {}:{}; waiting for the operator's adopt \
             acceptance.",
            self.target.display(),
            self.title,
            self.origin_owner,
            self.target.head_ref,
            short(&self.head_sha),
            self.target.upstream_full_name,
            self.target.base_ref
        )
    }

    pub fn would_adopt(&self) -> String {
        format!(
            "Would adopt {} '{}': head {}:{} at {}, base {}:{}; the execution would wait for the \
             operator's adopt acceptance. Each round accepts its current fork tip and authorizes merge catch-up for \
             its new bookmark. Nothing was written.",
            self.target.display(),
            self.title,
            self.origin_owner,
            self.target.head_ref,
            short(&self.head_sha),
            self.target.upstream_full_name,
            self.target.base_ref
        )
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedCut {
    pub project_id: String,
    pub upstream: String,
    pub cut: UpstreamCut,
}

impl ResolvedCut {
    pub fn porting(&self) -> String {
        let sources: Vec<String> = self
            .cut
            .sources
            .iter()
            .map(|source| format!("{} ({})", source.issue_ref, short(&source.commit)))
            .collect();
        let start = match &self.cut.onto {
            Some(onto) => format!(
                "the branch starts at {}'s head {}, which it needs to apply, and",
                onto.display(),
                short(&onto.head)
            ),
            None => "the branch starts at upstream's tip and".to_string(),
        };
        format!(
            "Porting {} onto {}:{}; {start} its PR step files a contribution request instead of \
             opening a fork pull request.",
            sources.join(", "),
            self.upstream,
            self.cut.upstream_branch
        )
    }
}

fn short(sha: &str) -> &str {
    sha.get(..12).unwrap_or(sha)
}

#[derive(Debug, Clone)]
pub struct ContributionFiling {
    pub named: ContributionRef,
    pub filer: CallbackRequest,
}

#[derive(Debug, Clone)]
pub struct ContributionLaunch {
    execution_id: String,
    target: ContributionTarget,
    adopt_gate: Vec<crate::routes::TriggerClause>,
}

impl ContributionLaunch {
    pub fn new(
        execution_id: String,
        target: ContributionTarget,
        adopt_gate: Vec<crate::routes::TriggerClause>,
    ) -> Self {
        Self {
            execution_id,
            target,
            adopt_gate,
        }
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        String,
        ContributionTarget,
        Vec<crate::routes::TriggerClause>,
    ) {
        (self.execution_id, self.target, self.adopt_gate)
    }
}

#[derive(Debug, Clone)]
pub enum UpstreamWork {
    Steward(ContributionTarget),
    Cut(UpstreamCut),
}

impl UpstreamWork {
    pub fn kind(&self) -> UpstreamKind {
        match self {
            Self::Steward(_) => UpstreamKind::Steward,
            Self::Cut(_) => UpstreamKind::Cut,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamKind {
    Steward,
    Cut,
}

#[derive(Debug, Clone)]
pub enum UpstreamLaunch {
    Steward(ContributionLaunch),
    Cut(UpstreamCut),
}

impl From<ContributionLaunch> for UpstreamLaunch {
    fn from(launch: ContributionLaunch) -> Self {
        Self::Steward(launch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reply_says_what_was_adopted() {
        let checked = CheckedContribution {
            project_id: "p".into(),
            target: ContributionTarget {
                contribution_id: "c".into(),
                upstream_full_name: "jundot/omlx".into(),
                pr_number: 5780,
                head_repository: "bleugreen/omlx".into(),
                head_ref: "perf/x".into(),
                base_ref: "main".into(),
            },
            title: "Prefill".into(),
            head_sha: "0123456789abcdef".repeat(2),
            origin_owner: "bleugreen".into(),
        };
        assert_eq!(
            checked.adopting(),
            "Adopting jundot/omlx#5780 'Prefill': head bleugreen:perf/x at 0123456789ab, base \
             jundot/omlx:main; waiting for the operator's adopt acceptance."
        );
        assert!(checked.would_adopt().contains("Nothing was written"));
    }
}
