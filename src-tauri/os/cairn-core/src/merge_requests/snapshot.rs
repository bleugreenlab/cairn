use super::conflict::{SourceConflicts, StoreView};
use super::resolution::{GitHubProse, PrNodeResolution};
use crate::models::{MergeableState, PrCache, PrState};
use crate::orchestrator::Orchestrator;
use std::path::Path;

pub fn refreshed_summary(cache: &PrCache) -> String {
    let subject = match cache.pr_number {
        Some(number) => format!("PR #{number}"),
        None => "this change, which has no pull request,".to_string(),
    };
    let changes = match (cache.additions, cache.deletions) {
        (Some(additions), Some(deletions)) => format!("+{additions} -{deletions}"),
        _ => "change counts unknown".to_string(),
    };
    format!("{subject} (state {}, {changes})", cache.state)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredPr {
    pub number: i32,
    pub url: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Publication {
    LocalOnly,
    BranchAbsent,
    NoPullRequest,
    Bound(DiscoveredPr),
    Unknown { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadDivergence {
    pub pr_head: String,
    pub branch_head: String,
    pub pr_is_behind: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadComparison {
    Equal(String),
    Divergent(HeadDivergence),
    Unknown,
}

impl HeadComparison {
    pub fn divergence(&self) -> Option<&HeadDivergence> {
        match self {
            Self::Divergent(divergence) => Some(divergence),
            Self::Equal(_) | Self::Unknown => None,
        }
    }
}

pub fn classify_heads(
    pr_head: &str,
    branch_head: Option<String>,
    pr_is_behind: impl FnOnce(&str) -> bool,
) -> HeadComparison {
    if pr_head.is_empty() {
        return HeadComparison::Unknown;
    }
    let Some(branch_head) = branch_head.filter(|head| !head.is_empty()) else {
        return HeadComparison::Unknown;
    };
    if branch_head == pr_head {
        return HeadComparison::Equal(branch_head);
    }
    HeadComparison::Divergent(HeadDivergence {
        pr_head: pr_head.to_string(),
        pr_is_behind: pr_is_behind(&branch_head),
        branch_head,
    })
}

impl HeadDivergence {
    pub fn note(&self, source_branch: &str) -> String {
        let held = if self.pr_is_behind {
            "an older version of"
        } else {
            "a different version of"
        };
        let remedy = if self.pr_is_behind {
            "Cairn has not published the newer commits to GitHub. Patch this artifact with action:\"publish\" to publish the branch; the reply names what blocks it if it cannot."
        } else {
            "Patch this artifact with action:\"publish\" to publish the branch; it converges only when GitHub's copy shares this branch's history, and the reply names what blocks it if it cannot."
        };
        format!(
            "⚠️ This pull request shows {held} `{source_branch}`: it holds {pr_head}, while the branch now holds {branch_head}. Every signal below — mergeability, checks, change counts — describes the version the pull request holds, not the current one. Nothing here has validated the current version. {remedy}",
            pr_head = short_commit(&self.pr_head),
            branch_head = short_commit(&self.branch_head),
        )
    }
}

pub fn short_commit(commit: &str) -> &str {
    let end = commit
        .char_indices()
        .nth(12)
        .map_or(commit.len(), |(i, _)| i);
    &commit[..end]
}

pub fn heads_differ_reason(divergence: &HeadDivergence, source_branch: &str) -> String {
    format!(
        "provider heads differ: the pull request holds {}, while `{source_branch}` holds {}",
        short_commit(&divergence.pr_head),
        short_commit(&divergence.branch_head),
    )
}

pub struct UnboundFacts {
    pub publication: Option<Publication>,
    pub source_branch: String,
    pub failure: Option<String>,
}

pub struct PrSnapshot {
    pub conflict_observation: Option<ConflictObservation>,
    pub cache: PrCache,
    pub unbound: Option<UnboundFacts>,
    pub branches: Option<(String, String)>,
    pub heads: HeadComparison,
    pub conflict: SourceConflicts,
    pub github_head: Option<String>,
    pub github_changed_files: Option<i64>,
    pub read_at: i64,
    pub expires_at: Option<i64>,
    pub observed: Option<ObservedResolution>,
    pub landing_follow_up: Option<LandingFollowUp>,
}

pub struct ConflictObservation {
    pub project_id: String,
    pub repo_path: String,
    pub branch: String,
    pub target: String,
    pub source: String,
    pub base: String,
    pub probe: crate::merge_requests::conflict_probe::CachedProbe,
    pub provider_conflicting: bool,
    pub ticket: i64,
    pub verified: tokio::sync::OnceCell<bool>,
    pub verification_runs: VerificationRuns,
}

#[derive(Debug, Default)]
pub struct VerificationRuns(
    #[cfg(any(test, feature = "test-utils"))] std::sync::atomic::AtomicUsize,
);

impl VerificationRuns {
    fn record(&self) {
        #[cfg(any(test, feature = "test-utils"))]
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn count(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl ConflictObservation {
    pub async fn settle(&self, orch: &Orchestrator, job_id: &str) {
        if self.ticket == 0 {
            return;
        }
        let verified = self
            .verified
            .get_or_init(|| async {
                self.verification_runs.record();
                let (binary, config, repo, branch, target, source, base) = (
                    orch.jj_binary_path.clone(),
                    orch.config_dir.clone(),
                    self.repo_path.clone(),
                    self.branch.clone(),
                    self.target.clone(),
                    self.source.clone(),
                    self.base.clone(),
                );
                tokio::task::spawn_blocking(move || {
                    let view = StoreView::capture(&binary, &config, &repo);
                    view.bookmark_commit(&branch).as_deref() == Some(source.as_str())
                        && view.bookmark_commit(&target).as_deref() == Some(base.as_str())
                })
                .await
                .unwrap_or(false)
            })
            .await;
        if !verified {
            return;
        }
        let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
            return;
        };
        let store =
            cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&self.repo_path));
        match crate::orchestrator::base_advance::preparation::held_by_parent_conflict(
            &db,
            &store,
            &self.branch,
            &self.target,
        )
        .await
        {
            Ok(None) => {}
            Ok(Some(_)) | Err(_) => return,
        }
        if let Err(error) = crate::merge_requests::conflict_probe::observe(
            orch,
            &db,
            crate::orchestrator::conflict_wake::Observation {
                project_id: &self.project_id,
                branch: &self.branch,
                source_head: &self.source,
                base_head: &self.base,
                paths: &self.probe.paths,
                detail: self.probe.detail.as_deref(),
            },
            &self.probe,
            self.provider_conflicting,
            self.ticket,
        )
        .await
        {
            log::warn!("PR conflict observation failed: {error}");
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LandingFollowUp {
    Recover,
    SettleGitHub,
}

impl LandingFollowUp {
    pub fn of(
        recorded_status: Option<&str>,
        github: &PrState,
        unsettled_landing: bool,
    ) -> Option<Self> {
        if unsettled_landing {
            Some(Self::Recover)
        } else if recorded_status == Some("merged") && matches!(github, PrState::Open) {
            Some(Self::SettleGitHub)
        } else {
            None
        }
    }
}

pub struct ObservedResolution {
    pub owner_id: String,
    pub resolution: PrNodeResolution,
    pub merged_commit: Option<String>,
    pub merged_source: Option<String>,
    pub project_id: String,
    pub target_branch: Option<String>,
    pub resolved_at: Option<i64>,
    pub github_prose: Option<GitHubProse>,
}

pub const UNRESOLVED_FRESHNESS_SECS: i64 = 15;
pub const RESOLVED_FRESHNESS_SECS: i64 = 300;

impl PrSnapshot {
    pub fn expiry(cache: &PrCache, now: i64) -> Option<i64> {
        match cache.state {
            PrState::Merged | PrState::Closed => None,
            PrState::Open | PrState::Unpublished => {
                let unresolved = matches!(cache.mergeable, MergeableState::Unknown)
                    || matches!(
                        cache.checks_status,
                        Some(crate::models::ChecksStatus::Pending)
                    );
                Some(
                    now + if unresolved {
                        UNRESOLVED_FRESHNESS_SECS
                    } else {
                        RESOLVED_FRESHNESS_SECS
                    },
                )
            }
        }
    }

    pub fn is_expired(&self, now: i64) -> bool {
        self.expires_at.is_some_and(|expires_at| now >= expires_at)
    }

    pub fn mergeability_unknown_reason(&self) -> Option<String> {
        if self.cache.mergeable != MergeableState::Unknown {
            return None;
        }
        if let (Some(divergence), Some((source, _))) = (self.heads.divergence(), &self.branches) {
            return Some(heads_differ_reason(divergence, source));
        }
        self.conflict.unknown().map(str::to_string)
    }
}
