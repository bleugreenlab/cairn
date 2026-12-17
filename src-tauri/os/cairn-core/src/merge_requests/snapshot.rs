//! The generation-fenced projection of one pull request.

use super::conflict::{SourceConflicts, StoreView};
use super::resolution::{GitHubProse, PrNodeResolution};
use crate::models::{MergeableState, PrCache, PrState};
use crate::orchestrator::Orchestrator;
use std::path::Path;

/// One line describing what a refresh actually found, for the reply an agent or
/// a person reads after asking for one.
///
/// Both PR-action dispatch surfaces produce this sentence, so it lives once: a
/// second copy is a second place for an unbound change to be described with a
/// pull-request number it does not have.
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

/// A pull request found on GitHub by its head branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredPr {
    pub number: i32,
    pub url: String,
    /// GitHub's own state string, upper-cased (`OPEN` | `CLOSED` | `MERGED`).
    pub state: String,
}

/// The verified publication state of a change whose row carries no pull-request
/// number.
///
/// Note that "could not tell" ([`Publication::Unknown`]) is a distinct state
/// from every "not published" state. A probe that failed establishes nothing,
/// and collapsing it into an answer — in either direction — is the same error as
/// trusting the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Publication {
    /// The project has no GitHub remote at all, so the branch itself is the
    /// change under review and there is no pull request to disagree with.
    LocalOnly,
    /// The branch has not reached the remote.
    BranchAbsent,
    /// The branch is on the remote, but no pull request references it.
    NoPullRequest,
    /// A pull request exists for this branch and can be bound to the row.
    Bound(DiscoveredPr),
    /// The probe itself could not run or could not reach the remote.
    Unknown { reason: String },
}

/// The pull request's head against the branch as the store now holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadDivergence {
    /// The commit the pull request describes.
    pub pr_head: String,
    /// The commit the branch actually holds.
    pub branch_head: String,
    /// Whether the pull request's head is an ancestor of the branch head — the
    /// ordinary "the push has not caught up" case, as opposed to two histories
    /// that have genuinely parted.
    pub pr_is_behind: bool,
}

/// What comparing the pull request's head with the branch head established.
/// `Unknown` is distinct from `Equal`: a comparison that could not run (an empty
/// head from GitHub, a store read that failed) proves nothing about the heads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadComparison {
    /// Both sides hold this commit.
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

/// Classify the pull request's head against the branch head the store holds.
/// `branch_head` is `None` when the store could not be read; `pr_is_behind` is
/// asked only when the heads differ.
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
    /// The warning line for a pull request whose head is not the branch head.
    ///
    /// Everything GitHub reports for such a PR — mergeability, checks, the
    /// diffstat — describes the head it holds, not the change under review.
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

/// The publication facts an unbound change renders, carried on the snapshot so
/// the renderer states them instead of re-probing for them.
pub struct UnboundFacts {
    /// What one probe of the world established, or `None` for a change that is
    /// already merged or closed and has nothing left to publish.
    pub publication: Option<Publication>,
    pub source_branch: String,
    /// Why the most recent attempt to open a pull request failed, when it did.
    pub failure: Option<String>,
}

/// The complete PR projection every surface renders, materialized once per
/// generation.
///
/// One structure for all of it is the point. Before this, the desktop's refresh
/// and the `/pr` artifact each fetched GitHub state and ran their own `jj`
/// probes to answer the same questions, so two readers of one pull request paid
/// for it twice and could disagree about the answer.
pub struct PrSnapshot {
    pub conflict_observation: Option<ConflictObservation>,
    pub cache: PrCache,
    /// Present only for a change with no pull request bound to it.
    pub unbound: Option<UnboundFacts>,
    pub branches: Option<(String, String)>,
    /// The PR head against the branch head; `Unknown` for an unbound or
    /// no-longer-open pull request, or when the comparison could not run.
    pub heads: HeadComparison,
    /// Read through the same store view as `heads`.
    pub conflict: SourceConflicts,
    pub github_head: Option<String>,
    pub github_changed_files: Option<i64>,
    /// When this snapshot began reading the world it describes: GitHub for a
    /// bound pull request, origin and the branch store for an unbound change.
    /// Taken before the first read, so it can understate how recent the facts
    /// are but never overstate it.
    ///
    /// This is not `cache.fetched_at`. That carries the row's
    /// `github_fetched_at`, which a refresh confirming nothing moved leaves
    /// untouched (a timestamp-only write would re-excite every mounted reader),
    /// so it records the last change-bearing fetch and cannot say when anyone
    /// last looked. This value is never persisted or emitted.
    pub read_at: i64,
    /// When this snapshot stops describing the live world on its own, or `None`
    /// for a settled change that only an exact invalidation can move.
    pub expires_at: Option<i64>,
    /// A merge or close GitHub reported that the row had not recorded when this
    /// snapshot was computed.
    pub observed: Option<ObservedResolution>,
    /// Work Cairn's own landing record still owes this pull request.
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

/// How many times an observation verified itself against the store. Counted
/// only in test builds; the PR host constructs observations whatever features
/// its build of the engine unified, so the field itself is unconditional.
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
        // Only accepted refresh generations settle observations. Recheck the
        // authority before acting on cached evidence, especially a clean proof.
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

/// What a refresh found Cairn's landing record still owes a pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LandingFollowUp {
    /// A publication's outcome is unknown: settle it from the target's
    /// history. Until then GitHub's closed state is no evidence either way.
    Recover,
    /// The row records a landing GitHub still shows open: comment and close.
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

/// GitHub says a pull request is merged or closed, and its `merge_requests` row
/// does not: someone other than Cairn resolved it.
pub struct ObservedResolution {
    /// The row's owner (`merge_requests.job_id`), which the resolution keys on.
    pub owner_id: String,
    pub resolution: PrNodeResolution,
    pub merged_commit: Option<String>,
    /// The head GitHub merged: the exact source commit that route landed.
    pub merged_source: Option<String>,
    pub project_id: String,
    pub target_branch: Option<String>,
    /// When GitHub says the merge or close happened.
    pub resolved_at: Option<i64>,
    /// The title and body GitHub showed when it was observed, which tell a
    /// record Cairn rewrote after the resolution from one someone else wrote.
    pub github_prose: Option<GitHubProse>,
}

/// A change whose remote signals are still resolving — GitHub computes
/// mergeability asynchronously, and a check run in flight has no verdict yet —
/// is genuinely live, so it re-reads on a short window.
pub const UNRESOLVED_FRESHNESS_SECS: i64 = 15;
/// An open change whose signals HAVE resolved rides a long window. A transition
/// Cairn makes (a push, a merge, a prose edit) advances the generation exactly.
/// A merge made elsewhere is found when origin's base advances past the store
/// through the external-resolution observer; a close made elsewhere moves nothing on
/// origin, so a reader within this window, or a later one, is what sees it.
pub const RESOLVED_FRESHNESS_SECS: i64 = 300;

impl PrSnapshot {
    /// A merged or closed change is settled: no further remote fact about it can
    /// change without a transition that invalidates this snapshot outright.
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

    /// Why this snapshot publishes UNKNOWN mergeability, when Cairn knows: the
    /// pull request holds a different head than the branch, or the store could
    /// not judge the pair. `None` when GitHub itself has not computed its answer.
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
