//! Stewarding a pull request a fork project contributes to its upstream
//! repository (cairn/9036): the PR's identity read from GitHub, the record
//! of it (`cairn_db::storage::upstream_contributions`), and the rules every
//! step shares. Filing names the PR (`execution.contribution`), the
//! `upstream_contribution` operator request's `adopt` act starts the round's
//! branch at the fork tip, and its `update` act fast-forwards the PR's head
//! branch on origin. Nothing here writes toward upstream: the only writes go
//! to origin, and the only upstream calls are reads of one PR.
//!
//! A job cut from upstream's default branch (`execution.cutFrom`, [`cut`])
//! ports fork-main landings onto it, and its PR step hands the verified
//! branch to the contribution request instead of opening a pull request.

mod activity;
pub mod cut;
pub mod filing;
pub(crate) mod github;
pub mod ledger;
pub mod poll;
pub mod refresh;
pub mod render;
pub mod stack;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

/// What a launch carries toward upstream, frozen into its snapshot: a
/// stewarded pull request or a cut of fork landings, never both.
#[derive(Debug, Clone)]
pub enum UpstreamWork {
    Steward(crate::models::ContributionTarget),
    Cut(crate::models::UpstreamCut),
}

impl UpstreamWork {
    pub fn kind(&self) -> UpstreamKind {
        match self {
            Self::Steward(_) => UpstreamKind::Steward,
            Self::Cut(_) => UpstreamKind::Cut,
        }
    }
}

/// Which [`UpstreamWork`] a launch carries, without its payload: what the
/// configuration checks need, since they run before a stewarding round's
/// reservation exists. Each launch attaches its own payload to the snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamKind {
    Steward,
    Cut,
}

/// [`UpstreamWork`] as a filing starts it: a stewarding round runs under the
/// execution id its `adopt` request already names.
#[derive(Debug, Clone)]
pub enum UpstreamLaunch {
    Steward(filing::ContributionLaunch),
    Cut(crate::models::UpstreamCut),
}

impl From<filing::ContributionLaunch> for UpstreamLaunch {
    fn from(launch: filing::ContributionLaunch) -> Self {
        Self::Steward(launch)
    }
}
