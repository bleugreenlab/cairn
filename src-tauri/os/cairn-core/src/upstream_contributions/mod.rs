mod activity;
pub mod cut;
pub mod filing;
#[doc(hidden)]
pub mod github;
pub mod ledger;
pub mod poll;
pub mod refresh;
pub mod render;
pub mod stack;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamKind {
    Steward,
    Cut,
}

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
