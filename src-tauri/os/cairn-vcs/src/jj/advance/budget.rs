use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::error::AdvanceComputeError;
use super::snapshot::BranchAdvanceSnapshot;

#[derive(Clone, Copy, Debug)]
pub enum ComputeBudget {
    Finite(Duration),
    #[cfg(any(test, feature = "test-utils"))]
    Unbounded,
}

impl From<Duration> for ComputeBudget {
    fn from(duration: Duration) -> Self {
        Self::Finite(duration)
    }
}

impl ComputeBudget {
    pub fn duration(self) -> Option<Duration> {
        match self {
            Self::Finite(duration) => Some(duration),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Unbounded => None,
        }
    }

    pub fn scope(self, jj: &crate::jj::JjEnv) -> crate::jj::JjEnv {
        match self {
            Self::Finite(duration) => jj.with_operation_budget(duration),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Unbounded => jj.with_unbounded_compute(),
        }
    }
}

pub(super) struct Deadline {
    pub(super) expires_at: Option<Instant>,
    #[cfg(any(test, feature = "test-utils"))]
    injected: Option<Arc<crate::jj::testing::ReplayBudgetState>>,
}

impl Deadline {
    pub(super) fn new(budget: impl Into<ComputeBudget>, outer: Option<Instant>) -> Self {
        Self::at(budget.into().duration().map_or(outer, |duration| {
            let limit = Instant::now() + duration;
            Some(outer.map_or(limit, |end| end.min(limit)))
        }))
    }

    pub(super) fn at(expires_at: impl Into<Option<Instant>>) -> Self {
        Self {
            expires_at: expires_at.into(),
            #[cfg(any(test, feature = "test-utils"))]
            injected: None,
        }
    }

    pub(super) fn for_replay(
        jj: &crate::jj::JjEnv,
        snapshot: &BranchAdvanceSnapshot,
        budget: impl Into<ComputeBudget>,
    ) -> Self {
        Self::for_store(
            Self::new(budget, jj.operation_deadline).expires_at,
            &snapshot.store,
        )
    }

    pub(super) fn for_store(expires_at: Option<Instant>, store: &Path) -> Self {
        let deadline = Self::at(expires_at);
        #[cfg(any(test, feature = "test-utils"))]
        let deadline = Self {
            injected: crate::jj::testing::replay_budget(store),
            ..deadline
        };
        let _ = store;
        deadline
    }

    pub(super) fn scope(&self, jj: &crate::jj::JjEnv) -> crate::jj::JjEnv {
        #[cfg(any(test, feature = "test-utils"))]
        if self.injected.is_some() {
            return jj.with_injected_operation_budget();
        }
        match self.expires_at {
            Some(end) => jj.with_operation_budget(end.saturating_duration_since(Instant::now())),
            None => {
                #[cfg(any(test, feature = "test-utils"))]
                {
                    jj.with_unbounded_compute()
                }
                #[cfg(not(any(test, feature = "test-utils")))]
                {
                    unreachable!("production compute is always finite")
                }
            }
        }
    }

    pub(super) fn reached_step(&self, step: &str) {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(budget) = &self.injected {
            budget.reached_step(step);
        }
        crate::jj::reached_step(step);
    }

    pub(super) fn check(&self) -> Result<(), AdvanceComputeError> {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(budget) = &self.injected {
            return if budget.expired() {
                Err(AdvanceComputeError::TimedOut)
            } else {
                Ok(())
            };
        }
        if self.expires_at.is_some_and(|end| Instant::now() >= end) {
            Err(AdvanceComputeError::TimedOut)
        } else {
            Ok(())
        }
    }
}

// WHY: bump whenever a change alters the engine's work for the same branch and base; cost and
// timeout evidence is never compared across versions.
pub const REPLAY_ENGINE_VERSION: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputePhase {
    Scope,
    Rebase,
    Validate,
    Heal,
    Claims,
    Merge,
    Done,
}

impl ComputePhase {
    pub fn label(self) -> &'static str {
        match self {
            Self::Scope => "scope",
            Self::Rebase => "rebase",
            Self::Validate => "validation",
            Self::Heal => "ancestry heal",
            Self::Claims => "drop claims",
            Self::Merge => "catch-up merge",
            Self::Done => "done",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReplayCostObservation {
    pub phase: Option<ComputePhase>,
    pub branch_commits: Option<u64>,
    pub flagged_in_history: Option<u64>,
    pub flagged_after_rebase: Option<u64>,
    pub restored_commits: u64,
    pub affected_paths: Option<u64>,
    pub rebase_ms: Option<u64>,
    pub heal_ms: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct ReplayCostProbe(Arc<std::sync::Mutex<ReplayCostObservation>>);

impl ReplayCostProbe {
    pub fn observation(&self) -> ReplayCostObservation {
        self.0
            .lock()
            .map(|observed| observed.clone())
            .unwrap_or_default()
    }

    pub(super) fn record(&self, update: impl FnOnce(&mut ReplayCostObservation)) {
        if let Ok(mut observed) = self.0.lock() {
            update(&mut observed);
        }
    }
}

pub(super) fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}
