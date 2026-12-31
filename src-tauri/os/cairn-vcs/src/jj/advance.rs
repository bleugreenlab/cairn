mod boundaries;
mod budget;
mod compute;
mod content;
mod error;
mod evidence;
mod heal;
mod install;
mod integrations;
mod landing;
mod merge;
mod snapshot;
#[cfg(test)]
mod tests;

pub use budget::{
    ComputeBudget, ComputePhase, ReplayCostObservation, ReplayCostProbe, REPLAY_ENGINE_VERSION,
};
pub use compute::{
    compute_branch_advance, compute_branch_advance_with_declared, BranchAdvanceCandidate,
    DeclaredMergeEdits,
};
pub use content::{RegenerablePaths, StaleRegenerable, STALE_REGENERATION_TRAILER};
pub use error::{AdvanceComputeError, EvidenceDomain, UnverifiedIntegration};
pub use evidence::{origin_copy_is_superseded_with_accepted, AcceptedAdvanceDrops};
pub use install::{
    export_accepted_branch, export_installed_branch_advance, install_branch_advance_exported,
    install_branch_advance_local, AdvanceInstallError, InstalledBranchAdvance,
    LocallyInstalledBranchAdvance,
};
pub use integrations::RECORDED_MERGE_BASE_TRAILER;
pub use landing::{
    commit_edits_on_new_bookmark, compute_default_landing, create_bookmark_at_commit,
    install_default_landing, DetachedLanding, DetachedShape, LandingTreeEdit,
};
pub use merge::{compute_branch_merge_advance, INTEGRATED_BASE_TRAILER};
pub use snapshot::{
    capture_branch_advance, capture_branch_onto, settle_operation_heads, AdvanceCaptureError,
    AdvanceCoordinate, BranchAdvanceSnapshot, IntegrationClaim, IntegrationWithdrawal,
    SettledOperations,
};

pub(crate) use boundaries::branch_tip_divergent;
pub(super) use landing::compute_branch_squash;
pub(super) use snapshot::capture_replay;

fn block_on<T>(future: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
    // WHY: jj futures need no Tokio reactor, and a blocking worker may carry an entered Tokio
    // handle where starting another runtime would panic.
    futures::executor::block_on(future)
}
