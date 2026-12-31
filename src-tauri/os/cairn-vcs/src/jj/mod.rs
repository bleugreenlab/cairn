mod advance;
mod bookmark;
mod catch_up;
mod combine;
mod conflict;
mod diff;
mod emptied;
mod env;
mod errors;
mod export;
mod heal;
mod in_place;
mod index_files;
mod landed_receipt;
mod landing_gate;
mod leased_push;
mod maintenance;
mod merge;
mod merge_tree;
mod object_lease;
mod packed_refs;
mod publish;
mod rebuild;
mod reconcile;
mod recovery;
mod retire;
mod seal;
mod settings;
mod store_git;
mod three_way;
mod workspace;
mod worktree;

#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

pub use advance::*;
pub use bookmark::*;
pub use catch_up::*;
pub use combine::{TwinStack, VersionBase};
pub use conflict::*;
pub use diff::*;
pub use emptied::{drop_empty_commits, DroppedEmpty};
pub use env::*;
pub use errors::*;
pub use export::*;
pub use heal::*;
pub use in_place::in_place_blocking;
pub use index_files::FileFootprint;
pub use landed_receipt::{
    first_commit_above, git_commit_shape, has_landed_receipts, link_landed_receipts,
    prune_landed_receipts, GitCommitShape,
};
pub use landing_gate::*;
pub use leased_push::{
    advance_local_bookmark, confirm_leased_push, plan_divergence_merge, plan_upstream_merge,
    publish_landing_atomic, publish_landing_atomic_unrecorded, push_bookmark_expecting,
    push_commit_expecting_unrecorded, push_divergence_merge_unrecorded,
    push_managed_branch_unrecorded, push_refs_leased, push_release_tag,
    push_retiring_head_unrecorded, push_sealed_head_unrecorded, read_release_tag,
    readback_leased_push, readback_leased_push_exact, record_default_landing_push,
    record_default_origin_observation, record_leased_push, record_origin_observation,
    retire_remote_branch_unrecorded, squash_tree, upstream_merge_tree, write_empty_child,
    AcceptedHeads, AcceptedRef, DivergenceMerge, LandingPublication, LeasedPush, LeasedPushError,
    LeasedRefRole, LeasedRefUpdate, ReleaseTag, TargetProof, UpstreamMerge,
    RECORD_COMMITTED_UNVERIFIED,
};
pub use maintenance::*;
pub use merge::*;
pub use merge_tree::{ConflictFingerprint, MergeBaseline, TreeEdit, TreeEntry};
pub use object_lease::{StableStoreReader, StoreObjectLease, RECLAMATION_DEFERRED};
pub use packed_refs::{
    take_packed_refs_waited, with_packed_refs_patience, with_packed_refs_patience_async, PackedRefs,
};
pub use publish::*;
pub use rebuild::{rebuild_flagged_branch, RebuildOutcome};
pub use reconcile::*;
pub use recovery::{
    interrupted_repair_coordinates, repair_branch_recovery, validate_store_recovery,
    BookmarkRecovery, RecoveryCoordinates, RecoveryScope, RepairVerdict, RollbackFailurePhase,
    StoreValidation, SurvivorRecord,
};
pub use retire::{
    create_bookmark_expecting_absent, local_bookmark_names, read_local_branch_state,
    retire_bookmark_expecting, LocalBranchState, Retirement,
};
pub use seal::*;
pub use store_git::{MergeTree, StoreGit};
pub use three_way::*;
pub use workspace::*;
pub use worktree::*;

pub(crate) use env::quote_fileset;
pub(crate) use errors::LOST_SEAL_MSG;
#[cfg(test)]
pub(crate) use packed_refs::at_step;
pub(crate) use packed_refs::{
    packed_refs_lock_error, reached_step, run_store_rewrite, CONTENTION_DIAGNOSIS, STALE_DIAGNOSIS,
};

#[cfg(test)]
pub(crate) use worktree::{parse_grep_z, parse_ls_tree};
