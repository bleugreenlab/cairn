//! Merge request operations — Cairn-native merge lifecycle management.
//!
//! The `merge_requests` table owns the merge lifecycle. When GitHub is
//! connected, it syncs bidirectionally with a GitHub PR, but GitHub is
//! an extension, not the foundation.

pub mod artifact_sync;
pub(crate) mod changed_files_backfill;
pub mod conflict;
pub mod conflict_probe;
pub mod context;
pub mod helpers;
pub mod landing_journal;
pub mod landing_policy;
pub mod lane_snapshot;
pub mod merge_metrics;
pub mod port;
pub mod queries;
pub mod resolution;
pub mod snapshot;
pub mod submission;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
