pub mod batch_output;
pub mod columns;
pub mod encoding;
pub mod history;
pub mod job_history;
pub mod reconstruct;

// WHY: exposed under test-utils, not only cfg(test), so the unfenced integration lane
// (tests/turso_sync_roundtrip.rs) builds the same event fixtures the in-crate tests use.
#[cfg(any(test, feature = "test-utils"))]
pub mod event_fixture;

// WHY: the byte-exact archived-read tests live in the mcp read layer, above this seam, so they
// share this fixture with reconstruct's own tests through test-utils.
#[cfg(any(test, feature = "test-utils"))]
pub mod reconstruct_fixture;

pub use cairn_codec::codec::{compress, decompress, CODEC_NONE, CODEC_ZSTD_V1};
pub use cairn_codec::diff;
pub use cairn_codec::diff::{
    count_commits_ahead, list_range_commits, range_changed_paths, render_range_file_diffs,
    render_range_patch, NodeDiffFile, RangeCommit, RangeFileSummary, RangePatch,
};
pub use cairn_codec::objects::{ObjectStore, ResolvePathError};
pub use cairn_codec::packfile::build_execution_pack;

#[cfg(any(test, feature = "test-utils"))]
pub use cairn_codec::testutil;

pub use reconstruct::{
    load_execution_pack, reconstruct_events, reconstruct_events_reporting, segment_hashes,
    Reconstruction, RECONSTRUCT_BATCH_BYTES, RECONSTRUCT_BATCH_ROWS,
};
