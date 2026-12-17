pub mod batch;
pub mod file;
pub mod program;
mod summer2026;

use cairn_common::read::ReadSegment;

pub use batch::{
    compose_read, handle_read_batch, read_batch, read_budget_for, Composed, ReadOptions,
};
pub use file::handle_read_file;
pub(crate) use file::produce_file_segment_with;
pub use program::{
    compose_program_read, ProgramReadError, ProgramReadErrorCode, ProgramReadLimits,
    ProgramReadRefusal, ProgramReadResult,
};

use cairn_core_base::git::object_read;

pub(crate) use cairn_core_base::storage::render as view;
pub(crate) use cairn_core_base::storage::render::error_segment;

#[cfg(test)]
mod archived_reconstruct_tests;

// WHY: `Segment` is the per-target hot path, so boxing it would allocate on
// every read to satisfy a size heuristic.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Produced {
    Segment(ReadSegment),
    Suspended(String),
    Declined(String),
    Effectful(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FenceAsk {
    Ask,
    // WHY: a `run` item served as a read must not raise a question its caller
    // never asked; the same item placed on a machine meets its own containment.
    Decline,
    DeclineEffects,
}

struct ArchivedReader;

impl cairn_core_base::storage::render::ArchivedFileRenderer for ArchivedReader {
    fn produce_archived_file_segment(
        &self,
        target: &str,
        bytes: &[u8],
        composition: cairn_core_base::storage::render::ReadComposition,
    ) -> Result<ReadSegment, String> {
        file::produce_archived_file_segment(target, bytes, composition)
    }

    fn archived_target_support(&self, target: &str) -> Result<(), String> {
        file::archived_file_target_support(target)
    }
}

pub fn archived_file_renderer(
) -> &'static dyn cairn_core_base::storage::render::ArchivedFileRenderer {
    static READER: ArchivedReader = ArchivedReader;
    &READER
}
