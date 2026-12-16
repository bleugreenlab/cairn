//! Structured batch read: producers, the shared view layer, and the assembler.
//!
//! A `read_batch` callback carries the resolved target array. [`batch`] classifies
//! each target, runs its producer to a [`cairn_common::read::ReadSegment`], and
//! [`view`] windows/truncates each under one shared budget while emitting the
//! enriched `=== uri [suffix] ===` header and an always-valid continue footer.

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

use cairn_core::internal::git::object_read;

// The shared view/render layer moved down into `storage::render` so `storage`
// carries no upward edge into the callback surface. Re-export it under the original `view`
// name, and re-export the non-content segment constructors, so every producer
// and suppression path uses the same structured states.
pub(crate) use cairn_core::internal::storage::render as view;
pub(crate) use cairn_core::internal::storage::render::error_segment;

#[cfg(test)]
mod archived_reconstruct_tests;

/// A producer outcome: a finished segment, or a fence suspension that must abort
/// the whole batch so the permission flow can re-dispatch it once approved.
///
/// `Segment` legitimately dwarfs `Suspended`: this is a short-lived, per-target
/// outcome that is `Segment` on every successful read, so boxing the common
/// variant would add an allocation on the hot path to satisfy a size heuristic.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Produced {
    Segment(ReadSegment),
    Suspended(String),
    /// Under [`FenceAsk::Decline`], a crossing only a prompt could allow. No
    /// permission was requested; the string says what would have been asked.
    Declined(String),
    /// Under [`FenceAsk::DeclineEffects`], reading the target would start or
    /// change something; the string says what. Nothing was produced.
    Effectful(String),
}

/// Whether a read whose target crosses the logical fence may ask for permission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FenceAsk {
    /// Raise the crossing and suspend until it is answered: an agent's own read.
    Ask,
    /// Never prompt. A crossing only a prompt could allow is declined before any
    /// permission is recorded: a `run` item served as a read must not raise a
    /// question its caller never asked, because the same item placed on a
    /// machine would meet its own containment instead.
    Decline,
    /// [`Self::Decline`], and a target whose read would do more than read (an
    /// MCP server connection, a browser session, a terminal's shared cursor)
    /// is not produced: a program's read, which must not reach a process or
    /// session its profile does not grant.
    DeclineEffects,
}

/// The mcp read layer's implementation of the archived-file render seam. Only
/// this layer can reproduce a read's rendered [`ReadSegment`] from raw bytes (it
/// re-runs the byte renderers and the in-process ast-grep/outline machinery).
struct ArchivedReader;

impl cairn_core::internal::storage::render::ArchivedFileRenderer for ArchivedReader {
    fn produce_archived_file_segment(
        &self,
        target: &str,
        bytes: &[u8],
        composition: cairn_core::internal::storage::render::ReadComposition,
    ) -> Result<ReadSegment, String> {
        file::produce_archived_file_segment(target, bytes, composition)
    }

    fn archived_target_support(&self, target: &str) -> Result<(), String> {
        file::archived_file_target_support(target)
    }
}

pub fn archived_file_renderer(
) -> &'static dyn cairn_core::internal::storage::render::ArchivedFileRenderer {
    static READER: ArchivedReader = ArchivedReader;
    &READER
}

// Grep, ast, and outline segments all carry their own counts: the grep window
// counts structured lines before rendering, and `symbols::render::Rendered`
// counts results as it assembles them. Nothing re-derives a count by reading a
// rendered body back, because rendered text cannot answer it — under the
// heading layout a file named `1:foo.rs` reads exactly like a match row, and
// one named `--` like a group separator.
