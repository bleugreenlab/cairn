mod cpp;
mod diff;
mod go;
pub(crate) mod language;
mod paths;
pub(crate) mod preflight;
pub(crate) mod preflight_types;
mod python;
mod rust;
mod segments;
mod snapshot;
mod typescript;

pub(crate) use diff::parse_diff;
pub use language::{declarations, Declaration};
pub use segments::{canonical_segments, Segment};
pub(crate) use snapshot::Snapshot;

#[cfg(test)]
mod tests;
