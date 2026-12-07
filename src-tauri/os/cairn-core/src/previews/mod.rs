//! Branch previews: a branch's frontend served live over a sanitized copy of
//! the operator's data, for an agent or the operator to look at (see
//! `docs/previews.md`).
//!
//! - [`runner`]: what a preview runner (`cairn-orch --preview`) is, and what
//!   it refuses.

pub mod runner;
