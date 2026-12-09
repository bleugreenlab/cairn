//! Branch previews: a branch's frontend served live over a sanitized copy of
//! the operator's data, for an agent or the operator to look at (see
//! `docs/previews.md`).
//!
//! - [`build`]: where preview runner builds live, seeding, locks and eviction.
//! - [`lifecycle`]: main's preview service, which starts, follows and stops
//!   previews, and the hooks that stop them.
//! - [`runner`]: what a preview runner (`cairn-orch --preview`) is, and what
//!   it refuses.
//! - [`seed`]: the sanitized copy of the operator's data a preview runs over.
//! - [`select`]: whether a branch shares main's runner or builds its own.
//! - [`store`]: the `previews` row and the `preview_events` instrument.

pub mod build;
pub mod capture;
pub mod card;
pub(crate) mod hold;
pub mod lifecycle;
pub mod required;
pub mod runner;
pub mod seed;
pub mod select;
pub mod store;

pub mod waiver;
