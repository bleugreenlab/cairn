//! Branch previews: a branch's frontend served live over a sanitized copy of
//! the operator's data, for an agent or the operator to look at (see
//! `docs/previews.md`). A preview is evidence offered on the PR card; no
//! state of one ever refuses or delays a merge.
//!
//! - [`build`]: where preview runner builds live, seeding, locks and eviction.
//! - [`lifecycle`]: main's preview service, which starts, follows and stops
//!   previews, and the hooks that stop them.
//! - [`refresh`]: the installed runner's owed seed refresh, admitted by host
//!   load.
//! - [`relevance`]: whether a diff changes what a preview shows.
//! - [`runner`]: what a preview runner (`cairn-orch --preview`) is, and what
//!   it refuses.
//! - [`seed`]: the sanitized copy of the operator's data a preview runs over.
//! - [`select`]: whether a branch shares main's runner or builds its own.
//! - [`store`]: the `previews` row and the `preview_events` instrument.

pub mod build;
pub mod capture;
pub mod card;
pub mod lifecycle;
pub mod refresh;
pub mod relevance;
pub mod runner;
pub mod seed;
pub mod select;
pub mod store;
