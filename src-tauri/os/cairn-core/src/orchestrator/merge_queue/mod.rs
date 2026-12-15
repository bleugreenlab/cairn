//! The merge queue coordinator's pure core (docs/checks.md, "Merge queue").
//!
//! The queue's durable state lives in `cairn_db::storage::merge_queue`. This
//! module decides what that state should become: which checked-in heads form
//! the next batch in each pool ([`planner`]), how the ordinary Pool H batch
//! size adapts ([`BatchSizing`]), which heads combine textually onto the
//! exact base ([`screen`]), which lanes and pool a candidate's diff needs
//! ([`scope`]), and the sealed tree the queue tests and publishes ([`seal`]).
//! None of it performs a transition, files a check or publishes; the effect
//! driver that does is wired separately, behind the project's opt-in.

pub mod planner;
pub mod scope;
pub mod screen;
pub mod seal;
#[cfg(test)]
mod test_repo;

pub use crate::config::project_settings::{BatchSizing, SizingSignal};
