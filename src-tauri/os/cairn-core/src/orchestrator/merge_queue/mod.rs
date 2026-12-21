//! The merge queue coordinator (docs/checks.md, "Merge queue").
//!
//! The queue's durable state lives in `cairn_db::storage::merge_queue`. This
//! module decides what that state should become: which checked-in heads form
//! the next batch in each pool ([`planner`]), how the ordinary Pool H batch
//! size adapts ([`BatchSizing`]), which heads combine textually onto the
//! exact base ([`screen`]), which lanes and pool a candidate's diff needs
//! ([`scope`]), and the sealed tree the queue tests and publishes ([`seal`]).
//!
//! Its boundaries: the harness checks heads in and withdraws them
//! ([`check_in`], driven by the harness's [`ingress`]), the base-merge policy gates check-in and publication
//! ([`policy`]), siblings are reached through installed [`ports`] whose real
//! delegates are [`adapters`], and lane observations are read as verdicts and
//! failure identities ([`evidence`]). The effect [`driver`] runs a batch end
//! to end, and the [`supervisor`] runs one driver per project whose opt-in
//! and [`ports::capabilities`] hold.

pub mod adapters;
pub mod check_in;
pub mod driver;
pub mod evidence;
pub mod ingress;
pub mod planner;
pub mod policy;
pub mod ports;
pub use cairn_merge_queue_core::recovery;
pub mod regenerator;
pub mod repair;
pub mod scope;
pub mod screen;
pub mod seal;
pub mod supervisor;
#[cfg(test)]
mod test_repo;

pub use crate::config::project_settings::{BatchSizing, SizingSignal};
pub use ports::note_base_advance;

pub fn install_issue_projection() {
    cairn_db::storage::merge_queue::on_entry_activity(recompute_issue_projection);
}

fn recompute_issue_projection<'a>(
    conn: &'a cairn_db::storage::TrackedConnection,
    issue_id: &'a str,
) -> futures_util::future::BoxFuture<'a, cairn_db::storage::DbResult<()>> {
    Box::pin(async move {
        crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id)
            .await
            .map(|_| ())
    })
}
