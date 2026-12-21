use cairn_db::storage::merge_queue::{EntryPrecondition, EntryState, QueueEntry};
pub use cairn_merge_queue_core::planner::*;

pub(super) fn project(entry: &QueueEntry) -> AdmissionEntry {
    AdmissionEntry {
        id: entry.id.clone(),
        priority: entry.priority,
        risk_tier: entry.risk_tier,
        pin_bump: entry
            .precondition
            .as_ref()
            .is_some_and(|precondition| precondition.kind == EntryPrecondition::PinBump),
        queued: entry.state == EntryState::Queued,
        checked_in_at_ms: entry.checked_in_at_ms,
        first_checked_in_at_ms: entry.first_checked_in_at_ms,
    }
}
