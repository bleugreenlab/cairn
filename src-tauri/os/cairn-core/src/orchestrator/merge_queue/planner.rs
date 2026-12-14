//! Which checked-in heads form the next batch in a pool.
//!
//! Admission order is priority class (P0 unblock, then queue fix, then
//! ordinary), then the original check-in time, so a fix round and a requeued
//! head keep their place. A head that must run alone (a P0 unblock, a
//! rule-flagged high-risk head, or a change to the inputs every lane reads)
//! forms a batch of one when it is first in line; otherwise ordinary heads
//! fill the batch up to the cap, passing over solo heads behind them, which
//! then lead the next admission. Nothing here waits for a batch to fill.

use cairn_db::storage::merge_queue::{
    BatchPurpose, EntryPriority, EntryState, Pool, QueueEntry, RiskTier,
};

/// What the declared check-input graph proved about a head's scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryScope {
    /// The pool its lanes run in; `None` when the graph could not prove one,
    /// which never makes a head eligible for Pool M.
    pub pool: Option<Pool>,
    /// The head changes inputs every lane reads (project or check config,
    /// workspace manifest, root lockfile, toolchain), so it runs alone.
    pub all_scope_barrier: bool,
}

impl EntryScope {
    pub fn pool(&self) -> Pool {
        self.pool.unwrap_or(Pool::H)
    }
}

/// Why a head runs alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoloReason {
    P0Unblock,
    HighRisk,
    AllScopeBarrier,
}

pub fn solo_reason(entry: &QueueEntry, scope: &EntryScope) -> Option<SoloReason> {
    if entry.priority == EntryPriority::P0Unblock {
        Some(SoloReason::P0Unblock)
    } else if entry.risk_tier == RiskTier::High {
        Some(SoloReason::HighRisk)
    } else if scope.all_scope_barrier {
        Some(SoloReason::AllScopeBarrier)
    } else {
        None
    }
}

/// A head the planner may admit, with its proven scope.
#[derive(Debug, Clone, Copy)]
pub struct Candidate<'a> {
    pub entry: &'a QueueEntry,
    pub scope: EntryScope,
}

/// The next batch to assemble.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub pool: Pool,
    pub purpose: BatchPurpose,
    /// Entry ids in candidate order.
    pub members: Vec<String>,
    pub solo: Option<SoloReason>,
}

fn admission_key(entry: &QueueEntry) -> (u8, i64, i64, &str) {
    (
        entry.priority.rank(),
        entry.first_checked_in_at_ms,
        entry.checked_in_at_ms,
        entry.id.as_str(),
    )
}

/// The next batch for `pool` from `candidates`, or `None` when no queued head
/// belongs to it. `cap` is at least one.
pub fn plan_next(pool: Pool, candidates: &[Candidate<'_>], cap: u32) -> Option<Admission> {
    let mut eligible: Vec<&Candidate<'_>> = candidates
        .iter()
        .filter(|c| c.entry.state == EntryState::Queued && c.scope.pool() == pool)
        .collect();
    eligible.sort_by(|a, b| admission_key(a.entry).cmp(&admission_key(b.entry)));
    let first = eligible.first()?;
    if let Some(reason) = solo_reason(first.entry, &first.scope) {
        let purpose = if reason == SoloReason::P0Unblock {
            BatchPurpose::MainRedFix
        } else {
            BatchPurpose::Ordinary
        };
        return Some(Admission {
            pool,
            purpose,
            members: vec![first.entry.id.clone()],
            solo: Some(reason),
        });
    }
    let members = eligible
        .iter()
        .filter(|c| solo_reason(c.entry, &c.scope).is_none())
        .take(cap.max(1) as usize)
        .map(|c| c.entry.id.clone())
        .collect();
    Some(Admission {
        pool,
        purpose: BatchPurpose::Ordinary,
        members,
        solo: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, priority: EntryPriority, at: i64) -> QueueEntry {
        QueueEntry {
            id: id.into(),
            project_id: "p".into(),
            issue_id: id.into(),
            branch: id.into(),
            head_sha: id.into(),
            authorization_ref: id.into(),
            priority,
            risk_tier: RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            evaluated_base_sha: None,
            quarantine_ref: None,
            reentry_of: None,
            fix_round: 0,
            checked_in_at_ms: at,
            first_checked_in_at_ms: at,
            state: EntryState::Queued,
            state_reason: None,
            state_since_ms: at,
            owner_batch_id: None,
        }
    }

    const H: EntryScope = EntryScope {
        pool: Some(Pool::H),
        all_scope_barrier: false,
    };

    fn members(admission: Option<Admission>) -> Vec<String> {
        admission.map(|a| a.members).unwrap_or_default()
    }

    #[test]
    fn ordinary_heads_fill_to_the_cap_in_priority_then_age_order() {
        let entries = [
            entry("late", EntryPriority::Ordinary, 30),
            entry("early", EntryPriority::Ordinary, 10),
            entry("fix", EntryPriority::QueueFix, 40),
            entry("mid", EntryPriority::Ordinary, 20),
        ];
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate { entry, scope: H })
            .collect();
        assert_eq!(
            members(plan_next(Pool::H, &candidates, 3)),
            ["fix", "early", "mid"]
        );
        assert_eq!(plan_next(Pool::M, &candidates, 3), None);
    }

    #[test]
    fn solo_heads_run_alone_when_first_and_are_passed_over_otherwise() {
        let mut risky = entry("risky", EntryPriority::Ordinary, 20);
        risky.risk_tier = RiskTier::High;
        let entries = [
            entry("a", EntryPriority::Ordinary, 10),
            risky,
            entry("b", EntryPriority::Ordinary, 30),
            entry("cfg", EntryPriority::Ordinary, 40),
        ];
        let scope = |entry: &QueueEntry| EntryScope {
            all_scope_barrier: entry.id == "cfg",
            ..H
        };
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate {
                entry,
                scope: scope(entry),
            })
            .collect();
        assert_eq!(members(plan_next(Pool::H, &candidates, 4)), ["a", "b"]);
        // Once `a` is batched, the high-risk head leads and runs alone.
        let rest: Vec<_> = candidates[1..].to_vec();
        let solo = plan_next(Pool::H, &rest, 4).unwrap();
        assert_eq!(
            (solo.members, solo.solo),
            (vec!["risky".to_string()], Some(SoloReason::HighRisk))
        );
    }

    #[test]
    fn a_p0_unblock_leads_alone_as_a_main_red_fix_and_unknown_scope_is_pool_h() {
        let entries = [
            entry("old", EntryPriority::Ordinary, 1),
            entry("p0", EntryPriority::P0Unblock, 50),
        ];
        let unknown = EntryScope {
            pool: None,
            all_scope_barrier: false,
        };
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate {
                entry,
                scope: unknown,
            })
            .collect();
        let admission = plan_next(Pool::H, &candidates, 4).unwrap();
        assert_eq!(admission.purpose, BatchPurpose::MainRedFix);
        assert_eq!(admission.members, ["p0"]);
        assert_eq!(plan_next(Pool::M, &candidates, 4), None);
    }
}
