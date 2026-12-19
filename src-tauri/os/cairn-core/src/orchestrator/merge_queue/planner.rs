//! Which checked-in heads form the next batch in a pool.
//!
//! A head is passed over, keeping its place, while it cannot run: a platform
//! lane it needs has no ready host, or a live batch is binding an identifier
//! rule the head also binds (two batches never allocate the same sequence
//! against one base). Heads behind it still form batches, and the plan names
//! each head it passed over and why.

use std::collections::BTreeSet;

use cairn_db::storage::merge_queue::{
    BatchPurpose, EntryPrecondition, EntryPriority, EntryState, Pool, QueueEntry, RiskTier,
};

use super::scope::ScopedLane;

/// What the declared check-input graph proved about a head's scope: the
/// planner's projection of [`super::scope::CandidateScope`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntryScope {
    /// The pool its lanes run in; `None` when the graph could not prove one,
    /// which never makes a head eligible for Pool M.
    pub pool: Option<Pool>,
    /// The head changes inputs every lane reads (project or check config,
    /// workspace manifest, root lockfile, toolchain), so it runs alone.
    pub all_scope_barrier: bool,
    /// The identifier rules the head binds.
    pub identifier_rules: BTreeSet<String>,
    /// The platform lanes the head needs.
    pub platform_lanes: Vec<ScopedLane>,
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
    PinBump,
    AllScopeBarrier,
}

pub fn solo_reason(entry: &QueueEntry, scope: &EntryScope) -> Option<SoloReason> {
    if entry.priority == EntryPriority::P0Unblock {
        Some(SoloReason::P0Unblock)
    } else if entry.risk_tier == RiskTier::High {
        Some(SoloReason::HighRisk)
    } else if entry
        .precondition
        .as_ref()
        .is_some_and(|precondition| precondition.kind == EntryPrecondition::PinBump)
    {
        Some(SoloReason::PinBump)
    } else if scope.all_scope_barrier {
        Some(SoloReason::AllScopeBarrier)
    } else {
        None
    }
}

/// A head the planner may admit, with its proven scope.
#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub entry: &'a QueueEntry,
    pub scope: EntryScope,
}

/// Why a queued head was passed over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockedOn {
    /// These platform lanes have no ready host. The head waits; it never
    /// lands on post-landing coverage alone.
    Platform { lanes: Vec<String> },
    /// A live batch is binding these identifier rules.
    IdentifierRules { rules: Vec<String> },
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

/// One pool's plan: the batch to assemble, if any, and the heads passed over,
/// in admission order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolPlan {
    pub admission: Option<Admission>,
    pub blocked: Vec<(String, BlockedOn)>,
}

fn admission_key(entry: &QueueEntry) -> (u8, i64, i64, &str) {
    (
        entry.priority.rank(),
        entry.first_checked_in_at_ms,
        entry.checked_in_at_ms,
        entry.id.as_str(),
    )
}

/// Why `scope` cannot run now, if it cannot.
fn blocked_on(
    scope: &EntryScope,
    ready: &dyn Fn(&ScopedLane) -> bool,
    busy_identifier_rules: &BTreeSet<String>,
) -> Option<BlockedOn> {
    let waiting: Vec<String> = scope
        .platform_lanes
        .iter()
        .filter(|lane| !ready(lane))
        .map(ScopedLane::lane_key)
        .collect();
    if !waiting.is_empty() {
        return Some(BlockedOn::Platform { lanes: waiting });
    }
    let busy: Vec<String> = scope
        .identifier_rules
        .intersection(busy_identifier_rules)
        .cloned()
        .collect();
    (!busy.is_empty()).then_some(BlockedOn::IdentifierRules { rules: busy })
}

/// The next batch for `pool` from `candidates`. `cap` is at least one;
/// `ready` answers whether an eligible host has capacity for the platform lane;
/// `busy_identifier_rules` are the rules live sealed batches bind.
pub fn plan_next(
    pool: Pool,
    candidates: &[Candidate<'_>],
    cap: u32,
    ready: &dyn Fn(&ScopedLane) -> bool,
    busy_identifier_rules: &BTreeSet<String>,
) -> PoolPlan {
    let mut eligible: Vec<&Candidate<'_>> = candidates
        .iter()
        .filter(|c| c.entry.state == EntryState::Queued && c.scope.pool() == pool)
        .collect();
    eligible.sort_by(|a, b| admission_key(a.entry).cmp(&admission_key(b.entry)));
    let mut plan = PoolPlan::default();
    let mut runnable: Vec<&Candidate<'_>> = Vec::with_capacity(eligible.len());
    for candidate in eligible {
        match blocked_on(&candidate.scope, ready, busy_identifier_rules) {
            Some(reason) => plan.blocked.push((candidate.entry.id.clone(), reason)),
            None => runnable.push(candidate),
        }
    }
    let Some(first) = runnable.first() else {
        return plan;
    };
    plan.admission = Some(match solo_reason(first.entry, &first.scope) {
        Some(reason) => Admission {
            pool,
            purpose: if reason == SoloReason::P0Unblock {
                BatchPurpose::MainRedFix
            } else {
                BatchPurpose::Ordinary
            },
            members: vec![first.entry.id.clone()],
            solo: Some(reason),
        },
        None => Admission {
            pool,
            purpose: BatchPurpose::Ordinary,
            members: runnable
                .iter()
                .filter(|c| solo_reason(c.entry, &c.scope).is_none())
                .take(cap.max(1) as usize)
                .map(|c| c.entry.id.clone())
                .collect(),
            solo: None,
        },
    });
    plan
}

/// Whether an admitted batch dispatches now or waits for more heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Now,
    /// Hold the members until this time (ms), unless the batch fills first.
    HoldUntil(i64),
}

/// Coalescing: an ordinary batch below `cap` waits up to `window` from its
/// oldest member's first check-in, so a requeued head never waits twice. A
/// solo head, a P0 unblock or recovery batch, a full batch, or no window
/// dispatches at once.
pub fn dispatch(
    admission: &Admission,
    members: &[&QueueEntry],
    cap: u32,
    now_ms: i64,
    window: Option<std::time::Duration>,
) -> Dispatch {
    let Some(window) = window else {
        return Dispatch::Now;
    };
    if admission.solo.is_some()
        || admission.purpose != BatchPurpose::Ordinary
        || members.len() >= cap as usize
    {
        return Dispatch::Now;
    }
    let Some(oldest) = members.iter().map(|m| m.first_checked_in_at_ms).min() else {
        return Dispatch::Now;
    };
    let until = oldest.saturating_add(i64::try_from(window.as_millis()).unwrap_or(i64::MAX));
    if now_ms >= until {
        Dispatch::Now
    } else {
        Dispatch::HoldUntil(until)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::project_settings::MergeQueueLaneRole;
    use cairn_db::storage::merge_queue::VerifiedPrecondition;

    #[test]
    fn a_batch_below_its_cap_holds_for_the_window_from_its_oldest_first_check_in() {
        let window = Some(std::time::Duration::from_secs(60));
        let mut requeued = entry("old", EntryPriority::Ordinary, 500);
        requeued.first_checked_in_at_ms = 100;
        let fresh = entry("new", EntryPriority::Ordinary, 200);
        let members = [&requeued, &fresh];
        let ordinary = Admission {
            pool: Pool::H,
            purpose: BatchPurpose::Ordinary,
            members: vec!["old".into(), "new".into()],
            solo: None,
        };
        assert_eq!(
            dispatch(&ordinary, &members, 4, 1_000, window),
            Dispatch::HoldUntil(60_100)
        );
        assert_eq!(
            dispatch(&ordinary, &members, 4, 60_100, window),
            Dispatch::Now
        );
        assert_eq!(
            dispatch(&ordinary, &members, 2, 1_000, window),
            Dispatch::Now
        );
        assert_eq!(dispatch(&ordinary, &members, 4, 1_000, None), Dispatch::Now);
        let solo = Admission {
            solo: Some(SoloReason::HighRisk),
            ..ordinary.clone()
        };
        assert_eq!(dispatch(&solo, &members, 4, 1_000, window), Dispatch::Now);
        for purpose in [
            BatchPurpose::MainRedFix,
            BatchPurpose::Survivor,
            BatchPurpose::RecoveryProbe,
        ] {
            let other = Admission {
                purpose,
                ..ordinary.clone()
            };
            assert_eq!(dispatch(&other, &members, 4, 1_000, window), Dispatch::Now);
        }
    }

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
            publication_id: None,
            execution_id: None,
            node_id: None,
            submission_id: None,
            wait: None,
            wait_since_ms: None,
            wait_notified_ms: None,
            incident_ref: None,
            wait_base_sha: None,
            precondition: None,
        }
    }

    fn h() -> EntryScope {
        EntryScope {
            pool: Some(Pool::H),
            ..EntryScope::default()
        }
    }

    fn always(_: &ScopedLane) -> bool {
        true
    }

    fn none_busy() -> BTreeSet<String> {
        BTreeSet::new()
    }

    fn members(plan: PoolPlan) -> Vec<String> {
        plan.admission.map(|a| a.members).unwrap_or_default()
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
            .map(|entry| Candidate { entry, scope: h() })
            .collect();
        assert_eq!(
            members(plan_next(Pool::H, &candidates, 3, &always, &none_busy())),
            ["fix", "early", "mid"]
        );
        assert_eq!(
            plan_next(Pool::M, &candidates, 3, &always, &none_busy()),
            PoolPlan::default()
        );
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
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate {
                entry,
                scope: EntryScope {
                    all_scope_barrier: entry.id == "cfg",
                    ..h()
                },
            })
            .collect();
        assert_eq!(
            members(plan_next(Pool::H, &candidates, 4, &always, &none_busy())),
            ["a", "b"]
        );
        // Once `a` is batched, the high-risk head leads and runs alone.
        let rest: Vec<_> = candidates[1..].to_vec();
        let solo = plan_next(Pool::H, &rest, 4, &always, &none_busy())
            .admission
            .unwrap();
        assert_eq!(
            (solo.members, solo.solo),
            (vec!["risky".to_string()], Some(SoloReason::HighRisk))
        );
    }

    #[test]
    fn a_pin_bump_runs_alone_ahead_of_the_heads_it_would_batch_with() {
        let mut bump = entry("bump", EntryPriority::Ordinary, 10);
        bump.precondition = Some(VerifiedPrecondition {
            kind: EntryPrecondition::PinBump,
            base_sha: "base".into(),
        });
        let entries = [
            bump,
            entry("a", EntryPriority::Ordinary, 20),
            entry("b", EntryPriority::Ordinary, 30),
        ];
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate { entry, scope: h() })
            .collect();
        let admission = plan_next(Pool::H, &candidates, 4, &always, &none_busy())
            .admission
            .unwrap();
        assert_eq!(
            (admission.members, admission.solo, admission.purpose),
            (
                vec!["bump".to_string()],
                Some(SoloReason::PinBump),
                BatchPurpose::Ordinary
            )
        );
        assert_eq!(
            members(plan_next(
                Pool::H,
                &candidates[1..],
                4,
                &always,
                &none_busy()
            )),
            ["a", "b"]
        );
    }

    #[test]
    fn a_p0_unblock_leads_alone_as_a_main_red_fix_and_unknown_scope_is_pool_h() {
        let entries = [
            entry("old", EntryPriority::Ordinary, 1),
            entry("p0", EntryPriority::P0Unblock, 50),
        ];
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate {
                entry,
                scope: EntryScope::default(),
            })
            .collect();
        let admission = plan_next(Pool::H, &candidates, 4, &always, &none_busy())
            .admission
            .unwrap();
        assert_eq!(admission.purpose, BatchPurpose::MainRedFix);
        assert_eq!(admission.members, ["p0"]);
        assert_eq!(
            plan_next(Pool::M, &candidates, 4, &always, &none_busy()),
            PoolPlan::default()
        );
    }

    #[test]
    fn a_head_waiting_on_a_platform_host_keeps_its_place_while_the_next_heads_batch() {
        let entries = [
            entry("win", EntryPriority::Ordinary, 10),
            entry("next", EntryPriority::Ordinary, 20),
            entry("after", EntryPriority::Ordinary, 30),
        ];
        let windows = ScopedLane {
            suite: "executor-windows-check".into(),
            role: MergeQueueLaneRole::Heavy,
            selection: None,
            platform: Some("windows".into()),
        };
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate {
                entry,
                scope: EntryScope {
                    platform_lanes: if entry.id == "win" {
                        vec![windows.clone()]
                    } else {
                        Vec::new()
                    },
                    ..h()
                },
            })
            .collect();
        let no_windows = |lane: &ScopedLane| lane.platform.as_deref() != Some("windows");
        let plan = plan_next(Pool::H, &candidates, 4, &no_windows, &none_busy());
        assert_eq!(
            plan.blocked,
            [(
                "win".to_string(),
                BlockedOn::Platform {
                    lanes: vec!["executor-windows-check@windows".into()]
                }
            )]
        );
        assert_eq!(members(plan), ["next", "after"]);
        // With its host back, it leads again.
        assert_eq!(
            members(plan_next(Pool::H, &candidates, 1, &always, &none_busy())),
            ["win"]
        );
    }

    #[test]
    fn a_head_binding_a_busy_identifier_rule_waits_and_leads_once_it_is_free() {
        let entries = [
            entry("migrates", EntryPriority::Ordinary, 10),
            entry("plain", EntryPriority::Ordinary, 20),
        ];
        let candidates: Vec<_> = entries
            .iter()
            .map(|entry| Candidate {
                entry,
                scope: EntryScope {
                    identifier_rules: if entry.id == "migrates" {
                        BTreeSet::from(["migration".to_string()])
                    } else {
                        BTreeSet::new()
                    },
                    ..h()
                },
            })
            .collect();
        let busy = BTreeSet::from(["migration".to_string()]);
        let plan = plan_next(Pool::H, &candidates, 4, &always, &busy);
        assert_eq!(
            plan.blocked,
            [(
                "migrates".to_string(),
                BlockedOn::IdentifierRules {
                    rules: vec!["migration".into()]
                }
            )]
        );
        assert_eq!(members(plan), ["plain"]);
        assert_eq!(
            members(plan_next(Pool::H, &candidates, 4, &always, &none_busy())),
            ["migrates", "plain"]
        );
    }
}
