use std::collections::BTreeSet;

use cairn_domain::merge_queue::{BatchPurpose, EntryPriority, Pool, RiskTier, ScopedLane};

#[derive(Debug, Clone)]
pub struct AdmissionEntry {
    pub id: String,
    pub priority: EntryPriority,
    pub risk_tier: RiskTier,
    pub pin_bump: bool,
    pub queued: bool,
    pub checked_in_at_ms: i64,
    pub first_checked_in_at_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntryScope {
    pub pool: Option<Pool>,
    pub all_scope_barrier: bool,
    pub identifier_rules: BTreeSet<String>,
    pub platform_lanes: Vec<ScopedLane>,
}

impl EntryScope {
    pub fn pool(&self) -> Pool {
        self.pool.unwrap_or(Pool::H)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SoloReason {
    P0Unblock,
    HighRisk,
    PinBump,
    AllScopeBarrier,
}

pub fn solo_reason(entry: &AdmissionEntry, scope: &EntryScope) -> Option<SoloReason> {
    if entry.priority == EntryPriority::P0Unblock {
        Some(SoloReason::P0Unblock)
    } else if entry.risk_tier == RiskTier::High {
        Some(SoloReason::HighRisk)
    } else if entry.pin_bump {
        Some(SoloReason::PinBump)
    } else if scope.all_scope_barrier {
        Some(SoloReason::AllScopeBarrier)
    } else {
        None
    }
}

#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub entry: &'a AdmissionEntry,
    pub scope: EntryScope,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockedOn {
    Platform { lanes: Vec<String> },
    IdentifierRules { rules: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub pool: Pool,
    pub purpose: BatchPurpose,
    pub members: Vec<String>,
    pub solo: Option<SoloReason>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolPlan {
    pub admission: Option<Admission>,
    pub blocked: Vec<(String, BlockedOn)>,
}

fn admission_key(entry: &AdmissionEntry) -> (u8, i64, i64, &str) {
    (
        entry.priority.rank(),
        entry.first_checked_in_at_ms,
        entry.checked_in_at_ms,
        entry.id.as_str(),
    )
}

fn blocked_on(
    scope: &EntryScope,
    has_lane_capacity: &dyn Fn(&ScopedLane) -> bool,
    busy_identifier_rules: &BTreeSet<String>,
) -> Option<BlockedOn> {
    let waiting: Vec<String> = scope
        .platform_lanes
        .iter()
        .filter(|lane| !has_lane_capacity(lane))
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

pub fn plan_next(
    pool: Pool,
    candidates: &[Candidate<'_>],
    cap: u32,
    has_lane_capacity: &dyn Fn(&ScopedLane) -> bool,
    busy_identifier_rules: &BTreeSet<String>,
) -> PoolPlan {
    let mut eligible: Vec<&Candidate<'_>> = candidates
        .iter()
        .filter(|c| c.entry.queued && c.scope.pool() == pool)
        .collect();
    eligible.sort_by(|a, b| admission_key(a.entry).cmp(&admission_key(b.entry)));
    let mut plan = PoolPlan::default();
    let mut runnable: Vec<&Candidate<'_>> = Vec::with_capacity(eligible.len());
    for candidate in eligible {
        match blocked_on(&candidate.scope, has_lane_capacity, busy_identifier_rules) {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Now,
    HoldUntil(i64),
}

pub fn dispatch(
    admission: &Admission,
    members: &[&AdmissionEntry],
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
    use cairn_domain::merge_queue::MergeQueueLaneRole;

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

    fn entry(id: &str, priority: EntryPriority, at: i64) -> AdmissionEntry {
        AdmissionEntry {
            id: id.into(),
            priority,
            risk_tier: RiskTier::Ordinary,
            pin_bump: false,
            queued: true,
            checked_in_at_ms: at,
            first_checked_in_at_ms: at,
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
        bump.pin_bump = true;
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
