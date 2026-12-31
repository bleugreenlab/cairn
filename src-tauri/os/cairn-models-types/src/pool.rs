use serde::{Deserialize, Serialize};

use crate::usage::{
    AccountHold, ProviderCreditsSnapshot, ProviderModelUsageRow, ProviderUsageErrorKind,
    ProviderUsageFamily, ProviderUsageResetCredits, ProviderUsageScope, ProviderUsageWindow,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPoolSnapshot {
    pub backend: String,
    pub accounts: Vec<ProviderPoolAccount>,
    pub families: Vec<ProviderPoolFamily>,
    pub constraints: Vec<ProviderPoolConstraint>,
    pub credits: Option<ProviderCreditsSnapshot>,
    pub model_breakdown: Option<Vec<ProviderModelUsageRow>>,
    pub unsupported_reason: Option<String>,
    pub captured_at: Option<i64>,
    #[serde(default)]
    pub provider_holds: Vec<ProviderHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_authentication_required: Option<bool>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderHoldReason {
    AuthenticationRequired,
    UsageLimit,
    OperatorCheck,
    SignInsUnavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct JobProviderHold {
    pub backend: String,
    pub reason: ProviderHoldReason,
    pub resumes_at: Option<i64>,
    pub rechecks_at: Option<i64>,
    pub account_label: Option<String>,
    pub account_hold: Option<AccountHold>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderHold {
    pub reason: ProviderHoldReason,
    pub jobs: u32,
    pub resumes_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPoolAccount {
    pub account_id: String,
    pub label: String,
    pub state: ProviderPoolAccountState,
    pub source: Option<String>,
    pub captured_at: Option<i64>,
    pub blocked_until: Option<i64>,
    #[serde(default)]
    pub held: Option<AccountHold>,
    pub error: Option<String>,
    pub error_kind: Option<ProviderUsageErrorKind>,
    pub reset_credits: Option<ProviderPoolAccountResets>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPoolAccountResets {
    pub available_count: i64,
    pub soonest_expires_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderPoolAccountState {
    Measured,
    Unknown,
    Blocked,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPoolFamily {
    pub key: String,
    pub label: String,
    pub name: String,
    pub scope: ProviderUsageScope,
    pub scope_target: Option<String>,
    pub capacity_percent: f64,
    pub remaining_percent: f64,
    pub unknown_count: i64,
    pub segments: Vec<ProviderPoolSegment>,
    pub next_reset_at: Option<i64>,
    pub resets_differ: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPoolSegment {
    pub account_id: String,
    pub remaining_percent: Option<f64>,
    pub state: ProviderPoolSegmentState,
    pub resets_at: Option<i64>,
    pub reset_at_text: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderPoolSegmentState {
    Measured,
    Blocked,
    Unknown,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPoolConstraint {
    pub family_key: Option<String>,
    pub family_label: Option<String>,
    pub reach: ProviderPoolConstraintReach,
    pub scope_target: Option<String>,
    pub next_reset_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderPoolConstraintReach {
    Provider,
    Model,
}

#[derive(Debug, Clone, Default)]
pub struct PoolAccountInput {
    pub account_id: String,
    pub label: String,
    pub source: Option<String>,
    pub windows: Vec<ProviderUsageWindow>,
    pub windows_captured_at: Option<i64>,
    pub blocked_until: Option<i64>,
    pub held: Option<AccountHold>,
    pub error: Option<String>,
    pub error_kind: Option<ProviderUsageErrorKind>,
    pub reset_credits: Option<ProviderUsageResetCredits>,
}

impl PoolAccountInput {
    fn resets(&self) -> Option<ProviderPoolAccountResets> {
        self.reset_credits
            .as_ref()
            .map(|credits| ProviderPoolAccountResets {
                available_count: credits.available_count,
                soonest_expires_at: credits
                    .credits
                    .iter()
                    .filter_map(|credit| credit.expires_at)
                    .min(),
            })
    }

    // WHY: a provider can refuse an account whose windows still report headroom
    // (terms acceptance), so the hold decides, not the windows.
    fn is_blocked(&self, now: i64) -> bool {
        self.held.is_some() || self.blocked_until.is_some_and(|until| until > now)
    }

    fn block_end(&self, now: i64) -> Option<i64> {
        if self.held.is_some() {
            return None;
        }
        self.blocked_until.filter(|until| *until > now)
    }

    fn live_windows(&self, now: i64) -> impl Iterator<Item = &ProviderUsageWindow> {
        let captured_at = self.windows_captured_at.unwrap_or(0);
        self.windows
            .iter()
            .filter(move |window| window.is_live_at(captured_at, now))
    }

    fn state(&self, now: i64) -> ProviderPoolAccountState {
        if self.is_blocked(now) {
            ProviderPoolAccountState::Blocked
        } else if self.error.is_some() {
            ProviderPoolAccountState::Error
        } else if self.live_windows(now).next().is_some() {
            ProviderPoolAccountState::Measured
        } else {
            ProviderPoolAccountState::Unknown
        }
    }

    fn segment_for(&self, family: &ProviderUsageFamily, now: i64) -> ProviderPoolSegment {
        if self.is_blocked(now) {
            return ProviderPoolSegment {
                account_id: self.account_id.clone(),
                remaining_percent: Some(0.0),
                state: ProviderPoolSegmentState::Blocked,
                resets_at: self.block_end(now),
                reset_at_text: None,
            };
        }
        if let Some(window) = self
            .live_windows(now)
            .find(|window| window.family().key == family.key)
        {
            return ProviderPoolSegment {
                account_id: self.account_id.clone(),
                remaining_percent: Some(window.remaining_percent),
                state: ProviderPoolSegmentState::Measured,
                resets_at: window.resets_at,
                reset_at_text: window.reset_at_text.clone(),
            };
        }
        ProviderPoolSegment {
            account_id: self.account_id.clone(),
            remaining_percent: None,
            state: match self.error {
                Some(_) => ProviderPoolSegmentState::Error,
                None => ProviderPoolSegmentState::Unknown,
            },
            resets_at: None,
            reset_at_text: None,
        }
    }
}

pub fn build_provider_pool(
    backend: &str,
    inputs: Vec<PoolAccountInput>,
    credits: Option<ProviderCreditsSnapshot>,
    model_breakdown: Option<Vec<ProviderModelUsageRow>>,
    unsupported_reason: Option<String>,
    now: i64,
) -> ProviderPoolSnapshot {
    let accounts: Vec<ProviderPoolAccount> = inputs
        .iter()
        .map(|input| ProviderPoolAccount {
            account_id: input.account_id.clone(),
            label: input.label.clone(),
            state: input.state(now),
            source: input.source.clone(),
            captured_at: input.windows_captured_at,
            blocked_until: input.block_end(now),
            held: input.held.clone(),
            error: input.error.clone(),
            error_kind: input.error_kind,
            reset_credits: input.resets(),
        })
        .collect();

    let mut discovered: Vec<ProviderUsageFamily> = Vec::new();
    for input in &inputs {
        for window in input.live_windows(now) {
            let family = window.family();
            if !discovered.iter().any(|seen| seen.key == family.key) {
                discovered.push(family);
            }
        }
    }

    let capacity_percent = 100.0 * inputs.len() as f64;
    let all_blocked = !inputs.is_empty() && inputs.iter().all(|input| input.is_blocked(now));

    let mut families = Vec::new();
    let mut constraints = Vec::new();
    for family in &discovered {
        let segments: Vec<ProviderPoolSegment> = inputs
            .iter()
            .map(|input| input.segment_for(family, now))
            .collect();
        let remaining_percent: f64 = segments.iter().filter_map(|s| s.remaining_percent).sum();
        let unknown_count = segments
            .iter()
            .filter(|s| s.remaining_percent.is_none())
            .count() as i64;
        let mut measured_resets: Vec<i64> = segments
            .iter()
            .filter(|s| s.state == ProviderPoolSegmentState::Measured)
            .filter_map(|s| s.resets_at)
            .collect();
        measured_resets.sort_unstable();
        measured_resets.dedup();

        let exhausted = !segments.is_empty()
            && segments.iter().all(|segment| match segment.state {
                ProviderPoolSegmentState::Blocked => true,
                ProviderPoolSegmentState::Measured => {
                    segment.remaining_percent.is_some_and(|value| value <= 0.0)
                }
                ProviderPoolSegmentState::Unknown | ProviderPoolSegmentState::Error => false,
            });
        if exhausted && !all_blocked {
            constraints.push(ProviderPoolConstraint {
                family_key: Some(family.key.clone()),
                family_label: Some(family.label.clone()),
                reach: match family.scope_target {
                    Some(_) => ProviderPoolConstraintReach::Model,
                    None => ProviderPoolConstraintReach::Provider,
                },
                scope_target: family.scope_target.clone(),
                next_reset_at: segments.iter().filter_map(|s| s.resets_at).min(),
            });
        }

        families.push(ProviderPoolFamily {
            key: family.key.clone(),
            label: family.label.clone(),
            name: family.name.clone(),
            scope: family.scope,
            scope_target: family.scope_target.clone(),
            capacity_percent,
            remaining_percent,
            unknown_count,
            segments,
            next_reset_at: measured_resets.first().copied(),
            resets_differ: measured_resets.len() > 1,
        });
    }

    if all_blocked {
        constraints.push(ProviderPoolConstraint {
            family_key: None,
            family_label: None,
            reach: ProviderPoolConstraintReach::Provider,
            scope_target: None,
            next_reset_at: inputs.iter().filter_map(|input| input.block_end(now)).min(),
        });
    }

    ProviderPoolSnapshot {
        provider_holds: Vec::new(),
        legacy_authentication_required: None,
        backend: backend.to_string(),
        accounts,
        families,
        constraints,
        credits,
        model_breakdown,
        unsupported_reason,
        captured_at: inputs
            .iter()
            .filter_map(|input| input.windows_captured_at)
            .filter(|at| *at > 0)
            .min(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage::{AccountHoldKind, ProviderUsageResetCredit};

    const NOW: i64 = 1_000;
    const LATER: i64 = 9_000;

    fn window(
        id: &str,
        scope: ProviderUsageScope,
        scope_target: Option<&str>,
        remaining_percent: f64,
        resets_at: Option<i64>,
    ) -> ProviderUsageWindow {
        ProviderUsageWindow {
            id: id.to_string(),
            label: id.to_string(),
            scope,
            scope_target: scope_target.map(str::to_string),
            used_percent: 100.0 - remaining_percent,
            remaining_percent,
            resets_at,
            reset_at_text: None,
            window_duration_mins: None,
        }
    }

    fn claude_account(id: &str, session: f64, weekly: f64, fable: f64) -> PoolAccountInput {
        PoolAccountInput {
            account_id: id.to_string(),
            label: format!("{id}@example.com"),
            windows: vec![
                window(
                    "session",
                    ProviderUsageScope::Session,
                    None,
                    session,
                    Some(LATER),
                ),
                window(
                    "weekly_all",
                    ProviderUsageScope::Weekly,
                    None,
                    weekly,
                    Some(LATER),
                ),
                window(
                    "weekly_scoped-fable",
                    ProviderUsageScope::Weekly,
                    Some("Fable"),
                    fable,
                    Some(LATER),
                ),
            ],
            windows_captured_at: Some(NOW - 60),
            ..Default::default()
        }
    }

    fn codex_account(id: &str, rolling: f64, weekly: f64) -> PoolAccountInput {
        let mut rolling_window = window(
            "primary",
            ProviderUsageScope::RollingWindow,
            None,
            rolling,
            Some(LATER),
        );
        rolling_window.window_duration_mins = Some(300);
        let mut weekly_window = window(
            "secondary",
            ProviderUsageScope::Weekly,
            None,
            weekly,
            Some(LATER),
        );
        weekly_window.window_duration_mins = Some(10_080);
        PoolAccountInput {
            account_id: id.to_string(),
            label: format!("{id}@example.com"),
            windows: vec![rolling_window, weekly_window],
            windows_captured_at: Some(NOW - 60),
            ..Default::default()
        }
    }

    fn pool(backend: &str, inputs: Vec<PoolAccountInput>) -> ProviderPoolSnapshot {
        build_provider_pool(backend, inputs, None, None, None, NOW)
    }

    fn family<'a>(pool: &'a ProviderPoolSnapshot, key: &str) -> &'a ProviderPoolFamily {
        pool.families
            .iter()
            .find(|family| family.key == key)
            .unwrap_or_else(|| panic!("family {key} present"))
    }

    #[test]
    fn two_claude_accounts_pool_each_family_separately() {
        let pool = pool(
            "claude",
            vec![
                claude_account("a", 60.0, 90.0, 20.0),
                claude_account("b", 40.0, 30.0, 80.0),
            ],
        );

        assert_eq!(
            pool.families
                .iter()
                .map(|family| family.key.as_str())
                .collect::<Vec<_>>(),
            vec!["session", "weekly", "weekly:fable"]
        );
        for family in &pool.families {
            assert_eq!(family.capacity_percent, 200.0);
            assert_eq!(family.segments.len(), 2);
            assert_eq!(family.unknown_count, 0);
        }
        assert_eq!(family(&pool, "session").remaining_percent, 100.0);
        assert_eq!(family(&pool, "weekly").remaining_percent, 120.0);
        assert_eq!(family(&pool, "weekly:fable").remaining_percent, 100.0);
    }

    #[test]
    fn codex_accounts_each_carry_their_five_hour_and_weekly_windows() {
        let pool = pool(
            "codex",
            vec![
                codex_account("a", 82.0, 70.0),
                codex_account("b", 10.0, 50.0),
            ],
        );

        assert_eq!(
            pool.families
                .iter()
                .map(|family| (family.key.as_str(), family.name.as_str()))
                .collect::<Vec<_>>(),
            vec![("rolling:300", "5-hour"), ("weekly", "Week")]
        );
        let five_hour = family(&pool, "rolling:300");
        assert_eq!(
            five_hour
                .segments
                .iter()
                .map(|segment| (segment.account_id.as_str(), segment.remaining_percent))
                .collect::<Vec<_>>(),
            vec![("a", Some(82.0)), ("b", Some(10.0))]
        );
        assert_eq!(family(&pool, "weekly").remaining_percent, 120.0);
    }

    #[test]
    fn differing_resets_stay_on_their_own_segments() {
        let mut first = claude_account("a", 60.0, 90.0, 20.0);
        first.windows[0].resets_at = Some(5_000);
        let mut second = claude_account("b", 40.0, 30.0, 80.0);
        second.windows[0].resets_at = Some(7_000);
        let pool = pool("claude", vec![first, second]);

        let session = family(&pool, "session");
        assert_eq!(session.segments[0].resets_at, Some(5_000));
        assert_eq!(session.segments[1].resets_at, Some(7_000));
        assert_eq!(session.next_reset_at, Some(5_000));
        assert!(session.resets_differ);
        assert!(!family(&pool, "weekly").resets_differ);
    }

    #[test]
    fn a_missing_snapshot_is_unknown_and_never_fabricates_capacity() {
        let unmeasured = PoolAccountInput {
            account_id: "b".to_string(),
            label: "b@example.com".to_string(),
            ..Default::default()
        };
        let pool = pool(
            "claude",
            vec![claude_account("a", 60.0, 90.0, 20.0), unmeasured],
        );

        let session = family(&pool, "session");
        assert_eq!(session.capacity_percent, 200.0);
        assert_eq!(session.unknown_count, 1);
        assert_eq!(session.segments[1].state, ProviderPoolSegmentState::Unknown);
        assert_eq!(session.segments[1].remaining_percent, None);
        assert_eq!(session.remaining_percent, 60.0);
        assert_eq!(pool.accounts[1].state, ProviderPoolAccountState::Unknown);
    }

    #[test]
    fn one_probe_error_coexists_with_another_accounts_capacity() {
        let failed = PoolAccountInput {
            account_id: "b".to_string(),
            label: "b@example.com".to_string(),
            error: Some("probe failed".to_string()),
            error_kind: Some(ProviderUsageErrorKind::UsageProbeAuthentication),
            ..Default::default()
        };
        let pool = pool(
            "claude",
            vec![claude_account("a", 60.0, 90.0, 20.0), failed],
        );

        let session = family(&pool, "session");
        assert_eq!(session.remaining_percent, 60.0);
        assert_eq!(session.unknown_count, 1);
        assert_eq!(session.segments[1].state, ProviderPoolSegmentState::Error);
        assert_eq!(pool.accounts[1].state, ProviderPoolAccountState::Error);
        assert_eq!(
            pool.accounts[1].error_kind,
            Some(ProviderUsageErrorKind::UsageProbeAuthentication)
        );
    }

    #[test]
    fn a_failed_refresh_reports_itself_without_discarding_what_was_measured() {
        let mut stale = claude_account("a", 60.0, 90.0, 20.0);
        stale.error = Some("Timed out waiting for claude usage data.".to_string());
        let pool = pool("claude", vec![stale, claude_account("b", 40.0, 30.0, 80.0)]);

        assert_eq!(pool.accounts[0].state, ProviderPoolAccountState::Error);
        let session = family(&pool, "session");
        assert_eq!(
            session.segments[0].state,
            ProviderPoolSegmentState::Measured
        );
        assert_eq!(session.remaining_percent, 100.0);
        assert_eq!(session.unknown_count, 0);
    }

    #[test]
    fn a_failure_with_nothing_measured_is_an_error_segment() {
        let failed = PoolAccountInput {
            account_id: "b".to_string(),
            label: "b@example.com".to_string(),
            error: Some("probe failed".to_string()),
            ..Default::default()
        };
        let pool = pool(
            "claude",
            vec![claude_account("a", 60.0, 90.0, 20.0), failed],
        );
        let session = family(&pool, "session");
        assert_eq!(session.segments[1].state, ProviderPoolSegmentState::Error);
        assert_eq!(session.unknown_count, 1);
    }

    #[test]
    fn a_rolled_over_window_is_unknown_rather_than_its_old_number() {
        let mut stale = claude_account("a", 0.0, 90.0, 20.0);
        stale.windows[0].resets_at = Some(NOW - 1);
        let pool = pool("claude", vec![stale]);

        assert!(pool.families.iter().all(|family| family.key != "session"));
        assert_eq!(family(&pool, "weekly").remaining_percent, 90.0);
    }

    #[test]
    fn a_rolled_over_window_beside_a_live_one_is_an_unknown_segment() {
        let mut stale = claude_account("a", 0.0, 90.0, 20.0);
        stale.windows[0].resets_at = Some(NOW - 1);
        let pool = pool("claude", vec![stale, claude_account("b", 45.0, 30.0, 80.0)]);

        let session = family(&pool, "session");
        assert_eq!(session.segments[0].state, ProviderPoolSegmentState::Unknown);
        assert_eq!(session.remaining_percent, 45.0);
        assert_eq!(session.unknown_count, 1);
    }

    #[test]
    fn a_blocked_account_contributes_zero_not_unknown() {
        let mut blocked = claude_account("b", 90.0, 90.0, 90.0);
        blocked.blocked_until = Some(LATER);
        let pool = pool(
            "claude",
            vec![claude_account("a", 60.0, 90.0, 20.0), blocked],
        );

        let session = family(&pool, "session");
        assert_eq!(session.segments[1].state, ProviderPoolSegmentState::Blocked);
        assert_eq!(session.segments[1].remaining_percent, Some(0.0));
        assert_eq!(session.unknown_count, 0);
        assert_eq!(session.remaining_percent, 60.0);
    }

    fn hold(kind: AccountHoldKind) -> AccountHold {
        AccountHold {
            since: NOW - 30,
            kind,
            detail: format!("{kind:?} from the provider"),
        }
    }

    #[test]
    fn a_held_account_contributes_zero_to_every_family_whichever_its_kind() {
        for kind in [AccountHoldKind::Credits, AccountHoldKind::TermsAcceptance] {
            let mut held = claude_account("b", 90.0, 90.0, 90.0);
            held.held = Some(hold(kind));
            let pool = pool("claude", vec![claude_account("a", 60.0, 90.0, 20.0), held]);

            assert_eq!(pool.families.len(), 3);
            for family in &pool.families {
                let segment = &family.segments[1];
                assert_eq!(segment.state, ProviderPoolSegmentState::Blocked, "{kind:?}");
                assert_eq!(segment.remaining_percent, Some(0.0), "{kind:?}");
                assert_eq!(segment.resets_at, None, "{kind:?}");
                assert_eq!(family.unknown_count, 0, "{kind:?}");
                assert_eq!(
                    family.remaining_percent,
                    family.segments[0].remaining_percent.unwrap(),
                    "{kind:?}"
                );
                assert_eq!(family.next_reset_at, Some(LATER), "{kind:?}");
            }
            assert_eq!(family(&pool, "session").remaining_percent, 60.0);

            let account = &pool.accounts[1];
            assert_eq!(account.state, ProviderPoolAccountState::Blocked);
            assert_eq!(account.blocked_until, None);
            assert!(pool.constraints.is_empty(), "{kind:?}");
        }
    }

    #[test]
    fn a_hold_outranks_a_timed_block_and_lends_the_pool_no_reset() {
        let mut timed = claude_account("a", 60.0, 90.0, 20.0);
        timed.blocked_until = Some(4_000);
        let mut held = claude_account("b", 90.0, 90.0, 90.0);
        held.blocked_until = Some(3_000);
        held.held = Some(hold(AccountHoldKind::TermsAcceptance));
        let pool = pool("claude", vec![timed, held]);

        assert_eq!(pool.accounts[1].blocked_until, None);
        assert_eq!(family(&pool, "session").segments[1].resets_at, None);
        assert_eq!(family(&pool, "session").segments[0].resets_at, Some(4_000));
        assert_eq!(pool.constraints.len(), 1);
        assert_eq!(pool.constraints[0].family_key, None);
        assert_eq!(pool.constraints[0].next_reset_at, Some(4_000));
    }

    #[test]
    fn a_pool_of_held_accounts_is_out_with_no_reset_to_wait_for() {
        let mut credits = claude_account("a", 60.0, 90.0, 20.0);
        credits.held = Some(hold(AccountHoldKind::Credits));
        let mut terms = claude_account("b", 90.0, 90.0, 90.0);
        terms.held = Some(hold(AccountHoldKind::TermsAcceptance));
        let pool = pool("claude", vec![credits, terms]);

        for family in &pool.families {
            assert_eq!(family.remaining_percent, 0.0);
            assert_eq!(family.next_reset_at, None);
        }
        assert_eq!(pool.constraints.len(), 1);
        assert_eq!(
            pool.constraints[0].reach,
            ProviderPoolConstraintReach::Provider
        );
        assert_eq!(pool.constraints[0].next_reset_at, None);
    }

    #[test]
    fn the_pool_reports_its_oldest_capture_not_its_newest() {
        let mut old = claude_account("a", 60.0, 90.0, 20.0);
        old.windows_captured_at = Some(500);
        let mut fresh = claude_account("b", 40.0, 30.0, 80.0);
        fresh.windows_captured_at = Some(900);
        assert_eq!(pool("claude", vec![old, fresh]).captured_at, Some(500));
    }

    #[test]
    fn fable_exhaustion_constrains_only_fable() {
        let pool = pool(
            "claude",
            vec![
                claude_account("a", 60.0, 90.0, 0.0),
                claude_account("b", 40.0, 30.0, 0.0),
            ],
        );

        assert_eq!(family(&pool, "session").remaining_percent, 100.0);
        assert_eq!(family(&pool, "weekly").remaining_percent, 120.0);
        assert_eq!(family(&pool, "weekly:fable").remaining_percent, 0.0);

        assert_eq!(pool.constraints.len(), 1);
        let constraint = &pool.constraints[0];
        assert_eq!(constraint.family_key.as_deref(), Some("weekly:fable"));
        assert_eq!(constraint.reach, ProviderPoolConstraintReach::Model);
        assert_eq!(constraint.scope_target.as_deref(), Some("Fable"));
        assert!(pool
            .constraints
            .iter()
            .all(|c| c.reach != ProviderPoolConstraintReach::Provider));
    }

    #[test]
    fn an_exhausted_codex_five_hour_window_constrains_the_whole_provider() {
        let pool = pool(
            "codex",
            vec![codex_account("a", 0.0, 70.0), codex_account("b", 0.0, 50.0)],
        );

        assert_eq!(pool.constraints.len(), 1);
        let constraint = &pool.constraints[0];
        assert_eq!(constraint.family_key.as_deref(), Some("rolling:300"));
        assert_eq!(constraint.reach, ProviderPoolConstraintReach::Provider);
        assert_eq!(constraint.next_reset_at, Some(LATER));
    }

    #[test]
    fn an_unknown_segment_defeats_an_exhaustion_claim() {
        let unmeasured = PoolAccountInput {
            account_id: "b".to_string(),
            label: "b@example.com".to_string(),
            ..Default::default()
        };
        let pool = pool(
            "claude",
            vec![claude_account("a", 0.0, 0.0, 0.0), unmeasured],
        );

        assert!(pool.constraints.is_empty());
    }

    #[test]
    fn every_account_blocked_speaks_once_rather_than_once_per_family() {
        let mut first = claude_account("a", 60.0, 90.0, 20.0);
        first.blocked_until = Some(4_000);
        let mut second = claude_account("b", 40.0, 30.0, 80.0);
        second.blocked_until = Some(6_000);
        let pool = pool("claude", vec![first, second]);

        assert_eq!(pool.constraints.len(), 1);
        assert_eq!(pool.constraints[0].family_key, None);
        assert_eq!(
            pool.constraints[0].reach,
            ProviderPoolConstraintReach::Provider
        );
        assert_eq!(pool.constraints[0].next_reset_at, Some(4_000));
    }

    #[test]
    fn two_exhausted_global_families_produce_two_constraints() {
        let mut first = claude_account("a", 0.0, 0.0, 50.0);
        first.windows[0].resets_at = Some(2_000);
        first.windows[1].resets_at = Some(8_000);
        let mut second = claude_account("b", 0.0, 0.0, 50.0);
        second.windows[0].resets_at = Some(3_000);
        second.windows[1].resets_at = Some(8_000);
        let pool = pool("claude", vec![first, second]);

        assert_eq!(
            pool.constraints
                .iter()
                .map(|c| (c.family_key.as_deref(), c.next_reset_at))
                .collect::<Vec<_>>(),
            vec![
                (Some("session"), Some(2_000)),
                (Some("weekly"), Some(8_000))
            ]
        );
    }

    #[test]
    fn an_empty_pool_makes_no_claims() {
        let pool = pool("claude", Vec::new());
        assert!(pool.families.is_empty());
        assert!(pool.constraints.is_empty());
        assert_eq!(pool.captured_at, None);
    }

    fn resets(available_count: i64, expiries: &[i64]) -> ProviderUsageResetCredits {
        ProviderUsageResetCredits {
            available_count,
            credits: expiries
                .iter()
                .map(|at| ProviderUsageResetCredit {
                    expires_at: Some(*at),
                    expires_at_text: None,
                })
                .collect(),
        }
    }

    #[test]
    fn each_account_carries_its_own_reset_credits() {
        let mut a = codex_account("a", 80.0, 70.0);
        a.reset_credits = Some(resets(1, &[9_999]));
        let mut b = codex_account("b", 60.0, 50.0);
        b.reset_credits = Some(resets(2, &[7_777, 4_444]));
        let c = codex_account("c", 40.0, 30.0);
        let pool = pool("codex", vec![a, b, c]);

        let held: Vec<_> = pool
            .accounts
            .iter()
            .map(|account| {
                (
                    account.account_id.as_str(),
                    account
                        .reset_credits
                        .as_ref()
                        .map(|r| (r.available_count, r.soonest_expires_at)),
                )
            })
            .collect();
        assert_eq!(
            held,
            vec![
                ("a", Some((1, Some(9_999)))),
                ("b", Some((2, Some(4_444)))),
                ("c", None),
            ]
        );
    }

    #[test]
    fn an_account_with_none_left_reports_zero_rather_than_nothing() {
        let mut a = codex_account("a", 80.0, 70.0);
        a.reset_credits = Some(resets(0, &[]));
        let pool = pool("codex", vec![a]);
        assert_eq!(
            pool.accounts[0].reset_credits,
            Some(ProviderPoolAccountResets {
                available_count: 0,
                soonest_expires_at: None,
            })
        );
    }

    #[test]
    fn a_pool_serializes_camel_case_for_the_ui() {
        let pool = pool("claude", vec![claude_account("a", 60.0, 90.0, 20.0)]);
        let json = serde_json::to_value(&pool).unwrap();
        assert_eq!(json["families"][0]["capacityPercent"], 100.0);
        assert_eq!(json["families"][0]["remainingPercent"], 60.0);
        assert_eq!(json["families"][0]["unknownCount"], 0);
        assert_eq!(json["families"][0]["segments"][0]["accountId"], "a");
        assert_eq!(json["families"][0]["segments"][0]["state"], "measured");
    }

    #[test]
    fn a_held_account_serializes_its_reason_for_the_ui() {
        let mut held = claude_account("a", 60.0, 90.0, 20.0);
        held.held = Some(hold(AccountHoldKind::TermsAcceptance));
        let json = serde_json::to_value(pool("claude", vec![held])).unwrap();
        assert_eq!(json["accounts"][0]["state"], "blocked");
        assert_eq!(
            json["accounts"][0]["held"],
            serde_json::json!({
                "since": NOW - 30,
                "kind": "terms_acceptance",
                "detail": "TermsAcceptance from the provider",
            })
        );
    }
}
