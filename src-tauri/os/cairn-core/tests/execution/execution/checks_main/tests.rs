use super::{cadence_db, count_rows, notifying_orchestrator};
use cairn_checks::cadence_rows::*;
use cairn_checks::contract::CommitChecksContract;
use cairn_checks::contract::CommitChecksContractError;
use cairn_checks::contract::NO_VERDICT_SUPPRESSED;
use cairn_checks::corroboration;
use cairn_checks::failure::host_ended_compile_specimens::{
    COMPILE_ERROR_TAIL, DISK_FULL_TAIL, KILLED_RMCP_TAIL, MIRROR_WRITE_DENIED_TAIL,
};
use cairn_checks::failure::CheckFailureKind;
use cairn_checks::main_ancestry::*;
use cairn_checks::main_bouts::{self as bouts, short_commit, Bracket, BracketMerge};
use cairn_checks::main_cadence::*;
use cairn_checks::main_report::*;
use cairn_checks::run::execute::execute_adopted_check_item;
use cairn_config::project_source::ConfigRevision;
use cairn_core::config::project_settings::CheckCommand;
use cairn_core::execution::check_parsers::PLAN_AUDIT_EXIT_CODE;
use cairn_core::internal::fleet::{CheckAdoptionsFleetInternal as _, HealthFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::{
    check_lane_adoptions::{self, Claim, Waiter},
    RowExt,
};
use cairn_fleet::purpose::PURPOSE_OWES_DEATH;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

async fn take_interruptions(db: &LocalDb) -> Result<Vec<(String, Interruption)>, String> {
    let interrupted = read_interruptions(db).await?;
    for (project_id, interruption) in &interrupted {
        restart_streaks::transfer(db, None, project_id, interruption, None, now_ms()).await?;
    }
    Ok(interrupted)
}

#[test]
fn a_cadence_lane_stands_at_the_earlier_of_its_two_budgets() {
    const MINUTE: u64 = 60_000;
    let now = 100 * MINUTE;
    assert_eq!(standing_from(Some(now), None, now), now, "no row");
    assert_eq!(
        standing_from(Some(now - 2 * MINUTE), Some(now - 10 * MINUTE), now),
        now + 3 * MINUTE,
        "the landing's budget"
    );
    assert_eq!(
        standing_from(Some(now), Some(now - 28 * MINUTE), now),
        now + 2 * MINUTE,
        "the row's floor"
    );
    assert_eq!(
        standing_from(None, Some(now - 10 * MINUTE), now),
        now + 5 * MINUTE,
        "an unreadable landing counts from now"
    );
    let oldest = now - 4 * MINUTE;
    let burst: Vec<u64> = landing_times(&format!(
        "{}\n{}\n{}\n",
        (now - MINUTE) / 1_000,
        oldest / 1_000,
        (now - 2 * MINUTE) / 1_000
    ))
    .collect();
    assert_eq!(burst.iter().min(), Some(&oldest));
    assert_eq!(
        standing_from(burst.into_iter().min(), Some(now - 10 * MINUTE), now),
        oldest + 5 * MINUTE,
        "later landings do not reset the clock"
    );
}

fn audited(mut row: CadenceRow, findings: &[(&str, &str)]) -> CadenceRow {
    row.plan_audit = Some(RowAudit {
        evaluated: true,
        note: None,
        findings: findings
            .iter()
            .map(|(id, status)| {
                (
                    id.to_string(),
                    AuditFinding {
                        status: status.to_string(),
                        issue: None,
                        excerpt: None,
                    },
                )
            })
            .collect(),
    });
    if row.verdict_passed && row.audit_gating() > 0 {
        row.verdict_passed = false;
        row.exit_code = i64::from(PLAN_AUDIT_EXIT_CODE);
    }
    row
}

fn not_evaluated(mut row: CadenceRow) -> CadenceRow {
    row.plan_audit = Some(RowAudit {
        evaluated: false,
        note: Some("no test explained a statement".to_string()),
        findings: BTreeMap::new(),
    });
    row
}

fn failed(excerpt: &str) -> TestOutcome {
    TestOutcome::Failed(Failure::from_excerpt(excerpt))
}

fn on(executor: &str, mut row: CadenceRow) -> CadenceRow {
    row.executor_id = Some(executor.to_string());
    row.executor = Some(executor.to_string());
    row
}

fn same(previous: &CadenceRow) -> Comparison {
    Comparison::SameExecutor {
        previous: previous.clone(),
        neighbour: None,
        peer: None,
        unread: Unread::default(),
    }
}

fn report(verdict: &CadenceVerdict, comparison: &Comparison, bracket: &Bracket) -> String {
    render_report(&CadenceReport {
        counts: &[],
        check: "rust-tests",
        platform: "linux",
        kind: LaneVerdict::PerTest,
        commit: Some("bbbbbbbbbbbbbbbbbbbb"),
        verdict,
        comparison,
        bracket,
        now_ms: 10 * HOUR,
        rearmed: None,
    })
}

const WIDE: &str = "os/x/src/a.rs|wide-scan|events|0123456789abcdef";
const OTHER_WIDE: &str = "os/x/src/b.rs|wide-scan|events|fedcba9876543210";

fn all_passed(id: &str, ran_at_ms: i64) -> CadenceRow {
    row(
        id,
        "bbbbbbbbbbbbbbbbbbbb",
        ran_at_ms,
        &[("t", TestOutcome::Passed)],
    )
}

#[test]
fn a_gating_audit_on_a_green_tree_is_a_complete_red() {
    let mut gating = audited(all_passed("a", HOUR), &[(WIDE, "failed")]);
    gating.output_tail = KILLED_RMCP_TAIL.to_string();
    assert!(matches!(classify_row(gating), CadenceVerdict::Complete(_)));

    let stale = audited(all_passed("a", HOUR), &[(WIDE, "stale")]);
    assert!(matches!(classify_row(stale), CadenceVerdict::Complete(_)));

    let mut quiet = audited(all_passed("a", HOUR), &[(WIDE, "allowlisted")]);
    quiet.verdict_passed = false;
    quiet.exit_code = 1;
    assert!(matches!(
        classify_row(quiet),
        CadenceVerdict::NoVerdict { .. }
    ));

    let mut died = audited(all_passed("a", HOUR), &[(WIDE, "failed")]);
    died.exit_code = 101;
    assert!(matches!(
        classify_row(died),
        CadenceVerdict::NoVerdict { .. }
    ));
}

#[test]
fn findings_diff_by_identity_between_two_evaluated_rows() {
    let previous = audited(all_passed("a", HOUR), &[(WIDE, "failed")]);
    let moved = audited(
        all_passed("b", 2 * HOUR),
        &[(WIDE, "failed"), (OTHER_WIDE, "failed")],
    );
    let comparison = same(&previous);
    let diff = row_diff(&moved, &comparison);
    assert_eq!(diff.audit_newly_red, [OTHER_WIDE]);
    assert_eq!(diff.audit_still_red, 1);
    assert!(diff.audit_newly_green.is_empty());

    let cleared = audited(all_passed("b", 2 * HOUR), &[(WIDE, "allowlisted")]);
    let diff = row_diff(&cleared, &comparison);
    assert_eq!(diff.audit_newly_green, [WIDE]);
    assert!(diff.audit_newly_red.is_empty());
    assert!(row_moved(LaneVerdict::PerTest, &cleared, &comparison));

    let unmoved = audited(all_passed("b", HOUR + 1), &[(WIDE, "failed")]);
    assert!(!row_moved(LaneVerdict::PerTest, &unmoved, &comparison));
}

#[test]
fn a_not_evaluated_row_produces_no_movement_on_either_side() {
    let red = audited(all_passed("a", HOUR), &[(WIDE, "failed")]);
    let unjudged = not_evaluated(all_passed("b", 2 * HOUR));
    let comparison = same(&red);
    let diff = row_diff(&unjudged, &comparison);
    assert!(diff.audit_newly_green.is_empty() && diff.audit_newly_red.is_empty());
    assert!(row_moved(LaneVerdict::PerTest, &unjudged, &comparison));

    let comparison = same(&unjudged);
    let diff = row_diff(&red, &comparison);
    assert!(diff.audit_newly_green.is_empty() && diff.audit_newly_red.is_empty());
    assert_eq!(diff.audit_still_red, 0);
    assert!(row_moved(LaneVerdict::PerTest, &red, &comparison));

    let clean = audited(all_passed("c", 3 * HOUR), &[]);
    let diff = row_diff(&clean, &comparison);
    assert!(diff.audit_newly_green.is_empty() && diff.audit_newly_red.is_empty());
}

fn macos_lane() -> CadenceLane {
    CadenceLane {
        platform: "macos".into(),
        ..linux_lane()
    }
}

fn resolving(slots: &CadenceSlots, project_id: &str) -> Option<(String, i64)> {
    slots
        .in_flight(project_id)
        .and_then(|in_flight| in_flight.resolving)
}

#[test]
fn config_publications_coalesce_without_replacing_the_running_revision() {
    let mut slots = CadenceSlots::default();
    let lane = linux_lane();
    let mut first = tip("p", "same-code");
    first.governing_revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "one".into(),
    };
    let mut second = first.clone();
    second.governing_revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "two".into(),
    };
    let mut latest = second.clone();
    latest.governing_revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "three".into(),
    };
    assert!(slots.offer(&lane, &first, Trigger::Startup, 1));
    assert!(!slots.offer(&lane, &first, Trigger::ConfigChanged, 1));
    assert!(slots
        .lanes
        .get(&(first.project_id.clone(), lane.key()))
        .unwrap()
        .queued
        .is_none());
    assert!(!slots.offer(&lane, &second, Trigger::ConfigChanged, 2));
    assert!(!slots.offer(&lane, &latest, Trigger::Heartbeat, 3));
    assert!(!slots.offer(&lane, &latest, Trigger::ConfigChanged, 3));
    assert_eq!(
        first.context(Trigger::Startup).governing_revision,
        &first.governing_revision
    );
    assert_eq!(
        slots.lane_finished("p", &lane, 4),
        Some((Reason::from(Trigger::ConfigChanged), latest))
    );
    assert_eq!(slots.lane_finished("p", &lane, 5), None);
}

#[test]
fn requests_during_an_arm_coalesce_into_one_queued_successor() {
    let all = || LaneScope::All;
    let mut slots = CadenceSlots::default();
    assert!(slots.request("p", "main", Trigger::Startup, all(), 1));
    assert_eq!(resolving(&slots, "p"), Some(("main".to_string(), 1)));
    assert!(!slots.request("p", "main", Trigger::Heartbeat, all(), 2));
    assert!(!slots.request("p", "main", Trigger::Merge, all(), 3));
    assert!(!slots.request("p", "main", Trigger::Merge, all(), 4));
    assert!(!slots.request("p", "main", Trigger::Heartbeat, all(), 5));
    assert_eq!(
        slots.finish("p", 6),
        Some((Reason::from(Trigger::Merge), LaneScope::All)),
        "the strongest reason is kept"
    );
    assert_eq!(resolving(&slots, "p"), Some(("main".to_string(), 6)));
    assert_eq!(
        slots.finish("p", 7),
        None,
        "one successor, never one per merge"
    );
    assert_eq!(slots.in_flight("p"), None);
    assert!(
        slots.request("p", "main", Trigger::Merge, all(), 8),
        "a released slot starts afresh"
    );
    assert!(
        slots.request("q", "trunk", Trigger::Merge, all(), 8),
        "projects are independent"
    );
}

#[test]
fn a_busy_lane_never_delays_another_lanes_successor() {
    let (linux, macos) = (linux_lane(), macos_lane());
    let mut slots = CadenceSlots::default();
    assert!(slots.offer(&linux, &tip("p", "t1"), Trigger::Merge, 1));
    assert!(slots.offer(&macos, &tip("p", "t1"), Trigger::Merge, 1));
    assert!(!slots.offer(&linux, &tip("p", "t2"), Trigger::Merge, 2));
    assert!(!slots.offer(&macos, &tip("p", "t2"), Trigger::Merge, 2));
    assert!(!slots.offer(&linux, &tip("p", "t3"), Trigger::Heartbeat, 3));
    assert!(!slots.offer(&macos, &tip("p", "t3"), Trigger::Heartbeat, 3));

    assert_eq!(
        slots.lane_finished("p", &linux, 4),
        Some((Reason::from(Trigger::Merge), tip("p", "t3")))
    );
    assert_eq!(slots.lane_finished("p", &linux, 5), None);
    assert!(slots.offer(&linux, &tip("p", "t4"), Trigger::Merge, 6));
    assert!(!slots.offer(&macos, &tip("p", "t4"), Trigger::Merge, 6));
    assert_eq!(
        slots.in_flight("p"),
        Some(InFlight {
            resolving: None,
            lanes: vec![
                LaneInFlight {
                    check: "rust-tests".into(),
                    platform: "linux".into(),
                    commit: "t4".into(),
                    armed_at_unix_ms: 6,
                    queued: false,
                    adopted: None,
                },
                LaneInFlight {
                    check: "rust-tests".into(),
                    platform: "macos".into(),
                    commit: "t1".into(),
                    armed_at_unix_ms: 1,
                    queued: true,
                    adopted: None,
                },
            ],
            rearming: Vec::new(),
        })
    );

    assert_eq!(
        slots.lane_finished("p", &macos, 7),
        Some((Reason::from(Trigger::Merge), tip("p", "t4")))
    );
    assert_eq!(slots.lane_finished("p", &macos, 8), None);
    assert!(
        slots.offer(&macos, &tip("q", "t1"), Trigger::Merge, 8),
        "projects are independent"
    );
}

#[test]
fn a_lane_rearm_runs_only_that_lane_unless_a_merge_widens_it() {
    let (linux, macos) = (linux_lane(), macos_lane());
    let only_macos = LaneScope::lane(&macos);
    assert!(only_macos.includes(&macos));
    assert!(!only_macos.includes(&linux));
    assert!(LaneScope::All.includes(&linux));

    let mut slots = CadenceSlots::default();
    assert!(slots.request("p", "main", Trigger::Merge, LaneScope::All, 1));
    assert!(!slots.request("p", "main", Trigger::DebtSettled, only_macos.clone(), 2));
    assert_eq!(
        slots.finish("p", 3),
        Some((Reason::from(Trigger::DebtSettled), only_macos.clone())),
        "a queued lane re-arm stays that lane's"
    );
    assert!(!slots.request(
        "p",
        "main",
        Trigger::DebtSettled,
        LaneScope::lane(&linux),
        4
    ));
    assert!(!slots.request("p", "main", Trigger::DebtSettled, only_macos.clone(), 5));
    assert_eq!(
        slots.finish("p", 6),
        Some((
            Reason::from(Trigger::DebtSettled),
            LaneScope::Only(BTreeSet::from([linux.key(), macos.key()]))
        )),
        "two lanes' re-arms are one arm for both"
    );
    assert!(!slots.request("p", "main", Trigger::Merge, LaneScope::All, 7));
    assert!(!slots.request("p", "main", Trigger::DebtSettled, only_macos, 8));
    assert_eq!(
        slots.finish("p", 9),
        Some((Reason::from(Trigger::Merge), LaneScope::All))
    );
    assert_eq!(slots.finish("p", 10), None);
}

#[test]
fn a_settled_debt_ranks_above_routine_rearms_and_below_a_merge() {
    let mut slots = CadenceSlots::default();
    assert!(slots.request("p", "main", Trigger::Startup, LaneScope::All, 1));
    assert!(!slots.request("p", "main", Trigger::Heartbeat, LaneScope::All, 2));
    assert!(!slots.request("p", "main", Trigger::DebtSettled, LaneScope::All, 3));
    assert_eq!(
        slots.finish("p", 4),
        Some((Reason::from(Trigger::DebtSettled), LaneScope::All))
    );
}

#[test]
fn coalescing_keeps_the_backstop_owed_whatever_it_joins() {
    let backstop = Reason::from(Trigger::ScheduledBackstop);
    assert!(backstop.independent);
    for ordinary in [Trigger::Merge, Trigger::Heartbeat, Trigger::ConfigChanged] {
        let owed = Reason {
            trigger: ordinary,
            independent: true,
        };
        assert!(!Reason::from(ordinary).independent);
        for (first, second) in [
            (Reason::from(ordinary), backstop),
            (backstop, Reason::from(ordinary)),
        ] {
            let mut slots = CadenceSlots::default();
            assert!(slots.request("p", "main", Trigger::Startup, LaneScope::All, 1));
            assert!(!slots.request("p", "main", first, LaneScope::All, 2));
            assert!(!slots.request("p", "main", second, LaneScope::All, 3));
            assert_eq!(
                slots.finish("p", 4),
                Some((owed, LaneScope::All)),
                "{ordinary:?}: arm"
            );

            let lane = linux_lane();
            assert!(slots.offer(&lane, &tip("p", "t1"), Trigger::Startup, 1));
            assert!(!slots.offer(&lane, &tip("p", "t2"), first, 2));
            assert!(!slots.offer(&lane, &tip("p", "t3"), second, 3));
            let successor = tip("p", "t3");
            assert_eq!(
                slots.lane_finished("p", &lane, 4),
                Some((owed, successor.clone())),
                "{ordinary:?}: lane"
            );
            let context = successor.context(owed);
            assert_eq!(context.trigger, ordinary);
            let filter = coverage_filter(&context, RowFilter::default());
            assert!(filter.main_armed_only);
        }
    }
    assert_eq!(
        backstop.join(Trigger::ConfigChanged.into()),
        Reason {
            trigger: Trigger::ConfigChanged,
            independent: true
        }
    );
    let mut slots = CadenceSlots::default();
    assert!(slots.request("p", "main", Trigger::ScheduledBackstop, LaneScope::All, 1));
    assert!(!slots.request("p", "main", Trigger::Heartbeat, LaneScope::All, 2));
    assert!(!slots.request("p", "main", Trigger::Merge, LaneScope::All, 3));
    assert_eq!(
        slots.finish("p", 4),
        Some((Reason::from(Trigger::Merge), LaneScope::All))
    );
    let merged = tip("p", "t");
    let filter = coverage_filter(&merged.context(Trigger::Merge), RowFilter::default());
    assert!(!filter.main_armed_only);
}

#[test]
fn a_workspace_tip_held_by_an_ordinary_evaluation_still_owes_the_backstop() {
    let lane = linux_lane();
    let workspace = |sha: &str| {
        let mut held = tip("p", "code");
        held.governing_revision = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: sha.into(),
        };
        held
    };
    let held = workspace("config");
    let backstop = Reason::from(Trigger::ScheduledBackstop);
    let queued = |slots: &CadenceSlots| {
        slots
            .lanes
            .get(&("p".to_string(), lane.key()))
            .unwrap()
            .queued
            .clone()
    };
    let mut slots = CadenceSlots::default();
    assert!(slots.offer(&lane, &held, Trigger::ConfigChanged, 1));
    assert!(!slots.offer(&lane, &held, Trigger::Heartbeat, 2));
    assert_eq!(queued(&slots), None, "an ordinary repeat adds nothing");
    assert!(!slots.offer(&lane, &held, backstop, 3));
    assert!(!slots.offer(&lane, &held, backstop, 4));
    assert_eq!(
        slots.lane_finished("p", &lane, 5),
        Some((backstop, held.clone())),
        "an ordinary evaluation is no proof of independent coverage"
    );
    assert!(!slots.offer(&lane, &held, backstop, 6));
    assert_eq!(
        slots.lane_finished("p", &lane, 7),
        None,
        "an independent evaluation of the tip already owns it"
    );

    let owed = Reason {
        trigger: Trigger::Heartbeat,
        independent: true,
    };
    for (first, second) in [
        (backstop, Reason::from(Trigger::Heartbeat)),
        (Reason::from(Trigger::Heartbeat), backstop),
    ] {
        assert!(slots.offer(&lane, &workspace("running"), Trigger::Startup, 8));
        assert!(!slots.offer(&lane, &held, first, 8));
        assert!(!slots.offer(&lane, &held, second, 8));
        assert_eq!(
            slots.lane_finished("p", &lane, 8),
            Some((owed, held.clone())),
            "{first:?} then {second:?}"
        );
        assert_eq!(slots.lane_finished("p", &lane, 8), None);
    }

    let next = workspace("next");
    assert!(slots.offer(&lane, &held, Trigger::Startup, 8));
    assert!(!slots.offer(&lane, &next, Trigger::ConfigChanged, 9));
    assert!(!slots.offer(&lane, &next, backstop, 10));
    assert_eq!(
        slots.lane_finished("p", &lane, 11),
        Some((
            Reason {
                trigger: Trigger::ConfigChanged,
                independent: true
            },
            next
        )),
        "a queued ordinary successor is upgraded in place"
    );
}

#[test]
fn a_blocked_question_gets_exactly_one_waiter() {
    let key = cairn_fleet::purpose::PurposeKey::main_cadence("p", "rust-tests", "linux");
    let mut slots = CadenceSlots::default();
    assert!(slots.watch_debt(&key));
    assert!(!slots.watch_debt(&key));
    slots.debt_settled(&key);
    assert!(slots.watch_debt(&key), "a later debt gets its own waiter");
}

#[tokio::test]
async fn the_debt_waiter_wakes_only_when_the_question_owes_nothing() {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let key = cairn_fleet::purpose::PurposeKey::main_cadence("p", "rust-tests", "linux");
    let old = ("old".to_string(), "old-attempt".to_string());
    fleet.admit_purpose_for_test(&key, &old, 10);
    fleet.admit_purpose_for_test(&key, &("new".into(), "new-attempt".into()), 20);
    assert!(fleet.purpose_owes(&key));
    let mut cleared = {
        let fleet = fleet.clone();
        let key = key.clone();
        cairn_common::task::spawn(async move { fleet.purpose_debt_cleared(&key).await })
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut cleared)
            .await
            .is_err(),
        "an owed question does not wake its waiter"
    );
    fleet.settle_leader_purpose(&old, None);
    tokio::time::timeout(Duration::from_secs(5), cleared)
        .await
        .expect("settlement wakes the waiter")
        .unwrap();
}

#[tokio::test]
async fn an_unreadable_contract_is_one_outcome_per_tip_and_no_checks_is_no_lanes() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let slots = std::sync::Mutex::new(CadenceSlots::default());
    let reads = AtomicUsize::new(0);
    let unreadable = || {
        reads.fetch_add(1, Ordering::SeqCst);
        async {
            Err::<CommitChecksContract, _>(CommitChecksContractError::Parse(
                "mapping values are not allowed here".into(),
            ))
        }
    };
    let first = tip_lanes(&slots, "p", "tip-1", unreadable).await;
    assert!(
        first
            .as_ref()
            .is_err_and(|error| error.contains("failed to parse") && error.contains("tip-1")),
        "{first:?}"
    );
    assert_eq!(
        tip_lanes(&slots, "p", "tip-1", unreadable).await,
        Ok(Vec::new()),
        "one recorded outcome per tip"
    );
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "an unchanged tip is not read again"
    );
    assert!(
        tip_lanes(&slots, "q", "tip-1", unreadable).await.is_err(),
        "projects are independent"
    );
    assert!(
        tip_lanes(&slots, "p", "tip-2", unreadable).await.is_err(),
        "a moved tip is read again"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 3);

    let no_checks =
        || async { Err::<CommitChecksContract, _>(CommitChecksContractError::NoChecks) };
    let no_config = || async { Err::<CommitChecksContract, _>(CommitChecksContractError::Missing) };
    assert_eq!(
        tip_lanes(&slots, "rs", "tip-1", no_checks).await,
        Ok(Vec::new())
    );
    assert_eq!(
        tip_lanes(&slots, "rs", "tip-1", no_config).await,
        Ok(Vec::new())
    );
}

#[tokio::test]
async fn an_unresolvable_head_without_a_declared_lane_is_nothing_to_attest() {
    let slots = std::sync::Mutex::new(CadenceSlots::default());
    let unreadable = || async { Err::<String, _>("load jj repository: Cannot read the repo") };
    assert_eq!(
        pass_head(&slots, "p", "main", false, unreadable).await,
        Ok(None)
    );
    assert!(
        slots.lock().unwrap().unreadable_stores.is_empty(),
        "nothing is held against a project with no lane"
    );
}

#[tokio::test]
async fn a_pass_the_restart_cancelled_is_rearmed_exactly_once_at_boot_and_cited() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("cadence.db"))
        .await
        .unwrap();
    let lane = linux_lane();

    let mut before = CadenceSlots::default();
    assert!(before.offer(&lane, &tip("p", "5027f5473a57a1b2"), Trigger::Merge, 1));
    assert!(!before.offer(&lane, &tip("p", "later"), Trigger::Merge, 2));
    let stopped_at = 3 * HOUR;
    let ended = cancelled_by_restart(
            CadenceVerdict::Death {
                row: None,
                cause: "infrastructure: Cairn cancelled this check before it produced a verdict: Cairn's runner is stopping.".into(),
            },
            Some(stopped_at as u64),
        );
    assert!(
        matches!(ended, CadenceVerdict::Cancelled { stopped_at_unix_ms, .. } if stopped_at_unix_ms == stopped_at),
        "{ended:?}"
    );
    let cancelled = Interruption {
        check: lane.check.clone(),
        platform: lane.platform.clone(),
        commit: "5027f5473a57a1b2".into(),
        stopped_at_unix_ms: stopped_at,
        executor_id: Some(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into()),
        cancelled_by: None,
    };
    record_interruption(&db, "p", &cancelled).await.unwrap();
    drop(before);

    let mut slots = CadenceSlots::default();
    assert!(
        slots.in_flight("p").is_none(),
        "no pass survives the restart in memory"
    );
    for (project_id, interruption) in take_interruptions(&db).await.unwrap() {
        slots.interrupted(&project_id, interruption);
    }
    assert!(
        slots.request("p", "main", Trigger::Startup, LaneScope::All, 4),
        "the boot arm starts a pass"
    );
    assert!(!slots.request("p", "main", Trigger::Startup, LaneScope::All, 5));
    assert!(!slots.request("p", "main", Trigger::Merge, LaneScope::All, 6));
    let armed = slots
        .in_flight("p")
        .expect("main has a pass armed after boot");
    assert_eq!(armed.resolving, Some(("main".to_string(), 4)));
    assert_eq!(
        armed.rearming,
        vec![cancelled.clone()],
        "the armed pass names the pass it re-arms"
    );
    assert!(
        take_interruptions(&db).await.unwrap().is_empty(),
        "one boot cites a cancel, not every boot"
    );

    slots
        .take_interruption("p", &lane)
        .expect("the lane's first report takes the citation");
    assert!(slots.take_interruption("p", &lane).is_none());

    assert_eq!(
        slots.finish("p", 7),
        Some((Reason::from(Trigger::Merge), LaneScope::All))
    );
    assert_eq!(slots.finish("p", 8), None);
    assert!(slots.in_flight("p").is_none());
}

fn adoption_claim(state: &str) -> Claim {
    Claim {
        executor_protocol_version: None,
        request_id: "remote-request".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        check_names: vec!["rust-tests".into()],
        input_hashes: vec!["original-inputs".into()],
        recording_plans: Vec::new(),
        platform: "linux".into(),
        commit_sha: "original-commit".into(),
        consumer: "main_cadence".into(),
        consumer_ref: "main:p:rust-tests:linux".into(),
        executor_id: "remote".into(),
        machine: "fedora".into(),
        granted_at_ms: HOUR,
        state: state.into(),
        stopped_at_ms: (state != "running").then_some(2 * HOUR),
        evidence: None,
        observation_id: None,
        updated_ms: 2 * HOUR,
    }
}

#[test]
fn cadence_adoption_reserves_running_awaiting_and_joined_claims_before_startup() {
    let lane = linux_lane();
    for state in ["running", "awaiting_adoption", "joined"] {
        let claim = adoption_claim(state);
        let mut slots = CadenceSlots::default();
        assert!(slots.adopt(&claim, 0, None, 3 * HOUR));
        assert!(
            slots.adopt(&claim, 0, None, 3 * HOUR),
            "reserving the same identity is idempotent"
        );
        assert!(!slots.offer(&lane, &tip("p", "startup-tip"), Trigger::Startup, 4 * HOUR));
        assert!(!slots.offer(&lane, &tip("p", "newest-tip"), Trigger::Merge, 5 * HOUR));
        let flight = slots.in_flight("p").unwrap();
        assert_eq!(flight.lanes.len(), 1);
        assert_eq!(flight.lanes[0].commit, "original-commit");
        assert_eq!(flight.lanes[0].armed_at_unix_ms, HOUR);
        assert!(flight.lanes[0].queued);
        render_adopted_lane(&flight.lanes[0]).unwrap();
        assert_eq!(
            slots.lane_finished("p", &lane, 6 * HOUR),
            Some((Reason::from(Trigger::Merge), tip("p", "newest-tip")))
        );
        assert!(slots.in_flight("p").unwrap().lanes[0].adopted.is_none());
        assert_eq!(slots.lane_finished("p", &lane, 7 * HOUR), None);
    }
}

#[tokio::test]
async fn cadence_adoption_failed_thread_write_remains_retryable_not_quiet() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(cadence_db(&root).await);
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.path().to_path_buf(),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build();
    let lane = linux_lane();
    let verdict = CadenceVerdict::AwaitingAdoption {
        machine: "fedora".into(),
        request_id: "retained".into(),
        stopped_at_unix_ms: HOUR,
    };
    let attempted = Attempted::default();
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("commit"),
        verdict.clone(),
        &attempted,
    )
    .await
    .unwrap_err();
    db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('testing','p','testing','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('thread-job','testing','p','thread','thread','idle',1,1);
             CREATE TRIGGER reject_cadence_delivery BEFORE INSERT ON messages
               WHEN NEW.sender_name='main cadence'
               BEGIN SELECT RAISE(FAIL,'injected cadence delivery rejection'); END;"
        ).await.unwrap();
    for _ in 0..2 {
        let error = try_report_lane(
            &orch.checks_host(),
            &db,
            "p",
            "cairn",
            None,
            &lane,
            Some("commit"),
            verdict.clone(),
            &attempted,
        )
        .await
        .unwrap_err();
        assert!(
            error.contains("injected cadence delivery rejection"),
            "{error}"
        );
    }
    db.execute_script("DROP TRIGGER reject_cadence_delivery;")
        .await
        .unwrap();
    db.execute(
        "INSERT INTO main_incident_sources(project_id,event_key,check_name,platform,created_at)
             VALUES('p','attempt:other-lane','frontend-tests','linux',?1)",
        cairn_db::turso::params![now_ms() / 1000],
    )
    .await
    .unwrap();
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("commit"),
        verdict.clone(),
        &attempted,
    )
    .await
    .unwrap();
    let sent = db.query_all(
            "SELECT content FROM messages WHERE channel_id='testing' AND sender_name='main cadence'",
            (), |row| row.text(0),
        ).await.unwrap();
    assert_eq!(
        sent.len(),
        1,
        "failed sends are retried rather than mistaken for prior delivery"
    );
    assert!(!sent[0].contains("pending source events"), "{}", sent[0]);
    db.execute_script(
        "CREATE TRIGGER reject_duplicate_delivery BEFORE INSERT ON messages
             WHEN NEW.sender_name='main cadence'
             BEGIN SELECT RAISE(FAIL,'quiet must not send'); END;",
    )
    .await
    .unwrap();
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("commit"),
        verdict,
        &attempted,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn cadence_adoption_live_confirmation_is_fenced_to_purpose_and_observation() {
    let db = cairn_core_base::storage::migrated_test_db("cadence-live-confirmation").await;
    let lane = linux_lane();
    let mut claim = adoption_claim("running");
    claim.consumer = "requested".into();
    let purpose = cairn_fleet::purpose::PurposeKey::main_cadence("p", &lane.check, &lane.platform)
        .to_string();
    check_lane_adoptions::insert_grant(&db, &claim, &[])
        .await
        .unwrap();
    let exact = Waiter {
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        check_name: lane.check.clone(),
        item_index: 0,
        consumer: "main_cadence".into(),
        consumer_ref: purpose.clone(),
        state: "recorded".into(),
        observation_id: Some("observation".into()),
        evidence: None,
        updated_ms: HOUR,
    };
    for waiter in [
        exact.clone(),
        Waiter {
            consumer_ref: "another-purpose".into(),
            ..exact.clone()
        },
        Waiter {
            consumer: "requested".into(),
            ..exact.clone()
        },
    ] {
        check_lane_adoptions::insert_waiter(&db, &waiter)
            .await
            .unwrap();
    }
    let expected = vec![(claim.request_id.clone(), claim.attempt_id.clone())];
    assert_eq!(
        main_cadence_delivery_requests(&db, "p", &lane, "observation")
            .await
            .unwrap(),
        expected
    );
    assert!(
        main_cadence_delivery_requests(&db, "p", &lane, "wrong-observation")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        main_cadence_delivery_requests(&db, "other-project", &lane, "observation")
            .await
            .unwrap()
            .is_empty()
    );
    let mut other_platform = lane.clone();
    other_platform.platform = "macos".into();
    assert!(
        main_cadence_delivery_requests(&db, "p", &other_platform, "observation")
            .await
            .unwrap()
            .is_empty()
    );
}

#[test]
fn cadence_adoption_joined_waiter_selects_its_item_not_the_grants_initiator() {
    let mut claim = adoption_claim("running");
    claim.consumer = "requested".into();
    claim.check_names = vec!["lint".into(), "rust-tests".into(), "typecheck".into()];
    claim.input_hashes = vec![
        "lint-inputs".into(),
        "original-inputs".into(),
        "type-inputs".into(),
    ];
    let mut waiter = Waiter {
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        check_name: "rust-tests".into(),
        item_index: 1,
        consumer: "main_cadence".into(),
        consumer_ref: "main:p:rust-tests:linux".into(),
        state: "joined".into(),
        observation_id: None,
        evidence: None,
        updated_ms: 2 * HOUR,
    };
    let indices = cadence_waiter_indices(&claim, &[waiter.clone()]).unwrap();
    assert_eq!(indices, vec![1]);
    assert!(verify_adoption_inputs(&claim, indices[0], "original-inputs").is_ok());
    let mut slots = CadenceSlots::default();
    assert!(slots.adopt(&claim, indices[0], None, 3 * HOUR));
    assert_eq!(slots.in_flight("p").unwrap().lanes[0].check, "rust-tests");
    waiter.item_index = 0;
    assert!(cadence_waiter_indices(&claim, &[waiter]).is_err());
}

#[test]
fn cadence_adoption_left_running_is_neither_cancelled_nor_a_death() {
    let verdict = cancelled_by_restart(
        CadenceVerdict::AwaitingAdoption {
            machine: "fedora".into(),
            request_id: "remote-request".into(),
            stopped_at_unix_ms: 2 * HOUR,
        },
        Some((2 * HOUR) as u64),
    );
    assert!(matches!(verdict, CadenceVerdict::AwaitingAdoption { .. }));
    assert!(matches!(
        observe(
            LaneVerdict::PerTest,
            &verdict,
            &Comparison::Baseline,
            None,
            &Attempted::default()
        ),
        Observed::Unobserved { reminds: false, .. }
    ));
}

#[test]
fn cadence_adoption_validates_each_multicheck_item_and_rejects_changed_hashes() {
    let mut claim = adoption_claim("running");
    assert!(verify_adoption_inputs(&claim, 0, "original-inputs").is_ok());
    verify_adoption_inputs(&claim, 0, "changed-inputs").unwrap_err();
    claim.check_names.push("lint".into());
    claim.input_hashes.push("lint-inputs".into());
    assert_eq!(cadence_claim_check(&claim, 1).unwrap(), "lint");
    assert!(verify_adoption_inputs(&claim, 1, "lint-inputs").is_ok());
    let mut slots = CadenceSlots::default();
    assert!(slots.adopt(&claim, 1, None, 3 * HOUR));
    assert_eq!(slots.in_flight("p").unwrap().lanes[0].check, "lint");
    assert!(verify_adoption_inputs(&claim, 2, "absent").is_err());
    claim.check_names.clear();
    claim.input_hashes.clear();
    assert!(verify_adoption_inputs(&claim, 0, "anything").is_err());
}

#[tokio::test]
async fn cadence_adoption_failed_preload_recovers_as_loss_not_infrastructure_verdict() {
    failed_preload_recovery(false, false).await;
}

#[tokio::test]
async fn cadence_adoption_failed_preload_retries_rejected_loss_after_interruption() {
    failed_preload_recovery(false, true).await;
}

#[tokio::test]
async fn cadence_adoption_result_first_failed_interruption_yields_to_unrelated_result() {
    failed_preload_recovery(true, false).await;
}

#[tokio::test]
async fn cadence_adoption_result_first_failed_loss_yields_to_unrelated_result() {
    failed_preload_recovery(true, true).await;
}

async fn failed_preload_recovery(result_first: bool, reject_loss: bool) {
    use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage};
    use cairn_core::internal::runs::batches::adopted::{adopt, Adoption};

    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("cadence-preload-failure").await);
    let claim = adoption_claim("awaiting_adoption");
    let waiter = Waiter {
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        check_name: "rust-tests".into(),
        item_index: 0,
        consumer: "main_cadence".into(),
        consumer_ref: claim.consumer_ref.clone(),
        state: "awaiting_adoption".into(),
        observation_id: None,
        evidence: None,
        updated_ms: 2 * HOUR,
    };
    check_lane_adoptions::insert_grant(&db, &claim, &[waiter])
        .await
        .unwrap();
    db.execute_script(
        "ALTER TABLE check_lane_adoptions RENAME TO unavailable_check_lane_adoptions;",
    )
    .await
    .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.path().to_path_buf(),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build();
    orch.fleet.await_restart_adoptions_loaded().await;
    db.execute_script(
        "ALTER TABLE unavailable_check_lane_adoptions RENAME TO check_lane_adoptions;",
    )
    .await
    .unwrap();
    let trigger = if reject_loss {
        "CREATE TRIGGER reject_preload_recovery BEFORE UPDATE OF state ON check_lane_adoptions
             WHEN NEW.state='lost' AND NEW.request_id='remote-request'
             BEGIN SELECT RAISE(ABORT,'fixture rejects loss'); END;"
    } else {
        "CREATE TRIGGER reject_preload_recovery BEFORE INSERT ON main_cadence_interruptions
             WHEN NEW.project_id='p' AND NEW.check_name='rust-tests'
             BEGIN SELECT RAISE(ABORT,'fixture rejects interruption'); END;"
    };
    db.execute_script(trigger).await.unwrap();
    assert!(!orch
        .fleet
        .is_check_adoption_reloaded(&(claim.request_id.clone(), claim.attempt_id.clone(),)));
    let mut frames = orch
        .fleet
        .attach_unreported_machine_for_test(&claim.executor_id);
    let result = cairn_fleet::execution_lifetime::UnboundResult {
        executor_id: claim.executor_id.clone(),
        machine: claim.machine.clone(),
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        outcome: CellOutcome::Cancelled {
            request_id: claim.request_id.clone(),
            attempt_id: claim.attempt_id.clone(),
        },
    };
    let mut driver = None;
    if result_first {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), adopt(&orch, result.clone()))
                .await
                .expect("a failed write must yield, not block the serial dispatcher"),
            Adoption::Undecided
        );
        let unrelated = cairn_fleet::execution_lifetime::UnboundResult {
            request_id: "unrelated-result".into(),
            attempt_id: "unrelated-attempt".into(),
            outcome: CellOutcome::Cancelled {
                request_id: "unrelated-result".into(),
                attempt_id: "unrelated-attempt".into(),
            },
            ..result.clone()
        };
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), adopt(&orch, unrelated))
                .await
                .expect("unrelated result is not held behind the rejected write"),
            Adoption::Unclaimed
        );
        assert!(matches!(
            frames.try_recv().unwrap(),
            ExecutorMessage::ResultAck { request_id, .. } if request_id == "unrelated-result"
        ));
        assert_eq!(adopt(&orch, result.clone()).await, Adoption::Undecided);
    } else {
        let mut boot = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { adopt_at_boot(&orch.checks_host()).await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut boot)
                .await
                .is_err(),
            "boot recovery must retain the debt while its durable write fails"
        );
        driver = Some(boot);
    }
    assert_eq!(
        check_lane_adoptions::lookup(&db, &claim.request_id, &claim.attempt_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        "awaiting_adoption"
    );
    assert!(
        frames.try_recv().is_err(),
        "no Cancel or ACK before both writes commit"
    );
    assert!(orch.main_cadence.lock().unwrap().in_flight("p").is_none());
    assert_eq!(
        db.query_all("SELECT COUNT(*) FROM main_cadence_interruptions", (), |r| r
            .i64(0))
            .await
            .unwrap(),
        vec![i64::from(reject_loss)],
        "interruption must precede the terminal loss write"
    );
    db.execute_script("DROP TRIGGER reject_preload_recovery;")
        .await
        .unwrap();
    if let Some(driver) = driver {
        tokio::time::timeout(Duration::from_secs(10), driver)
            .await
            .expect("boot retries the failed write")
            .unwrap();
    } else {
        assert_eq!(adopt(&orch, result).await, Adoption::Unclaimed);
        adopt_at_boot(&orch.checks_host()).await;
    }
    let lost = check_lane_adoptions::lookup(&db, &claim.request_id, &claim.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lost.state, "lost");
    assert_eq!(
        check_lane_adoptions::waiters(&db, &claim.request_id, &claim.attempt_id)
            .await
            .unwrap()[0]
            .state,
        "lost"
    );
    assert!(matches!(
        frames.try_recv().unwrap(),
        ExecutorMessage::Cancel { .. }
    ));
    if result_first {
        assert!(matches!(
            frames.try_recv().unwrap(),
            ExecutorMessage::ResultAck { request_id, .. } if request_id == claim.request_id
        ));
    }
    assert!(
        frames.try_recv().is_err(),
        "one final acknowledgement, no duplicate release"
    );
    assert_eq!(
        db.query_all("SELECT COUNT(*) FROM check_result_observations", (), |r| r
            .i64(0))
            .await
            .unwrap(),
        vec![0],
        "preload cancellation is not an infrastructure answer about the original commit"
    );
    let interrupted = take_interruptions(&db).await.unwrap();
    assert_eq!(interrupted.len(), 1);
    assert_eq!(interrupted[0].1.commit, claim.commit_sha);
    assert_eq!(
        interrupted[0].1.stopped_at_unix_ms,
        claim.stopped_at_ms.unwrap()
    );
    assert!(take_interruptions(&db).await.unwrap().is_empty());
    let lane = linux_lane();
    let mut slots = orch.main_cadence.lock().unwrap();
    assert!(slots.take_interruption("p", &lane).is_some());
    assert!(slots.take_interruption("p", &lane).is_none());
    assert!(slots.offer(&lane, &tip("p", "current-tip"), Trigger::Startup, 3 * HOUR));
    assert!(!slots.offer(&lane, &tip("p", "current-tip"), Trigger::Startup, 3 * HOUR));
    assert_eq!(slots.in_flight("p").unwrap().lanes.len(), 1);
}

#[tokio::test]
async fn cadence_adoption_omitted_account_before_bind_records_loss_not_verdict() {
    fleet_loss_recovery(false, false, false).await;
}

#[tokio::test]
async fn cadence_adoption_omitted_account_pending_bind_rearms_after_startup() {
    fleet_loss_recovery(true, false, false).await;
}

#[tokio::test]
async fn cadence_adoption_removed_machine_pending_bind_rearms_after_startup() {
    fleet_loss_recovery(true, true, false).await;
}

#[tokio::test]
async fn cadence_adoption_omitted_account_before_boot_scan_keeps_durable_repair() {
    fleet_loss_recovery(false, false, true).await;
}

async fn fleet_loss_recovery(pending_bind: bool, removed: bool, before_boot_scan: bool) {
    use cairn_checks::run::batch::CheckAdoptionRecordingPlan;
    use cairn_core::execution::selection::{CheckPlan, CheckScope};

    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("cadence-fleet-loss").await);
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','P','/fixture',1,1);",
    )
    .await
    .unwrap();
    let mut claim = adoption_claim("awaiting_adoption");
    let plan = CheckPlan {
        workspace_inputs_reusable: true,
        compile_evidence: false,
        name: "rust-tests".into(),
        applies: true,
        command: "echo passed".into(),
        scope: CheckScope::Full,
        resource_class: cairn_core::config::project_settings::CheckResourceClass::Shared,
        verdict_environment_names: vec![],
        verdict_executor_ids: None,
        config_error: None,
        verdict_platforms: vec!["linux".into()],
        reuse_refusal: None,
        verdict_runtime: vec![],
        memory_class: Default::default(),
        fixes: false,
    };
    let coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
        &claim.commit_sha,
        ConfigRevision::InTreeCommit(claim.commit_sha.clone()),
        "original-tree",
        &claim.input_hashes[0],
    );
    claim.recording_plans = vec![serde_json::to_value(CheckAdoptionRecordingPlan::new(
        &plan,
        &coordinate,
        "main:p",
        "main-cadence:p:rust-tests:linux",
        &[],
        &cairn_checks::run::batch::CheckProducer::new(
            cairn_checks::run::batch::CheckConsumer::MainCadence,
            &claim.consumer_ref,
        ),
    ))
    .unwrap()];
    let waiter = Waiter {
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        check_name: plan.name.clone(),
        item_index: 0,
        consumer: "main_cadence".into(),
        consumer_ref: claim.consumer_ref.clone(),
        state: "awaiting_adoption".into(),
        observation_id: None,
        evidence: None,
        updated_ms: 2 * HOUR,
    };
    check_lane_adoptions::insert_grant(&db, &claim, &[waiter])
        .await
        .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.path().to_path_buf(),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build();
    orch.fleet.await_restart_adoptions_loaded().await;
    let key = (claim.request_id.clone(), claim.attempt_id.clone());
    let mut frames = orch
        .fleet
        .attach_unreported_machine_for_test(&claim.executor_id);
    let lane = linux_lane();
    if !before_boot_scan {
        assert!(orch
            .main_cadence
            .lock()
            .unwrap()
            .adopt(&claim, 0, None, 3 * HOUR));
        assert!(
            take_interruptions(&db).await.unwrap().is_empty(),
            "startup has already drained interruptions before this late loss"
        );
    }
    let driver = if pending_bind {
        let driver = cairn_common::task::spawn({
            let orch = orch.clone();
            let db = db.clone();
            let claim = claim.clone();
            async move { execute_adopted_check_item(&orch, db, &claim, 0).await }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while !orch.fleet.has_pending_adopted_binder(&key) {
                assert!(
                    !driver.is_finished(),
                    "the recorder must reach the real pending binding"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("adopted recorder registers its binding before the loss");
        Some(driver)
    } else {
        None
    };
    if removed {
        orch.fleet
            .remove_machine_for_check_adoption_test(&claim.executor_id, "enrollment removed");
    } else {
        orch.fleet.apply_executor_snapshot(
            &claim.executor_id,
            1,
            Default::default(),
            Default::default(),
        );
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = check_lane_adoptions::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap();
            if current.state == "lost" && orch.fleet.check_claim(&key).is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the actual fleet loss commits before releasing the binding");
    let lost = check_lane_adoptions::lookup(&db, &key.0, &key.1)
        .await
        .unwrap()
        .unwrap();
    let evidence = lost.evidence.clone().unwrap();
    let error = if let Some(driver) = driver {
        tokio::time::timeout(Duration::from_secs(10), driver)
            .await
            .unwrap()
            .unwrap()
            .err()
            .unwrap()
    } else {
        execute_adopted_check_item(&orch, db.clone(), &claim, 0)
            .await
            .err()
            .unwrap()
    };
    assert_eq!(
        error, evidence,
        "fleet loss never becomes a synthetic infrastructure answer"
    );
    let mut cancels = 0;
    while let Ok(frame) = frames.try_recv() {
        match frame {
            cairn_common::executor_protocol::ExecutorMessage::Cancel { .. } => cancels += 1,
            cairn_common::executor_protocol::ExecutorMessage::ResultAck { .. } => {
                panic!("no result was resent, so there is nothing to acknowledge")
            }
            _ => {}
        }
    }
    assert_eq!(cancels, 1);
    if before_boot_scan {
        adopt_at_boot(&orch.checks_host()).await;
        assert!(orch.main_cadence.lock().unwrap().in_flight("p").is_none());
        let repairs = take_interruptions(&db).await.unwrap();
        assert_eq!(
            repairs.len(),
            1,
            "fleet persists repair before the open scan can miss its lost claim"
        );
        for (project, interruption) in repairs {
            orch.main_cadence
                .lock()
                .unwrap()
                .interrupted(&project, interruption);
        }
    } else {
        db.execute_script(
            "CREATE TRIGGER reject_repeated_loss BEFORE UPDATE ON check_lane_adoptions
                 BEGIN SELECT RAISE(ABORT,'already-lost claims must not be rewritten'); END;",
        )
        .await
        .unwrap();
        try_lose_adoption(
            &orch.checks_host(),
            &claim,
            std::slice::from_ref(&lane.check),
            &error,
        )
        .await
        .unwrap();
        assert!(
            frames.try_recv().is_err(),
            "already-lost recovery does not release twice"
        );
        assert_eq!(
            check_lane_adoptions::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .evidence,
            Some(evidence)
        );
    }
    assert_eq!(
        db.query_all("SELECT COUNT(*) FROM check_result_observations", (), |r| r
            .i64(0))
            .await
            .unwrap(),
        vec![0],
    );
    assert_eq!(
        db.query_all("SELECT COUNT(*) FROM check_result_cache", (), |r| r.i64(0))
            .await
            .unwrap(),
        vec![0],
        "neither verdict cache nor infrastructure-suppression projection is written",
    );
    let citation = {
        let mut slots = orch.main_cadence.lock().unwrap();
        if !before_boot_scan {
            assert!(!slots.offer(&lane, &tip("p", "successor"), Trigger::Startup, 4 * HOUR));
            assert_eq!(
                slots.lane_finished("p", &lane, 5 * HOUR),
                Some((Reason::from(Trigger::Startup), tip("p", "successor")))
            );
        } else {
            assert!(slots.offer(&lane, &tip("p", "successor"), Trigger::Startup, 4 * HOUR));
        }
        assert_eq!(slots.in_flight("p").unwrap().lanes.len(), 1);
        let citation = slots.take_interruption("p", &lane).unwrap();
        assert!(slots.take_interruption("p", &lane).is_none());
        citation
    };
    assert_eq!(citation.commit, claim.commit_sha);
    acknowledge_interruption(&db, "p", &citation, true, None).await;
    assert!(
        take_interruptions(&db).await.unwrap().is_empty(),
        "a subsequent boot must not discover a stale repair and phantom rearm"
    );
    adopt_at_boot(&orch.checks_host()).await;
    assert!(take_interruptions(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn cadence_adoption_loss_is_durable_and_cited_only_once() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("cadence-adoption-loss").await);
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.path().to_path_buf(),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build();
    let claim = adoption_claim("running");
    check_lane_adoptions::insert_grant(&db, &claim, &[])
        .await
        .unwrap();
    let pending = Waiter {
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        check_name: "rust-tests".into(),
        item_index: 0,
        consumer: "main_cadence".into(),
        consumer_ref: claim.consumer_ref.clone(),
        state: "recorded".into(),
        observation_id: Some("committed-before-loss".into()),
        evidence: None,
        updated_ms: 2 * HOUR,
    };
    let unresolved = Waiter {
        consumer: "requested".into(),
        consumer_ref: "handle".into(),
        state: "running".into(),
        observation_id: None,
        ..pending.clone()
    };
    check_lane_adoptions::insert_waiter(&db, &pending)
        .await
        .unwrap();
    check_lane_adoptions::insert_waiter(&db, &unresolved)
        .await
        .unwrap();
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .adopt(&claim, 0, None, 3 * HOUR));
    let lane = linux_lane();
    assert!(!orch.main_cadence.lock().unwrap().offer(
        &lane,
        &tip("p", "next"),
        Trigger::Startup,
        4 * HOUR
    ));
    let cause = "fedora's first report generation 9 omitted remote-request and resent no result";
    lose_adoption(
        &orch.checks_host(),
        &claim,
        std::slice::from_ref(&lane.check),
        cause,
    )
    .await;
    let lost = check_lane_adoptions::lookup(&db, &claim.request_id, &claim.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lost.state, "lost");
    assert_eq!(lost.evidence.as_deref(), Some(cause));
    let waiters = check_lane_adoptions::waiters(&db, &claim.request_id, &claim.attempt_id)
        .await
        .unwrap();
    let cadence = waiters
        .iter()
        .find(|w| w.consumer == "main_cadence")
        .unwrap();
    assert_eq!(cadence.state, "recorded_undelivered");
    assert_eq!(
        cadence.observation_id.as_deref(),
        Some("committed-before-loss")
    );
    assert_eq!(
        waiters
            .iter()
            .find(|w| w.consumer == "requested")
            .unwrap()
            .state,
        "lost"
    );
    assert_eq!(
        orch.main_cadence
            .lock()
            .unwrap()
            .lane_finished("p", &lane, 5 * HOUR),
        Some((Reason::from(Trigger::Startup), tip("p", "next")))
    );
    let interrupted = orch
        .main_cadence
        .lock()
        .unwrap()
        .take_interruption("p", &lane)
        .unwrap();
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .take_interruption("p", &lane)
        .is_none());
    acknowledge_interruption(&db, "p", &interrupted, true, None).await;
    assert!(take_interruptions(&db).await.unwrap().is_empty());
}

#[test]
fn a_lane_ended_by_the_restart_reads_as_cancelled_never_as_a_death() {
    let death = CadenceVerdict::Death {
            row: None,
            cause: "infrastructure: Cairn cancelled this check before it produced a verdict: Cairn's runner is stopping.".into(),
        };
    assert!(
        matches!(
            cancelled_by_restart(death.clone(), None),
            CadenceVerdict::Death { .. }
        ),
        "without a stop, a death is a death"
    );
    assert!(matches!(
        cancelled_by_restart(
            CadenceVerdict::NoVerdict {
                row: None,
                cause: "lost".into()
            },
            Some(1)
        ),
        CadenceVerdict::Cancelled { .. }
    ));
    let complete = CadenceVerdict::Complete(row("r", "c", HOUR, &[("t", TestOutcome::Passed)]));
    assert!(
        matches!(
            cancelled_by_restart(complete, Some(1)),
            CadenceVerdict::Complete(_)
        ),
        "a row is the tree's answer, stop or no stop"
    );
}

#[test]
fn an_intentional_cancel_is_withdrawn_never_a_death_or_a_restart() {
    use cairn_checks::contract::ManualCheckNoVerdict;
    use cairn_fleet::execution_lifetime::CancelCause;
    let no_verdict = |kind: &str| ManualCheckNoVerdict {
        kind: kind.into(),
        after_failures: None,
        cause: "Cairn cancelled this check".into(),
    };
    let cancelled = no_verdict(CheckFailureKind::Cancelled.as_str());
    for cause in [CancelCause::OperatorRetracted, CancelCause::Superseded] {
        match cadence_withdrawal(Some(&cancelled), Some(&cause), false) {
            Some(CadenceVerdict::Withdrawn { cause: sentence }) => {
                assert_eq!(sentence, cause.sentence())
            }
            other => panic!("{cause:?} is a withdrawal, got {other:?}"),
        }
        assert!(
            cadence_withdrawal(Some(&cancelled), Some(&cause), true).is_none(),
            "a recorded row is the tree's answer"
        );
        for kind in [
            "infrastructure",
            "capacity",
            "runner_error",
            "not_placeable",
            "timed_out",
            NO_VERDICT_SUPPRESSED,
        ] {
            assert!(
                cadence_withdrawal(Some(&no_verdict(kind)), Some(&cause), false).is_none(),
                "{kind} is not a cancellation"
            );
        }
        assert!(cadence_withdrawal(None, Some(&cause), false).is_none());
    }
    for cause in [CancelCause::RunnerStopping, CancelCause::Unrecorded] {
        assert!(
            cadence_withdrawal(Some(&cancelled), Some(&cause), false).is_none(),
            "{cause:?} may be the restart's or a machine's"
        );
    }
    assert!(cadence_withdrawal(Some(&cancelled), None, false).is_none());

    let withdrawn = CadenceVerdict::Withdrawn {
        cause: CancelCause::OperatorRetracted.sentence(),
    };
    for stopping in [None, Some(1)] {
        assert!(
            matches!(
                cancelled_by_restart(withdrawn.clone(), stopping),
                CadenceVerdict::Withdrawn { .. }
            ),
            "an operator's cancel during a stop never reads as the restart's"
        );
    }
}

#[test]
fn a_withdrawal_leaves_the_standing_non_verdict_as_it_was() {
    let lane = linux_lane();
    let mut slots = CadenceSlots::default();
    let death = || Observed::Unobserved {
        identity: "death\ncommit\ninfrastructure: lost".into(),
        reminds: true,
    };
    assert_eq!(slots.wake("p", &lane, death(), HOUR), Wake::Announce);
    assert_eq!(
        slots.wake("p", &lane, Observed::Withdrawn, HOUR + 1),
        Wake::Quiet
    );
    assert_eq!(slots.wake("p", &lane, death(), HOUR + 2), Wake::Quiet);
    let mut fresh = CadenceSlots::default();
    assert_eq!(
        fresh.wake("p", &lane, Observed::Withdrawn, HOUR),
        Wake::Quiet
    );
    assert!(fresh.standing.is_empty(), "a withdrawal never stands");
}

async fn reporting_orch(root: &tempfile::TempDir) -> (Arc<LocalDb>, Orchestrator) {
    let db = Arc::new(cadence_db(root).await);
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.path().to_path_buf(),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build();
    db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('testing','p','testing','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('thread-job','testing','p','thread','thread','idle',1,1);",
        )
        .await
        .unwrap();
    (db, orch)
}

#[tokio::test]
async fn a_withdrawn_rearm_keeps_its_restart_citation_and_tells_no_one() {
    let root = tempfile::tempdir().unwrap();
    let (db, orch) = reporting_orch(&root).await;
    let lane = linux_lane();
    let interruption = Interruption {
        check: lane.check.clone(),
        platform: lane.platform.clone(),
        commit: "cancelled-commit".into(),
        stopped_at_unix_ms: HOUR,
        executor_id: None,
        cancelled_by: None,
    };
    {
        let mut slots = orch.main_cadence.lock().unwrap();
        slots.interrupted("p", interruption.clone());
        slots.bouts.armed("p", "testing", lane.key(), "commit");
    }
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("commit"),
        CadenceVerdict::Withdrawn {
            cause: cairn_fleet::execution_lifetime::CancelCause::OperatorRetracted.sentence(),
        },
        &Attempted::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM messages WHERE sender_name='main cadence'"
        )
        .await,
        0
    );
    let mut slots = orch.main_cadence.lock().unwrap();
    slots.bouts.released("p", &lane.key());
    let tellings = slots.bouts.due("p", false, now_ms());
    assert_eq!(tellings.len(), 1, "the withdrawal is recorded in its bout");
    assert!(!tellings[0].wakes, "{}", tellings[0].content);
    assert!(
        !tellings[0].content.contains("re-armed at boot"),
        "{}",
        tellings[0].content
    );
    assert_eq!(
        slots.take_interruption("p", &lane),
        Some(interruption),
        "the next report cites the restart"
    );
}

#[tokio::test]
async fn restart_cancels_and_genuine_deaths_still_report_as_before() {
    let root = tempfile::tempdir().unwrap();
    let (db, orch) = reporting_orch(&root).await;
    let lane = linux_lane();
    let report = |verdict: CadenceVerdict, attempted: Attempted| {
        let (orch, db, lane) = (orch.clone(), db.clone(), lane.clone());
        async move {
            try_report_lane(
                &orch.checks_host(),
                &db,
                "p",
                "cairn",
                None,
                &lane,
                Some("commit"),
                verdict,
                &attempted,
            )
            .await
            .unwrap()
        }
    };
    report(
        cancelled_by_restart(
            CadenceVerdict::Death {
                row: None,
                cause: "cancelled: Cairn's runner is stopping".into(),
            },
            Some(HOUR as u64),
        ),
        Attempted::default(),
    )
    .await;
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM main_cadence_interruptions").await,
        1
    );
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM main_incident_sources").await,
        0
    );
    for (index, (cause, suppressed)) in [
        ("infrastructure: the executor link dropped", false),
        ("capacity: no machine has room", false),
        (
            "suppressed: after 3 consecutive infrastructure failures",
            true,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        report(
            CadenceVerdict::Death {
                row: None,
                cause: cause.into(),
            },
            Attempted {
                suppressed,
                ..Attempted::default()
            },
        )
        .await;
        assert_eq!(
            count_rows(
                &db,
                "SELECT COUNT(*) FROM main_incident_sources WHERE cause_class='death'"
            )
            .await,
            index as i64 + 1,
            "{cause} captures its source"
        );
        assert!(
            count_rows(&db, "SELECT COUNT(*) FROM main_incidents").await > 0,
            "{cause} files"
        );
    }
}

#[tokio::test]
async fn an_operator_cancel_files_nothing_and_wakes_no_one() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(cadence_db(&root).await);
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root.path().to_path_buf(),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build();
    db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('testing','p','testing','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('thread-job','testing','p','thread','thread','idle',1,1);",
        )
        .await
        .unwrap();
    assert!(orch.fleet.runner_stopping_since().is_none());
    let lane = linux_lane();
    let verdict = cancelled_by_restart(
        CadenceVerdict::Withdrawn {
            cause: cairn_fleet::execution_lifetime::CancelCause::OperatorRetracted.sentence(),
        },
        orch.fleet.runner_stopping_since(),
    );
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("commit"),
        verdict,
        &Attempted::default(),
    )
    .await
    .unwrap();

    let count = |sql: &'static str| {
        let db = db.clone();
        async move { db.query_all(sql, (), |row| row.i64(0)).await.unwrap()[0] }
    };
    assert_eq!(count("SELECT COUNT(*) FROM main_incident_sources").await, 0);
    assert_eq!(
        count("SELECT COUNT(*) FROM messages WHERE sender_name='main cadence'").await,
        0
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM main_cadence_interruptions").await,
        0
    );
    assert_eq!(count("SELECT COUNT(*) FROM issues").await, 0);
    let slots = orch.main_cadence.lock().unwrap();
    assert!(slots.restart_streak("p", &lane).is_none());
    assert!(slots.standing.is_empty());
    let outcomes = slots.outcomes("p");
    assert_eq!(outcomes.len(), 1);
    assert!(outcomes[0].row.is_none(), "no row was recorded");
    assert_eq!(
        outcomes[0].summary,
        "cancelled: the operator cancelled this request"
    );
}

#[test]
fn a_citation_for_a_lane_the_tip_no_longer_declares_is_dropped() {
    let interruption = |check: &str| Interruption {
        check: check.into(),
        platform: "linux".into(),
        commit: "c".into(),
        stopped_at_unix_ms: 1,
        executor_id: None,
        cancelled_by: None,
    };
    let mut slots = CadenceSlots::default();
    slots.interrupted("p", interruption("retired-check"));
    slots.interrupted("p", interruption("rust-tests"));
    assert!(slots.request("p", "main", Trigger::Startup, LaneScope::All, 2));
    assert_eq!(slots.in_flight("p").unwrap().rearming.len(), 2);
    slots.forget_undeclared_interruptions("p", &[linux_lane(), macos_lane()]);
    assert_eq!(slots.finish("p", 3), None);
    assert!(slots.offer(&linux_lane(), &tip("p", "t"), Trigger::Startup, 3));
    assert_eq!(
        slots.in_flight("p").unwrap().rearming,
        vec![interruption("rust-tests")],
        "the running lane keeps its citation; the retired one is not re-armed forever"
    );
}

#[test]
fn lanes_come_only_from_checks_that_declare_a_main_cadence() {
    let checks: HashMap<String, CheckCommand> = serde_yaml::from_str(
            "rust-tests:\n  command: bun run test:rust {changedFiles}\n  fullCommand: bun run test:rust:full\n  mainCadence:\n    platforms: [macos, Linux, linux]\n    notify: testing\nlint:\n  command: bunx eslint src/\n",
        )
        .unwrap();
    let lanes = cadence_lanes(&checks);
    assert_eq!(
        lanes,
        vec![
            CadenceLane {
                counts: Vec::new(),
                compile_evidence: true,
                check: "rust-tests".into(),
                platform: "linux".into(),
                notify: "testing".into(),
                verdict: LaneVerdict::PerTest,
            },
            CadenceLane {
                counts: Vec::new(),
                compile_evidence: true,
                check: "rust-tests".into(),
                platform: "macos".into(),
                notify: "testing".into(),
                verdict: LaneVerdict::PerTest,
            },
        ]
    );
}

#[test]
fn the_repository_lanes_are_judged_by_their_whole_suite_commands() {
    let config = include_str!("../../../../../../../.cairn/config.yaml");
    let (settings, _) = cairn_core::config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = cairn_core::config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let lanes = cadence_lanes(&contract.checks);
    let verdict = |check: &str| {
        lanes
            .iter()
            .find(|lane| lane.check == check && lane.platform == "linux")
            .map(|lane| lane.verdict)
    };
    for check in ["rust-tests", "frontend-tests"] {
        assert_eq!(verdict(check), Some(LaneVerdict::PerTest), "{check}");
    }
    for check in [
        "typecheck",
        "typecheck-ui",
        "frontend-build",
        "rust-lint",
        "lint",
    ] {
        assert_eq!(verdict(check), Some(LaneVerdict::Exit), "{check}");
    }
}

#[test]
fn a_row_with_zero_tests_is_never_a_verdict() {
    let mut empty = row("o1", "c1", 0, &[]);
    empty.exit_code = 0;
    empty.verdict_passed = true;
    assert!(matches!(
        classify_row(empty),
        CadenceVerdict::NoVerdict { .. }
    ));

    let mut compile_failure = row("o2", "c1", 0, &[]);
    compile_failure.exit_code = 101;
    compile_failure.verdict_passed = false;
    assert!(matches!(
        classify_row(compile_failure),
        CadenceVerdict::NoVerdict { .. }
    ));

    let mut partial = row("o3", "c1", 0, &[("a", TestOutcome::Passed)]);
    partial.complete = false;
    assert!(matches!(
        classify_row(partial),
        CadenceVerdict::NoVerdict { .. }
    ));

    let mut runner_died = row("o4", "c1", 0, &[("a", TestOutcome::Passed)]);
    runner_died.verdict_passed = false;
    runner_died.exit_code = 101;
    assert!(matches!(
        classify_row(runner_died),
        CadenceVerdict::NoVerdict { .. }
    ));

    assert!(classify_row(row("o5", "c1", 0, &[("a", TestOutcome::Passed)])).is_complete());
    assert!(classify_row(row("o6", "c1", 0, &[("a", failed("boom"))])).is_complete());
}

#[test]
fn overlapping_refusals_are_a_stall_window_only_across_files() {
    const REFUSAL: &str = r#"{"text":"This run could not execute: this job's environment could not be reached (select execution environment executor: no colocated executor is configured, enrolled, or being supervised). No commands ran.","images":[]}"#;
    let resumes = "thread 'mcp_run_execution::the_turn_resumes_only_after_the_last_batch_settles' (189096284) panicked at os/cairn-core/tests/main/mcp_run_execution.rs:2232:5: fewer than 1 suspensions ever recorded a result; rows were [(\"toolu-quick\", \"pending\", None), (\"toolu-slow\", \"pending\", None)]".to_string();
    let partial = format!(
            "test mcp_run_execution::timed_out_code_item_is_killed_with_partial_output has been running for over 60 seconds  thread 'mcp_run_execution::timed_out_code_item_is_killed_with_partial_output' (189100590) panicked at os/cairn-core/tests/main/mcp_run_execution.rs:3070:5: missing partial output: {REFUSAL}"
        );
    let subtask = format!(
            "test mcp_run_execution::timed_out_item_in_subtask_job_creates_no_terminal has been running for over 60 seconds  thread 'mcp_run_execution::timed_out_item_in_subtask_job_creates_no_terminal' (189103165) panicked at os/cairn-core/tests/main/mcp_run_execution.rs:2552:5: expected timeout: {REFUSAL}"
        );
    assert_eq!(bound_ending(&resumes), None);
    assert_eq!(bound_ending(&partial), Some(BoundEnding::Refused));
    assert_eq!(bound_ending(&subtask), Some(BoundEnding::Refused));
}

#[test]
fn the_fleets_no_colocated_executor_refusal_is_a_bound_ending() {
    assert_eq!(
        bound_ending(cairn_fleet::placement_dispatch::NO_COLOCATED_EXECUTOR),
        Some(BoundEnding::Refused)
    );
    assert_eq!(
        bound_ending(&cairn_fleet::placement_dispatch::NO_COLOCATED_EXECUTOR.to_ascii_uppercase()),
        Some(BoundEnding::Refused)
    );
}

#[test]
fn a_nextest_ids_file_is_its_module_and_a_vitest_ids_is_its_file() {
    assert_eq!(
        test_file("cairn-core::main$turso_sync_roundtrip::all_dbs_list"),
        "cairn-core::main$turso_sync_roundtrip"
    );
    assert_eq!(
        test_file("cairn-core::cairn_core$ingress::ws::tests::a_doorbell"),
        "cairn-core::cairn_core$ingress::ws::tests"
    );
    assert_eq!(test_file("cairn-cli::cli$top_level"), "cairn-cli::cli");
    assert_eq!(
        test_file("scripts/lib/a.test.ts > suite > case"),
        "scripts/lib/a.test.ts"
    );
    assert_eq!(test_file("src/b.test.ts"), "src/b.test.ts");
}

#[test]
fn merges_not_covered_are_keyed_by_tree_across_executors() {
    let previous = row(
        "prev",
        "aaaaaaaaaaaaaaaa",
        HOUR,
        &[("a", TestOutcome::Passed)],
    );
    let fedora = on(
        "fedora",
        row(
            "other",
            "cccccccccccccccc",
            2 * HOUR,
            &[("a", TestOutcome::Passed)],
        ),
    );
    let mut partial = row(
        "cur",
        "bbbbbbbbbbbbbbbb",
        3 * HOUR,
        &[("a", TestOutcome::Passed)],
    );
    partial.complete = false;
    let no_verdict = classify_row(partial.clone());
    let comparison = Comparison::SameExecutor {
        previous: previous.clone(),
        neighbour: Some(Box::new(fedora)),
        peer: None,
        unread: Unread::default(),
    };
    assert_eq!(
        bracket_base(&no_verdict, &comparison).map(|row| row.id.as_str()),
        Some("other"),
        "an incomplete attempt's merge list starts at the newest complete row on any host"
    );
    partial.complete = true;
    assert_eq!(
        bracket_base(&classify_row(partial), &comparison).map(|row| row.id.as_str()),
        Some("prev"),
        "a complete row's merge list stays the window of its per-host diff"
    );
    let death = CadenceVerdict::Death {
        row: None,
        cause: "no machine".into(),
    };
    assert_eq!(
        bracket_base(&death, &same(&previous)).map(|row| row.id.as_str()),
        Some("prev")
    );
}

struct Stored<'a> {
    id: &'a str,
    executor: &'a str,
    ran_at: i64,
    cadence: &'a str,
    commit: &'a str,
    selection: &'a str,
    failure_kind: Option<&'a str>,
    tests: &'a [(&'a str, &'a str)],
}

async fn insert_observation(
    db: &LocalDb,
    id: &str,
    executor: &str,
    ran_at: i64,
    cadence: &str,
    tests: &[(&str, &str)],
) {
    let commit = format!("c-{id}");
    store(
        db,
        Stored {
            id,
            executor,
            ran_at,
            cadence,
            commit: &commit,
            selection: "full",
            failure_kind: None,
            tests,
        },
    )
    .await;
}

async fn store(db: &LocalDb, row: Stored<'_>) {
    let Stored {
        id,
        executor,
        ran_at,
        cadence,
        commit,
        selection,
        failure_kind,
        tests,
    } = row;
    let failure_kind = failure_kind.map_or("NULL".to_string(), |kind| format!("'{kind}'"));
    let (exit_code, verdict) = if tests.is_empty() {
        (101, "failed")
    } else if tests.iter().any(|(_, status)| *status == "failed") {
        (100, "failed")
    } else {
        (0, "passed")
    };
    let mut script = format!(
            "INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms, job_id,
                cadence, output_tail, executor_id, verdict_platform, public_handle,
                selection, failure_kind)
             VALUES('{id}','p','{commit}','t','rust-tests','i-{id}','env',{exit_code},'{verdict}',1,0,
                    1,1,{ran_at},5,'main:p','{cadence}','','{executor}','linux','h-{id}',
                    '{selection}',{failure_kind});"
        );
    for (test, status) in tests {
        script.push_str(&format!(
            "INSERT INTO check_test_results (observation_id, test_id, status, failure_excerpt)
                 VALUES('{id}','{test}','{status}','boom');"
        ));
    }
    db.execute_script(script).await.unwrap();
}

fn typecheck_lane() -> CadenceLane {
    CadenceLane {
        counts: Vec::new(),
        compile_evidence: false,
        check: "typecheck".into(),
        platform: "linux".into(),
        notify: "testing".into(),
        verdict: LaneVerdict::Exit,
    }
}

#[tokio::test]
async fn the_previous_row_is_the_same_executors_with_a_platform_fallback() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let lane = linux_lane();
    let names = |executor: &str| format!("{executor}-host");
    let comparison = |current: Option<CadenceRow>| {
        let db = &db;
        let lane = &lane;
        async move { comparison_for(db, "p", "cairn", lane, current.as_ref(), None, &names).await }
    };
    let load = |id: &'static str| {
        let db = &db;
        async move { load_row(db, "cairn", id, &names).await.unwrap() }
    };
    let id_of = |row: Option<&CadenceRow>| row.map(|row| row.id.clone());

    insert_observation(&db, "b1", "bbs", 1, "main", &[("a", "failed")]).await;
    insert_observation(&db, "f1", "fedora", 2, "main", &[("a", "passed")]).await;
    insert_observation(&db, "b2", "bbs", 3, "main", &[("a", "failed")]).await;
    insert_observation(&db, "fz", "fedora", 4, "main", &[]).await;
    insert_observation(&db, "fm", "fedora", 5, "manual", &[("a", "passed")]).await;

    let b2 = load("b2").await;
    assert_eq!(b2.executor.as_deref(), Some("bbs-host"));
    match comparison(Some(b2)).await {
        Comparison::SameExecutor {
            previous,
            neighbour,
            ..
        } => {
            assert_eq!(previous.id, "b1");
            assert_eq!(id_of(neighbour.as_deref()).as_deref(), Some("f1"));
        }
        other => panic!("expected a same-executor comparison, got {other:?}"),
    }

    insert_observation(&db, "f2", "fedora", 6, "main", &[("a", "passed")]).await;
    match comparison(Some(load("f2").await)).await {
        Comparison::SameExecutor {
            previous,
            neighbour,
            ..
        } => {
            assert_eq!(previous.id, "f1");
            assert_eq!(id_of(neighbour.as_deref()).as_deref(), Some("b2"));
        }
        other => panic!("expected a same-executor comparison, got {other:?}"),
    }

    insert_observation(&db, "f3", "fedora", 7, "main", &[("a", "passed")]).await;
    match comparison(Some(load("f3").await)).await {
        Comparison::SameExecutor {
            previous,
            neighbour,
            peer,
            ..
        } => {
            assert_eq!(previous.id, "f2");
            assert!(neighbour.is_none(), "{neighbour:?}");
            assert!(peer.is_none(), "no other host ran c-f3: {peer:?}");
        }
        other => panic!("expected a same-executor comparison, got {other:?}"),
    }

    insert_observation(&db, "n1", "nuc", 8, "main", &[("a", "passed")]).await;
    match comparison(Some(load("n1").await)).await {
        Comparison::OtherExecutor { previous } => assert_eq!(previous.id, "f3"),
        other => panic!("expected a cross-host fallback, got {other:?}"),
    }

    match comparison(None).await {
        Comparison::AnyExecutor { previous } => assert_eq!(previous.id, "n1"),
        other => panic!("expected the platform's newest, got {other:?}"),
    }

    let passed: &[(&str, &str)] = &[("a", "passed")];
    for (id, executor, ran_at) in [("b3", "bbs", 9), ("f3r", "fedora", 10)] {
        store(
            &db,
            Stored {
                id,
                executor,
                ran_at,
                cadence: "main",
                commit: "c-f3",
                selection: "full",
                failure_kind: None,
                tests: passed,
            },
        )
        .await;
    }
    match comparison(Some(load("f3").await)).await {
        Comparison::SameExecutor { previous, peer, .. } => {
            assert_eq!(previous.id, "f3r");
            assert_eq!(id_of(peer.as_deref()).as_deref(), Some("b3"));
        }
        other => panic!("expected a same-executor comparison, got {other:?}"),
    }
}

#[tokio::test]
async fn a_whole_suite_row_of_any_cadence_on_main_covers_and_compares() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let lane = linux_lane();
    let names = |executor: &str| executor.to_string();
    let chain = MainChain::from_log("tip\nx\nb\nq\na\n");
    let comparison = |current: Option<CadenceRow>, with_chain: bool| {
        let db = &db;
        let lane = &lane;
        let chain = with_chain.then_some(&chain);
        async move { comparison_for(db, "p", "cairn", lane, current.as_ref(), chain, &names).await }
    };
    let passed: &[(&str, &str)] = &[("a", "passed")];
    let shaped = |id, executor, ran_at, cadence, commit, selection, failure_kind| Stored {
        id,
        executor,
        ran_at,
        cadence,
        commit,
        selection,
        failure_kind,
        tests: passed,
    };
    for row in [
        shaped("cad-a", "fedora", 1, "main", "a", "full", None),
        shaped("man-b", "bbs", 2, "manual", "b", "full", None),
        shaped("fast-x", "bbs", 4, "manual", "x", "fast", None),
        shaped("filtered-x", "bbs", 5, "review", "x", "filtered", None),
        shaped(
            "infra-x",
            "bbs",
            6,
            "manual",
            "x",
            "full",
            Some("infrastructure"),
        ),
        shaped("side", "bbs", 7, "review", "side", "full", None),
        shaped("man-q", "bbs", 8, "manual", "q", "full", None),
    ] {
        store(&db, row).await;
    }

    let death = CadenceVerdict::Death {
        row: None,
        cause: "no machine".into(),
    };
    let covered = comparison(None, true).await;
    match &covered {
        Comparison::AnyExecutor { previous } => {
            assert_eq!(previous.id, "man-b");
            assert_eq!(previous.cadence, "manual");
        }
        other => panic!("expected the platform's nearest row, got {other:?}"),
    }
    assert_eq!(
        bracket_base(&death, &covered).map(|row| row.commit.as_str()),
        Some("b"),
        "merges up to and including B are covered"
    );
    let text = report(&death, &covered, &Bracket::default());
    assert!(
        text.contains(
            "Last complete row: cairn://p/cairn/check-observations/2, the manual row on `bbs`"
        ),
        "{text}"
    );

    match comparison(None, false).await {
        Comparison::AnyExecutor { previous } => assert_eq!(previous.id, "cad-a"),
        other => panic!("expected the cadence's own row, got {other:?}"),
    }

    store(
        &db,
        shaped("man-f", "fedora", 3, "manual", "q", "full", None),
    )
    .await;
    store(
        &db,
        shaped("cad-tip", "fedora", 10, "main", "tip", "full", None),
    )
    .await;
    let tip = load_row(&db, "cairn", "cad-tip", &names).await.unwrap();
    let compared = comparison(Some(tip.clone()), true).await;
    match &compared {
        Comparison::SameExecutor {
            previous,
            neighbour,
            ..
        } => {
            assert_eq!(previous.id, "man-f", "q is nearer the tip than A");
            assert_eq!(
                neighbour.as_deref().map(|row| row.id.as_str()),
                Some("man-b")
            );
        }
        other => panic!("expected a same-executor comparison, got {other:?}"),
    }
    assert_eq!(
        compared.coverage().map(|row| row.id.as_str()),
        Some("man-b")
    );
    let text = report(
        &CadenceVerdict::Complete(tip),
        &compared,
        &Bracket::default(),
    );
    assert!(
            text.contains("Compared with: cairn://p/cairn/check-observations/8, the previous manual row on `fedora`"),
            "{text}"
        );
}

#[tokio::test]
async fn a_tests_rate_on_main_reads_the_newest_rows_at_or_before_the_base() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let commits: Vec<String> = (0..12).map(|depth| format!("c{depth}")).collect();
    let red: &[(&str, &str)] = &[("a", "failed"), ("z", "passed")];
    let green: &[(&str, &str)] = &[("a", "passed"), ("z", "passed")];
    for (depth, commit) in commits.iter().enumerate() {
        let id = format!("row-{depth}");
        let tests = if [1, 4, 7, 10, 11].contains(&depth) {
            red
        } else {
            green
        };
        store(
            &db,
            Stored {
                id: &id,
                executor: "bbs",
                ran_at: 100 - depth as i64,
                cadence: "main",
                commit,
                selection: "full",
                failure_kind: None,
                tests,
            },
        )
        .await;
    }
    for (id, commit, selection) in [("after-base", "tip", "full"), ("narrow", "c2", "filtered")] {
        store(
            &db,
            Stored {
                id,
                executor: "bbs",
                ran_at: 200,
                cadence: "main",
                commit,
                selection,
                failure_kind: None,
                tests: red,
            },
        )
        .await;
    }
    let chain = MainChain::from_log(&format!("base\n{}\n", commits.join("\n")));

    let rates = rates_on_chain(
        &db,
        "p",
        "rust-tests",
        "linux",
        &[],
        &chain,
        &["a".to_string(), "never-ran".to_string()],
    )
    .await
    .unwrap();

    assert_eq!(rates.get("a"), Some(&TestRate { red: 3, ran: 10 }));
    assert_eq!(rates.get("never-ran"), None);
}

#[tokio::test]
async fn every_reader_answers_the_same_once_plain_passes_leave_the_rows() {
    type Answers = (
        Vec<(BTreeMap<String, TestOutcome>, usize, usize)>,
        Vec<(String, TestRate)>,
        Vec<(String, Vec<corroboration::Sighting>)>,
    );
    async fn answers(db: &LocalDb) -> Answers {
        let names = |executor: &str| format!("{executor}-host");
        let mut rows = Vec::new();
        for id in ["r1", "r2", "r3", "r3p"] {
            let row = load_row(db, "cairn", id, &names).await.unwrap();
            rows.push((row.tests.clone(), row.passed(), row.ran()));
        }
        let chain = MainChain::from_log("c3\nc2\nc1\n");
        let tests: Vec<String> = ["a", "b", "c", "d", "f", "never-ran"]
            .map(String::from)
            .to_vec();
        let mut rates: Vec<(String, TestRate)> =
            rates_on_chain(db, "p", "rust-tests", "linux", &[], &chain, &tests)
                .await
                .unwrap()
                .into_iter()
                .collect();
        rates.sort_by(|a, b| a.0.cmp(&b.0));
        let first = load_row(db, "cairn", "r1", &names).await.unwrap();
        let held = ["a", "b", "c", "d", "f"];
        let mut sightings: Vec<(String, Vec<corroboration::Sighting>)> = corroboration::sightings(
            db,
            "p",
            "cairn",
            "rust-tests",
            "linux",
            &[],
            (&first).into(),
            &held,
            &names,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|(test, mut seen)| {
            seen.sort_by(|a, b| a.reference.cmp(&b.reference));
            (test, seen)
        })
        .collect();
        sightings.sort_by(|a, b| a.0.cmp(&b.0));
        (rows, rates, sightings)
    }

    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    type Run<'a> = (&'a str, &'a str, &'a str, i64, &'a [(&'a str, &'a str)]);
    let runs: [Run; 4] = [
        (
            "r1",
            "bbs",
            "c1",
            10,
            &[
                ("a", "passed"),
                ("b", "failed"),
                ("c", "passed"),
                ("f", "passed"),
            ],
        ),
        (
            "r2",
            "fedora",
            "c2",
            20,
            &[
                ("a", "passed"),
                ("b", "passed"),
                ("c", "skipped"),
                ("f", "flaky"),
            ],
        ),
        (
            "r3",
            "bbs",
            "c3",
            30,
            &[
                ("a", "failed"),
                ("b", "passed"),
                ("c", "skipped"),
                ("d", "passed"),
                ("f", "passed"),
            ],
        ),
        (
            "r3p",
            "fedora",
            "c3",
            31,
            &[
                ("a", "passed"),
                ("b", "passed"),
                ("d", "failed"),
                ("f", "passed"),
            ],
        ),
    ];
    let mut script = String::new();
    for (id, executor, commit, ran_at, tests) in runs {
        let (exit_code, verdict) = if tests.iter().any(|(_, status)| *status == "failed") {
            (100, "failed")
        } else {
            (0, "passed")
        };
        script.push_str(&format!(
            "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, public_handle, selection)
                 VALUES('{id}','p','{commit}','t','rust-tests','i-{id}','env',{exit_code},
                        '{verdict}',1,0,1,1,{ran_at},5,'main:p','main','','{executor}','linux',
                        'h-{id}','full');"
        ));
        for (test, status) in tests {
            let (status, attempts, flaky, excerpt) = match *status {
                "failed" => ("failed", 1, 0, "'boom'"),
                "flaky" => ("passed", 2, 1, "NULL"),
                other => (other, 1, 0, "NULL"),
            };
            script.push_str(&format!(
                    "INSERT INTO check_test_results
                       (observation_id, test_id, status, duration_ms, attempt_count, flaky, failure_excerpt)
                     VALUES('{id}','{test}','{status}',12,{attempts},{flaky},{excerpt});"
                ));
        }
    }
    db.execute_script(script).await.unwrap();

    let before = answers(&db).await;
    assert_eq!(
        before.1,
        vec![
            ("a".to_string(), TestRate { red: 1, ran: 4 }),
            ("b".to_string(), TestRate { red: 1, ran: 4 }),
            ("c".to_string(), TestRate { red: 0, ran: 1 }),
            ("d".to_string(), TestRate { red: 1, ran: 2 }),
            ("f".to_string(), TestRate { red: 0, ran: 4 }),
        ],
        "the fixture reaches every reader"
    );

    use cairn_db::storage::retention::{run_rules, Eviction, EvictorBudget, EvictorState};
    let unbounded = EvictorBudget {
        pass_time: Duration::from_secs(600),
        pass_rows: usize::MAX,
        fold_at_log_bytes: u64::MAX,
        fold_work_target: None,
        folds_per_pass: 0,
        slow_write: Duration::MAX,
    };
    let report = run_rules(
        &db,
        0,
        unbounded,
        &mut EvictorState::default(),
        &[Eviction::PlainPassTestResults],
    )
    .await;
    assert!(report.rules[0].error.is_none(), "{report}");
    assert_eq!(report.rows(), 11, "every plain pass folded: {report}");
    let left = db
        .query_one(
            "SELECT COUNT(*) FROM check_test_results WHERE status = 'passed' AND flaky = 0",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(left, 0, "only the flaky pass stays a passed row");

    assert_eq!(answers(&db).await, before);
}

#[test]
fn the_bracket_walks_the_first_parent_chain_only() {
    let log = "t\tm2\tLanding three (#3)\nm2\tm1,side\tLanding two (#2)\nside\tbase\tA branch commit\nm1\tbase\tLanding one (#1)\n";
    let entries = parse_log(log);
    let (chain, reached) = first_parent_chain(&entries, "base", "t");
    assert!(reached);
    assert_eq!(
        chain
            .iter()
            .map(|entry| entry.commit.as_str())
            .collect::<Vec<_>>(),
        vec!["m1", "m2", "t"]
    );
    let (chain, reached) = first_parent_chain(&entries, "elsewhere", "t");
    assert!(
        !reached,
        "a walk that never meets the base reports truncation"
    );
    assert_eq!(chain.len(), 3);
}

#[test]
fn subjects_yield_their_pr_and_issue_numbers() {
    assert_eq!(subject_pr("No number here"), None);
    assert_eq!(subject_issue("notcairn/12 only", "cairn"), None);
    assert_eq!(
        subject_issue("CAIRN/12 shouted", "cairn"),
        Some("cairn://p/cairn/12".to_string())
    );
}

#[test]
fn a_panic_excerpt_signs_with_its_message_not_its_thread() {
    let excerpt = "thread 'mcp::tests::a' (1387401) panicked at os/x.rs:700:10:\ncalled `Result::unwrap()` on an `Err` value: UNIQUE\nnote: run with `RUST_BACKTRACE=1`";
    let other = "thread 'mcp::tests::b' (1387434) panicked at os/x.rs:700:10:\ncalled `Result::unwrap()` on an `Err` value: UNIQUE\n";
    assert_eq!(failure_signature(excerpt), failure_signature(other));
}

fn tsc_row(id: &str, commit: &str, ran_at_ms: i64, exit_code: i64) -> CadenceRow {
    let mut row = row(id, commit, ran_at_ms, &[]);
    row.exit_code = exit_code;
    row.verdict_passed = exit_code == 0;
    row.selection = Some("unknown".to_string());
    row
}

fn exit_report(verdict: &CadenceVerdict, comparison: &Comparison, bracket: &Bracket) -> String {
    render_report(&CadenceReport {
        counts: &[],
        check: "typecheck",
        platform: "linux",
        kind: LaneVerdict::Exit,
        commit: Some("bbbbbbbbbbbbbbbbbbbb"),
        verdict,
        comparison,
        bracket,
        now_ms: 10 * HOUR,
        rearmed: None,
    })
}

#[test]
fn an_exit_lanes_row_is_judged_by_its_exit_and_a_test_runners_is_not() {
    assert!(matches!(
        LaneVerdict::Exit.classify(tsc_row("g", "c", 0, 0)),
        CadenceVerdict::Complete(row) if row.verdict_passed
    ));
    assert!(matches!(
        LaneVerdict::Exit.classify(tsc_row("r", "c", 0, 2)),
        CadenceVerdict::Complete(row) if !row.verdict_passed
    ));

    let mut unmeasured = tsc_row("u", "c", 0, 0);
    unmeasured.complete = false;
    assert!(matches!(
        LaneVerdict::Exit.classify(unmeasured),
        CadenceVerdict::NoVerdict { .. }
    ));
    let mut nothing_selected = tsc_row("e", "c", 0, 0);
    nothing_selected.selection = Some("empty".to_string());
    assert!(matches!(
        LaneVerdict::Exit.classify(nothing_selected),
        CadenceVerdict::NoVerdict { .. }
    ));

    assert!(matches!(
        LaneVerdict::PerTest.classify(tsc_row("g", "c", 0, 0)),
        CadenceVerdict::NoVerdict { .. }
    ));

    let spawn_death = || {
        let mut row = tsc_row("spawn", "c", 0, -1);
        row.failure_kind = Some(CheckFailureKind::Infrastructure);
        row.output_tail = "Cairn could not start this check. This is a failure inside Cairn, not a result about your change: no verdict was recorded, and the check runs again the next time checks run.\nFailing step:\nSpawn: publish process event: the runner link is down; this callback cannot be answered".to_string();
        row
    };
    for lane in [LaneVerdict::Exit, LaneVerdict::PerTest] {
        let verdict = lane.classify(spawn_death());
        let CadenceVerdict::Death {
            row: Some(_),
            cause,
        } = &verdict
        else {
            panic!("{lane:?}: a stored infrastructure failure is a death: {verdict:?}");
        };
        assert!(
            cause.starts_with("infrastructure: ")
                && cause.contains("Spawn: publish process event: the runner link is down"),
            "{lane:?}: {cause}"
        );
    }
    let text = exit_report(
        &LaneVerdict::Exit.classify(spawn_death()),
        &same(&tsc_row("green", "aaaaaaaaaaaaaaaaaaaa", 0, 0)),
        &Bracket::default(),
    );
    assert!(
        text.starts_with("🚨 **MAIN CADENCE DID NOT COMPLETE"),
        "{text}"
    );
    assert!(text.contains("Cause class: **death**"), "{text}");
    assert!(!text.contains("newly red"), "{text}");
}

#[test]
fn a_newly_red_typecheck_names_its_error_and_the_merges_since_the_green() {
    let previous = tsc_row("green", "aaaaaaaaaaaaaaaaaaaa", 2 * HOUR, 0);
    let mut red = tsc_row("red", "bbbbbbbbbbbbbbbbbbbb", 3 * HOUR, 2);
    red.output_tail = "src/hooks/useBuildFabric.ts(749,7): error TS2322: Type '\"STRANDED\"' is not assignable to type 'BuildFabricDeviation'.\nFound 1 error.".to_string();
    let bracket = Bracket {
        merges: vec![BracketMerge {
            commit: "bbbbbbbbbbbbbbbbbbbb".into(),
            subject: "build fabric: strand detection (#4413)".into(),
            pr: Some(4413),
            issue: Some("cairn://p/cairn/5510".into()),
        }],
        ..Bracket::default()
    };
    let comparison = same(&previous);
    let verdict = LaneVerdict::Exit.classify(red);
    assert_eq!(
        observe(
            LaneVerdict::Exit,
            &verdict,
            &comparison,
            None,
            &Attempted::default()
        ),
        Observed::Row { moved: true }
    );
    let text = exit_report(&verdict, &comparison, &bracket);
    assert!(
            text.starts_with(
                "**Main cadence · typecheck · linux on `bbs` · `bbbbbbbbbbbb`: failed (exit 2) — newly red**"
            ),
            "{text}"
        );
    assert!(text.contains("- Verdict: failed (exit 2)"), "{text}");
    assert!(!text.contains("Totals"), "{text}");
    assert!(text.contains("error TS2322"), "{text}");
    assert!(
        text.contains("cairn://p/cairn/check-observations/green, the previous cadence row"),
        "{text}"
    );
    assert!(text.contains("#4413 · cairn://p/cairn/5510"), "{text}");
    assert!(!text.contains("MAIN CADENCE DID NOT COMPLETE"), "{text}");
}

#[test]
fn a_compile_killed_by_a_signal_is_a_death_and_a_compile_error_stays_a_no_verdict() {
    let verdict = classify_row(compile_row("killed", KILLED_RMCP_TAIL));
    let CadenceVerdict::Death {
        row: Some(row),
        cause,
    } = &verdict
    else {
        panic!("a killed compile is a death that keeps its row: {verdict:?}");
    };
    assert_eq!(row.id, "killed");
    assert!(
            cause.starts_with(
                "infrastructure: a compiler process in the lane was killed (SIGTERM) while compiling `rmcp`"
            ),
            "{cause}"
        );
    assert!(
        matches!(
            cancelled_by_restart(verdict.clone(), Some(HOUR as u64)),
            CadenceVerdict::Death { row: Some(_), .. }
        ),
        "a death that left a row is not re-read as the restart's"
    );

    let mut check = compile_row("check", KILLED_RMCP_TAIL);
    check.selection = Some("unknown".to_string());
    assert!(matches!(
        LaneVerdict::Exit.classify(check),
        CadenceVerdict::Death { row: Some(_), .. }
    ));

    let no_verdict = |tail: &str| {
        matches!(
            classify_row(compile_row("other", tail)),
            CadenceVerdict::NoVerdict { row: Some(_), .. }
        )
    };
    assert!(
        no_verdict(COMPILE_ERROR_TAIL),
        "a compile error is the tree's"
    );
    assert!(
        no_verdict(&format!("{COMPILE_ERROR_TAIL}\n{KILLED_RMCP_TAIL}")),
        "a diagnostic beside a killed compile is still the tree's"
    );
    let uncoded = "error: expected one of `,` or `}`, found `turn`\n   --> os/cairn-core/src/lib.rs:7:9\nerror: could not compile `cairn-core` (lib) due to 1 previous error";
    assert!(
        no_verdict(uncoded),
        "an uncoded diagnostic is the tree's too"
    );
    assert!(
        no_verdict(&format!("{uncoded}\n{DISK_FULL_TAIL}")),
        "a diagnostic beside a full disk is still the tree's"
    );
    assert!(
        no_verdict(&KILLED_RMCP_TAIL.replace(
            "signal: 15, SIGTERM: termination signal",
            "signal: 11, SIGSEGV: invalid memory reference"
        )),
        "a crash signal is the compiler's own outcome"
    );
    assert!(
            no_verdict(
                "error: test failed, to rerun pass `-p cairn-core --lib`\n\nCaused by:\n  process didn't exit successfully: `/target/debug/deps/cairn_core-0a1b` (signal: 9, SIGKILL: kill)"
            ),
            "a killed test binary is not a killed compile"
        );
    assert!(no_verdict(""), "a bare zero-test exit stays a no-verdict");
}

#[test]
fn a_compile_the_disk_refused_is_a_death_that_names_the_storage_error() {
    let verdict = classify_row(compile_row("disk", DISK_FULL_TAIL));
    let CadenceVerdict::Death {
        row: Some(_),
        cause,
    } = &verdict
    else {
        panic!("a full disk is a death that keeps its row: {verdict:?}");
    };
    assert!(
            cause.starts_with(
                "infrastructure: the host's storage failed (No space left on device) while compiling `cairn-core`"
            ),
            "{cause}"
        );

    let io = DISK_FULL_TAIL.replace("No space left on device", "Input/output error (os error 5)");
    assert!(matches!(
        classify_row(compile_row("io", &io)),
        CadenceVerdict::Death { cause, .. } if cause.contains("(Input/output error)")
    ));
}

#[test]
fn a_compile_whose_output_write_the_os_refused_is_a_death_that_names_the_refusal() {
    let verdict = classify_row(compile_row("denied", MIRROR_WRITE_DENIED_TAIL));
    let CadenceVerdict::Death {
        row: Some(_),
        cause,
    } = &verdict
    else {
        panic!("a refused output write is a death that keeps its row: {verdict:?}");
    };
    assert!(
            cause.starts_with(
                "infrastructure: the operating system refused the compiler's write of its build output (Operation not permitted) while compiling `cfg-if`"
            ),
            "{cause}"
        );
    assert!(matches!(
        classify_row(compile_row(
            "mixed",
            &format!("{COMPILE_ERROR_TAIL}\n{MIRROR_WRITE_DENIED_TAIL}")
        )),
        CadenceVerdict::NoVerdict { row: Some(_), .. }
    ));
}

#[test]
fn an_exit_lane_row_moved_unless_a_green_follows_a_green() {
    let green = || tsc_row("g", "c", HOUR, 0);
    let red = || tsc_row("r", "c", HOUR, 2);
    let exit =
        |row: &CadenceRow, comparison: &Comparison| row_moved(LaneVerdict::Exit, row, comparison);
    assert!(!exit(&green(), &same(&green())), "still green");
    assert!(
        !exit(&green(), &Comparison::OtherExecutor { previous: green() }),
        "still green across hosts"
    );
    assert!(exit(&green(), &same(&red())), "newly green");
    assert!(
        exit(&red(), &same(&red())),
        "still red: nothing an exit row stores tells one failure from another"
    );
    assert!(exit(&green(), &Comparison::Baseline), "baseline");
    let mut later = green();
    later.ran_at_ms += SILENCE_BOUND_MS + MINUTE;
    assert!(
        !exit(&later, &same(&green())),
        "a green ending a silence is not news"
    );
    assert!(
        exit(&later, &same(&red())),
        "after a red it is newly green, however late"
    );
}

fn hold(attempt: &str, retired: &str) -> CadenceVerdict {
    CadenceVerdict::Death {
            row: None,
            cause: format!(
                "infrastructure: ExecutorUnavailable: purpose main-cadence:00ace0d0:rust-tests:linux {PURPOSE_OWES_DEATH} after 120s; refusing to dispatch a second answer to one question. Outstanding: request 7ceec5e8 attempt {attempt}, retired {retired} ago while running, on fedora (connection generation 4); displaced by newer; awaiting its terminal outcome; settles when fedora reports it ended"
            ),
        }
}

fn inputs(hash: &str, suppressed: bool) -> Attempted {
    Attempted {
        inputs: Some(hash.into()),
        suppressed,
        ..Default::default()
    }
}

const MINUTE: i64 = 60 * 1000;

#[test]
fn an_unchanged_hold_wakes_once_and_a_changed_one_or_a_row_wakes_again() {
    let lane = linux_lane();
    let mut slots = CadenceSlots::default();
    let mut wake = |verdict: &CadenceVerdict, tip: &str, attempted: &Attempted, at: i64| {
        let observed = observe(
            LaneVerdict::PerTest,
            verdict,
            &Comparison::Baseline,
            Some(tip),
            attempted,
        );
        slots.wake("p", &lane, observed, at)
    };
    assert_eq!(
        wake(&hold("20e7c41c", "3m"), "t1", &inputs("i1", false), 0),
        Wake::Announce,
        "the first notice of a hold is unchanged"
    );
    assert_eq!(
        wake(
            &hold("20e7c41c", "12m"),
            "t1",
            &inputs("i1", false),
            12 * MINUTE
        ),
        Wake::Quiet
    );
    assert_eq!(
        wake(
            &hold("20e7c41c", "28m"),
            "t2",
            &inputs("i2", false),
            28 * MINUTE
        ),
        Wake::Quiet,
        "a new tip under the same hold folds into the eventual row's bracket"
    );
    assert_eq!(
        wake(
            &hold("20e7c41c", "1h 5m"),
            "t2",
            &inputs("i2", false),
            65 * MINUTE
        ),
        Wake::StillHeld { since_ms: 0 },
        "a standing hold re-announces once per bound"
    );
    assert_eq!(
        wake(
            &hold("20e7c41c", "1h 10m"),
            "t2",
            &inputs("i2", false),
            70 * MINUTE
        ),
        Wake::Quiet
    );
    assert_eq!(
        wake(
            &hold("750f243f", "1m"),
            "t2",
            &inputs("i2", false),
            71 * MINUTE
        ),
        Wake::Announce,
        "another attempt is another hold"
    );

    let green = row("g", "t3", 80 * MINUTE, &[("a", TestOutcome::Passed)]);
    let mut then = green.clone();
    then.ran_at_ms -= MINUTE;
    let row_wake = |slots: &mut CadenceSlots, comparison: &Comparison| {
        let observed = observe(
            LaneVerdict::PerTest,
            &CadenceVerdict::Complete(green.clone()),
            comparison,
            Some("t3"),
            &inputs("i3", false),
        );
        slots.wake("p", &lane, observed, 80 * MINUTE)
    };
    assert_eq!(
        row_wake(&mut slots, &same(&then)),
        Wake::Announce,
        "the first row after a hold ends it, however quiet"
    );
    assert_eq!(row_wake(&mut slots, &same(&then)), Wake::Quiet);
}

#[test]
fn an_unchanged_suppression_or_refusal_wakes_no_one() {
    let lane = linux_lane();
    let mut slots = CadenceSlots::default();
    let mut wake = |cause: &str, attempted: &Attempted, at: i64| {
        let verdict = CadenceVerdict::Death {
            row: None,
            cause: cause.into(),
        };
        let observed = observe(
            LaneVerdict::PerTest,
            &verdict,
            &Comparison::Baseline,
            Some("8befeb6d"),
            attempted,
        );
        slots.wake("p", &lane, observed, at)
    };
    let suppressed = "suppressed: stopped after 3 infrastructure failures: bgsrv-ub (cpu was measured 573485ms ago), fedora (cpu was measured 143851ms ago)";
    assert_eq!(wake(suppressed, &inputs("i1", true), 0), Wake::Announce);
    assert_eq!(
        wake(suppressed, &inputs("i1", true), 3 * HOUR + 19 * MINUTE),
        Wake::Quiet,
        "a suppression re-reports only when it lifts or its inputs change"
    );
    assert_eq!(
        wake(suppressed, &inputs("i2", true), 3 * HOUR + 20 * MINUTE),
        Wake::Announce,
        "new inputs"
    );

    let refused = |ms: &str| {
        format!(
            "NoMatchingExecutor: no linux executor can run it: fedora (cpu was measured {ms} ago)"
        )
    };
    assert_eq!(
        wake(&refused("808815ms"), &inputs("i3", false), 4 * HOUR),
        Wake::Announce
    );
    assert_eq!(
        wake(&refused("809445ms"), &inputs("i3", false), 4 * HOUR + 1),
        Wake::Quiet,
        "only the staleness counter moved"
    );
    assert_eq!(
        wake(&refused("809445ms"), &inputs("i4", false), 4 * HOUR + 2),
        Wake::Announce,
        "the same refusal of other inputs is another question"
    );
}

#[test]
fn a_row_identical_to_its_predecessor_wakes_no_one_and_a_change_wakes() {
    let lane = linux_lane();
    let mut slots = CadenceSlots::default();
    let mut wake = |current: &CadenceRow, comparison: &Comparison| {
        let observed = observe(
            LaneVerdict::PerTest,
            &CadenceVerdict::Complete(current.clone()),
            comparison,
            Some(&current.commit),
            &inputs("i", false),
        );
        slots.wake("p", &lane, observed, current.ran_at_ms)
    };
    let green = [("a", TestOutcome::Passed), ("b", TestOutcome::Passed)];
    let b_red = [("a", TestOutcome::Passed), ("b", failed("boom"))];
    let b_skipped = [("a", TestOutcome::Passed), ("b", TestOutcome::Skipped)];
    let r1 = row("r1", "c1", 0, &green);
    let r2 = row("r2", "c2", 5 * MINUTE, &green);
    let r3 = row("r3", "c3", 10 * MINUTE, &b_red);
    let r4 = row("r4", "c4", 15 * MINUTE, &b_red);
    let r5 = row("r5", "c5", 20 * MINUTE, &b_skipped);
    assert_eq!(wake(&r1, &Comparison::Baseline), Wake::Announce, "baseline");
    assert_eq!(wake(&r2, &same(&r1)), Wake::Quiet, "identical green");
    assert_eq!(wake(&r3, &same(&r2)), Wake::Announce, "one newly red");
    assert_eq!(
        wake(&r4, &same(&r3)),
        Wake::Quiet,
        "an unchanged still-red set wakes no one"
    );
    assert_eq!(
        wake(&r5, &same(&r4)),
        Wake::Announce,
        "a red test now skipped changes the still-red set"
    );
    let r5b = row("r5b", "c5", 21 * MINUTE, &b_skipped);
    assert_eq!(
        wake(&r5b, &same(&r2)),
        Wake::Announce,
        "a passing test now skipped stopped covering anything, as a removed one did"
    );
    let mut renamed = row("r6", "c6", 25 * MINUTE, &[("a", TestOutcome::Passed)]);
    assert_eq!(wake(&renamed, &same(&r2)), Wake::Announce, "a removed test");
    renamed.tests.insert("c".into(), failed("new"));
    assert_eq!(
        wake(
            &renamed,
            &same(&row("r0", "c0", 24 * MINUTE, &[("a", TestOutcome::Passed)]))
        ),
        Wake::Announce,
        "a first-observed red"
    );
}

#[test]
fn ending_a_silence_is_not_news_while_a_first_row_or_a_move_is() {
    let green = [("a", TestOutcome::Passed)];
    let before = row("r1", "c1", 0, &green);
    let moved = |current: &CadenceRow, comparison: &Comparison| {
        row_moved(LaneVerdict::PerTest, current, comparison)
    };
    let late = 61 * MINUTE;
    assert!(
        !moved(&row("r2", "c2", late, &green), &same(&before)),
        "a silence ended and nothing moved"
    );
    assert!(
        moved(
            &row("r2", "c2", late, &[("a", failed("boom"))]),
            &same(&before)
        ),
        "a test turned red"
    );
    assert!(
        moved(
            &on("fedora", row("r2", "c2", MINUTE, &green)),
            &Comparison::OtherExecutor {
                previous: before.clone()
            }
        ),
        "the first row on a host"
    );
    assert!(
        moved(&row("r2", "c2", late, &green), &Comparison::Baseline),
        "a baseline"
    );
    let renamed = row("r3", "c3", MINUTE, &[("b", TestOutcome::Passed)]);
    let movement = row_movement(LaneVerdict::PerTest, &renamed, &same(&before));
    assert_eq!(
        movement.tests,
        [
            (bouts::Fact::Removed, "a".to_string()),
            (bouts::Fact::FirstGreen, "b".to_string())
        ]
    );
    assert!(movement.moved());

    let lane = linux_lane();
    let mut slots = CadenceSlots::default();
    let mut wake = |moved: bool| slots.wake("p", &lane, Observed::Row { moved }, late);
    assert_eq!(wake(false), Wake::Quiet);
    assert_eq!(wake(true), Wake::Announce);
}

#[test]
fn a_bout_superseded_mid_way_is_told_once_with_both_tips_merges() {
    let mut slots = CadenceSlots::default();
    let (linux, macos) = (linux_lane(), macos_lane());
    let (t1, t2) = (tip("p", "1111111111111111"), tip("p", "2222222222222222"));
    let at = |lane: &CadenceLane, host: &str, tip: &Tip, merges: &[&str]| bouts::BoutRow {
        lane: lane.key(),
        host: Some(host.to_string()),
        commit: Some(tip.commit.clone()),
        observation: Some(format!(
            "cairn://p/cairn/check-observations/{host}-{}",
            short_commit(&tip.commit)
        )),
        merges: merges
            .iter()
            .map(|commit| BracketMerge {
                commit: commit.to_string(),
                subject: format!("merge {commit}"),
                pr: None,
                issue: None,
            })
            .collect(),
        outcome: bouts::Outcome::Row {
            green: true,
            movement: bouts::Movement::default(),
            recovered: false,
        },
        notes: Vec::new(),
        announced: false,
    };
    assert!(slots.offer(&linux, &t1, Trigger::Merge, 0));
    assert!(slots.offer(&macos, &t1, Trigger::Merge, 0));
    slots
        .bouts
        .record("p", "testing", at(&linux, "bbs", &t1, &["m1"]), MINUTE);
    assert!(!slots.offer(&linux, &t2, Trigger::Merge, 2 * MINUTE));
    assert!(!slots.offer(&macos, &t2, Trigger::Merge, 2 * MINUTE));
    assert!(slots.lane_finished("p", &linux, 3 * MINUTE).is_some());
    slots
        .bouts
        .record("p", "testing", at(&linux, "bbs", &t2, &["m2"]), 4 * MINUTE);
    assert!(slots.lane_finished("p", &linux, 4 * MINUTE).is_none());
    assert!(slots.due_bouts("p", 4 * MINUTE).is_empty(), "macos runs");
    slots
        .bouts
        .record("p", "testing", at(&macos, "sp2", &t1, &["m1"]), 20 * MINUTE);
    assert!(slots.lane_finished("p", &macos, 20 * MINUTE).is_some());
    assert!(
        slots.due_bouts("p", 20 * MINUTE).is_empty(),
        "macos runs t2"
    );
    slots
        .bouts
        .record("p", "testing", at(&macos, "sp2", &t2, &["m2"]), 40 * MINUTE);
    assert!(slots.lane_finished("p", &macos, 40 * MINUTE).is_none());
    let told = slots.due_bouts("p", 40 * MINUTE);
    assert_eq!(told.len(), 1, "{told:#?}");
    let content = &told[0].content;
    assert!(
            content.starts_with(
                "**Main cadence · bout at `222222222222`** (rolled up from `111111111111`) — 2 lanes on 2 hosts: nothing changed."
            ),
            "{content}"
        );
    assert!(content.contains("**Merges (2)**"), "{content}");
    assert_eq!(content.matches("merge m1").count(), 1, "{content}");
    assert_eq!(content.matches("merge m2").count(), 1, "{content}");
    assert!(slots.due_bouts("p", 41 * MINUTE).is_empty());
}

#[tokio::test]
async fn an_exit_lane_compares_with_whole_command_rows_of_its_own_check() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let names = |executor: &str| executor.to_string();
    let insert = |id: &str, check: &str, ran_at: i64, cadence: &str, selection: &str| {
        let reusable = i64::from(id == "main-green");
        let schema = cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION;
        let provenance = match id {
            "main-green" => "'workspace','p','prior-store',NULL",
            "manual-green" => "'in_tree',NULL,NULL,'code'",
            _ => "NULL,NULL,NULL,NULL",
        };
        format!(
                "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, public_handle,
                    selection, deferred_count,config_source,config_project_id,config_store_sha,defined_by_commit_sha)
                 VALUES('{id}','p','c-{id}','t','{check}','i-{id}','env',0,'passed',1,{reusable},
                        1,{schema},{ran_at},5,'main:p','{cadence}','','bbs','linux','h-{id}',
                        '{selection}',0,{provenance});"
            )
    };
    let script = [
        insert("main-green", "typecheck", 1, "main", "unknown"),
        insert("manual-green", "typecheck", 2, "manual", "unknown"),
        insert("review-green", "typecheck", 3, "review", "unknown"),
        insert("empty", "typecheck", 4, "main", "empty"),
        insert("other-check", "typecheck-ui", 5, "main", "unknown"),
        insert("partial", "typecheck", 6, "review", "partial"),
    ]
    .concat();
    db.execute_script(script).await.unwrap();

    let chain = MainChain::from_log(
        "c-partial\nc-other-check\nc-empty\nc-review-green\nc-manual-green\nc-main-green\n",
    );
    let newest = latest_complete_row(
        &db,
        "p",
        "cairn",
        &typecheck_lane(),
        RowFilter {
            main_chain: Some(&chain),
            ..RowFilter::default()
        },
        &names,
    )
    .await
    .unwrap()
    .expect("a whole-command row on main qualifies");
    assert_eq!(newest.id, "manual-green");
    let workspace = latest_complete_row(
        &db,
        "p",
        "cairn",
        &typecheck_lane(),
        RowFilter {
            main_chain: Some(&chain),
            workspace_project: Some("p"),
            ..RowFilter::default()
        },
        &names,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(workspace.id, "main-green");
    assert!(latest_complete_row(
        &db,
        "p",
        "cairn",
        &typecheck_lane(),
        RowFilter {
            main_chain: Some(&chain),
            workspace_project: Some("other-project"),
            ..RowFilter::default()
        },
        &names,
    )
    .await
    .unwrap()
    .is_none());

    let accepted = vec!["review-green".to_string(), "partial".to_string()];
    let shared = latest_complete_row(
        &db,
        "p",
        "cairn",
        &typecheck_lane(),
        RowFilter {
            main_chain: Some(&chain),
            adopted_observations: Some(&accepted),
            ..RowFilter::default()
        },
        &names,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(shared.id, "review-green");
    assert_eq!(
        shared.cadence, "review",
        "the original producer is never relabelled"
    );

    let unchained = latest_complete_row(
        &db,
        "p",
        "cairn",
        &typecheck_lane(),
        RowFilter::default(),
        &names,
    )
    .await
    .unwrap()
    .expect("the cadence's own row qualifies");
    assert_eq!(unchained.id, "main-green");

    let accepted_partial = vec!["partial".to_string()];
    let partial = latest_complete_row(
        &db,
        "p",
        "cairn",
        &typecheck_lane(),
        RowFilter {
            main_chain: Some(&chain),
            adopted_observations: Some(&accepted_partial),
            ..RowFilter::default()
        },
        &names,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(partial.id, "manual-green");

    let mut as_tests = typecheck_lane();
    as_tests.verdict = LaneVerdict::PerTest;
    assert!(latest_complete_row(
        &db,
        "p",
        "cairn",
        &as_tests,
        RowFilter {
            main_chain: Some(&chain),
            ..RowFilter::default()
        },
        &names
    )
    .await
    .unwrap()
    .is_none());
}

#[test]
fn a_failed_lookup_is_unknown_history_never_absent_history() {
    let broken =
        || Err::<Option<CadenceRow>, _>("database is locked\nat statement SELECT".to_string());
    let previous = on("sp2", all_passed("prev", HOUR));
    let elsewhere = on("sp1", all_passed("sp1", HOUR + 500));
    let current = on("sp2", all_passed("cur", HOUR + 1_000));
    let complete = CadenceVerdict::Complete(current.clone());

    let compared = resolve_comparison(
        Some("sp2"),
        Ok(Some(previous.clone())),
        Ok(Some(elsewhere.clone())),
        broken(),
        None,
    );
    match &compared {
        Comparison::SameExecutor {
            previous: kept,
            neighbour,
            peer,
            unread,
        } => {
            assert_eq!(kept.id, "prev", "the predecessor stands");
            assert_eq!(neighbour.as_deref().map(|row| row.id.as_str()), Some("sp1"));
            assert!(peer.is_none());
            assert!(
                unread.peer.is_some() && unread.neighbour.is_none(),
                "{unread:?}"
            );
        }
        other => panic!("expected the same-host comparison kept, got {other:?}"),
    }
    assert!(!row_moved(LaneVerdict::PerTest, &current, &compared));

    let compared = resolve_comparison(
        Some("sp2"),
        Ok(Some(previous.clone())),
        broken(),
        Ok(None),
        None,
    );
    let death = CadenceVerdict::Death {
        row: Some(current.clone()),
        cause: "stopped making progress".into(),
    };
    assert!(compared.coverage().is_none());
    assert!(bracket_base(&death, &compared).is_none());

    let compared = resolve_comparison(
        Some("sp2"),
        broken(),
        Ok(Some(elsewhere.clone())),
        Ok(None),
        None,
    );
    assert!(
        matches!(&compared, Comparison::Unavailable { known: Some(known), .. } if known.id == "sp1"),
        "{compared:?}"
    );
    assert!(bracket_base(&complete, &compared).is_none());
    assert!(row_moved(LaneVerdict::PerTest, &current, &compared));

    let compared = resolve_comparison(Some("sp2"), Ok(None), broken(), Ok(None), None);
    assert!(
        matches!(&compared, Comparison::Unavailable { known: None, .. }),
        "{compared:?}"
    );

    let compared = resolve_comparison(Some("sp2"), Ok(None), Ok(None), Ok(None), None);
    assert!(matches!(compared, Comparison::Baseline), "{compared:?}");
    let compared = resolve_comparison(
        Some("sp2"),
        Ok(None),
        Ok(Some(elsewhere.clone())),
        broken(),
        None,
    );
    assert!(
        matches!(&compared, Comparison::OtherExecutor { previous } if previous.id == "sp1"),
        "{compared:?}"
    );
}

#[tokio::test]
async fn an_unreadable_candidate_leaves_history_unknown_and_keeps_the_predecessor() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let lane = linux_lane();
    let names = |executor: &str| executor.to_string();
    let passed: &[(&str, &str)] = &[("a", "passed")];
    let main_row = |id, executor, ran_at, commit| Stored {
        id,
        executor,
        ran_at,
        cadence: "main",
        commit,
        selection: "full",
        failure_kind: None,
        tests: passed,
    };
    store(&db, main_row("prev", "sp2", 1, "c-prev")).await;
    store(&db, main_row("peer", "sp1", 2, "c-cur")).await;
    store(&db, main_row("cur", "sp2", 3, "c-cur")).await;
    let current = load_row(&db, "cairn", "cur", &names).await.unwrap();
    let compare = || comparison_for(&db, "p", "cairn", &lane, Some(&current), None, &names);
    let unreadable = |id: &str| {
        format!(
            "INSERT INTO check_test_results (observation_id, test_id, status)
                 VALUES('{id}', X'00', 'passed');"
        )
    };

    match compare().await {
        Comparison::SameExecutor { previous, peer, .. } => {
            assert_eq!(previous.id, "prev");
            assert_eq!(peer.as_deref().map(|row| row.id.as_str()), Some("peer"));
        }
        other => panic!("expected a same-executor comparison, got {other:?}"),
    }

    db.execute_script(unreadable("peer")).await.unwrap();
    let compared = compare().await;
    match &compared {
        Comparison::SameExecutor {
            previous, unread, ..
        } => {
            assert_eq!(previous.id, "prev");
            assert!(
                unread
                    .neighbour
                    .as_deref()
                    .is_some_and(|cause| cause.contains("candidate peer could not be read")),
                "{unread:?}"
            );
            assert!(unread.peer.is_some(), "{unread:?}");
        }
        other => panic!("expected the predecessor kept, got {other:?}"),
    }

    db.execute_script(unreadable("prev")).await.unwrap();
    let compared = compare().await;
    assert!(
        matches!(&compared, Comparison::Unavailable { known: None, cause } if cause.contains("candidate prev could not be read")),
        "{compared:?}"
    );
}

#[tokio::test]
async fn main_rows_behind_a_window_of_agent_write_rows_still_answer() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let lane = linux_lane();
    let names = |executor: &str| executor.to_string();
    let chain = MainChain::from_log(
        "tip\nm1\nm2\ne07\nm4\nm5\nm6\n5c7\nm8\nm9\nm10\nm11\nbaf\nm13\nm14\nold\n",
    );
    let passed: &[(&str, &str)] = &[("a", "passed")];
    let at = |id, executor, ran_at, cadence, commit| Stored {
        id,
        executor,
        ran_at,
        cadence,
        commit,
        selection: "full",
        failure_kind: None,
        tests: passed,
    };
    let tip_row = |executor: &str| {
        on(
            executor,
            row("cur", "tip", 10_000, &[("a", TestOutcome::Passed)]),
        )
    };
    let compare = |current: CadenceRow| {
        let (db, lane, chain) = (&db, &lane, &chain);
        async move { comparison_for(db, "p", "cairn", lane, Some(&current), Some(chain), &names).await }
    };

    assert!(matches!(
        compare(tip_row("sp2")).await,
        Comparison::Baseline
    ));

    for row in [
        at("sp2-old", "sp2", 100, "main", "old"),
        at("cf8", "sp1", 200, "main", "baf"),
        at("83e", "bbs", 300, "main", "5c7"),
        at("f26", "sp1", 400, "main", "e07"),
    ] {
        store(&db, row).await;
    }
    for n in 0..CANDIDATE_SCAN + 6 {
        let (id, commit) = (format!("w{n}"), format!("agent-{n}"));
        let executor = if n % 2 == 0 { "sp1" } else { "sp2" };
        store(
            &db,
            Stored {
                id: &id,
                executor,
                ran_at: 1_000 + n,
                cadence: "write",
                commit: &commit,
                selection: "full",
                failure_kind: None,
                tests: passed,
            },
        )
        .await;
    }

    let current = tip_row("sp2");
    let compared = compare(current.clone()).await;
    match &compared {
        Comparison::SameExecutor {
            previous,
            neighbour,
            unread,
            ..
        } => {
            assert_eq!(previous.id, "sp2-old");
            assert_eq!(
                neighbour.as_deref().map(|row| row.id.as_str()),
                Some("f26"),
                "three landings back is the nearest other host's tree"
            );
            assert!(!unread.any(), "{unread:?}");
        }
        other => panic!("expected sp2's own earlier row, got {other:?}"),
    }
    let text = report(
        &CadenceVerdict::Complete(current),
        &compared,
        &Bracket::default(),
    );
    assert!(
        text.contains("Compared with: cairn://p/cairn/check-observations/1"),
        "{text}"
    );
    assert!(!text.contains("No earlier complete"), "{text}");

    match compare(tip_row("sp3")).await {
        Comparison::OtherExecutor { previous } => assert_eq!(previous.id, "f26"),
        other => panic!("expected a cross-host comparison, got {other:?}"),
    }
}

#[tokio::test]
async fn a_full_window_without_a_complete_row_is_not_absence() {
    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let lane = linux_lane();
    let names = |executor: &str| executor.to_string();
    insert_observation(&db, "good", "bbs", 1, "main", &[("a", "passed")]).await;
    for n in 0..CANDIDATE_SCAN {
        insert_observation(&db, &format!("z{n}"), "bbs", 2 + n, "main", &[]).await;
    }
    latest_complete_row(&db, "p", "cairn", &lane, RowFilter::default(), &names)
        .await
        .unwrap_err();

    let compared = comparison_for(&db, "p", "cairn", &lane, None, None, &names).await;
    assert!(
        matches!(compared, Comparison::Unavailable { .. }),
        "{compared:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn candidate_lookups_wait_for_the_read_gate() {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(cadence_db(&temp).await);
    insert_observation(&db, "good", "bbs", 1, "main", &[("a", "passed")]).await;
    let held = CANDIDATE_READS
        .acquire_many(CANDIDATE_READ_CONCURRENCY as u32)
        .await
        .unwrap();
    let lookups: Vec<_> = (0..6 * CANDIDATE_READ_CONCURRENCY)
        .map(|_| {
            let db = db.clone();
            cairn_common::task::spawn(async move {
                let names = |executor: &str| executor.to_string();
                latest_complete_row(
                    &db,
                    "p",
                    "cairn",
                    &linux_lane(),
                    RowFilter::default(),
                    &names,
                )
                .await
            })
        })
        .collect();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(
        lookups.iter().all(|lookup| !lookup.is_finished()),
        "a lookup read without a permit"
    );
    drop(held);
    for lookup in lookups {
        let row = lookup.await.unwrap().unwrap().expect("the main row");
        assert_eq!(row.id, "good");
    }
}

#[tokio::test]
async fn candidate_reads_seek_the_lane() {
    use cairn_db::storage::query_plan;
    use cairn_db::turso::Value as SqlValue;

    let temp = tempfile::tempdir().unwrap();
    let db = cadence_db(&temp).await;
    let chain = MainChain::from_log("c1\nc2\n");
    let filters = [
        ("default", RowFilter::default()),
        (
            "input",
            RowFilter {
                input_hash: Some("i"),
                ..RowFilter::default()
            },
        ),
        (
            "base chain",
            RowFilter {
                main_chain: Some(&chain),
                chain_only: true,
                ..RowFilter::default()
            },
        ),
    ];
    for lane in [linux_lane(), typecheck_lane()] {
        for (label, filter) in &filters {
            let query = CandidateRead::new("p", &lane, filter);
            let mut on_commit = query.params.clone();
            on_commit.push(SqlValue::Text("c1".into()));
            for (seek, sql, params) in [
                    (
                        "idx_check_observations_main_candidates (project_id=? AND check_name=? AND verdict_platform=? AND cadence=?)",
                        query.main_sql(),
                        query.params.clone(),
                    ),
                    (
                        "idx_check_observations_commit_candidates (project_id=? AND check_name=? AND verdict_platform=? AND commit_sha=?)",
                        query.on_commit_sql(),
                        on_commit,
                    ),
                ] {
                    let plan = query_plan(&db, &sql, params).await;
                    let at = format!("{} {label}", lane.check);
                    assert!(
                        plan.contains(&format!(
                            "SEARCH check_result_observations USING INDEX {seek}"
                        )),
                        "{at}:\n{plan}"
                    );
                    assert!(!plan.contains("TEMP B-TREE"), "{at}:\n{plan}");
                    assert!(!plan.contains("SORTER"), "{at}:\n{plan}");
                }
        }
    }
}

#[test]
fn the_overview_keeps_each_declared_lanes_last_report() {
    let mut slots = CadenceSlots::default();
    let outcome = |check: &str, summary: &str, tip: &str, row_commit: &str| LaneOutcome {
        check: check.into(),
        platform: "linux".into(),
        tip: Some(tip.into()),
        summary: summary.into(),
        row: Some((
            format!("cairn://p/cairn/check-observations/{check}"),
            row_commit.into(),
        )),
        at_unix_ms: HOUR,
    };
    slots.settled("p", outcome("typecheck", "failed (exit 2)", "t1", "t1"));
    slots.settled("p", outcome("rust-tests", "78 failed", "t1", "t1"));
    slots.settled("p", outcome("typecheck", "passed", "t2", "t1"));
    slots.settled("q", outcome("typecheck", "passed", "t9", "t9"));

    let listed = slots.outcomes("p");
    assert_eq!(
        listed
            .iter()
            .map(|outcome| (outcome.check.as_str(), outcome.summary.as_str()))
            .collect::<Vec<_>>(),
        vec![("rust-tests", "78 failed"), ("typecheck", "passed")],
        "one line per lane, its latest report, in lane order"
    );

    slots.forget_undeclared_outcomes("p", &[linux_lane()]);
    assert_eq!(
        slots.outcomes("p").len(),
        1,
        "typecheck is no longer declared"
    );
    assert_eq!(slots.outcomes("q").len(), 1, "projects are independent");
}

#[tokio::test]
async fn the_boot_re_arm_attests_the_current_tip_and_an_older_pass_keeps_its_slot() {
    const CANCELLED: &str = "747e49da00000000";
    const CURRENT: &str = "5734fd2c00000000";
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("cadence.db"))
        .await
        .unwrap();
    let lane = macos_lane();
    record_interruption(&db, "p", &restart_cancel(CANCELLED, 3 * HOUR))
        .await
        .unwrap();

    let slots = std::sync::Mutex::new(CadenceSlots::default());
    for (project_id, interruption) in take_interruptions(&db).await.unwrap() {
        slots.lock().unwrap().interrupted(&project_id, interruption);
    }
    let resolves = || async { Ok::<_, String>(CURRENT.to_string()) };
    assert_eq!(
        pass_head(&slots, "p", "main", true, resolves).await,
        Ok(Some(CURRENT.to_string())),
        "the boot pass resolves the default head; the citation plays no part"
    );
    let mut slots = slots.into_inner().unwrap();
    assert!(slots.offer(&lane, &tip("p", CURRENT), Trigger::Startup, 4 * HOUR));
    let armed = slots.in_flight("p").unwrap();
    assert_eq!(armed.lanes[0].commit, CURRENT, "the re-arm attests the tip");
    assert_eq!(armed.rearming[0].commit, CANCELLED, "and cites the cancel");
    slots.take_interruption("p", &lane).unwrap();
    assert_eq!(slots.lane_finished("p", &lane, 6 * HOUR), None);

    assert!(slots.offer(&lane, &tip("p", CANCELLED), Trigger::Merge, 7 * HOUR));
    assert!(!slots.offer(&lane, &tip("p", CURRENT), Trigger::Merge, 8 * HOUR));
    let running = slots.in_flight("p").unwrap();
    assert_eq!(running.lanes[0].commit, CANCELLED);
    assert!(running.lanes[0].queued);
    assert_eq!(
        slots.lane_finished("p", &lane, 9 * HOUR),
        Some((Reason::from(Trigger::Merge), tip("p", CURRENT)))
    );
}

fn restart_cancel(commit: &str, stopped_at_unix_ms: i64) -> Interruption {
    Interruption {
        check: "rust-tests".into(),
        platform: "macos".into(),
        commit: commit.into(),
        stopped_at_unix_ms,
        executor_id: Some(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into()),
        cancelled_by: None,
    }
}

async fn arch_pass(db: &LocalDb, id: &str, arch: Option<&str>, ran_at: i64) {
    let arch = arch.map_or("NULL".to_string(), |arch| format!("'{arch}'"));
    db.execute_script(format!(
        "INSERT INTO check_result_observations
           (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
            exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
            duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,verdict_arch,
            public_handle,selection)
         VALUES('{id}','p','previous','tree','rust-tests','inputs','env',
                0,'passed',1,0,1,1,{ran_at},5,'main:p','main','','host','linux',{arch},
                'h-{id}','full');
         INSERT INTO check_test_results(observation_id,test_id,status)
         VALUES('{id}','a','passed');"
    ))
    .await
    .unwrap();
}

#[test]
fn a_cadence_lane_keeps_its_os_key_and_carries_what_its_verdict_counts() {
    let check: CheckCommand = serde_yaml::from_str(
        "command: x\nverdictPlatforms: [linux/x86_64]\nmainCadence: {platforms: [linux], notify: testing}\n",
    )
    .unwrap();
    let lanes = cadence_lanes(&HashMap::from([("uri-wasm".to_string(), check)]));
    assert_eq!(lanes[0].key(), ("uri-wasm".into(), "linux".into()));
    assert_eq!(lanes[0].counts, ["linux/x86_64"]);
}

#[tokio::test]
async fn another_architectures_pass_neither_cools_nor_covers_a_qualified_lane() {
    let root = tempfile::tempdir().unwrap();
    let db = cadence_db(&root).await;
    let any = linux_lane();
    let qualified = CadenceLane {
        counts: vec!["linux/x86_64".into()],
        ..linux_lane()
    };
    let tip = tip("p", "tip");
    let context = tip.context(Trigger::Heartbeat);
    let chain = MainChain::from_log("tip\nprevious\n");
    let names = |executor: &str| executor.to_string();
    let answered = |lane: CadenceLane| {
        let (db, context, chain, names) = (&db, &context, &chain, &names);
        async move {
            let cooling = lane_cooling_down(db, context, &lane, chain, 100, 100)
                .await
                .unwrap()
                .is_some();
            let filter = RowFilter {
                input_hash: Some("inputs"),
                main_chain: Some(chain),
                ..RowFilter::default()
            };
            let covering = latest_complete_row(db, "p", "cairn", &lane, filter, names)
                .await
                .unwrap()
                .map(|row| row.id);
            (cooling, covering)
        }
    };
    arch_pass(&db, "unrecorded", None, 40).await;
    arch_pass(&db, "arm", Some("aarch64"), 50).await;
    assert_eq!(answered(any.clone()).await, (true, Some("arm".into())));
    assert_eq!(answered(qualified.clone()).await, (false, None));

    arch_pass(&db, "x86", Some("x86_64"), 30).await;
    assert_eq!(answered(qualified).await, (true, Some("x86".into())));
    assert_eq!(answered(any).await, (true, Some("arm".into())));
}

#[tokio::test]
async fn sightings_leave_out_other_architectures_in_rows_and_in_pass_sets() {
    use cairn_db::storage::retention::{run_rules, Eviction, EvictorBudget, EvictorState};
    let root = tempfile::tempdir().unwrap();
    let db = cadence_db(&root).await;
    for (id, arch) in [
        ("subject", Some("x86_64")),
        ("arm", Some("aarch64")),
        ("unrecorded", None),
        ("x86", Some("x86_64")),
    ] {
        arch_pass(&db, id, arch, 5).await;
    }
    let names = |executor: &str| executor.to_string();
    let subject = load_row(&db, "cairn", "subject", &names).await.unwrap();
    let seen = |counts: &'static [&'static str]| {
        let (db, subject, names) = (&db, &subject, &names);
        async move {
            let counts: Vec<String> = counts.iter().map(|p| p.to_string()).collect();
            corroboration::sightings(
                db,
                "p",
                "cairn",
                "rust-tests",
                "linux",
                &counts,
                subject.into(),
                &["a"],
                names,
            )
            .await
            .unwrap()
            .remove("a")
            .map_or(0, |seen| seen.len())
        }
    };
    assert_eq!((seen(&[]).await, seen(&["linux/x86_64"]).await), (3, 1));

    let unbounded = EvictorBudget {
        pass_time: Duration::from_secs(600),
        pass_rows: usize::MAX,
        fold_at_log_bytes: u64::MAX,
        fold_work_target: None,
        folds_per_pass: 0,
        slow_write: Duration::MAX,
    };
    run_rules(
        &db,
        0,
        unbounded,
        &mut EvictorState::default(),
        &[Eviction::PlainPassTestResults],
    )
    .await;
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM check_test_results").await,
        0,
        "every pass now lives in a pass set"
    );
    assert_eq!((seen(&[]).await, seen(&["linux/x86_64"]).await), (3, 1));
}

#[tokio::test]
async fn main_rates_leave_out_rows_no_counted_architecture_admits() {
    let root = tempfile::tempdir().unwrap();
    let db = cadence_db(&root).await;
    let chain = MainChain::from_log("previous\n");
    arch_pass(&db, "unrecorded", None, 1).await;
    let ran = |counted: &'static [&'static str]| {
        let (db, chain) = (&db, &chain);
        async move {
            let counted: Vec<String> = counted.iter().map(|p| p.to_string()).collect();
            let tests = ["a".to_string()];
            rates_on_chain(db, "p", "rust-tests", "linux", &counted, chain, &tests)
                .await
                .unwrap()
                .get("a")
                .map(|rate| rate.ran)
        }
    };
    const BOTH: &[&str] = &["linux/aarch64", "linux/x86_64"];
    assert_eq!(ran(&["linux"]).await, Some(1));
    assert_eq!(ran(BOTH).await, None);
    arch_pass(&db, "arm", Some("aarch64"), 2).await;
    assert_eq!(ran(BOTH).await, Some(1));
    assert_eq!(ran(&["linux/x86_64"]).await, None);
}

#[tokio::test]
async fn main_cadence_cooldown_requires_recovery_by_verdict_kind() {
    let root = tempfile::tempdir().unwrap();
    let db = cadence_db(&root).await;
    let lane = CadenceLane {
        platform: "windows".into(),
        ..linux_lane()
    };
    let tip = tip("p", "tip");
    let context = tip.context(Trigger::Heartbeat);
    let chain = MainChain::from_log("tip\nprevious\n");
    keyed_row(&db, "green", "previous", "main", "full").await;
    let exit_lane = CadenceLane {
        verdict: LaneVerdict::Exit,
        ..lane.clone()
    };
    let cooling = |lane, at| {
        let (db, context, chain) = (&db, &context, &chain);
        async move {
            lane_cooling_down(db, context, lane, chain, at, 100)
                .await
                .map(|until| until.is_some())
        }
    };
    let cooling_down = |at| cooling(&lane, at);
    let exit_cooling_down = |at| cooling(&exit_lane, at);
    assert_eq!(
        lane_cooling_down(&db, &context, &lane, &chain, 109, 100)
            .await
            .unwrap(),
        Some(110)
    );
    assert!(!cooling_down(110).await.unwrap());
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM check_result_observations").await,
        1
    );
    assert_eq!(
        count_rows(&db, "SELECT COUNT(*) FROM check_result_cache").await,
        0
    );
    db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,description,status,created_at,updated_at)
                VALUES('incident','p',1,'incident','','active',1,1);
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
                VALUES('p','fingerprint',1,'rust-tests:windows','signature','infrastructure','incident',1);
             INSERT INTO check_result_observations
               (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,public_handle,
                selection,failure_kind)
             VALUES('death','p','previous','tree','rust-tests','inputs','env',
                    1,'failed',0,0,1,1,11,5,'main:p','main','','win','windows','h-death','full','infrastructure');
             UPDATE main_incident_sources SET processed_at=1 WHERE event_key='observation:death';"
        ).await.unwrap();
    assert!(cooling_down(109).await.unwrap());
    assert!(exit_cooling_down(109).await.unwrap());
    db.execute_script(
            "INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
                VALUES('p','lane-failure',1,'rust-tests:windows','signature','lane-failure','incident',1);"
        ).await.unwrap();
    db.execute_script(
            "INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
              duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,public_handle,selection)
             VALUES('red','p','previous','tree','rust-tests','inputs','env',
                    1,'failed',1,0,1,1,11,5,'main:p','main','','win','windows','h-red','full');
             UPDATE main_incident_sources SET processed_at=1 WHERE event_key='observation:red';"
        ).await.unwrap();
    assert!(!cooling_down(109).await.unwrap());
    assert!(!exit_cooling_down(109).await.unwrap());

    let insert_pass = |id, ran_at, complete| {
        db.execute(
                "INSERT INTO check_result_observations
                   (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                    exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                    duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,public_handle,
                    selection,deferred_count)
                 SELECT ?1,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                        exit_code,verdict,?3,0,parser_version,result_schema_version,?2,
                        duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,'h-' || ?1,
                        selection,deferred_count
                 FROM check_result_observations WHERE id='green'",
                (id, ran_at, complete),
            )
    };
    for (id, ran_at) in [("recovery", 12_i64), ("confirmation", 20)] {
        insert_pass(id, ran_at, 1_i64).await.unwrap();
        assert!(exit_cooling_down(109).await.unwrap());
        assert_eq!(cooling_down(109).await.unwrap(), id == "confirmation");
    }
    assert!(cooling_down(119).await.unwrap());
    assert!(!cooling_down(120).await.unwrap());

    db.execute_script(
            "INSERT INTO main_incident_sources(project_id,event_key,check_name,platform,cause,created_at)
              VALUES('p','pending','rust-tests','windows','recovery pending',0);"
        ).await.unwrap();
    assert!(!cooling_down(119).await.unwrap());
    assert!(!exit_cooling_down(119).await.unwrap());
    db.execute(
        "UPDATE main_incident_sources SET processed_at=1 WHERE event_key='pending'",
        (),
    )
    .await
    .unwrap();
    assert!(cooling_down(119).await.unwrap());
    let unrelated_chain = MainChain::from_log("tip\nunrelated\n");
    assert!(
        lane_cooling_down(&db, &context, &lane, &unrelated_chain, 119, 100)
            .await
            .unwrap()
            .is_none()
    );

    insert_pass("incomplete", 21, 0).await.unwrap();
    insert_pass("after-incomplete", 22, 1).await.unwrap();
    assert!(!exit_cooling_down(119).await.unwrap());
    db.execute(
        "UPDATE main_incident_sources SET processed_at=1 WHERE event_key='observation:incomplete'",
        (),
    )
    .await
    .unwrap();
    assert!(!cooling_down(119).await.unwrap());
    assert!(exit_cooling_down(119).await.unwrap());

    insert_pass("second-after-incomplete", 23, 1).await.unwrap();
    assert!(cooling_down(119).await.unwrap());
    db.execute_script(
            "INSERT INTO main_incident_sources
               (project_id,event_key,check_name,platform,cause_class,cause,created_at,processed_at)
             VALUES('p','attempt:rowless','rust-tests','windows','no-verdict','no observation',0,0);"
        )
        .await
        .unwrap();
    assert!(!cooling_down(119).await.unwrap());
    assert!(!exit_cooling_down(119).await.unwrap());
    insert_pass("after-rowless", 1000, 1).await.unwrap();
    assert!(!cooling_down(1001).await.unwrap());
    assert!(exit_cooling_down(1001).await.unwrap());
    insert_pass("second-after-rowless", 1001, 1).await.unwrap();
    assert!(cooling_down(1002).await.unwrap());
}

#[tokio::test]
async fn a_red_host_keeps_an_incident_lane_from_cooling_after_another_host_passes() {
    const DAY: i64 = 24 * HOUR;
    let root = tempfile::tempdir().unwrap();
    let db = cadence_db(&root).await;
    let lane = linux_lane();
    let tip = tip("p", "tip");
    let context = tip.context(Trigger::Merge);
    let chain = MainChain::from_log("tip\nprevious\n");
    let ran = |id: &'static str, host: &'static str, verdict: &'static str, at: i64| {
        db.execute(
            "INSERT INTO check_result_observations
               (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,public_handle,
                selection,deferred_count)
             VALUES(?1,'p','previous','tree','rust-tests','inputs','env',0,?3,1,0,1,1,?4,5,
                    'main:p','main','',?2,'linux','h-' || ?1,'full',0)",
            (id, host, verdict, at),
        )
    };
    let cooling = |at| {
        let (db, context, lane, chain) = (&db, &context, &lane, &chain);
        async move {
            lane_cooling_down(db, context, lane, chain, at, HOUR)
                .await
                .unwrap()
                .is_some()
        }
    };
    ran("red", "red-host", "failed", HOUR).await.unwrap();
    ran("first", "other-host", "passed", HOUR + 1)
        .await
        .unwrap();
    ran("second", "other-host", "passed", HOUR + 2)
        .await
        .unwrap();
    db.execute_script("UPDATE main_incident_sources SET processed_at=1;")
        .await
        .unwrap();
    assert!(
        cooling(HOUR + 3).await,
        "without an incident the lane is healthy"
    );

    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,description,status,created_at,updated_at)
           VALUES('incident','p',1,'incident','','active',1,1);
         INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
           VALUES('p','lane',1,'rust-tests:linux','signature','lane-failure','incident',1);",
    )
    .await
    .unwrap();
    assert!(!cooling(HOUR + 3).await, "the red host has not passed");
    ran("recovered", "red-host", "passed", HOUR + 4)
        .await
        .unwrap();
    assert!(cooling(HOUR + 5).await);

    ran("red-again", "red-host", "failed", HOUR + 6)
        .await
        .unwrap();
    db.execute_script("UPDATE main_incident_sources SET processed_at=1;")
        .await
        .unwrap();
    let later = HOUR + 6 + DAY;
    ran("third", "other-host", "passed", later - 2)
        .await
        .unwrap();
    ran("fourth", "other-host", "passed", later - 1)
        .await
        .unwrap();
    assert!(!cooling(later - 1).await);
    assert!(
        cooling(later).await,
        "a host silent for a day no longer holds the lane"
    );
}

#[test]
fn only_a_different_tip_supersedes_a_run_and_its_reason_is_carried() {
    let lane = linux_lane();
    let mut slots = CadenceSlots::default();
    let backstop = Reason::from(Trigger::ScheduledBackstop);
    assert!(slots.offer(&lane, &tip("p", "t1"), Trigger::ConfigChanged, 1));
    assert!(!slots.superseded("p", &lane));
    slots.offer(&lane, &tip("p", "t1"), backstop, 2);
    assert!(!slots.superseded("p", &lane));
    slots.offer(&lane, &tip("p", "t2"), Trigger::Merge, 3);
    assert!(slots.superseded("p", &lane));
    slots.carry_superseded_reason("p", &lane);
    assert_eq!(
        slots.lane_finished("p", &lane, 4),
        Some((
            Reason {
                trigger: Trigger::ConfigChanged,
                independent: true
            },
            tip("p", "t2")
        ))
    );
    assert!(!slots.superseded("p", &lane));
}

#[tokio::test]
async fn main_cadence_steers_as_a_mutable_reporter_not_the_operator() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    db.execute_script(
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES('reporter-run','p','thread-job','live',1,1);
             UPDATE jobs SET status='idle' WHERE id='thread-job';",
    )
    .await
    .unwrap();
    cairn_attention::wakes::mute(&db, "thread-job", "peer", None, None, None, None, "agent")
        .await
        .unwrap();
    cairn_attention::wakes::subscribe(
        &db,
        "thread-job",
        "peer",
        Some("cairn://reporters/main-cadence"),
        None,
        "agent",
    )
    .await
    .unwrap();
    try_deliver(
        &orch.checks_host(),
        &db,
        "p",
        "testing",
        "main rust-tests is red",
    )
    .await
    .unwrap();
    let directs = db.query_all(
            "SELECT urgency FROM messages WHERE channel_type='direct' AND sender_name='main cadence'",
            (), |row| row.opt_text(0),
        ).await.unwrap();
    assert_eq!(
        directs,
        [Some("steer".to_string())],
        "the reporter reference matches, and a red still steers"
    );
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE '%:operator_message:%'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        0,
        "a report is not the operator's word"
    );
    let pushes = db
        .query_one(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient='thread-job'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert!(pushes > 0);
    cairn_attention::wakes::mute(
        &db,
        "thread-job",
        "peer",
        Some("cairn://reporters/main-cadence"),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    try_deliver(
        &orch.checks_host(),
        &db,
        "p",
        "testing",
        "main is still red",
    )
    .await
    .unwrap();
    assert_eq!(
        cadence_messages(&db).await.len(),
        2,
        "mute keeps the conversation"
    );
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient='thread-job'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        pushes,
        "a reporter mute prevents a second wake"
    );
    assert_eq!(db.query_one(
            "SELECT COUNT(*) FROM messages WHERE channel_type='direct' AND sender_name='main cadence'",
            (), |row| row.i64(0),
        ).await.unwrap(), 1);
}

#[tokio::test]
async fn an_armed_lane_is_told_in_its_bout_passive_unless_something_changed() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    db.execute_script(
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES('thread-run','p','thread-job','live',1,1);",
    )
    .await
    .unwrap();
    let lane = typecheck_lane();
    let recorded = |id: &str, ran_at: i64, exit: i64| {
        let verdict = if exit == 0 { "passed" } else { "failed" };
        format!(
            "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, public_handle,
                    selection, deferred_count)
                 VALUES('{id}','p','c-{id}','t','typecheck','i-{id}','env',{exit},'{verdict}',
                        1,0,1,1,{ran_at},5,'main:p','main','','bbs','linux','h-{id}',
                        'unknown',0);"
        )
    };
    let report = |row: CadenceRow| {
        let (orch, db, lane) = (&orch, &db, &lane);
        async move {
            let commit = row.commit.clone();
            try_report_lane(
                &orch.checks_host(),
                db,
                "p",
                "cairn",
                None,
                lane,
                Some(&commit),
                CadenceVerdict::Complete(row),
                &Attempted::default(),
            )
            .await
            .unwrap();
        }
    };
    let directs = |urgency: &'static str| {
        let db = &db;
        async move {
            db.query_all(
                "SELECT content FROM messages WHERE channel_type='direct'
                       AND sender_name='main cadence' AND urgency=?1 ORDER BY rowid",
                (urgency,),
                |row| row.text(0),
            )
            .await
            .unwrap()
        }
    };
    let start = now_ms() - 5 * HOUR;
    let late = 61 * MINUTE;
    orch.main_cadence
        .lock()
        .unwrap()
        .filing_notices
        .insert("p".into(), now_ms());

    let arm = |commit: &str| {
        orch.main_cadence
            .lock()
            .unwrap()
            .offer(&lane, &tip("p", commit), Trigger::Merge, 0)
    };
    let settle = || {
        let (orch, lane) = (&orch, &lane);
        async move {
            orch.main_cadence
                .lock()
                .unwrap()
                .lane_finished("p", lane, 0);
            deliver_bouts(&orch.checks_host(), "p").await;
        }
    };

    db.execute_script(recorded("g0", start, 0)).await.unwrap();
    assert!(arm("c-g1"));
    report(tsc_row("g1", "c-g1", start + late, 0)).await;
    assert!(
        directs("passive").await.is_empty() && directs("steer").await.is_empty(),
        "an armed lane posts nothing until its bout settles"
    );
    settle().await;
    db.execute_script(recorded("g1", start + late, 0))
        .await
        .unwrap();
    assert!(arm("c-g2"));
    report(tsc_row("g2", "c-g2", start + 2 * late, 0)).await;
    settle().await;

    let told = directs("passive").await;
    assert_eq!(told.len(), 2, "{told:#?}");
    assert!(
        told[1]
            .starts_with("**Main cadence · bout at `c-g2`** — 1 lane on 1 host: nothing changed.")
            && told[1].contains("Unchanged: 1 lane still green.")
            && told[1].contains("typecheck · linux cairn://p/cairn/check-observations/g2"),
        "{}",
        told[1]
    );
    assert!(directs("steer").await.is_empty(), "nothing woke the thread");
    assert!(cadence_messages(&db).await.is_empty());
    let pending = db
            .query_all(
                "SELECT p.wake, m.content FROM attention_pushes p JOIN messages m ON m.id = p.fingerprint
                  WHERE p.recipient='thread-job' AND p.key LIKE 'main-cadence-bout:%'
                    AND p.delivered_event_id IS NULL AND p.retired_at IS NULL",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
    assert_eq!(pending.len(), 1, "one unread passive bout: {pending:#?}");
    assert_eq!(pending[0].0, "passive");
    assert!(
        pending[0].1.contains("check-observations/g2"),
        "the newer bout replaced the older: {}",
        pending[0].1
    );

    db.execute_script(recorded("r3", start + 3 * late, 2))
        .await
        .unwrap();
    assert!(arm("c-g4"));
    report(tsc_row("g4", "c-g4", start + 4 * late, 0)).await;
    settle().await;
    let woke = directs("steer").await;
    assert_eq!(woke.len(), 1, "{woke:#?}");
    assert!(
            woke[0].starts_with("**Main cadence · bout at `c-g4`** — 1 lane on 1 host: 1 changed.")
                && woke[0].contains(
                    "- typecheck · linux on `bbs` · `c-g4`: green; newly green — cairn://p/cairn/check-observations/g4"
                ),
            "{}",
            woke[0]
        );
}

async fn cadence_messages(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT content FROM messages
              WHERE channel_id='testing' AND sender_name='main cadence' ORDER BY rowid",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn restart_cancels_across_boots_are_one_streak_until_a_complete_row() {
    use restart_streaks::RestartStamp;
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    let lane = macos_lane();
    let complete_at = 100 * HOUR;
    let first_stop = complete_at + 2 * HOUR + 7 * MINUTE;
    let second_stop = first_stop + 2 * HOUR + 34 * MINUTE;
    let project_root = tempfile::tempdir().unwrap();
    let project_db = cadence_db(&project_root).await;
    project_db
        .execute_script(format!(
            "INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms, job_id,
                cadence, output_tail, executor_id, verdict_platform, public_handle,
                selection, failure_kind)
             VALUES('last','p','81656f2a00000000','t','rust-tests','i-last','env',0,'passed',1,0,
                    1,1,{complete_at},5757000,'main:p','main','','colocated','macos','h-last',
                    'full',NULL);"
        ))
        .await
        .unwrap();

    let first_boot = RestartStamp {
        build_id: "a5f3bc5800000000".into(),
        source_commit: None,
    };
    let streak = restart_streaks::record(
        &db,
        Some(&project_db),
        "p",
        &restart_cancel("31a23e0300000000", first_stop),
        Some(&first_boot),
        first_stop + MINUTE,
    )
    .await
    .unwrap();
    assert_eq!(streak.cancels.len(), 1);
    assert_eq!(
        streak.last_complete,
        Some(("81656f2a00000000".to_string(), complete_at))
    );

    let second_boot = RestartStamp {
        build_id: "a051cd4100000000".into(),
        source_commit: Some("b70efa6000000000".into()),
    };
    let second = restart_cancel("747e49da00000000", second_stop);
    let record_second = || {
        restart_streaks::record(
            &db,
            Some(&project_db),
            "p",
            &second,
            Some(&second_boot),
            second_stop + MINUTE,
        )
    };
    let streak = record_second().await.unwrap();
    assert_eq!(
        record_second().await.unwrap(),
        streak,
        "a pass is counted once however often a boot reads it back"
    );
    assert_eq!(
        restart_streaks::load_all(&db).await.unwrap(),
        vec![streak.clone()]
    );

    {
        let mut slots = orch.main_cadence.lock().unwrap();
        slots.set_restart_streak(streak.clone());
        slots.interrupted("p", second.clone());
    }
    restart_streaks::announce_rise(&orch.checks_host(), &db, "p", &lane).await;
    restart_streaks::announce_rise(&orch.checks_host(), &db, "p", &lane).await;
    let posted = cadence_messages(&db).await;
    assert_eq!(posted.len(), 1, "{posted:#?}");
    assert_eq!(
        restart_streaks::load_all(&db).await.unwrap()[0].announced,
        2,
        "the rise is marked durably, so a later boot does not repeat it"
    );

    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("5734fd2c00000000"),
        CadenceVerdict::Death {
            row: None,
            cause: "infrastructure: the lane's machine went away".into(),
        },
        &Attempted::default(),
    )
    .await
    .unwrap();
    assert_eq!(restart_streaks::load_all(&db).await.unwrap().len(), 1);
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .restart_streak("p", &lane)
        .is_some());

    let before = cadence_messages(&db).await.len();
    orch.main_cadence
        .lock()
        .unwrap()
        .interrupted("p", second.clone());
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("5734fd2c00000000"),
        CadenceVerdict::Cancelled {
            cause: "infrastructure: Cairn's runner is stopping.".into(),
            stopped_at_unix_ms: second_stop + 2 * HOUR,
        },
        &Attempted::default(),
    )
    .await
    .unwrap();
    assert_eq!(cadence_messages(&db).await.len(), before);

    let mut answered = row(
        "r",
        "5734fd2c00000000",
        now_ms(),
        &[("t", TestOutcome::Passed)],
    );
    answered.platform = "macos".into();
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("5734fd2c00000000"),
        CadenceVerdict::Complete(answered),
        &Attempted::default(),
    )
    .await
    .unwrap();
    assert!(restart_streaks::load_all(&db).await.unwrap().is_empty());
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .restart_streak("p", &lane)
        .is_none());
}

#[tokio::test]
async fn a_cancel_the_boot_could_not_count_is_counted_by_the_next_boot() {
    use restart_streaks::RestartStamp;
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&temp).await;
    let cancel = restart_cancel("747e49da00000000", 3 * HOUR);
    record_interruption(&db, "p", &cancel).await.unwrap();
    db.execute_script(
        "CREATE TRIGGER reject_streak BEFORE INSERT ON main_cadence_restart_streaks
             BEGIN SELECT RAISE(ABORT,'injected streak write failure'); END;",
    )
    .await
    .unwrap();
    let first_boot = RestartStamp {
        build_id: "a051cd4100000000".into(),
        source_commit: Some("b70efa6000000000".into()),
    };
    let error = restart_streaks::transfer(&db, None, "p", &cancel, Some(&first_boot), 4 * HOUR)
        .await
        .unwrap_err();
    assert!(error.contains("injected streak write failure"), "{error}");
    let queued = read_interruptions(&db).await.unwrap();
    assert_eq!(queued.len(), 1, "the uncounted cancel stays queued");
    assert_eq!(queued[0].1.cancelled_by, Some(first_boot.clone()));

    orch.main_cadence
        .lock()
        .unwrap()
        .interrupted("p", cancel.clone());
    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &macos_lane(),
        Some("5734fd2c00000000"),
        CadenceVerdict::NoVerdict {
            row: None,
            cause: "no test produced a result".into(),
        },
        &Attempted::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        read_interruptions(&db).await.unwrap(),
        queued,
        "the report leaves the uncounted cancel queued, stamp and all"
    );
    assert!(restart_streaks::load_all(&db).await.unwrap().is_empty());

    db.execute_script("DROP TRIGGER reject_streak;")
        .await
        .unwrap();
    let next_boot = RestartStamp {
        build_id: "ffffffff00000000".into(),
        source_commit: None,
    };
    let (project_id, interruption) = &queued[0];
    restart_streaks::transfer(
        &db,
        None,
        project_id,
        interruption,
        Some(&next_boot),
        5 * HOUR,
    )
    .await
    .unwrap();
    assert!(read_interruptions(&db).await.unwrap().is_empty());
    let streaks = restart_streaks::load_all(&db).await.unwrap();
    assert_eq!(streaks.len(), 1);
    assert_eq!(streaks[0].cancels.len(), 1);
    assert_eq!(
        streaks[0].cancels[0].build_id.as_deref(),
        Some("a051cd4100000000"),
        "the cancel names the restart that cancelled it, not the boot that counted it"
    );
}

#[tokio::test]
async fn a_covering_row_retires_a_cancel_it_could_not_count() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&temp).await;
    let lane = macos_lane();
    let earlier = restart_cancel("31a23e0300000000", 2 * HOUR);
    let streak = restart_streaks::record(&db, None, "p", &earlier, None, 2 * HOUR)
        .await
        .unwrap();
    orch.main_cadence.lock().unwrap().set_restart_streak(streak);
    let cancel = restart_cancel("747e49da00000000", 3 * HOUR);
    record_interruption(&db, "p", &cancel).await.unwrap();
    db.execute_script(
        "CREATE TRIGGER reject_streak BEFORE INSERT ON main_cadence_restart_streaks
             BEGIN SELECT RAISE(ABORT,'injected streak write failure'); END;",
    )
    .await
    .unwrap();
    assert!(
        restart_streaks::transfer(&db, None, "p", &cancel, None, 4 * HOUR)
            .await
            .is_err()
    );
    let mut covering = row(
        "r",
        "5734fd2c00000000",
        5 * HOUR,
        &[("t", TestOutcome::Passed)],
    );
    covering.platform = "macos".into();
    answer_by_covering_row(
        &orch.checks_host(),
        &db,
        "p",
        &lane,
        Some(cancel.clone()),
        &covering,
        "5734fd2c00000000",
    )
    .await;
    assert!(read_interruptions(&db).await.unwrap().is_empty());
    assert!(restart_streaks::load_all(&db).await.unwrap().is_empty());

    db.execute_script("DROP TRIGGER reject_streak;")
        .await
        .unwrap();
    assert!(take_interruptions(&db).await.unwrap().is_empty());
    assert!(restart_streaks::load_all(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_adoption_lost_after_the_boot_scan_is_counted_in_its_streak() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    let lane = linux_lane();
    let claim = adoption_claim("running");
    check_lane_adoptions::insert_grant(&db, &claim, &[])
        .await
        .unwrap();
    try_lose_adoption(
        &orch.checks_host(),
        &claim,
        std::slice::from_ref(&lane.check),
        "machine omitted the request",
    )
    .await
    .unwrap();
    let counted = |streaks: Vec<restart_streaks::RestartStreak>| {
        assert_eq!(streaks.len(), 1, "{streaks:?}");
        assert_eq!(streaks[0].cancels.len(), 1);
        assert_eq!(streaks[0].cancels[0].executor_id.as_deref(), Some("remote"));
    };
    counted(restart_streaks::load_all(&db).await.unwrap());
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .restart_streak("p", &lane)
        .is_some());

    try_report_lane(
        &orch.checks_host(),
        &db,
        "p",
        "cairn",
        None,
        &lane,
        Some("successor"),
        CadenceVerdict::NoVerdict {
            row: None,
            cause: "no test produced a result".into(),
        },
        &Attempted::default(),
    )
    .await
    .unwrap();
    assert!(
        read_interruptions(&db).await.unwrap().is_empty(),
        "the report consumed the citation"
    );
    counted(restart_streaks::load_all(&db).await.unwrap());
    let line = &restart_streak_lines(&orch.checks_host(), "p")[0];
    assert!(
        render_machine_restart_streaks(&orch.checks_host(), "remote").contains(line.as_str()),
        "the loss shows on the page of the machine that lost the pass"
    );
    assert_eq!(
        render_machine_restart_streaks(
            &orch.checks_host(),
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID
        ),
        ""
    );
}

#[tokio::test]
async fn a_restart_streak_renders_on_main_cadence_and_on_its_machines_page() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    let streak = restart_streaks::record(
        &db,
        None,
        "p",
        &restart_cancel("31a23e0300000000", 3 * HOUR),
        None,
        4 * HOUR,
    )
    .await
    .unwrap();
    orch.main_cadence.lock().unwrap().set_restart_streak(streak);

    let lines = restart_streak_lines(&orch.checks_host(), "p");
    assert_eq!(lines.len(), 1);
    assert!(restart_streak_lines(&orch.checks_host(), "q").is_empty());
}

#[test]
fn a_lane_heard_within_the_heartbeat_adds_nothing_to_its_bout() {
    let lane = typecheck_lane();
    let covered = tsc_row("c1", "c-1", 0, 0);
    let interval = HEARTBEAT.as_millis() as i64;
    assert!(quiet_lane_row(&lane, &covered, MINUTE, interval).is_none());
    let quiet = quiet_lane_row(&lane, &covered, 0, interval).expect("a whole interval old");
    assert_eq!(quiet.outcome, bouts::Outcome::Quiet);
    assert_eq!(
        quiet.observation.as_deref(),
        Some("cairn://p/cairn/check-observations/c1")
    );
}

#[test]
fn a_deferred_lane_is_overdue_once_its_oldest_uncovered_landing_passes_the_bound() {
    let now = 10 * HOUR;
    let newest = tsc_row("c1", "c0000000000001", 2 * HOUR, 0);
    let last = LaneOutcome {
        check: "typecheck".into(),
        platform: "linux".into(),
        tip: Some("t0000000000009".into()),
        summary: "did not complete (death)".into(),
        row: None,
        at_unix_ms: 7 * HOUR,
    };
    let at = |ms: i64| u64::try_from(ms).unwrap();
    assert_eq!(
        overdue_line(
            Some(&newest),
            &[at(now - OVERDUE_MS + MINUTE)],
            Some(&last),
            now
        ),
        None,
        "a landing younger than the bound is not overdue"
    );
    assert_eq!(
        overdue_line(Some(&newest), &[], Some(&last), now),
        None,
        "no landing since the newest row"
    );
    let line = overdue_line(
        Some(&newest),
        &[at(now - MINUTE), at(now - OVERDUE_MS)],
        Some(&last),
        now,
    )
    .expect("the oldest landing reached the bound");
    assert!(
        line.starts_with(
            "overdue — 2 merges since its last complete row (`c00000000000`), the oldest landed "
        ),
        "{line}"
    );
    assert!(
            line.contains("; deferred, every machine that could run it drained by the operator or leased; last attempt: did not complete (death) at `t00000000000`, "),
            "{line}"
        );
    let never = overdue_line(None, &[], None, now).expect("no complete row at all");
    assert!(
        never.starts_with("overdue — no complete row on main's last ")
            && never.ends_with("no attempt reported since the runner started"),
        "{never}"
    );
}
