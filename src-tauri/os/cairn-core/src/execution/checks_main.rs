//! The main cadence: a whole-suite verdict on the default branch after every
//! merge, announced to a project thread.
//!
//! A check opts in with `mainCadence: { platforms, notify }` in the
//! `.cairn/config.yaml` of the tip being attested. Each declared platform is one
//! **lane**. After every observed advance of the default branch, every lane runs
//! its check's whole-suite command on the new tip through the same producer as
//! `cairn check run`, and the result is posted to the `notify` thread: totals,
//! the tests that turned red or green since the lane's previous complete row,
//! and the merges between the two rows.
//!
//! What a lane's verdict is made of follows from the command it runs
//! ([`LaneVerdict`]). A test runner's verdict is its per-test enumeration. Any
//! other command (a typecheck, a build) has its exit as its verdict, and its
//! message names the move between the two rows' verdicts and quotes a red
//! one's output. Such a lane runs in a minute or two after nearly every merge,
//! so a green that follows a green is recorded but wakes no one.
//!
//! Scheduling is coalesced per lane and never preemptive. A whole-suite run
//! takes most of an hour while merges land every few minutes, so a newer tip
//! never cancels the run in flight; it queues at most one more run of that
//! lane, on the newest tip an arm resolved. Lanes never wait for each other: a
//! lane parked for hours on one platform does not hold back another platform's
//! next row, and a lane's own re-arm runs only that lane. The runner arms every
//! project at boot ([`arm_at_boot`]), and a heartbeat re-arms every project on
//! a fixed interval, so a tip that never got a complete row is retried. The
//! heartbeat's pass is a bout like any other: a lane that has gone quiet is
//! counted in it passively, and a lane the heartbeat cannot run while main has
//! held uncovered landings for over [`OVERDUE_MS`] is news in it.
//!
//! Remote main-cadence lanes survive a restart through durable grant claims.
//! Boot reserves each old lane before arming its single successor, rebuilds the
//! original contract, and binds the old attempt to the existing recorder.
//! Colocated lanes still read **cancelled by restart** and are re-armed at boot.
//!
//! A lane that does not produce a complete verdict is announced louder than any
//! red, with its cause class: **death** (the lane died: placement, capacity,
//! infrastructure, a stalled or killed run, a compile the host ended by signal
//! or by a storage error) or **no-verdict** (the lane ran to an exit but its result
//! is not a verdict: a test target that did not compile, zero tests, an
//! incomplete enumeration, a run that selected nothing). Under a post-merge
//! detection regime, a silent detector is the dangerous case.
//!
//! Every attempt is recorded (its row, its overview line); only news wakes the
//! `notify` thread ([`observe`], [`CadenceSlots::wake`]). A complete row is news
//! when it moved something since its own host's previous row, is the first on
//! its host or the lane's baseline ([`row_movement`]), or is the first row after
//! a non-verdict. A non-verdict is news when it is not the one the lane last
//! announced. An unchanged one (a hold waiting on the same debt, a suppression
//! of the same inputs, a retried refusal whose only change is how stale its
//! evidence is) is not, and a standing hold re-announces once per
//! [`SILENCE_BOUND_MS`] as still held.
//!
//! The thread hears its lanes a **bout** at a time ([`bouts`]): every lane a
//! pass arms for a tip reports into one message, told when the lanes settle or
//! at the bout's cap, listing only what changed and counting the rest. It wakes
//! the thread when anything in it is news, and is delivered passively when
//! nothing is. Incident filing is not held for the bout. Each wake costs the
//! thread a turn, and a channel that repeats itself trains its reader to skim
//! the notice that differs.
//!
//! Store identity: cadence observations record `cadence = 'main'` and
//! `job_id = 'main:{project_id}'`. A row is measured against the newest such
//! observation for the same check and `verdict_platform` that classifies as
//! complete and ran on the **same executor**: two hosts of one platform differ
//! by provisioning and load as well as by tree, so a diff across hosts reports
//! the hosts as movement. Only when the executor has no complete row does the
//! platform's newest row stand in, and the message says so (see [`Comparison`]).
//! A lookup that fails, or that reads a full window of candidates without
//! finding one, leaves the history unknown, not absent: the message says the
//! comparison could not be read, keeps the row's measured verdict, and claims
//! no movement and no merge list.

pub(crate) mod backstop;
mod bouts;
pub mod config_publication;
mod corroboration;
#[cfg(test)]
mod dispatch_tests;
mod incident_sources;
mod incidents;
pub(crate) mod promotion;
mod restart_streaks;

use promotion::MERGE_QUEUE_CADENCE;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use cairn_common::executor_protocol::{CheckSelectorSource, ExecutorSelector};
use cairn_config::project_source::ConfigRevision;
use regex::Regex;

use crate::config::project_settings::CheckCommand;
use crate::execution::check_parsers::{
    is_test_runner_command, plan_audit_status_gates, PLAN_AUDIT_EXIT_CODE,
};
use crate::execution::check_placement::CheckPlacementOverride;
use crate::execution::checks::{
    execute_adopted_check_item, execute_check_contract, host_ended_compile, CheckContractSnapshot,
    CheckFailureKind, CheckRunProducer, CheckRunTarget, CommitChecksContract,
    CommitChecksContractError, HostEnding, MAIN_CADENCE_STREAM_PREFIX, NO_VERDICT_SUPPRESSED,
};
use crate::fleet::PURPOSE_OWES_DEATH;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{
    check_lane_adoptions::{self, Claim, Waiter},
    LocalDb, RowExt,
};

/// A burst of merges settles into one pass.
const SETTLE_WINDOW: Duration = Duration::from_secs(10);
/// How long a boot pass waits before its first lane: the runner's boot grace.
/// A restart closes every executor link, and placement refuses a lane outright
/// when no machine for its platform is attached and none is known to be
/// restoring, so a pass that started sooner would announce a death for a
/// machine that was only reconnecting.
const BOOT_SETTLE_WINDOW: Duration = Duration::from_secs(60);
/// How often every project is re-armed without a merge.
pub(crate) const HEARTBEAT: Duration = Duration::from_secs(6 * 60 * 60);
/// How often a standing hold re-announces itself as still held, and the least
/// time between two extra filing notices for a project.
const SILENCE_BOUND_MS: i64 = 60 * 60 * 1000;
/// How long main may have held a landing that a lane's newest complete row does
/// not cover before a heartbeat that cannot run the lane calls it overdue.
///
/// Only a heartbeat asks, and only of a lane it deferred (every machine that
/// could run it drained by the operator or leased), because that is the one way a lane
/// stays uncovered without its bout hearing of it: a run that yields still
/// runs, and a death or no-verdict rides its bout as news. A routine lane
/// covers a landing within its run plus its yield (the slowest, a whole-suite
/// Linux `rust-tests` run of about 27 minutes, after up to
/// [`MAIN_CADENCE_YIELD_MS`]), and its bout is told by
/// [`bouts::BOUT_CAP_MS`]. An hour is past all of that, so a landing older than
/// it is one the lane has missed, not one it is on its way to; a drain shorter
/// than an hour at the tick is not news. [`HEARTBEAT`] is the ceiling: a lane
/// uncovered for a whole interval is told at the next tick whatever the bound.
const OVERDUE_MS: i64 = 60 * 60 * 1000;
/// The name cadence messages are sent under.
const SENDER: &str = crate::messages::reporters::MAIN_CADENCE.name;
const REPORTER_URI: &str = crate::messages::reporters::MAIN_CADENCE.uri;
/// How long a lane yields freed room to other waiting work after the oldest
/// landing its tip is the first complete row for (tenet 1502). The landing's
/// instant is its commit's committer time, which the commit itself carries,
/// so a superseding run on a newer tip inherits the same clock and a runner
/// restart does not reset it.
const MAIN_CADENCE_YIELD_MS: u64 = 5 * 60_000;
/// The longest a lane yields after its newest complete row finished. With a
/// whole-suite Linux run of about 27 minutes, it keeps at least one complete
/// row an hour however busy branch review is.
const MAIN_CADENCE_ROW_FLOOR_MS: u64 = 30 * 60_000;
/// How far back a bracket walk reads before it calls itself truncated.
const BRACKET_SCAN: usize = 400;
const MAX_GROUPS: usize = 15;
const MAX_IDS_PER_GROUP: usize = 10;
const MAX_GREEN: usize = 40;
const MAX_BRACKET: usize = 60;
const MAX_CAUSE_CHARS: usize = 1_500;

/// The `job_id` every cadence observation records.
pub(crate) fn cadence_owner(project_id: &str) -> String {
    format!("main:{project_id}")
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// ---------------------------------------------------------------------------
// Scheduling
// ---------------------------------------------------------------------------

/// Why a pass was armed. Ordered by strength: a queued pass keeps the
/// strongest reason any of the requests it absorbed carried.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Trigger {
    /// The persisted [`backstop::BACKSTOP_INTERVAL`] pass. The weakest reason,
    /// so any ordinary trigger it is absorbed with keeps its own reporting;
    /// what it owes travels separately as [`Reason::independent`].
    ScheduledBackstop,
    /// The fixed-interval re-arm. Only this trigger tells a quiet lane or an
    /// overdue one into its bout.
    Heartbeat,
    /// The launch-time repair edge.
    Startup,
    /// A lane refused because its question owed a displaced answer's death,
    /// and that debt has now settled. Without this a settled debt would leave
    /// main unobserved until the next merge or heartbeat.
    DebtSettled,
    /// An observed advance of the default branch.
    Merge,
    /// A published Workspace preparation or checks change, even at unchanged code.
    ConfigChanged,
}

/// What an arm or a lane run owes: the strongest ordinary [`Trigger`] it
/// absorbed, and whether any absorbed request was the backstop.
///
/// An independent pass reads coverage only from complete whole-suite runs
/// armed on main itself ([`coverage_filter`]), never defers on a merge-queue
/// receipt, and never reuses a configuration-only answer. The bit is kept apart
/// from the trigger so that a merge or heartbeat coalesced with the backstop
/// still reports as itself and still owes the backstop's coverage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Reason {
    pub(crate) trigger: Trigger,
    pub(crate) independent: bool,
}

impl Reason {
    /// The reason of one arm or run that absorbed both.
    fn join(self, other: Reason) -> Reason {
        Reason {
            trigger: self.trigger.max(other.trigger),
            independent: self.independent || other.independent,
        }
    }
}

impl From<Trigger> for Reason {
    fn from(trigger: Trigger) -> Self {
        Reason {
            trigger,
            independent: trigger == Trigger::ScheduledBackstop,
        }
    }
}

/// A lane within a project: its check and platform.
type LaneKey = (String, String);

/// Which of a tip's lanes an arm runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LaneScope {
    /// Every lane the tip declares: a merge, a launch, the heartbeat.
    All,
    /// Only these lanes. A lane's own re-arm names only itself, so one
    /// platform's settled debt never re-runs another platform's lane.
    Only(BTreeSet<LaneKey>),
}

impl LaneScope {
    fn lane(lane: &CadenceLane) -> Self {
        LaneScope::Only(BTreeSet::from([lane.key()]))
    }

    /// The scope of one arm that absorbed both requests.
    fn union(self, other: LaneScope) -> LaneScope {
        match (self, other) {
            (LaneScope::Only(mut lanes), LaneScope::Only(more)) => {
                lanes.extend(more);
                LaneScope::Only(lanes)
            }
            _ => LaneScope::All,
        }
    }

    fn includes(&self, lane: &CadenceLane) -> bool {
        match self {
            LaneScope::All => true,
            LaneScope::Only(lanes) => lanes.contains(&lane.key()),
        }
    }
}

/// The tip an arm resolved, which its lanes attest. Plain data, so a busy
/// lane's queued successor carries the newest tip any arm resolved for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tip {
    project_id: String,
    project_key: String,
    repo_path: String,
    default_branch: String,
    repository: PathBuf,
    commit: String,
    governing_revision: ConfigRevision,
    cache_capture: Option<crate::execution::checks::CheckCapture>,
}

impl Tip {
    fn context(&self, reason: impl Into<Reason>) -> PassContext<'_> {
        let Reason {
            trigger,
            independent,
        } = reason.into();
        PassContext {
            project_id: &self.project_id,
            project_key: &self.project_key,
            repo_path: &self.repo_path,
            default_branch: &self.default_branch,
            repository: &self.repository,
            commit: &self.commit,
            governing_revision: &self.governing_revision,
            cache_capture: self.cache_capture.as_ref(),
            trigger,
            independent,
        }
    }
}

/// A project's arm: settling, refreshing origin, and resolving the tip and
/// its lanes. It ends as soon as the lanes are handed to their slots.
struct Arming {
    branch: String,
    armed_at_unix_ms: i64,
    queued: Option<(Reason, LaneScope)>,
}

/// One lane's run in flight, and at most one successor.
struct LaneRun {
    adopted: Option<AdoptedLane>,
    governing_revision: Option<ConfigRevision>,
    commit: String,
    /// Whether the running evaluation owes independent coverage.
    independent: bool,
    armed_at_unix_ms: i64,
    queued: Option<(Reason, Tip)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AdoptedLane {
    pub(crate) request_id: String,
    pub(crate) machine: String,
    pub(crate) adopted_at_unix_ms: i64,
    pub(crate) awaiting_report: bool,
}

/// A lane pass the runner's own restart cancelled: recorded as the runner
/// stops, read back at boot, and cited by the pass that re-arms the lane.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interruption {
    pub(crate) check: String,
    pub(crate) platform: String,
    /// The tip the cancelled pass was attesting.
    pub(crate) commit: String,
    pub(crate) stopped_at_unix_ms: i64,
    /// The machine the pass ran on, when it is known.
    pub(crate) executor_id: Option<String>,
    /// The restart that cancelled the pass, when a boot recorded it. A stop
    /// cannot know the build it stops for, so it leaves this to the boot that
    /// reads the interruption back ([`restart_streaks::record`]).
    pub(crate) cancelled_by: Option<restart_streaks::RestartStamp>,
}

impl Interruption {
    /// The lane and what happened to it, as a clause.
    pub fn describe(&self) -> String {
        format!(
            "{} on {}, whose pass on `{}` the runner restart at {} cancelled",
            self.check,
            self.platform,
            short_commit(&self.commit),
            stamp(self.stopped_at_unix_ms)
        )
    }
}

/// The cadence work armed for a project right now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InFlight {
    /// The arm still resolving the tip, if one is: its branch and when it was
    /// armed.
    pub resolving: Option<(String, i64)>,
    /// Each lane's run, in lane order.
    pub lanes: Vec<LaneInFlight>,
    /// The lanes whose passes the last restart cancelled and which the armed
    /// work re-arms, until each lane reports.
    pub rearming: Vec<Interruption>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneInFlight {
    pub check: String,
    pub platform: String,
    /// The tip the running attempt attests.
    pub commit: String,
    pub armed_at_unix_ms: i64,
    /// Whether a successor on a newer tip is owed when it ends.
    pub queued: bool,
    pub(crate) adopted: Option<AdoptedLane>,
}

/// What a lane last reported, kept so the project overview names every lane's
/// standing answer after its run has ended. A short lane (a typecheck) is in
/// flight for a minute or two after each merge and is otherwise only this.
/// Held in memory: the boot pass reports every lane again within minutes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneOutcome {
    pub(crate) check: String,
    pub(crate) platform: String,
    /// The tip the attempt attested, when the pass resolved one.
    pub(crate) tip: Option<String>,
    /// The verdict as a clause: `passed`, `failed (exit 2)`, `78 failed`,
    /// `did not complete (death)`.
    pub(crate) summary: String,
    /// The row that answers, when there is one: its citation and commit, which
    /// differs from the tip when an earlier row already covers the tip's inputs.
    pub(crate) row: Option<(String, String)>,
    pub(crate) at_unix_ms: i64,
}

/// A lane's announced non-verdict, held so that an unchanged repeat (a retry of
/// the same refusal, a re-resolution of the same suppression) is recorded
/// without waking the lane's thread again.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Standing {
    /// See [`observe`].
    identity: String,
    /// Whether it re-announces once per [`SILENCE_BOUND_MS`] while it stands. A
    /// suppression does not: it re-reports only when it lifts or its inputs
    /// change.
    reminds: bool,
    /// When it was first announced.
    since_ms: i64,
    /// When it last woke the thread.
    woke_ms: i64,
}

/// What an attempt was attempting, beyond its verdict: the inputs it would
/// have answered, once the contract resolved, and whether Cairn declined to
/// run them because the lane is suppressed.
#[derive(Clone, Debug)]
struct Attempted {
    inputs: Option<String>,
    suppressed: bool,
    event_id: String,
    /// The live subscriber remains owned through reporting and durable delivery.
    consumer_guard: Option<Arc<crate::fleet::CheckConsumerGuard>>,
}

impl Default for Attempted {
    fn default() -> Self {
        Self {
            inputs: None,
            suppressed: false,
            event_id: uuid::Uuid::new_v4().to_string(),
            consumer_guard: None,
        }
    }
}

/// An attempt as the announce step weighs it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Observed {
    /// A complete row, and whether it moved anything: see [`row_movement`].
    Row { moved: bool },
    /// An attempt without a verdict, by identity: see [`observe`].
    Unobserved { identity: String, reminds: bool },
    /// An attempt Cairn cancelled on purpose: see [`CadenceVerdict::Withdrawn`].
    Withdrawn,
}

/// What the announce step makes of an attempt's report: whether it is news to
/// the thread, in its bout or on its own. The row and the overview line are
/// recorded whichever it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wake {
    /// The report carries a change.
    Announce,
    /// Post that the non-verdict first announced at `since_ms` still stands.
    StillHeld { since_ms: i64 },
    /// Post nothing: the attempt is identical to the one before it.
    Quiet,
}

/// One line of the project overview's Main cadence section.
pub fn render_outcome_line(outcome: &LaneOutcome, now_ms: i64) -> String {
    let tip = outcome.tip.as_deref().map_or_else(
        || "an unresolved tip".to_string(),
        |tip| format!("`{}`", short_commit(tip)),
    );
    let mut line = format!(
        "- {} on {}: {} at {tip}, {} ago",
        outcome.check,
        outcome.platform,
        outcome.summary,
        age(now_ms, outcome.at_unix_ms)
    );
    if let Some((reference, commit)) = &outcome.row {
        line.push_str(&format!(" — {reference}"));
        if outcome.tip.as_deref() != Some(commit.as_str()) {
            line.push_str(&format!(
                " (the row on `{}`, whose inputs this tip shares)",
                short_commit(commit)
            ));
        }
    }
    line.push_str(".\n");
    line
}

/// The cadence slots: per project, one arm in flight and at most one queued;
/// per lane, one run in flight and at most one queued.
#[derive(Default)]
pub(crate) struct CadenceSlots {
    arming: HashMap<String, Arming>,
    lanes: HashMap<(String, LaneKey), LaneRun>,
    /// Questions a refused lane is waiting on to settle, so a lane refused by
    /// every pass against one debt gets one waiter, not one per pass.
    debts: HashSet<cairn_fleet::purpose::PurposeKey>,
    /// Per project, the tip whose checks contract could not be read: one
    /// outcome per tip, announced once and not read again until the tip moves.
    unreadable_contracts: HashMap<String, String>,
    /// Projects whose store could not resolve the default head: reported
    /// loudly once, and not again until it resolves or the runner restarts.
    unreadable_stores: HashSet<String>,
    /// Per project, the lanes the last restart cancelled that no pass has
    /// reported on since; see [`arm_at_boot`].
    interrupted: HashMap<String, Vec<Interruption>>,
    /// Each lane's last report, for the project overview.
    outcomes: HashMap<(String, LaneKey), LaneOutcome>,
    /// Each lane's restart streak, mirrored from its durable row so the
    /// project and executor pages render it without a read; see
    /// [`restart_streaks`].
    restart_streaks: HashMap<(String, LaneKey), restart_streaks::RestartStreak>,
    /// Each lane's standing non-verdict: the last it announced, until a
    /// complete row ends it. In memory like `outcomes`, so after a restart a
    /// lane's first non-verdict announces again.
    standing: HashMap<(String, LaneKey), Standing>,
    /// Extra filing notices share a project bound across its hosts and lanes.
    filing_notices: HashMap<String, i64>,
    /// Each notify thread's open bout: see [`bouts`].
    bouts: bouts::Bouts,
    /// Whether the startup default-advance catch-up has observed origin. Until
    /// it has, a pass must not fetch; see [`run_pass`].
    origin_observed: bool,
    /// The backstop's scheduling loop, once its deadline is stored; see
    /// [`backstop::wired`].
    backstop: Option<tokio::task::JoinHandle<()>>,
}

impl CadenceSlots {
    /// Reserve the old attempt before startup can offer this lane a new tip.
    fn adopt(&mut self, claim: &Claim, item_index: usize, boot_at: i64) -> bool {
        if cadence_claim_check(claim, item_index).is_err() {
            return false;
        }
        let key = (
            claim.project_id.clone(),
            (
                claim.check_names[item_index].clone(),
                claim.platform.clone(),
            ),
        );
        if let Some(run) = self.lanes.get(&key) {
            return run
                .adopted
                .as_ref()
                .is_some_and(|adopted| adopted.request_id == claim.request_id);
        }
        self.lanes.insert(
            key,
            LaneRun {
                adopted: Some(AdoptedLane {
                    request_id: claim.request_id.clone(),
                    machine: claim.machine.clone(),
                    adopted_at_unix_ms: boot_at,
                    awaiting_report: true,
                }),
                governing_revision: claim
                    .recording_plans
                    .get(item_index)
                    .and_then(|plan| {
                        serde_json::from_value::<
                                crate::execution::checks::CheckAdoptionRecordingPlan,
                            >(plan.clone())
                            .ok()
                    })
                    .map(|plan| plan.governing_revision),
                commit: claim.commit_sha.clone(),
                independent: false,
                armed_at_unix_ms: claim.granted_at_ms,
                queued: None,
            },
        );
        true
    }

    /// Claim the one waiter for `key`'s settlement. `false` when one is
    /// already waiting.
    fn watch_debt(&mut self, key: &cairn_fleet::purpose::PurposeKey) -> bool {
        self.debts.insert(key.clone())
    }

    fn debt_settled(&mut self, key: &cairn_fleet::purpose::PurposeKey) {
        self.debts.remove(key);
    }

    /// Whether `commit`'s contract is still to be read: `false` once that
    /// exact tip's was found unreadable.
    fn contract_owed(&self, project_id: &str, commit: &str) -> bool {
        self.unreadable_contracts
            .get(project_id)
            .is_none_or(|tip| tip != commit)
    }

    fn contract_read(&mut self, project_id: &str, commit: &str, readable: bool) {
        if readable {
            self.unreadable_contracts.remove(project_id);
        } else {
            self.unreadable_contracts
                .insert(project_id.to_string(), commit.to_string());
        }
    }

    /// Record that `project_id`'s store could not resolve its default head.
    /// `true` on the first such pass since it last resolved.
    fn store_unreadable(&mut self, project_id: &str) -> bool {
        self.unreadable_stores.insert(project_id.to_string())
    }

    /// Record that `project_id`'s store resolved its default head. `true` when
    /// it had been reported unreadable.
    fn store_resolved(&mut self, project_id: &str) -> bool {
        self.unreadable_stores.remove(project_id)
    }

    /// Hold `interruption` for the next pass to cite. A lane holds one: a later
    /// cancel replaces an earlier one nothing cited.
    fn interrupted(&mut self, project_id: &str, interruption: Interruption) {
        let lanes = self.interrupted.entry(project_id.to_string()).or_default();
        lanes.retain(|held| {
            held.check != interruption.check || held.platform != interruption.platform
        });
        lanes.push(interruption);
    }

    /// Take the restart citation `lane` holds, once.
    fn take_interruption(&mut self, project_id: &str, lane: &CadenceLane) -> Option<Interruption> {
        let lanes = self.interrupted.get_mut(project_id)?;
        let index = lanes
            .iter()
            .position(|held| held.check == lane.check && held.platform == lane.platform)?;
        let taken = lanes.remove(index);
        if lanes.is_empty() {
            self.interrupted.remove(project_id);
        }
        Some(taken)
    }

    /// Drop the restart citations of lanes the tip no longer declares: no lane
    /// will report on them, so they would otherwise be re-armed forever.
    fn forget_undeclared_interruptions(&mut self, project_id: &str, declared: &[CadenceLane]) {
        let Some(lanes) = self.interrupted.get_mut(project_id) else {
            return;
        };
        lanes.retain(|held| {
            declared
                .iter()
                .any(|lane| lane.check == held.check && lane.platform == held.platform)
        });
        if lanes.is_empty() {
            self.interrupted.remove(project_id);
        }
    }

    fn set_restart_streak(&mut self, streak: restart_streaks::RestartStreak) {
        self.restart_streaks.insert(streak.key(), streak);
    }

    fn restart_streak(
        &self,
        project_id: &str,
        lane: &CadenceLane,
    ) -> Option<&restart_streaks::RestartStreak> {
        self.restart_streaks
            .get(&(project_id.to_string(), lane.key()))
    }

    /// `project_id`'s restart streaks, in lane order.
    fn restart_streaks(&self, project_id: &str) -> Vec<restart_streaks::RestartStreak> {
        let mut streaks: Vec<_> = self
            .restart_streaks
            .iter()
            .filter(|((project, _), _)| project == project_id)
            .map(|(_, streak)| streak.clone())
            .collect();
        streaks.sort_by(|a, b| (&a.check, &a.platform).cmp(&(&b.check, &b.platform)));
        streaks
    }

    /// Record what a lane last reported, replacing its earlier report.
    fn settled(&mut self, project_id: &str, outcome: LaneOutcome) {
        let key = (outcome.check.clone(), outcome.platform.clone());
        self.outcomes.insert((project_id.to_string(), key), outcome);
    }

    /// Drop the last reports of lanes the tip no longer declares, so the
    /// overview never lists a lane that will not report again.
    fn forget_undeclared_outcomes(&mut self, project_id: &str, declared: &[CadenceLane]) {
        let kept = |(project, (check, platform)): &(String, LaneKey)| {
            project != project_id
                || declared
                    .iter()
                    .any(|lane| &lane.check == check && &lane.platform == platform)
        };
        self.outcomes.retain(|key, _| kept(key));
        self.standing.retain(|key, _| kept(key));
    }

    /// What the announce step makes of `observed` on `lane`. A complete row is
    /// news when it moved something ([`row_movement`]), and when it is the
    /// first row after a standing non-verdict, which it ends; otherwise it is
    /// quiet, however long after its predecessor it ran. A non-verdict is news
    /// when it is not the one standing, and becomes the one standing; while it
    /// stands unchanged it is news again only once per [`SILENCE_BOUND_MS`],
    /// and only if it reminds. A withdrawal is never news and leaves whatever
    /// stands untouched: it neither ends a standing non-verdict nor replaces
    /// it, so the same non-verdict after it is still the one standing.
    fn wake(&mut self, project_id: &str, lane: &CadenceLane, observed: Observed, now: i64) -> Wake {
        let key = (project_id.to_string(), lane.key());
        match observed {
            Observed::Withdrawn => Wake::Quiet,
            Observed::Row { moved } => {
                let ended = self.standing.remove(&key).is_some();
                if ended || moved {
                    Wake::Announce
                } else {
                    Wake::Quiet
                }
            }
            Observed::Unobserved { identity, reminds } => match self.standing.get_mut(&key) {
                Some(standing) if standing.identity == identity => {
                    if standing.reminds && now - standing.woke_ms >= SILENCE_BOUND_MS {
                        standing.woke_ms = now;
                        Wake::StillHeld {
                            since_ms: standing.since_ms,
                        }
                    } else {
                        Wake::Quiet
                    }
                }
                _ => {
                    self.standing.insert(
                        key,
                        Standing {
                            identity,
                            reminds,
                            since_ms: now,
                            woke_ms: now,
                        },
                    );
                    Wake::Announce
                }
            },
        }
    }

    /// A complete row already answers `lane`'s inputs, so whatever non-verdict
    /// stood on it no longer does.
    fn answered(&mut self, project_id: &str, lane: &CadenceLane) {
        self.standing.remove(&(project_id.to_string(), lane.key()));
    }

    fn outcomes(&self, project_id: &str) -> Vec<LaneOutcome> {
        let mut outcomes: Vec<LaneOutcome> = self
            .outcomes
            .iter()
            .filter(|((project, _), _)| project == project_id)
            .map(|(_, outcome)| outcome.clone())
            .collect();
        outcomes.sort_by(|a, b| (&a.check, &a.platform).cmp(&(&b.check, &b.platform)));
        outcomes
    }

    /// Ask for an arm. Returns `true` when the caller must start one;
    /// otherwise the request was folded into the single queued successor,
    /// which runs every lane either request named.
    fn request(
        &mut self,
        project_id: &str,
        branch: &str,
        reason: impl Into<Reason>,
        scope: LaneScope,
        now: i64,
    ) -> bool {
        let reason = reason.into();
        match self.arming.get_mut(project_id) {
            Some(arming) => {
                arming.queued = Some(match arming.queued.take() {
                    Some((queued, queued_scope)) => {
                        (queued.join(reason), queued_scope.union(scope))
                    }
                    None => (reason, scope),
                });
                false
            }
            None => {
                self.arming.insert(
                    project_id.to_string(),
                    Arming {
                        branch: branch.to_string(),
                        armed_at_unix_ms: now,
                        queued: None,
                    },
                );
                true
            }
        }
    }

    /// An arm ended. Returns the queued successor's trigger and scope, keeping
    /// the slot held for it, or releases the slot when nothing queued.
    fn finish(&mut self, project_id: &str, now: i64) -> Option<(Reason, LaneScope)> {
        let arming = self.arming.get_mut(project_id)?;
        match arming.queued.take() {
            Some(next) => {
                arming.armed_at_unix_ms = now;
                Some(next)
            }
            None => {
                self.arming.remove(project_id);
                None
            }
        }
    }

    /// Offer `tip` to `lane`. Returns `true` when the caller must start the
    /// lane's run; otherwise the lane is busy and `tip` becomes its one queued
    /// successor, replacing an older queued tip. Another lane's run never
    /// enters into it. Either way the lane is armed into its thread's bout,
    /// which a busy lane's queued run keeps open.
    ///
    /// A Workspace offer of the tip and revision the lane already holds adds
    /// nothing, unless it owes independent coverage that no evaluation of that
    /// tip owes yet: a queued one is upgraded in place, and a running ordinary
    /// one gets an independent successor, since what an ordinary evaluation
    /// finds covered is no proof of independent coverage.
    fn offer(
        &mut self,
        lane: &CadenceLane,
        tip: &Tip,
        reason: impl Into<Reason>,
        now: i64,
    ) -> bool {
        let reason = reason.into();
        let key = (tip.project_id.clone(), lane.key());
        if matches!(
            tip.governing_revision,
            ConfigRevision::WorkspaceCommit { .. }
        ) {
            if let Some(run) = self.lanes.get_mut(&key) {
                match run.queued.as_mut() {
                    Some((queued, queued_tip)) if queued_tip == tip => {
                        // Two ordinary offers keep the queued reason; one
                        // that owes independent coverage joins, so neither
                        // the obligation nor the ordinary trigger is lost.
                        if queued.independent || reason.independent {
                            *queued = queued.join(reason);
                        }
                        return false;
                    }
                    None if run.commit == tip.commit
                        && run.governing_revision.as_ref() == Some(&tip.governing_revision)
                        && (run.independent || !reason.independent) =>
                    {
                        return false;
                    }
                    _ => {}
                }
            }
        }
        self.bouts
            .armed(&tip.project_id, &lane.notify, lane.key(), &tip.commit);
        match self.lanes.get_mut(&key) {
            Some(run) => {
                let reason = run
                    .queued
                    .as_ref()
                    .map_or(reason, |(queued, _)| queued.join(reason));
                run.queued = Some((reason, tip.clone()));
                false
            }
            None => {
                self.lanes.insert(
                    key,
                    LaneRun {
                        adopted: None,
                        governing_revision: Some(tip.governing_revision.clone()),
                        commit: tip.commit.clone(),
                        independent: reason.independent,
                        armed_at_unix_ms: now,
                        queued: None,
                    },
                );
                true
            }
        }
    }

    /// The bouts of `project_id` ready to tell their threads: see
    /// [`bouts::Bouts::due`]. An arm resolving a newer tip holds them, since
    /// its lanes join them.
    fn due_bouts(&mut self, project_id: &str, now: i64) -> Vec<bouts::Telling> {
        let arming = self.arming.contains_key(project_id);
        self.bouts.due(project_id, arming, now)
    }

    /// A lane's run ended. Returns its queued successor, keeping the slot held
    /// for it, or releases the slot when nothing queued, which settles the
    /// lane in its bout.
    fn lane_finished(
        &mut self,
        project_id: &str,
        lane: &CadenceLane,
        now: i64,
    ) -> Option<(Reason, Tip)> {
        let key = (project_id.to_string(), lane.key());
        let run = self.lanes.get_mut(&key)?;
        match run.queued.take() {
            Some((reason, tip)) => {
                run.adopted = None;
                run.commit = tip.commit.clone();
                run.governing_revision = Some(tip.governing_revision.clone());
                run.independent = reason.independent;
                run.armed_at_unix_ms = now;
                Some((reason, tip))
            }
            None => {
                self.lanes.remove(&key);
                self.bouts.released(project_id, &lane.key());
                None
            }
        }
    }

    fn in_flight(&self, project_id: &str) -> Option<InFlight> {
        let resolving = self
            .arming
            .get(project_id)
            .map(|arming| (arming.branch.clone(), arming.armed_at_unix_ms));
        let mut lanes: Vec<LaneInFlight> = self
            .lanes
            .iter()
            .filter(|((project, _), _)| project == project_id)
            .map(|((_, (check, platform)), run)| LaneInFlight {
                check: check.clone(),
                platform: platform.clone(),
                commit: run.commit.clone(),
                armed_at_unix_ms: run.armed_at_unix_ms,
                queued: run.queued.is_some(),
                adopted: run.adopted.clone(),
            })
            .collect();
        lanes.sort_by(|a, b| (&a.check, &a.platform).cmp(&(&b.check, &b.platform)));
        (resolving.is_some() || !lanes.is_empty()).then(|| InFlight {
            resolving,
            lanes,
            rearming: self
                .interrupted
                .get(project_id)
                .cloned()
                .unwrap_or_default(),
        })
    }
}

/// The cadence work armed for `project_id` right now, if any: an arm resolving
/// the tip, each lane's run, and the restart-cancelled passes they re-arm.
/// While a lane runs the store holds no row of its for the new tip, so this is
/// what tells "pending" from "never ran" (CAIRN-3823).
pub fn in_flight(orch: &Orchestrator, project_id: &str) -> Option<InFlight> {
    let mut flight = orch.main_cadence.lock().unwrap().in_flight(project_id)?;
    for lane in &mut flight.lanes {
        if let Some(adopted) = &mut lane.adopted {
            adopted.awaiting_report =
                orch.fleet
                    .purpose_owes(&cairn_fleet::purpose::PurposeKey::main_cadence(
                        project_id,
                        &lane.check,
                        &lane.platform,
                    ));
        }
    }
    Some(flight)
}

/// The same debt clause appears on the project overview and the machine page.
pub fn render_adopted_lane(lane: &LaneInFlight) -> Option<String> {
    let adopted = lane.adopted.as_ref()?;
    let status = if adopted.awaiting_report {
        format!(
            "awaiting adoption on {} since {}; the lane re-arms when the machine reports or is removed; the operator may authorize the overlap (authorize_overlap)",
            adopted.machine,
            stamp(lane.armed_at_unix_ms)
        )
    } else {
        format!(
            "running on {} since {}",
            adopted.machine,
            stamp(lane.armed_at_unix_ms)
        )
    };
    Some(format!(
        "- {} on {} at `{}`: {status}; adopted from the previous runner at {} (request {}). Live output streaming is not reattached; the output tail arrives with the result.{}\n",
        lane.check,
        lane.platform,
        short_commit(&lane.commit),
        stamp(adopted.adopted_at_unix_ms),
        adopted.request_id,
        if lane.queued {
            " One successor is queued for the current tip."
        } else {
            ""
        },
    ))
}

/// Each restart streak `project_id` holds, as its incident line, in lane
/// order: what the project overview's Main cadence section lists.
pub fn restart_streak_lines(orch: &Orchestrator, project_id: &str) -> Vec<String> {
    let streaks = orch
        .main_cadence
        .lock()
        .unwrap()
        .restart_streaks(project_id);
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let now = now_ms();
    streaks
        .iter()
        .map(|streak| restart_streaks::render(streak, now, &names))
        .collect()
}

/// The restart streaks whose cancelled passes ran on `executor_id`, for that
/// machine's page: the same lines the project overview lists.
pub fn render_machine_restart_streaks(orch: &Orchestrator, executor_id: &str) -> String {
    let mut streaks: Vec<_> = orch
        .main_cadence
        .lock()
        .unwrap()
        .restart_streaks
        .values()
        .filter(|streak| streak.ran_on(executor_id))
        .cloned()
        .collect();
    if streaks.is_empty() {
        return String::new();
    }
    streaks.sort_by_key(restart_streaks::RestartStreak::key);
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let now = now_ms();
    let mut out = String::from(
        "## Main cadence restart-cancel streaks\n\nLanes whose passes on this machine runner restarts keep cancelling; each clears with the lane's next complete row.\n\n",
    );
    for streak in &streaks {
        out.push_str(&format!(
            "- {}\n",
            restart_streaks::render(streak, now, &names)
        ));
    }
    out.push('\n');
    out
}

pub fn render_machine_adoptions(orch: &Orchestrator, machine: &str) -> String {
    let projects: BTreeSet<_> = orch
        .main_cadence
        .lock()
        .unwrap()
        .lanes
        .keys()
        .map(|(project, _)| project.clone())
        .collect();
    let mut lines = String::new();
    for project in projects {
        if let Some(flight) = in_flight(orch, &project) {
            for lane in flight.lanes {
                if lane
                    .adopted
                    .as_ref()
                    .is_some_and(|adopted| adopted.machine == machine)
                {
                    if let Some(line) = render_adopted_lane(&lane) {
                        lines.push_str(&line);
                    }
                }
            }
        }
    }
    if lines.is_empty() {
        lines
    } else {
        format!("## Adopted main cadence lanes\n\n{lines}\n")
    }
}

/// Each lane's last report for `project_id` since this runner started, in lane
/// order.
pub fn last_outcomes(orch: &Orchestrator, project_id: &str) -> Vec<LaneOutcome> {
    orch.main_cadence.lock().unwrap().outcomes(project_id)
}

/// Arm every lane for the project's default branch. Calling this on every
/// observed advance is intended: requests coalesce into the running arm's one
/// queued successor, and each lane folds the tip into its own.
pub(crate) fn spawn(
    orch: &Orchestrator,
    project_id: String,
    repo_path: String,
    default_branch: String,
    trigger: Trigger,
) {
    arm(
        orch,
        project_id,
        repo_path,
        default_branch,
        trigger.into(),
        LaneScope::All,
    );
}

fn arm(
    orch: &Orchestrator,
    project_id: String,
    repo_path: String,
    default_branch: String,
    reason: Reason,
    scope: LaneScope,
) {
    let start = orch.main_cadence.lock().unwrap().request(
        &project_id,
        &default_branch,
        reason,
        scope.clone(),
        now_ms(),
    );
    if !start {
        return;
    }
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let (mut reason, mut scope) = (reason, scope);
        loop {
            let settle = if reason.trigger == Trigger::Startup {
                BOOT_SETTLE_WINDOW
            } else {
                SETTLE_WINDOW
            };
            tokio::time::sleep(settle).await;
            // Supervised, so a panicking arm still releases the slot and is
            // announced rather than holding the project's cadence forever.
            let pass = cairn_common::task::spawn({
                let orch = orch.clone();
                let project_id = project_id.clone();
                let repo_path = repo_path.clone();
                let default_branch = default_branch.clone();
                let scope = scope.clone();
                async move {
                    run_pass(
                        &orch,
                        &project_id,
                        &repo_path,
                        &default_branch,
                        reason,
                        &scope,
                    )
                    .await
                }
            })
            .await;
            let failure = match pass {
                Ok(Ok(())) => None,
                Ok(Err(failure)) => Some(failure),
                Err(join) => Some(PassFailure::from(format!(
                    "the cadence pass panicked: {join}"
                ))),
            };
            if let Some(PassFailure { cause, level }) = failure {
                log::log!(
                    level,
                    "main cadence pass for project {project_id} failed: {cause}"
                );
                announce_pass_failure(&orch, &project_id, &scope, &cause).await;
            }
            let next = orch
                .main_cadence
                .lock()
                .unwrap()
                .finish(&project_id, now_ms());
            match next {
                Some((next, next_scope)) => (reason, scope) = (next, next_scope),
                None => break,
            }
        }
        // The arm no longer holds back a bout whose lanes all settled.
        deliver_bouts(&orch, &project_id).await;
    });
}

/// Run `lane` on `tip`, then on each successor queued for it while it ran.
fn start_lane(orch: &Orchestrator, tip: Tip, lane: CadenceLane, reason: Reason) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let (mut tip, mut reason) = (tip, reason);
        loop {
            // Supervised, so a panicking run still releases the lane's slot
            // and is announced rather than holding the lane forever.
            let run = cairn_common::task::spawn({
                let orch = orch.clone();
                let tip = tip.clone();
                let lane = lane.clone();
                async move { run_lane(&orch, &tip, &lane, reason).await }
            })
            .await;
            if let Err(join) = run {
                let cause = format!("the cadence lane panicked: {join}");
                log::error!(
                    "main cadence {} on {} for project {}: {cause}",
                    lane.check,
                    lane.platform,
                    tip.project_id
                );
                announce_lane_death(&orch, &tip, &lane, cause).await;
            }
            if orch.fleet.runner_stopping_since().is_some() {
                break;
            }
            let next =
                orch.main_cadence
                    .lock()
                    .unwrap()
                    .lane_finished(&tip.project_id, &lane, now_ms());
            match next {
                Some((next, next_tip)) => (reason, tip) = (next, next_tip),
                None => break,
            }
        }
        deliver_bouts(&orch, &tip.project_id).await;
    });
}

/// Arm every local project's cadence: the launch-time repair edge, and each
/// heartbeat tick.
pub(crate) async fn spawn_all_current(orch: &Orchestrator, reason: impl Into<Reason>) {
    if let Err(error) = arm_all_current(orch, reason.into()).await {
        log::warn!("main cadence project scan failed: {error}");
    }
}

/// [`spawn_all_current`], answering whether every database's projects were
/// enumerated and handed to their arms. A Workspace project whose published
/// configuration moved is armed as [`Trigger::ConfigChanged`], keeping what
/// `reason` owes.
async fn arm_all_current(orch: &Orchestrator, reason: Reason) -> Result<(), String> {
    let mut failures = Vec::new();
    for db in orch.db.all_dbs().await {
        incident_sources::retry(orch, &db).await;
        retry_incident_intents(orch, &db).await;
        let projects = db
            .query_all(
                "SELECT id, repo_path, default_branch FROM projects WHERE repo_path != '' AND default_branch IS NOT NULL",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await;
        match projects {
            Ok(projects) => {
                for (project_id, repo_path, default_branch) in projects {
                    let selected =
                        match crate::config::project_source_context::ProjectSourceContext::load_in(
                            &db,
                            &orch.config_dir,
                            &project_id,
                        )
                        .await
                        {
                            Ok(context) if context.is_workspace() => {
                                match config_publication::reconcile(orch, &db, &project_id).await {
                                    Ok(Some(_)) => reason.join(Trigger::ConfigChanged.into()),
                                    Ok(None) => reason,
                                    Err(error) => {
                                        log::error!(
                                            "Workspace cadence reconciliation failed for {project_id}: {error}"
                                        );
                                        // The normal pass strictly reloads selected HEAD and
                                        // announces failure. No cursor is consumed and no
                                        // last-good configuration becomes an execution source.
                                        reason
                                    }
                                }
                            }
                            Ok(_) => reason,
                            Err(error) => {
                                log::error!(
                                    "Cadence config source unavailable for {project_id}: {error}"
                                );
                                reason
                            }
                        };
                    arm(
                        orch,
                        project_id,
                        repo_path,
                        default_branch,
                        selected,
                        LaneScope::All,
                    );
                }
            }
            Err(error) => failures.push(error.to_string()),
        }
    }
    match failures.is_empty() {
        true => Ok(()),
        false => Err(failures.join("; ")),
    }
}

fn cadence_claim_check(claim: &Claim, index: usize) -> Result<&str, String> {
    if claim.check_names.len() != claim.input_hashes.len() || index >= claim.check_names.len() {
        return Err(format!(
            "cadence adoption {} has invalid item {index}: {} checks and {} hashes",
            claim.request_id,
            claim.check_names.len(),
            claim.input_hashes.len()
        ));
    }
    Ok(&claim.check_names[index])
}

fn verify_adoption_inputs(claim: &Claim, index: usize, rebuilt: &str) -> Result<(), String> {
    cadence_claim_check(claim, index)?;
    if claim.input_hashes[index] == rebuilt {
        Ok(())
    } else {
        Err(format!(
            "cannot adopt request {} at {}: granted input hash {} differs from rebuilt input hash {rebuilt}",
            claim.request_id, claim.commit_sha, claim.input_hashes[index]
        ))
    }
}

/// The decision must commit before any Cancel or held-result acknowledgement.
/// Store failures leave the debt intact and retry; they are not evidence of loss.
async fn lose_adoption(orch: &Orchestrator, claim: &Claim, checks: &[String], cause: &str) {
    loop {
        match try_lose_adoption(orch, claim, checks, cause).await {
            Ok(()) => return,
            Err(error) => {
                log::error!(
                    "main cadence adoption {} cannot durably record loss: {error}; retaining the debt and retrying",
                    claim.request_id
                );
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

fn adoption_interruptions(claim: &Claim, checks: &[String]) -> Vec<Interruption> {
    checks
        .iter()
        .map(|check| Interruption {
            check: check.clone(),
            platform: claim.platform.clone(),
            commit: claim.commit_sha.clone(),
            // The durable timestamp is stable across abrupt-stop resends.
            stopped_at_unix_ms: claim.stopped_at_ms.unwrap_or(claim.updated_ms),
            executor_id: Some(claim.executor_id.clone()),
            // An adoption is lost in the boot after the restart that left it
            // to be adopted, so that boot is the restart that cost the pass.
            cancelled_by: restart_streaks::RestartStamp::current(),
        })
        .collect()
}

/// Persist cadence repair before fleet loss makes the claim terminal or releases
/// its binding. Boot must find the repair even if its open-claim scan runs later.
pub(crate) async fn record_adoption_interruptions(
    db: &LocalDb,
    claim: &Claim,
    checks: &[String],
) -> Result<(), String> {
    for interruption in adoption_interruptions(claim, checks) {
        record_interruption(db, &claim.project_id, &interruption).await?;
        // Counted here, at the loss's own settlement edge, since a loss after
        // the boot's scan reaches no boot transfer; the citation that follows
        // may be consumed by a report before any boot reads it. Idempotent,
        // so the boot that does read it back counts it once.
        restart_streaks::record(db, None, &claim.project_id, &interruption, None, now_ms()).await?;
    }
    Ok(())
}

/// One settlement attempt, also used by the serial unbound-result dispatcher.
/// A store failure must yield to its retry queue, not block unrelated results.
pub(crate) async fn try_lose_adoption(
    orch: &Orchestrator,
    claim: &Claim,
    checks: &[String],
    cause: &str,
) -> Result<(), String> {
    let current =
        check_lane_adoptions::lookup(&orch.db.local, &claim.request_id, &claim.attempt_id)
            .await
            .map_err(|error| error.to_string())?;
    if current
        .as_ref()
        .is_some_and(|current| current.state == "recorded")
    {
        return Ok(());
    }
    let already_lost = current
        .as_ref()
        .is_some_and(|current| current.state == "lost");
    record_adoption_interruptions(&orch.db.local, claim, checks).await?;
    if !already_lost {
        check_lane_adoptions::settle_failure(
            &orch.db.local,
            &claim.request_id,
            &claim.attempt_id,
            "lost",
            cause,
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    for interruption in adoption_interruptions(claim, checks) {
        restart_streaks::refresh(
            orch,
            &claim.project_id,
            &interruption.check,
            &interruption.platform,
        )
        .await;
        orch.main_cadence
            .lock()
            .unwrap()
            .interrupted(&claim.project_id, interruption);
    }
    if !already_lost {
        orch.fleet
            .cancel_adopted(&claim.request_id, &claim.attempt_id, &claim.executor_id);
    }
    let cause = current
        .as_ref()
        .filter(|current| current.state == "lost")
        .and_then(|current| current.evidence.as_deref())
        .unwrap_or(cause);
    log::warn!(
        "main cadence adoption {} on {} lost: {cause}",
        claim.request_id,
        claim.machine
    );
    Ok(())
}

async fn adoption_tip(
    orch: &Orchestrator,
    claim: &Claim,
    index: usize,
) -> Result<(Tip, CadenceLane), String> {
    let check = cadence_claim_check(claim, index)?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &claim.project_id)
        .await
        .map_err(|e| e.to_string())?;
    let (repo_path, default_branch) = db
        .query_all(
            "SELECT repo_path, default_branch FROM projects WHERE id = ?1",
            (claim.project_id.clone(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .next()
        .ok_or_else(|| format!("adoption project {} no longer exists", claim.project_id))?;
    let recording = claim
        .recording_plans
        .get(index)
        .ok_or("cadence adoption has no recording plan")?;
    let recording: crate::execution::checks::CheckAdoptionRecordingPlan =
        serde_json::from_value(recording.clone())
            .map_err(|e| format!("invalid cadence recording plan: {e}"))?;
    let governing_revision = recording.governing_revision;
    let question = match &governing_revision {
        ConfigRevision::WorkspaceCommit { sha, .. } => format!("{}:{sha}", claim.commit_sha),
        _ => claim.commit_sha.clone(),
    };
    let declared = tip_lanes(&orch.main_cadence, &claim.project_id, &question, || {
        crate::execution::checks::load_checks_contract_at_revision(
            &db,
            &orch.config_dir,
            &claim.project_id,
            Path::new(&repo_path),
            &claim.commit_sha,
            &governing_revision,
        )
    })
    .await?;
    let lane = declared
        .into_iter()
        .find(|lane| lane.check == check && lane.platform == claim.platform)
        .ok_or_else(|| {
            format!(
                "{} on {} is not declared at {}",
                check, claim.platform, claim.commit_sha
            )
        })?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let repository = cairn_core_base::jj::coordinate_repository_with_default(
        &jj,
        &orch.config_dir,
        Path::new(&repo_path),
        Some(&default_branch),
    )?;
    Ok((
        Tip {
            project_id: claim.project_id.clone(),
            project_key: project_key(&db, &claim.project_id).await?,
            repo_path,
            default_branch,
            repository,
            commit: claim.commit_sha.clone(),
            governing_revision,
            cache_capture: None,
        },
        lane,
    ))
}

fn cadence_waiter_indices(claim: &Claim, waiters: &[Waiter]) -> Result<Vec<usize>, String> {
    let mut indices = BTreeSet::new();
    for waiter in waiters.iter().filter(|waiter| waiter.is_cadence_adopter()) {
        let check = cadence_claim_check(claim, waiter.item_index)?;
        if waiter.request_id != claim.request_id
            || waiter.attempt_id != claim.attempt_id
            || waiter.check_name != check
        {
            return Err(format!(
                "cadence waiter for {} does not match physical request {} item {}",
                waiter.check_name, claim.request_id, waiter.item_index
            ));
        }
        indices.insert(waiter.item_index);
    }
    Ok(indices.into_iter().collect())
}

fn reserve_adoption_slots(
    orch: &Orchestrator,
    claim: &Claim,
    indices: &[usize],
) -> Result<(), String> {
    let mut slots = orch.main_cadence.lock().unwrap();
    for index in indices {
        if !slots.adopt(claim, *index, now_ms()) {
            return Err(format!(
                "another physical request owns {} on {}",
                claim.check_names[*index], claim.platform
            ));
        }
    }
    Ok(())
}

fn finish_adoption_slots(orch: &Orchestrator, claim: &Claim, indices: &[usize]) {
    if orch.fleet.runner_stopping_since().is_some() {
        return;
    }
    for index in indices {
        let key = (
            claim.project_id.clone(),
            (claim.check_names[*index].clone(), claim.platform.clone()),
        );
        let queued = {
            let mut slots = orch.main_cadence.lock().unwrap();
            if !slots
                .lanes
                .get(&key)
                .and_then(|run| run.adopted.as_ref())
                .is_some_and(|adopted| adopted.request_id == claim.request_id)
            {
                continue;
            }
            slots.lanes.remove(&key).and_then(|run| run.queued)
        };
        if let Some((trigger, tip)) = queued {
            arm(
                orch,
                tip.project_id,
                tip.repo_path,
                tip.default_branch,
                trigger,
                LaneScope::Only(BTreeSet::from([key.1])),
            );
        }
    }
}

/// One physical recorder per item, then fan out the resulting observations to
/// cadence consumers. Manual/review siblings retain their original sealed plans.
pub(crate) async fn adopt_check_batch(orch: &Orchestrator, claim: &Claim, waiters: Vec<Waiter>) {
    let indices = match cadence_waiter_indices(claim, &waiters) {
        Ok(indices) => indices,
        Err(error) => {
            let checks: Vec<_> = waiters
                .iter()
                .filter(|w| w.consumer == "main_cadence")
                .map(|w| w.check_name.clone())
                .collect();
            lose_adoption(orch, claim, &checks, &error).await;
            return;
        }
    };
    if indices.is_empty() {
        return;
    }
    let checks: Vec<_> = indices
        .iter()
        .map(|i| claim.check_names[*i].clone())
        .collect();
    if let Err(error) = reserve_adoption_slots(orch, claim, &indices) {
        lose_adoption(orch, claim, &checks, &error).await;
        finish_adoption_slots(orch, claim, &indices);
        return;
    }
    let work = cairn_common::task::spawn({
        let orch = orch.clone();
        let claim = claim.clone();
        let indices = indices.clone();
        async move { record_adopted_batch(&orch, &claim, &indices).await }
    })
    .await;
    let error = match work {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(error),
        Err(error) => Some(format!("cadence batch adopter panicked: {error}")),
    };
    if let Some(error) = error {
        lose_adoption(orch, claim, &checks, &error).await;
    }
    finish_adoption_slots(orch, claim, &indices);
}

async fn current_cadence_item_waiters(
    orch: &Orchestrator,
    claim: &Claim,
    index: usize,
) -> Vec<Waiter> {
    loop {
        match check_lane_adoptions::waiters(&orch.db.local, &claim.request_id, &claim.attempt_id)
            .await
        {
            Ok(waiters) => {
                return waiters
                    .into_iter()
                    .filter(|waiter| waiter.item_index == index && waiter.is_cadence_adopter())
                    .collect();
            }
            Err(error) => {
                log::error!(
                    "cannot read current cadence consumers for {}: {error}; retaining the result and retrying",
                    claim.request_id
                );
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

async fn record_adopted_batch(
    orch: &Orchestrator,
    claim: &Claim,
    indices: &[usize],
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &claim.project_id)
        .await
        .map_err(|e| e.to_string())?;
    let mut cadence = Vec::new();
    for index in indices {
        let (tip, lane) = adoption_tip(orch, claim, *index).await?;
        let contract =
            resolve_lane_contract(orch, db.clone(), &tip.context(Trigger::Startup), &lane).await?;
        verify_adoption_inputs(claim, *index, &contract.context.input_hash)?;
        cadence.push((*index, tip, lane));
    }
    log::info!(
        "main cadence adopting physical request {} on {} at original commit {} ({} suites, {} cadence lanes)",
        claim.request_id,
        claim.machine,
        claim.commit_sha,
        claim.check_names.len(),
        cadence.len()
    );
    let mut observations = Vec::new();
    for index in 0..claim.check_names.len() {
        let result = execute_adopted_check_item(orch, db.clone(), claim, index).await?;
        if let Some(left) = result.left_running {
            for (_, tip, lane) in &cadence {
                report_lane(
                    orch,
                    &db,
                    &tip.project_id,
                    &tip.project_key,
                    Some(&tip.repository),
                    lane,
                    Some(&tip.commit),
                    CadenceVerdict::AwaitingAdoption {
                        machine: left.machine.clone(),
                        request_id: left.request_id.clone(),
                        stopped_at_unix_ms: i64::try_from(left.stopped_at_ms).unwrap_or(i64::MAX),
                    },
                    &Attempted::default(),
                )
                .await;
            }
            return Ok(());
        }
        let id = result.observation_id.ok_or_else(|| {
            format!(
                "adopted request {} suite {} recorded no observation: {:?}",
                claim.request_id, claim.check_names[index], result.no_verdict
            )
        })?;
        observations.push(id);
    }
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    'cadence: for (index, tip, lane) in cadence {
        let row = loop {
            if current_cadence_item_waiters(orch, claim, index)
                .await
                .is_empty()
            {
                continue 'cadence;
            }
            match load_row(&db, &tip.project_key, &observations[index], &names).await {
                Ok(row) => break row,
                Err(error) => {
                    log::error!(
                        "adopted observation {} could not be read: {error}; retaining the debt and retrying before delivery",
                        observations[index]
                    );
                    tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
                }
            }
        };
        let verdict = lane.verdict.classify(row);
        let attempted = Attempted {
            inputs: Some(claim.input_hashes[index].clone()),
            ..Default::default()
        };
        loop {
            if current_cadence_item_waiters(orch, claim, index)
                .await
                .is_empty()
            {
                continue 'cadence;
            }
            match try_report_lane(
                orch,
                &db,
                &tip.project_id,
                &tip.project_key,
                Some(&tip.repository),
                &lane,
                Some(&tip.commit),
                verdict.clone(),
                &attempted,
            )
            .await
            {
                Ok(()) => break,
                Err(error) => {
                    log::error!(
                        "adopted cadence report failed: {error}; retaining the waiter and retrying before acknowledgement"
                    );
                    tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
                }
            }
        }
        let mut confirmed = HashSet::new();
        loop {
            let pending = current_cadence_item_waiters(orch, claim, index)
                .await
                .into_iter()
                .find(|waiter| !confirmed.contains(&waiter.consumer_ref));
            let Some(waiter) = pending else { break };
            // Re-read after every failed delivery: a concurrent withdrawal is
            // terminal evidence, not a reason to retry an obsolete receipt.
            match orch
                .fleet
                .deliver_check_waiter(&waiter, &observations[index])
                .await
            {
                Ok(()) => {
                    confirmed.insert(waiter.consumer_ref);
                }
                Err(error) => {
                    // The receipt may already be delivered while the physical
                    // claim write failed. Only successful API completion proves
                    // its finalization edge ran; retry delivered receipts too.
                    log::error!(
                        "could not durably deliver adopted cadence waiter {}: {error}; retaining the debt and retrying",
                        waiter.consumer_ref
                    );
                    if let crate::execution::cache::ObservationWriteError::Refused(_) = &error {
                        return Err(error.to_string());
                    }
                    #[cfg(test)]
                    crate::execution::checks::notify_adoption_retry(
                        &observations[index],
                        &error.to_string(),
                    );
                    tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
                }
            }
        }
    }
    Ok(())
}

async fn adopt_at_boot(orch: &Orchestrator) {
    orch.fleet.await_restart_adoptions_loaded().await;
    let claims = match check_lane_adoptions::open(&orch.db.local).await {
        Ok(claims) => claims,
        Err(error) => {
            log::error!(
                "main cadence cannot load check_lane_adoptions at boot: {error}; remote lanes cannot be adopted"
            );
            return;
        }
    };
    let mut batches = Vec::new();
    for claim in claims {
        let waiters = loop {
            match check_lane_adoptions::waiters(
                &orch.db.local,
                &claim.request_id,
                &claim.attempt_id,
            )
            .await
            {
                Ok(waiters) => break waiters,
                Err(error) => {
                    log::error!(
                        "main cadence cannot read check adoption waiters for {}: {error}; retaining the debt and retrying",
                        claim.request_id
                    );
                    tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
                }
            }
        };
        match cadence_waiter_indices(&claim, &waiters) {
            Ok(indices) if !indices.is_empty() => {
                let identity = (claim.request_id.clone(), claim.attempt_id.clone());
                if !orch.fleet.is_check_adoption_reloaded(&identity) {
                    let checks: Vec<_> = indices
                        .iter()
                        .map(|index| claim.check_names[*index].clone())
                        .collect();
                    // A recovered store read cannot undo the fleet's boot Cancel
                    // decision or manufacture ownership of that physical grant.
                    lose_adoption(
                        orch,
                        &claim,
                        &checks,
                        "boot preload failed; the fleet cancelled it",
                    )
                    .await;
                    continue;
                }
                if let Err(error) = reserve_adoption_slots(orch, &claim, &indices) {
                    log::error!("main cadence cannot reserve adopted lane: {error}");
                }
                batches.push((claim, waiters));
            }
            Ok(_) => {}
            Err(error) => {
                let checks: Vec<_> = waiters
                    .iter()
                    .filter(|w| w.consumer == "main_cadence")
                    .map(|w| w.check_name.clone())
                    .collect();
                lose_adoption(orch, &claim, &checks, &error).await;
            }
        }
    }
    // Reserve every old lane before any batch or startup arm can race it.
    for (claim, waiters) in batches {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            adopt_check_batch(&orch, &claim, waiters).await;
        });
    }
    // Retention owns no open claims. Schedule it only after their lanes are
    // reserved, and don't hold up the startup arms waiting for it.
    let db = orch.db.local.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = check_lane_adoptions::prune(&db).await {
            log::warn!("check_lane_adoptions terminal-row pruning failed: {error}");
        }
    });
}

/// The boot repair edge: arm every project at once, then start the heartbeat
/// and the persisted backstop ([`backstop::start`]).
///
/// Runs as the runner comes up, not behind its gated maintenance. Behind it,
/// the arm waited on the startup default-advance catch-up, which rebases every
/// in-flight branch and took 11.6 minutes after the 10-28 restart: for that
/// whole window main had no pass in flight or queued, and the pass the restart
/// cancelled had no successor (cairn/5441). Arming is idempotent: requests
/// during a pass fold into its one queued successor, and a lane whose inputs a
/// complete row already covers is not re-run. A hand baseline already running
/// on the same inputs is joined by the fleet's coalescing, not run twice.
pub(crate) async fn arm_at_boot(orch: &Orchestrator) {
    adopt_at_boot(orch).await;
    let interrupted = match read_interruptions(&orch.db.local).await {
        Ok(interrupted) => interrupted,
        Err(error) => {
            log::warn!(
                "main cadence: could not read back the passes the last restart cancelled, so the boot pass will not cite them: {error}"
            );
            Vec::new()
        }
    };
    // Counted before any lane re-arms, so a lane's first report sees the
    // streak this boot added to.
    let streaks = restart_streaks::at_boot(orch, &interrupted).await;
    {
        let mut slots = orch.main_cadence.lock().unwrap();
        for streak in streaks {
            slots.set_restart_streak(streak);
        }
        for (project_id, interruption) in interrupted {
            log::info!(
                "main cadence for project {project_id}: re-arming {}",
                interruption.describe()
            );
            slots.interrupted(&project_id, interruption);
        }
    }
    spawn_all_current(orch, Trigger::Startup).await;
    spawn_heartbeat(orch);
    backstop::start(orch).await;
}

/// The startup default-advance catch-up has observed origin and reconciled any
/// advance that landed while the runner was down. From here a pass may fetch,
/// and every project is armed again for the tip the catch-up saw: a pass
/// already armed takes it as its queued successor, which finds its lanes
/// covered unless the tip moved.
pub(crate) async fn origin_observed(orch: &Orchestrator) {
    orch.main_cadence.lock().unwrap().origin_observed = true;
    spawn_all_current(orch, Trigger::Startup).await;
}

/// Re-arm every project every [`HEARTBEAT`]. The first tick waits a full
/// interval: boot already armed every project.
pub(crate) fn spawn_heartbeat(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut ticks =
            tokio::time::interval_at(tokio::time::Instant::now() + HEARTBEAT, HEARTBEAT);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            spawn_all_current(&orch, Trigger::Heartbeat).await;
        }
    });
}

// ---------------------------------------------------------------------------
// Lanes
// ---------------------------------------------------------------------------

/// What a lane's verdict is made of, decided by the whole-suite command it
/// runs: the same test-runner rule the observation store applies when it
/// records whether a row is complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LaneVerdict {
    /// A test runner. The per-test enumeration is the verdict, and a run that
    /// reports no test is not one (rulings 695/706).
    PerTest,
    /// Any other command: a typecheck, a build, a compile. Its exit is the
    /// verdict, once its result vouches for having measured something.
    Exit,
}

impl LaneVerdict {
    fn of(check: &CheckCommand) -> Self {
        let command = check.full_command.as_deref().unwrap_or(&check.command);
        if is_test_runner_command(command) {
            LaneVerdict::PerTest
        } else {
            LaneVerdict::Exit
        }
    }

    pub(crate) fn classify(self, row: CadenceRow) -> CadenceVerdict {
        match self {
            LaneVerdict::PerTest => classify_row(row),
            LaneVerdict::Exit => classify_exit_row(row),
        }
    }
}

/// One check on one platform.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CadenceLane {
    pub(crate) check: String,
    pub(crate) platform: String,
    pub(crate) notify: String,
    pub(crate) verdict: LaneVerdict,
}

impl CadenceLane {
    fn key(&self) -> LaneKey {
        (self.check.clone(), self.platform.clone())
    }
}

/// Every lane a checks contract declares, in a stable order.
fn cadence_lanes(checks: &HashMap<String, CheckCommand>) -> Vec<CadenceLane> {
    let mut lanes: Vec<CadenceLane> = checks
        .iter()
        .filter_map(|(name, check)| {
            check
                .main_cadence
                .as_ref()
                .map(|cadence| (name, LaneVerdict::of(check), cadence))
        })
        .flat_map(|(name, verdict, cadence)| {
            cadence.platforms.iter().map(move |platform| CadenceLane {
                check: name.clone(),
                platform: platform.trim().to_ascii_lowercase(),
                notify: cadence.notify.clone(),
                verdict,
            })
        })
        .collect();
    lanes.sort_by(|a, b| (&a.check, &a.platform).cmp(&(&b.check, &b.platform)));
    lanes.dedup_by(|a, b| a.check == b.check && a.platform == b.platform);
    lanes
}

#[derive(Clone, Copy)]
struct PassContext<'a> {
    project_id: &'a str,
    project_key: &'a str,
    repo_path: &'a str,
    default_branch: &'a str,
    repository: &'a Path,
    commit: &'a str,
    governing_revision: &'a ConfigRevision,
    cache_capture: Option<&'a crate::execution::checks::CheckCapture>,
    trigger: Trigger,
    /// See [`Reason::independent`].
    independent: bool,
}

impl PassContext<'_> {
    fn reason(&self) -> Reason {
        Reason {
            trigger: self.trigger,
            independent: self.independent,
        }
    }
}

/// Why a pass failed, and how loudly the runner logs it.
#[derive(Debug, PartialEq)]
struct PassFailure {
    cause: String,
    level: log::Level,
}

impl From<String> for PassFailure {
    fn from(cause: String) -> Self {
        Self {
            cause,
            level: log::Level::Error,
        }
    }
}

/// Whether the project checkout declares any cadence lane in `scope`. This is
/// only the gate for whether a pass has anything to do; once the head
/// resolves, the tip's contract decides which lanes run.
fn checkout_declares_lanes(
    source: &crate::config::project_source::ProjectConfigSource<'_>,
    scope: &LaneScope,
) -> bool {
    crate::config::project_settings::load_checks(source).is_some_and(|checks| {
        cadence_lanes(&checks)
            .iter()
            .any(|lane| scope.includes(lane))
    })
}

/// A pass with nothing to attest: the checkout declares no lane and there is no
/// store whose tip could declare one. Such a pass touches neither the database,
/// origin, nor the store.
fn nothing_to_attest(checkout_declares: bool, repository: &Path) -> bool {
    !checkout_declares && !repository.exists()
}

/// The default head a pass attests, or `None` when there is nothing to attest.
///
/// A checkout that declares no lane can lag a tip that does, so its existing
/// store is still read and the tip's contract answers; but a store that cannot
/// resolve is then nothing to do, not a failure. For a checkout that declares
/// lanes, an unresolvable head fails the pass at ERROR on the first pass since
/// the store last resolved and at DEBUG after, and a store that resolves again
/// says so once.
async fn pass_head<F, Fut, T, E>(
    slots: &std::sync::Mutex<CadenceSlots>,
    project_id: &str,
    default_branch: &str,
    checkout_declares: bool,
    resolve: F,
) -> Result<Option<T>, PassFailure>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    E: std::fmt::Display,
{
    match resolve().await {
        Ok(commit) => {
            if slots.lock().unwrap().store_resolved(project_id) {
                log::info!(
                    "main cadence for project {project_id}: default head '{default_branch}' resolves again"
                );
            }
            Ok(Some(commit))
        }
        Err(error) if !checkout_declares => {
            log::debug!(
                "main cadence for project {project_id}: no lane declared and default head '{default_branch}' is unresolvable ({error}); nothing to attest"
            );
            Ok(None)
        }
        Err(error) => {
            let first = slots.lock().unwrap().store_unreadable(project_id);
            Err(PassFailure {
                cause: format!("default head '{default_branch}' is unresolvable: {error}"),
                level: if first {
                    log::Level::Error
                } else {
                    log::Level::Debug
                },
            })
        }
    }
}

async fn run_pass(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
    reason: Reason,
    scope: &LaneScope,
) -> Result<(), PassFailure> {
    let source_db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let context = crate::config::project_source_context::ProjectSourceContext::load_in(
        &source_db,
        &orch.config_dir,
        project_id,
    )
    .await?;
    // Workspace discovery reads this pinned snapshot, never planted checkout
    // configuration. The contract loader retains the global execution gate.
    let workspace_revision =
        context
            .workspace
            .as_ref()
            .map(|snapshot| ConfigRevision::WorkspaceCommit {
                project_id: project_id.to_string(),
                sha: snapshot.sha().to_string(),
            });
    let repo_root = PathBuf::from(repo_path);
    let repository = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo_root);
    let checkout_declares = if context.is_workspace() {
        match crate::config::project_settings::load_project_settings_strict(&context.source()) {
            Ok((settings, _)) => settings.checks.as_ref().is_some_and(|checks| {
                cadence_lanes(checks)
                    .iter()
                    .any(|lane| scope.includes(lane))
            }),
            Err(crate::config::project_settings::ProjectConfigError::Missing { .. }) => false,
            Err(error) => return Err(error.to_string().into()),
        }
    } else {
        checkout_declares_lanes(&context.source(), scope)
    };
    if nothing_to_attest(checkout_declares, &repository) {
        if let Some(ConfigRevision::WorkspaceCommit { sha, .. }) = &workspace_revision {
            if matches!(scope, LaneScope::All) {
                // No code store is created for an empty cadence. A committed
                // checkout default can still establish the initial code/config
                // transition baseline without running a lane.
                let reader = orch.clone();
                let root = repo_root.clone();
                let coordinate = format!("refs/heads/{default_branch}^{{commit}}");
                match tokio::task::spawn_blocking(move || {
                    reader
                        .services
                        .git
                        .rev_parse(&root, vec!["--verify".into(), coordinate])
                })
                .await
                {
                    Ok(Ok(code)) => {
                        config_publication::record_pass(&source_db, project_id, code.trim(), sha)
                            .await?
                    }
                    error => log::debug!(
                        "No code baseline for empty Workspace cadence {project_id}: {error:?}"
                    ),
                }
                config_publication::acknowledge(&source_db, project_id, sha).await?;
            }
        }
        return Ok(());
    }
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    // Until the startup catch-up has observed origin, a fetch here would move
    // `<branch>@origin` under it. The catch-up reads that ref before and after
    // its own fetch to find an advance that landed while the runner was down,
    // and would read the moved ref as no advance, leaving every in-flight
    // branch on the old base. So an early pass attests the store's current
    // head, and the catch-up re-arms the cadence once it has looked.
    let may_fetch = orch.main_cadence.lock().unwrap().origin_observed;
    // A stale store attests a stale tip, which its row names honestly; a pass
    // that gave up here would attest nothing at all.
    if !may_fetch {
        log::info!(
            "main cadence for project {project_id}: the startup catch-up has not observed origin yet; attesting the store's current {default_branch} without fetching"
        );
    } else if let Err(error) =
        refresh_default_branch(orch, project_id, &repo_root, default_branch).await
    {
        log::warn!(
            "main cadence for project {project_id}: {error}; attesting the store's current {default_branch}"
        );
    }
    // Refresh above is the guarded writer. Capturing an existing coordinate
    // below must neither create a missing store nor reconcile a split log.
    let Some(captured) = pass_head(
        &orch.main_cadence,
        project_id,
        default_branch,
        checkout_declares,
        || {
            crate::runs::branch::capture_default_check_revision(
                orch,
                project_id,
                &repo_root,
                &repository,
                default_branch,
            )
        },
    )
    .await?
    else {
        return Ok(());
    };
    let cache_capture =
        (!context.is_workspace()).then(|| crate::execution::checks::CheckCapture::of(&captured));
    let commit = captured.commit_id;
    let governing_revision =
        workspace_revision.unwrap_or_else(|| ConfigRevision::InTreeCommit(commit.clone()));
    // A bad Workspace revision must not suppress a later fix at unchanged code.
    let question = match &governing_revision {
        ConfigRevision::WorkspaceCommit { sha, .. } => format!("{commit}:{sha}"),
        _ => commit.clone(),
    };
    let declared = tip_lanes(&orch.main_cadence, project_id, &question, || {
        crate::execution::checks::load_checks_contract_at_revision(
            &db,
            &orch.config_dir,
            project_id,
            &repo_root,
            &commit,
            &governing_revision,
        )
    })
    .await?;
    if let ConfigRevision::WorkspaceCommit { sha, .. } = &governing_revision {
        if matches!(scope, LaneScope::All) {
            config_publication::record_pass(&db, project_id, &commit, sha).await?;
        }
    }
    if declared.is_empty() {
        if let ConfigRevision::WorkspaceCommit { sha, .. } = &governing_revision {
            if matches!(scope, LaneScope::All) {
                config_publication::acknowledge(&db, project_id, sha).await?;
            }
        }
        return Ok(());
    }
    {
        let mut slots = orch.main_cadence.lock().unwrap();
        slots.forget_undeclared_interruptions(project_id, &declared);
        slots.forget_undeclared_outcomes(project_id, &declared);
    }
    restart_streaks::forget_undeclared(orch, project_id, &declared).await;
    let lanes: Vec<CadenceLane> = declared
        .into_iter()
        .filter(|lane| scope.includes(lane))
        .collect();
    if lanes.is_empty() {
        return Ok(());
    }
    if let ConfigRevision::WorkspaceCommit { sha, .. } = &governing_revision {
        if matches!(scope, LaneScope::All) {
            let expected: Vec<_> = lanes.iter().map(|lane| lane.key()).collect();
            config_publication::prepare_lanes(&db, project_id, sha, &commit, &expected).await?;
            // Settled publication bookkeeping is no proof of independent
            // coverage: an independent pass still evaluates every lane.
            if config_publication::settle(orch, &db, project_id).await? && !reason.independent {
                return Ok(());
            }
        }
    }
    let tip = Tip {
        project_id: project_id.to_string(),
        project_key: project_key(&db, project_id).await?,
        repo_path: repo_path.to_string(),
        default_branch: default_branch.to_string(),
        repository,
        commit,
        governing_revision,
        cache_capture,
    };
    // Each lane runs on its own slot, so the arm ends here: a lane still
    // running from an earlier tip takes this one as its queued successor and
    // holds back no other lane.
    let now = now_ms();
    for lane in lanes {
        let start = orch
            .main_cadence
            .lock()
            .unwrap()
            .offer(&lane, &tip, reason, now);
        if start {
            start_lane(orch, tip.clone(), lane, reason);
        }
    }
    Ok(())
}

/// The lanes `commit`'s checks contract declares, read through `load`.
///
/// A commit with no `.cairn/config.yaml`, or one that declares no checks, has
/// no lanes: that is an answer, and it is silent. A contract that cannot be
/// read is one outcome per tip: the first pass on the tip fails with the
/// diagnostic, which is announced, and every later pass on that tip skips the
/// read until the tip moves, rather than failing again on every observed
/// advance.
async fn tip_lanes<F, Fut>(
    slots: &std::sync::Mutex<CadenceSlots>,
    project_id: &str,
    commit: &str,
    load: F,
) -> Result<Vec<CadenceLane>, String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<CommitChecksContract, CommitChecksContractError>>,
{
    let owed = slots.lock().unwrap().contract_owed(project_id, commit);
    if !owed {
        log::debug!(
            "main cadence for project {project_id}: the checks contract at {commit} was already found unreadable; waiting for the tip to move"
        );
        return Ok(Vec::new());
    }
    let loaded = load().await;
    let readable = matches!(
        loaded,
        Ok(_)
            | Err(CommitChecksContractError::Missing
                | CommitChecksContractError::NoChecks
                | CommitChecksContractError::Untrusted(_))
    );
    slots
        .lock()
        .unwrap()
        .contract_read(project_id, commit, readable);
    match loaded {
        Ok(contract) => Ok(cadence_lanes(&contract.contract.checks)),
        Err(
            CommitChecksContractError::Missing
            | CommitChecksContractError::NoChecks
            | CommitChecksContractError::Untrusted(_),
        ) => Ok(Vec::new()),
        Err(error) => Err(format!(
            "{}; the cadence will not read it again until the tip moves",
            error.manual_diagnostic(commit)
        )),
    }
}

/// Refresh origin and reconcile the canonical bookmark, so the pass attests
/// the real tip rather than whatever the store last saw.
async fn refresh_default_branch(
    orch: &Orchestrator,
    project_id: &str,
    repo_root: &Path,
    default_branch: &str,
) -> Result<(), String> {
    if orch.services.git.remote_get_url(repo_root).is_err() {
        return Ok(());
    }
    crate::orchestrator::base_branch_sync::fetch_origin_serialized(
        orch,
        repo_root,
        default_branch,
        Some(crate::orchestrator::base_branch_sync::FetchRecord {
            project_id,
            source: crate::orchestrator::base_branch_sync::Source::Fetch,
        }),
    )
    .await
    .map_err(|error| format!("fetch failed: {error}"))?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_root);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let reservation = orch
        .reserve_branches(
            &store,
            &[default_branch],
            "main cadence canonical refresh",
            crate::orchestrator::STORE_LOCK_TIMEOUT,
        )
        .await?;
    let guard = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Background,
            "main cadence canonical refresh",
        )
        .await;
    let _phase = guard.phase("main cadence canonical refresh");
    orch.refuse_foreign_reservations(&guard, Some(&reservation))?;
    let preserved = crate::orchestrator::branch_recovery::preserved_import_bookmarks(
        orch,
        &store,
        &[default_branch],
        &format!("Refreshing `{default_branch}` from origin for the main cadence"),
    )
    .await?;
    let jj = jj.preserving_import_bookmarks(preserved);
    cairn_core_base::jj::ensure_store_initialized_with_default(
        &jj,
        &store,
        repo_root,
        Some(default_branch),
    )
    .map_err(|error| format!("store init failed: {error}"))?;
    // The reconcile imports (which may move any bookmark) and then moves the
    // default: admit its writer, and bracket the import for every other.
    guard
        .branch_write_permit(
            &db,
            &reservation,
            project_id,
            default_branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await?;
    let (reconcile_store, reconcile_branch) = (store.clone(), default_branch.to_string());
    let (guard, outcome) = orch
        .bracket_store_mutation(guard, Some(&reservation), db, project_id, move || {
            cairn_core_base::jj::reconcile_tracked_bookmark(
                &jj,
                &reconcile_store,
                &reconcile_branch,
            )
            .map_err(|error| format!("bookmark reconcile failed: {error}"))
        })
        .await?;
    drop(guard);
    crate::orchestrator::stranded_checkout::observe_default(
        orch,
        project_id,
        default_branch,
        &outcome,
    )
    .await;
    Ok(())
}

pub(crate) async fn project_key(db: &LocalDb, project_id: &str) -> Result<String, String> {
    Ok(db
        .query_opt_text(
            "SELECT key FROM projects WHERE id = ?1",
            (project_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_else(|| project_id.to_string()))
}

enum LaneAttempt {
    /// No run was offered; retry when capacity attaches or is undrained.
    Deferred,
    /// A complete cadence row already answers this lane for these inputs.
    Covered(CadenceRow),
    Verdict(CadenceVerdict, Attempted),
}

async fn run_lane(orch: &Orchestrator, tip: &Tip, lane: &CadenceLane, reason: Reason) {
    let db = match cairn_core_base::routing::owning_db_for_project(&orch.db, &tip.project_id).await
    {
        Ok(db) => db,
        Err(error) => {
            log::error!(
                "main cadence {} on {} for project {}: the project's database is unreachable, so this lane can neither run nor report: {error}",
                lane.check,
                lane.platform,
                tip.project_id
            );
            return;
        }
    };
    let context = &tip.context(reason);
    let contract = resolve_lane_contract(orch, db.clone(), context, lane).await;
    run_resolved_lane(orch, db, context, lane, contract).await;
}

/// The report boundary after immutable contract resolution. Coverage is read
/// before capacity: an already-recorded run may still owe its incident filing.
async fn run_resolved_lane(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    contract: Result<CheckContractSnapshot, String>,
) {
    let attempt = attempt_lane(orch, db.clone(), context, lane, contract).await;
    if matches!(
        context.governing_revision,
        ConfigRevision::WorkspaceCommit { .. }
    ) && matches!(
        &attempt,
        LaneAttempt::Covered(_) | LaneAttempt::Verdict(CadenceVerdict::Complete(_), _)
    ) {
        if let Err(error) = config_publication::settle(orch, &db, context.project_id).await {
            log::error!("Workspace main result recorded but scheduling intent retained: {error}");
        }
    }
    if matches!(attempt, LaneAttempt::Deferred) {
        if context.trigger == Trigger::Heartbeat {
            tell_overdue_lane(orch, &db, context, lane).await;
        }
        return;
    }
    match attempt {
        LaneAttempt::Deferred => unreachable!("deferred lanes do not report"),
        LaneAttempt::Covered(row) => {
            restart_streaks::announce_rise(orch, &db, context.project_id, lane).await;
            // The observation may have committed immediately before a crash or
            // a failed issue write. Coverage must not skip that filing retry.
            replay_covered_incidents(orch, &db, context, lane, &row).await;
            let rearmed = {
                let mut slots = orch.main_cadence.lock().unwrap();
                slots.settled(
                    context.project_id,
                    LaneOutcome {
                        check: lane.check.clone(),
                        platform: lane.platform.clone(),
                        tip: Some(context.commit.to_string()),
                        summary: headline_clause(&row, lane.verdict),
                        row: Some((row.reference.clone(), row.commit.clone())),
                        at_unix_ms: now_ms(),
                    },
                );
                slots.answered(context.project_id, lane);
                slots.take_interruption(context.project_id, lane)
            };
            answer_by_covering_row(
                orch,
                &db,
                context.project_id,
                lane,
                rearmed,
                &row,
                context.commit,
            )
            .await;
            if context.trigger == Trigger::Heartbeat {
                tell_quiet_lane(orch, &db, context, lane, &row).await;
            }
        }
        LaneAttempt::Verdict(verdict, attempted) => {
            restart_streaks::announce_rise(orch, &db, context.project_id, lane).await;
            let verdict = cancelled_by_restart(verdict, orch.fleet.runner_stopping_since());
            if matches!(verdict, CadenceVerdict::Death { .. }) {
                rearm_on_debt_settlement(orch, context, lane);
            }
            report_live_lane(orch, &db, context, lane, verdict, &attempted).await;
            drop(attempted.consumer_guard);
        }
    }
}

/// A complete row already covering the tip answers the lane: it retires the
/// cancel the lane's re-arm cites and ends the lane's restart streak, as
/// surely as a row the lane just recorded. The cancel is counted first when
/// it can be, so the clearing names every cancel; when it cannot, it is
/// retired all the same, since a queued cancel the next boot transferred
/// would start the streak this row just ended over again.
async fn answer_by_covering_row(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    lane: &CadenceLane,
    rearmed: Option<Interruption>,
    row: &CadenceRow,
    tip: &str,
) {
    if let Some(interruption) = rearmed {
        if acknowledge_interruption(&orch.db.local, project_id, &interruption, true).await {
            restart_streaks::refresh(orch, project_id, &lane.check, &lane.platform).await;
        } else {
            acknowledge_interruption(&orch.db.local, project_id, &interruption, false).await;
        }
        log::info!(
            "main cadence: {} is answered by {}, which already covers `{}`",
            interruption.describe(),
            row.reference,
            short_commit(tip)
        );
    }
    if let Some(cleared) = restart_streaks::clear_lane(orch, project_id, lane).await {
        let line = restart_streaks::render_cleared(&cleared, row);
        if let Err(error) = try_deliver(orch, db, project_id, &lane.notify, &line).await {
            log::warn!("main cadence: {line} Not posted: {error}");
        }
    }
}

async fn main_cadence_delivery_requests(
    db: &LocalDb,
    project: &str,
    lane: &CadenceLane,
    observation: &str,
) -> Result<Vec<(String, String)>, crate::execution::cache::ObservationWriteError> {
    let purpose =
        cairn_fleet::purpose::PurposeKey::main_cadence(project, &lane.check, &lane.platform)
            .to_string();
    db.query_all(
        "SELECT w.request_id,w.attempt_id FROM check_lane_adoption_waiters w
           JOIN check_lane_adoptions c ON c.request_id=w.request_id AND c.attempt_id=w.attempt_id
          WHERE c.project_id=?1 AND c.platform=?2 AND w.check_name=?3
            AND w.consumer='main_cadence' AND w.consumer_ref=?4 AND w.observation_id=?5
            AND w.state IN ('recorded','delivered')",
        (
            project.to_string(),
            lane.platform.clone(),
            lane.check.clone(),
            purpose,
            observation.to_string(),
        ),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(crate::execution::cache::ObservationWriteError::from)
}

async fn report_live_lane(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    verdict: CadenceVerdict,
    attempted: &Attempted,
) {
    let observation = verdict.row().map(|row| row.id.clone());
    let Some(observation) = observation else {
        report_lane(
            orch,
            db,
            context.project_id,
            context.project_key,
            Some(context.repository),
            lane,
            Some(context.commit),
            verdict,
            attempted,
        )
        .await;
        return;
    };
    loop {
        match try_report_lane(
            orch,
            db,
            context.project_id,
            context.project_key,
            Some(context.repository),
            lane,
            Some(context.commit),
            verdict.clone(),
            attempted,
        )
        .await
        {
            Ok(()) => break,
            Err(error) => {
                log::error!(
                    "live cadence report failed: {error}; retaining its consumer until delivery"
                );
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
    let purpose = cairn_fleet::purpose::PurposeKey::main_cadence(
        context.project_id,
        &lane.check,
        &lane.platform,
    )
    .to_string();
    loop {
        let delivered = async {
            if let Some(guard) = &attempted.consumer_guard {
                return guard.deliver(&observation).await;
            }
            for identity in main_cadence_delivery_requests(
                &orch.db.local,
                context.project_id,
                lane,
                &observation,
            )
            .await?
            {
                orch.fleet
                    .deliver_check_consumer(
                        &identity,
                        &lane.check,
                        "main_cadence",
                        &purpose,
                        &observation,
                    )
                    .await?;
            }
            Ok::<_, crate::execution::cache::ObservationWriteError>(())
        }
        .await;
        match delivered {
            Ok(()) => break,
            Err(crate::execution::cache::ObservationWriteError::Refused(error)) => {
                log::error!(
                    "live cadence delivery was refused: {error}; not retrying an immutable refusal"
                );
                break;
            }
            Err(error) => {
                log::error!(
                    "could not confirm live cadence delivery: {error}; retaining its consumer and retrying"
                );
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

/// If this lane died because its question still owes a displaced answer's
/// death, arm this lane again the moment that debt settles. Only this lane:
/// another platform's lane is not re-run because this one's debt settled.
///
/// The wait has no bound of its own: it lasts as long as the evidence takes,
/// and settling is the only thing that ends it. One waiter per question, so a
/// lane refused by many passes against one debt is re-armed once.
fn rearm_on_debt_settlement(orch: &Orchestrator, context: &PassContext<'_>, lane: &CadenceLane) {
    let key = cairn_fleet::purpose::PurposeKey::main_cadence(
        context.project_id,
        &lane.check,
        &lane.platform,
    );
    if !orch.fleet.purpose_owes(&key) || !orch.main_cadence.lock().unwrap().watch_debt(&key) {
        return;
    }
    let orch = orch.clone();
    let project_id = context.project_id.to_string();
    let repo_path = context.repo_path.to_string();
    let default_branch = context.default_branch.to_string();
    let scope = LaneScope::lane(lane);
    cairn_common::task::spawn(async move {
        orch.fleet.purpose_debt_cleared(&key).await;
        orch.main_cadence.lock().unwrap().debt_settled(&key);
        log::info!(
            "purpose {key} owes nothing now; re-arming its main cadence lane for project {project_id}"
        );
        arm(
            &orch,
            project_id,
            repo_path,
            default_branch,
            Trigger::DebtSettled.into(),
            scope,
        );
    });
}

async fn resolve_lane_contract(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    context: &PassContext<'_>,
    lane: &CadenceLane,
) -> Result<CheckContractSnapshot, String> {
    let placement = CheckPlacementOverride::new(
        ExecutorSelector {
            os: Some(lane.platform.clone()),
            ..Default::default()
        },
        CheckSelectorSource::Explicit,
    )
    .map_err(|error| {
        format!(
            "mainCadence platform {:?} is not placeable: {error}",
            lane.platform
        )
    })?;
    let mut contract = crate::execution::checks::resolve_check_contract_at_revision(
        orch,
        db.clone(),
        CheckRunTarget {
            job_id: cadence_owner(context.project_id),
            project_id: context.project_id.to_string(),
            project_key: context.project_key.to_string(),
            repository_path: context.repo_path.to_string(),
            attribution_target: context.default_branch.to_string(),
            attribution_commit: None,
        },
        context.commit.to_string(),
        Some(context.governing_revision),
        &lane.check,
        Some(&placement),
        // Main's row is the whole suite: the baseline every branch reads against.
        cairn_fleet::check_declaration::RequestedSelection::Full,
    )
    .await?;
    let cache_scope = format!(
        "cadence:{}:{}:{}",
        context.project_id, lane.check, lane.platform
    );
    crate::execution::checks::attach_integration_cache_capture(
        orch,
        &db,
        &mut contract,
        &cache_scope,
        context.cache_capture.cloned(),
    )
    .await?;
    Ok(contract)
}

/// When a main-cadence lane stops yielding freed room to other waiting work
/// and takes it first (tenet 1502): [`MAIN_CADENCE_YIELD_MS`] after the oldest
/// landing no complete row covers, and never later than
/// [`MAIN_CADENCE_ROW_FLOOR_MS`] after the newest complete row finished. A
/// lane with no complete row stands at once. Taking the oldest uncovered
/// landing is what keeps a burst of merges from resetting the clock.
fn standing_from(
    uncovered_since_unix_ms: Option<u64>,
    newest_complete_at_unix_ms: Option<u64>,
    now_unix_ms: u64,
) -> u64 {
    let Some(newest) = newest_complete_at_unix_ms else {
        return now_unix_ms;
    };
    let uncovered = uncovered_since_unix_ms.unwrap_or(now_unix_ms);
    uncovered
        .saturating_add(MAIN_CADENCE_YIELD_MS)
        .min(newest.saturating_add(MAIN_CADENCE_ROW_FLOOR_MS))
}

/// [`standing_from`] for `lane` at `context.commit`, read from stored rows and
/// the commits main landed since the newest of them. A read that fails stands
/// the lane sooner, never later: no row stands it at once, and an unreadable
/// landing time counts from now.
#[allow(clippy::too_many_arguments)]
async fn lane_standing_from(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    chain: &MainChain,
    adopted: &[String],
    names: ExecutorNames<'_>,
    now_unix_ms: u64,
) -> u64 {
    let newest = match latest_complete_row(
        db,
        context.project_id,
        context.project_key,
        lane,
        RowFilter {
            main_chain: Some(chain),
            adopted_observations: Some(adopted),
            ..RowFilter::default()
        },
        names,
    )
    .await
    {
        Ok(Some(row)) => row,
        Ok(None) => return now_unix_ms,
        Err(error) => {
            log::warn!(
                "main cadence {} on {}: newest complete row unreadable, standing at once: {error}",
                lane.check,
                lane.platform
            );
            return now_unix_ms;
        }
    };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let uncovered_since = landings_since(&jj, context.repository, &newest.commit, context.commit)
        .map(|landings| landings.into_iter().min())
        .unwrap_or_else(|error| {
            log::warn!(
            "main cadence {} on {}: landing times since {} unreadable, counting from now: {error}",
            lane.check,
            lane.platform,
            short_commit(&newest.commit)
        );
            None
        });
    standing_from(
        uncovered_since,
        u64::try_from(newest.ran_at_ms).ok(),
        now_unix_ms,
    )
}

/// The committer time, in unix milliseconds, of each landing on main after
/// `covered` up to `tip`: the tip advances a row at `covered` does not
/// observe, newest first.
///
/// Only main's first-parent chain counts, the trees main actually held (as
/// [`first_parent_ancestry`] reads them). A merge's second-parent commits
/// were written on a branch, often long before they landed, so counting
/// them would stand a lane the moment such a merge lands.
fn landings_since(
    jj: &cairn_core_base::jj::JjEnv,
    repository: &Path,
    covered: &str,
    tip: &str,
) -> Result<Vec<u64>, String> {
    let jj = jj.pin_immutable_read(repository, &[covered, tip])?;
    let output = jj.run(
        repository,
        &[
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            &format!("first_ancestors({tip}, {BRACKET_SCAN}) ~ ::{covered}"),
            "-T",
            r#"committer.timestamp().utc().format("%s") ++ "\n""#,
        ],
        "jj log (main cadence landing times)",
    )?;
    Ok(landing_times(&output).collect())
}

/// Committer times in unix seconds, one per line, as unix milliseconds.
fn landing_times(output: &str) -> impl Iterator<Item = u64> + '_ {
    output
        .lines()
        .filter_map(|line| line.trim().parse::<u64>().ok())
        .map(|seconds| seconds.saturating_mul(1_000))
}

async fn accepted_cadence_observations(
    orch: &Orchestrator,
    project: &str,
    lane: &CadenceLane,
) -> Result<Vec<String>, String> {
    orch.db
        .local
        .query_all(
            "SELECT DISTINCT w.observation_id FROM check_lane_adoption_waiters w
           JOIN check_lane_adoptions c ON c.request_id=w.request_id AND c.attempt_id=w.attempt_id
          WHERE c.project_id=?1 AND c.platform=?2 AND w.check_name=?3
            AND w.consumer='main_cadence' AND w.observation_id IS NOT NULL
            AND w.state IN ('recorded','delivered')
          ORDER BY w.updated_ms DESC LIMIT 64",
            (
                project.to_string(),
                lane.platform.clone(),
                lane.check.clone(),
            ),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
}

/// One admission rule for coverage, config-only reuse, and durable settlement.
/// Target provenance narrows eligible sources; an alias never grants authority.
#[derive(Clone, Copy)]
enum WorkspaceEvidence {
    Reuse,
    Completion,
}

async fn workspace_complete_row(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    input_hash: Option<&str>,
    target_sha: Option<&str>,
    evidence: WorkspaceEvidence,
) -> Result<Option<CadenceRow>, String> {
    let input_hash = match evidence {
        WorkspaceEvidence::Reuse => Some(input_hash.ok_or("reuse requires sealed inputs")?),
        WorkspaceEvidence::Completion => {
            if target_sha.is_none() {
                return Err("completion requires an exact target".into());
            }
            None
        }
    };
    let chain = match main_chain(orch, context.repository, context.commit) {
        Ok(chain) => chain,
        Err(error) if matches!(evidence, WorkspaceEvidence::Completion) => return Err(error),
        Err(_) => MainChain::from_log(context.commit),
    };
    let adopted = accepted_cadence_observations(orch, context.project_id, lane).await?;
    latest_complete_row(
        db,
        context.project_id,
        context.project_key,
        lane,
        coverage_filter(
            context,
            RowFilter {
                input_hash,
                workspace_project: Some(context.project_id),
                workspace_target: target_sha.map(|sha| (context.commit, sha)),
                workspace_completion: matches!(evidence, WorkspaceEvidence::Completion),
                main_chain: Some(&chain),
                adopted_observations: Some(&adopted),
                ..Default::default()
            },
        ),
        &|executor| orch.fleet.executor_name_for_text(executor),
    )
    .await
}

/// The coverage `context`'s pass accepts. An independent pass
/// ([`Reason::independent`]) admits only complete whole-suite runs armed on
/// main itself: no promotion, no manual, review or write row on main's chain,
/// and no row a cadence waiter adopted from another producer's grant. Every
/// other narrowing (input key, configuration, Workspace provenance) is the
/// ordinary pass's.
fn coverage_filter<'a>(context: &PassContext<'_>, filter: RowFilter<'a>) -> RowFilter<'a> {
    if !context.independent {
        return filter;
    }
    RowFilter {
        include_promoted: false,
        main_armed_only: true,
        adopted_observations: None,
        ..filter
    }
}

/// Coverage follows effective inputs, not the store commit containing them.
/// Persist the evaluated coordinate without rewriting the source verdict's provenance.
async fn record_workspace_coverage(
    db: &Arc<LocalDb>,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    inputs: &crate::execution::checks::ManualCheckCacheContext,
    row: &CadenceRow,
) -> Result<bool, String> {
    let source = db
        .query_opt(
            "SELECT environment_fingerprint,result_schema_version FROM check_result_observations
         WHERE id=?1 AND reusable=1 AND result_schema_version=?2",
            (
                row.id.clone(),
                crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
            ),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((environment_fingerprint, result_schema_version)) = source else {
        return Ok(false);
    };
    crate::execution::cache::record_cached_check_observation(
        db.clone(),
        crate::execution::cache::CachedCheckObservationWrite {
            manual_handle: None,
            project_id: context.project_id.to_string(),
            commit_sha: context.commit.to_string(),
            governing_revision: context.governing_revision.clone(),
            tree_hash: inputs.tree_hash.clone(),
            check_name: lane.check.clone(),
            input_hash: inputs.input_hash.clone(),
            environment_fingerprint,
            result_schema_version,
            source_observation_id: row.id.clone(),
            evaluated_at: chrono::Utc::now().timestamp_millis(),
        },
    )
    .map_err(|error| error.to_string())?;
    Ok(true)
}

async fn attempt_lane(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    contract: Result<CheckContractSnapshot, String>,
) -> LaneAttempt {
    let death = |cause: String| {
        LaneAttempt::Verdict(
            CadenceVerdict::Death { row: None, cause },
            Attempted::default(),
        )
    };
    let contract = match contract {
        Ok(contract) => contract,
        Err(error) => return death(error),
    };
    let attempted = Attempted {
        inputs: Some(contract.context.input_hash.clone()),
        suppressed: false,
        ..Default::default()
    };
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    // A complete row on any executor of the platform covers these inputs:
    // physical execution can have served a manual/review and cadence waiter.
    let adopted = accepted_cadence_observations(orch, context.project_id, lane).await.unwrap_or_else(|error| {
        log::warn!("could not read cadence waiter coverage: {error}; using ordinary whole-suite rows only");
        Vec::new()
    });
    let chain = main_chain(orch, context.repository, context.commit).unwrap_or_else(|error| {
        log::warn!(
            "cadence coverage ancestry unavailable: {error}; checking the resolved tip only"
        );
        MainChain::from_log(context.commit)
    });
    let placement = contract.cadence_placement();
    let unknown_pin = crate::execution::checks::unknown_executor_name_warning(
        &orch.fleet,
        placement.selector.as_ref(),
    )
    .is_some();
    let coverage = if unknown_pin {
        Ok(None)
    } else if matches!(
        context.governing_revision,
        ConfigRevision::WorkspaceCommit { .. }
    ) {
        workspace_complete_row(
            orch,
            &db,
            context,
            lane,
            Some(&contract.context.input_hash),
            None,
            WorkspaceEvidence::Reuse,
        )
        .await
    } else {
        latest_complete_row(
            &db,
            context.project_id,
            context.project_key,
            lane,
            coverage_filter(
                context,
                RowFilter {
                    input_hash: Some(&contract.context.input_hash),
                    // Own-head observations still count, but a non-keyable lane
                    // cannot borrow main coverage from another commit.
                    commit: (!contract.cadence_inputs_reusable()).then_some(context.commit),
                    main_chain: Some(&chain),
                    adopted_observations: Some(&adopted),
                    ..Default::default()
                },
            ),
            &names,
        )
        .await
    };
    let coverage_read = {
        match coverage {
            Ok(Some(row)) => {
                if matches!(
                    context.governing_revision,
                    ConfigRevision::WorkspaceCommit { .. }
                ) {
                    if contract.cadence_inputs_reusable() {
                        match record_workspace_coverage(&db, context, lane, &contract.context, &row)
                            .await
                        {
                            Ok(true) => return LaneAttempt::Covered(row),
                            Ok(false) => {}
                            Err(error) => log::warn!(
                                "Workspace main coverage alias could not be recorded; executing instead: {error}"
                            ),
                        }
                    }
                } else if context.trigger != Trigger::ConfigChanged
                    || row.governing_revision.as_ref() == Some(context.governing_revision)
                {
                    return LaneAttempt::Covered(row);
                }
                true
            }
            Ok(None) => true,
            Err(error) => {
                log::warn!(
                    "main cadence {} on {}: coverage lookup failed, running anyway: {error}",
                    lane.check,
                    lane.platform
                );
                false
            }
        }
    };
    // The merge queue's filtered batch run checked this landing: the merge's
    // whole-suite run waits for a later trigger. A receipt is never coverage,
    // and an unreadable one runs the lane. An independent pass never defers,
    // even when the merge it absorbed would have.
    if !unknown_pin && context.trigger == Trigger::Merge && !context.independent {
        match cairn_db::storage::check_promotions::filtered_receipt_on(
            &db,
            context.project_id,
            context.commit,
            &lane.check,
            &lane.platform,
        )
        .await
        {
            Ok(receipt) => {
                if promotion::merge_deferred_by_receipt(
                    context.reason(),
                    receipt.as_ref(),
                    context.governing_revision,
                ) {
                    return LaneAttempt::Deferred;
                }
            }
            Err(error) => log::warn!(
                "main cadence {} on {}: merge-queue receipt unreadable, running: {error}",
                lane.check,
                lane.platform
            ),
        }
    }
    if !unknown_pin && contract.cadence_deferred(&orch.fleet) {
        return LaneAttempt::Deferred;
    }
    // A deliberate deferral is silent; an actual run announces before it waits.
    restart_streaks::announce_rise(orch, &db, context.project_id, lane).await;
    // A failed coverage read stands the lane at once: failure falls toward
    // observation, never toward yielding.
    let standing_from_unix_ms = if coverage_read {
        lane_standing_from(
            orch,
            &db,
            context,
            lane,
            &chain,
            &adopted,
            &names,
            cairn_fleet::unix_time_ms(),
        )
        .await
    } else {
        cairn_fleet::unix_time_ms()
    };
    let short = short_commit(context.commit);
    // Configuration publication may reuse an unchanged sealed projection; ordinary
    // detector passes still require a fresh answer. Never consult live source state.
    // An independent pass always runs fresh.
    let retry = context.independent
        || !contract.cadence_inputs_reusable()
        || !config_publication::config_only_reuse(
            orch,
            &db,
            context,
            lane,
            &contract.context.input_hash,
        )
        .await
        .unwrap_or(false);
    let producer = CheckRunProducer {
        identity: crate::execution::checks::CheckProducer::new(
            crate::execution::checks::CheckConsumer::MainCadence,
            cairn_fleet::purpose::PurposeKey::main_cadence(
                context.project_id,
                &lane.check,
                &lane.platform,
            )
            .to_string(),
        ),
        tool_use_id: format!(
            "{MAIN_CADENCE_STREAM_PREFIX}{}:{}:{}",
            context.project_id, lane.check, lane.platform
        ),
        node_kind: format!("main-cadence {} @ {short}", lane.platform),
        owner_job_id: None,
        adopt: None,
        seat: cairn_fleet::seat::CheckSeat::Cadence {
            purpose: cairn_fleet::purpose::PurposeKey::main_cadence(
                context.project_id,
                &lane.check,
                &lane.platform,
            ),
            standing_from_unix_ms,
        },
    };
    #[cfg(test)]
    dispatch_tests::record(orch, &contract, &producer, retry);
    let result = match execute_check_contract(
        orch,
        db.clone(),
        contract,
        producer,
        retry,
        Arc::new(|_| {}),
    )
    .await
    {
        Ok(result) => result,
        Err(error) => {
            return LaneAttempt::Verdict(
                CadenceVerdict::Death {
                    row: None,
                    cause: error,
                },
                attempted,
            );
        }
    };
    if result
        .no_verdict
        .as_ref()
        .is_some_and(|no_verdict| no_verdict.kind == CheckFailureKind::NotPlaceable.as_str())
        && orch.fleet.check_candidates_intentionally_held(
            placement.selector.as_ref(),
            &placement.verdict_platforms,
        )
    {
        return LaneAttempt::Deferred;
    }
    let attempted = Attempted {
        consumer_guard: result.consumer_guard.clone(),
        ..attempted
    };
    let attempt = |verdict: CadenceVerdict, suppressed: bool| {
        LaneAttempt::Verdict(
            verdict,
            Attempted {
                suppressed,
                ..attempted.clone()
            },
        )
    };
    if let Some(left) = result.left_running.as_ref() {
        return attempt(
            CadenceVerdict::AwaitingAdoption {
                machine: left.machine.clone(),
                request_id: left.request_id.clone(),
                stopped_at_unix_ms: i64::try_from(left.stopped_at_ms).unwrap_or(i64::MAX),
            },
            false,
        );
    }
    if let Some(warning) = cadence_configuration_warning(result.no_verdict.as_ref()) {
        return attempt(warning, false);
    }
    if let Some(withdrawn) = cadence_withdrawal(
        result.no_verdict.as_ref(),
        result.cancelled.as_ref(),
        result.observation_id.is_some(),
    ) {
        return attempt(withdrawn, false);
    }
    // A run without a verdict can still have recorded its row, and recording a
    // main row enqueued an `observation:` incident source in the same
    // transaction. The death keeps that row, so the report files and
    // acknowledges that one source instead of a second, row-less one.
    let death = result.no_verdict.as_ref().map(|no_verdict| {
        (
            format!("{}: {}", no_verdict.kind, no_verdict.cause),
            no_verdict.kind == NO_VERDICT_SUPPRESSED,
        )
    });
    let died = |row: Option<CadenceRow>, (cause, suppressed): (String, bool)| {
        attempt(CadenceVerdict::Death { row, cause }, suppressed)
    };
    let Some(observation_id) = result.observation_id.as_deref() else {
        if let Some(death) = death {
            return died(None, death);
        }
        return attempt(
            CadenceVerdict::NoVerdict {
                row: None,
                cause: format!(
                    "the run exited {} but recorded no observation: {}",
                    result
                        .exit_code
                        .map_or_else(|| "without a code".to_string(), |code| code.to_string()),
                    result
                        .not_recorded
                        .as_deref()
                        .unwrap_or("no cause reported")
                ),
            },
            false,
        );
    };
    loop {
        match load_row(&db, context.project_key, observation_id, &names).await {
            Ok(row) => {
                return match death {
                    Some(death) => died(Some(row), death),
                    None => attempt(lane.verdict.classify(row), false),
                };
            }
            Err(error) if attempted.consumer_guard.is_some() => {
                log::error!(
                    "live cadence observation {observation_id} could not be read: {error}; retaining the consumer and retrying before reporting"
                );
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
            Err(error) => {
                if let Some(death) = death {
                    return died(None, death);
                }
                return attempt(
                    CadenceVerdict::NoVerdict {
                        row: None,
                        cause: format!(
                            "observation {observation_id} could not be read back: {error}"
                        ),
                    },
                    false,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn report_lane(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    repository: Option<&Path>,
    lane: &CadenceLane,
    commit: Option<&str>,
    verdict: CadenceVerdict,
    attempted: &Attempted,
) {
    if let Err(error) = try_report_lane(
        orch,
        db,
        project_id,
        project_key,
        repository,
        lane,
        commit,
        verdict,
        attempted,
    )
    .await
    {
        log::error!("main cadence report failed: {error}");
    }
}

#[allow(clippy::too_many_arguments)]
async fn try_report_lane(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    repository: Option<&Path>,
    lane: &CadenceLane,
    commit: Option<&str>,
    verdict: CadenceVerdict,
    attempted: &Attempted,
) -> Result<(), String> {
    let captured_at = now_ms();
    let source = incident_sources::capture(
        db,
        project_id,
        lane,
        commit,
        &verdict,
        attempted,
        captured_at,
    )
    .await;
    if let Err(error) = &source {
        return Err(format!(
            "main incident source capture failed: {error}; outcome: {verdict:?}"
        ));
    }
    if verdict.row().is_some()
        && crate::execution::checks::MAIN_COMPILE_LANES.contains(&lane.check.as_str())
    {
        let orch = orch.clone();
        let project = project_id.to_string();
        cairn_common::task::spawn(async move {
            // Failures are logged; the next evidence edge rechecks.
            let _ = crate::execution::checks_base_compile::recheck_compile_holds(
                &orch,
                Some(&project),
                None,
            )
            .await;
        });
    }
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    // Without the chain (a pass that failed before resolving the tip, or an
    // unreadable log), only the cadence's own rows can be placed on main.
    let chain = match (repository, commit) {
        (Some(repository), Some(commit)) => main_chain(orch, repository, commit)
            .map_err(|error| {
                log::warn!(
                    "main cadence first-parent walk failed; comparing cadence rows only: {error}"
                )
            })
            .ok(),
        _ => None,
    };
    let comparison = comparison_for(
        db,
        project_id,
        project_key,
        lane,
        verdict.row(),
        chain.as_ref(),
        &names,
    )
    .await;
    let bracket = match (bracket_base(&verdict, &comparison), repository, commit) {
        (Some(previous), Some(repository), Some(commit)) => {
            merge_bracket(
                orch,
                db,
                project_id,
                project_key,
                repository,
                &previous.commit,
                commit,
            )
            .await
        }
        _ => Bracket::default(),
    };
    // A withdrawal is not the pass a re-arm owes: the restart's citation stays
    // held for the next report that judges something, and counts nowhere yet.
    let rearmed = match verdict {
        CadenceVerdict::Withdrawn { .. } => None,
        _ => orch
            .main_cadence
            .lock()
            .unwrap()
            .take_interruption(project_id, lane),
    };
    if let (
        CadenceVerdict::Cancelled {
            stopped_at_unix_ms, ..
        },
        Some(commit),
    ) = (&verdict, commit)
    {
        let interruption = Interruption {
            check: lane.check.clone(),
            platform: lane.platform.clone(),
            commit: commit.to_string(),
            stopped_at_unix_ms: *stopped_at_unix_ms,
            // A remote lane the stop reached is held for adoption and reports
            // `AwaitingAdoption` instead (cairn/6581), so a cancelled pass was
            // the colocated executor's, which ends with the runner (tenet
            // 316), or had not been placed at all.
            executor_id: Some(crate::fleet::COLOCATED_EXECUTOR_ID.to_string()),
            cancelled_by: None,
        };
        if let Err(error) = record_interruption(&orch.db.local, project_id, &interruption).await {
            log::warn!(
                "main cadence {} on {}: could not record that the restart cancelled this lane, so the boot pass will not cite it: {error}",
                lane.check,
                lane.platform
            );
        }
    }
    // A complete row is the one thing that ends a restart streak: a death or
    // a non-verdict leaves the lane as unobserved as a cancel does.
    let cleared = match &verdict {
        CadenceVerdict::Complete(_) => restart_streaks::clear_lane(orch, project_id, lane).await,
        _ => None,
    };
    // Only a boot re-arm's report speaks for the streak: it is the report
    // that succeeds the restart which last added to it.
    let streak = rearmed.as_ref().and_then(|_| {
        orch.main_cadence
            .lock()
            .unwrap()
            .restart_streak(project_id, lane)
            .cloned()
    });
    let now = now_ms();
    let report = CadenceReport {
        check: &lane.check,
        platform: &lane.platform,
        kind: lane.verdict,
        commit,
        verdict: &verdict,
        comparison: &comparison,
        bracket: &bracket,
        now_ms: now,
        rearmed: rearmed.as_ref(),
    };
    let event_key = source.as_ref().ok().and_then(|s| s.as_deref());
    let (mut filing_note, _) = incident_note(
        orch,
        db,
        project_id,
        project_key,
        &lane.notify,
        &report,
        event_key.map(|key| (key, captured_at)),
    )
    .await;
    // This row may be the second host or the newer tree that decides reds an
    // earlier row on the lane holds for corroboration.
    filing_note
        .push_str(&incident_sources::revisit_held(orch, db, project_id, lane, event_key).await);
    let mut content = format!("{}{filing_note}", render_report(&report));
    // A re-armed lane's report carries its streak. Past one cancel the
    // streak's rise was already announced as the lane started
    // (`restart_streaks::announce_rise`), so the report no longer forces itself.
    let escalated = streak
        .as_ref()
        .is_some_and(|streak| streak.cancels.len() >= 2);
    if let Some(streak) = &streak {
        content.push_str(&format!(
            "\n\n{}",
            restart_streaks::render(streak, now, &names)
        ));
    }
    let cleared_line = cleared
        .as_ref()
        .zip(verdict.row())
        .map(|(streak, row)| restart_streaks::render_cleared(streak, row));
    if let Some(line) = &cleared_line {
        content.push_str(&format!("\n\n{line}"));
    }
    orch.main_cadence.lock().unwrap().settled(
        project_id,
        LaneOutcome {
            check: lane.check.clone(),
            platform: lane.platform.clone(),
            tip: commit
                .or(verdict.row().map(|row| row.commit.as_str()))
                .map(str::to_string),
            summary: outcome_summary(lane.verdict, &verdict),
            row: verdict
                .row()
                .map(|row| (row.reference.clone(), row.commit.clone())),
            at_unix_ms: now,
        },
    );
    match &verdict {
        CadenceVerdict::Complete(_) => log::info!(
            "main cadence {} on {}: row recorded",
            lane.check,
            lane.platform
        ),
        CadenceVerdict::Cancelled { .. }
        | CadenceVerdict::Withdrawn { .. }
        | CadenceVerdict::AwaitingAdoption { .. } => {
            log::info!("{content}")
        }
        CadenceVerdict::ConfigurationWarning { .. } => log::warn!("{content}"),
        CadenceVerdict::NoVerdict { .. } | CadenceVerdict::Death { .. } => {
            log::error!("{content}")
        }
    }
    let movement = verdict
        .row()
        .map(|row| row_movement(lane.verdict, row, &comparison));
    let observed = observe(lane.verdict, &verdict, &comparison, commit, attempted);
    let lane_key = (project_id.to_string(), lane.key());
    let (previous_standing, previous_filing_notice) = {
        let slots = orch.main_cadence.lock().unwrap();
        (
            slots.standing.get(&lane_key).cloned(),
            slots.filing_notices.get(project_id).copied(),
        )
    };
    let wake = orch
        .main_cadence
        .lock()
        .unwrap()
        .wake(project_id, lane, observed, now);
    // A boot re-arm cites the pass the restart cancelled, which only its own
    // report names. Once the lane's streak has run past one cancel, the
    // escalation posted as the lane started is that citation: the report then
    // posts only when it is news of its own, and a pass cancelled yet again
    // posts nothing, since the next boot counts it and announces the rise.
    let filing_news = filing_notice_due(orch, project_id, &filing_note, now);
    // A lane a pass armed reports into its thread's bout, which is told once
    // its lanes settle. Incident filing is not held for it.
    let batched =
        orch.main_cadence
            .lock()
            .unwrap()
            .bouts
            .is_armed(project_id, &lane.notify, &lane.key());
    let message = match (filing_news, batched, escalated) {
        (true, _, _) => Some(content.clone()),
        // A withdrawal judged nothing, so it is never news of its own.
        (false, _, _) if matches!(verdict, CadenceVerdict::Withdrawn { .. }) => None,
        (false, true, _) => None,
        (false, false, true) => match (&verdict, wake) {
            (CadenceVerdict::Cancelled { .. }, _) => None,
            (_, Wake::Announce) => Some(content.clone()),
            (_, Wake::StillHeld { since_ms }) => Some(render_still_held(&report, since_ms)),
            (_, Wake::Quiet) => None,
        },
        (false, false, false) if rearmed.is_some() => Some(content.clone()),
        (false, false, false) => match wake {
            Wake::Announce => Some(content.clone()),
            Wake::StillHeld { since_ms } => Some(render_still_held(&report, since_ms)),
            // A streak's end is news even on a row that is otherwise not.
            Wake::Quiet => cleared_line.clone(),
        },
    };
    let delivered = match &message {
        Some(message) => try_deliver(orch, db, project_id, &lane.notify, message).await,
        None if batched => Ok(()),
        None => {
            match &verdict {
                CadenceVerdict::Withdrawn { cause } => log::info!(
                    "main cadence {} on {}: cancelled ({cause}); not posted",
                    lane.check,
                    lane.platform
                ),
                _ => log::info!(
                    "main cadence {} on {}: identical to its predecessor, so recorded and not posted",
                    lane.check,
                    lane.platform
                ),
            }
            Ok(())
        }
    };
    if let Err(error) = delivered {
        // An attempted send is not an announcement. A retry must not turn a
        // failed Announce into Quiet, or discard the interruption it should cite.
        {
            let mut slots = orch.main_cadence.lock().unwrap();
            match previous_standing {
                Some(standing) => {
                    slots.standing.insert(lane_key, standing);
                }
                None => {
                    slots.standing.remove(&lane_key);
                }
            }
            match previous_filing_notice {
                Some(at) => {
                    slots.filing_notices.insert(project_id.to_string(), at);
                }
                None => {
                    slots.filing_notices.remove(project_id);
                }
            }
            if let Some(interruption) = rearmed {
                slots.interrupted(project_id, interruption);
            }
        }
        // Nor may it lose the streak's clearing, which the retry posts.
        if let Some(cleared) = cleared {
            restart_streaks::restore(orch, cleared).await;
        }
        return Err(error);
    }
    if batched {
        // Past one cancel, the escalation posted as the lane started stands
        // in for the boot re-arm's citation, and a pass cancelled yet again is
        // counted and announced by the next boot.
        let wake = match (&verdict, escalated) {
            (CadenceVerdict::Cancelled { .. }, true) => Wake::Quiet,
            _ => wake,
        };
        let mut notes = Vec::new();
        if let (Some(interruption), false) = (&rearmed, escalated) {
            notes.push(format!(
                "re-armed at boot: this pass succeeds {}",
                interruption.describe()
            ));
        }
        notes.extend(cleared_line);
        let row = bout_row(lane, &report, movement, wake, notes, filing_news);
        record_into_bout(orch, project_id, lane, row, now);
    }
    if let Some(interruption) = &rearmed {
        let count = !verdict.is_complete();
        if acknowledge_interruption(&orch.db.local, project_id, interruption, count).await {
            restart_streaks::refresh(orch, project_id, &lane.check, &lane.platform).await;
        }
    }
    Ok(())
}

fn filing_notice_due(orch: &Orchestrator, project_id: &str, note: &str, now: i64) -> bool {
    if note.is_empty() {
        return false;
    }
    let mut slots = orch.main_cadence.lock().unwrap();
    if slots
        .filing_notices
        .get(project_id)
        .is_some_and(|last| now - last < SILENCE_BOUND_MS)
    {
        return false;
    }
    slots.filing_notices.insert(project_id.to_string(), now);
    true
}

async fn retry_incident_intents(orch: &Orchestrator, db: &LocalDb) {
    match crate::execution::main_incidents_store::drain_pending(db, now_ms() / 1000).await {
        Ok(links) => {
            let mut notices: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
            for link in links.into_iter().filter(|link| link.created) {
                let Some((project, number)) = link
                    .issue_uri
                    .strip_prefix("cairn://p/")
                    .and_then(|uri| uri.split_once('/'))
                else {
                    continue;
                };
                let Ok(number) = number.parse::<i64>() else {
                    continue;
                };
                match db
                    .query_opt(
                        "SELECT p.id,t.name FROM issues i JOIN projects p ON p.id=i.project_id
                     JOIN threads t ON t.id=i.parent_thread_id WHERE p.key=?1 AND i.number=?2",
                        (project.to_string(), number),
                        |row| Ok((row.text(0)?, row.text(1)?)),
                    )
                    .await
                {
                    Ok(Some(owner)) => notices.entry(owner).or_default().push(link.issue_uri),
                    other => log::warn!(
                        "main incident retry filed an issue but could not resolve its owner: {other:?}"
                    ),
                }
            }
            for ((project, thread), links) in notices {
                let content = format!(
                    "Durable main incident filing resumed (no executions started):\n{}",
                    links
                        .iter()
                        .map(|uri| format!("- {uri}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                );
                if filing_notice_due(orch, &project, &content, now_ms()) {
                    deliver(orch, db, &project, &thread, &content).await;
                }
            }
        }
        Err(error) => log::error!(
            "main incident startup/heartbeat retry failed; pending evidence retained: {error}"
        ),
    }
}

/// Filing's note for a cadence notice, and whether the report's observation
/// still holds reds for corroboration.
async fn incident_note(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    notify: &str,
    report: &CadenceReport<'_>,
    delivery: Option<(&str, i64)>,
) -> (String, bool) {
    use crate::execution::main_incidents_store as store;

    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let result = match cairn_core_base::issues::authorship::installation_machine_authorship(
        orch.anon_device_manager.device_id(),
        orch.services.clock.now(),
    ) {
        Ok(authorship) => {
            incidents::record(
                db,
                project_id,
                project_key,
                notify,
                report,
                authorship,
                delivery,
                &names,
                Some(&orch.config_dir),
            )
            .await
        }
        Err(error) => Err(error),
    };
    let held_until_ms = result
        .as_ref()
        .ok()
        .and_then(|recorded| recorded.held_until_ms);
    if let Some((event_key, _)) = delivery {
        let acknowledged = match held_until_ms {
            // Left unacknowledged on purpose: the source keeps the observation
            // and comes back when a new row lands on the lane or the wait ends.
            Some(until_ms) => {
                store::hold_source(db, project_id, event_key, (until_ms + 999) / 1000).await
            }
            None => {
                store::finish_source(
                    db,
                    project_id,
                    event_key,
                    result.as_ref().err().map(ToString::to_string),
                    now_ms() / 1000,
                )
                .await
            }
        };
        if let Err(error) = acknowledged {
            return (
                format!("\nIncident source acknowledgement failed: {error}; retained for retry.\n"),
                held_until_ms.is_some(),
            );
        }
    }
    let mut note = match result {
        Ok(recorded) => recorded.note,
        Err(error) => {
            log::error!(
                "main incident filing failed; durable source retained for cadence retry: {error}"
            );
            format!(
                "\n**Incident filing failed:** {error}. The durable source remains available for the existing cadence to retry.\n"
            )
        }
    };
    match crate::execution::main_incidents_store::source_health(
        db,
        Some(project_id),
        delivery.map(|(event_key, _)| event_key),
        now_ms() / 1000,
    )
    .await
    {
        Ok(health) if health.backlogged() => note.push_str(&format!(
            "\n{health}. The existing cadence retries these sources.\n"
        )),
        Err(error) => note.push_str(&format!(
            "\nIncident source backlog could not be read: {error}.\n"
        )),
        _ => {}
    }
    (note, held_until_ms.is_some())
}

async fn replay_covered_incidents(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    row: &CadenceRow,
) {
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let chain = main_chain(orch, context.repository, &row.commit).ok();
    let comparison = comparison_for(
        db,
        context.project_id,
        context.project_key,
        lane,
        Some(row),
        chain.as_ref(),
        &names,
    )
    .await;
    let bracket = match comparison.previous() {
        Some(previous) => {
            merge_bracket(
                orch,
                db,
                context.project_id,
                context.project_key,
                context.repository,
                &previous.commit,
                &row.commit,
            )
            .await
        }
        None => Bracket::default(),
    };
    let verdict = CadenceVerdict::Complete(row.clone());
    let report = CadenceReport {
        check: &lane.check,
        platform: &lane.platform,
        kind: lane.verdict,
        commit: Some(&row.commit),
        verdict: &verdict,
        comparison: &comparison,
        bracket: &bracket,
        now_ms: now_ms(),
        rearmed: None,
    };
    let (note, _) = incident_note(
        orch,
        db,
        context.project_id,
        context.project_key,
        &lane.notify,
        &report,
        Some((&format!("observation:{}", row.id), row.ran_at_ms)),
    )
    .await;
    if filing_notice_due(orch, context.project_id, &note, report.now_ms) {
        deliver(orch, db, context.project_id, &lane.notify, &note).await;
    }
}

/// An elapsed duration as the fleet prints one (`808815ms`, `3m34s`, `2h 5m`).
static ELAPSED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:\d+(?:\.\d+)?(?:ms|[smhd]))+\b").unwrap());
/// One outstanding debt's ids, as `Fleet::describe_purpose_debt` opens it.
static DEBT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"request (\S+) attempt (\S+?),").unwrap());

/// The announce step's one predicate, before the lane's standing non-verdict
/// is consulted ([`CadenceSlots::wake`]): a complete row and what it tells its
/// thread ([`row_moved`]), or a non-verdict and what makes it the same as
/// another.
///
/// A **hold** (the fleet refused to dispatch because the lane's question still
/// owes a displaced answer's confirmed death) is the debt it waits on: its
/// reason and each outstanding request and attempt, whatever the tip, since
/// only settling the debt ends it. A **suppression** is its inputs and its
/// reason: it lifts when they change. Any other non-verdict is its inputs (the
/// tip, when it died before resolving them) and its cause with every elapsed
/// duration elided, since a retry of an unchanged refusal differs only in how
/// long ago its evidence was measured. A restart cancellation is its restart.
fn observe(
    kind: LaneVerdict,
    verdict: &CadenceVerdict,
    comparison: &Comparison,
    commit: Option<&str>,
    attempted: &Attempted,
) -> Observed {
    let (class, cause) = match verdict {
        CadenceVerdict::Complete(row) => {
            return Observed::Row {
                moved: row_moved(kind, row, comparison),
            };
        }
        CadenceVerdict::NoVerdict { cause, .. } => ("no-verdict", cause),
        CadenceVerdict::Death { cause, .. } => ("death", cause),
        CadenceVerdict::ConfigurationWarning { cause } => {
            return Observed::Unobserved {
                identity: format!("configuration-warning\n{cause}"),
                reminds: false,
            };
        }
        CadenceVerdict::AwaitingAdoption { request_id, .. } => {
            return Observed::Unobserved {
                identity: format!("awaiting-adoption\n{request_id}"),
                reminds: false,
            };
        }
        CadenceVerdict::Cancelled {
            stopped_at_unix_ms, ..
        } => {
            return Observed::Unobserved {
                identity: format!("cancelled\n{stopped_at_unix_ms}"),
                reminds: false,
            };
        }
        CadenceVerdict::Withdrawn { .. } => return Observed::Withdrawn,
    };
    let identity = match hold_debts(cause) {
        Some((reason, debts)) => format!("hold\n{class}\n{reason}\n{debts}"),
        None => {
            let anchor = attempted
                .inputs
                .as_deref()
                .or(verdict.row().map(|row| row.commit.as_str()))
                .or(commit)
                .unwrap_or_default();
            let class = if attempted.suppressed {
                NO_VERDICT_SUPPRESSED
            } else {
                class
            };
            format!("{class}\n{anchor}\n{}", ELAPSED.replace_all(cause, "…"))
        }
    };
    Observed::Unobserved {
        identity,
        reminds: !attempted.suppressed,
    }
}

/// The debt a hold waits on, when `cause` is the fleet's refusal to dispatch a
/// second answer to a question that still owes a confirmed death: the reason
/// it was refused under, and each outstanding request and attempt. Nothing else
/// in the refusal identifies the hold; the rest says how long ago each piece of
/// its evidence was measured.
fn hold_debts(cause: &str) -> Option<(&str, String)> {
    let at = cause.find(PURPOSE_OWES_DEATH)?;
    let head = &cause[..at];
    let reason = head
        .rsplit_once("purpose ")
        .map_or(head, |(reason, _)| reason)
        .trim();
    let mut debts: Vec<String> = DEBT
        .captures_iter(&cause[at..])
        .map(|ids| format!("{} {}", &ids[1], &ids[2]))
        .collect();
    debts.sort();
    debts.dedup();
    Some((reason, debts.join(" | ")))
}

/// Whether a complete row moved anything since its predecessor: the one
/// decision both the lane's standing ([`observe`]) and its bout read. See
/// [`row_movement`].
fn row_moved(kind: LaneVerdict, row: &CadenceRow, comparison: &Comparison) -> bool {
    row_movement(kind, row, comparison).moved()
}

/// What a complete row moved since its predecessor.
///
/// A row with no predecessor moved: a baseline, or a lane whose history could
/// not be read. An exit lane's row moved unless it is a green after a green:
/// its verdict is its exit, so two greens say the same thing whichever hosts
/// ran them. A red after a red moved too, because nothing an exit row stores
/// tells one failure behind an exit code from another: its output tail carries
/// build paths, the crates that happened to recompile and timings, which differ
/// between runs of one failure. A per-test row moved unless it was measured
/// against its own host's previous row and turned nothing red or green,
/// observed no red test for the first time, lost no test, skipped no test that
/// was red or passed, found no new failure the host explains, and moved no plan-audit
/// finding or state: then its failing tests and findings are exactly the
/// previous row's. A row measured against another host's is the first on its
/// host, which moved. A test first observed green moved nothing on its own: it
/// is new, and a rename's move is the removal beside it.
///
/// A row that moved nothing is not news, however long after its predecessor
/// it ran and whether it is green or an unchanged red: its bout counts it.
fn row_movement(kind: LaneVerdict, row: &CadenceRow, comparison: &Comparison) -> bouts::Movement {
    use bouts::Fact;
    let mut movement = bouts::Movement::default();
    let Some(previous) = comparison.previous() else {
        movement.moves.push(match comparison {
            Comparison::Unavailable { .. } => "its history could not be read".to_string(),
            _ => "the lane's baseline".to_string(),
        });
        return movement;
    };
    if previous.governing_revision != row.governing_revision {
        movement.moves.push(format!(
            "governing configuration changed from {} to {}",
            revision_label(previous.governing_revision.as_ref()),
            revision_label(row.governing_revision.as_ref())
        ));
    }
    match kind {
        LaneVerdict::Exit => match (previous.verdict_passed, row.verdict_passed) {
            (true, true) => {}
            (true, false) => movement
                .moves
                .push(format!("newly red (exit {})", row.exit_code)),
            (false, true) => movement.moves.push("newly green".to_string()),
            (false, false) => movement.moves.push(format!(
                "red again (exit {}); an exit row cannot tell one failure from another",
                row.exit_code
            )),
        },
        LaneVerdict::PerTest => {
            if !matches!(comparison, Comparison::SameExecutor { .. }) {
                movement.moves.push(format!(
                    "the first row on `{}`, compared with the {}",
                    host(row),
                    armed(previous)
                ));
                return movement;
            }
            let diff = row_diff(row, comparison);
            movement.moves.extend(
                diff.host_conditions
                    .iter()
                    .filter(|group| !group.tests.is_empty())
                    .map(HostConditionGroup::headline),
            );
            if diff.red_now_skipped > 0 {
                movement.moves.push(format!(
                    "{} red test{} now skipped",
                    diff.red_now_skipped,
                    plural(diff.red_now_skipped)
                ));
            }
            // An audit that stopped or started judging moved no finding, but a
            // row saying nothing about it would read as clean.
            if audit_state(row) != audit_state(previous) {
                movement.moves.push(
                    match audit_state(row) {
                        Some(true) => "plan audit judging again",
                        Some(false) => "plan audit not evaluated",
                        None => "no plan audit recorded",
                    }
                    .to_string(),
                );
            }
            let grouped = |groups: &FailureGroups<'_>| -> Vec<String> {
                groups
                    .iter()
                    .flat_map(|(_, tests)| tests.iter().map(|test| test.to_string()))
                    .collect()
            };
            let listed = |tests: &[&str]| -> Vec<String> {
                tests.iter().map(|test| test.to_string()).collect()
            };
            for (fact, tests) in [
                (Fact::NewlyRed, grouped(&diff.newly_red)),
                (Fact::FirstRed, grouped(&diff.first_red)),
                (Fact::AuditNewlyRed, listed(&diff.audit_newly_red)),
                (Fact::NewlySkipped, listed(&diff.newly_skipped)),
                (Fact::Removed, listed(&diff.removed)),
                (Fact::NewlyGreen, listed(&diff.newly_green)),
                (Fact::AuditNewlyGreen, listed(&diff.audit_newly_green)),
                (Fact::FirstGreen, listed(&diff.first_green)),
            ] {
                movement
                    .tests
                    .extend(tests.into_iter().map(|test| (fact, test)));
            }
        }
    }
    movement
}

/// A heartbeat found `lane` answered by `covered`: it joins the heartbeat's
/// bout as a quiet lane, unless any row of the lane is newer than
/// [`HEARTBEAT`].
async fn tell_quiet_lane(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    covered: &CadenceRow,
) {
    let latest = db
        .query_opt(
            "SELECT MAX(ran_at) FROM check_result_observations
              WHERE project_id = ?1 AND check_name = ?2 AND cadence = 'main' AND verdict_platform = ?3",
            (
                context.project_id.to_string(),
                lane.check.clone(),
                lane.platform.clone(),
            ),
            |row| row.opt_i64(0),
        )
        .await
        .ok()
        .flatten()
        .flatten()
        .unwrap_or(covered.ran_at_ms);
    // A promoted landing is main's row too: the lane was heard then.
    let promoted = cairn_db::storage::check_promotions::newest_promoted_run(
        db,
        context.project_id,
        &lane.check,
        &lane.platform,
    )
    .await
    .ok()
    .flatten()
    .map(|(_, ran_at)| ran_at);
    let latest = latest.max(promoted.unwrap_or(i64::MIN));
    let now = now_ms();
    if let Some(row) = quiet_lane_row(lane, covered, latest, now) {
        record_heartbeat_row(orch, context.project_id, lane, row, now);
    }
}

/// `lane`'s row in a heartbeat bout when `covered` answers its inputs: none
/// when the lane's newest row of any kind, at `latest_ms`, is newer than
/// [`HEARTBEAT`], since a lane heard from within the interval has nothing to
/// say.
fn quiet_lane_row(
    lane: &CadenceLane,
    covered: &CadenceRow,
    latest_ms: i64,
    now: i64,
) -> Option<bouts::BoutRow> {
    if now - latest_ms < HEARTBEAT.as_millis() as i64 {
        return None;
    }
    Some(bouts::BoutRow {
        lane: lane.key(),
        host: Some(host(covered).to_string()),
        commit: Some(covered.commit.clone()),
        observation: Some(covered.reference.clone()),
        merges: Vec::new(),
        outcome: bouts::Outcome::Quiet,
        notes: Vec::new(),
        announced: false,
    })
}

/// A heartbeat deferred `lane`: when main has held landings its newest
/// complete row does not cover for over [`OVERDUE_MS`], the lane is overdue,
/// and its bout says so as news.
async fn tell_overdue_lane(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
) {
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let adopted = accepted_cadence_observations(orch, context.project_id, lane)
        .await
        .unwrap_or_default();
    let unreadable = |what: &str, error: String| {
        log::warn!(
            "main cadence {} on {}: deferred by the heartbeat, and its {what} is unreadable, so whether it is overdue is unknown: {error}",
            lane.check,
            lane.platform
        );
    };
    let chain = match main_chain(orch, context.repository, context.commit) {
        Ok(chain) => chain,
        Err(error) => return unreadable("first-parent chain", error),
    };
    let newest = match latest_complete_row(
        db,
        context.project_id,
        context.project_key,
        lane,
        RowFilter {
            main_chain: Some(&chain),
            adopted_observations: Some(&adopted),
            ..RowFilter::default()
        },
        &names,
    )
    .await
    {
        Ok(newest) => newest,
        Err(error) => return unreadable("newest complete row", error),
    };
    let landings = match &newest {
        Some(row) => {
            let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
            match landings_since(&jj, context.repository, &row.commit, context.commit) {
                Ok(landings) => landings,
                Err(error) => return unreadable("landings since its newest row", error),
            }
        }
        None => Vec::new(),
    };
    let last = orch
        .main_cadence
        .lock()
        .unwrap()
        .outcomes
        .get(&(context.project_id.to_string(), lane.key()))
        .cloned();
    let now = now_ms();
    let Some(line) = overdue_line(newest.as_ref(), &landings, last.as_ref(), now) else {
        return;
    };
    let row = bouts::BoutRow {
        lane: lane.key(),
        host: None,
        commit: Some(context.commit.to_string()),
        observation: newest.map(|row| row.reference),
        merges: Vec::new(),
        outcome: bouts::Outcome::Unobserved { line, news: true },
        notes: Vec::new(),
        announced: false,
    };
    record_heartbeat_row(orch, context.project_id, lane, row, now);
}

/// A deferred lane's overdue line, or none while it is not overdue: its newest
/// complete row covers every landing older than [`OVERDUE_MS`]. `landings` are
/// the committer times of main's landings since `newest`; a lane with no
/// complete row on main's recent chain is overdue outright.
fn overdue_line(
    newest: Option<&CadenceRow>,
    landings: &[u64],
    last: Option<&LaneOutcome>,
    now: i64,
) -> Option<String> {
    let uncovered = match newest {
        Some(row) => {
            let oldest = i64::try_from(*landings.iter().min()?).unwrap_or(i64::MAX);
            if now - oldest < OVERDUE_MS {
                return None;
            }
            format!(
                "overdue — {} merge{} since its last complete row (`{}`), the oldest landed {} ago",
                landings.len(),
                plural(landings.len()),
                short_commit(&row.commit),
                age(now, oldest)
            )
        }
        None => format!("overdue — no complete row on main's last {BRACKET_SCAN} landings"),
    };
    let last = match last {
        Some(outcome) => format!(
            "last attempt: {} at {}, {} ago",
            outcome.summary,
            outcome.tip.as_deref().map_or_else(
                || "an unresolved tip".to_string(),
                |tip| format!("`{}`", short_commit(tip))
            ),
            age(now, outcome.at_unix_ms)
        ),
        None => "no attempt reported since the runner started".to_string(),
    };
    Some(format!(
        "{uncovered}; deferred, every machine that could run it drained by the operator or leased; {last}"
    ))
}

/// Record a heartbeat's own row for `lane` into the bout the heartbeat's pass
/// armed it into. A heartbeat run always is: its lanes come only from an
/// offer, which arms them.
fn record_heartbeat_row(
    orch: &Orchestrator,
    project_id: &str,
    lane: &CadenceLane,
    row: bouts::BoutRow,
    now: i64,
) {
    let armed =
        orch.main_cadence
            .lock()
            .unwrap()
            .bouts
            .is_armed(project_id, &lane.notify, &lane.key());
    if !armed {
        log::warn!(
            "main cadence {} on {}: a heartbeat row for a lane no bout armed is not told",
            lane.check,
            lane.platform
        );
        return;
    }
    record_into_bout(orch, project_id, lane, row, now);
}

/// Record `row` into `lane`'s bout, starting the bout's cap on its first row.
fn record_into_bout(
    orch: &Orchestrator,
    project_id: &str,
    lane: &CadenceLane,
    row: bouts::BoutRow,
    now: i64,
) {
    let opened = orch
        .main_cadence
        .lock()
        .unwrap()
        .bouts
        .record(project_id, &lane.notify, row, now);
    if opened {
        watch_bout_cap(orch, project_id);
    }
}

/// A lane run that ended without reaching its report (it panicked) still owes
/// its lane the loudest message.
async fn announce_lane_death(orch: &Orchestrator, tip: &Tip, lane: &CadenceLane, cause: String) {
    let Ok(db) = cairn_core_base::routing::owning_db_for_project(&orch.db, &tip.project_id).await
    else {
        return;
    };
    report_lane(
        orch,
        &db,
        &tip.project_id,
        &tip.project_key,
        Some(&tip.repository),
        lane,
        Some(&tip.commit),
        cancelled_by_restart(
            CadenceVerdict::Death { row: None, cause },
            orch.fleet.runner_stopping_since(),
        ),
        &Attempted::default(),
    )
    .await;
}

/// A pass that failed before reaching its lanes still owes each lane in its
/// scope its loudest message. The tip's contract was unreadable, so the lanes
/// come from the project checkout's configuration.
async fn announce_pass_failure(
    orch: &Orchestrator,
    project_id: &str,
    scope: &LaneScope,
    cause: &str,
) {
    let Ok(db) = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await else {
        return;
    };
    let Ok(context) = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    else {
        return;
    };
    if context.is_workspace() {
        return;
    }
    let Some(checks) = crate::config::project_settings::load_checks(&context.source()) else {
        return;
    };
    let lanes: Vec<CadenceLane> = cadence_lanes(&checks)
        .into_iter()
        .filter(|lane| scope.includes(lane))
        .collect();
    if lanes.is_empty() {
        return;
    }
    let Ok(project_key) = project_key(&db, project_id).await else {
        return;
    };
    for lane in lanes {
        report_lane(
            orch,
            &db,
            project_id,
            &project_key,
            None,
            &lane,
            None,
            cancelled_by_restart(
                CadenceVerdict::Death {
                    row: None,
                    cause: format!("the cadence pass failed before this lane could run: {cause}"),
                },
                orch.fleet.runner_stopping_since(),
            ),
            &Attempted::default(),
        )
        .await;
    }
}

async fn deliver(orch: &Orchestrator, db: &LocalDb, project_id: &str, thread: &str, content: &str) {
    if let Err(error) = try_deliver(orch, db, project_id, thread, content).await {
        log::error!("{error}; undelivered:\n{content}");
    }
}

/// Tell every due bout of `project_id` to its thread: one waking message when
/// anything in it is news, else one passive one. See [`bouts`].
async fn deliver_bouts(orch: &Orchestrator, project_id: &str) {
    let tellings = orch
        .main_cadence
        .lock()
        .unwrap()
        .due_bouts(project_id, now_ms());
    if tellings.is_empty() {
        return;
    }
    let db = match cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await {
        Ok(db) => db,
        Err(error) => {
            for telling in tellings {
                log::error!(
                    "main cadence bout for project {project_id}: the project's database is unreachable: {error}; undelivered:\n{}",
                    telling.content
                );
            }
            return;
        }
    };
    for telling in tellings {
        let sent = if telling.wakes {
            try_deliver(orch, &db, project_id, &telling.thread, &telling.content).await
        } else {
            let key = format!("{}{project_id}:{}", bouts::BOUT_KEY, telling.thread);
            try_deliver_passive(
                orch,
                &db,
                project_id,
                &telling.thread,
                &key,
                &telling.content,
            )
            .await
        };
        if let Err(error) = sent {
            log::error!("{error}; undelivered:\n{}", telling.content);
        }
    }
}

/// Tell `project_id`'s bouts that have not settled once their cap has passed.
fn watch_bout_cap(orch: &Orchestrator, project_id: &str) {
    let orch = orch.clone();
    let project_id = project_id.to_string();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(bouts::BOUT_CAP_MS as u64)).await;
        deliver_bouts(&orch, &project_id).await;
    });
}

/// What `report` contributes to its lane's bout.
fn bout_row(
    lane: &CadenceLane,
    report: &CadenceReport<'_>,
    movement: Option<bouts::Movement>,
    wake: Wake,
    notes: Vec<String>,
    announced: bool,
) -> bouts::BoutRow {
    let row = report.verdict.row();
    let outcome = match report.verdict {
        CadenceVerdict::Complete(row) => {
            let movement = movement.unwrap_or_default();
            bouts::Outcome::Row {
                green: row.verdict_passed,
                recovered: wake == Wake::Announce && !movement.moved(),
                movement,
            }
        }
        _ => bouts::Outcome::Unobserved {
            line: unobserved_line(report, wake),
            news: wake != Wake::Quiet,
        },
    };
    bouts::BoutRow {
        lane: lane.key(),
        host: row.map(|row| host(row).to_string()),
        commit: report
            .commit
            .or(row.map(|row| row.commit.as_str()))
            .map(str::to_string),
        observation: row.map(|row| row.reference.clone()),
        merges: report.bracket.merges.clone(),
        outcome,
        notes,
        announced,
    }
}

/// A non-verdict as its bout lists it: its class and the first line of its
/// cause. The lane's observation, when it recorded one, carries the rest.
fn unobserved_line(report: &CadenceReport<'_>, wake: Wake) -> String {
    let first_line = |cause: &str| truncate(cause.lines().next().unwrap_or_default().trim(), 240);
    let line = match report.verdict {
        CadenceVerdict::Death { cause, .. } => format!("death — {}", first_line(cause)),
        CadenceVerdict::NoVerdict { cause, .. } => format!("no-verdict — {}", first_line(cause)),
        CadenceVerdict::Cancelled {
            stopped_at_unix_ms, ..
        } => format!("cancelled by restart at {}", stamp(*stopped_at_unix_ms)),
        CadenceVerdict::Withdrawn { cause } => format!("cancelled — {}", first_line(cause)),
        CadenceVerdict::ConfigurationWarning { .. }
        | CadenceVerdict::AwaitingAdoption { .. }
        | CadenceVerdict::Complete(_) => outcome_summary(report.kind, report.verdict),
    };
    match wake {
        Wake::StillHeld { since_ms } => format!(
            "still held for {} since {}: {line}",
            age(report.now_ms, since_ms),
            stamp(since_ms)
        ),
        _ => line,
    }
}

async fn notify_thread_id(db: &LocalDb, project_id: &str, thread: &str) -> Result<String, String> {
    cairn_core_base::threads::address::thread_id_in_project(
        db,
        project_id,
        &cairn_uri::ThreadHome::top(thread),
    )
    .await
    .map_err(|error| format!("main cadence notify thread lookup failed: {error}"))?
    .ok_or_else(|| format!("main cadence notify thread {thread:?} does not exist"))
}

async fn try_deliver(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    thread: &str,
    content: &str,
) -> Result<(), String> {
    let thread_id = notify_thread_id(db, project_id, thread).await?;
    crate::messages::delivery::append_thread_message(
        orch,
        db,
        &thread_id,
        crate::messages::delivery::ThreadSender::System {
            name: SENDER,
            uri: REPORTER_URI,
        },
        content,
        crate::messages::reporters::MAIN_CADENCE.urgency,
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("main cadence delivery to thread {thread:?} failed: {error}"))
}

/// Deliver `content` to `thread` passively, under `key`. A passive push never
/// rouses an idle thread: it rides into the thread's next turn. A keyed push
/// supersedes an undelivered push of the same key in place
/// (`cairn_attention::direct`), so a newer one replaces one the thread has not
/// read yet. It is written only as a direct to the thread's session, not into
/// its message channel: the observation rows are the record. A thread session
/// that has never run has no next turn to ride along with, so nothing is
/// written for it.
async fn try_deliver_passive(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    thread: &str,
    key: &str,
    content: &str,
) -> Result<(), String> {
    let thread_id = notify_thread_id(db, project_id, thread).await?;
    if !crate::threads::thread_is_active(db, &thread_id).await? {
        return Err(format!("main cadence notify thread {thread:?} is closed"));
    }
    let key = key.to_string();
    let line = content.to_string();
    let written = db
        .write(move |conn| {
            let (thread_id, key, line) = (thread_id.clone(), key.clone(), line.clone());
            Box::pin(async move {
                let job = crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await?;
                let mut rows = conn
                    .query(
                        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
                        cairn_db::turso::params![job.as_str()],
                    )
                    .await?;
                let run = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                let Some(run) = run else {
                    return Ok(false);
                };
                cairn_attention::direct::insert_reporter_direct_push_conn(
                    conn,
                    &job,
                    &run,
                    SENDER,
                    &line,
                    crate::models::DeliveryUrgency::Passive,
                    Some(&key),
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|error| {
            format!("main cadence passive delivery to thread {thread:?} failed: {error}")
        })?;
    if written {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
        orch.notifier.emit_change("attention_pushes");
    } else {
        log::info!(
            "main cadence: thread {thread:?} has never run, so a passive notice has no turn to ride along with"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TestOutcome {
    Passed,
    Skipped,
    Failed(Failure),
}

/// What a failed test's excerpt says, and when the test ran.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Failure {
    /// See [`failure_signature`].
    pub(crate) signature: String,
    /// The machine condition the excerpt names, if any: see [`host_condition`].
    pub(crate) host_condition: Option<&'static HostCondition>,
    /// The bound the excerpt says ended the test, if one did: see
    /// [`BOUND_ENDINGS`].
    pub(crate) ending: Option<BoundEnding>,
    /// Where the test ran on its lane's timeline, when the row recorded its
    /// start.
    pub(crate) span: Option<Span>,
}

impl Failure {
    fn from_excerpt(excerpt: &str) -> Self {
        Self {
            signature: failure_signature(excerpt),
            host_condition: host_condition(excerpt),
            ending: bound_ending(excerpt),
            span: None,
        }
    }

    fn ran(self, span: Option<Span>) -> Self {
        Self { span, ..self }
    }
}

/// Where a test ran on its lane's timeline: milliseconds from the lane's
/// origin to its start and to its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    start_ms: i64,
    end_ms: i64,
}

impl Span {
    /// The span a per-test row's start offset and duration describe; `None`
    /// unless it recorded both.
    fn recorded(started_offset_ms: Option<i64>, duration_ms: Option<i64>) -> Option<Self> {
        let start_ms = started_offset_ms.filter(|start| *start >= 0)?;
        let duration_ms = duration_ms.filter(|duration| *duration >= 0)?;
        Some(Self {
            start_ms,
            end_ms: start_ms.saturating_add(duration_ms),
        })
    }

    fn overlaps(&self, from_ms: i64, to_ms: i64) -> bool {
        self.start_ms <= to_ms && from_ms <= self.end_ms
    }
}

/// One whole-suite observation, read back from the store: the cadence's own
/// attempt, or a row of any cadence it is compared with or covered by.
#[derive(Clone, Debug)]
pub(crate) struct CadenceRow {
    pub(crate) id: String,
    /// Canonical citation: `cairn://p/{key}/check-observations/{handle}`.
    pub(crate) reference: String,
    pub(crate) commit: String,
    pub(crate) governing_revision: Option<ConfigRevision>,
    pub(crate) input_hash: String,
    /// How the row was armed: `main` for the cadence's own, otherwise the
    /// producer's cadence (`manual`, `review`, `write`).
    pub(crate) cadence: String,
    pub(crate) platform: String,
    /// The executor identity the row recorded: what previous rows are keyed by.
    pub(crate) executor_id: Option<String>,
    /// The executor's public name, for display.
    pub(crate) executor: Option<String>,
    pub(crate) ran_at_ms: i64,
    pub(crate) verdict_passed: bool,
    pub(crate) exit_code: i64,
    pub(crate) complete: bool,
    /// The parsed result's selection (`full`, `empty`, `unknown`, ...), when it
    /// recorded one.
    pub(crate) selection: Option<String>,
    pub(crate) tests: BTreeMap<String, TestOutcome>,
    pub(crate) output_tail: String,
    /// How the store classified the run's failure, when it ended with one.
    pub(crate) failure_kind: Option<CheckFailureKind>,
    /// The wall-clock instant a [`Span`] counts from: the executor's spawn
    /// stamp, when the lane's timeline started there (`phase_origin =
    /// 'executor'`). `None` when the timeline started anywhere else.
    pub(crate) lane_started_at_ms: Option<i64>,
    /// `None` for a lane that carries no audit, such as a row recorded before
    /// the audit existed.
    pub(crate) plan_audit: Option<RowAudit>,
}

/// A row's plan audit as stored: its state and its findings by identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RowAudit {
    pub(crate) evaluated: bool,
    /// Why it was not evaluated.
    pub(crate) note: Option<String>,
    pub(crate) findings: BTreeMap<String, AuditFinding>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AuditFinding {
    pub(crate) status: String,
    pub(crate) issue: Option<String>,
    pub(crate) excerpt: Option<String>,
}

impl RowAudit {
    /// Whether this finding holds this row red.
    pub(crate) fn gates(&self, finding: &str) -> bool {
        self.findings
            .get(finding)
            .is_some_and(|finding| plan_audit_status_gates(&finding.status))
    }

    fn gating(&self) -> impl Iterator<Item = (&String, &AuditFinding)> {
        self.findings
            .iter()
            .filter(|(_, finding)| plan_audit_status_gates(&finding.status))
    }
}

impl CadenceRow {
    fn audit_gating(&self) -> usize {
        self.plan_audit
            .as_ref()
            .map_or(0, |audit| audit.gating().count())
    }

    /// Whether this row's nonzero exit is the plan audit's own, on a run that was
    /// otherwise clean: a named red, not a runner that failed outside any test.
    fn exit_is_plan_audits(&self) -> bool {
        self.exit_code == i64::from(PLAN_AUDIT_EXIT_CODE) && self.audit_gating() > 0
    }

    fn count(&self, wanted: fn(&TestOutcome) -> bool) -> usize {
        self.tests
            .values()
            .filter(|outcome| wanted(outcome))
            .count()
    }
    fn passed(&self) -> usize {
        self.count(|outcome| *outcome == TestOutcome::Passed)
    }
    fn skipped(&self) -> usize {
        self.count(|outcome| *outcome == TestOutcome::Skipped)
    }
    fn failed(&self) -> usize {
        self.count(|outcome| matches!(outcome, TestOutcome::Failed(_)))
    }
    fn ran(&self) -> usize {
        self.passed() + self.failed()
    }
}

fn cadence_configuration_warning(
    no_verdict: Option<&crate::execution::checks::ManualCheckNoVerdict>,
) -> Option<CadenceVerdict> {
    let no_verdict = no_verdict?;
    (no_verdict.kind == CheckFailureKind::UnknownExecutorName.as_str()).then(|| {
        CadenceVerdict::ConfigurationWarning {
            cause: no_verdict.cause.clone(),
        }
    })
}

/// A lane Cairn cancelled on purpose before it recorded anything: an
/// operator's cancel, a job or issue ending, a newer pass taking its place
/// ([`cairn_fleet::execution_lifetime::CancelCause::is_intentional`]). Decided from the typed
/// cause, never the sentence. A cancel with no recorded cause, or the
/// runner's own stop, is not one: those stay deaths for
/// [`cancelled_by_restart`] to judge.
fn cadence_withdrawal(
    no_verdict: Option<&crate::execution::checks::ManualCheckNoVerdict>,
    cancelled: Option<&cairn_fleet::execution_lifetime::CancelCause>,
    recorded: bool,
) -> Option<CadenceVerdict> {
    let cause = cancelled.filter(|cause| cause.is_intentional())?;
    let cancelled_kind = no_verdict?.kind == CheckFailureKind::Cancelled.as_str();
    (cancelled_kind && !recorded).then(|| CadenceVerdict::Withdrawn {
        cause: cause.sentence(),
    })
}

/// What a lane's attempt amounts to.
#[derive(Clone, Debug)]
pub(crate) enum CadenceVerdict {
    /// A per-test verdict on the whole suite.
    Complete(CadenceRow),
    /// The lane ran to an exit, but its result is not a per-test verdict.
    NoVerdict {
        row: Option<CadenceRow>,
        cause: String,
    },
    /// The lane died before producing a verdict. `row` is the observation it
    /// left when the death shows only in that row's output (a compile the host
    /// ended: see [`host_ended_compile`]); a lane that died before recording an
    /// observation has none.
    Death {
        row: Option<CadenceRow>,
        cause: String,
    },
    /// The declared executor name is unknown; no work was attempted.
    ConfigurationWarning { cause: String },
    /// A remote lane survived shutdown and owes its answer to the next runner.
    AwaitingAdoption {
        machine: String,
        request_id: String,
        stopped_at_unix_ms: i64,
    },
    /// The runner began stopping while the lane ran, and the lane ended
    /// without a result: see [`cancelled_by_restart`].
    Cancelled {
        cause: String,
        stopped_at_unix_ms: i64,
    },
    /// Cairn cancelled the lane on purpose before it produced a result (an
    /// operator's cancel, a newer pass taking its place): see
    /// [`cadence_withdrawal`]. Neither the tree nor a machine was judged and
    /// no row was recorded, so the lane stays unobserved for the next pass to
    /// cover; it files nothing and wakes no one.
    Withdrawn { cause: String },
}

impl CadenceVerdict {
    fn row(&self) -> Option<&CadenceRow> {
        match self {
            CadenceVerdict::Complete(row) => Some(row),
            CadenceVerdict::NoVerdict { row, .. } | CadenceVerdict::Death { row, .. } => {
                row.as_ref()
            }
            CadenceVerdict::Cancelled { .. }
            | CadenceVerdict::Withdrawn { .. }
            | CadenceVerdict::AwaitingAdoption { .. }
            | CadenceVerdict::ConfigurationWarning { .. } => None,
        }
    }
    fn is_complete(&self) -> bool {
        matches!(self, CadenceVerdict::Complete(_))
    }
}

/// Whether a stored row is a per-test verdict on the whole suite. A row with
/// zero tests is never one, whatever its exit code (rulings 695/706): an empty
/// or unknown selection is the absence of a verdict, not a green.
fn classify_row(row: CadenceRow) -> CadenceVerdict {
    if let Some(cause) = death_cause(&row) {
        return CadenceVerdict::Death {
            row: Some(row),
            cause,
        };
    }
    let cause = if row.ran() == 0 {
        Some(format!(
            "no test produced a result (exit {}): a test target that did not compile, or a runner that stopped before running any test",
            row.exit_code
        ))
    } else if !row.complete {
        Some(
            "the per-test enumeration is incomplete, so tests that did not report are unobserved"
                .to_string(),
        )
    } else if !row.verdict_passed && row.failed() == 0 && !row.exit_is_plan_audits() {
        Some(format!(
            "the suite exited {} with no failing test: the runner failed outside any test (a test target that did not compile, a crash, or a hang), so the {} tests that did report are not the whole suite",
            row.exit_code,
            row.ran()
        ))
    } else {
        None
    };
    match cause {
        Some(cause) => CadenceVerdict::NoVerdict {
            row: Some(row),
            cause,
        },
        None => CadenceVerdict::Complete(row),
    }
}

/// Whether a stored row of an exit lane ([`LaneVerdict::Exit`]) is a verdict.
/// Its exit is the verdict once the run's own result vouches for having
/// measured something. A lint that selected nothing, or a run that stopped
/// before it finished measuring, is stored as incomplete, and a green beside it
/// is not one.
fn classify_exit_row(row: CadenceRow) -> CadenceVerdict {
    if let Some(cause) = death_cause(&row) {
        return CadenceVerdict::Death {
            row: Some(row),
            cause,
        };
    }
    let cause = if !row.complete {
        Some(format!(
            "the run exited {} but its own result says it did not run to completion, so it measured nothing a verdict can rest on",
            row.exit_code
        ))
    } else if row.selection.as_deref() == Some("empty") {
        Some(format!(
            "the run exited {} having selected nothing to check, so it measured nothing",
            row.exit_code
        ))
    } else if matches!(row.selection.as_deref(), Some("partial" | "filtered")) {
        Some(
            "the run measured a selected slice, not the whole command this cadence lane observes"
                .to_string(),
        )
    } else {
        None
    };
    match cause {
        Some(cause) => CadenceVerdict::NoVerdict {
            row: Some(row),
            cause,
        },
        None => CadenceVerdict::Complete(row),
    }
}

/// Why a stored row of either lane kind is the lane's death rather than an
/// answer about the tree, when it is one.
fn death_cause(row: &CadenceRow) -> Option<String> {
    host_ended_compile_cause(row)
        .or_else(|| credential_fetch_cause(row))
        .or_else(|| stored_infrastructure_cause(row))
}

/// A stored row the store's own classifier recorded as an infrastructure
/// failure, such as a lane whose spawn could not publish its process event
/// because the runner link went down. The command never answered for the
/// tree, whatever its exit code says. The cause quotes the tail's last line,
/// where the store names the failing step. A row with a failing test keeps
/// its per-test verdict, as the two tail matchers above also leave it.
fn stored_infrastructure_cause(row: &CadenceRow) -> Option<String> {
    const EVIDENCE_CHARS: usize = 240;
    if row.failure_kind != Some(CheckFailureKind::Infrastructure)
        || row.verdict_passed
        || row.failed() > 0
        || row.exit_is_plan_audits()
    {
        return None;
    }
    let evidence: String = row
        .output_tail
        .lines()
        .map(str::trim)
        .rfind(|line| !line.is_empty())
        .unwrap_or("no diagnostic recorded")
        .chars()
        .take(EVIDENCE_CHARS)
        .collect();
    Some(format!(
        "infrastructure: the store recorded this run as an infrastructure failure ({evidence}), so the run exited {} without a verdict on the tree. The failure is Cairn's own, not the code's, so the tree is not implicated and there is no error to match against a break on main",
        row.exit_code
    ))
}

/// The cause a row reports when its compile was ended by the host (see
/// [`host_ended_compile`], the predicate the store's classifier also uses):
/// a death on the execution side of the seam, with no rustc signature to
/// match against a build break on main. Read from the stored tail rather than
/// the stored `failure_kind` so a row stored before the classifier knew this
/// shape still reads as the death it was.
fn host_ended_compile_cause(row: &CadenceRow) -> Option<String> {
    if row.verdict_passed || row.failed() > 0 || row.exit_is_plan_audits() {
        return None;
    }
    let ended = host_ended_compile(&row.output_tail)?;
    let krate = ended
        .krate
        .map(|krate| format!(" while compiling `{krate}`"))
        .unwrap_or_default();
    let exit = row.exit_code;
    Some(match ended.by {
        HostEnding::Signal(signal) => format!(
            "infrastructure: a compiler process in the lane was killed ({signal}){krate}, so the run exited {exit} without a verdict on the tree. No compiler error about the code was printed, so the tree is not implicated: the signal came from outside the compile (a stall stop, a pressure reclaim, a cell operation), and there is no compile error to match against a break on main"
        ),
        HostEnding::Storage(error) => format!(
            "infrastructure: the host's storage failed ({error}){krate}, so the run exited {exit} without a verdict on the tree. The error is the operating system's, not a compiler error about the code, so the tree is not implicated and there is no compile error to match against a break on main"
        ),
        HostEnding::WriteDenied(error) => format!(
            "infrastructure: the operating system refused the compiler's write of its build output ({error}){krate}, so the run exited {exit} without a verdict on the tree. The refusal is the machine's write access to its build directory and recurs until that access changes; it is not a compiler error about the code, so the tree is not implicated and there is no compile error to match against a break on main"
        ),
    })
}

/// A stored row whose run died fetching a git dependency it had no credential
/// for, read from its tail with the same matcher the store's classifier and
/// the executor's GitHub probe use. Such a run never reached the tree.
fn credential_fetch_cause(row: &CadenceRow) -> Option<String> {
    if row.verdict_passed || row.failed() > 0 || row.exit_is_plan_audits() {
        return None;
    }
    let failure = cairn_common::git_credential::credential_failure(&row.output_tail)?;
    let what = failure
        .repository
        .as_ref()
        .map(|repository| format!("git dependency `{repository}`"))
        .unwrap_or_else(|| "a git dependency".to_string());
    let host = failure.host.as_deref().unwrap_or("its host");
    Some(format!(
        "infrastructure: fetching {what} failed for want of a credential for {host}, so the run exited {} without a verdict on the tree. The machine has no usable credential; the tree is not implicated and there is no error to match against a break on main",
        row.exit_code
    ))
}

/// A lane that ended without a result while this runner was stopping was
/// ended by the restart, whatever shape the ending took on the way out: the
/// fleet answers a claim the stop interrupted as cancelled, and a pass cut
/// short fails before its lanes. Neither judged the tree or a machine, and
/// announcing one as a death sent readers looking for a machine fault that was
/// a deploy. A result with a row is the tree's answer, stop or no stop.
/// `checks::StopEnding` states the same rule for turn-end waves and check
/// requests, over the lane outcome rather than the cadence verdict. A lane
/// Cairn cancelled on purpose reaches here as `Withdrawn` and passes through,
/// so an operator's cancel during a stop never reads as the restart's.
fn cancelled_by_restart(verdict: CadenceVerdict, stopping_since: Option<u64>) -> CadenceVerdict {
    let Some(stopped_at) = stopping_since else {
        return verdict;
    };
    match verdict {
        CadenceVerdict::Death { row: None, cause }
        | CadenceVerdict::NoVerdict { row: None, cause } => CadenceVerdict::Cancelled {
            cause,
            stopped_at_unix_ms: i64::try_from(stopped_at).unwrap_or(i64::MAX),
        },
        other => other,
    }
}

/// Record a lane pass the restart cancelled, for the next boot to cite.
async fn record_interruption(
    db: &LocalDb,
    project_id: &str,
    interruption: &Interruption,
) -> Result<(), String> {
    let cancelled_by = interruption.cancelled_by.as_ref();
    db.execute(
        "INSERT OR REPLACE INTO main_cadence_interruptions
           (project_id, check_name, platform, commit_sha, stopped_at, executor_id,
            build_id, source_commit)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        (
            project_id,
            interruption.check.as_str(),
            interruption.platform.as_str(),
            interruption.commit.as_str(),
            interruption.stopped_at_unix_ms,
            interruption.executor_id.as_deref(),
            cancelled_by.map(|stamp| stamp.build_id.as_str()),
            cancelled_by.and_then(|stamp| stamp.source_commit.as_deref()),
        ),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// Retire a cited interruption from the queue. Every deletion outside the
/// boot's transfer comes here, and it holds the queue's one invariant: a
/// cancel leaves the queue only once its lane's streak has counted it. So the
/// queued row is re-read, for the restart its boot stamped on it, and moved
/// through [`restart_streaks::transfer`]; one that cannot be counted stays
/// queued for the next boot. With `count` false (a complete row answered the
/// lane, which ends the streak the cancel would have joined) it is only
/// deleted. Returns whether the lane's streak may have changed.
async fn acknowledge_interruption(
    db: &LocalDb,
    project_id: &str,
    interruption: &Interruption,
    count: bool,
) -> bool {
    let queued = match read_interruptions(db).await {
        Ok(queued) => queued.into_iter().find(|(project, held)| {
            project == project_id
                && held.check == interruption.check
                && held.platform == interruption.platform
                && held.commit == interruption.commit
                && held.stopped_at_unix_ms == interruption.stopped_at_unix_ms
        }),
        Err(error) => {
            log::warn!(
                "could not read the cited cadence interruption back, so it stays queued: {error}"
            );
            return false;
        }
    };
    let Some((_, queued)) = queued else {
        return false;
    };
    if count {
        let boot = restart_streaks::RestartStamp::current();
        return match restart_streaks::transfer(
            db,
            None,
            project_id,
            &queued,
            boot.as_ref(),
            now_ms(),
        )
        .await
        {
            Ok(()) => true,
            Err(error) => {
                log::warn!(
                    "main cadence: {} could not be counted, so it stays queued for the next boot: {error}",
                    queued.describe()
                );
                false
            }
        };
    }
    if let Err(error) = db.execute(
        "DELETE FROM main_cadence_interruptions WHERE project_id=?1 AND check_name=?2 AND platform=?3 AND commit_sha=?4 AND stopped_at=?5",
        (project_id.to_string(), queued.check.clone(), queued.platform.clone(), queued.commit.clone(), queued.stopped_at_unix_ms),
    ).await {
        log::warn!("could not retire cited cadence interruption: {error}");
    }
    false
}

/// Every recorded restart cancel, for the boot to cite. Each is removed only
/// once the boot has counted it into its lane's streak
/// ([`restart_streaks::transfer`]), so a failed count is retried by the next
/// boot.
async fn read_interruptions(db: &LocalDb) -> Result<Vec<(String, Interruption)>, String> {
    db.query_all(
        "SELECT project_id, check_name, platform, commit_sha, stopped_at, executor_id,
                    build_id, source_commit
               FROM main_cadence_interruptions",
        (),
        |row| {
            Ok((
                row.text(0)?,
                Interruption {
                    check: row.text(1)?,
                    platform: row.text(2)?,
                    commit: row.text(3)?,
                    stopped_at_unix_ms: row.i64(4)?,
                    executor_id: row.opt_text(5)?,
                    cancelled_by: row
                        .opt_text(6)?
                        .map(|build_id| restart_streaks::RestartStamp {
                            build_id,
                            source_commit: row.opt_text(7).ok().flatten(),
                        }),
                },
            ))
        },
    )
    .await
    .map_err(|error| error.to_string())
}

/// What a boot does with the queue, without an orchestrator: read every
/// interruption and move each into its streak.
#[cfg(test)]
async fn take_interruptions(db: &LocalDb) -> Result<Vec<(String, Interruption)>, String> {
    let interrupted = read_interruptions(db).await?;
    for (project_id, interruption) in &interrupted {
        restart_streaks::transfer(db, None, project_id, interruption, None, now_ms()).await?;
    }
    Ok(interrupted)
}

/// Resolves a recorded executor identity to its public name.
pub(crate) type ExecutorNames<'a> = &'a (dyn Fn(&str) -> String + Sync);

async fn observation_revision(db: &LocalDb, id: &str) -> Result<Option<ConfigRevision>, String> {
    let (project, source, commit, owner, store) = db.query_one(
        "SELECT project_id, config_source, defined_by_commit_sha, config_project_id, config_store_sha FROM check_result_observations WHERE id=?1",
        (id.to_string(),),
        |r| Ok((r.text(0)?, r.opt_text(1)?, r.opt_text(2)?, r.opt_text(3)?, r.opt_text(4)?)),
    ).await.map_err(|error| error.to_string())?;
    let revision = ConfigRevision::from_storage(
        source.as_deref(),
        commit.as_deref(),
        owner.as_deref(),
        store.as_deref(),
    )?;
    if let Some(revision) = &revision {
        revision.validate_for_project(&project)?;
    }
    Ok(revision)
}

fn revision_label(revision: Option<&ConfigRevision>) -> String {
    match revision {
        Some(ConfigRevision::InTreeCommit(sha)) => format!("InTree commit `{sha}`"),
        Some(ConfigRevision::WorkspaceCommit { project_id, sha }) => {
            format!("Workspace project `{project_id}` store `{sha}`")
        }
        _ => "unknown (legacy provenance unavailable)".into(),
    }
}

/// A promotion's source observation read as main's row at `landed`: the
/// source's own verdict, tests, audit and witness id, with the commit and
/// governing revision main held. Chain depth, the configuration comparison and
/// every rendering then read the landed commit.
async fn load_promoted_row(
    db: &LocalDb,
    project_key: &str,
    observation_id: &str,
    landed: &str,
    names: ExecutorNames<'_>,
) -> Result<CadenceRow, String> {
    let promotion = cairn_db::storage::check_promotions::promotion(db, observation_id, landed)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("observation {observation_id} is not promoted onto {landed}"))?;
    let mut row = load_row(db, project_key, observation_id, names).await?;
    row.commit = promotion.landed_commit_sha;
    row.governing_revision = Some(promotion::landed_revision(&promotion.landed_revision)?);
    Ok(row)
}

/// One observation read back as a [`CadenceRow`]: its verdict, per-test
/// outcomes (plain passes included), audit and governing revision.
pub(crate) async fn load_row(
    db: &LocalDb,
    project_key: &str,
    observation_id: &str,
    names: ExecutorNames<'_>,
) -> Result<CadenceRow, String> {
    let head = db
        .query_opt(
            "SELECT id, CAST(number AS TEXT), commit_sha, COALESCE(verdict_platform, ''),
                    executor_id, ran_at, verdict, exit_code, complete, output_tail, cadence,
                    selection,
                    CASE WHEN phase_origin = 'executor' THEN executor_started_at_unix_ms END,
                    plan_audit_state, plan_audit_note, failure_kind, input_hash
               FROM check_result_observations WHERE id = ?1",
            (observation_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                    row.i64(5)?,
                    row.text(6)?,
                    row.i64(7)?,
                    row.i64(8)?,
                    row.text(9)?,
                    row.text(10)?,
                    row.opt_text(11)?,
                    row.opt_i64(12)?,
                    row.opt_text(13)?,
                    row.opt_text(14)?,
                    row.opt_text(15)?,
                    row.text(16)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("observation {observation_id} does not exist"))?;
    let (
        id,
        handle,
        commit,
        platform,
        executor_id,
        ran_at,
        verdict,
        exit_code,
        complete,
        tail,
        cadence,
        selection,
        lane_started_at_ms,
        plan_audit_state,
        plan_audit_note,
        failure_kind,
        input_hash,
    ) = head;
    let plan_audit = match plan_audit_state {
        None => None,
        Some(state) => Some(RowAudit {
            evaluated: state == "evaluated",
            note: plan_audit_note,
            findings: db
                .query_all(
                    "SELECT finding_id, status, issue, excerpt
                       FROM check_audit_findings WHERE observation_id = ?1",
                    (id.clone(),),
                    |row| {
                        Ok((
                            row.text(0)?,
                            AuditFinding {
                                status: row.text(1)?,
                                issue: row.opt_text(2)?,
                                excerpt: row.opt_text(3)?,
                            },
                        ))
                    },
                )
                .await
                .map_err(|error| error.to_string())?
                .into_iter()
                .collect(),
        }),
    };
    let mut tests: BTreeMap<String, TestOutcome> = db
        .query_all(
            "SELECT test_id, status, failure_excerpt, started_offset_ms, duration_ms
               FROM check_test_results WHERE observation_id = ?1",
            (id.clone(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    Span::recorded(row.opt_i64(3)?, row.opt_i64(4)?),
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .map(|(test, status, excerpt, span)| {
            let outcome = match status.as_str() {
                "passed" => TestOutcome::Passed,
                "skipped" => TestOutcome::Skipped,
                _ => TestOutcome::Failed(
                    Failure::from_excerpt(excerpt.as_deref().unwrap_or("")).ran(span),
                ),
            };
            (test, outcome)
        })
        .collect();
    // The tests that plainly passed are the observation's pass set, not rows
    // (cairn/7717): the diff needs every test the row ran, passes included.
    let passes = {
        let id = id.clone();
        db.read(move |conn| {
            Box::pin(
                async move { cairn_db::storage::check_passes::plain_passes_of(conn, &id).await },
            )
        })
        .await
        .map_err(|error| error.to_string())?
    };
    tests.extend(
        passes
            .into_iter()
            .map(|pass| (pass.test_id, TestOutcome::Passed)),
    );
    Ok(CadenceRow {
        reference: format!("cairn://p/{project_key}/check-observations/{handle}"),
        governing_revision: observation_revision(db, &id).await?,
        input_hash,
        id,
        commit,
        cadence,
        platform,
        executor: executor_id.as_deref().map(names),
        executor_id,
        ran_at_ms: ran_at,
        verdict_passed: verdict == "passed",
        exit_code,
        complete: complete != 0,
        selection,
        tests,
        output_tail: tail,
        failure_kind: failure_kind
            .as_deref()
            .and_then(CheckFailureKind::from_stored),
        lane_started_at_ms,
        plan_audit,
    })
}

/// The default head's first-parent chain, tip first: the trees main has held,
/// back [`BRACKET_SCAN`] landings. A whole-suite row on one of these commits
/// observed a tree main held, whoever armed it (tenet 687: a measurement is
/// keyed to the commit it measured, not to how it was armed).
#[derive(Debug, Default)]
pub(crate) struct MainChain {
    depth: HashMap<String, usize>,
}

impl MainChain {
    /// One commit per line, tip first.
    pub(crate) fn from_log(output: &str) -> Self {
        Self {
            depth: output
                .lines()
                .map(str::trim)
                .filter(|commit| !commit.is_empty())
                .enumerate()
                .map(|(depth, commit)| (commit.to_string(), depth))
                .collect(),
        }
    }

    /// How many landings behind the tip `commit` sits; `None` off the chain.
    pub(crate) fn depth(&self, commit: &str) -> Option<usize> {
        self.depth.get(commit).copied()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.depth.is_empty()
    }

    /// Every commit on the chain, in no particular order.
    pub(super) fn commits(&self) -> impl Iterator<Item = &str> {
        self.depth.keys().map(String::as_str)
    }
}

fn main_chain(orch: &Orchestrator, repository: &Path, tip: &str) -> Result<MainChain, String> {
    first_parent_ancestry(
        &cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        repository,
        tip,
    )
}

/// `tip` and its first-parent ancestors, back [`BRACKET_SCAN`] landings, tip
/// first. Read from main's tip it is the trees main has held; read from a
/// branch's base on main it is the trees main held at or before that base.
pub(crate) fn first_parent_ancestry(
    jj: &cairn_core_base::jj::JjEnv,
    repository: &Path,
    tip: &str,
) -> Result<MainChain, String> {
    let jj = jj.pin_immutable_read(repository, &[tip])?;
    let revset = format!("first_ancestors({tip}, {BRACKET_SCAN})");
    jj.run(
        repository,
        &[
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            &revset,
            "-T",
            r#"commit_id ++ "\n""#,
        ],
        "jj log (main cadence first-parent chain)",
    )
    .map(|output| MainChain::from_log(&output))
}

/// Where a row sits relative to main's tip, nearest first: the tree it
/// observed, then how recently it finished. A row's `ran_at` is its finish, so
/// a long run armed on an older tip can finish after a short one on a newer
/// tip; the tree decides. Without a chain, or off it, only the finish orders.
fn tree_order(chain: Option<&MainChain>, row: &CadenceRow) -> (usize, std::cmp::Reverse<i64>) {
    (
        chain
            .and_then(|chain| chain.depth(&row.commit))
            .unwrap_or(usize::MAX),
        std::cmp::Reverse(row.ran_at_ms),
    )
}

/// Narrows [`latest_complete_row`]'s candidates; every field is optional.
#[derive(Clone, Copy)]
struct RowFilter<'a> {
    /// Only rows recorded for this input key.
    input_hash: Option<&'a str>,
    /// Workspace coverage admits known reusable provenance from this project.
    workspace_project: Option<&'a str>,
    /// Require a direct observation or validated alias at this exact Workspace target.
    workspace_target: Option<(&'a str, &'a str)>,
    /// Fresh exact-target completion may finish intent without granting reuse.
    workspace_completion: bool,
    /// Only rows recorded on this executor.
    executor_id: Option<&'a str>,
    /// Never this row.
    excluding: Option<&'a str>,
    /// Only rows that observed this commit.
    commit: Option<&'a str>,
    /// Only rows on a named executor other than this one.
    other_than_executor: Option<&'a str>,
    /// Main's first-parent chain. A row of any cadence on it qualifies, and
    /// the nearest tree wins. Without it only the cadence's own rows qualify,
    /// newest finish first.
    main_chain: Option<&'a MainChain>,
    /// Rows a durable cadence waiter accepted from a shared physical grant.
    /// The claims live in the runner store, which may differ from this row's DB.
    adopted_observations: Option<&'a [String]>,
    /// Only rows on `main_chain`, the cadence's own included. Set when the
    /// chain was read from a base rather than main's tip: a cadence row off it
    /// observed a tree main held after the base.
    chain_only: bool,
    /// Promotions count (the default): a landed batch observation promoted to
    /// main's ledger ([`promotion`]) is read as main's row at its landed
    /// commit. A `merge_queue` row is never a candidate as itself, so `false`
    /// reads only runs armed on main itself, for a backstop that must observe
    /// main rather than what the queue saw.
    include_promoted: bool,
    /// Only rows the main cadence itself armed: with `include_promoted` off,
    /// what an independent pass ([`coverage_filter`]) accepts.
    main_armed_only: bool,
}

impl Default for RowFilter<'_> {
    fn default() -> Self {
        Self {
            input_hash: None,
            workspace_project: None,
            workspace_target: None,
            workspace_completion: false,
            executor_id: None,
            excluding: None,
            commit: None,
            other_than_executor: None,
            main_chain: None,
            adopted_observations: None,
            chain_only: false,
            include_promoted: true,
            main_armed_only: false,
        }
    }
}

/// How many rows each of [`latest_complete_row`]'s reads returns, newest
/// finish first: the cadence's own rows, and each chain commit's. A read that
/// returns this many may have left older candidates unread.
const CANDIDATE_SCAN: i64 = 64;

/// How many [`latest_complete_row`] lookups read the database at once. Every
/// main advance arms all declared lanes together, and each opens with this
/// lookup; unbounded, two dozen of them at once pinned the database's pooled
/// read threads for seconds. The gate covers only the lookup, never the run it
/// decides on, so how many lanes run on the fleet at once is unaffected.
const CANDIDATE_READ_CONCURRENCY: usize = 4;

static CANDIDATE_READS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(CANDIDATE_READ_CONCURRENCY);

/// [`CANDIDATE_SCAN`] for a chain read from a branch's base: every main row
/// recorded since the base is newer than the rows that can answer it.
pub(crate) const BASE_CANDIDATE_SCAN: i64 = 256;

/// A per-test row observed the whole suite: a fast, filtered, or empty
/// selection is not the suite (tenet 695), and a tiered run's deferred tests
/// are unobserved.
pub(crate) const PER_TEST_WHOLE_SUITE: &str = "selection = 'full' AND deferred_count = 0";

/// The newest whole-suite row for `lane` that classifies as complete and
/// passes `filter`.
///
/// A row qualifies when it observed the whole suite: `selection = 'full'` (a
/// fast, filtered, or empty selection is not the suite, tenet 695), nothing
/// deferred (a tiered run's deferred tests are unobserved), and no failure kind
/// (an infrastructure or killed run observed nothing). Its cadence is how it
/// was armed, not what it observed, so with a chain any cadence's row on main's
/// first-parent chain qualifies; the cadence's own rows qualify regardless,
/// having been armed on main's tip.
///
/// An exit lane's rows carry no per-test selection to prove the whole command
/// ran, so its rows qualify by how they were armed instead: the cadence's own
/// and manual runs, which always execute the whole-suite command, and no
/// review or write row, which may have run a narrowed one.
///
/// Candidates are read by tree, not by recency: the cadence's own rows, and
/// every row on one of the chain's commits. Agent branches' write and review
/// rows share the table and outnumber main's by hundreds to one, so the newest
/// rows by finish time can all be off the chain while main's own sit just
/// behind them (cairn/6244). `Ok(None)` is a finding that no row qualifies.
/// When a read came back full and nothing qualified, older rows went unread and
/// nothing was found: that is an error, never `Ok(None)`.
///
/// At most [`CANDIDATE_READ_CONCURRENCY`] lookups run at once, across every
/// caller.
async fn latest_complete_row(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lane: &CadenceLane,
    filter: RowFilter<'_>,
    names: ExecutorNames<'_>,
) -> Result<Option<CadenceRow>, String> {
    match candidate_row(db, project_id, project_key, lane, filter, names).await? {
        Candidate::Found(row) => Ok(Some(*row)),
        Candidate::Exhausted => Ok(None),
        Candidate::Saturated { scan } => Err(format!(
            "a read of the {scan} newest candidates held no complete whole-suite row, and older rows were not read"
        )),
    }
}

/// What [`candidate_row`] found.
enum Candidate {
    Found(Box<CadenceRow>),
    /// Every candidate was read and none qualified.
    Exhausted,
    /// None qualified, but a read returned its full bound of `scan` rows, so
    /// older candidates went unread.
    Saturated {
        scan: i64,
    },
}

/// [`latest_complete_row`], with a read that filled its bound without a
/// qualifying row typed rather than an error, for a caller that tries other
/// lanes before concluding.
async fn candidate_row(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lane: &CadenceLane,
    filter: RowFilter<'_>,
    names: ExecutorNames<'_>,
) -> Result<Candidate, String> {
    use cairn_db::sql::placeholders;
    use cairn_db::turso::Value as SqlValue;

    let _gate = CANDIDATE_READS
        .acquire()
        .await
        .expect("the candidate read gate is never closed");
    let adopted = filter.adopted_observations.unwrap_or_default();
    let query = CandidateRead::new(project_id, lane, &filter);
    let scan = query.scan;
    let read = |predicate: &str, bound: Vec<SqlValue>| {
        let sql = query.sql(predicate);
        async move {
            db.query_all(sql, bound, |row| {
                Ok(Found {
                    id: row.text(0)?,
                    commit: row.text(1)?,
                    cadence: row.text(2)?,
                    ran_at: row.i64(3)?,
                    promoted: false,
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    };
    let mut found = Vec::new();
    let mut saturated = false;
    if !filter.chain_only {
        let rows = read("cadence = 'main'", query.params.clone()).await?;
        saturated |= rows.len() as i64 >= scan;
        found.extend(rows);
    }
    if let Some(chain) = filter.main_chain {
        // One seek per commit, all in one read: Turso walks the whole lane
        // for `commit_sha IN (...)` rather than seeking each listed commit.
        let sql = query.on_commit_sql();
        let reads: Vec<Vec<SqlValue>> = chain
            .commits()
            .map(|commit| {
                let mut bound = query.params.clone();
                bound.push(SqlValue::Text(commit.to_string()));
                bound
            })
            .collect();
        let (rows, full) = db
            .read(move |conn| {
                Box::pin(async move {
                    let (mut found, mut full) = (Vec::new(), false);
                    for bound in reads {
                        let mut rows = conn.query(&sql, bound).await?;
                        let mut read = 0;
                        while let Some(row) = rows.next().await? {
                            found.push(Found {
                                id: row.text(0)?,
                                commit: row.text(1)?,
                                cadence: row.text(2)?,
                                ran_at: row.i64(3)?,
                                promoted: false,
                            });
                            read += 1;
                        }
                        full |= read >= scan;
                    }
                    Ok((found, full))
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        saturated |= full;
        found.extend(rows);
    }
    if filter.workspace_project.is_some() && !adopted.is_empty() && !filter.chain_only {
        let mut bound = query.params.clone();
        bound.extend(adopted.iter().cloned().map(SqlValue::Text));
        found.extend(read(&format!("id IN ({})", placeholders(adopted.len())), bound).await?);
    }
    if filter.include_promoted {
        let (rows, full) = promoted_candidates(db, project_id, lane, &filter, scan).await?;
        saturated |= full;
        found.extend(rows);
    }
    let mut seen = HashSet::new();
    // (id, the landed commit a promotion answers for, order)
    type Ranked = (String, Option<String>, (usize, std::cmp::Reverse<i64>));
    let mut candidates: Vec<Ranked> = found
        .into_iter()
        .filter(|row| seen.insert((row.id.clone(), row.commit.clone(), row.promoted)))
        .filter_map(|row| {
            let depth = filter.main_chain.and_then(|chain| chain.depth(&row.commit));
            let accepted_workspace =
                filter.workspace_project.is_some() && adopted.contains(&row.id);
            if depth.is_none()
                && (filter.chain_only || (row.cadence != "main" && !accepted_workspace))
            {
                return None;
            }
            Some((
                row.id,
                row.promoted.then_some(row.commit),
                (depth.unwrap_or(usize::MAX), std::cmp::Reverse(row.ran_at)),
            ))
        })
        .collect();
    candidates.sort_by_key(|(_, _, order)| *order);
    for (id, landed, _) in candidates {
        let row = match &landed {
            Some(landed) => load_promoted_row(db, project_key, &id, landed, names).await,
            None => load_row(db, project_key, &id, names).await,
        }
        .map_err(|error| format!("candidate {id} could not be read: {error}"))?;
        if let CadenceVerdict::Complete(row) = lane.verdict.classify(row) {
            return Ok(Candidate::Found(Box::new(row)));
        }
    }
    Ok(match saturated {
        true => Candidate::Saturated { scan },
        false => Candidate::Exhausted,
    })
}

/// One candidate row [`latest_complete_row`] read: `commit` is the commit it
/// answers for, which for a promotion is the landed commit, not the one the
/// source observation ran on.
struct Found {
    id: String,
    commit: String,
    cadence: String,
    ran_at: i64,
    promoted: bool,
}

/// The lane's promotions that `filter` admits, each as its source observation
/// answering for its landed commit with main's authority: onto `filter.commit`
/// or the Workspace target's commit when one is named, else the newest ones
/// and those onto each chain commit. The source must pass the same narrowing
/// as any candidate (input key, executor, Workspace provenance), except that
/// the promotion, not the cadence, is an exit lane's whole-command authority.
/// The flag is whether a read came back full.
async fn promoted_candidates(
    db: &LocalDb,
    project_id: &str,
    lane: &CadenceLane,
    filter: &RowFilter<'_>,
    scan: i64,
) -> Result<(Vec<Found>, bool), String> {
    use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
    use cairn_db::storage::check_promotions;
    use cairn_db::turso::Value as SqlValue;

    let exact = filter
        .commit
        .or(filter.workspace_target.map(|(code, _)| code));
    let mut commits: Vec<String> = Vec::new();
    let mut entries = Vec::new();
    let mut full = false;
    match exact {
        Some(commit) => commits.push(commit.to_string()),
        None => {
            if !filter.chain_only {
                let newest = check_promotions::promotions(
                    db,
                    project_id,
                    &lane.check,
                    &lane.platform,
                    None,
                    scan,
                )
                .await
                .map_err(|error| error.to_string())?;
                full |= newest.len() as i64 >= scan;
                entries.extend(newest);
            }
            if let Some(chain) = filter.main_chain {
                commits.extend(chain.commits().map(str::to_string));
            }
        }
    }
    if !commits.is_empty() {
        let (onto, saturated) = check_promotions::promotions_on_commits(
            db,
            project_id,
            &lane.check,
            &lane.platform,
            commits,
            scan,
        )
        .await
        .map_err(|error| error.to_string())?;
        full |= saturated;
        entries.extend(onto);
    }
    if let Some(commit) = filter.commit {
        entries.retain(|entry| entry.landed_commit_sha == commit);
    }
    if let Some((code, sha)) = filter.workspace_target {
        entries.retain(|entry| {
            entry.landed_commit_sha == code
                && entry.landed_revision.config_store_sha.as_deref() == Some(sha)
        });
    }
    if entries.is_empty() {
        return Ok((Vec::new(), full));
    }
    let query = CandidateRead::promoted(project_id, lane, filter);
    let sources: Vec<String> = entries
        .iter()
        .map(|entry| entry.source_observation_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut admitted: HashMap<String, i64> = HashMap::new();
    for chunk in sources.chunks(IN_LIST_CHUNK - query.params.len()) {
        let mut bound = query.params.clone();
        bound.extend(chunk.iter().cloned().map(SqlValue::Text));
        let rows = db
            .query_all(
                query.by_ids_sql(&format!("id IN ({})", placeholders(chunk.len()))),
                bound,
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        admitted.extend(rows);
    }
    let found = entries
        .into_iter()
        .filter_map(|entry| {
            let ran_at = *admitted.get(&entry.source_observation_id)?;
            Some(Found {
                id: entry.source_observation_id,
                commit: entry.landed_commit_sha,
                cadence: "main".to_string(),
                ran_at,
                promoted: true,
            })
        })
        .collect();
    Ok((found, full))
}

/// The statement [`latest_complete_row`] reads its candidates with: the lane's
/// complete whole-suite rows that pass its filter, under one more predicate
/// that picks the cadence's own rows, one chain commit's, or adopted ones.
/// `idx_check_observations_main_candidates` and
/// `idx_check_observations_commit_candidates` answer the first two by seek,
/// newest first.
struct CandidateRead {
    narrowing: String,
    params: Vec<cairn_db::turso::Value>,
    scan: i64,
}

impl CandidateRead {
    fn new(project_id: &str, lane: &CadenceLane, filter: &RowFilter<'_>) -> Self {
        Self::build(project_id, lane, filter, false)
    }

    /// The narrowing a promotion's source observation must pass. The promotion
    /// is main's authority and names the commit, so neither the exit lane's
    /// cadence clause nor a commit or Workspace-target clause applies to the
    /// source, which ran on the batch's commit.
    fn promoted(project_id: &str, lane: &CadenceLane, filter: &RowFilter<'_>) -> Self {
        Self::build(project_id, lane, filter, true)
    }

    fn build(project_id: &str, lane: &CadenceLane, filter: &RowFilter<'_>, promoted: bool) -> Self {
        use cairn_db::sql::placeholders;
        use cairn_db::turso::Value as SqlValue;

        let adopted = filter.adopted_observations.unwrap_or_default();
        let whole_suite = match lane.verdict {
            LaneVerdict::PerTest => PER_TEST_WHOLE_SUITE.to_string(),
            LaneVerdict::Exit if promoted => {
                "COALESCE(selection, '') NOT IN ('empty', 'partial', 'filtered') AND COALESCE(deferred_count, 0) = 0".to_string()
            }
            LaneVerdict::Exit => {
                let authority = if adopted.is_empty() {
                    "cadence IN ('main', 'manual')".to_string()
                } else {
                    format!(
                        "(cadence IN ('main', 'manual') OR id IN ({}))",
                        placeholders(adopted.len())
                    )
                };
                format!("COALESCE(selection, '') NOT IN ('empty', 'partial', 'filtered') AND COALESCE(deferred_count, 0) = 0 AND {authority}")
            }
        };
        // `complete = 1 AND failure_kind IS NULL` is the candidate indexes'
        // partial predicate, spelled identically so Turso can use them.
        let mut narrowing = format!(
            "project_id = ? AND check_name = ? AND verdict_platform = ?
           AND complete = 1 AND failure_kind IS NULL AND {whole_suite}"
        );
        let mut params = vec![
            SqlValue::Text(project_id.to_string()),
            SqlValue::Text(lane.check.clone()),
            SqlValue::Text(lane.platform.clone()),
        ];
        if lane.verdict == LaneVerdict::Exit && !promoted {
            params.extend(adopted.iter().cloned().map(SqlValue::Text));
        }
        // A merge-queue row speaks for main only through its promotion, which
        // carries the seal and the landed revision; never as itself.
        if !promoted {
            narrowing.push_str(&format!(" AND cadence != '{MERGE_QUEUE_CADENCE}'"));
        }
        if filter.main_armed_only && !promoted {
            narrowing.push_str(" AND cadence = 'main'");
        }
        for (clause, value) in [
            (" AND id != ?", filter.excluding),
            (" AND input_hash = ?", filter.input_hash),
            (" AND executor_id = ?", filter.executor_id),
            (" AND commit_sha = ?", filter.commit.filter(|_| !promoted)),
            (
                " AND executor_id IS NOT NULL AND executor_id != ?",
                filter.other_than_executor,
            ),
        ] {
            if let Some(value) = value {
                narrowing.push_str(clause);
                params.push(SqlValue::Text(value.to_string()));
            }
        }
        if let Some(project) = filter.workspace_project {
            narrowing.push_str(" AND config_source='workspace' AND config_project_id=? AND config_store_sha IS NOT NULL AND config_store_sha!='' AND defined_by_commit_sha IS NULL AND result_schema_version=?");
            params.push(SqlValue::Text(project.to_string()));
            params.push(SqlValue::Integer(
                crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
            ));
        }
        if filter.workspace_project.is_some() {
            if let Some((code, sha)) = filter
                .workspace_target
                .filter(|_| filter.workspace_completion && !promoted)
            {
                narrowing.push_str(" AND (reusable=1 OR (commit_sha=? AND config_store_sha=?))");
                params.extend(
                    [code, sha]
                        .into_iter()
                        .map(|value| SqlValue::Text(value.to_string())),
                );
            } else {
                narrowing.push_str(" AND reusable=1");
            }
        }
        if let Some((code, sha)) = filter.workspace_target.filter(|_| !promoted) {
            narrowing.push_str(
            " AND ((commit_sha=? AND config_store_sha=?) OR EXISTS (
            SELECT 1 FROM check_result_workspace_aliases a
            WHERE check_result_observations.reusable=1 AND a.project_id=check_result_observations.project_id
              AND a.source_observation_id=check_result_observations.id
              AND a.check_name=check_result_observations.check_name
              AND a.commit_sha=? AND a.config_store_sha=?
              AND a.input_hash=check_result_observations.input_hash
              AND a.environment_fingerprint=check_result_observations.environment_fingerprint
              AND a.result_schema_version=check_result_observations.result_schema_version))",
        );
            params.extend(
                [code, sha, code, sha]
                    .into_iter()
                    .map(|value| SqlValue::Text(value.to_string())),
            );
        }
        let scan = if filter.chain_only {
            BASE_CANDIDATE_SCAN
        } else {
            CANDIDATE_SCAN
        };
        Self {
            narrowing,
            params,
            scan,
        }
    }

    fn sql(&self, predicate: &str) -> String {
        self.select("check_result_observations", predicate)
    }

    /// `id` and `ran_at` of the listed rows that pass the narrowing, unbounded:
    /// the caller bounded the list.
    fn by_ids_sql(&self, predicate: &str) -> String {
        format!(
            "SELECT id, ran_at FROM check_result_observations WHERE {} AND {predicate}",
            self.narrowing
        )
    }

    /// One chain commit's rows, bound after [`Self::params`]. The index is
    /// named because, planning without statistics, Turso prefers the cadence
    /// index's three-column lane prefix and sorts the lane over seeking all
    /// four columns here. The predicate is an equality: under `INDEXED BY` an
    /// `IN` list would scan the index instead.
    fn on_commit_sql(&self) -> String {
        self.select(
            "check_result_observations INDEXED BY idx_check_observations_commit_candidates",
            "commit_sha = ?",
        )
    }

    fn select(&self, from: &str, predicate: &str) -> String {
        let Self {
            narrowing, scan, ..
        } = self;
        format!(
            "SELECT id, commit_sha, cadence, ran_at FROM {from}
              WHERE {narrowing} AND {predicate}
              ORDER BY ran_at DESC LIMIT {scan}"
        )
    }
}

/// Why a row answers for a branch's base.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum BaseMatch {
    /// The row's own commit is the base.
    Commit,
    /// The row is of another commit whose Git tree is the base's.
    Tree,
}

/// How many complete rows on the base's tree [`row_at_base`] reads per
/// platform, newest first.
pub(crate) const TREE_CANDIDATE_SCAN: i64 = 16;

/// What [`row_at_base`] found for a branch's base.
#[derive(Debug)]
pub(crate) enum BaseRowRead {
    /// This row answers for the base, matched this way.
    Found(Box<CadenceRow>, BaseMatch),
    /// No row answers: every read was exhaustive.
    Absent,
    /// No row answered, but a read on these platforms (at the base commit or
    /// on its tree) returned its full bound of rows, none complete, so an
    /// older run went unread. Not a finding that none exists.
    Inconclusive { platforms: Vec<String> },
}

/// The complete whole-suite row of the per-test `check` that answers for
/// `base`, on one of `platforms`: the check's verdict trust set
/// ([`crate::execution::check_identity::verdict_platforms`], the set reuse
/// reads by), tried in the order given. A row whose own commit is `base`, any
/// cadence, answers first; else, with `base_tree`, one of another commit that
/// observed the same Git tree. Nothing else answers for a base: not the
/// nearest older row, which observed a tree the base has since changed, and
/// not a cached alias at the base, which names an observation of whatever
/// tree its source ran (cairn/5883). `own_job`'s rows never answer by tree,
/// so a branch whose tree is its base's cannot corroborate itself. An empty
/// trust set answers nothing. A tree read that fills its bound with rows that
/// are not complete verdicts leaves the answer [`BaseRowRead::Inconclusive`]
/// unless another platform answers, as the commit read's saturation does.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn row_at_base(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    check: &str,
    platforms: &[String],
    base: &str,
    base_tree: Option<&str>,
    own_job: &str,
    names: ExecutorNames<'_>,
) -> Result<BaseRowRead, String> {
    let lane = |platform: &str| CadenceLane {
        check: check.to_string(),
        platform: platform.to_string(),
        notify: String::new(),
        verdict: LaneVerdict::PerTest,
    };
    let chain = MainChain::from_log(base);
    let mut truncated: Vec<String> = Vec::new();
    for platform in platforms {
        let at_commit = candidate_row(
            db,
            project_id,
            project_key,
            &lane(platform),
            RowFilter {
                commit: Some(base),
                main_chain: Some(&chain),
                chain_only: true,
                ..RowFilter::default()
            },
            names,
        )
        .await?;
        match at_commit {
            Candidate::Found(row) => return Ok(BaseRowRead::Found(row, BaseMatch::Commit)),
            Candidate::Saturated { .. } => truncated.push(platform.clone()),
            Candidate::Exhausted => {}
        }
    }
    for platform in base_tree.map_or(&[][..], |_| platforms) {
        let tree = base_tree.unwrap_or_default();
        // One equality per platform: Turso does not seek an `IN` list on a
        // non-leading column. `complete = 1 AND failure_kind IS NULL` is the
        // index's partial predicate, spelled identically so Turso can use it.
        let candidates = db
            .query_all(
                format!(
                    "SELECT id FROM check_result_observations
                       INDEXED BY idx_check_observations_tree_candidates
                      WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                        AND tree_hash = ?4 AND complete = 1 AND failure_kind IS NULL
                        AND {PER_TEST_WHOLE_SUITE} AND COALESCE(job_id, '') != ?5
                        AND cadence != '{MERGE_QUEUE_CADENCE}'
                      ORDER BY ran_at DESC LIMIT {TREE_CANDIDATE_SCAN}"
                ),
                (
                    project_id.to_string(),
                    check.to_string(),
                    platform.clone(),
                    tree.to_string(),
                    own_job.to_string(),
                ),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        let full = candidates.len() as i64 >= TREE_CANDIDATE_SCAN;
        for id in candidates {
            let row = load_row(db, project_key, &id, names)
                .await
                .map_err(|error| format!("candidate {id} could not be read: {error}"))?;
            if let CadenceVerdict::Complete(row) = LaneVerdict::PerTest.classify(row) {
                return Ok(BaseRowRead::Found(Box::new(row), BaseMatch::Tree));
            }
        }
        if full && !truncated.contains(platform) {
            truncated.push(platform.clone());
        }
    }
    Ok(match truncated.is_empty() {
        true => BaseRowRead::Absent,
        false => BaseRowRead::Inconclusive {
            platforms: truncated,
        },
    })
}

/// How many of main's rows at or before a branch's base a failure's rate on
/// main is read over: enough that a test failing a quarter of main's rows
/// almost surely shows, few enough to stay inside main's recent history.
pub(crate) const MAIN_RATE_WINDOW: usize = 10;

/// How often one test failed across a window of main's rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TestRate {
    /// Rows in the window that failed it.
    pub(crate) red: usize,
    /// Rows in the window that ran it (passed or failed).
    pub(crate) ran: usize,
}

/// How often each of `tests` failed on the newest [`MAIN_RATE_WINDOW`]
/// complete whole-suite rows of the per-test `check` on `platform` whose tree
/// is on `chain`, nearest first in [`tree_order`]. With `chain` read from a
/// branch's base, this is main's rate for a test the base's nearest row passed:
/// a test main fails now and then can pass on that one row by chance (tenet
/// 703's "red on K of the last N main rows"). A row recorded on a later main
/// tree is never in the window: it observed a tree the branch does not carry.
///
/// A row qualifies as [`latest_complete_row`] admits one and is a verdict as
/// [`classify_row`] reads one: a green row ran a passing test, a red row ran a
/// failing one. Both are checked in the query rather than by loading each row's
/// every test, and only `tests` are read from the rows chosen, from their rows
/// and their pass sets ([`plain_passes_among`]). A test absent from the answer
/// was run by no row in the window.
pub(crate) async fn rates_on_chain(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    platform: &str,
    chain: &MainChain,
    tests: &[String],
) -> Result<HashMap<String, TestRate>, String> {
    use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
    use cairn_db::turso::Value as SqlValue;

    let mut rates: HashMap<String, TestRate> = HashMap::new();
    if tests.is_empty() {
        return Ok(rates);
    }
    let candidates = db
        .query_all(
            format!(
                "SELECT o.id, o.commit_sha FROM check_result_observations o
                  WHERE o.project_id = ?1 AND o.check_name = ?2 AND o.verdict_platform = ?3
                    AND o.complete = 1 AND o.failure_kind IS NULL AND {PER_TEST_WHOLE_SUITE}
                    AND o.cadence != '{MERGE_QUEUE_CADENCE}'
                    AND (EXISTS (
                        SELECT 1 FROM check_test_results t
                         WHERE t.observation_id = o.id
                           AND t.status = CASE WHEN o.verdict = 'passed'
                                               THEN 'passed' ELSE 'failed' END)
                      OR (o.verdict = 'passed' AND EXISTS (
                        SELECT 1 FROM check_observation_passes p
                         WHERE p.observation_id = o.id AND p.passed > 0)))
                  ORDER BY o.ran_at DESC LIMIT ?4"
            ),
            (
                project_id.to_string(),
                check.to_string(),
                platform.to_string(),
                BASE_CANDIDATE_SCAN,
            ),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    // A promoted row is main's at its landed commit, wherever its source ran.
    let promoted = db
        .query_all(
            format!(
                "SELECT o.id, pm.landed_commit_sha
                   FROM check_main_promotions pm INDEXED BY idx_check_main_promotions_recent
                   JOIN check_result_observations o ON o.id = pm.source_observation_id
                  WHERE pm.project_id = ?1 AND pm.check_name = ?2 AND pm.verdict_platform = ?3
                    AND o.complete = 1 AND o.failure_kind IS NULL AND {PER_TEST_WHOLE_SUITE}
                  ORDER BY pm.promoted_at DESC LIMIT ?4"
            ),
            (
                project_id.to_string(),
                check.to_string(),
                platform.to_string(),
                BASE_CANDIDATE_SCAN,
            ),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut seen = HashSet::new();
    let mut window: Vec<(String, usize)> = candidates
        .into_iter()
        .chain(promoted)
        .filter_map(|(id, commit)| chain.depth(&commit).map(|depth| (id, depth)))
        .collect();
    // Nearest first, so a source both on the chain and promoted counts once,
    // at its nearer place.
    window.sort_by_key(|(_, depth)| *depth);
    window.retain(|(id, _)| seen.insert(id.clone()));
    // Stable, so rows on one tree keep the query's newest-finish-first order.
    window.sort_by_key(|(_, depth)| *depth);
    let window: Vec<String> = window
        .into_iter()
        .take(MAIN_RATE_WINDOW)
        .map(|(id, _)| id)
        .collect();
    if window.is_empty() {
        return Ok(rates);
    }
    for chunk in tests.chunks(IN_LIST_CHUNK - MAIN_RATE_WINDOW) {
        let params: Vec<SqlValue> = window
            .iter()
            .chain(chunk)
            .cloned()
            .map(SqlValue::Text)
            .collect();
        let outcomes = db
            .query_all(
                format!(
                    "SELECT test_id, status FROM check_test_results
                      WHERE observation_id IN ({}) AND test_id IN ({})
                        AND status IN ('passed', 'failed')",
                    placeholders(window.len()),
                    placeholders(chunk.len())
                ),
                params,
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        for (test, status) in outcomes {
            let rate = rates.entry(test).or_default();
            rate.ran += 1;
            if status == "failed" {
                rate.red += 1;
            }
        }
        let passes = plain_passes_among(db, project_id, check, window.clone(), chunk.to_vec())
            .await
            .map_err(|error| error.to_string())?;
        for (_, test) in passes {
            rates.entry(test).or_default().ran += 1;
        }
    }
    Ok(rates)
}

/// Which of `tests` plainly passed in each of `observations`, all runs of
/// `check` in `project_id`, as `(observation, test)` pairs. A plain pass is in
/// its observation's pass set, never a `check_test_results` row (cairn/7717),
/// so a reader asking which rows ran a test asks both.
pub(crate) async fn plain_passes_among(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    observations: Vec<String>,
    tests: Vec<String>,
) -> cairn_core_base::storage::DbResult<HashSet<(String, String)>> {
    let (project_id, check) = (project_id.to_string(), check.to_string());
    db.read(move |conn| {
        Box::pin(async move {
            let tests: Vec<&str> = tests.iter().map(String::as_str).collect();
            cairn_db::storage::check_passes::plain_passes_among(
                conn,
                &project_id,
                &check,
                &observations,
                &tests,
            )
            .await
        })
    })
    .await
}

/// What a cadence attempt is measured against. Two hosts of one platform
/// differ by provisioning and load as well as by tree, so the previous row is
/// chosen by executor first, and a comparison that crosses hosts says so.
///
/// History that could not be read is never history that does not exist: only
/// lookups that succeeded and found nothing make a [`Comparison::Baseline`].
#[derive(Clone, Debug, Default)]
pub(crate) enum Comparison {
    /// Every lookup succeeded, and no complete row exists for the lane on any
    /// executor.
    #[default]
    Baseline,
    /// The previous complete row on the attempt's own executor: the diff is
    /// tree movement. `neighbour` is another executor's complete row that ran
    /// after `previous`, when one did: the other host's view of the window,
    /// on whatever tree it ran. `peer` is another executor's complete row on
    /// the attempt's own commit, the only row a test is said to differ by
    /// host against: across trees, a merge in between explains a difference
    /// as well as the host does (tenet 772). `unread` names the lookups for
    /// `neighbour` and `peer` that failed: either one being unknown means
    /// nothing separates this host from the others.
    SameExecutor {
        previous: CadenceRow,
        neighbour: Option<Box<CadenceRow>>,
        peer: Option<Box<CadenceRow>>,
        unread: Unread,
    },
    /// The attempt's executor has no earlier complete row, so the platform's
    /// newest (another executor's) stands in, and host differences cannot be
    /// told from movement.
    OtherExecutor { previous: CadenceRow },
    /// The attempt names no executor (a death), so the platform's newest
    /// complete row on any executor stands in.
    AnyExecutor { previous: CadenceRow },
    /// The lookup that chooses the compared row failed, so the lane's history
    /// is unknown. Nothing is measured against it: no movement, no merge list,
    /// no coverage. `known` is the platform's newest complete row, when only
    /// this host's own lookup failed. It is cited as evidence that history
    /// exists and is never compared with.
    Unavailable {
        cause: String,
        known: Option<Box<CadenceRow>>,
    },
}

/// The optional lookups of a same-executor comparison that failed, each with
/// its bounded cause.
#[derive(Clone, Debug, Default)]
pub(crate) struct Unread {
    /// The platform's newest row on any executor: the window's neighbour, and
    /// how far another host's row covers main.
    pub(crate) neighbour: Option<String>,
    /// Another executor's row on the attempt's own commit.
    pub(crate) peer: Option<String>,
}

impl Unread {
    fn any(&self) -> bool {
        self.neighbour.is_some() || self.peer.is_some()
    }
}

const SAME_HOST_LOOKUP: &str = "lookup of this host's previous complete row";
const NEWEST_LOOKUP: &str = "lookup of the platform's newest complete row";
const PEER_LOOKUP: &str = "lookup of another host's row on this commit";

/// A failed lookup as a report states it: one line, bounded, so an error that
/// carries a statement or a row's contents cannot flood the thread.
fn lookup_failure(lookup: &str, error: &str) -> String {
    let error = error.split_whitespace().collect::<Vec<_>>().join(" ");
    format!("The {lookup} failed ({})", truncate(&error, 300))
}

impl Comparison {
    fn previous(&self) -> Option<&CadenceRow> {
        match self {
            Comparison::Baseline | Comparison::Unavailable { .. } => None,
            Comparison::SameExecutor { previous, .. }
            | Comparison::OtherExecutor { previous }
            | Comparison::AnyExecutor { previous } => Some(previous),
        }
    }

    /// The newest complete row for the lane on any executor. A merge is
    /// covered when any host's complete row sits on a tree that includes it,
    /// so coverage ends here, not at the attempt's own host's previous row.
    fn coverage(&self) -> Option<&CadenceRow> {
        match self {
            Comparison::Baseline | Comparison::Unavailable { .. } => None,
            // Another host's newer row may exist and was not read.
            Comparison::SameExecutor {
                unread: Unread {
                    neighbour: Some(_), ..
                },
                ..
            } => None,
            // `neighbour` is set exactly when another executor's row is newer.
            Comparison::SameExecutor {
                previous,
                neighbour,
                ..
            } => Some(neighbour.as_deref().unwrap_or(previous)),
            Comparison::OtherExecutor { previous } | Comparison::AnyExecutor { previous } => {
                Some(previous)
            }
        }
    }
}

/// Where an attempt's merge list starts. A complete row's list spans the
/// window its per-host diff measures; an incomplete attempt's lists what no
/// host's complete row covers yet.
fn bracket_base<'a>(
    verdict: &CadenceVerdict,
    comparison: &'a Comparison,
) -> Option<&'a CadenceRow> {
    if verdict.is_complete() {
        comparison.previous()
    } else {
        comparison.coverage()
    }
}

/// Choose the comparison for an attempt on `executor_id` from that executor's
/// newest complete row, the platform's newest complete row on any executor,
/// "newest" in [`tree_order`], and another executor's row on the attempt's
/// own commit.
fn select_comparison(
    executor_id: Option<&str>,
    same_executor: Option<CadenceRow>,
    newest: Option<CadenceRow>,
    peer: Option<CadenceRow>,
    chain: Option<&MainChain>,
) -> Comparison {
    let Some(executor_id) = executor_id else {
        return newest.map_or(Comparison::Baseline, |previous| Comparison::AnyExecutor {
            previous,
        });
    };
    match same_executor {
        Some(previous) => {
            let neighbour = newest.filter(|row| {
                row.executor_id.as_deref() != Some(executor_id)
                    && tree_order(chain, row) < tree_order(chain, &previous)
            });
            Comparison::SameExecutor {
                previous,
                neighbour: neighbour.map(Box::new),
                peer: peer.map(Box::new),
                unread: Unread::default(),
            }
        }
        None => newest.map_or(Comparison::Baseline, |previous| Comparison::OtherExecutor {
            previous,
        }),
    }
}

/// [`select_comparison`] over lookups that may have failed. A failed lookup
/// is unknown history, never absent history. When the lookup that chooses the
/// compared row fails, the comparison is [`Comparison::Unavailable`]: this
/// host's own when the attempt names an executor, else the platform's newest.
/// When only an optional lookup fails after this host's previous row was
/// found, that row is still compared, and the lookups that failed are named in
/// [`Unread`].
fn resolve_comparison(
    executor_id: Option<&str>,
    same_executor: Result<Option<CadenceRow>, String>,
    newest: Result<Option<CadenceRow>, String>,
    peer: Result<Option<CadenceRow>, String>,
    chain: Option<&MainChain>,
) -> Comparison {
    let unavailable =
        |lookup: &str, error: &str, known: Option<CadenceRow>| Comparison::Unavailable {
            cause: lookup_failure(lookup, error),
            known: known.map(Box::new),
        };
    let Some(executor_id) = executor_id else {
        return match newest {
            Ok(newest) => select_comparison(None, None, newest, None, chain),
            Err(error) => unavailable(NEWEST_LOOKUP, &error, None),
        };
    };
    match same_executor {
        Err(error) => unavailable(SAME_HOST_LOOKUP, &error, newest.ok().flatten()),
        Ok(None) => match newest {
            Ok(newest) => select_comparison(Some(executor_id), None, newest, None, chain),
            Err(error) => unavailable(NEWEST_LOOKUP, &error, None),
        },
        Ok(Some(previous)) => {
            let unread = Unread {
                neighbour: newest
                    .as_ref()
                    .err()
                    .map(|error| lookup_failure(NEWEST_LOOKUP, error)),
                peer: peer
                    .as_ref()
                    .err()
                    .map(|error| lookup_failure(PEER_LOOKUP, error)),
            };
            let mut comparison = select_comparison(
                Some(executor_id),
                Some(previous),
                newest.ok().flatten(),
                peer.ok().flatten(),
                chain,
            );
            if let Comparison::SameExecutor { unread: slot, .. } = &mut comparison {
                *slot = unread;
            }
            comparison
        }
    }
}

/// What `current` (the attempt's own row, when it recorded one) is measured
/// against: whole-suite rows of any cadence on `chain`, when it is known. A
/// lookup that fails is logged and carried into the comparison
/// ([`resolve_comparison`]); it never reads as a lane with no history.
async fn comparison_for(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lane: &CadenceLane,
    current: Option<&CadenceRow>,
    chain: Option<&MainChain>,
    names: ExecutorNames<'_>,
) -> Comparison {
    let excluding = current.map(|row| row.id.as_str());
    let executor_id = current.and_then(|row| row.executor_id.as_deref());
    let same_executor = match executor_id {
        Some(executor_id) => {
            latest_complete_row(
                db,
                project_id,
                project_key,
                lane,
                RowFilter {
                    executor_id: Some(executor_id),
                    excluding,
                    main_chain: chain,
                    ..RowFilter::default()
                },
                names,
            )
            .await
        }
        None => Ok(None),
    };
    let newest = latest_complete_row(
        db,
        project_id,
        project_key,
        lane,
        RowFilter {
            excluding,
            main_chain: chain,
            ..RowFilter::default()
        },
        names,
    )
    .await;
    let peer = match (executor_id, current) {
        (Some(executor_id), Some(current)) => {
            latest_complete_row(
                db,
                project_id,
                project_key,
                lane,
                RowFilter {
                    excluding,
                    commit: Some(&current.commit),
                    other_than_executor: Some(executor_id),
                    main_chain: chain,
                    ..RowFilter::default()
                },
                names,
            )
            .await
        }
        _ => Ok(None),
    };
    for (lookup, result) in [
        (SAME_HOST_LOOKUP, &same_executor),
        (NEWEST_LOOKUP, &newest),
        (PEER_LOOKUP, &peer),
    ] {
        if let Err(error) = result {
            log::warn!(
                "main cadence {} on {}: {}; the report says its history is unknown rather than absent",
                lane.check,
                lane.platform,
                lookup_failure(lookup, error)
            );
        }
    }
    resolve_comparison(executor_id, same_executor, newest, peer, chain)
}

/// The line of a failure excerpt that says what went wrong: the first line of
/// its [`incidents::assertion_signature`], which drops harness lines and the
/// panic header (`thread '<test>' (<tid>) panicked at <file>:<line>:`, unique
/// to every test) and masks per-run tokens such as OS thread ids, addresses
/// and temporary paths. Tests that fail the same way share a signature, which
/// is what lets one intermittent race that flips a dozen tests read as one
/// group, and what lets a branch red read as the same red its base recorded.
pub(crate) fn failure_signature(excerpt: &str) -> String {
    incidents::failure_summary(excerpt)
}

/// A failure that describes the machine a test ran on rather than the tree it
/// tested.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HostCondition {
    /// The name a census gives it.
    face: &'static str,
    /// Lowercase spellings that carry it, searched for over the whole excerpt.
    spellings: &'static [&'static str],
    /// What the failures sharing it must span to read as the host.
    spread: Spread,
}

/// What [`HOST_CONDITION_MIN`] counts for a [`HostCondition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spread {
    /// Tests. An OS error names the machine wherever it lands, so two tests
    /// in one file hitting a full disk are already the disk.
    Tests,
    /// Test files. A time budget expiring is the machine's load only when it
    /// expires in unrelated places: several timeouts in one file may be that
    /// file's own hang, which is a red to look at.
    Files,
}

/// The host conditions a census recognizes. The OS errors carry Rust's
/// `Display` and `Debug` of the error and SQLite's message. They are searched
/// for over the whole excerpt, not the signature: a failure that wraps the
/// error (`Custom { kind: StorageFull, error: PathError { path:
/// "/tmp/cairn-change-project-2jgZmE", .. } }`) carries a per-test temp path
/// on its signature line, so no two of them share a signature.
///
/// The timeout is vitest's (`Error: Test timed out in 5000ms.`). On a loaded
/// host it lands in a rotating set of I/O-bound files, main's included, so the
/// same files pass on the same host one tip earlier. The frontend runner
/// rewrites every vitest timeout row to open with its `VITEST_TIMEOUT_EXCERPT`
/// (`scripts/lib/structured-test-result.ts`), because vitest 4's JSON report
/// carries a timeout only as `Error: STACK_TRACE_ERROR`; that excerpt is the
/// second spelling, and the two must change together.
const HOST_CONDITIONS: &[HostCondition] = &[
    HostCondition {
        face: "No space left on device",
        spellings: &["no space left on device", "storagefull", "(os error 28)"],
        spread: Spread::Tests,
    },
    HostCondition {
        face: "Text file busy",
        spellings: &["text file busy", "executablefilebusy", "(os error 26)"],
        spread: Spread::Tests,
    },
    HostCondition {
        face: "database is locked",
        spellings: &["database is locked"],
        spread: Spread::Tests,
    },
    HostCondition {
        face: "Test timed out",
        spellings: &["test timed out in ", "timeout: vitest terminated this test"],
        spread: Spread::Files,
    },
];

/// How many failures (or, for a [`Spread::Files`] condition, test files) in
/// one row must share a host condition before they are read as a census of
/// the host rather than as tests. One test that hit a full disk is still a
/// red to look at; a run of them is the machine.
const HOST_CONDITION_MIN: usize = 2;

/// The host condition a failure excerpt names: see [`HOST_CONDITIONS`].
fn host_condition(excerpt: &str) -> Option<&'static HostCondition> {
    let excerpt = excerpt.to_ascii_lowercase();
    HOST_CONDITIONS.iter().find(|condition| {
        condition
            .spellings
            .iter()
            .any(|spelling| excerpt.contains(spelling))
    })
}

impl HostCondition {
    /// How many of the condition's [`Spread`] `tests` hold.
    fn breadth(&self, tests: &[&str]) -> usize {
        match self.spread {
            Spread::Tests => tests.len(),
            Spread::Files => files(tests),
        }
    }
}

/// How a bound ended a test rather than what it asserted: see
/// [`BOUND_ENDINGS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BoundEnding {
    /// A time bound expired while the test ran.
    Timeout,
    /// A batch the test ran was refused because no executor was there to run
    /// it, so the test failed on the refusal in the reply it asserted on.
    Refused,
}

/// The fleet's refusal when the runner has no colocated executor to place a
/// batch on (`fleet::NO_COLOCATED_EXECUTOR`), as a test that asserted on the
/// batch's reply carries it.
const REFUSED_NO_COLOCATED_EXECUTOR: &str =
    "no colocated executor is configured, enrolled, or being supervised";

/// Lowercase spellings of a test ended by a bound rather than by what it
/// asserted, each with the kind of ending it is.
///
/// Time bounds: nextest's slow-timeout termination as the rust-tests runner
/// spells it (`NEXTEST_TIMEOUT_EXCERPT` in scripts/lib/structured-test-result.ts,
/// which must change with it), vitest's timeout and the frontend runner's
/// rewrite of it, and tokio's `Elapsed` (its `Debug`, then its `Display`) from
/// a test's own bounded wait.
///
/// Refusals: [`REFUSED_NO_COLOCATED_EXECUTOR`], the fleet's placement refusal
/// when no colocated executor exists. The ledger keeps every row's excerpt as
/// it was recorded, so when the fleet's text changes its new spelling joins
/// this list beside the old one rather than replacing it; a unit test fails
/// until it does.
///
/// A host that stops scheduling ends every test in flight at whichever time
/// bound each carries, and a host whose executor is gone refuses every batch
/// in flight, so these are what [`stall_windows`] dates.
const BOUND_ENDINGS: &[(&str, BoundEnding)] = &[
    (
        "nextest terminated this test at its slow-timeout bound",
        BoundEnding::Timeout,
    ),
    ("test timed out in ", BoundEnding::Timeout),
    ("timeout: vitest terminated this test", BoundEnding::Timeout),
    ("elapsed(())", BoundEnding::Timeout),
    ("deadline has elapsed", BoundEnding::Timeout),
    ("no progress within ", BoundEnding::Timeout),
    (REFUSED_NO_COLOCATED_EXECUTOR, BoundEnding::Refused),
];

/// The bound a failure excerpt says ended the test, if one did: see
/// [`BOUND_ENDINGS`].
fn bound_ending(excerpt: &str) -> Option<BoundEnding> {
    let excerpt = excerpt.to_ascii_lowercase();
    BOUND_ENDINGS
        .iter()
        .find(|(spelling, _)| excerpt.contains(spelling))
        .map(|(_, ending)| *ending)
}

/// The test file a per-test id names. A vitest id is `<file> > <full name>`
/// (and a file that failed to collect is the bare file). A nextest id is
/// `<crate>::<binary>$<module path>::<name>`, and its module stands for its
/// file (`cairn-core::main$turso_sync_roundtrip`): a crate's integration-test
/// files all build into one `main` binary, so the binary would make them one
/// file. Any other id is its own file.
fn test_file(test: &str) -> &str {
    if let Some((file, _)) = test.split_once(" > ") {
        return file;
    }
    match test.split_once('$') {
        Some((binary, path)) => match path.rfind("::") {
            Some(at) => &test[..binary.len() + 1 + at],
            None => binary,
        },
        None => test,
    }
}

/// How many test files `tests` span: see [`test_file`].
fn files(tests: &[&str]) -> usize {
    tests
        .iter()
        .map(|test| test_file(test))
        .collect::<HashSet<_>>()
        .len()
}

// ---------------------------------------------------------------------------
// Bracket
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BracketMerge {
    pub(crate) commit: String,
    pub(crate) subject: String,
    pub(crate) pr: Option<i64>,
    /// Canonical issue URI shared by report rendering and owner resolution.
    pub(crate) issue: Option<String>,
}

/// The first-parent commits between two rows' commits, oldest first.
#[derive(Clone, Debug, Default)]
pub(crate) struct Bracket {
    pub(crate) merges: Vec<BracketMerge>,
    /// The walk stopped before reaching the earlier row's commit.
    pub(crate) truncated: bool,
    /// Why the bracket could not be read at all.
    pub(crate) unavailable: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LogEntry {
    commit: String,
    parents: Vec<String>,
    subject: String,
}

const BRACKET_TEMPLATE: &str = r#"commit_id ++ "\t" ++ parents.map(|c| c.commit_id()).join(",") ++ "\t" ++ description.first_line() ++ "\n""#;

fn parse_log(output: &str) -> Vec<LogEntry> {
    output
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, '\t');
            let commit = fields.next()?.trim().to_string();
            let parents = fields
                .next()?
                .split(',')
                .map(str::trim)
                .filter(|parent| !parent.is_empty())
                .map(str::to_string)
                .collect();
            let subject = fields.next().unwrap_or("").trim().to_string();
            (!commit.is_empty()).then_some(LogEntry {
                commit,
                parents,
                subject,
            })
        })
        .collect()
}

/// Walk `tip`'s first-parent chain back to `base` (exclusive) through the
/// commits `entries` holds. Second-parent history is never entered: on main,
/// each first-parent commit is one landing. Returns the chain oldest first and
/// whether `base` was reached.
fn first_parent_chain<'a>(
    entries: &'a [LogEntry],
    base: &str,
    tip: &str,
) -> (Vec<&'a LogEntry>, bool) {
    let by_commit: HashMap<&str, &LogEntry> = entries
        .iter()
        .map(|entry| (entry.commit.as_str(), entry))
        .collect();
    let mut chain = Vec::new();
    let mut current = tip;
    let reached = loop {
        if current == base {
            break true;
        }
        let Some(entry) = by_commit.get(current) else {
            break false;
        };
        chain.push(*entry);
        let Some(parent) = entry.parents.first() else {
            break false;
        };
        current = parent;
    };
    chain.reverse();
    (chain, reached)
}

/// The pull request a squash-merge subject names with a trailing `(#N)`.
fn subject_pr(subject: &str) -> Option<i64> {
    let start = subject.rfind("(#")?;
    let rest = &subject[start + 2..];
    let end = rest.find(')')?;
    rest[..end].parse().ok()
}

/// The first `{key}/N` issue mention in a subject, rendered as a canonical issue URI.
fn subject_issue(subject: &str, project_key: &str) -> Option<String> {
    let key = project_key.to_ascii_lowercase();
    let lower = subject.to_ascii_lowercase();
    let needle = format!("{key}/");
    let mut from = 0;
    while let Some(found) = lower[from..].find(&needle) {
        let at = from + found;
        let boundary = lower[..at]
            .chars()
            .next_back()
            .is_none_or(|before| !before.is_ascii_alphanumeric());
        let digits: String = lower[at + needle.len()..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        if boundary && !digits.is_empty() {
            return Some(format!("cairn://p/{key}/{digits}"));
        }
        from = at + needle.len();
    }
    None
}

async fn merge_bracket(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    repository: &Path,
    base: &str,
    tip: &str,
) -> Bracket {
    let jj = match cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
        .pin_immutable_read(repository, &[base, tip])
    {
        Ok(jj) => jj,
        Err(error) => {
            return Bracket {
                unavailable: Some(error),
                ..Bracket::default()
            };
        }
    };
    let revset = format!("{base}..{tip}");
    let limit = BRACKET_SCAN.to_string();
    let output = match jj.run(
        repository,
        &[
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "--limit",
            &limit,
            "-r",
            &revset,
            "-T",
            BRACKET_TEMPLATE,
        ],
        "jj log (main cadence bracket)",
    ) {
        Ok(output) => output,
        Err(error) => {
            return Bracket {
                unavailable: Some(error),
                ..Bracket::default()
            };
        }
    };
    bracket_from_log(db, project_id, project_key, &output, base, tip).await
}

async fn bracket_from_log(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    output: &str,
    base: &str,
    tip: &str,
) -> Bracket {
    let entries = parse_log(output);
    let (chain, reached) = first_parent_chain(&entries, base, tip);
    let key = project_key.to_ascii_lowercase();
    let mut merges = Vec::with_capacity(chain.len());
    for entry in chain {
        let pr = subject_pr(&entry.subject);
        let resolved = match pr {
            Some(pr) => db
                .query_opt(
                    "SELECT i.number FROM merge_requests mr JOIN issues i ON i.id = mr.issue_id
                      WHERE mr.project_id = ?1 AND mr.github_pr_number = ?2 LIMIT 1",
                    (project_id.to_string(), pr),
                    |row| row.i64(0),
                )
                .await
                .ok()
                .flatten()
                .map(|number| format!("cairn://p/{key}/{number}")),
            None => None,
        };
        merges.push(BracketMerge {
            commit: entry.commit.clone(),
            subject: entry.subject.clone(),
            pr,
            issue: resolved.or_else(|| subject_issue(&entry.subject, project_key)),
        });
    }
    Bracket {
        merges,
        truncated: !reached,
        unavailable: None,
    }
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

pub(crate) struct CadenceReport<'a> {
    pub(crate) check: &'a str,
    pub(crate) platform: &'a str,
    /// What the lane's verdict is made of, which decides how a row reads.
    pub(crate) kind: LaneVerdict,
    /// The tip the lane attempted, when it was resolved.
    pub(crate) commit: Option<&'a str>,
    pub(crate) verdict: &'a CadenceVerdict,
    /// What the attempt is measured against.
    pub(crate) comparison: &'a Comparison,
    pub(crate) bracket: &'a Bracket,
    pub(crate) now_ms: i64,
    /// The pass the runner's restart cancelled on this lane, when this one is
    /// the boot re-arm that succeeds it.
    pub(crate) rearmed: Option<&'a Interruption>,
}

fn short_commit(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

fn stamp(unix_ms: i64) -> String {
    cairn_fleet::purpose::stamp(u64::try_from(unix_ms).unwrap_or(0))
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_string()
    } else {
        format!("{}…", text.chars().take(max).collect::<String>())
    }
}

fn thousands(value: usize) -> String {
    let digits = value.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn plural(count: usize) -> &'static str {
    if count == 1 {
        ""
    } else {
        "s"
    }
}

fn host(row: &CadenceRow) -> &str {
    row.executor.as_deref().unwrap_or("unknown")
}

/// A compared or covering row as the message names it: how it was armed and
/// where it ran ("the manual row on `bbs`"), so a hand-armed baseline reads
/// apart from a cadence pass.
fn armed(row: &CadenceRow) -> String {
    let cadence = if row.cadence == "main" {
        "cadence"
    } else {
        row.cadence.as_str()
    };
    format!("{cadence} row on `{}`", host(row))
}

fn age(now_ms: i64, then_ms: i64) -> String {
    crate::clock::format_elapsed((now_ms - then_ms).max(0) / 1000)
}

/// What a row measured: a per-test lane's totals, or an exit lane's verdict and
/// exit code.
fn totals(row: &CadenceRow, kind: LaneVerdict) -> String {
    match kind {
        LaneVerdict::PerTest => format!(
            "{} ran · {} passed · {} failed · {} skipped",
            thousands(row.ran()),
            thousands(row.passed()),
            thousands(row.failed()),
            thousands(row.skipped())
        ),
        LaneVerdict::Exit => format!(
            "{} (exit {})",
            if row.verdict_passed {
                "passed"
            } else {
                "failed"
            },
            row.exit_code
        ),
    }
}

/// A complete row's verdict as a headline clause.
fn verdict_clause(row: &CadenceRow, kind: LaneVerdict) -> String {
    match kind {
        LaneVerdict::PerTest if row.failed() == 0 => format!("all {} passed", thousands(row.ran())),
        LaneVerdict::PerTest => format!("{} failed", thousands(row.failed())),
        LaneVerdict::Exit if row.verdict_passed => "passed".to_string(),
        LaneVerdict::Exit => format!("failed (exit {})", row.exit_code),
    }
}

/// A complete row's headline: the plan audit leads a red it gates, so a green
/// test tally never fronts one, and follows the tests when it could not judge
/// them, because their verdict stands without it.
fn headline_clause(row: &CadenceRow, kind: LaneVerdict) -> String {
    let verdict = verdict_clause(row, kind);
    match &row.plan_audit {
        Some(audit) if !audit.evaluated => format!(
            "{verdict}; plan audit: not evaluated ({})",
            audit.note.as_deref().unwrap_or("no reason recorded")
        ),
        Some(_) if row.audit_gating() > 0 => {
            format!("plan audit: {} gating; {verdict}", row.audit_gating())
        }
        _ => verdict,
    }
}

/// An attempt's outcome as the project overview's clause.
fn outcome_summary(kind: LaneVerdict, verdict: &CadenceVerdict) -> String {
    match verdict {
        CadenceVerdict::Complete(row) => headline_clause(row, kind),
        CadenceVerdict::NoVerdict { .. } => "did not complete (no-verdict)".to_string(),
        CadenceVerdict::Death { .. } => "did not complete (death)".to_string(),
        CadenceVerdict::ConfigurationWarning { cause } => cause.clone(),
        CadenceVerdict::Cancelled { .. } => "cancelled by restart".to_string(),
        CadenceVerdict::Withdrawn { cause } => format!("cancelled: {cause}"),
        CadenceVerdict::AwaitingAdoption {
            machine,
            request_id,
            stopped_at_unix_ms,
        } => format!(
            "the runner stopped at {} while this lane ran on {machine} (request {request_id}); awaiting adoption",
            stamp(*stopped_at_unix_ms)
        ),
    }
}

fn row_identity(out: &mut String, row: &CadenceRow, kind: LaneVerdict) {
    let label = match kind {
        LaneVerdict::PerTest => "Totals",
        LaneVerdict::Exit => "Verdict",
    };
    out.push_str(&format!(
        "- Tree: commit `{}` · platform `{}` · executor `{}`\n- Observation: {}\n- {label}: {}\n",
        row.commit,
        row.platform,
        row.executor.as_deref().unwrap_or("unknown"),
        row.reference,
        totals(row, kind)
    ));
    out.push_str(&format!(
        "- Governing configuration: {}\n",
        revision_label(row.governing_revision.as_ref())
    ));
}

fn render_output_tail(out: &mut String, row: &CadenceRow) {
    let tail = row.output_tail.trim();
    if !tail.is_empty() {
        out.push_str(&format!(
            "\nOutput tail:\n```\n{}\n```\n",
            crate::execution::check_parsers::anchored_tail(tail, MAX_CAUSE_CHARS)
                .replace("```", "'''")
        ));
    }
}

fn render_bracket(out: &mut String, heading: &str, bracket: &Bracket) {
    if let Some(error) = bracket.unavailable.as_deref() {
        out.push_str(&format!(
            "\n**{heading}:** could not be read ({}).\n",
            truncate(error, 300)
        ));
        return;
    }
    out.push_str(&format!(
        "\n**{heading} ({}{})**\n",
        bracket.merges.len(),
        if bracket.truncated {
            "+, walk truncated"
        } else {
            ""
        }
    ));
    if bracket.merges.is_empty() {
        out.push_str("- none\n");
    }
    for merge in bracket.merges.iter().rev().take(MAX_BRACKET) {
        let mut refs = Vec::new();
        if let Some(pr) = merge.pr {
            refs.push(format!("#{pr}"));
        }
        if let Some(issue) = merge.issue.as_deref() {
            refs.push(issue.to_string());
        }
        let refs = if refs.is_empty() {
            String::new()
        } else {
            format!(" {}", refs.join(" · "))
        };
        out.push_str(&format!(
            "- `{}`{refs} — {}\n",
            short_commit(&merge.commit),
            truncate(&merge.subject, 140)
        ));
    }
    if bracket.merges.len() > MAX_BRACKET {
        out.push_str(&format!(
            "- … and {} earlier\n",
            bracket.merges.len() - MAX_BRACKET
        ));
    }
}

/// Tests grouped by failure signature, largest group first.
type FailureGroups<'a> = Vec<(&'a str, Vec<&'a str>)>;

fn sorted_groups<'a>(groups: BTreeMap<&'a str, Vec<&'a str>>) -> FailureGroups<'a> {
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then(a.0.cmp(b.0)));
    groups
}

fn group_size(groups: &[(&str, Vec<&str>)]) -> usize {
    groups.iter().map(|(_, tests)| tests.len()).sum()
}

/// Failures in one row that share one host condition: the host's census, not
/// tests.
#[derive(Debug)]
struct HostConditionGroup<'a> {
    cause: HostCause,
    tests: Vec<&'a str>,
}

/// What puts a group's failures on the machine rather than the tree.
#[derive(Debug)]
enum HostCause {
    /// One error naming the machine, in every excerpt.
    Error(&'static HostCondition),
    /// Runs that overlapped and ended at their bounds: see [`stall_windows`].
    Stall(StallWindow),
}

/// Where on the lane's timeline a stall group's tests ran.
#[derive(Debug)]
struct StallWindow {
    /// The earliest start and latest end of the tests that ended at a bound,
    /// as lane offsets.
    from_ms: i64,
    to_ms: i64,
    /// The span every one of them was in flight through, when they shared one.
    together: Option<(i64, i64)>,
    /// The group's first `bounded` tests ended at a bound; the rest failed some
    /// other way while running through the window.
    bounded: usize,
    /// How many of the `bounded` were refused rather than timed out.
    refused: usize,
}

impl HostConditionGroup<'_> {
    /// The clause the report's headline gives the group.
    fn headline(&self) -> String {
        let count = self.tests.len();
        match &self.cause {
            HostCause::Error(condition) => {
                format!(
                    "{count} tests failed on one host condition: {}",
                    condition.face
                )
            }
            HostCause::Stall(window) => format!(
                "{count} tests failed inside one stall window, {}",
                lane_span(window.from_ms, window.to_ms, None)
            ),
        }
    }

    /// What the group's section is titled, on `row`'s timeline.
    fn title(&self, row: &CadenceRow) -> String {
        let count = self.tests.len();
        match &self.cause {
            HostCause::Error(condition) => {
                format!("{count} tests failed on `{}`", condition.face)
            }
            HostCause::Stall(window) => format!(
                "{count} tests failed inside one stall window, {}",
                lane_span(window.from_ms, window.to_ms, row.lane_started_at_ms)
            ),
        }
    }

    /// Why the group is the machine rather than the tree.
    fn reading(&self) -> String {
        let count = self.tests.len();
        match &self.cause {
            HostCause::Error(condition) => match condition.spread {
                Spread::Tests => format!(
                    "one OS error across {count} tests is a condition of this machine, not of the tree"
                ),
                Spread::Files => format!(
                    "one time budget expiring across {count} tests in {} unrelated files is this machine's load, not the tree",
                    files(&self.tests)
                ),
            },
            HostCause::Stall(window) => {
                let (ended, machine) = match window.refused {
                    0 => ("ran into a time bound".to_string(), "stalling"),
                    refused if refused == window.bounded => (
                        format!("were refused with `{REFUSED_NO_COLOCATED_EXECUTOR}`"),
                        "losing its executor",
                    ),
                    refused => (
                        format!(
                            "ran into a time bound or were refused with `{REFUSED_NO_COLOCATED_EXECUTOR}` ({refused} refused)"
                        ),
                        "stalling",
                    ),
                };
                let mut reading = format!(
                    "{} tests in {} unrelated files {ended} while their runs overlapped, which is this machine {machine}, not the tree",
                    window.bounded,
                    files(&self.tests[..window.bounded])
                );
                let others = count - window.bounded;
                if others > 0 {
                    reading.push_str(&format!(
                        "; {others} more failed while running through the same window"
                    ));
                }
                reading
            }
        }
    }

    /// Largest first, then error conditions by name before stalls by start.
    fn order(&self) -> (std::cmp::Reverse<usize>, bool, &'static str, i64) {
        let size = std::cmp::Reverse(self.tests.len());
        match &self.cause {
            HostCause::Error(condition) => (size, false, condition.face, 0),
            HostCause::Stall(window) => (size, true, "", window.from_ms),
        }
    }
}

/// The stall windows of a row: failures that ended at a bound, a time bound
/// or a refusal ([`BOUND_ENDINGS`]), whose runs overlapped one another, in at least
/// [`HOST_CONDITION_MIN`] test files, so the host stopped running them rather
/// than one file hanging on itself. Each window then also holds every other
/// failure whose run overlapped it: a test that failed its assertion after the
/// machine froze around it carries no error naming the freeze, and its start is
/// the only evidence that ties it to one. `taken` are the failures an error
/// condition already holds.
fn stall_windows<'a>(row: &'a CadenceRow, taken: &HashSet<&str>) -> Vec<HostConditionGroup<'a>> {
    let timed: Vec<(&str, &Failure, Span)> = row
        .tests
        .iter()
        .filter_map(|(test, outcome)| match outcome {
            TestOutcome::Failed(failure) if !taken.contains(test.as_str()) => {
                failure.span.map(|span| (test.as_str(), failure, span))
            }
            _ => None,
        })
        .collect();
    let mut bounded: Vec<(&str, Span, BoundEnding)> = timed
        .iter()
        .filter_map(|(test, failure, span)| failure.ending.map(|ending| (*test, *span, ending)))
        .collect();
    bounded.sort_by_key(|(test, span, _)| (span.start_ms, *test));
    // Maximal runs of transitively overlapping spans, so two windows never
    // overlap each other.
    let mut clusters: Vec<Vec<(&str, Span, BoundEnding)>> = Vec::new();
    let mut reach = i64::MIN;
    for (test, span, ending) in bounded {
        match clusters.last_mut() {
            Some(cluster) if span.start_ms <= reach => cluster.push((test, span, ending)),
            _ => clusters.push(vec![(test, span, ending)]),
        }
        reach = reach.max(span.end_ms);
    }
    let mut joined: HashSet<&str> = HashSet::new();
    let mut windows = Vec::new();
    for cluster in clusters {
        let mut tests: Vec<&str> = cluster.iter().map(|(test, _, _)| *test).collect();
        if files(&tests) < HOST_CONDITION_MIN {
            continue;
        }
        let refused = cluster
            .iter()
            .filter(|(_, _, ending)| *ending == BoundEnding::Refused)
            .count();
        let starts = cluster.iter().map(|(_, span, _)| span.start_ms);
        let ends = cluster.iter().map(|(_, span, _)| span.end_ms);
        let (from_ms, latest_start) = (starts.clone().min(), starts.max());
        let (earliest_end, to_ms) = (ends.clone().min(), ends.max());
        let (Some(from_ms), Some(latest_start), Some(earliest_end), Some(to_ms)) =
            (from_ms, latest_start, earliest_end, to_ms)
        else {
            continue;
        };
        let bounded = tests.len();
        for &(test, failure, span) in &timed {
            if failure.ending.is_none() && span.overlaps(from_ms, to_ms) && joined.insert(test) {
                tests.push(test);
            }
        }
        windows.push(HostConditionGroup {
            cause: HostCause::Stall(StallWindow {
                from_ms,
                to_ms,
                together: (latest_start <= earliest_end).then_some((latest_start, earliest_end)),
                bounded,
                refused,
            }),
            tests,
        });
    }
    windows
}

/// A lane offset as `1h 02m 05s`, `12m 05s`, or `45s`.
fn lane_offset(ms: i64) -> String {
    let seconds = (ms.max(0) + 500) / 1_000;
    let (hours, minutes, seconds) = (seconds / 3_600, seconds / 60 % 60, seconds % 60);
    if hours > 0 {
        format!("{hours}h {minutes:02}m {seconds:02}s")
    } else if minutes > 0 {
        format!("{minutes}m {seconds:02}s")
    } else {
        format!("{seconds}s")
    }
}

/// `52m 10s to 1h 03m 14s into the lane`, and the wall clock when the lane's
/// origin is known.
fn lane_span(from_ms: i64, to_ms: i64, origin_ms: Option<i64>) -> String {
    let mut text = format!(
        "{} to {} into the lane",
        lane_offset(from_ms),
        lane_offset(to_ms)
    );
    if let Some(origin) = origin_ms {
        text.push_str(&format!(
            " ({} to {})",
            stamp(origin.saturating_add(from_ms)),
            stamp(origin.saturating_add(to_ms))
        ));
    }
    text
}

/// ` · started 52m 10s, ran 11m 04s` for a failure whose row dated it.
fn ran_at(row: &CadenceRow, test: &str) -> String {
    match row.tests.get(test) {
        Some(TestOutcome::Failed(Failure {
            span: Some(span), ..
        })) => format!(
            " · started {}, ran {}",
            lane_offset(span.start_ms),
            lane_offset(span.end_ms - span.start_ms)
        ),
        _ => String::new(),
    }
}

/// How a complete row differs from the row it is compared with. A test moved
/// only when both rows observed it: a test with no row in the compared
/// observation (born after that row's tree, or renamed since) has no earlier
/// state to have moved from.
#[derive(Debug, Default)]
struct RowDiff<'a> {
    /// At least [`HOST_CONDITION_MIN`] failures sharing one host condition,
    /// largest first. They are counted in no other field.
    host_conditions: Vec<HostConditionGroup<'a>>,
    /// Red here; passed or skipped in the compared row. Against no row at all
    /// (a baseline), every failure.
    newly_red: FailureGroups<'a>,
    /// Passed here, red in the compared row.
    newly_green: Vec<&'a str>,
    /// Red here, with no row in the compared observation.
    first_red: FailureGroups<'a>,
    /// Passed here, with no row in the compared observation.
    first_green: Vec<&'a str>,
    /// A row in the compared observation, none in this one.
    removed: Vec<&'a str>,
    /// Red in the compared row, skipped in this one.
    red_now_skipped: usize,
    /// Passed in the compared row, skipped in this one: it stopped covering
    /// anything, as a removed test did.
    newly_skipped: Vec<&'a str>,
    /// Red in both rows.
    still_red: usize,
    /// The still-red failures of each group sharing a host condition's error
    /// that did not read as the host. Counted in `still_red` too; these are
    /// the ones it lists.
    shared_still_red: Vec<SharedRed<'a>>,
    /// Plan-audit findings by the same three questions, over `failed` and
    /// `stale` rows. Empty unless both rows evaluated their audit: a row that
    /// judged nothing cannot have moved a finding either way.
    audit_newly_red: Vec<&'a str>,
    audit_newly_green: Vec<&'a str>,
    audit_still_red: usize,
}

/// What a row said of its audit: `None` for no audit, else whether it judged.
fn audit_state(row: &CadenceRow) -> Option<bool> {
    row.plan_audit.as_ref().map(|audit| audit.evaluated)
}

/// Fill `diff`'s audit fields. Against no row at all (a baseline) every gating
/// finding is newly red, as every failure is.
fn diff_audit<'a>(
    diff: &mut RowDiff<'a>,
    current: &'a CadenceRow,
    previous: Option<&'a CadenceRow>,
) {
    let Some(audit) = current.plan_audit.as_ref().filter(|audit| audit.evaluated) else {
        return;
    };
    let before = match previous {
        None => None,
        Some(previous) => match previous.plan_audit.as_ref().filter(|audit| audit.evaluated) {
            Some(before) => Some(before),
            None => return,
        },
    };
    for (finding, _) in audit.gating() {
        if before.is_some_and(|before| before.gates(finding)) {
            diff.audit_still_red += 1;
        } else {
            diff.audit_newly_red.push(finding);
        }
    }
    if let Some(before) = before {
        diff.audit_newly_green = before
            .gating()
            .map(|(finding, _)| finding.as_str())
            .filter(|finding| !audit.gates(finding))
            .collect();
    }
}

/// Failures that share one host condition's error, red at the compared row
/// too, whose group the discriminator refused: an intermittent in the tree,
/// listed under the error they share.
#[derive(Debug)]
struct SharedRed<'a> {
    condition: &'static HostCondition,
    tests: Vec<&'a str>,
    /// The window's other host, when it failed the same tests on the same error.
    elsewhere: Option<&'a CadenceRow>,
}

/// Whether `row` failed `test` on `condition`'s error.
fn failed_on(row: &CadenceRow, test: &str, condition: &HostCondition) -> bool {
    matches!(
        row.tests.get(test),
        Some(TestOutcome::Failed(Failure {
            host_condition: Some(other),
            ..
        })) if other.face == condition.face
    )
}

/// The diff of `current` against the comparison's row, with the failures the
/// host explains held apart.
///
/// Failures sharing a host condition's error read as the host only when the
/// discriminator holds: at least [`HOST_CONDITION_MIN`] of them (by the
/// condition's [`Spread`]) passed on this host at the compared row, and the
/// window's other host failed none of them on the same error. Otherwise the
/// error travels with the tree, not the machine (cairn/5888: four `database is
/// locked` reds on fedora were red there one tip earlier and on bgsrv-mac in
/// between), so the group's failures are ordinary reds signed by the error they
/// share. Without a row on this host there is nothing to separate the host from
/// the tree, and no group reads as the host; nor when the lookup for the
/// window's other host or the same tree's peer failed, since the other host
/// may have failed them too. Either way a failure already red at the compared
/// row is never held under a host label: it is still red.
fn same_configuration_for_host_inference(current: &CadenceRow, other: &CadenceRow) -> bool {
    !matches!(
        current.governing_revision,
        Some(ConfigRevision::WorkspaceCommit { .. })
    ) || current.governing_revision == other.governing_revision
}

fn row_diff<'a>(current: &'a CadenceRow, comparison: &'a Comparison) -> RowDiff<'a> {
    let previous = comparison.previous();
    let (same_host, neighbour, peer, others_read) = match comparison {
        Comparison::SameExecutor {
            previous,
            neighbour,
            peer,
            unread,
        } => (
            Some(previous),
            neighbour.as_deref(),
            peer.as_deref(),
            !unread.any(),
        ),
        _ => (None, None, None, false),
    };
    // A Workspace configuration change can explain host differences as well as
    // changed code can. Never turn that into a host-only or intermittent claim.
    let compatible = |row: &&CadenceRow| same_configuration_for_host_inference(current, row);
    let others_read = others_read
        && same_host.is_none_or(|row| same_configuration_for_host_inference(current, row))
        && neighbour.is_none_or(|row| same_configuration_for_host_inference(current, row))
        && peer.is_none_or(|row| same_configuration_for_host_inference(current, row));
    let same_host = same_host.filter(compatible);
    let neighbour = neighbour.filter(compatible);
    let peer = peer.filter(compatible);
    let red_before = |test: &str| {
        previous.is_some_and(|previous| {
            same_configuration_for_host_inference(current, previous)
                && passed_in(previous, test) == Some(false)
        })
    };
    let mut diff = RowDiff::default();
    let mut faces: BTreeMap<&'static str, (&'static HostCondition, Vec<&str>)> = BTreeMap::new();
    for (test, outcome) in &current.tests {
        if let TestOutcome::Failed(Failure {
            host_condition: Some(condition),
            ..
        }) = outcome
        {
            faces
                .entry(condition.face)
                .or_insert_with(|| (condition, Vec::new()))
                .1
                .push(test.as_str());
        }
    }
    faces.retain(|_, (condition, tests)| condition.breadth(tests) >= HOST_CONDITION_MIN);
    // Failures signed by the error they share rather than by their own line.
    let mut shared: HashMap<&str, &'static str> = HashMap::new();
    for (condition, tests) in faces.into_values() {
        let passed_here_before: Vec<&str> = tests
            .iter()
            .copied()
            .filter(|test| same_host.is_some_and(|row| passed_in(row, test) == Some(true)))
            .collect();
        let elsewhere = [peer, neighbour]
            .into_iter()
            .flatten()
            .find(|row| tests.iter().any(|test| failed_on(row, test, condition)));
        if others_read
            && elsewhere.is_none()
            && condition.breadth(&passed_here_before) >= HOST_CONDITION_MIN
        {
            diff.host_conditions.push(HostConditionGroup {
                cause: HostCause::Error(condition),
                tests: tests.into_iter().filter(|test| !red_before(test)).collect(),
            });
            continue;
        }
        shared.extend(tests.iter().map(|test| (*test, condition.face)));
        let still: Vec<&str> = tests.into_iter().filter(|test| red_before(test)).collect();
        if !still.is_empty() {
            diff.shared_still_red.push(SharedRed {
                condition,
                tests: still,
                elsewhere,
            });
        }
    }
    if same_host.is_some() {
        let mut taken: HashSet<&str> = diff
            .host_conditions
            .iter()
            .flat_map(|group| group.tests.iter().copied())
            .chain(shared.keys().copied())
            .collect();
        taken.extend(
            current
                .tests
                .keys()
                .map(String::as_str)
                .filter(|test| red_before(test)),
        );
        diff.host_conditions.extend(stall_windows(current, &taken));
    }
    let on_host: HashSet<&str> = diff
        .host_conditions
        .iter()
        .flat_map(|group| group.tests.iter().copied())
        .collect();
    diff.host_conditions
        .sort_by(|a, b| a.order().cmp(&b.order()));
    let mut newly_red: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut first_red: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (test, outcome) in &current.tests {
        let test = test.as_str();
        // `None`: nothing to compare with. `Some(None)`: the compared row has
        // no row for this test.
        let before = previous.map(|previous| previous.tests.get(test));
        let was_red = matches!(before, Some(Some(TestOutcome::Failed(_))));
        match outcome {
            TestOutcome::Failed(_) if on_host.contains(test) => {}
            TestOutcome::Failed(failure) => {
                let signature = shared
                    .get(test)
                    .copied()
                    .unwrap_or(failure.signature.as_str());
                match before {
                    Some(None) => first_red.entry(signature).or_default().push(test),
                    _ if was_red => diff.still_red += 1,
                    _ => newly_red.entry(signature).or_default().push(test),
                }
            }
            TestOutcome::Passed => match before {
                Some(None) => diff.first_green.push(test),
                _ if was_red => diff.newly_green.push(test),
                _ => {}
            },
            TestOutcome::Skipped => {
                if was_red {
                    diff.red_now_skipped += 1;
                } else if matches!(before, Some(Some(TestOutcome::Passed))) {
                    diff.newly_skipped.push(test);
                }
            }
        }
    }
    if let Some(previous) = previous {
        diff.removed = previous
            .tests
            .keys()
            .filter(|test| !current.tests.contains_key(*test))
            .map(String::as_str)
            .collect();
    }
    diff.newly_red = sorted_groups(newly_red);
    diff.first_red = sorted_groups(first_red);
    diff_audit(&mut diff, current, previous);
    diff
}

/// Pass/fail of one test in a row; `None` when it was skipped or absent.
fn passed_in(row: &CadenceRow, test: &str) -> Option<bool> {
    match row.tests.get(test)? {
        TestOutcome::Passed => Some(true),
        TestOutcome::Failed(_) => Some(false),
        TestOutcome::Skipped => None,
    }
}

/// Tests that differ from another host's row on the same tree while agreeing
/// with this host's previous row: a difference between the hosts, not
/// movement in the tree.
#[derive(Debug, Default)]
struct HostCensus<'a> {
    /// Red here, passed on the other host.
    red_here: Vec<&'a str>,
    /// Passed here, red on the other host.
    green_here: Vec<&'a str>,
}

fn host_census<'a>(
    current: &'a CadenceRow,
    previous: &CadenceRow,
    peer: &CadenceRow,
) -> HostCensus<'a> {
    let mut census = HostCensus::default();
    if !same_configuration_for_host_inference(current, previous)
        || !same_configuration_for_host_inference(current, peer)
    {
        return census;
    }
    for test in current.tests.keys() {
        let Some(here) = passed_in(current, test) else {
            continue;
        };
        if passed_in(peer, test).is_none_or(|there| there == here)
            || passed_in(previous, test) != Some(here)
        {
            continue;
        }
        if here {
            census.green_here.push(test);
        } else {
            census.red_here.push(test);
        }
    }
    census
}

/// The one-host tag on a red group: how many of its tests passed on another
/// host's row on the same tree.
fn one_host(tests: &[&str], peer: Option<&CadenceRow>) -> String {
    let Some(peer) = peer else {
        return String::new();
    };
    let passed = tests
        .iter()
        .filter(|test| passed_in(peer, test) == Some(true))
        .count();
    if passed == 0 {
        String::new()
    } else if passed == tests.len() {
        format!(" · **one host**: passed on `{}`", host(peer))
    } else {
        format!(
            " · **one host** for {passed} of {}: passed on `{}`",
            tests.len(),
            host(peer)
        )
    }
}

fn render_tests(out: &mut String, indent: &str, tests: &[&str]) {
    for test in tests.iter().take(MAX_GREEN) {
        out.push_str(&format!("{indent}- `{test}`\n"));
    }
    if tests.len() > MAX_GREEN {
        out.push_str(&format!(
            "{indent}- … and {} more\n",
            tests.len() - MAX_GREEN
        ));
    }
}

fn render_groups(out: &mut String, groups: &[(&str, Vec<&str>)], peer: Option<&CadenceRow>) {
    for (signature, tests) in groups.iter().take(MAX_GROUPS) {
        out.push_str(&format!(
            "- **{} test{}**{} — `{}`\n",
            tests.len(),
            plural(tests.len()),
            one_host(tests, peer),
            signature.replace('`', "'")
        ));
        for test in tests.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!("  - `{test}`\n"));
        }
        if tests.len() > MAX_IDS_PER_GROUP {
            out.push_str(&format!(
                "  - … and {} more\n",
                tests.len() - MAX_IDS_PER_GROUP
            ));
        }
    }
    if groups.len() > MAX_GROUPS {
        let rest: usize = groups[MAX_GROUPS..]
            .iter()
            .map(|(_, tests)| tests.len())
            .sum();
        out.push_str(&format!(
            "- … and {} more group{} ({rest} tests)\n",
            groups.len() - MAX_GROUPS,
            plural(groups.len() - MAX_GROUPS)
        ));
    }
}

/// Each host-condition group: the error and the host, the discriminator, and
/// the tests it holds.
fn render_host_conditions(
    out: &mut String,
    row: &CadenceRow,
    groups: &[HostConditionGroup<'_>],
    previous: Option<&CadenceRow>,
    neighbour: Option<&CadenceRow>,
) {
    for group in groups {
        let count = group.tests.len();
        let passed = |other: &CadenceRow| {
            group
                .tests
                .iter()
                .filter(|test| passed_in(other, test) == Some(true))
                .count()
        };
        out.push_str(&format!(
            "\n**HOST CONDITION on `{}`: {}** — {}, so none of them is counted as newly red or still red.\n",
            host(row),
            group.title(row),
            group.reading()
        ));
        if let HostCause::Stall(StallWindow {
            together: Some((from, to)),
            bounded,
            ..
        }) = &group.cause
        {
            out.push_str(&format!(
                "- All {bounded} that ended at a bound were in flight together from {}.\n",
                lane_span(*from, *to, row.lane_started_at_ms)
            ));
        }
        let mut discriminator = match previous {
            Some(previous) => format!(
                "- Discriminator: {} of {count} passed on `{}` at the compared row ({}, commit `{}`)",
                passed(previous),
                host(previous),
                previous.reference,
                short_commit(&previous.commit)
            ),
            None => "- Discriminator: there is no earlier complete row to compare with".to_string(),
        };
        if let Some(neighbour) = neighbour {
            discriminator.push_str(&format!(
                "; {} of {count} passed on `{}` in the same window ({})",
                passed(neighbour),
                host(neighbour),
                neighbour.reference
            ));
        }
        discriminator.push_str(". The same test passing on the same host one tip earlier separates the host from the tree; a rerun here after the condition clears confirms it.\n");
        out.push_str(&discriminator);
        for test in group.tests.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!("  - `{test}`{}\n", ran_at(row, test)));
        }
        if count > MAX_IDS_PER_GROUP {
            out.push_str(&format!("  - … and {} more\n", count - MAX_IDS_PER_GROUP));
        }
    }
}

/// Each still-red group sharing a host condition's error that the
/// discriminator refused: the error, what put it on the tree, and its tests.
fn render_shared_reds(
    out: &mut String,
    row: &CadenceRow,
    groups: &[SharedRed<'_>],
    previous: &CadenceRow,
) {
    for group in groups {
        let count = group.tests.len();
        let mut evidence = format!("red on `{}` at the compared row too", host(previous));
        if let Some(elsewhere) = group.elsewhere {
            evidence.push_str(&format!(
                " and on `{}` in the same window ({})",
                host(elsewhere),
                elsewhere.reference
            ));
        }
        out.push_str(&format!(
            "- **{count} test{}** — `{}` · {evidence}, so it is an intermittent in the tree, not a host condition on `{}`\n",
            plural(count),
            group.condition.face,
            host(row)
        ));
        for test in group.tests.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!("  - `{test}`\n"));
        }
        if count > MAX_IDS_PER_GROUP {
            out.push_str(&format!("  - … and {} more\n", count - MAX_IDS_PER_GROUP));
        }
    }
}

/// The "Compared with" line: which row the diff is against, and on which host.
fn render_basis(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    let (baseline, cross_host) = match report.kind {
        LaneVerdict::PerTest => (
            "so this row is the baseline and every failure is listed as newly red",
            "what differs below may be the two hosts (provisioning, load, toolchain) rather than the tree, and none of it is reported as newly red or green",
        ),
        LaneVerdict::Exit => (
            "so this row is the baseline",
            "a verdict that differs may be the two hosts (provisioning, load, toolchain) rather than the tree",
        ),
    };
    let line = match report.comparison {
        Comparison::Baseline => format!(
            "nothing. No earlier complete whole-suite row on main exists for {} on {}, {baseline}.",
            report.check, report.platform
        ),
        Comparison::SameExecutor { previous, .. } => format!(
            "{}, the previous {} (commit `{}`, ran {} earlier)",
            previous.reference,
            armed(previous),
            short_commit(&previous.commit),
            age(row.ran_at_ms, previous.ran_at_ms)
        ),
        Comparison::OtherExecutor { previous } => format!(
            "{}, the {} (commit `{}`, ran {} earlier). No earlier complete row exists on `{}`, so this is a **cross-host comparison**: {cross_host}.",
            previous.reference,
            armed(previous),
            short_commit(&previous.commit),
            age(row.ran_at_ms, previous.ran_at_ms),
            host(row)
        ),
        Comparison::AnyExecutor { previous } => format!(
            "{}, the {} (commit `{}`, ran {} earlier). This row names no executor, so the comparison may cross hosts.",
            previous.reference,
            armed(previous),
            short_commit(&previous.commit),
            age(row.ran_at_ms, previous.ran_at_ms)
        ),
        Comparison::Unavailable { cause, known } => {
            let mut line = format!(
                "unknown. {cause}, so this row is not a baseline: nothing below is reported as moved, and no merges are listed since a compared row."
            );
            if let Some(known) = known {
                line.push_str(&format!(
                    " History exists: the newest complete row on {} is {}, the {} (commit `{}`, ran {} earlier), not compared with because this host's own previous row could not be read.",
                    report.platform,
                    known.reference,
                    armed(known),
                    short_commit(&known.commit),
                    age(row.ran_at_ms, known.ran_at_ms)
                ));
            }
            line
        }
    };
    out.push_str(&format!("- Compared with: {line}\n"));
    if let Some(previous) = report.comparison.previous() {
        out.push_str(&format!("- Governing configuration: {} → {}. {}\n", revision_label(previous.governing_revision.as_ref()), revision_label(row.governing_revision.as_ref()), if previous.governing_revision.is_none() || row.governing_revision.is_none() { "Definition continuity is unknown." } else if previous.governing_revision != row.governing_revision { if !matches!(row.governing_revision, Some(ConfigRevision::WorkspaceCommit { .. })) { "The governing definition changed; verdict movement is not necessarily a code regression." } else if previous.input_hash == row.input_hash { "The store revision changed; this lane’s effective inputs are unchanged." } else if previous.commit == row.commit { "The measured input hash changed at unchanged code; a changed lane definition requires exact-snapshot evidence." } else { "Code and governing revision changed; effective-input movement does not establish a unique configuration cause." } } else { "The governing revision is unchanged." }));
    }
}

/// The "Same tree on another host" line: the row host claims compare with,
/// or, when no other host has run this commit, that none can be made, with
/// the nearest other host's row placed by its commit and the merges between.
fn render_peer(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow, reds: usize) {
    let Comparison::SameExecutor {
        previous,
        neighbour,
        peer,
        unread,
    } = report.comparison
    else {
        return;
    };
    if let Some(cause) = &unread.peer {
        out.push_str(&format!(
            "- Same tree on another host: unknown. {cause}, so no red below is attributed to a host.\n"
        ));
    }
    if let Some(cause) = &unread.neighbour {
        out.push_str(&format!(
            "- Other hosts in the window: unknown. {cause}, so no red below is attributed to a host.\n"
        ));
    }
    if unread.any() {
        return;
    }
    if let Some(peer) = peer {
        if !same_configuration_for_host_inference(row, peer) {
            out.push_str(&format!("- Same code on another host: {}, governed by {} rather than {}. Host-only attribution is unavailable across configurations.\n", peer.reference, revision_label(peer.governing_revision.as_ref()), revision_label(row.governing_revision.as_ref())));
            return;
        }
        out.push_str(&format!(
            "- Same tree on another host: {}, the {} (ran {} earlier). Host differences below are measured against it.\n",
            peer.reference,
            armed(peer),
            age(row.ran_at_ms, peer.ran_at_ms)
        ));
        return;
    }
    if reds == 0 {
        return;
    }
    let mut line = format!(
        "- Same tree on another host: none. No other host has run commit `{}` on {}, so no red below is attributed to a host.",
        short_commit(&row.commit),
        report.platform
    );
    if let Some(neighbour) = neighbour {
        let gap = if neighbour.commit == previous.commit {
            Some(report.bracket.merges.len())
        } else {
            report
                .bracket
                .merges
                .iter()
                .position(|merge| merge.commit == neighbour.commit)
                .map(|at| report.bracket.merges.len() - 1 - at)
        };
        let gap = match gap {
            Some(count) => format!(
                "{count} merge{} earlier (listed under **Merges since the compared row**)",
                plural(count)
            ),
            None => "a different tree".to_string(),
        };
        line.push_str(&format!(
            " The nearest other host's row, {} on `{}`, ran commit `{}`, {gap}; a test it passed may have been broken by a merge in between, not by this host.",
            neighbour.reference,
            host(neighbour),
            short_commit(&neighbour.commit)
        ));
    }
    out.push_str(&line);
    out.push('\n');
}

fn render_host_census(
    out: &mut String,
    row: &CadenceRow,
    previous: &CadenceRow,
    peer: &CadenceRow,
) {
    let census = host_census(row, previous, peer);
    let total = census.red_here.len() + census.green_here.len();
    if total == 0 {
        return;
    }
    let (here, there) = (host(row), host(peer));
    out.push_str(&format!(
        "\n**HOST CENSUS against `{there}`: {total}** — these differ from {} (`{there}`, the same commit `{}`, ran {} earlier) but match this host's previous row, so they are a difference between the hosts, not movement in the tree.\n",
        peer.reference,
        short_commit(&peer.commit),
        age(row.ran_at_ms, peer.ran_at_ms)
    ));
    if !census.red_here.is_empty() {
        out.push_str(&format!(
            "- Red on `{here}`, passed on `{there}`: {}\n",
            census.red_here.len()
        ));
        render_tests(out, "  ", &census.red_here);
    }
    if !census.green_here.is_empty() {
        out.push_str(&format!(
            "- Passed on `{here}`, red on `{there}`: {}\n",
            census.green_here.len()
        ));
        render_tests(out, "  ", &census.green_here);
    }
}

/// An exit lane's complete row: its verdict, how it moved from the compared
/// row's, the output a red one printed, and the merges between the two rows.
fn render_exit_complete(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    let previous = report.comparison.previous();
    let movement = match previous {
        None if matches!(report.comparison, Comparison::Unavailable { .. }) => {
            "movement unknown: the compared row could not be read".to_string()
        }
        None => "baseline".to_string(),
        Some(previous) => {
            let moved = match (previous.verdict_passed, row.verdict_passed) {
                (true, false) => "newly red",
                (false, false) => "still red",
                (false, true) => "newly green",
                (true, true) => "still green",
            };
            match report.comparison {
                Comparison::OtherExecutor { previous } => {
                    format!("{moved}, cross-host against `{}`", host(previous))
                }
                _ => moved.to_string(),
            }
        }
    };
    out.push_str(&format!(
        "**Main cadence · {} · {} on `{}` · `{}`: {} — {movement}**\n\n",
        report.check,
        report.platform,
        host(row),
        short_commit(&row.commit),
        verdict_clause(row, LaneVerdict::Exit)
    ));
    row_identity(out, row, LaneVerdict::Exit);
    render_basis(out, report, row);
    if !row.verdict_passed {
        render_output_tail(out, row);
    }
    if previous.is_some() {
        render_bracket(out, "Merges since the compared row", report.bracket);
    }
}

fn render_complete(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    if report.kind == LaneVerdict::Exit {
        return render_exit_complete(out, report, row);
    }
    if let Comparison::Unavailable { .. } = report.comparison {
        return render_uncompared(out, report, row);
    }
    let previous = report.comparison.previous();
    let (neighbour, peer, cross_host) = match report.comparison {
        Comparison::SameExecutor {
            neighbour, peer, ..
        } => (neighbour.as_deref(), peer.as_deref(), None),
        Comparison::OtherExecutor { previous } => (None, None, Some(host(previous))),
        Comparison::Baseline | Comparison::AnyExecutor { .. } | Comparison::Unavailable { .. } => {
            (None, None, None)
        }
    };
    let peer = peer.filter(|peer| same_configuration_for_host_inference(row, peer));
    let neighbour = neighbour.filter(|other| same_configuration_for_host_inference(row, other));
    let diff = row_diff(row, report.comparison);
    let newly_red = group_size(&diff.newly_red);
    let first_red = group_size(&diff.first_red);
    let mut headline = headline_clause(row, LaneVerdict::PerTest);
    if !diff.host_conditions.is_empty() {
        let conditions: Vec<String> = diff
            .host_conditions
            .iter()
            .map(HostConditionGroup::headline)
            .collect();
        headline.push_str(&format!(" — {}", conditions.join("; ")));
    }
    let mut movement = match cross_host {
        Some(other) => format!(
            "cross-host against `{other}`: {newly_red} red here only, {} green here only",
            diff.newly_green.len()
        ),
        None => format!(
            "{newly_red} newly red, {} newly green",
            diff.newly_green.len()
        ),
    };
    if first_red + diff.first_green.len() > 0 {
        movement.push_str(&format!(
            " · first observed here: {first_red} red, {} green",
            diff.first_green.len()
        ));
    }
    if !diff.removed.is_empty() {
        movement.push_str(&format!(" · {} removed", diff.removed.len()));
    }
    if !diff.newly_skipped.is_empty() {
        movement.push_str(&format!(" · {} newly skipped", diff.newly_skipped.len()));
    }
    if diff.audit_newly_red.len() + diff.audit_newly_green.len() > 0 {
        movement.push_str(&format!(
            " · plan audit: {} newly red, {} newly green",
            diff.audit_newly_red.len(),
            diff.audit_newly_green.len()
        ));
    }
    out.push_str(&format!(
        "**Main cadence · {} · {} on `{}` · `{}`: {headline} — {movement}**\n\n",
        report.check,
        report.platform,
        host(row),
        short_commit(&row.commit)
    ));
    row_identity(out, row, LaneVerdict::PerTest);
    render_basis(out, report, row);
    render_peer(out, report, row, newly_red + first_red);
    render_host_conditions(out, row, &diff.host_conditions, previous, neighbour);
    render_plan_audit(out, row, Some(&diff));
    if newly_red > 0 {
        let title = match cross_host {
            Some(other) => format!("RED HERE, NOT RED ON `{other}`"),
            None => "NEWLY RED".to_string(),
        };
        out.push_str(&format!(
            "\n**{title}: {newly_red} test{} in {} failure group{}**\n",
            plural(newly_red),
            diff.newly_red.len(),
            plural(diff.newly_red.len())
        ));
        render_groups(out, &diff.newly_red, peer);
    }
    if first_red > 0 {
        out.push_str(&format!(
            "\n**FIRST OBSERVATION ON THIS HOST: RED · {first_red} test{} in {} failure group{}** — no row in the compared observation, so there is no earlier state to have moved from. A merge listed under **Merges since the compared row** added or renamed {}.\n",
            plural(first_red),
            diff.first_red.len(),
            plural(diff.first_red.len()),
            if first_red == 1 { "it" } else { "them" }
        ));
        render_groups(out, &diff.first_red, peer);
    }
    if !diff.newly_green.is_empty() {
        let title = match cross_host {
            Some(other) => format!("GREEN HERE, RED ON `{other}`"),
            None => "NEWLY GREEN".to_string(),
        };
        out.push_str(&format!("\n**{title}: {}**\n", diff.newly_green.len()));
        render_tests(out, "", &diff.newly_green);
    }
    if !diff.first_green.is_empty() {
        out.push_str(&format!(
            "\n**FIRST OBSERVATION ON THIS HOST: GREEN · {}** — no row in the compared observation.\n",
            diff.first_green.len()
        ));
        render_tests(out, "", &diff.first_green);
    }
    if !diff.removed.is_empty() {
        out.push_str(&format!(
            "\n**REMOVED SINCE THE COMPARED ROW: {}** — a row in the compared observation and none in this one (removed or renamed).\n",
            diff.removed.len()
        ));
        render_tests(out, "", &diff.removed);
    }
    if !diff.newly_skipped.is_empty() {
        out.push_str(&format!(
            "\n**NEWLY SKIPPED: {}** — passed in the compared row and skipped in this one, so {} no longer {} anything.\n",
            diff.newly_skipped.len(),
            if diff.newly_skipped.len() == 1 { "it" } else { "they" },
            if diff.newly_skipped.len() == 1 { "covers" } else { "cover" }
        ));
        render_tests(out, "", &diff.newly_skipped);
    }
    if diff.red_now_skipped > 0 {
        let one = diff.red_now_skipped == 1;
        out.push_str(&format!(
            "\n{} previously red test{} skipped in this row, so {} not counted as green.\n",
            diff.red_now_skipped,
            if one { " was" } else { "s were" },
            if one { "it is" } else { "they are" }
        ));
    }
    if let Some(previous) = previous {
        let label = if cross_host.is_some() {
            "Red on both hosts"
        } else {
            "Still red"
        };
        let listed: usize = diff
            .shared_still_red
            .iter()
            .map(|group| group.tests.len())
            .sum();
        let listing = match listed {
            0 => "not listed".to_string(),
            all if all == diff.still_red => "listed below".to_string(),
            some => format!("{some} listed below"),
        };
        out.push_str(&format!("\n**{label}:** {} ({listing})\n", diff.still_red));
        render_shared_reds(out, row, &diff.shared_still_red, previous);
    }
    if let Comparison::SameExecutor {
        previous,
        peer: Some(peer),
        ..
    } = report.comparison
    {
        render_host_census(out, row, previous, peer);
    }
    if previous.is_some() {
        render_bracket(out, "Merges since the compared row", report.bracket);
    }
}

/// A per-test row whose compared row could not be looked up: its verdict and
/// its failures as measured, with no claim about how either moved.
fn render_uncompared(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    // Measured against no row, every failure lands in `newly_red`: here that
    // is only the row's failures, grouped by signature, and none is called new.
    let nothing = Comparison::Baseline;
    let reds = row_diff(row, &nothing).newly_red;
    out.push_str(&format!(
        "**Main cadence · {} · {} on `{}` · `{}`: {} — movement unknown: the compared row could not be read**\n\n",
        report.check,
        report.platform,
        host(row),
        short_commit(&row.commit),
        headline_clause(row, LaneVerdict::PerTest)
    ));
    row_identity(out, row, LaneVerdict::PerTest);
    render_basis(out, report, row);
    render_plan_audit(out, row, None);
    let count = group_size(&reds);
    if count > 0 {
        out.push_str(&format!(
            "\n**RED IN THIS ROW: {count} test{} in {} failure group{}** — whether each is new or was already red is unknown without the compared row.\n",
            plural(count),
            reds.len(),
            plural(reds.len())
        ));
        render_groups(out, &reds, None);
    }
}

/// The audit's section of a report: every gating finding by name, however many,
/// because the identity is what a reader acts on. Without `diff` (no compared
/// row was read) the findings are listed with no movement.
fn render_plan_audit(out: &mut String, row: &CadenceRow, diff: Option<&RowDiff<'_>>) {
    let Some(audit) = &row.plan_audit else {
        return;
    };
    if !audit.evaluated {
        out.push_str(&format!(
            "\n**Plan audit: not evaluated** ({}). The tests' verdict stands without it. This row is not a clean audit, and it moved no finding either way.\n",
            audit.note.as_deref().unwrap_or("no reason recorded")
        ));
        return;
    }
    let gating = row.audit_gating();
    if gating > 0 {
        let movement = diff.map_or_else(
            || "movement unknown".to_string(),
            |diff| {
                format!(
                    "{} newly red, {} still red",
                    diff.audit_newly_red.len(),
                    diff.audit_still_red
                )
            },
        );
        out.push_str(&format!(
            "\n**PLAN AUDIT: {gating} gating finding{}** ({movement}). A finding is a statement that walks a wide row; its identity is file, rule, table and statement hash.\n",
            plural(gating)
        ));
        for (finding, detail) in audit.gating() {
            out.push_str(&format!("- `{finding}` ({})", detail.status));
            if let Some(issue) = &detail.issue {
                out.push_str(&format!(", {issue}"));
            }
            out.push('\n');
            if let Some(excerpt) = &detail.excerpt {
                out.push_str(&format!("```\n{excerpt}\n```\n"));
            }
        }
    }
    if let Some(diff) = diff.filter(|diff| !diff.audit_newly_green.is_empty()) {
        out.push_str(&format!(
            "\n**PLAN AUDIT NEWLY GREEN: {}**\n",
            diff.audit_newly_green.len()
        ));
        render_tests(out, "", &diff.audit_newly_green);
    }
}

/// Why a lane posted no complete row.
#[derive(Clone, Copy)]
enum Unobserved {
    Death,
    NoVerdict,
    Restart { stopped_at_unix_ms: i64 },
    Withdrawn,
}

fn render_incomplete(
    out: &mut String,
    report: &CadenceReport<'_>,
    row: Option<&CadenceRow>,
    cause: &str,
    class: Unobserved,
) {
    let tip = report
        .commit
        .or(row.map(|row| row.commit.as_str()))
        .map(|commit| format!(" · `{}`", short_commit(commit)))
        .unwrap_or_default();
    match class {
        Unobserved::Restart { stopped_at_unix_ms } => {
            out.push_str(&format!(
                "⏸️ **MAIN CADENCE PASS CANCELLED BY RESTART · {} · {}{tip}** — the runner began stopping at {} while this lane ran. Main stays unobserved for {} on {} until the pass the runner arms at boot completes.\n\n",
                report.check,
                report.platform,
                stamp(stopped_at_unix_ms),
                report.check,
                report.platform
            ));
            out.push_str("- Cause class: **cancelled by restart** — Cairn's own runner stopped mid-pass. Nothing died and nothing failed: neither the tree nor a machine was judged, and no row was recorded.\n");
            out.push_str("- Re-arm: at boot the runner arms this lane again for whatever main is then, and that pass's report cites this one.\n");
        }
        Unobserved::Withdrawn => {
            out.push_str(&format!(
                "⏸️ **MAIN CADENCE PASS CANCELLED · {} · {}{tip}** — Cairn cancelled this lane on purpose before it produced a verdict. Main stays unobserved for {} on {} until the next pass completes.\n\n",
                report.check, report.platform, report.check, report.platform
            ));
            out.push_str("- Cause class: **cancelled** — neither the tree nor a machine was judged, and no row was recorded.\n");
        }
        Unobserved::Death | Unobserved::NoVerdict => {
            out.push_str(&format!(
                "🚨 **MAIN CADENCE DID NOT COMPLETE · {} · {}{tip}** — main is unobserved for {} on {} until a cadence row completes.\n\n",
                report.check, report.platform, report.check, report.platform
            ));
            if matches!(class, Unobserved::Death) {
                out.push_str("- Cause class: **death** — the lane died before it produced a verdict (the execution side of the seam: no machine, capacity, infrastructure, a stalled or killed run or compile).\n");
            } else if report.kind == LaneVerdict::Exit {
                out.push_str("- Cause class: **no-verdict** — the lane ran to an exit, but its result does not vouch for having measured anything (the testing side of the seam: it selected nothing, or stopped before it finished). It is not green.\n");
            } else {
                out.push_str("- Cause class: **no-verdict** — the lane ran to an exit, but its result is not a per-test verdict (the testing side of the seam: a test target that did not compile, zero tests, an incomplete enumeration). It is not green.\n");
            }
        }
    }
    out.push_str(&format!("- Cause: {cause}\n"));
    if let Some(row) = row {
        row_identity(out, row, report.kind);
        render_output_tail(out, row);
    }
    let since = |previous: &CadenceRow| {
        format!(
            "commit `{}`, ran {} ago",
            short_commit(&previous.commit),
            age(report.now_ms, previous.ran_at_ms)
        )
    };
    match report.comparison {
        Comparison::Baseline => out.push_str(&format!(
            "- Last complete row: none. No complete whole-suite row on main has ever been recorded for {} on {}.\n",
            report.check, report.platform
        )),
        Comparison::SameExecutor { previous, .. } => out.push_str(&format!(
            "- Last complete row: {}, the previous {}, at {}.\n",
            previous.reference,
            armed(previous),
            since(previous)
        )),
        Comparison::OtherExecutor { previous } => out.push_str(&format!(
            "- Last complete row: none on `{}`. The newest complete row on {} is {}, the {}, at {}.\n",
            row.map_or("this executor", host),
            report.platform,
            previous.reference,
            armed(previous),
            since(previous)
        )),
        Comparison::AnyExecutor { previous } => out.push_str(&format!(
            "- Last complete row: {}, the {} (the newest on {}, any executor), at {}.\n",
            previous.reference,
            armed(previous),
            report.platform,
            since(previous)
        )),
        Comparison::Unavailable { cause, known } => {
            out.push_str(&format!(
                "- Last complete row: unknown. {cause}, which does not mean none exists, so no merge list is given.\n"
            ));
            if let Some(known) = known {
                out.push_str(&format!(
                    "- Newest complete row on {}: {}, the {}, at {}. It shows history exists; it is not the compared row.\n",
                    report.platform,
                    known.reference,
                    armed(known),
                    since(known)
                ));
            }
        }
    }
    if let Comparison::SameExecutor {
        unread: Unread {
            neighbour: Some(cause),
            ..
        },
        ..
    } = report.comparison
    {
        out.push_str(&format!(
            "- Covered through: unknown. {cause}, so how far another host's row covers main is not known, and no merge list is given.\n"
        ));
    }
    if let (Some(previous), Some(covering)) =
        (report.comparison.previous(), report.comparison.coverage())
    {
        if covering.id != previous.id {
            out.push_str(&format!(
                "- Covered through: {}, the {}, at {}, the newest complete row on {} on any executor. A merge is covered when any host's complete whole-suite row includes it, whoever armed the run, so the list below starts there.\n",
                covering.reference,
                armed(covering),
                since(covering),
                report.platform
            ));
        }
    }
    if report.comparison.coverage().is_some() && report.commit.is_some() {
        render_bracket(
            out,
            "Merges not covered by a complete row on any executor",
            report.bracket,
        );
    }
}

/// The message one cadence attempt posts to its lane's thread.
pub(crate) fn render_report(report: &CadenceReport<'_>) -> String {
    let mut out = String::new();
    match report.verdict {
        CadenceVerdict::Complete(row) => render_complete(&mut out, report, row),
        CadenceVerdict::ConfigurationWarning { cause } => {
            out.push_str(&format!(
                "**MAIN CADENCE · {} · {}** — no verdict; not run.\n\n{cause}\n",
                report.check, report.platform,
            ));
        }
        CadenceVerdict::AwaitingAdoption { .. } => {
            out.push_str(&format!(
                "**MAIN CADENCE · {} · {}** — {}.\n",
                report.check,
                report.platform,
                outcome_summary(report.kind, report.verdict)
            ));
        }
        CadenceVerdict::NoVerdict { row, cause } => render_incomplete(
            &mut out,
            report,
            row.as_ref(),
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::NoVerdict,
        ),
        CadenceVerdict::Death { row, cause } => render_incomplete(
            &mut out,
            report,
            row.as_ref(),
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::Death,
        ),
        CadenceVerdict::Cancelled {
            cause,
            stopped_at_unix_ms,
        } => render_incomplete(
            &mut out,
            report,
            None,
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::Restart {
                stopped_at_unix_ms: *stopped_at_unix_ms,
            },
        ),
        CadenceVerdict::Withdrawn { cause } => render_incomplete(
            &mut out,
            report,
            None,
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::Withdrawn,
        ),
    }
    if let Some(interruption) = report.rearmed {
        out.push_str(&format!(
            "\n- Re-armed at boot: this pass succeeds {}.\n",
            interruption.describe()
        ));
    }
    out
}

/// What an unchanged non-verdict posts once per [`SILENCE_BOUND_MS`] while it
/// stands: how long, since when, and its cause as it reads now. The first
/// notice carried everything else, and the eventual complete row's bracket
/// lists every merge that landed meanwhile.
fn render_still_held(report: &CadenceReport<'_>, since_ms: i64) -> String {
    let (class, cause) = match report.verdict {
        CadenceVerdict::NoVerdict { cause, .. } => ("no-verdict", cause),
        CadenceVerdict::Death { cause, .. } => ("death", cause),
        CadenceVerdict::Complete(_)
        | CadenceVerdict::Cancelled { .. }
        | CadenceVerdict::Withdrawn { .. }
        | CadenceVerdict::AwaitingAdoption { .. }
        | CadenceVerdict::ConfigurationWarning { .. } => return render_report(report),
    };
    let tip = report
        .commit
        .map(|commit| format!(" · `{}`", short_commit(commit)))
        .unwrap_or_default();
    format!(
        "🚨 **MAIN CADENCE STILL HELD · {check} · {platform}{tip}** — still held for {held}: the {class} first announced at {since} has not changed, and main is unobserved for {check} on {platform} until a cadence row completes.\n\n- Cause: {cause}\n- Repeats: every attempt since {since} is on the project overview and was not posted. The next notice is a changed cause, the first complete row, or this line again in {bound}.\n",
        check = report.check,
        platform = report.platform,
        held = age(report.now_ms, since_ms),
        since = stamp(since_ms),
        cause = truncate(cause, MAX_CAUSE_CHARS),
        bound = age(SILENCE_BOUND_MS, 0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::checks::host_ended_compile_specimens::{
        COMPILE_ERROR_TAIL, DISK_FULL_TAIL, KILLED_RMCP_TAIL, MIRROR_WRITE_DENIED_TAIL,
    };

    /// A lane yields five minutes from the oldest landing no row covers, or
    /// thirty from its newest complete row, whichever comes first; with no
    /// row it stands at once. A burst of later landings moves neither clock.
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

    fn row(id: &str, commit: &str, ran_at_ms: i64, tests: &[(&str, TestOutcome)]) -> CadenceRow {
        CadenceRow {
            id: id.to_string(),
            reference: format!("cairn://p/cairn/check-observations/{id}"),
            commit: commit.to_string(),
            governing_revision: None,
            input_hash: "input".into(),
            cadence: "main".to_string(),
            platform: "linux".to_string(),
            executor_id: Some("bbs".to_string()),
            executor: Some("bbs".to_string()),
            ran_at_ms,
            verdict_passed: !tests
                .iter()
                .any(|(_, outcome)| matches!(outcome, TestOutcome::Failed(_))),
            exit_code: if tests
                .iter()
                .any(|(_, outcome)| matches!(outcome, TestOutcome::Failed(_)))
            {
                100
            } else {
                0
            },
            complete: true,
            selection: Some("full".to_string()),
            tests: tests
                .iter()
                .map(|(test, outcome)| (test.to_string(), outcome.clone()))
                .collect(),
            output_tail: String::new(),
            failure_kind: None,
            lane_started_at_ms: None,
            plan_audit: None,
        }
    }

    /// `row` carrying an evaluated audit with these findings, as `(id, status)`.
    /// A gating finding on an otherwise clean row exits as the runner would.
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

    /// `row` as recorded on another executor.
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

    const HOUR: i64 = 60 * 60 * 1000;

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

    /// An audit red on a tree whose tests all passed is a complete red, through
    /// every reader that would otherwise take "nonzero with no failing test" for
    /// a runner that failed outside any test or a host that ended the compile.
    #[test]
    fn a_gating_audit_on_a_green_tree_is_a_complete_red() {
        let mut gating = audited(all_passed("a", HOUR), &[(WIDE, "failed")]);
        gating.output_tail = KILLED_RMCP_TAIL.to_string();
        assert!(matches!(classify_row(gating), CadenceVerdict::Complete(_)));

        let stale = audited(all_passed("a", HOUR), &[(WIDE, "stale")]);
        assert!(matches!(classify_row(stale), CadenceVerdict::Complete(_)));

        // Allowlisted and report-only rows do not gate, so they explain no red.
        let mut quiet = audited(all_passed("a", HOUR), &[(WIDE, "allowlisted")]);
        quiet.verdict_passed = false;
        quiet.exit_code = 1;
        assert!(matches!(
            classify_row(quiet),
            CadenceVerdict::NoVerdict { .. }
        ));

        // The audit explains only its own exit: a run that died some other way
        // beside it is still a runner failure.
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

        // The same finding still red moved nothing: its bout counts it.
        let unmoved = audited(all_passed("b", HOUR + 1), &[(WIDE, "failed")]);
        assert!(!row_moved(LaneVerdict::PerTest, &unmoved, &comparison));
    }

    /// A row that judged nothing moved nothing: not green from a clean row's red,
    /// not red for what the next row finds. Each side is still news once, so the
    /// gap is never silent.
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

    fn tip(project_id: &str, commit: &str) -> Tip {
        Tip {
            project_id: project_id.into(),
            project_key: "cairn".into(),
            repo_path: "/tmp/repo".into(),
            default_branch: "main".into(),
            repository: PathBuf::from("/tmp/store"),
            commit: commit.into(),
            governing_revision: ConfigRevision::InTreeCommit(commit.into()),
            cache_capture: None,
        }
    }

    /// The arm resolving the tip: its branch and arming instant.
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
        // Three merges and a heartbeat while the first arm runs: no second
        // arm starts, and exactly one successor is owed.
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

    /// cairn/5270: every lane of a pass used to be joined, so the next pass
    /// (and the Linux row it would record) waited for the slowest lane, and a
    /// macOS lane parked for its whole four-hour placement bound would have
    /// held Linux for four hours. Each lane now holds only its own slot.
    #[test]
    fn a_busy_lane_never_delays_another_lanes_successor() {
        let (linux, macos) = (linux_lane(), macos_lane());
        let mut slots = CadenceSlots::default();
        assert!(slots.offer(&linux, &tip("p", "t1"), Trigger::Merge, 1));
        assert!(slots.offer(&macos, &tip("p", "t1"), Trigger::Merge, 1));
        // Two more tips while both run: each lane owes one successor, on the
        // newest tip, with the strongest reason.
        assert!(!slots.offer(&linux, &tip("p", "t2"), Trigger::Merge, 2));
        assert!(!slots.offer(&macos, &tip("p", "t2"), Trigger::Merge, 2));
        assert!(!slots.offer(&linux, &tip("p", "t3"), Trigger::Heartbeat, 3));
        assert!(!slots.offer(&macos, &tip("p", "t3"), Trigger::Heartbeat, 3));

        // Linux finishes while macOS is still parked, and starts its successor
        // at once.
        assert_eq!(
            slots.lane_finished("p", &linux, 4),
            Some((Reason::from(Trigger::Merge), tip("p", "t3")))
        );
        assert_eq!(slots.lane_finished("p", &linux, 5), None);
        // The next merge, macOS still parked: idle Linux starts, macOS folds.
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

        // macOS owes exactly one successor, on the newest tip.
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

    /// A lane's own re-arm (its settled debt) names only that lane, so the
    /// macOS lane's debt never re-runs the Linux lane. A merge folded into the
    /// same arm is what widens it to every lane.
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

    /// A settled debt outranks the routine re-arms, so a pass queued behind it
    /// is not reported as a heartbeat, and yields only to a merge.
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

    /// The backstop's independent coverage survives coalescing with any
    /// ordinary reason, in either arrival order and at both the arm and the
    /// lane stage, and the coalesced pass still reports as the ordinary one.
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
                // The successor still reads only main's own runs.
                let context = successor.context(owed);
                assert_eq!(context.trigger, ordinary);
                let filter = coverage_filter(&context, RowFilter::default());
                assert!(!filter.include_promoted && filter.main_armed_only);
            }
        }
        // A scan that finds a Workspace publication keeps what the backstop owes.
        assert_eq!(
            backstop.join(Trigger::ConfigChanged.into()),
            Reason {
                trigger: Trigger::ConfigChanged,
                independent: true
            }
        );
        // Ordinary precedence is unchanged, and owes nothing independent.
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
        assert!(filter.include_promoted && !filter.main_armed_only);
    }

    /// A Workspace tip a lane already holds is not offered twice, unless the
    /// offer owes independent coverage the held evaluation does not.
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

        // A heartbeat and the backstop on a queued tip, in either order: the
        // successor reports as the heartbeat and owes independent coverage.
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

    /// One debt, one waiter, however many passes it refuses.
    #[test]
    fn a_blocked_question_gets_exactly_one_waiter() {
        let key = cairn_fleet::purpose::PurposeKey::main_cadence("p", "rust-tests", "linux");
        let mut slots = CadenceSlots::default();
        assert!(slots.watch_debt(&key));
        assert!(!slots.watch_debt(&key));
        slots.debt_settled(&key);
        assert!(slots.watch_debt(&key), "a later debt gets its own waiter");
    }

    /// The waiter wakes when the question's last debt settles, and not before.
    #[tokio::test]
    async fn the_debt_waiter_wakes_only_when_the_question_owes_nothing() {
        let fleet = crate::fleet::Fleet::default();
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
        fleet.finish_purpose_for_test(&old);
        tokio::time::timeout(Duration::from_secs(5), cleared)
            .await
            .expect("settlement wakes the waiter")
            .unwrap();
    }

    /// Performance's specimen: project `rs` logged "the checks contract at
    /// <sha> could not be read" about every 30 minutes on an unchanged tip,
    /// 48 lines on 10-21. Its config declares MCP servers and references and
    /// no checks, which is no lanes, not a failure.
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
        let no_config =
            || async { Err::<CommitChecksContract, _>(CommitChecksContractError::Missing) };
        assert_eq!(
            tip_lanes(&slots, "rs", "tip-1", no_checks).await,
            Ok(Vec::new())
        );
        assert_eq!(
            tip_lanes(&slots, "rs", "tip-1", no_config).await,
            Ok(Vec::new())
        );
    }

    /// A project whose checkout declares no cadence lane and has no store never
    /// opens one, and a store it does have that cannot resolve is not a failure.
    #[tokio::test]
    async fn a_checkout_with_no_cadence_lane_is_nothing_to_attest() {
        let checkout = tempfile::tempdir().unwrap();
        let missing_store = checkout.path().join("jj-stores/absent");
        let declares = checkout_declares_lanes(
            &crate::config::project_source::ProjectConfigSource::InTree {
                checkout: checkout.path(),
            },
            &LaneScope::All,
        );
        assert!(!declares, "no config declares no lane");
        assert!(nothing_to_attest(declares, &missing_store));
        assert!(
            !nothing_to_attest(true, &missing_store),
            "a declared lane is owed the failure"
        );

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

    /// Testing's specimen (cairn/5441): the 15:48 rebuild cancelled the pass on
    /// 5027f547 while merges had moved main to 7e1b2a9a, and after boot nothing
    /// was armed. A pass binds no tip and resolves main only when it starts, so
    /// the boot pass attests wherever main moved to. What must hold is that the
    /// restart leaves exactly one armed pass, citing the cancelled one, however
    /// many arms the boot, its catch-up, and the merges around them make.
    #[tokio::test]
    async fn a_pass_the_restart_cancelled_is_rearmed_exactly_once_at_boot_and_cited() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("cadence.db"))
            .await
            .unwrap();
        let lane = linux_lane();

        // Before the restart: a pass on the old tip, a merge queued behind it,
        // and the stop ending its lane.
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
            executor_id: Some(crate::fleet::COLOCATED_EXECUTOR_ID.into()),
            cancelled_by: None,
        };
        record_interruption(&db, "p", &cancelled).await.unwrap();
        // The process ends, and its slots, queued successor included, with it.
        drop(before);

        // Boot: a fresh process reads back what the restart cancelled, and arms.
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
        // The catch-up's re-arm and a merge seen during the boot pass are one
        // queued successor, not more passes.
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

        // The lane's report on the moved tip cites the cancelled pass, once.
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
            assert!(slots.adopt(&claim, 0, 3 * HOUR));
            assert!(
                slots.adopt(&claim, 0, 3 * HOUR),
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
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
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
            &orch,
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
                &orch,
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
        // Another lane's source, in flight as this report is composed, is not
        // a backlog the report should name.
        db.execute(
            "INSERT INTO main_incident_sources(project_id,event_key,check_name,platform,created_at)
             VALUES('p','attempt:other-lane','frontend-tests','linux',?1)",
            cairn_db::turso::params![now_ms() / 1000],
        )
        .await
        .unwrap();
        try_report_lane(
            &orch,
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
        // A genuine Quiet decision is successful and attempts no second write.
        db.execute_script(
            "CREATE TRIGGER reject_duplicate_delivery BEFORE INSERT ON messages
             WHEN NEW.sender_name='main cadence'
             BEGIN SELECT RAISE(FAIL,'quiet must not send'); END;",
        )
        .await
        .unwrap();
        try_report_lane(
            &orch,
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
        let purpose =
            cairn_fleet::purpose::PurposeKey::main_cadence("p", &lane.check, &lane.platform)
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
        assert!(slots.adopt(&claim, indices[0], 3 * HOUR));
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
        assert!(slots.adopt(&claim, 1, 3 * HOUR));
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
        use crate::runs::batches::adopted::{adopt, Adoption};
        use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage};

        let root = tempfile::tempdir().unwrap();
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("cadence-preload-failure").await);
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
        // Fail the real preload query, then recover before cadence's read.
        db.execute_script(
            "ALTER TABLE check_lane_adoptions RENAME TO unavailable_check_lane_adoptions;",
        )
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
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
            // The serial dispatcher can decide another identity immediately.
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
            // A resend of the still-open claim must also yield without ACK.
            assert_eq!(adopt(&orch, result.clone()).await, Adoption::Undecided);
        } else {
            let mut boot = cairn_common::task::spawn({
                let orch = orch.clone();
                async move { adopt_at_boot(&orch).await }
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
            // The later boot read must not re-adopt or recreate the repair.
            adopt_at_boot(&orch).await;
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
        use crate::execution::checks::CheckAdoptionRecordingPlan;
        use crate::execution::selection::{CheckPlan, CheckScope};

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
            name: "rust-tests".into(),
            applies: true,
            command: "echo passed".into(),
            scope: CheckScope::Full,
            resource_class: crate::config::project_settings::CheckResourceClass::Shared,
            verdict_environment_names: vec![],
            verdict_executor_ids: None,
            config_error: None,
            verdict_platforms: vec!["linux".into()],
            reuse_refusal: None,
            verdict_runtime: vec![],
            memory_class: Default::default(),
        };
        let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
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
            &crate::execution::checks::CheckProducer::new(
                crate::execution::checks::CheckConsumer::MainCadence,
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
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.fleet.await_restart_adoptions_loaded().await;
        let key = (claim.request_id.clone(), claim.attempt_id.clone());
        let mut frames = orch
            .fleet
            .attach_unreported_machine_for_test(&claim.executor_id);
        let lane = linux_lane();
        if !before_boot_scan {
            assert!(orch.main_cadence.lock().unwrap().adopt(&claim, 0, 3 * HOUR));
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
            adopt_at_boot(&orch).await;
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
            // The batch driver's error edge must recover an already-lost claim
            // into memory, without rewriting authoritative fleet evidence/release.
            db.execute_script(
                "CREATE TRIGGER reject_repeated_loss BEFORE UPDATE ON check_lane_adoptions
                 BEGIN SELECT RAISE(ABORT,'already-lost claims must not be rewritten'); END;",
            )
            .await
            .unwrap();
            try_lose_adoption(&orch, &claim, std::slice::from_ref(&lane.check), &error)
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
        acknowledge_interruption(&db, "p", &citation, true).await;
        assert!(
            take_interruptions(&db).await.unwrap().is_empty(),
            "a subsequent boot must not discover a stale repair and phantom rearm"
        );
        adopt_at_boot(&orch).await;
        assert!(take_interruptions(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cadence_adoption_loss_is_durable_and_cited_only_once() {
        let root = tempfile::tempdir().unwrap();
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("cadence-adoption-loss").await);
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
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
        assert!(orch.main_cadence.lock().unwrap().adopt(&claim, 0, 3 * HOUR));
        let lane = linux_lane();
        assert!(!orch.main_cadence.lock().unwrap().offer(
            &lane,
            &tip("p", "next"),
            Trigger::Startup,
            4 * HOUR
        ));
        let cause =
            "fedora's first report generation 9 omitted remote-request and resent no result";
        lose_adoption(&orch, &claim, std::slice::from_ref(&lane.check), cause).await;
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
        acknowledge_interruption(&db, "p", &interrupted, true).await;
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

    /// An operator's cancel or a newer pass superseding the lane is Cairn's own
    /// act and judges nothing; the runner's stop, and a cancel with no cause on
    /// record, stay deaths for the restart rule to judge.
    #[test]
    fn an_intentional_cancel_is_withdrawn_never_a_death_or_a_restart() {
        use crate::execution::checks::ManualCheckNoVerdict;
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

    /// A withdrawal neither ends the non-verdict standing on its lane nor
    /// replaces it, so the same death after it is still the one standing.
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

    /// An orchestrator over a cadence database whose `testing` thread the
    /// lanes notify.
    async fn reporting_orch(root: &tempfile::TempDir) -> (Arc<LocalDb>, Orchestrator) {
        let db = Arc::new(cadence_db(root).await);
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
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

    async fn count_rows(db: &LocalDb, sql: &str) -> i64 {
        db.query_all(sql, (), |row| row.i64(0)).await.unwrap()[0]
    }

    /// A withdrawn boot re-arm is not the pass the re-arm owes: its batched
    /// row is quiet, and the restart citation stays held for the next report.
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
            &orch,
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

    /// The other side of the boundary: a restart's cancel still records its
    /// interruption, and row-less infrastructure, capacity and suppressed
    /// deaths still capture an incident source and file.
    #[tokio::test]
    async fn restart_cancels_and_genuine_deaths_still_report_as_before() {
        let root = tempfile::tempdir().unwrap();
        let (db, orch) = reporting_orch(&root).await;
        let lane = linux_lane();
        let report = |verdict: CadenceVerdict, attempted: Attempted| {
            let (orch, db, lane) = (orch.clone(), db.clone(), lane.clone());
            async move {
                try_report_lane(
                    &orch,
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

    /// An operator's cancel outside any shutdown files no incident source,
    /// posts nothing, counts toward no restart streak, and leaves the lane
    /// unobserved on the overview.
    #[tokio::test]
    async fn an_operator_cancel_files_nothing_and_wakes_no_one() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(cadence_db(&root).await);
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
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
            &orch,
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

    /// Lanes report on their own slots after the arm has ended, so a citation
    /// is dropped when the tip no longer declares its lane, not when an arm
    /// ends: a citation for a lane still running must survive the arm.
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
                    check: "rust-tests".into(),
                    platform: "linux".into(),
                    notify: "testing".into(),
                    verdict: LaneVerdict::PerTest,
                },
                CadenceLane {
                    check: "rust-tests".into(),
                    platform: "macos".into(),
                    notify: "testing".into(),
                    verdict: LaneVerdict::PerTest,
                },
            ]
        );
    }

    /// The repository's own lanes are judged as their whole-suite commands
    /// warrant. `bun run test:frontend` names no runner, so frontend-tests is a
    /// per-test lane only because the parser knows the script; read as an exit
    /// lane it would compare no tests. And its whole-suite command must be the
    /// whole suite: the scoped form finds no changed files on main's tip and
    /// records an empty selection, which never qualifies as main's row.
    #[test]
    fn the_repository_lanes_are_judged_by_their_whole_suite_commands() {
        let config = include_str!("../../../../../.cairn/config.yaml");
        let (settings, _) = crate::config::project_settings::parse_project_settings(config)
            .expect("repository project config must parse");
        let contract = crate::config::project_settings::checks_contract_from(settings)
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

    /// Specimen cairn/5859 (799ab564, bgsrv-mac): three tests in
    /// `mcp_run_execution` failed together when their own colocated executor
    /// fixture never came up. Two asserted on a batch reply carrying the
    /// fleet's refusal; the third failed its own assertion while they waited.
    /// In one module that is the file hanging on its own fixture and stays
    /// three reds; the same refusals in two modules are one window.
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

    /// The grouper reads the refusal in the fleet's own words. When the fleet
    /// rewords it, the new spelling joins [`BOUND_ENDINGS`] beside the old one,
    /// which stored rows still carry.
    #[test]
    fn the_fleets_no_colocated_executor_refusal_is_a_bound_ending() {
        assert_eq!(
            bound_ending(cairn_fleet::placement_dispatch::NO_COLOCATED_EXECUTOR),
            Some(BoundEnding::Refused)
        );
        assert_eq!(
            bound_ending(
                &cairn_fleet::placement_dispatch::NO_COLOCATED_EXECUTOR.to_ascii_uppercase()
            ),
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

    /// Specimen 03d65964: bbs's no-verdict wake listed five merges as
    /// uncovered that fedora's complete row e0f326a1 had covered 17 minutes
    /// earlier.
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

    /// One observation to store; [`insert_observation`] fills the usual shape.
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

    /// A complete whole-suite row on commit `c-{id}`.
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
        // A failing exit with no failing test is not a verdict, so a row's
        // verdict follows its tests; a row with no tests is a compile failure.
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

    async fn cadence_db(temp: &tempfile::TempDir) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(temp.path().join("cadence.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        db
    }

    fn linux_lane() -> CadenceLane {
        CadenceLane {
            check: "rust-tests".into(),
            platform: "linux".into(),
            notify: "testing".into(),
            verdict: LaneVerdict::PerTest,
        }
    }

    fn typecheck_lane() -> CadenceLane {
        CadenceLane {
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
        // No first-parent chain is known here, so only cadence rows qualify.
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

        // Interleaved hosts, plus rows the lookup must never pick: a complete
        // flag with no tests (a compile failure), and a manual run that no
        // chain places on main.
        insert_observation(&db, "b1", "bbs", 1, "main", &[("a", "failed")]).await;
        insert_observation(&db, "f1", "fedora", 2, "main", &[("a", "passed")]).await;
        insert_observation(&db, "b2", "bbs", 3, "main", &[("a", "failed")]).await;
        insert_observation(&db, "fz", "fedora", 4, "main", &[]).await;
        insert_observation(&db, "fm", "fedora", 5, "manual", &[("a", "passed")]).await;

        // bbs's newest is diffed against bbs's previous; fedora's f1 ran in
        // between, so it is the window's neighbour.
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

        // fedora's next row skips the newer bbs row and the unusable fedora
        // rows, and keeps b2 as the neighbour.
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

        // Consecutive rows on one host: no neighbour, the pre-existing shape.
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

        // A host with no history falls back to the platform's newest row.
        insert_observation(&db, "n1", "nuc", 8, "main", &[("a", "passed")]).await;
        match comparison(Some(load("n1").await)).await {
            Comparison::OtherExecutor { previous } => assert_eq!(previous.id, "f3"),
            other => panic!("expected a cross-host fallback, got {other:?}"),
        }

        // A death names no executor: the platform's newest on any executor.
        match comparison(None).await {
            Comparison::AnyExecutor { previous } => assert_eq!(previous.id, "n1"),
            other => panic!("expected the platform's newest, got {other:?}"),
        }

        // Another host's row on f3's own commit is its peer; a second row on
        // that commit from f3's own host is not.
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

    /// cairn/5431: a hand-armed whole-suite row on main observed main's tree,
    /// so it covers the merges up to it and is a nearer comparison than an
    /// older cadence row. Narrowed selections, failed runs, rows off main's
    /// first-parent chain, and a longer run that finished later on an older
    /// tree never take its place.
    #[tokio::test]
    async fn a_whole_suite_row_of_any_cadence_on_main_covers_and_compares() {
        let temp = tempfile::tempdir().unwrap();
        let db = cadence_db(&temp).await;
        let lane = linux_lane();
        let names = |executor: &str| executor.to_string();
        // Main's first-parent chain, tip first.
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
            // The cadence's last row, on A.
            shaped("cad-a", "fedora", 1, "main", "a", "full", None),
            // `cairn check run rust-tests --branch main` on B.
            shaped("man-b", "bbs", 2, "manual", "b", "full", None),
            // Nearer the tip than B, but none of them observed the suite.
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
            // A whole-suite row on an agent branch never observed main.
            shaped("side", "bbs", 7, "review", "side", "full", None),
            // A long run armed on an older tip, finishing after B's.
            shaped("man-q", "bbs", 8, "manual", "q", "full", None),
        ] {
            store(&db, row).await;
        }

        // The cadence dies on the tip: B's manual row is the newest tree any
        // complete whole-suite row observed, so the uncovered list starts at B.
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

        // Without the chain nothing places a manual row on main: the
        // cadence's own row is all that qualifies.
        match comparison(None, false).await {
            Comparison::AnyExecutor { previous } => assert_eq!(previous.id, "cad-a"),
            other => panic!("expected the cadence's own row, got {other:?}"),
        }

        // A cadence row on the tip compares with its own host's nearest row
        // of any cadence, and the other host's nearer row is the neighbour
        // and the coverage.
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

    /// A test's rate on main is read over the newest ten whole-suite rows on
    /// the base's chain: a red row after the base, a narrowed selection, and a
    /// row older than the window are not counted.
    #[tokio::test]
    async fn a_tests_rate_on_main_reads_the_newest_rows_at_or_before_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = cadence_db(&temp).await;
        // c0 is the newest commit at or before the base, c11 the oldest.
        let commits: Vec<String> = (0..12).map(|depth| format!("c{depth}")).collect();
        let red: &[(&str, &str)] = &[("a", "failed"), ("z", "passed")];
        let green: &[(&str, &str)] = &[("a", "passed"), ("z", "passed")];
        for (depth, commit) in commits.iter().enumerate() {
            let id = format!("row-{depth}");
            // Red at c1, c4 and c7 inside the window; c10 and c11 are outside it.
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
        for (id, commit, selection) in [("after-base", "tip", "full"), ("narrow", "c2", "filtered")]
        {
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
            &chain,
            &["a".to_string(), "never-ran".to_string()],
        )
        .await
        .unwrap();

        assert_eq!(rates.get("a"), Some(&TestRate { red: 3, ran: 10 }));
        assert_eq!(rates.get("never-ran"), None);
    }

    /// cairn/7717: the lane's history of plain-pass rows folds into pass sets,
    /// and no reader of its rows answers differently for it: each row's tests
    /// and counts (all `row_diff` reads), main's rate on the base's chain, and
    /// corroboration's sightings. The fixture carries a pass, a failure, a
    /// skip, a flaky pass, a test born at the tip, and another host's row on
    /// the tip's commit.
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
                rates_on_chain(db, "p", "rust-tests", "linux", &chain, &tests)
                    .await
                    .unwrap()
                    .into_iter()
                    .collect();
            rates.sort_by(|a, b| a.0.cmp(&b.0));
            let first = load_row(db, "cairn", "r1", &names).await.unwrap();
            let held = ["a", "b", "c", "d", "f"];
            let mut sightings: Vec<(String, Vec<corroboration::Sighting>)> =
                corroboration::sightings(
                    db,
                    "p",
                    "cairn",
                    "rust-tests",
                    "linux",
                    &first,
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
                // A row as the writer stored every test before cairn/7717.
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

    /// A typecheck's row, as the store records one: no per-test rows, the
    /// result complete, the tsc parser's `unknown` selection.
    fn tsc_row(id: &str, commit: &str, ran_at_ms: i64, exit_code: i64) -> CadenceRow {
        let mut row = row(id, commit, ran_at_ms, &[]);
        row.exit_code = exit_code;
        row.verdict_passed = exit_code == 0;
        row.selection = Some("unknown".to_string());
        row
    }

    fn exit_report(verdict: &CadenceVerdict, comparison: &Comparison, bracket: &Bracket) -> String {
        render_report(&CadenceReport {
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

    /// cairn/5555: a typecheck reports no test, so judged as a test runner its
    /// every row was no verdict. Its exit is its verdict; a test runner's
    /// zero-test row is still not one.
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

        // cairn/7725: a lane that died at spawn when the runner restarted is
        // stored complete and failed at exit -1, classified `infrastructure`.
        // On either lane kind it is a death, never a red or a no-verdict.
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

    /// The specimen: a merge that breaks `tsc --noEmit` after a green row
    /// posts the red, the error it printed, and the merge that broke it.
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

    fn compile_row(id: &str, tail: &str) -> CadenceRow {
        let mut row = row(id, "cccccccccccccccccccc", HOUR, &[]);
        row.exit_code = 101;
        row.verdict_passed = false;
        row.output_tail = tail.to_string();
        row
    }

    /// Specimen a08e20f0: on a tree that compiled on the same host fifteen
    /// minutes earlier, a rust-tests row's compiler process was killed by
    /// SIGTERM. It is a death that names the signal and the crate and still
    /// cites its row and tail, never a testing-side "did not compile", and a
    /// compile error about the code stays the testing side's no-verdict.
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

        // An exit lane compiling the same tree (macos-compile) is not red.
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

    /// Specimen 6ebdcedb: a compile that failed because the host's disk was
    /// full is the host's death, though rustc counts the OS error as its one
    /// "previous error" and warnings beside it point at the source.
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

        let io =
            DISK_FULL_TAIL.replace("No space left on device", "Input/output error (os error 5)");
        assert!(matches!(
            classify_row(compile_row("io", &io)),
            CadenceVerdict::Death { cause, .. } if cause.contains("(Input/output error)")
        ));
    }

    /// cairn/6279: a compile whose output writes the operating system refused
    /// (the external-host mirror's dep-info, outside any build slot) is a death
    /// naming the refusal through the store's predicate, and a compile error
    /// beside it stays the tree's.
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

    /// cairn/5873: tm/230's lane, dead at cargo's fetch of a private git
    /// dependency on a machine with no credential, is reported as a death
    /// naming the repository, and a genuinely missing revision is not.
    #[test]
    fn a_dependency_fetch_without_a_credential_is_a_death_that_names_the_repository() {
        use crate::execution::checks::git_credential_fetch_specimens::{wrapped, TM_230_TAIL};
        let verdict = classify_row(compile_row("fetch", TM_230_TAIL));
        let CadenceVerdict::Death {
            row: Some(_),
            cause,
        } = &verdict
        else {
            panic!("a credential-less fetch is a death that keeps its row: {verdict:?}");
        };
        assert!(
            cause.starts_with(
                "infrastructure: fetching git dependency `https://github.com/bleugreen/tm-cards` failed for want of a credential for github.com"
            ),
            "{cause}"
        );
        assert!(!matches!(
            classify_row(compile_row("pin", &wrapped(""))),
            CadenceVerdict::Death { .. }
        ));
    }

    #[test]
    fn an_exit_lane_row_moved_unless_a_green_follows_a_green() {
        let green = || tsc_row("g", "c", HOUR, 0);
        let red = || tsc_row("r", "c", HOUR, 2);
        let exit = |row: &CadenceRow, comparison: &Comparison| {
            row_moved(LaneVerdict::Exit, row, comparison)
        };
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

    /// cairn/5515: four wakes for one standing hold whose only change was the
    /// `retired Nm ago` counter and, once, the tip.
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

    /// cairn/5515: four suppressions re-announced verbatim when main's lanes
    /// were re-resolved, and a refusal re-delivered with only its staleness
    /// counters advanced.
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

    /// cairn/5515: eight skip-census rows in fifty minutes, each `0 newly red,
    /// 0 newly green · still red: 0`.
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

    /// cairn/8447: 954 of 1,590 cadence notices in four days were a green
    /// after a green that woke its thread only for ending an hour's silence.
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
        // A rename is a removal and a first-observed green, and the removal
        // is the move: the new name alone says only that a test is new.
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

    /// Acceptance (cairn/8476): a merge that supersedes the tip mid-bout rolls
    /// the bout into the newer tip. Each busy lane queues the newer tip and
    /// stays armed, so the thread is told once, after the last lane settles,
    /// with both tips' merges.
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
        // The next merge lands while both lanes still run t1.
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

    /// An exit lane's comparison rows are its own check's whole-command rows:
    /// the cadence's and manual runs. A review row may have run a narrowed
    /// command, a row that selected nothing measured nothing, and another
    /// check's rows are another question.
    #[tokio::test]
    async fn an_exit_lane_compares_with_whole_command_rows_of_its_own_check() {
        let temp = tempfile::tempdir().unwrap();
        let db = cadence_db(&temp).await;
        let names = |executor: &str| executor.to_string();
        let insert = |id: &str, check: &str, ran_at: i64, cadence: &str, selection: &str| {
            let reusable = i64::from(id == "main-green");
            let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION;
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

        // Main's first-parent chain, tip first: the review and empty rows sit
        // nearest the tip, and neither may stand in.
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

        // This review execution also served a cadence waiter, whose durable
        // acceptance proves it answered the whole-command question.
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

        // Without the chain only the cadence's own rows can be placed on main.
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

        // Accepting only the partial row still cannot promote a selected slice
        // into a whole-command observation. All rows stay immutable.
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

        // None of these rows is a full per-test selection.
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

    /// cairn/6244: a lookup that fails is unknown history. It never reads as a
    /// lane with no history, never invents movement, a merge list or host
    /// attribution, and never erases a predecessor another lookup established.
    #[test]
    fn a_failed_lookup_is_unknown_history_never_absent_history() {
        let broken =
            || Err::<Option<CadenceRow>, _>("database is locked\nat statement SELECT".to_string());
        let previous = on("sp2", all_passed("prev", HOUR));
        let elsewhere = on("sp1", all_passed("sp1", HOUR + 500));
        let current = on("sp2", all_passed("cur", HOUR + 1_000));
        let complete = CadenceVerdict::Complete(current.clone());

        // The optional peer lookup fails after this host's previous row was
        // found: that row is still the comparison.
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

        // The neighbour lookup fails: the same-host diff stands, but how far
        // another host covers main is unknown, so no merge is listed uncovered.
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

        // This host's own lookup fails: no comparison and the verdict as
        // measured, with the platform's newest cited as evidence of history.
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

        // No row on this host, and the platform lookup fails: unknown, not a
        // cross-host comparison and not a baseline.
        let compared = resolve_comparison(Some("sp2"), Ok(None), broken(), Ok(None), None);
        assert!(
            matches!(&compared, Comparison::Unavailable { known: None, .. }),
            "{compared:?}"
        );

        // Controls: lookups that succeed and find nothing are a baseline, and a
        // prior complete row on another host is a cross-host comparison.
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

    /// cairn/6244: a candidate that cannot be read fails the lookups that reach
    /// it, and the comparison keeps what the other lookups found.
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
        // A test id stored as a blob: the row is listed, then cannot be loaded.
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

        // The other host's row cannot be read: the platform's newest and the
        // same-commit peer lookups fail, and this host's previous row stands.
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

        // This host's previous row cannot be read either: unknown history.
        db.execute_script(unreadable("prev")).await.unwrap();
        let compared = compare().await;
        assert!(
            matches!(&compared, Comparison::Unavailable { known: None, cause } if cause.contains("candidate prev could not be read")),
            "{compared:?}"
        );
    }

    /// cairn/6244, the 2026-11-05 skip-census specimen: the 64 newest
    /// whole-suite rows before sp2's cadence row were all agent-branch write
    /// rows off main's chain, and main's own rows (sp1 three landings back, bbs
    /// seven, sp1 twelve) sat just behind them. Read by recency, every lookup
    /// found nothing and the report said no earlier row existed. Read by tree,
    /// they answer.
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
            async move {
                comparison_for(db, "p", "cairn", lane, Some(&current), Some(chain), &names).await
            }
        };

        // Control: lookups that succeed over an empty history are a baseline.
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
        // More write rows than one read returns, every one newer than main's
        // rows and on an agent branch.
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

        // Control: a host with no row of its own compares across hosts with
        // the nearest tree's prior complete main row.
        match compare(tip_row("sp3")).await {
            Comparison::OtherExecutor { previous } => assert_eq!(previous.id, "f26"),
            other => panic!("expected a cross-host comparison, got {other:?}"),
        }
    }

    /// A read that came back full with no complete row among it left what lies
    /// behind it unread: unknown, not absent.
    #[tokio::test]
    async fn a_full_window_without_a_complete_row_is_not_absence() {
        let temp = tempfile::tempdir().unwrap();
        let db = cadence_db(&temp).await;
        let lane = linux_lane();
        let names = |executor: &str| executor.to_string();
        insert_observation(&db, "good", "bbs", 1, "main", &[("a", "passed")]).await;
        // Complete-flagged rows with no tests: compile failures, never verdicts.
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

    /// Every lane arms at once on a main advance. Each lane's candidate lookup
    /// waits for the read gate, so no more than its permits read at once.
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

    /// Each candidate read seeks its lane by index, newest first: none reads
    /// the project's every row through its number index, and none sorts.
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
                        query.sql("cadence = 'main'"),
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

    /// A typecheck lane is in flight for a minute or two, so the overview
    /// would list it beside rust-tests only by remembering what it reported.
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

    /// cairn/6969 item 2, pinned rather than changed. A pass binds no tip, so
    /// the boot pass after a restart attests wherever the store's default head
    /// is now, whatever commit the cancelled pass had: testing read 747e49da
    /// as a stale re-arm, and it was main's tip when that boot armed. A pass
    /// over an older tip still in flight when main moves keeps its slot, and
    /// the newer tip waits as its one queued successor (cairn/6497 comment #1,
    /// case 1).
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

        // An older pass in flight when main moves keeps its slot.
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

    /// A macOS rust-tests pass on the colocated executor that a stop cancelled.
    fn restart_cancel(commit: &str, stopped_at_unix_ms: i64) -> Interruption {
        Interruption {
            check: "rust-tests".into(),
            platform: "macos".into(),
            commit: commit.into(),
            stopped_at_unix_ms,
            executor_id: Some(crate::fleet::COLOCATED_EXECUTOR_ID.into()),
            cancelled_by: None,
        }
    }

    /// An orchestrator over a cadence database whose `testing` thread takes
    /// the lanes' messages.
    async fn notifying_orchestrator(root: &tempfile::TempDir) -> (Orchestrator, Arc<LocalDb>) {
        let db = Arc::new(cadence_db(root).await);
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('testing','p','testing','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('thread-job','testing','p','thread','thread','idle',1,1);",
        )
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new()
                    .with_process(
                        cairn_core_base::services::testing::RecordingProcessSpawner::new(),
                    )
                    .build(),
            ),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        (orch, db)
    }

    #[tokio::test]
    async fn a_deferred_lane_is_silent_releases_its_slot_and_keeps_covered_filing() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = notifying_orchestrator(&root).await;
        orch.fleet
            .declare_enrolled_remote("win", "win", "windows", "x86_64");
        let mut config = cairn_config::fleet::FleetConfig::default();
        let principal = cairn_common::identity::PrincipalRef::Human {
            issuer: "test".into(),
            subject: "operator".into(),
            organization: None,
        };
        config
            .drains
            .impose_operator("win", &principal, "maintenance", &[], 1)
            .unwrap();
        orch.fleet.publish_drain_projection(&config);
        let lane = CadenceLane {
            platform: "windows".into(),
            ..linux_lane()
        };
        let mut tip = tip("p", "tip");
        tip.repository = root.path().join("absent-repo");
        let context = tip.context(Trigger::Startup);
        assert!(orch
            .main_cadence
            .lock()
            .unwrap()
            .offer(&lane, &tip, Trigger::Startup, 1));
        run_resolved_lane(
            &orch,
            db.clone(),
            &context,
            &lane,
            Ok(CheckContractSnapshot::for_cadence_test(&orch, "windows")),
        )
        .await;
        assert!(
            last_outcomes(&orch, "p").is_empty(),
            "deferral produced no report"
        );
        for table in [
            "check_result_observations",
            "check_result_cache",
            "main_incident_sources",
            "main_incidents",
            "messages",
            "attention_pushes",
        ] {
            assert_eq!(
                db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
                    .await
                    .unwrap(),
                0,
                "deferral wrote {table}"
            );
        }
        // This is start_lane's unconditional completion edge, not a verdict edge.
        assert!(orch
            .main_cadence
            .lock()
            .unwrap()
            .lane_finished("p", &lane, 2)
            .is_none());
        assert!(orch.main_cadence.lock().unwrap().in_flight("p").is_none());
        orch.fleet
            .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
        assert!(orch
            .main_cadence
            .lock()
            .unwrap()
            .offer(&lane, &tip, Trigger::Heartbeat, 3));
        orch.main_cadence
            .lock()
            .unwrap()
            .lane_finished("p", &lane, 4);

        // A recorded red still owes filing even if its machine is now drained.
        orch.fleet.publish_drain_projection(&config);
        db.execute_script(
            "INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
              duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,public_handle,selection)
             VALUES('covered','p','tip','t','rust-tests','inputs','env',
                    100,'failed',1,0,1,1,1000,5,'main:p','main','','win','windows','h-covered','full');
             INSERT INTO check_test_results(observation_id,test_id,status,failure_excerpt)
             VALUES('covered','test','failed','boom');",
        )
        .await
        .unwrap();
        run_resolved_lane(
            &orch,
            db.clone(),
            &context,
            &lane,
            Ok(CheckContractSnapshot::for_cadence_test(&orch, "windows")),
        )
        .await;
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM issues", (), |r| r.i64(0))
                .await
                .unwrap(),
            1,
            "coverage must retry incident filing before checking current capacity"
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM check_result_observations", (), |r| r
                .i64(0))
                .await
                .unwrap(),
            1,
            "coverage never submits another run"
        );

        // Missing capacity is not an operator decision and must remain visible.
        let missing_root = tempfile::tempdir().unwrap();
        let (missing_orch, missing_db) = notifying_orchestrator(&missing_root).await;
        run_resolved_lane(
            &missing_orch,
            missing_db.clone(),
            &context,
            &lane,
            Ok(CheckContractSnapshot::for_cadence_test(
                &missing_orch,
                "windows",
            )),
        )
        .await;
        let outcomes = last_outcomes(&missing_orch, "p");
        assert_eq!(outcomes.len(), 1, "missing capacity must report");
        assert_eq!(outcomes[0].summary, "did not complete (death)");
        assert_eq!(
            missing_db
                .query_one("SELECT COUNT(*) FROM main_incidents", (), |r| r.i64(0))
                .await
                .unwrap(),
            1,
            "missing capacity must file its lane incident"
        );
    }

    /// A green whole-suite row of `cadence` for the Windows `rust-tests`
    /// lane, under the cadence test contract's key, observed on `commit`.
    async fn keyed_row(db: &LocalDb, id: &str, commit: &str, cadence: &str, selection: &str) {
        let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION;
        db.execute_script(format!(
            "INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms, job_id,
                cadence, output_tail, executor_id, verdict_platform, public_handle,
                selection, deferred_count, verdict_environment_hash, config_source,
                defined_by_commit_sha)
             VALUES('{id}','p','{commit}','tree','rust-tests','inputs','env',0,'passed',1,1,
                    1,{schema},10,5,'main:p','{cadence}','','win','windows','h-{id}',
                    '{selection}',0,'venv','in_tree','{commit}');
             INSERT INTO check_test_results (observation_id, test_id, status)
               VALUES('{id}','a','passed');"
        ))
        .await
        .unwrap();
    }

    /// How a landing reached main, as the tests below seed it.
    #[derive(Clone, Copy, Debug)]
    enum Landing {
        /// A merge-queue batch on another commit, promoted onto the tip.
        Promoted,
        /// A fast-forward: the batch row itself sits on main's chain.
        PromotedFastForward,
        /// A filtered batch run, recorded only as a receipt for the tip.
        FilteredReceipt,
        /// A run the main cadence armed on the tip.
        MainRun,
        /// Runs another producer recorded on the tip with the lane's key.
        Review,
        Manual,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Decision {
        Covered(String),
        Deferred,
        Ran,
    }

    async fn seed(db: &LocalDb, landing: Landing) {
        use cairn_db::storage::check_promotions::{
            record, LedgerKind, LedgerWrite, StoredRevision,
        };
        let ledger = |source: &str| LedgerWrite {
            project_id: "p".into(),
            landed_commit_sha: "tip".into(),
            check_name: "rust-tests".into(),
            verdict_platform: "windows".into(),
            source_observation_id: source.into(),
            tree_hash: "tree".into(),
            input_hash: "inputs".into(),
            environment_fingerprint: "env".into(),
            verdict_environment_hash: "venv".into(),
            result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
                as i64,
            landed_revision: StoredRevision {
                source: "in_tree".into(),
                defined_by_commit_sha: Some("tip".into()),
                config_project_id: None,
                config_store_sha: None,
            },
            base_commit_sha: "base".into(),
            publication_id: "pub".into(),
            promoted_at: 20,
        };
        let queue = promotion::MERGE_QUEUE_CADENCE;
        match landing {
            Landing::Promoted | Landing::PromotedFastForward => {
                let batch = match landing {
                    Landing::Promoted => "batch",
                    _ => "tip",
                };
                keyed_row(db, "mq", batch, queue, "full").await;
                record(db, LedgerKind::Promotion, ledger("mq"))
                    .await
                    .unwrap();
            }
            Landing::FilteredReceipt => {
                keyed_row(db, "scoped", "batch", queue, "filtered").await;
                record(db, LedgerKind::FilteredReceipt, ledger("scoped"))
                    .await
                    .unwrap();
            }
            Landing::MainRun => keyed_row(db, "main-run", "tip", "main", "full").await,
            Landing::Review => keyed_row(db, "review-run", "tip", "review", "full").await,
            Landing::Manual => keyed_row(db, "manual-run", "tip", "manual", "full").await,
        }
    }

    /// The production lane decision at `tip` for `reason`. No machine serves
    /// the lane's platform, so a lane that runs reaches placement and is
    /// refused there rather than executing.
    async fn decide(
        orch: &Orchestrator,
        db: &Arc<LocalDb>,
        root: &Path,
        reason: Reason,
    ) -> Decision {
        let lane = CadenceLane {
            platform: "windows".into(),
            ..linux_lane()
        };
        let mut tip = tip("p", "tip");
        tip.repository = root.join("absent-repo");
        let context = tip.context(reason);
        let attempt = tokio::time::timeout(
            Duration::from_secs(60),
            attempt_lane(
                orch,
                db.clone(),
                &context,
                &lane,
                Ok(CheckContractSnapshot::for_cadence_test(orch, "windows")),
            ),
        )
        .await
        .expect("a miss settles without capacity");
        let dispatched = dispatch_tests::take(orch);
        match attempt {
            LaneAttempt::Covered(row) => {
                assert_eq!(row.commit, "tip", "{reason:?}");
                assert_eq!(dispatched, Vec::new(), "{reason:?}: covered");
                Decision::Covered(row.id)
            }
            LaneAttempt::Deferred => {
                assert_eq!(dispatched, Vec::new(), "{reason:?}: deferred");
                Decision::Deferred
            }
            LaneAttempt::Verdict(verdict, attempted) => {
                assert_eq!(attempted.inputs.as_deref(), Some("inputs"), "{reason:?}");
                assert!(!verdict.is_complete() && verdict.row().is_none());
                // The miss reached execution as the main cadence's own
                // whole-suite, fresh run of the lane.
                assert_eq!(
                    dispatched,
                    vec![dispatch_tests::Dispatched {
                        consumer: "main_cadence",
                        purpose: cairn_fleet::purpose::PurposeKey::main_cadence(
                            "p",
                            &lane.check,
                            &lane.platform
                        )
                        .to_string(),
                        whole_suite: true,
                        retry: reason.independent,
                        inputs: "inputs".into(),
                    }],
                    "{reason:?}"
                );
                Decision::Ran
            }
        }
    }

    /// What a merge pass finds covered by a promotion, or defers on a
    /// filtered receipt, the backstop runs, as does a merge pass that
    /// absorbed the backstop; another producer's row with the lane's key
    /// cannot stand in either. A run armed on main covers every pass, so a
    /// quiet tip is never run again.
    #[tokio::test]
    async fn an_independent_pass_runs_what_only_the_queue_or_another_producer_vouched_for() {
        use Decision::{Covered, Deferred, Ran};
        let merge = Reason::from(Trigger::Merge);
        let backstop = Reason::from(Trigger::ScheduledBackstop);
        let absorbed = Reason {
            trigger: Trigger::Merge,
            independent: true,
        };
        let covered = |id: &str| Covered(id.to_string());
        for (landing, ordinary) in [
            (Landing::Promoted, covered("mq")),
            (Landing::PromotedFastForward, covered("mq")),
            (Landing::FilteredReceipt, Deferred),
            (Landing::MainRun, covered("main-run")),
            (Landing::Review, covered("review-run")),
            (Landing::Manual, covered("manual-run")),
        ] {
            let root = tempfile::tempdir().unwrap();
            let (orch, db) = notifying_orchestrator(&root).await;
            seed(&db, landing).await;
            let independent = match landing {
                Landing::MainRun => covered("main-run"),
                _ => Ran,
            };
            assert_eq!(
                decide(&orch, &db, root.path(), merge).await,
                ordinary,
                "{landing:?}: merge"
            );
            for reason in [backstop, absorbed] {
                assert_eq!(
                    decide(&orch, &db, root.path(), reason).await,
                    independent,
                    "{landing:?}: {reason:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn main_cadence_reports_unknown_executor_name_without_an_incident_or_verdict() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = notifying_orchestrator(&root).await;
        orch.fleet
            .declare_enrolled_remote("win", "win", "windows", "x86_64");
        let lane = CadenceLane {
            platform: "windows".into(),
            ..linux_lane()
        };
        let tip = tip("p", "tip");
        let context = tip.context(Trigger::Startup);
        run_resolved_lane(
            &orch,
            db.clone(),
            &context,
            &lane,
            Ok(CheckContractSnapshot::for_cadence_test_with_pin(
                &orch,
                "windows",
                Some("old-win"),
            )),
        )
        .await;
        let outcomes = last_outcomes(&orch, "p");
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0]
            .summary
            .starts_with("Configuration error: Unknown executor.name 'old-win'"));
        assert!(outcomes[0].summary.contains("win"));
        assert!(outcomes[0].row.is_none());
        for table in [
            "check_result_observations",
            "main_incident_sources",
            "main_incidents",
        ] {
            assert_eq!(
                db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
                    .await
                    .unwrap(),
                0,
                "{table}",
            );
        }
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
        // With peers muted by default, only this exact reference can deliver.
        cairn_attention::wakes::mute(&db, "thread-job", "peer", None, None, None, None, "agent")
            .await
            .unwrap();
        cairn_attention::wakes::subscribe(
            &db,
            "thread-job",
            "peer",
            Some(REPORTER_URI),
            None,
            "agent",
        )
        .await
        .unwrap();
        try_deliver(&orch, &db, "p", "testing", "main rust-tests is red")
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
            Some(REPORTER_URI),
            None,
            None,
            None,
            "agent",
        )
        .await
        .unwrap();
        try_deliver(&orch, &db, "p", "testing", "main is still red")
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

    /// cairn/8476: an armed lane's report posts nothing of its own. Its bout
    /// is told once the lane settles: passively when nothing changed, a newer
    /// passive bout replacing one the thread has not read, and as one waking
    /// message listing the change when something did.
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
                    orch,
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
        // Rows recorded in this database are also incident sources, whose
        // filing notes post in full once per bound. One was just posted, so
        // what each report posts is the row's own decision.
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
                deliver_bouts(orch, "p").await;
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
            told[1].starts_with(
                "**Main cadence · bout at `c-g2`** — 1 lane on 1 host: nothing changed."
            ) && told[1].contains("Unchanged: 1 lane still green.")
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

    /// Acceptance (cairn/8476): a lane death files its incident as the lane
    /// reports, never held for its bout, and the bout still names the death.
    #[tokio::test]
    async fn a_lane_death_files_at_once_and_its_bout_still_names_it() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = notifying_orchestrator(&root).await;
        db.execute_script(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES('thread-run','p','thread-job','live',1,1);",
        )
        .await
        .unwrap();
        let lane = CadenceLane {
            platform: "windows".into(),
            ..linux_lane()
        };
        let mut tip = tip("p", "tip");
        tip.repository = root.path().join("absent-repo");
        let context = tip.context(Trigger::Merge);
        assert!(orch
            .main_cadence
            .lock()
            .unwrap()
            .offer(&lane, &tip, Trigger::Merge, 1));
        // No windows machine: the lane dies.
        run_resolved_lane(
            &orch,
            db.clone(),
            &context,
            &lane,
            Ok(CheckContractSnapshot::for_cadence_test(&orch, "windows")),
        )
        .await;
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM main_incidents", (), |r| r.i64(0))
                .await
                .unwrap(),
            1,
            "the death's incident is filed before its bout settles"
        );
        let directs = || {
            let db = &db;
            async move {
                db.query_all(
                    "SELECT content, urgency FROM messages WHERE channel_type='direct'
                       AND sender_name='main cadence' ORDER BY rowid",
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap()
            }
        };
        let before = directs().await;
        assert!(before
            .iter()
            .all(|(content, _)| !content.starts_with("**Main cadence · bout")));
        orch.main_cadence
            .lock()
            .unwrap()
            .lane_finished("p", &lane, 2);
        deliver_bouts(&orch, "p").await;
        let after = directs().await;
        let bouts: Vec<_> = after
            .iter()
            .filter(|(content, _)| content.starts_with("**Main cadence · bout at `tip`**"))
            .collect();
        assert_eq!(bouts.len(), 1, "{after:#?}");
        let (content, urgency) = bouts[0];
        assert!(
            content.contains("- rust-tests · windows · `tip`: death — "),
            "{content}"
        );
        // A death posted in full with its filing note is not news twice.
        let posted_in_full = before
            .iter()
            .any(|(content, _)| content.contains("MAIN CADENCE DID NOT COMPLETE"));
        assert_eq!(
            urgency.as_deref() == Some("passive"),
            posted_in_full,
            "{content}"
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

    /// cairn/6969, specimen 11-11: macOS main rust-tests' last complete row
    /// ran at 19:27Z on 81656f2a; the 21:34Z rebuild a5f3bc58 cancelled the
    /// pass on 31a23e03 and the 00:08Z rebuild a051cd41 (from b70efa60) the
    /// pass on 747e49da. Two boots make one streak naming both restarts. The
    /// rise to two is announced once, as the re-armed lane starts, whatever
    /// that pass then does; a death leaves the streak standing, a pass
    /// cancelled yet again posts nothing (the next boot counts and announces
    /// it), and a complete row clears it.
    #[tokio::test]
    async fn restart_cancels_across_boots_are_one_streak_until_a_complete_row() {
        use restart_streaks::RestartStamp;
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = notifying_orchestrator(&root).await;
        let lane = macos_lane();
        let complete_at = 100 * HOUR;
        let first_stop = complete_at + 2 * HOUR + 7 * MINUTE;
        let second_stop = first_stop + 2 * HOUR + 34 * MINUTE;
        // The lane's rows live in the project's database. Kept apart from the
        // orchestrator's here, where a cadence row would also queue as an
        // incident source the report would then owe a filing notice for.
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

        // The second boot holds the risen streak and re-arms the lane. As the
        // lane starts, before any verdict, the rise is announced, once.
        {
            let mut slots = orch.main_cadence.lock().unwrap();
            slots.set_restart_streak(streak.clone());
            slots.interrupted("p", second.clone());
        }
        restart_streaks::announce_rise(&orch, &db, "p", &lane).await;
        restart_streaks::announce_rise(&orch, &db, "p", &lane).await;
        let posted = cadence_messages(&db).await;
        assert_eq!(posted.len(), 1, "{posted:#?}");
        assert_eq!(
            restart_streaks::load_all(&db).await.unwrap()[0].announced,
            2,
            "the rise is marked durably, so a later boot does not repeat it"
        );

        // A death with no row observed nothing: the streak stands.
        try_report_lane(
            &orch,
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

        // Re-armed again and cancelled again: nothing posts now; the next boot
        // counts the pass and announces the rise to three.
        let before = cadence_messages(&db).await.len();
        orch.main_cadence
            .lock()
            .unwrap()
            .interrupted("p", second.clone());
        try_report_lane(
            &orch,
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
            &orch,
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

    /// A boot that cannot count an interruption keeps it queued: the next boot
    /// counts it, still naming the restart that cancelled it, and only then is
    /// it acknowledged.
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

        // The boot cites it all the same (its in-memory copy, unstamped), and
        // the re-armed successor reports a non-verdict while the streak still
        // cannot be written: the report must not retire the uncounted cancel.
        orch.main_cadence
            .lock()
            .unwrap()
            .interrupted("p", cancel.clone());
        try_report_lane(
            &orch,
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

    /// A covering row ends the streak even when the cancel its re-arm cites
    /// cannot be counted: the cancel is retired with the streak, so once the
    /// store recovers the next boot finds nothing to start the streak again.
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
        // The boot could not count it, and cites it anyway.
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
            &orch,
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

        // The store recovers and the runner boots again: nothing to recount.
        db.execute_script("DROP TRIGGER reject_streak;")
            .await
            .unwrap();
        assert!(take_interruptions(&db).await.unwrap().is_empty());
        assert!(restart_streaks::load_all(&db).await.unwrap().is_empty());
    }

    /// An adoption lost after the boot's scan is counted at the loss itself:
    /// its citation may be consumed by the successor's report (here a
    /// non-verdict) before any boot reads the queue again.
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
            &orch,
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
            &orch,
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
        let line = &restart_streak_lines(&orch, "p")[0];
        assert!(
            render_machine_restart_streaks(&orch, "remote").contains(line.as_str()),
            "the loss shows on the page of the machine that lost the pass"
        );
        assert_eq!(
            render_machine_restart_streaks(&orch, crate::fleet::COLOCATED_EXECUTOR_ID),
            ""
        );
    }

    /// The incident is one line wherever it shows: the project's Main cadence
    /// section, and the page of the machine its cancelled passes ran on only.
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

        let lines = restart_streak_lines(&orch, "p");
        assert_eq!(lines.len(), 1);
        assert!(restart_streak_lines(&orch, "q").is_empty());
    }

    /// A covered lane is quiet at a heartbeat only when none of its rows is
    /// newer than the heartbeat: a lane heard from within the interval adds
    /// no row to the heartbeat's bout.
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

    /// Acceptance (cairn/8568): a lane the heartbeat defers is overdue once
    /// main has held a landing its newest complete row does not cover for
    /// [`OVERDUE_MS`], and its line names the merges, the oldest's age, and the
    /// last attempt.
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
            line.starts_with("overdue — 2 merges since its last complete row (`c00000000000`), the oldest landed "),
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
}

#[cfg(test)]
mod pinned_check_read_tests {
    use super::*;

    /// The landing clock reads when main advanced, never when a merged
    /// branch's commits were written: a merge landing now whose second parent
    /// is a day old starts its lane's five minutes now.
    #[test]
    #[serial_test::serial(jj)]
    fn the_landing_clock_counts_main_advances_not_a_merged_branchs_old_commits() {
        let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
            return;
        };
        const DAY: u64 = 86_400;
        let base_at = 1_800_000_000;
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        cairn_core_base::jj::tests::init_project(repo);
        let commit = |args: &[&str], at: u64| {
            let stamp = format!("@{at} +0000");
            let out = cairn_platform::env::git()
                .args(args)
                .current_dir(repo)
                .env("GIT_AUTHOR_DATE", &stamp)
                .env("GIT_COMMITTER_DATE", &stamp)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?}: {out:?}");
        };
        let head = || cairn_core_base::jj::tests::git_stdout(repo, &["rev-parse", "HEAD"]);
        let covered = head();
        commit(&["checkout", "-q", "-b", "side"], base_at);
        std::fs::write(repo.join("side.rs"), "side\n").unwrap();
        commit(&["add", "-A"], base_at);
        commit(
            &["commit", "-q", "-m", "written a day before it lands"],
            base_at + DAY,
        );
        commit(&["checkout", "-q", "main"], base_at);
        commit(
            &["merge", "-q", "--no-ff", "side", "-m", "land side"],
            base_at + 2 * DAY,
        );
        let merged = head();
        std::fs::write(repo.join("later.rs"), "later\n").unwrap();
        commit(&["add", "-A"], base_at);
        commit(
            &["commit", "-q", "-m", "a later landing"],
            base_at + 2 * DAY + 60,
        );
        let tip = head();

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
        assert_eq!(
            landings_since(&jj, &store, &covered, &tip).unwrap(),
            [
                (base_at + 2 * DAY + 60) * 1_000,
                (base_at + 2 * DAY) * 1_000
            ],
            "each landing once, the merge's at its landing, not its second parent's authoring"
        );
        assert_eq!(
            landings_since(&jj, &store, &merged, &tip).unwrap(),
            [(base_at + 2 * DAY + 60) * 1_000]
        );
        assert!(landings_since(&jj, &store, &tip, &tip).unwrap().is_empty());
    }

    #[test]
    #[serial_test::serial(jj)]
    fn immutable_main_ancestry_preserves_a_split_operation_log() {
        let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
            return;
        };
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        cairn_core_base::jj::tests::init_project(project.path());
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
        let head = cairn_core_base::jj::bookmark_commit(&jj, &store, "main").unwrap();
        let before = first_parent_ancestry(&jj, &store, &head).unwrap();
        let cairn_vcs::SettledOperation::Single(operation) =
            cairn_vcs::settled_operation(&store).unwrap()
        else {
            panic!("fixture is settled");
        };
        for name in ["left-read", "right-read"] {
            jj.run(
                &store,
                &[
                    "--at-op",
                    &operation,
                    "bookmark",
                    "create",
                    "-r",
                    &head,
                    name,
                    "--ignore-working-copy",
                ],
                "fork main ancestry fixture",
            )
            .unwrap();
        }
        assert!(jj.pin_settled_read(&store).is_err());
        let after = first_parent_ancestry(&jj, &store, &head).unwrap();
        assert_eq!(after.depth, before.depth);
        assert!(
            matches!(cairn_vcs::settled_operation(&store).unwrap(), cairn_vcs::SettledOperation::Split(heads) if heads.len() == 2)
        );
    }
}
