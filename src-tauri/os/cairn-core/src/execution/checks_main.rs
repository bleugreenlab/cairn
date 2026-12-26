#[doc(hidden)]
pub mod backstop;
#[doc(hidden)]
pub mod bouts;
pub mod config_publication;
#[doc(hidden)]
pub mod corroboration;
#[cfg(test)]
mod dispatch_tests;
mod incident_sources;
#[doc(hidden)]
pub mod incidents;
mod pass_failure;
#[doc(hidden)]
pub mod restart_streaks;

use crate::fleet::SelectionFleetInternal as _;
use cairn_core_base::storage::check_lane_adoptions::RETIRED_CANDIDATE_CADENCE;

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

const SETTLE_WINDOW: Duration = Duration::from_secs(10);
const BOOT_SETTLE_WINDOW: Duration = Duration::from_secs(60);
#[doc(hidden)]
pub const HEARTBEAT: Duration = Duration::from_secs(6 * 60 * 60);
#[doc(hidden)]
pub const SILENCE_BOUND_MS: i64 = 60 * 60 * 1000;
#[doc(hidden)]
pub const OVERDUE_MS: i64 = 60 * 60 * 1000;
const SENDER: &str = crate::messages::reporters::MAIN_CADENCE.name;
#[doc(hidden)]
pub const REPORTER_URI: &str = crate::messages::reporters::MAIN_CADENCE.uri;
const MAIN_CADENCE_YIELD_MS: u64 = 5 * 60_000;
const MAIN_CADENCE_ROW_FLOOR_MS: u64 = 30 * 60_000;
const BRACKET_SCAN: usize = 400;
const MAX_GROUPS: usize = 15;
const MAX_IDS_PER_GROUP: usize = 10;
const MAX_GREEN: usize = 40;
const MAX_BRACKET: usize = 60;
const MAX_CAUSE_CHARS: usize = 1_500;

pub(crate) fn cadence_owner(project_id: &str) -> String {
    format!("main:{project_id}")
}

#[doc(hidden)]
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[doc(hidden)]
pub enum Trigger {
    ScheduledBackstop,
    Heartbeat,
    Startup,
    DebtSettled,
    Merge,
    ConfigChanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Reason {
    #[doc(hidden)]
    pub trigger: Trigger,
    #[doc(hidden)]
    pub independent: bool,
}

impl Reason {
    #[doc(hidden)]
    pub fn join(self, other: Reason) -> Reason {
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

type LaneKey = (String, String);

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum LaneScope {
    All,
    Only(BTreeSet<LaneKey>),
}

impl LaneScope {
    #[doc(hidden)]
    pub fn lane(lane: &CadenceLane) -> Self {
        LaneScope::Only(BTreeSet::from([lane.key()]))
    }

    fn union(self, other: LaneScope) -> LaneScope {
        match (self, other) {
            (LaneScope::Only(mut lanes), LaneScope::Only(more)) => {
                lanes.extend(more);
                LaneScope::Only(lanes)
            }
            _ => LaneScope::All,
        }
    }

    #[doc(hidden)]
    pub fn includes(&self, lane: &CadenceLane) -> bool {
        match self {
            LaneScope::All => true,
            LaneScope::Only(lanes) => lanes.contains(&lane.key()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Tip {
    #[doc(hidden)]
    pub project_id: String,
    #[doc(hidden)]
    pub project_key: String,
    #[doc(hidden)]
    pub repo_path: String,
    #[doc(hidden)]
    pub default_branch: String,
    #[doc(hidden)]
    pub repository: PathBuf,
    #[doc(hidden)]
    pub commit: String,
    #[doc(hidden)]
    pub governing_revision: ConfigRevision,
    #[doc(hidden)]
    pub cache_capture: Option<crate::execution::checks::CheckCapture>,
}

impl Tip {
    #[doc(hidden)]
    pub fn context(&self, reason: impl Into<Reason>) -> PassContext<'_> {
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

struct Arming {
    branch: String,
    armed_at_unix_ms: i64,
    queued: Option<(Reason, LaneScope)>,
}

#[doc(hidden)]
pub struct LaneRun {
    adopted: Option<AdoptedLane>,
    governing_revision: Option<ConfigRevision>,
    commit: String,
    independent: bool,
    armed_at_unix_ms: i64,
    #[doc(hidden)]
    pub queued: Option<(Reason, Tip)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct AdoptedLane {
    pub(crate) request_id: String,
    pub(crate) machine: String,
    pub(crate) adopted_at_unix_ms: i64,
    pub(crate) awaiting_report: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interruption {
    #[doc(hidden)]
    pub check: String,
    #[doc(hidden)]
    pub platform: String,
    #[doc(hidden)]
    pub commit: String,
    #[doc(hidden)]
    pub stopped_at_unix_ms: i64,
    #[doc(hidden)]
    pub executor_id: Option<String>,
    #[doc(hidden)]
    pub cancelled_by: Option<restart_streaks::RestartStamp>,
}

impl Interruption {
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InFlight {
    pub resolving: Option<(String, i64)>,
    pub lanes: Vec<LaneInFlight>,
    pub rearming: Vec<Interruption>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneInFlight {
    pub check: String,
    pub platform: String,
    pub commit: String,
    pub armed_at_unix_ms: i64,
    pub queued: bool,
    #[doc(hidden)]
    pub adopted: Option<AdoptedLane>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaneOutcome {
    #[doc(hidden)]
    pub check: String,
    #[doc(hidden)]
    pub platform: String,
    #[doc(hidden)]
    pub tip: Option<String>,
    #[doc(hidden)]
    pub summary: String,
    #[doc(hidden)]
    pub row: Option<(String, String)>,
    #[doc(hidden)]
    pub at_unix_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Standing {
    identity: String,
    reminds: bool,
    since_ms: i64,
    woke_ms: i64,
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct Attempted {
    #[doc(hidden)]
    pub inputs: Option<String>,
    #[doc(hidden)]
    pub suppressed: bool,
    #[doc(hidden)]
    pub event_id: String,
    #[doc(hidden)]
    pub consumer_guard: Option<Arc<crate::fleet::CheckConsumerGuard>>,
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

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Observed {
    Row { moved: bool },
    Unobserved { identity: String, reminds: bool },
    Withdrawn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Wake {
    Announce,
    StillHeld { since_ms: i64 },
    Quiet,
}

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

#[derive(Default)]
#[doc(hidden)]
pub struct CadenceSlots {
    arming: HashMap<String, Arming>,
    #[doc(hidden)]
    pub lanes: HashMap<(String, LaneKey), LaneRun>,
    debts: HashSet<cairn_fleet::purpose::PurposeKey>,
    unreadable_contracts: HashMap<String, String>,
    #[doc(hidden)]
    pub unreadable_stores: HashSet<String>,
    interrupted: HashMap<String, Vec<Interruption>>,
    outcomes: HashMap<(String, LaneKey), LaneOutcome>,
    restart_streaks: HashMap<(String, LaneKey), restart_streaks::RestartStreak>,
    #[doc(hidden)]
    pub standing: HashMap<(String, LaneKey), Standing>,
    #[doc(hidden)]
    pub filing_notices: HashMap<String, i64>,
    #[doc(hidden)]
    pub bouts: bouts::Bouts,
    origin_observed: bool,
    pub backstop: Option<tokio::task::JoinHandle<()>>,
}

impl CadenceSlots {
    #[doc(hidden)]
    pub fn adopt(&mut self, claim: &Claim, item_index: usize, boot_at: i64) -> bool {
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

    #[doc(hidden)]
    pub fn watch_debt(&mut self, key: &cairn_fleet::purpose::PurposeKey) -> bool {
        self.debts.insert(key.clone())
    }

    #[doc(hidden)]
    pub fn debt_settled(&mut self, key: &cairn_fleet::purpose::PurposeKey) {
        self.debts.remove(key);
    }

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

    fn store_unreadable(&mut self, project_id: &str) -> bool {
        self.unreadable_stores.insert(project_id.to_string())
    }

    fn store_resolved(&mut self, project_id: &str) -> bool {
        self.unreadable_stores.remove(project_id)
    }

    #[doc(hidden)]
    pub fn interrupted(&mut self, project_id: &str, interruption: Interruption) {
        let lanes = self.interrupted.entry(project_id.to_string()).or_default();
        lanes.retain(|held| {
            held.check != interruption.check || held.platform != interruption.platform
        });
        lanes.push(interruption);
    }

    #[doc(hidden)]
    pub fn take_interruption(
        &mut self,
        project_id: &str,
        lane: &CadenceLane,
    ) -> Option<Interruption> {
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

    #[doc(hidden)]
    pub fn forget_undeclared_interruptions(&mut self, project_id: &str, declared: &[CadenceLane]) {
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

    #[doc(hidden)]
    pub fn set_restart_streak(&mut self, streak: restart_streaks::RestartStreak) {
        self.restart_streaks.insert(streak.key(), streak);
    }

    #[doc(hidden)]
    pub fn restart_streak(
        &self,
        project_id: &str,
        lane: &CadenceLane,
    ) -> Option<&restart_streaks::RestartStreak> {
        self.restart_streaks
            .get(&(project_id.to_string(), lane.key()))
    }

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

    #[doc(hidden)]
    pub fn settled(&mut self, project_id: &str, outcome: LaneOutcome) {
        let key = (outcome.check.clone(), outcome.platform.clone());
        self.outcomes.insert((project_id.to_string(), key), outcome);
    }

    #[doc(hidden)]
    pub fn forget_undeclared_outcomes(&mut self, project_id: &str, declared: &[CadenceLane]) {
        let kept = |(project, (check, platform)): &(String, LaneKey)| {
            project != project_id
                || declared
                    .iter()
                    .any(|lane| &lane.check == check && &lane.platform == platform)
        };
        self.outcomes.retain(|key, _| kept(key));
        self.standing.retain(|key, _| kept(key));
    }

    #[doc(hidden)]
    pub fn wake(
        &mut self,
        project_id: &str,
        lane: &CadenceLane,
        observed: Observed,
        now: i64,
    ) -> Wake {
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

    fn answered(&mut self, project_id: &str, lane: &CadenceLane) {
        self.standing.remove(&(project_id.to_string(), lane.key()));
    }

    #[doc(hidden)]
    pub fn outcomes(&self, project_id: &str) -> Vec<LaneOutcome> {
        let mut outcomes: Vec<LaneOutcome> = self
            .outcomes
            .iter()
            .filter(|((project, _), _)| project == project_id)
            .map(|(_, outcome)| outcome.clone())
            .collect();
        outcomes.sort_by(|a, b| (&a.check, &a.platform).cmp(&(&b.check, &b.platform)));
        outcomes
    }

    #[doc(hidden)]
    pub fn request(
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

    #[doc(hidden)]
    pub fn finish(&mut self, project_id: &str, now: i64) -> Option<(Reason, LaneScope)> {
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

    #[doc(hidden)]
    pub fn offer(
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

    #[doc(hidden)]
    pub fn due_bouts(&mut self, project_id: &str, now: i64) -> Vec<bouts::Telling> {
        let arming = self.arming.contains_key(project_id);
        self.bouts.due(project_id, arming, now)
    }

    #[doc(hidden)]
    pub fn lane_finished(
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

    #[doc(hidden)]
    pub fn in_flight(&self, project_id: &str) -> Option<InFlight> {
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

pub fn last_outcomes(orch: &Orchestrator, project_id: &str) -> Vec<LaneOutcome> {
    orch.main_cadence.lock().unwrap().outcomes(project_id)
}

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
            attempt_pass(
                &orch,
                &project_id,
                &repo_path,
                &default_branch,
                reason,
                &scope,
            )
            .await;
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
        deliver_bouts(&orch, &project_id).await;
    });
}

async fn attempt_pass(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
    reason: Reason,
    scope: &LaneScope,
) {
    let pass = cairn_common::task::spawn({
        let orch = orch.clone();
        let project_id = project_id.to_string();
        let repo_path = repo_path.to_string();
        let default_branch = default_branch.to_string();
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
    let PassFailure { cause, level } = match pass {
        Ok(Ok(PassReach::Lanes)) => return pass_failure::recovered(orch, project_id).await,
        Ok(Ok(PassReach::NoLanes)) => return,
        Ok(Err(failure)) => failure,
        Err(join) => PassFailure::from(format!("the cadence pass panicked: {join}")),
    };
    log::log!(
        level,
        "main cadence pass for project {project_id} failed: {cause}"
    );
    pass_failure::announce(orch, project_id, scope, &cause).await;
}

fn start_lane(orch: &Orchestrator, tip: Tip, lane: CadenceLane, reason: Reason) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let (mut tip, mut reason) = (tip, reason);
        loop {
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

pub(crate) async fn spawn_all_current(orch: &Orchestrator, reason: impl Into<Reason>) {
    if let Err(error) = arm_all_current(orch, reason.into()).await {
        log::warn!("main cadence project scan failed: {error}");
    }
}

#[doc(hidden)]
pub async fn arm_all_current(orch: &Orchestrator, reason: Reason) -> Result<(), String> {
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

#[doc(hidden)]
pub fn cadence_claim_check(claim: &Claim, index: usize) -> Result<&str, String> {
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

#[doc(hidden)]
pub fn verify_adoption_inputs(claim: &Claim, index: usize, rebuilt: &str) -> Result<(), String> {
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

#[doc(hidden)]
pub async fn lose_adoption(orch: &Orchestrator, claim: &Claim, checks: &[String], cause: &str) {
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
            stopped_at_unix_ms: claim.stopped_at_ms.unwrap_or(claim.updated_ms),
            executor_id: Some(claim.executor_id.clone()),
            cancelled_by: restart_streaks::RestartStamp::current(),
        })
        .collect()
}

pub(crate) async fn record_adoption_interruptions(
    db: &LocalDb,
    claim: &Claim,
    checks: &[String],
) -> Result<(), String> {
    for interruption in adoption_interruptions(claim, checks) {
        record_interruption(db, &claim.project_id, &interruption).await?;
        restart_streaks::record(db, None, &claim.project_id, &interruption, None, now_ms()).await?;
    }
    Ok(())
}

#[doc(hidden)]
pub async fn try_lose_adoption(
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

#[doc(hidden)]
pub fn cadence_waiter_indices(claim: &Claim, waiters: &[Waiter]) -> Result<Vec<usize>, String> {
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

#[doc(hidden)]
pub async fn adopt_check_batch(orch: &Orchestrator, claim: &Claim, waiters: Vec<Waiter>) {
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
            match orch
                .fleet
                .deliver_check_waiter(&waiter, &observations[index])
                .await
            {
                Ok(()) => {
                    confirmed.insert(waiter.consumer_ref);
                }
                Err(error) => {
                    log::error!(
                        "could not durably deliver adopted cadence waiter {}: {error}; retaining the debt and retrying",
                        waiter.consumer_ref
                    );
                    if let crate::execution::cache::ObservationWriteError::Refused(_) = &error {
                        return Err(error.to_string());
                    }
                    #[cfg(any(test, feature = "test-utils"))]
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

#[doc(hidden)]
pub async fn adopt_at_boot(orch: &Orchestrator) {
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
    for (claim, waiters) in batches {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            adopt_check_batch(&orch, &claim, waiters).await;
        });
    }
    let db = orch.db.local.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = check_lane_adoptions::prune(&db).await {
            log::warn!("check_lane_adoptions terminal-row pruning failed: {error}");
        }
    });
}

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

pub(crate) async fn origin_observed(orch: &Orchestrator) {
    orch.main_cadence.lock().unwrap().origin_observed = true;
    spawn_all_current(orch, Trigger::Startup).await;
}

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum LaneVerdict {
    PerTest,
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

    #[doc(hidden)]
    pub fn classify(self, row: CadenceRow) -> CadenceVerdict {
        match self {
            LaneVerdict::PerTest => classify_row(row),
            LaneVerdict::Exit => classify_exit_row(row),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct CadenceLane {
    #[doc(hidden)]
    pub check: String,
    pub compile_evidence: bool,
    #[doc(hidden)]
    pub platform: String,
    #[doc(hidden)]
    pub notify: String,
    #[doc(hidden)]
    pub verdict: LaneVerdict,
}

impl CadenceLane {
    #[doc(hidden)]
    pub fn key(&self) -> LaneKey {
        (self.check.clone(), self.platform.clone())
    }
}

#[doc(hidden)]
pub fn cadence_lanes(checks: &HashMap<String, CheckCommand>) -> Vec<CadenceLane> {
    let mut lanes: Vec<CadenceLane> = checks
        .iter()
        .filter_map(|(name, check)| {
            check.main_cadence.as_ref().map(|cadence| {
                (
                    name,
                    LaneVerdict::of(check),
                    check.compile_evidence_enabled(),
                    cadence,
                )
            })
        })
        .flat_map(|(name, verdict, compile_evidence, cadence)| {
            cadence.platforms.iter().map(move |platform| CadenceLane {
                check: name.clone(),
                compile_evidence,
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
#[doc(hidden)]
pub struct PassContext<'a> {
    project_id: &'a str,
    project_key: &'a str,
    repo_path: &'a str,
    default_branch: &'a str,
    repository: &'a Path,
    commit: &'a str,
    #[doc(hidden)]
    pub governing_revision: &'a ConfigRevision,
    cache_capture: Option<&'a crate::execution::checks::CheckCapture>,
    #[doc(hidden)]
    pub trigger: Trigger,
    independent: bool,
}

#[derive(Debug, PartialEq)]
enum PassReach {
    Lanes,
    NoLanes,
}

#[derive(Debug, PartialEq)]
#[doc(hidden)]
pub struct PassFailure {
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

#[doc(hidden)]
pub fn checkout_declares_lanes(
    source: &crate::config::project_source::ProjectConfigSource<'_>,
    scope: &LaneScope,
) -> bool {
    crate::config::project_settings::load_checks(source).is_some_and(|checks| {
        cadence_lanes(&checks)
            .iter()
            .any(|lane| scope.includes(lane))
    })
}

#[doc(hidden)]
pub fn nothing_to_attest(checkout_declares: bool, repository: &Path) -> bool {
    !checkout_declares && !repository.exists()
}

#[doc(hidden)]
pub async fn pass_head<F, Fut, T, E>(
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
) -> Result<PassReach, PassFailure> {
    let source_db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let context = crate::config::project_source_context::ProjectSourceContext::load_in(
        &source_db,
        &orch.config_dir,
        project_id,
    )
    .await?;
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
        return Ok(PassReach::NoLanes);
    }
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let may_fetch = orch.main_cadence.lock().unwrap().origin_observed;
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
        return Ok(PassReach::NoLanes);
    };
    let cache_capture =
        (!context.is_workspace()).then(|| crate::execution::checks::CheckCapture::of(&captured));
    let commit = captured.commit_id;
    let governing_revision =
        workspace_revision.unwrap_or_else(|| ConfigRevision::InTreeCommit(commit.clone()));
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
        return Ok(PassReach::NoLanes);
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
        return Ok(PassReach::NoLanes);
    }
    if let ConfigRevision::WorkspaceCommit { sha, .. } = &governing_revision {
        if matches!(scope, LaneScope::All) {
            let expected: Vec<_> = lanes.iter().map(|lane| lane.key()).collect();
            config_publication::prepare_lanes(&db, project_id, sha, &commit, &expected).await?;
            if config_publication::settle(orch, &db, project_id).await? && !reason.independent {
                return Ok(PassReach::Lanes);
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
    Ok(PassReach::Lanes)
}

#[doc(hidden)]
pub async fn tip_lanes<F, Fut>(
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
    Deferred,
    CoolingDown,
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
        LaneAttempt::CoolingDown => {}
        LaneAttempt::Deferred => unreachable!("deferred lanes do not report"),
        LaneAttempt::Covered(row) => {
            restart_streaks::announce_rise(orch, &db, context.project_id, lane).await;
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

#[doc(hidden)]
pub async fn answer_by_covering_row(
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

#[doc(hidden)]
pub async fn main_cadence_delivery_requests(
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

#[doc(hidden)]
pub fn standing_from(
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

#[doc(hidden)]
pub fn landings_since(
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

#[doc(hidden)]
pub fn landing_times(output: &str) -> impl Iterator<Item = u64> + '_ {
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

#[doc(hidden)]
pub fn coverage_filter<'a>(context: &PassContext<'_>, filter: RowFilter<'a>) -> RowFilter<'a> {
    if !context.independent {
        return filter;
    }
    RowFilter {
        main_armed_only: true,
        adopted_observations: None,
        ..filter
    }
}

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

#[doc(hidden)]
pub async fn lane_cooling_down(
    db: &LocalDb,
    context: &PassContext<'_>,
    lane: &CadenceLane,
    chain: &MainChain,
    now: i64,
    interval: i64,
) -> cairn_core_base::storage::DbResult<bool> {
    let (whole_suite, recovery_passes) = match lane.verdict {
        LaneVerdict::PerTest => (PER_TEST_WHOLE_SUITE, 2i64),
        LaneVerdict::Exit => (EXIT_WHOLE_SUITE, 1),
    };
    let open = crate::execution::main_incidents_store::OPEN_INCIDENT_ISSUE_SQL;
    let pass = db
        .query_opt_text(
            format!(
                "WITH latest AS (
                     SELECT commit_sha, verdict, COALESCE(({whole_suite}), 0) AS whole_suite
                     FROM check_result_observations INDEXED BY idx_check_observations_main_candidates
                     WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                       AND cadence = 'main' AND complete = 1 AND failure_kind IS NULL
                       AND ran_at > ?4 AND ran_at <= ?5
                     ORDER BY ran_at DESC, (verdict = 'passed') ASC, id DESC LIMIT 1
                 )
                 SELECT commit_sha FROM latest WHERE verdict = 'passed' AND whole_suite
                   AND NOT EXISTS (
                     SELECT 1 FROM main_incident_sources s INDEXED BY idx_main_incident_sources_lane_pending
                     LEFT JOIN check_result_observations o ON o.id = s.observation_id
                     WHERE s.project_id = ?1 AND s.check_name = ?2 AND s.platform = ?3
                       AND s.processed_at IS NULL
                       AND (o.verdict IS NOT 'passed' OR o.complete IS NOT 1)
                   ) AND CASE WHEN EXISTS (
                     SELECT 1 FROM main_incidents m
                     JOIN issues i ON i.id = m.issue_id AND +i.project_id = m.project_id
                     WHERE m.project_id = ?1 AND m.class != 'infrastructure' AND {open}
                       AND (m.identity = (?2 || ':' || ?3) OR EXISTS (
                           SELECT 1 FROM main_incident_evidence e
                           CROSS JOIN main_incident_sources s
                             ON s.project_id = e.project_id
                            AND s.event_key = CASE WHEN e.observation_id IS NULL THEN e.event_key
                                                   ELSE 'observation:' || e.observation_id END
                           WHERE e.project_id = m.project_id AND e.fingerprint = m.fingerprint
                             AND (e.issue_id = m.issue_id OR e.filed_at IS NULL)
                             AND s.check_name = ?2 AND s.platform = ?3
                       ))
                   ) THEN (
                     SELECT COUNT(*) FROM (
                         SELECT ran_at, (verdict = 'passed' AND complete = 1 AND failure_kind IS NULL
                                        AND COALESCE(({whole_suite}), 0)) AS healthy
                         FROM check_result_observations INDEXED BY idx_check_observations_main_recovery
                         WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                           AND cadence = 'main' AND ran_at <= ?5
                         ORDER BY ran_at DESC, (verdict = 'passed') ASC, id DESC LIMIT ?6
                     ) recent
                     WHERE healthy AND ran_at / 1000 > COALESCE((
                         SELECT created_at
                         FROM main_incident_sources INDEXED BY idx_main_incident_sources_rowless_failure
                         WHERE project_id = ?1 AND check_name = ?2 AND platform = ?3
                           AND observation_id IS NULL AND cause_class = 'no-verdict'
                         ORDER BY created_at DESC LIMIT 1
                     ), -1)
                   ) = ?6 ELSE 1 END"
            ),
            (
                context.project_id.to_string(),
                lane.check.clone(),
                lane.platform.clone(),
                now.saturating_sub(interval),
                now,
                recovery_passes,
            ),
        )
        .await?;
    Ok(pass
        .as_deref()
        .and_then(|commit| chain.depth(commit))
        .is_some_and(|depth| depth > 0))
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
    if let Some(interval) = contract.cadence_min_interval_ms().filter(|_| !unknown_pin) {
        let rearming = orch
            .main_cadence
            .lock()
            .unwrap()
            .interrupted
            .get(context.project_id)
            .is_some_and(|entries| {
                entries
                    .iter()
                    .any(|entry| entry.check == lane.check && entry.platform == lane.platform)
            });
        if !rearming {
            match lane_cooling_down(&db, context, lane, &chain, now_ms(), interval).await {
                Ok(true) => return LaneAttempt::CoolingDown,
                Ok(false) => {}
                Err(error) => log::warn!(
                    "main cadence {} on {}: cooldown evidence unreadable, running normally: {error}",
                    lane.check,
                    lane.platform
                ),
            }
        }
    }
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
    if !unknown_pin && contract.cadence_deferred(&orch.fleet) {
        return LaneAttempt::Deferred;
    }
    restart_streaks::announce_rise(orch, &db, context.project_id, lane).await;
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
            &[],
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
#[doc(hidden)]
pub async fn try_report_lane(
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
    if verdict.row().is_some() && lane.compile_evidence {
        let orch = orch.clone();
        let project = project_id.to_string();
        cairn_common::task::spawn(async move {
            let _ = crate::execution::checks_base_compile::recheck_compile_holds(
                &orch,
                Some(&project),
                None,
            )
            .await;
        });
    }
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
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
    let cleared = match &verdict {
        CadenceVerdict::Complete(_) => restart_streaks::clear_lane(orch, project_id, lane).await,
        _ => None,
    };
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
    filing_note
        .push_str(&incident_sources::revisit_held(orch, db, project_id, lane, event_key).await);
    let mut content = format!("{}{filing_note}", render_report(&report));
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
    let filing_news = filing_notice_due(orch, project_id, &filing_note, now);
    let batched =
        orch.main_cadence
            .lock()
            .unwrap()
            .bouts
            .is_armed(project_id, &lane.notify, &lane.key());
    let message = match (filing_news, batched, escalated) {
        (true, _, _) => Some(content.clone()),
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
        if let Some(cleared) = cleared {
            restart_streaks::restore(orch, cleared).await;
        }
        return Err(error);
    }
    if batched {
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

static ELAPSED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:\d+(?:\.\d+)?(?:ms|[smhd]))+\b").unwrap());
static DEBT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"request (\S+) attempt (\S+?),").unwrap());

#[doc(hidden)]
pub fn observe(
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

#[doc(hidden)]
pub fn row_moved(kind: LaneVerdict, row: &CadenceRow, comparison: &Comparison) -> bool {
    row_movement(kind, row, comparison).moved()
}

#[doc(hidden)]
pub fn row_movement(
    kind: LaneVerdict,
    row: &CadenceRow,
    comparison: &Comparison,
) -> bouts::Movement {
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
    let now = now_ms();
    if let Some(row) = quiet_lane_row(lane, covered, latest, now) {
        record_heartbeat_row(orch, context.project_id, lane, row, now);
    }
}

#[doc(hidden)]
pub fn quiet_lane_row(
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

#[doc(hidden)]
pub fn overdue_line(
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

async fn deliver(orch: &Orchestrator, db: &LocalDb, project_id: &str, thread: &str, content: &str) {
    if let Err(error) = try_deliver(orch, db, project_id, thread, content).await {
        log::error!("{error}; undelivered:\n{content}");
    }
}

#[doc(hidden)]
pub async fn deliver_bouts(orch: &Orchestrator, project_id: &str) {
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

fn watch_bout_cap(orch: &Orchestrator, project_id: &str) {
    let orch = orch.clone();
    let project_id = project_id.to_string();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(bouts::BOUT_CAP_MS as u64)).await;
        deliver_bouts(&orch, &project_id).await;
    });
}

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

#[doc(hidden)]
pub async fn try_deliver(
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

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum TestOutcome {
    Passed,
    Skipped,
    Failed(Failure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Failure {
    pub signature: String,
    pub host_condition: Option<&'static HostCondition>,
    pub ending: Option<BoundEnding>,
    pub span: Option<Span>,
}

impl Failure {
    #[doc(hidden)]
    pub fn from_excerpt(excerpt: &str) -> Self {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Span {
    start_ms: i64,
    end_ms: i64,
}

impl Span {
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

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct CadenceRow {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub reference: String,
    #[doc(hidden)]
    pub commit: String,
    #[doc(hidden)]
    pub governing_revision: Option<ConfigRevision>,
    #[doc(hidden)]
    pub input_hash: String,
    #[doc(hidden)]
    pub cadence: String,
    #[doc(hidden)]
    pub platform: String,
    #[doc(hidden)]
    pub executor_id: Option<String>,
    #[doc(hidden)]
    pub executor: Option<String>,
    #[doc(hidden)]
    pub ran_at_ms: i64,
    #[doc(hidden)]
    pub verdict_passed: bool,
    #[doc(hidden)]
    pub exit_code: i64,
    #[doc(hidden)]
    pub complete: bool,
    #[doc(hidden)]
    pub selection: Option<String>,
    #[doc(hidden)]
    pub tests: BTreeMap<String, TestOutcome>,
    #[doc(hidden)]
    pub output_tail: String,
    #[doc(hidden)]
    pub failure_kind: Option<CheckFailureKind>,
    #[doc(hidden)]
    pub lane_started_at_ms: Option<i64>,
    #[doc(hidden)]
    pub plan_audit: Option<RowAudit>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct RowAudit {
    #[doc(hidden)]
    pub evaluated: bool,
    #[doc(hidden)]
    pub note: Option<String>,
    #[doc(hidden)]
    pub findings: BTreeMap<String, AuditFinding>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct AuditFinding {
    #[doc(hidden)]
    pub status: String,
    #[doc(hidden)]
    pub issue: Option<String>,
    #[doc(hidden)]
    pub excerpt: Option<String>,
}

impl RowAudit {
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
    #[doc(hidden)]
    pub fn audit_gating(&self) -> usize {
        self.plan_audit
            .as_ref()
            .map_or(0, |audit| audit.gating().count())
    }

    fn exit_is_plan_audits(&self) -> bool {
        self.exit_code == i64::from(PLAN_AUDIT_EXIT_CODE) && self.audit_gating() > 0
    }

    fn count(&self, wanted: fn(&TestOutcome) -> bool) -> usize {
        self.tests
            .values()
            .filter(|outcome| wanted(outcome))
            .count()
    }
    #[doc(hidden)]
    pub fn passed(&self) -> usize {
        self.count(|outcome| *outcome == TestOutcome::Passed)
    }
    fn skipped(&self) -> usize {
        self.count(|outcome| *outcome == TestOutcome::Skipped)
    }
    fn failed(&self) -> usize {
        self.count(|outcome| matches!(outcome, TestOutcome::Failed(_)))
    }
    #[doc(hidden)]
    pub fn ran(&self) -> usize {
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

#[doc(hidden)]
pub fn cadence_withdrawal(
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

#[derive(Clone, Debug)]
#[doc(hidden)]
pub enum CadenceVerdict {
    Complete(CadenceRow),
    NoVerdict {
        row: Option<CadenceRow>,
        cause: String,
    },
    Death {
        row: Option<CadenceRow>,
        cause: String,
    },
    ConfigurationWarning {
        cause: String,
    },
    AwaitingAdoption {
        machine: String,
        request_id: String,
        stopped_at_unix_ms: i64,
    },
    Cancelled {
        cause: String,
        stopped_at_unix_ms: i64,
    },
    Withdrawn {
        cause: String,
    },
}

impl CadenceVerdict {
    #[doc(hidden)]
    pub fn row(&self) -> Option<&CadenceRow> {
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
    #[doc(hidden)]
    pub fn is_complete(&self) -> bool {
        matches!(self, CadenceVerdict::Complete(_))
    }
}

#[doc(hidden)]
pub fn classify_row(row: CadenceRow) -> CadenceVerdict {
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

fn death_cause(row: &CadenceRow) -> Option<String> {
    host_ended_compile_cause(row)
        .or_else(|| credential_fetch_cause(row))
        .or_else(|| stored_infrastructure_cause(row))
}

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

#[doc(hidden)]
pub fn cancelled_by_restart(
    verdict: CadenceVerdict,
    stopping_since: Option<u64>,
) -> CadenceVerdict {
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

#[doc(hidden)]
pub async fn record_interruption(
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

#[doc(hidden)]
pub async fn acknowledge_interruption(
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

#[doc(hidden)]
pub async fn read_interruptions(db: &LocalDb) -> Result<Vec<(String, Interruption)>, String> {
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

#[doc(hidden)]
pub async fn load_row(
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

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct MainChain {
    #[doc(hidden)]
    pub depth: HashMap<String, usize>,
}

impl MainChain {
    #[doc(hidden)]
    pub fn from_log(output: &str) -> Self {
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

    pub(crate) fn depth(&self, commit: &str) -> Option<usize> {
        self.depth.get(commit).copied()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.depth.is_empty()
    }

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

#[doc(hidden)]
pub fn first_parent_ancestry(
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

fn tree_order(chain: Option<&MainChain>, row: &CadenceRow) -> (usize, std::cmp::Reverse<i64>) {
    (
        chain
            .and_then(|chain| chain.depth(&row.commit))
            .unwrap_or(usize::MAX),
        std::cmp::Reverse(row.ran_at_ms),
    )
}

#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub struct RowFilter<'a> {
    #[doc(hidden)]
    pub input_hash: Option<&'a str>,
    #[doc(hidden)]
    pub workspace_project: Option<&'a str>,
    #[doc(hidden)]
    pub workspace_target: Option<(&'a str, &'a str)>,
    #[doc(hidden)]
    pub workspace_completion: bool,
    #[doc(hidden)]
    pub executor_id: Option<&'a str>,
    #[doc(hidden)]
    pub excluding: Option<&'a str>,
    #[doc(hidden)]
    pub commit: Option<&'a str>,
    #[doc(hidden)]
    pub other_than_executor: Option<&'a str>,
    #[doc(hidden)]
    pub main_chain: Option<&'a MainChain>,
    #[doc(hidden)]
    pub adopted_observations: Option<&'a [String]>,
    #[doc(hidden)]
    pub chain_only: bool,
    #[doc(hidden)]
    pub main_armed_only: bool,
}

#[doc(hidden)]
pub const CANDIDATE_SCAN: i64 = 64;

#[doc(hidden)]
pub const CANDIDATE_READ_CONCURRENCY: usize = 4;

#[doc(hidden)]
pub static CANDIDATE_READS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(CANDIDATE_READ_CONCURRENCY);

#[doc(hidden)]
pub const BASE_CANDIDATE_SCAN: i64 = 256;

pub(crate) const PER_TEST_WHOLE_SUITE: &str = "selection = 'full' AND deferred_count = 0";
const EXIT_WHOLE_SUITE: &str =
    "COALESCE(selection, '') NOT IN ('empty', 'partial', 'filtered') AND COALESCE(deferred_count, 0) = 0";

#[doc(hidden)]
pub async fn latest_complete_row(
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

enum Candidate {
    Found(Box<CadenceRow>),
    Exhausted,
    Saturated { scan: i64 },
}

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
    let read = |sql: String, bound: Vec<SqlValue>| async move {
        db.query_all(sql, bound, |row| {
            Ok(Found {
                id: row.text(0)?,
                commit: row.text(1)?,
                cadence: row.text(2)?,
                ran_at: row.i64(3)?,
            })
        })
        .await
        .map_err(|error| error.to_string())
    };
    let mut found = Vec::new();
    let mut saturated = false;
    if !filter.chain_only {
        let rows = read(query.main_sql(), query.params.clone()).await?;
        saturated |= rows.len() as i64 >= scan;
        found.extend(rows);
    }
    if let Some(chain) = filter.main_chain {
        // WHY: Turso walks the whole lane for `commit_sha IN (...)` instead of
        // seeking each commit, so each chain commit is its own equality seek.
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
        let sql = query.sql(&format!("id IN ({})", placeholders(adopted.len())));
        found.extend(read(sql, bound).await?);
    }
    let mut seen = HashSet::new();
    type Ranked = (String, (usize, std::cmp::Reverse<i64>));
    let mut candidates: Vec<Ranked> = found
        .into_iter()
        .filter(|row| seen.insert((row.id.clone(), row.commit.clone())))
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
                (depth.unwrap_or(usize::MAX), std::cmp::Reverse(row.ran_at)),
            ))
        })
        .collect();
    candidates.sort_by_key(|(_, order)| *order);
    for (id, _) in candidates {
        let row = load_row(db, project_key, &id, names)
            .await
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

struct Found {
    id: String,
    commit: String,
    cadence: String,
    ran_at: i64,
}

#[doc(hidden)]
pub struct CandidateRead {
    narrowing: String,
    #[doc(hidden)]
    pub params: Vec<cairn_db::turso::Value>,
    scan: i64,
}

impl CandidateRead {
    #[doc(hidden)]
    pub fn new(project_id: &str, lane: &CadenceLane, filter: &RowFilter<'_>) -> Self {
        use cairn_db::sql::placeholders;
        use cairn_db::turso::Value as SqlValue;

        let adopted = filter.adopted_observations.unwrap_or_default();
        let whole_suite = match lane.verdict {
            LaneVerdict::PerTest => PER_TEST_WHOLE_SUITE.to_string(),
            LaneVerdict::Exit => {
                let authority = if adopted.is_empty() {
                    "cadence IN ('main', 'manual')".to_string()
                } else {
                    format!(
                        "(cadence IN ('main', 'manual') OR id IN ({}))",
                        placeholders(adopted.len())
                    )
                };
                format!("{EXIT_WHOLE_SUITE} AND {authority}")
            }
        };
        // WHY: `complete = 1 AND failure_kind IS NULL` is the candidate indexes'
        // partial predicate; Turso uses them only when it is spelled identically.
        let mut narrowing = format!(
            "project_id = ? AND check_name = ? AND verdict_platform = ?
           AND complete = 1 AND failure_kind IS NULL AND {whole_suite}"
        );
        let mut params = vec![
            SqlValue::Text(project_id.to_string()),
            SqlValue::Text(lane.check.clone()),
            SqlValue::Text(lane.platform.clone()),
        ];
        if lane.verdict == LaneVerdict::Exit {
            params.extend(adopted.iter().cloned().map(SqlValue::Text));
        }
        narrowing.push_str(&format!(" AND cadence != '{RETIRED_CANDIDATE_CADENCE}'"));
        if filter.main_armed_only {
            narrowing.push_str(" AND cadence = 'main'");
        }
        for (clause, value) in [
            (" AND id != ?", filter.excluding),
            (" AND input_hash = ?", filter.input_hash),
            (" AND executor_id = ?", filter.executor_id),
            (" AND commit_sha = ?", filter.commit),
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
                .filter(|_| filter.workspace_completion)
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
        if let Some((code, sha)) = filter.workspace_target {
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

    // WHY: without statistics, Turso prefers the main recovery index, which
    // includes incomplete and infrastructure-failure observations.
    #[doc(hidden)]
    pub fn main_sql(&self) -> String {
        self.select(
            "check_result_observations INDEXED BY idx_check_observations_main_candidates",
            "cadence = 'main'",
        )
    }

    // WHY: planning without statistics, Turso prefers the cadence index's lane
    // prefix and sorts the lane, so the commit index is named; under
    // `INDEXED BY` an `IN` list would scan the index, so the predicate is an equality.
    #[doc(hidden)]
    pub fn on_commit_sql(&self) -> String {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub enum BaseMatch {
    Commit,
    Tree,
}

#[doc(hidden)]
pub const TREE_CANDIDATE_SCAN: i64 = 16;

#[derive(Debug)]
pub(crate) enum BaseRowRead {
    Found(Box<CadenceRow>, BaseMatch),
    Absent,
    Inconclusive { platforms: Vec<String> },
}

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
        compile_evidence: false,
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
        // WHY: Turso does not seek an `IN` list on a non-leading column, and uses
        // the partial index only when its predicate is spelled identically.
        let candidates = db
            .query_all(
                format!(
                    "SELECT id FROM check_result_observations
                       INDEXED BY idx_check_observations_tree_candidates
                      WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                        AND tree_hash = ?4 AND complete = 1 AND failure_kind IS NULL
                        AND {PER_TEST_WHOLE_SUITE} AND COALESCE(job_id, '') != ?5
                        AND cadence != '{RETIRED_CANDIDATE_CADENCE}'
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

pub(crate) const MAIN_RATE_WINDOW: usize = 10;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct TestRate {
    #[doc(hidden)]
    pub red: usize,
    #[doc(hidden)]
    pub ran: usize,
}

#[doc(hidden)]
pub async fn rates_on_chain(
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
                    AND o.cadence != '{RETIRED_CANDIDATE_CADENCE}'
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
    let mut seen = HashSet::new();
    let mut window: Vec<(String, usize)> = candidates
        .into_iter()
        .filter_map(|(id, commit)| chain.depth(&commit).map(|depth| (id, depth)))
        .collect();
    window.sort_by_key(|(_, depth)| *depth);
    window.retain(|(id, _)| seen.insert(id.clone()));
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

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub enum Comparison {
    #[default]
    Baseline,
    SameExecutor {
        previous: CadenceRow,
        neighbour: Option<Box<CadenceRow>>,
        peer: Option<Box<CadenceRow>>,
        unread: Unread,
    },
    OtherExecutor {
        previous: CadenceRow,
    },
    AnyExecutor {
        previous: CadenceRow,
    },
    Unavailable {
        cause: String,
        known: Option<Box<CadenceRow>>,
    },
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct Unread {
    #[doc(hidden)]
    pub neighbour: Option<String>,
    #[doc(hidden)]
    pub peer: Option<String>,
}

impl Unread {
    #[doc(hidden)]
    pub fn any(&self) -> bool {
        self.neighbour.is_some() || self.peer.is_some()
    }
}

const SAME_HOST_LOOKUP: &str = "lookup of this host's previous complete row";
const NEWEST_LOOKUP: &str = "lookup of the platform's newest complete row";
const PEER_LOOKUP: &str = "lookup of another host's row on this commit";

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

    #[doc(hidden)]
    pub fn coverage(&self) -> Option<&CadenceRow> {
        match self {
            Comparison::Baseline | Comparison::Unavailable { .. } => None,
            Comparison::SameExecutor {
                unread: Unread {
                    neighbour: Some(_), ..
                },
                ..
            } => None,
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

#[doc(hidden)]
pub fn bracket_base<'a>(
    verdict: &CadenceVerdict,
    comparison: &'a Comparison,
) -> Option<&'a CadenceRow> {
    if verdict.is_complete() {
        comparison.previous()
    } else {
        comparison.coverage()
    }
}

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

#[doc(hidden)]
pub fn resolve_comparison(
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

#[doc(hidden)]
pub async fn comparison_for(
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

#[doc(hidden)]
pub fn failure_signature(excerpt: &str) -> String {
    incidents::failure_summary(excerpt)
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct HostCondition {
    face: &'static str,
    spellings: &'static [&'static str],
    spread: Spread,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spread {
    Tests,
    Files,
}

// WHY: the vitest timeout spelling must change together with
// `VITEST_TIMEOUT_EXCERPT` in scripts/lib/structured-test-result.ts, which
// rewrites every vitest timeout row to open with it.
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

const HOST_CONDITION_MIN: usize = 2;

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
    fn breadth(&self, tests: &[&str]) -> usize {
        match self.spread {
            Spread::Tests => tests.len(),
            Spread::Files => files(tests),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum BoundEnding {
    Timeout,
    Refused,
}

const REFUSED_NO_COLOCATED_EXECUTOR: &str =
    "no colocated executor is configured, enrolled, or being supervised";

// WHY: the nextest spelling must change together with `NEXTEST_TIMEOUT_EXCERPT`
// in scripts/lib/structured-test-result.ts. Stored rows keep the excerpt they
// were recorded with, so a reworded fleet refusal joins this list beside the
// old spelling rather than replacing it.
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

#[doc(hidden)]
pub fn bound_ending(excerpt: &str) -> Option<BoundEnding> {
    let excerpt = excerpt.to_ascii_lowercase();
    BOUND_ENDINGS
        .iter()
        .find(|(spelling, _)| excerpt.contains(spelling))
        .map(|(_, ending)| *ending)
}

#[doc(hidden)]
pub fn test_file(test: &str) -> &str {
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

fn files(tests: &[&str]) -> usize {
    tests
        .iter()
        .map(|test| test_file(test))
        .collect::<HashSet<_>>()
        .len()
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct BracketMerge {
    #[doc(hidden)]
    pub commit: String,
    #[doc(hidden)]
    pub subject: String,
    #[doc(hidden)]
    pub pr: Option<i64>,
    #[doc(hidden)]
    pub issue: Option<String>,
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct Bracket {
    #[doc(hidden)]
    pub merges: Vec<BracketMerge>,
    #[doc(hidden)]
    pub truncated: bool,
    #[doc(hidden)]
    pub unavailable: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct LogEntry {
    #[doc(hidden)]
    pub commit: String,
    parents: Vec<String>,
    subject: String,
}

const BRACKET_TEMPLATE: &str = r#"commit_id ++ "\t" ++ parents.map(|c| c.commit_id()).join(",") ++ "\t" ++ description.first_line() ++ "\n""#;

#[doc(hidden)]
pub fn parse_log(output: &str) -> Vec<LogEntry> {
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

#[doc(hidden)]
pub fn first_parent_chain<'a>(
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

#[doc(hidden)]
pub fn subject_pr(subject: &str) -> Option<i64> {
    let start = subject.rfind("(#")?;
    let rest = &subject[start + 2..];
    let end = rest.find(')')?;
    rest[..end].parse().ok()
}

#[doc(hidden)]
pub fn subject_issue(subject: &str, project_key: &str) -> Option<String> {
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

#[doc(hidden)]
pub async fn bracket_from_log(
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

#[doc(hidden)]
pub struct CadenceReport<'a> {
    #[doc(hidden)]
    pub check: &'a str,
    #[doc(hidden)]
    pub platform: &'a str,
    #[doc(hidden)]
    pub kind: LaneVerdict,
    #[doc(hidden)]
    pub commit: Option<&'a str>,
    #[doc(hidden)]
    pub verdict: &'a CadenceVerdict,
    #[doc(hidden)]
    pub comparison: &'a Comparison,
    #[doc(hidden)]
    pub bracket: &'a Bracket,
    #[doc(hidden)]
    pub now_ms: i64,
    #[doc(hidden)]
    pub rearmed: Option<&'a Interruption>,
}

#[doc(hidden)]
pub fn short_commit(commit: &str) -> &str {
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

fn verdict_clause(row: &CadenceRow, kind: LaneVerdict) -> String {
    match kind {
        LaneVerdict::PerTest if row.failed() == 0 => format!("all {} passed", thousands(row.ran())),
        LaneVerdict::PerTest => format!("{} failed", thousands(row.failed())),
        LaneVerdict::Exit if row.verdict_passed => "passed".to_string(),
        LaneVerdict::Exit => format!("failed (exit {})", row.exit_code),
    }
}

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

type FailureGroups<'a> = Vec<(&'a str, Vec<&'a str>)>;

fn sorted_groups<'a>(groups: BTreeMap<&'a str, Vec<&'a str>>) -> FailureGroups<'a> {
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then(a.0.cmp(b.0)));
    groups
}

fn group_size(groups: &[(&str, Vec<&str>)]) -> usize {
    groups.iter().map(|(_, tests)| tests.len()).sum()
}

#[derive(Debug)]
struct HostConditionGroup<'a> {
    cause: HostCause,
    tests: Vec<&'a str>,
}

#[derive(Debug)]
enum HostCause {
    Error(&'static HostCondition),
    Stall(StallWindow),
}

#[derive(Debug)]
struct StallWindow {
    from_ms: i64,
    to_ms: i64,
    together: Option<(i64, i64)>,
    bounded: usize,
    refused: usize,
}

impl HostConditionGroup<'_> {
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

    fn order(&self) -> (std::cmp::Reverse<usize>, bool, &'static str, i64) {
        let size = std::cmp::Reverse(self.tests.len());
        match &self.cause {
            HostCause::Error(condition) => (size, false, condition.face, 0),
            HostCause::Stall(window) => (size, true, "", window.from_ms),
        }
    }
}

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

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct RowDiff<'a> {
    host_conditions: Vec<HostConditionGroup<'a>>,
    newly_red: FailureGroups<'a>,
    newly_green: Vec<&'a str>,
    first_red: FailureGroups<'a>,
    first_green: Vec<&'a str>,
    removed: Vec<&'a str>,
    red_now_skipped: usize,
    newly_skipped: Vec<&'a str>,
    still_red: usize,
    shared_still_red: Vec<SharedRed<'a>>,
    #[doc(hidden)]
    pub audit_newly_red: Vec<&'a str>,
    #[doc(hidden)]
    pub audit_newly_green: Vec<&'a str>,
    #[doc(hidden)]
    pub audit_still_red: usize,
}

fn audit_state(row: &CadenceRow) -> Option<bool> {
    row.plan_audit.as_ref().map(|audit| audit.evaluated)
}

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

#[derive(Debug)]
struct SharedRed<'a> {
    condition: &'static HostCondition,
    tests: Vec<&'a str>,
    elsewhere: Option<&'a CadenceRow>,
}

fn failed_on(row: &CadenceRow, test: &str, condition: &HostCondition) -> bool {
    matches!(
        row.tests.get(test),
        Some(TestOutcome::Failed(Failure {
            host_condition: Some(other),
            ..
        })) if other.face == condition.face
    )
}

#[doc(hidden)]
pub fn same_configuration_for_host_inference(current: &CadenceRow, other: &CadenceRow) -> bool {
    !matches!(
        current.governing_revision,
        Some(ConfigRevision::WorkspaceCommit { .. })
    ) || current.governing_revision == other.governing_revision
}

#[doc(hidden)]
pub fn row_diff<'a>(current: &'a CadenceRow, comparison: &'a Comparison) -> RowDiff<'a> {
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

fn passed_in(row: &CadenceRow, test: &str) -> Option<bool> {
    match row.tests.get(test)? {
        TestOutcome::Passed => Some(true),
        TestOutcome::Failed(_) => Some(false),
        TestOutcome::Skipped => None,
    }
}

#[derive(Debug, Default)]
struct HostCensus<'a> {
    red_here: Vec<&'a str>,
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

#[doc(hidden)]
pub fn render_basis(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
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

fn render_uncompared(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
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

#[doc(hidden)]
pub fn render_report(report: &CadenceReport<'_>) -> String {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn cadence_db(temp: &tempfile::TempDir) -> LocalDb {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn count_rows(db: &LocalDb, sql: &str) -> i64 {
    db.query_all(sql, (), |row| row.i64(0)).await.unwrap()[0]
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn notifying_orchestrator(root: &tempfile::TempDir) -> (Orchestrator, Arc<LocalDb>) {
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
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_process(cairn_core_base::services::testing::RecordingProcessSpawner::new())
                .build(),
        ),
        root.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    (orch, db)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn row(id: &str, commit: &str, ran_at_ms: i64, tests: &[(&str, TestOutcome)]) -> CadenceRow {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const HOUR: i64 = 60 * 60 * 1000;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn tip(project_id: &str, commit: &str) -> Tip {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn linux_lane() -> CadenceLane {
    CadenceLane {
        compile_evidence: false,
        check: "rust-tests".into(),
        platform: "linux".into(),
        notify: "testing".into(),
        verdict: LaneVerdict::PerTest,
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn compile_row(id: &str, tail: &str) -> CadenceRow {
    let mut row = row(id, "cccccccccccccccccccc", HOUR, &[]);
    row.exit_code = 101;
    row.verdict_passed = false;
    row.output_tail = tail.to_string();
    row
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn keyed_row(db: &LocalDb, id: &str, commit: &str, cadence: &str, selection: &str) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fleet::DrainProjectionFleetExt as _;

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

    #[derive(Clone, Copy, Debug)]
    enum Landing {
        HistoricalQueue,
        MainRun,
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
        match landing {
            Landing::HistoricalQueue => {
                keyed_row(db, "mq", "tip", RETIRED_CANDIDATE_CADENCE, "full").await
            }
            Landing::MainRun => keyed_row(db, "main-run", "tip", "main", "full").await,
            Landing::Review => keyed_row(db, "review-run", "tip", "review", "full").await,
            Landing::Manual => keyed_row(db, "manual-run", "tip", "manual", "full").await,
        }
    }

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
            LaneAttempt::CoolingDown => panic!("fixture has no cooldown"),
            LaneAttempt::Deferred => {
                assert_eq!(dispatched, Vec::new(), "{reason:?}: deferred");
                Decision::Deferred
            }
            LaneAttempt::Verdict(verdict, attempted) => {
                assert_eq!(attempted.inputs.as_deref(), Some("inputs"), "{reason:?}");
                assert!(!verdict.is_complete() && verdict.row().is_none());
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
                        retry: true,
                        inputs: "inputs".into(),
                    }],
                    "{reason:?}"
                );
                Decision::Ran
            }
        }
    }

    #[tokio::test]
    async fn cadence_ignores_historical_queue_rows_and_independent_pass_requires_main() {
        use Decision::{Covered, Ran};
        let merge = Reason::from(Trigger::Merge);
        let backstop = Reason::from(Trigger::ScheduledBackstop);
        let absorbed = Reason {
            trigger: Trigger::Merge,
            independent: true,
        };
        let covered = |id: &str| Covered(id.to_string());
        for (landing, ordinary) in [
            (Landing::HistoricalQueue, Ran),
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
        let posted_in_full = before
            .iter()
            .any(|(content, _)| content.contains("MAIN CADENCE DID NOT COMPLETE"));
        assert_eq!(
            urgency.as_deref() == Some("passive"),
            posted_in_full,
            "{content}"
        );
    }
}
