//! Whether a node's check lanes have stopped moving, and what they stopped on.
//!
//! One predicate, shared by the two surfaces that ask it: the `waitFor`
//! condition an agent parks its turn on (cairn-mcp's `handlers::owned_wait`),
//! and the elective `checks` wake it subscribes to instead when its turn is
//! otherwise complete ([`crate::orchestrator::wakes`]). Both need the same
//! answer, and an orchestrator that merges on one and is woken by the other must
//! not be told two different things about the same node.
//!
//! Settling is not the same as passing. A lane can stop moving without ever
//! producing a verdict -- a wave withdrawn for a resolved issue, a host restart
//! mid-suite, a check suppressed after repeated infrastructure failures, a tree
//! identical to its base that runs nothing at all. Those are terminal states
//! too, and a waiter told to keep waiting for them waits forever. So settlement
//! includes them and NAMES them, rather than implying a verdict is still coming.

use crate::execution::checks_status::{
    format_status_annotation, main_only_notice, main_only_rollup, node_check_statuses,
    node_retirement, platform_gaps_for_job, unverified_words, NodeCheckState, NodeCheckStatus,
    RetiredNode,
};
use crate::execution::platform_gaps::{notice_lines, LaneVerdict, PlatformGap};

/// How long a settled snapshot waits for its platform gaps. They enrich the
/// notice and never delay it: a read that outlasts this still finishes in the
/// background and is remembered for the next snapshot.
const PLATFORM_GAP_BOUND: std::time::Duration = std::time::Duration::from_secs(3);
use crate::messages::delivery::HeadTurn;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

/// How long a verdictless reading must hold before it is believed.
///
/// A turn's completion and the arming of its check wave are two steps of one
/// synchronous hook, not one atomic act: the turn row reads `completed` for as
/// long as it takes `spawn_turn_end_checks` to run its topology and
/// launchability queries and claim the single-flight slot. A poll landing in
/// that window sees an idle node with no wave in flight -- indistinguishable, on
/// state alone, from a node whose wave died. Believing it at once would report
/// every lane as verdictless at exactly the moment they were all about to run.
///
/// The dwell is paid only by the ambiguous reading. A node whose lanes all hold
/// real verdicts settles the instant it is observed, because nothing about that
/// reading is racy.
pub(crate) const VERDICTLESS_DWELL_MS: i64 = 10_000;

/// What a node's watched check lanes are doing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Settlement {
    /// Nothing is going to change these lanes further. `verdictless` names the
    /// lanes that stopped without ever producing a verdict.
    Settled { verdictless: Vec<String> },
    /// Something is still expected to move them.
    Moving(Moving),
}

/// Why a node has not settled, in the terms an agent reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Moving {
    /// Lanes executing right now.
    pub(crate) running: Vec<String>,
    /// Lanes holding no verdict that a wave is still expected to produce.
    pub(crate) awaiting: Vec<String>,
    /// One sentence naming what is still to happen.
    pub(crate) reason: String,
    /// The node's own turn is unfinished, so its lanes are not the only thing
    /// holding the reading open.
    pub(crate) waiting_on_turn: bool,
}

impl Moving {
    /// Nothing holds these lanes open but placement: no lane is executing,
    /// the node is not working, and the lanes still owed have not been taken
    /// by any machine. A wait parked on this reading is waiting on capacity.
    pub(crate) fn only_awaiting_placement(&self) -> bool {
        self.running.is_empty() && !self.waiting_on_turn && !self.awaiting.is_empty()
    }
}

impl Settlement {
    pub(crate) fn is_settled(&self) -> bool {
        matches!(self, Settlement::Settled { .. })
    }
}

/// Classify one snapshot of a node's watched lanes.
///
/// Pure and total, so every state it can report is reachable in a test without a
/// repository, a wave, or a live agent. `statuses` is already narrowed to the
/// watched lanes, which is the whole of the per-suite form: waiting on one suite
/// is waiting on a node whose lane set happens to have one member.
///
/// The order of the arms is the order of certainty. A running lane is the most
/// concrete thing that can be said. A live turn is next: a node still working is
/// still changing the tree its lanes describe, so even an all-green reading of
/// it is a verdict about a tree that is about to be replaced -- merging on that
/// would race the agent's next commit. Only when neither holds does the absence
/// of a wave mean the lanes have stopped.
///
/// `turn` is the node's turn as the reader sees it, not necessarily as stored.
/// A turn parked on the reader's own task chain ([`parked_on_waiter`]), or the
/// reader's own turn, cannot commit until the reader returns, so for that
/// reader it is idle: read as stored, the two would wait on each other forever.
pub(crate) fn classify(
    statuses: &[NodeCheckStatus],
    turn: HeadTurn,
    wave_in_flight: bool,
) -> Settlement {
    let named = |state: NodeCheckState| -> Vec<String> {
        statuses
            .iter()
            .filter(|status| status.state == state)
            .map(|status| status.name.clone())
            .collect()
    };
    let running = named(NodeCheckState::Running);
    let pending = named(NodeCheckState::Pending);

    if !running.is_empty() {
        let reason = format!(
            "{} still executing",
            plural_lanes(running.len(), "lane is", "lanes are")
        );
        return Settlement::Moving(Moving {
            running,
            awaiting: pending,
            reason,
            waiting_on_turn: turn.mid_work_reason().is_some(),
        });
    }
    if let Some(mid_work) = turn.mid_work_reason() {
        return Settlement::Moving(Moving {
            running,
            awaiting: pending,
            reason: format!("the node has not finished its turn: {mid_work}"),
            waiting_on_turn: true,
        });
    }
    // A wave in flight holds open only the lanes it might still produce, which
    // is what makes the per-suite form work: a wait narrowed to one suite that
    // has already returned its verdict is answered NOW, even while unrelated
    // lanes of the same wave keep running. Treating the node-wide flag as
    // moving unconditionally would park such a wait until the whole wave ended,
    // which is the whole-node answer wearing the per-suite form's name.
    if wave_in_flight && !pending.is_empty() {
        return Settlement::Moving(Moving {
            running,
            awaiting: pending,
            reason: "a check wave is in flight and has not selected these lanes yet".to_string(),
            waiting_on_turn: false,
        });
    }
    Settlement::Settled {
        verdictless: pending,
    }
}

fn plural_lanes(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

/// A node's watched lanes and what they are doing, taken together.
#[derive(Debug, Clone)]
pub struct ChecksSnapshot {
    /// The watched lanes, in the order the `/checks` resource renders them.
    pub(crate) statuses: Vec<NodeCheckStatus>,
    pub(crate) settlement: Settlement,
    pub(crate) terminal_reason: Option<String>,
    /// The terminal state of the node's current review wave (`completed`,
    /// `cancelled`, `withdrawn`, `skipped`, `failed`, ...); `None` while it is
    /// moving or when the node never had one.
    pub(crate) wave_state: Option<String>,
    /// Set once the node's issue has resolved and its branch retired. Its lanes
    /// are then the ones recorded for its last planned head, and nothing will
    /// move them again.
    pub(crate) retired: Option<Retirement>,
    /// The change's platform-gated code ([`crate::execution::platform_gaps`]),
    /// read for a settled whole-node snapshot only, since nothing renders it
    /// before the lanes settle.
    pub(crate) platform_gaps: Vec<PlatformGap>,
}

/// How a node stopped being a place lanes can run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Retirement {
    /// The issue's terminal status: `merged` or `closed`.
    pub(crate) outcome: String,
    /// The head the lanes were recorded for. `None` when the node retired before
    /// any review wave recorded a plan, so there are no lanes on record.
    pub(crate) head: Option<String>,
}

impl From<&RetiredNode> for Retirement {
    fn from(retired: &RetiredNode) -> Self {
        Self {
            outcome: retired.outcome.clone(),
            head: retired.head().map(ToString::to_string),
        }
    }
}

impl ChecksSnapshot {
    /// Whether the node retired before its lanes all answered: either a lane
    /// was still owed a verdict when its branch went, or no wave ever recorded a
    /// plan for it, so there are no lanes on record at all.
    fn retired_unsettled(&self) -> bool {
        let Some(retired) = &self.retired else {
            return false;
        };
        retired.head.is_none()
            || matches!(
                &self.settlement,
                Settlement::Settled { verdictless } if !verdictless.is_empty()
            )
    }

    /// How a wait on these lanes resolved. `settled` when they stopped with
    /// every verdict in, whether or not the node has since retired; a node that
    /// retired first resolves as `merged_before_settlement` or
    /// `closed_before_settlement`, with each lane at its last state.
    pub(crate) fn outcome(&self) -> String {
        match &self.retired {
            Some(retired) if self.retired_unsettled() => {
                format!("{}_before_settlement", retired.outcome)
            }
            _ => "settled".to_string(),
        }
    }

    /// One sentence on a retired node: how it retired and which head its lanes
    /// are for. `None` for a node still live.
    pub(crate) fn retirement_note(&self) -> Option<String> {
        let retired = self.retired.as_ref()?;
        let outcome = &retired.outcome;
        let Some(head) = retired.head.as_deref() else {
            return Some(format!(
                "This node was {outcome} before any review wave recorded a plan, so no lanes \
                 are on record for the head it was {outcome} at."
            ));
        };
        let head = &head[..head.len().min(12)];
        Some(if self.retired_unsettled() {
            format!(
                "This node was {outcome} while lanes for its head {head} still owed a verdict. \
                 Its branch is retired, so nothing will run them; each lane shows its last state."
            )
        } else {
            format!("This node was {outcome}; these are the verdicts recorded for its last head, {head}.")
        })
    }

    /// One sentence on how the node's review wave ended when it ended without
    /// answering for its head: cancelled (a merge, a newer commit, a user),
    /// withdrawn before it ran, skipped because nothing applied, or failed.
    /// `None` for a wave that completed, one still moving, or no wave at all.
    pub(crate) fn wave_ending(&self) -> Option<String> {
        let state = self.wave_state.as_deref()?;
        let verb = match state {
            "completed" | "cache_covered" => return None,
            "cancelled" => "was cancelled".to_string(),
            "withdrawn" => "was withdrawn before it ran".to_string(),
            "skipped" => "was skipped".to_string(),
            "failed" => "failed".to_string(),
            other => format!("ended {}", other.replace('_', " ")),
        };
        Some(match self.terminal_reason.as_deref() {
            Some(reason) if reason != state => format!("The review wave {verb}: {reason}."),
            _ => format!("The review wave {verb}."),
        })
    }

    /// What makes this settlement the settlement it is (tenet 974): every lane
    /// that holds a verdict, by suite, with that verdict and the observation it
    /// projects (an observation is recorded for one sealed tree, so it names
    /// the tree the lanes describe); for a verdictless settlement, the suites
    /// that produced none and the terminal reason; and the head a retired node
    /// was recorded at. Sorted, so the same settlement reads the same whoever
    /// routes it. A new actionable verdict on the same tree is a new identity;
    /// the same settlement routed again by another caller is not.
    pub(crate) fn settlement_identity(&self) -> String {
        let mut lanes: Vec<String> = self
            .statuses
            .iter()
            .filter(|status| status.state != NodeCheckState::Pending)
            .map(|status| {
                format!(
                    "{}={:?}@{}",
                    status.name,
                    status.state,
                    status.observation_id.as_deref().unwrap_or("-")
                )
            })
            .collect();
        lanes.sort();
        let mut verdictless = match &self.settlement {
            Settlement::Settled { verdictless } => verdictless.clone(),
            Settlement::Moving(_) => Vec::new(),
        };
        verdictless.sort();
        let reason = if verdictless.is_empty() {
            ""
        } else {
            self.terminal_reason.as_deref().unwrap_or("")
        };
        let head = self
            .retired
            .as_ref()
            .and_then(|retired| retired.head.as_deref())
            .unwrap_or("");
        format!(
            "lanes[{}] verdictless[{}] reason[{reason}] retired[{head}]",
            lanes.join(","),
            verdictless.join(",")
        )
    }

    /// The one word an orchestrator branches on.
    ///
    /// Neither `incomplete` nor `not_applicable` is folded into a verdict: a
    /// lane that never ran is not a pass, and calling it a failure would send an
    /// agent hunting for a red suite that does not exist. The distinction earns
    /// its keep hardest at single-suite granularity, where "did rust-tests
    /// pass?" answered `passed` by a lane the impact gate excluded is simply a
    /// false statement about a suite that never ran.
    pub(crate) fn verdict(&self) -> &'static str {
        let verdictless = match &self.settlement {
            Settlement::Settled { verdictless } => !verdictless.is_empty(),
            Settlement::Moving(_) => return "moving",
        };
        // A node that retired with no lanes on record has an empty lane set
        // because nothing was recorded, not because nothing applied. Reading
        // that as a pass would vouch for a head no lane ever answered.
        if self
            .retired
            .as_ref()
            .is_some_and(|retired| retired.head.is_none())
        {
            return "incomplete";
        }
        let any = |state: NodeCheckState| self.statuses.iter().any(|s| s.state == state);
        if any(NodeCheckState::Failed) {
            "failed"
        } else if self.all_review_lanes_compile_held() {
            "held"
        } else if verdictless {
            "incomplete"
        } else if any(NodeCheckState::Unverified) {
            "unverified"
        } else if !any(NodeCheckState::Passed)
            && (any(NodeCheckState::NotApplicable) || any(NodeCheckState::Unsupported))
        {
            // A lane this build cannot run vouches for nothing, so a node whose
            // only lanes are such never reads as passed.
            "not_applicable"
        } else {
            "passed"
        }
    }

    pub(crate) fn all_review_lanes_compile_held(&self) -> bool {
        let mut lanes = self.statuses.iter().filter(|status| {
            status.when == "review"
                && !matches!(
                    status.state,
                    NodeCheckState::NotApplicable | NodeCheckState::Unsupported
                )
        });
        lanes.next().is_some_and(NodeCheckStatus::is_compile_held)
            && lanes.all(NodeCheckStatus::is_compile_held)
    }

    /// A one-line tally of the watched lanes, for the resume's headline. A node
    /// that retired with no lanes on record says so in their place.
    pub(crate) fn tally(&self) -> String {
        if let Some(retired) = self
            .retired
            .as_ref()
            .filter(|retired| retired.head.is_none())
        {
            return format!("{} before any review wave recorded a plan", retired.outcome);
        }
        let count = |state: NodeCheckState| {
            self.statuses
                .iter()
                .filter(|status| status.state == state)
                .count()
        };
        let held = self
            .statuses
            .iter()
            .filter(|status| status.is_compile_held())
            .count();
        let mut parts = Vec::new();
        for (count, label) in [
            (count(NodeCheckState::Passed), "passed"),
            (count(NodeCheckState::Failed), "failed"),
            (
                count(NodeCheckState::Unverified).saturating_sub(held),
                "unverified",
            ),
            (held, "held"),
            (count(NodeCheckState::NotApplicable), "not applicable"),
            (count(NodeCheckState::Unsupported), "need a newer Cairn"),
            (count(NodeCheckState::Running), "running"),
            (count(NodeCheckState::Pending), "no verdict"),
        ] {
            if count > 0 {
                parts.push(format!("{count} {label}"));
            }
        }
        if parts.is_empty() {
            return "no check lanes".to_string();
        }
        parts.join(", ")
    }

    /// The watched lanes as the resume inlines them, in the order a reader
    /// acts on them: lanes that need attention (failed, unverified, running,
    /// no verdict), then passed lanes, one line each with their detail; then
    /// the lanes that did not run, one line per reason.
    ///
    /// Deliberately terse next to the `/checks` resource's own render: a resume
    /// carries the shape of the answer and the URI to read for the rest, not a
    /// suite's output. Lanes whose only account is a shared state and
    /// annotation are rolled up by it, so a reason shared by a whole wave (a
    /// conflict with base that stopped every lane) or a remedy shared by a
    /// dozen main-only lanes is said once; a lane that says anything more (a
    /// citation, test counts, a base attribution) keeps its own line.
    ///
    /// `stated_reason` is the reason the caller's own text says elsewhere (the
    /// wave's terminal reason). A rolled-up line whose annotation carries it
    /// leaves it out, and the account says so, so the caller can lead with it.
    pub(crate) fn lane_account(&self, stated_reason: Option<&str>) -> LaneAccount {
        let stated = stated_reason
            .map(|reason| reason.trim().trim_end_matches('.').to_lowercase())
            .filter(|reason| !reason.is_empty());
        let verdictless: &[String] = match &self.settlement {
            Settlement::Settled { verdictless } => verdictless,
            Settlement::Moving(_) => &[],
        };
        let mut attention = Vec::new();
        let mut passed = Vec::new();
        let mut not_run = Vec::new();
        let mut main_only: Vec<&str> = Vec::new();
        let mut excluded: Vec<&str> = Vec::new();
        for status in &self.statuses {
            let annotation = format_status_annotation(status);
            if status.state == NodeCheckState::NotApplicable && status.base_attribution.is_none() {
                let main_notice = main_only_notice(&status.name);
                match annotation.as_deref() {
                    Some(notice) if status.when == "main" && notice == main_notice => {
                        main_only.push(&status.name);
                        continue;
                    }
                    None if status.when != "handoff" => {
                        excluded.push(&status.name);
                        continue;
                    }
                    _ => {}
                }
            }
            let entry = LaneEntry {
                name: &status.name,
                state: self.state_label(status),
                groupable: !has_own_detail(status),
                line: self.lane_line(status, annotation.clone()),
                annotation,
            };
            match status.state {
                NodeCheckState::Passed => passed.push(entry),
                NodeCheckState::NotApplicable | NodeCheckState::Unsupported => not_run.push(entry),
                NodeCheckState::Failed
                | NodeCheckState::Unverified
                | NodeCheckState::Running
                | NodeCheckState::Pending => attention.push(entry),
            }
        }
        let mut account = LaneAccount::default();
        let mut attention =
            group_lane_entries(attention, stated.as_deref(), verdictless, &mut account);
        let passed = group_lane_entries(passed, stated.as_deref(), verdictless, &mut account);
        let mut not_run = group_lane_entries(not_run, stated.as_deref(), verdictless, &mut account);
        if !main_only.is_empty() {
            not_run.insert(0, format!("- {}", main_only_rollup(&main_only)));
        }
        // Code no branch lane compiled leads what did not run: it is the one
        // entry here that names a request the agent can make now.
        let gaps = self.platform_gap_lines();
        let gap_count = gaps.len();
        not_run.splice(0..0, gaps);
        if !excluded.is_empty() {
            let at = gap_count + usize::from(!main_only.is_empty());
            not_run.insert(
                at,
                format!(
                    "- not applicable to this diff ({}): {}",
                    excluded.len(),
                    excluded.join(", ")
                ),
            );
        }
        attention.extend(passed);
        attention.extend(not_run);
        account.lines = attention;
        account
    }

    /// The platform gaps' lines, each file answered by a verdict on this head
    /// from one of its own lanes, which a check request for it records.
    fn platform_gap_lines(&self) -> Vec<String> {
        let verdict = |lane: &str| {
            self.statuses
                .iter()
                .find(|status| {
                    status.name == lane
                        && matches!(
                            status.state,
                            NodeCheckState::Passed | NodeCheckState::Failed
                        )
                })
                .map(|status| LaneVerdict {
                    state: status.state.settled_label().to_string(),
                    citation: status.citation_suffix(),
                })
        };
        self.platform_gaps
            .iter()
            .flat_map(|gap| notice_lines(gap, &verdict))
            .collect()
    }

    /// The bracketed state a lane line shows.
    fn state_label(&self, status: &NodeCheckStatus) -> &'static str {
        if status.is_compile_held() {
            "held"
        } else if self.settlement.is_settled() {
            status.state.settled_label()
        } else {
            match status.state {
                NodeCheckState::Pending => "pending",
                state => state.settled_label(),
            }
        }
    }

    /// One lane on its own line: name, state, annotation, and the citation of
    /// the observation its verdict came from.
    fn lane_line(&self, status: &NodeCheckStatus, annotation: Option<String>) -> String {
        let state = self.state_label(status);
        let citation = status.citation_suffix();
        let line = match annotation {
            // A green its run disowned reads in the words every surface uses.
            Some(annotation) if state == "unverified" => format!(
                "- {}: {}{citation}",
                status.name,
                unverified_words(Some(&annotation))
            ),
            Some(annotation) => format!("- {} [{state}] {annotation}{citation}", status.name),
            None => format!("- {} [{state}]{citation}", status.name),
        };
        // The buckets themselves are on `/checks`; the resume carries the row
        // they were compared against and the headline of what it observed.
        let mut line = match &status.base_attribution {
            Some(attribution) => format!(
                "{line}; against {}: {}",
                attribution.compared(),
                attribution.headline()
            ),
            None => line,
        };
        // An unverified lint lane lists what its tree holds beneath it, so a
        // reader can see whether the branch's own files are among it.
        if let Some(findings) = &status.lint_findings {
            for finding in findings.lines(status.citation.as_deref()) {
                line.push_str(&format!("\n  - {finding}"));
            }
        }
        line
    }
}

/// The fewest lanes sharing one account that are said on one line. Two lanes
/// on their own lines are no harder to read than one line naming both.
const LANE_GROUP_MIN: usize = 3;

/// The lane lines a resume inlines, and what they already said.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LaneAccount {
    pub(crate) lines: Vec<String>,
    /// A rolled-up line left out the stated reason its lanes carry, so the
    /// caller must say it, once, ahead of the lines.
    pub(crate) reason_folded: bool,
    /// Every verdictless lane is named on one rolled-up line, so a second list
    /// of their names would repeat it.
    pub(crate) verdictless_grouped: bool,
}

/// Whether a lane's line says something of its own beyond its state and
/// annotation: the observation it cites, test counts, what the base saw, or
/// the findings an unverified lint lane lists.
fn has_own_detail(status: &NodeCheckStatus) -> bool {
    status.citation.is_some()
        || status.base_attribution.is_some()
        || status.lint_findings.is_some()
        || status.passed.is_some()
        || status.failed.is_some()
        || status.skipped.is_some()
}

/// One lane of a bucket, before lanes that share an account are rolled up.
struct LaneEntry<'a> {
    name: &'a str,
    state: &'static str,
    annotation: Option<String>,
    /// The lane's line says nothing beyond its state and annotation.
    groupable: bool,
    line: String,
}

/// Roll up a bucket's lanes that share a state and annotation and say nothing
/// else, keeping the bucket's order: a rolled-up line stands where its first
/// lane would have.
fn group_lane_entries(
    entries: Vec<LaneEntry<'_>>,
    stated: Option<&str>,
    verdictless: &[String],
    account: &mut LaneAccount,
) -> Vec<String> {
    let mut used = vec![false; entries.len()];
    let mut lines = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        if used[index] {
            continue;
        }
        let members: Vec<usize> = if entry.groupable {
            (index..entries.len())
                .filter(|&other| {
                    !used[other]
                        && entries[other].groupable
                        && entries[other].state == entry.state
                        && entries[other].annotation == entry.annotation
                })
                .collect()
        } else {
            vec![index]
        };
        if members.len() < LANE_GROUP_MIN {
            used[index] = true;
            lines.push(entry.line.clone());
            continue;
        }
        for &member in &members {
            used[member] = true;
        }
        let names: Vec<&str> = members.iter().map(|&member| entries[member].name).collect();
        if !verdictless.is_empty()
            && verdictless
                .iter()
                .all(|name| names.contains(&name.as_str()))
        {
            account.verdictless_grouped = true;
        }
        let annotation = entry.annotation.as_deref().filter(|annotation| {
            let carries_stated =
                stated.is_some_and(|stated| annotation.to_lowercase().contains(stated));
            account.reason_folded |= carries_stated;
            !carries_stated
        });
        let head = format!(
            "- {} lanes [{}]: {}",
            names.len(),
            entry.state,
            names.join(", ")
        );
        lines.push(match annotation {
            Some(annotation) => format!("{head}. {annotation}"),
            None => head,
        });
    }
    lines
}

/// Take a node's settlement snapshot: its lane statuses, narrowed to `suite`
/// when one is named, plus the classification of what they are doing.
///
/// `Err` means the question itself does not resolve -- an unknown job, a node
/// with no resolvable check contract, a suite the node does not configure. The
/// arming path surfaces that as a refusal; a poll loop that has already armed
/// treats it as a transient and keeps waiting, since a momentarily unreadable
/// repository says nothing about whether the lanes settled.
///
/// A node whose issue has resolved is never `Err` for want of a branch: its
/// lanes are the ones recorded for its last planned head, and one that retired
/// before any wave recorded a plan answers with no lanes and its retirement.
pub async fn node_checks_settlement(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
) -> Result<ChecksSnapshot, String> {
    node_checks_settlement_reading(orch, job_id, suite, TurnReading::Live).await
}

/// How a settlement snapshot reads the node's own turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnReading {
    /// A turn in progress holds the lanes open: the node may still commit.
    Live,
    /// The reader is the node itself, waiting on its own lanes from inside the
    /// turn it parks. That turn cannot commit while it waits, so it is read as
    /// idle; read live it would hold the wait open forever.
    OwnWaiter,
}

/// How many task generations [`parked_on_waiter`] walks before giving up.
/// Delegation chains are a few deep; this only stops a corrupt cycle.
const DELEGATION_DEPTH_BOUND: usize = 32;

/// Whether node `target` is parked on `waiter`: every hop of `waiter`'s
/// `jobs.parent_job_id` chain up to `target` is a live blocking dependency
/// ([`blocked_on`]), so `target` cannot commit until `waiter` returns. A
/// chain with any hop that is not one (a background task, a parent steered
/// off its wait, a parent parked on an approval, a question, a provider limit
/// or another wait) is not this, because the jobs above that hop resume
/// without `waiter`. An unreadable link reads as no.
pub(crate) async fn parked_on_waiter(orch: &Orchestrator, target: &str, waiter: &str) -> bool {
    if waiter == target {
        return false;
    }
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, target).await else {
        return false;
    };
    let mut child = waiter.to_string();
    for _ in 0..DELEGATION_DEPTH_BOUND {
        let parent = db
            .query_opt(
                "SELECT parent_job_id FROM jobs WHERE id=?1",
                (child.clone(),),
                |row| row.opt_text(0),
            )
            .await
            .ok()
            .flatten()
            .flatten();
        let Some(parent) = parent else {
            return false;
        };
        if !blocked_on(&db, &parent, &child).await {
            return false;
        }
        if parent == target {
            return true;
        }
        child = parent;
    }
    false
}

/// Whether `parent`'s head turn is yielded on its sub-agent tasks
/// (`dependency_wait`) and one of the blocking (non-background) packets that
/// turn spawned is `child`.
async fn blocked_on(db: &cairn_core_base::storage::LocalDb, parent: &str, child: &str) -> bool {
    let parked = db
        .query_opt(
            "SELECT j.execution_id, t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
              WHERE j.id = ?1 AND t.state = 'yielded' AND t.yield_reason = 'dependency_wait'",
            (parent.to_string(),),
            |row| Ok((row.opt_text(0)?, row.text(1)?)),
        )
        .await
        .ok()
        .flatten();
    let Some((Some(execution_id), anchor)) = parked else {
        return false;
    };
    cairn_workflow::delegated_packets::list_db(db, &execution_id)
        .await
        .is_ok_and(|packets| {
            packets.iter().any(|packet| {
                packet.parent_job_id == parent
                    && packet.parent_turn_id.as_deref() == Some(anchor.as_str())
                    && !packet.background
                    && packet.result_artifact_job_id.as_deref() == Some(child)
            })
        })
}

/// [`node_checks_settlement`] read by another job, `waiter`, with whether the
/// node's turn was read as idle because it is parked on `waiter`'s task chain
/// ([`parked_on_waiter`]). Read live it would leave each waiting on the other
/// (journal 1498); any other unfinished turn holds the lanes open as usual.
pub async fn node_checks_settlement_for_waiter(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    waiter: &str,
) -> Result<(ChecksSnapshot, bool), String> {
    settlement_snapshot(orch, job_id, suite, TurnReading::Live, Some(waiter)).await
}

/// [`node_checks_settlement`] with the node's own turn read as `reading` says.
pub async fn node_checks_settlement_reading(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    reading: TurnReading,
) -> Result<ChecksSnapshot, String> {
    settlement_snapshot(orch, job_id, suite, reading, None)
        .await
        .map(|(snapshot, _)| snapshot)
}

async fn settlement_snapshot(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    reading: TurnReading,
    waiter: Option<&str>,
) -> Result<(ChecksSnapshot, bool), String> {
    let retired = node_retirement(orch, job_id).await;
    let lanes_on_record = retired
        .as_ref()
        .is_none_or(|retired| retired.plan.is_some());
    let statuses = match node_check_statuses(orch, job_id).await {
        Some(statuses) => statuses,
        None if !lanes_on_record => Vec::new(),
        None => {
            return Err(
                "this node has no resolvable check contract (no worktree, recipe \
                 node, or .cairn/config.yaml at its head)"
                    .to_string(),
            )
        }
    };
    let statuses = match suite {
        None => statuses,
        // Which suites the node configured went unrecorded with its plan, so a
        // named one cannot be told apart from a misspelling. Its answer is the
        // retirement either way.
        Some(_) if !lanes_on_record => statuses,
        Some(suite) => {
            let matched: Vec<NodeCheckStatus> = statuses
                .iter()
                .filter(|status| status.name == suite)
                .cloned()
                .collect();
            if matched.is_empty() {
                // A retired node lists only the lanes its last wave planned,
                // so a suite its head declared can be missing from them. That
                // is not a misspelling: nothing was recorded for it.
                if retired
                    .as_ref()
                    .and_then(|retired| retired.plan.as_ref())
                    .is_some_and(|plan| plan.checks.contains_key(suite))
                {
                    return Err(format!(
                        "'{suite}' was configured at this node's last head, but its last review \
                         wave did not plan it, so nothing was recorded for it"
                    ));
                }
                let configured = statuses
                    .iter()
                    .map(|status| status.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let configured = if configured.is_empty() {
                    "this node configures no checks".to_string()
                } else {
                    format!("configured suites: {configured}")
                };
                return Err(format!("unknown check suite '{suite}'; {configured}"));
            }
            matched
        }
    };
    // A retired node's turn can no longer change the tree its lanes describe:
    // that tree's branch is gone. Holding the wait open for the turn would wait
    // on something with no bearing on the answer.
    let mut parked_on = false;
    let turn = if retired.is_some() || reading == TurnReading::OwnWaiter {
        HeadTurn::Idle
    } else {
        let stored = crate::messages::delivery::head_turn_for_job_async(orch, job_id).await;
        match waiter {
            Some(waiter) if stored.is_self_suspended() => {
                parked_on = parked_on_waiter(orch, job_id, waiter).await;
                if parked_on {
                    HeadTurn::Idle
                } else {
                    stored
                }
            }
            _ => stored,
        }
    };
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let attempt = crate::execution::checks_turn_end::current_turn_end_attempt(&db, job_id).await?;
    let durable_moving = attempt
        .as_ref()
        .is_some_and(|attempt| durable_moving_state(&attempt.state));
    let wave_state = attempt
        .as_ref()
        .filter(|attempt| !durable_moving_state(&attempt.state))
        .map(|attempt| attempt.state.clone());
    let terminal_reason = attempt.as_ref().and_then(|attempt| {
        (!durable_moving_state(&attempt.state)).then(|| {
            attempt
                .reason
                .clone()
                .unwrap_or_else(|| attempt.state.clone())
        })
    });
    // Retirement is final even while cancellation is still unwinding the
    // attempt's durable or in-memory state.
    let wave_in_flight = retired.is_none() && (durable_moving || wave_running_here(orch, job_id));
    let settlement = classify(&statuses, turn, wave_in_flight);
    let platform_gaps = if suite.is_none() && settlement.is_settled() {
        tokio::time::timeout(
            PLATFORM_GAP_BOUND,
            platform_gaps_for_job(orch, job_id, None),
        )
        .await
        .unwrap_or_else(|_| {
            log::debug!("node {job_id}: platform gaps unread within {PLATFORM_GAP_BOUND:?}");
            Vec::new()
        })
    } else {
        Vec::new()
    };
    Ok((
        ChecksSnapshot {
            statuses,
            settlement,
            terminal_reason,
            wave_state,
            retired: retired.as_ref().map(Retirement::from),
            platform_gaps,
        },
        parked_on,
    ))
}

/// A turn-end or write wave of the node running in this process.
fn wave_running_here(orch: &Orchestrator, job_id: &str) -> bool {
    orch.turn_end_checks_in_flight(job_id) || orch.write_checks_in_flight(job_id)
}

/// Whether a check wave of the node is in flight: a turn-end or write wave
/// running here, or a review attempt durably requested and not yet ended. A
/// `deferred` attempt is not in flight: it waits on the node's own turn.
pub async fn wave_in_flight(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    if wave_running_here(orch, job_id) {
        return Ok(true);
    }
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let attempt = crate::execution::checks_turn_end::current_turn_end_attempt(&db, job_id).await?;
    Ok(attempt.is_some_and(|attempt| durable_moving_state(&attempt.state)))
}

/// The attempt states in which a review wave is still expected to move its
/// lanes. `deferred` is not among them: a deferred wave is waiting on the
/// node's own work, which the turn reading already holds open.
fn durable_moving_state(state: &str) -> bool {
    matches!(
        state,
        "requested" | "claimed" | "runtime_started" | "submitted"
    )
}

/// Whether a settled reading leaves a review lane without a verdict: a lane a
/// review wave would produce if one were armed.
///
/// Write lanes are excluded on purpose. A review wave never runs them, so arming
/// one for a verdictless write lane would arm a wave that cannot answer it.
pub(crate) fn owes_a_review_wave(snapshot: &ChecksSnapshot) -> bool {
    // A retired node has no branch for a wave to check out; its verdictless
    // lanes are the ones its retirement abandoned, and that is their answer.
    if snapshot.retired.is_some() {
        return false;
    }
    let Settlement::Settled { verdictless } = &snapshot.settlement else {
        return false;
    };
    snapshot.statuses.iter().any(|status| {
        status.when == crate::config::project_settings::CheckWhen::Review.as_str()
            && verdictless.contains(&status.name)
    })
}

/// Arm a review wave for a node someone has just started waiting on, when its
/// head carries review lanes that nothing is going to produce. Returns whether
/// a wave was asked for.
///
/// This is how a DORMANT PR owner gets verdicts for a head it did not make. A
/// base advance rebases every open PR branch and arms nothing, because a wave
/// per open branch per merge spends the fleet on trees that will move again
/// before anyone reads them. The verdict matters at the moment someone waits on
/// it, so that is when it is armed. Every gate of the ordinary turn-end trigger
/// still applies — a node mid-turn arms its own wave when the turn ends, a
/// resolved issue arms nothing, and single-flight coalesces concurrent waiters
/// — and a lane whose inputs the advance did not touch is answered from reuse
/// without taking admission.
pub fn arm_wave_for_waiter(orch: &Orchestrator, job_id: &str, snapshot: &ChecksSnapshot) -> bool {
    if !owes_a_review_wave(snapshot) {
        return false;
    }
    log::info!(
        "checks waiter on job {}: review lanes hold no verdict for this head and no wave is \
         in flight; arming one",
        &job_id[..job_id.len().min(8)]
    );
    crate::orchestrator::lifecycle::spawn_review_wave_unless_in_flight(orch, job_id)
}

/// The node a checks wait or wake is aimed at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChecksTarget {
    /// The canonical `.../checks` URI, which is also the key both surfaces match
    /// on: the wait polls it and the wake routes to it.
    pub uri: String,
    pub job_id: String,
    /// The node (or `node/task`) segment, for a message that has to name what it
    /// is talking about without re-parsing the URI.
    pub label: String,
}

/// A checks ref parsed down to the node it names, before any database is asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChecksCoords {
    pub(crate) canonical: String,
    pub(crate) project: String,
    pub(crate) number: i32,
    pub(crate) exec_seq: i32,
    pub(crate) node_id: String,
    pub(crate) task_name: Option<String>,
}

/// Parse an agent-supplied checks `ref` into the node coordinates it names.
///
/// Accepts the canonical `.../checks` URI and the bare node/task URI it hangs
/// off, because an agent that has a node URI in hand should not have to know
/// which suffix this surface wants. `home` is the caller's own node URI, used to
/// expand a deictic `cairn:~` / `cairn:@` reference; pass it already resolved.
pub(crate) fn checks_coords(reference: &str, home: Option<&str>) -> Result<ChecksCoords, String> {
    use cairn_uri::{parse_uri, CairnResource};

    let reference = reference.trim();
    let expanded = if crate::resource_support::home::is_home_relative_target(reference) {
        let home = home.ok_or("a cairn:~ or cairn:@ checks ref needs a resolvable home node")?;
        crate::resource_support::home::resolve_home_relative_against(home, reference).ok_or_else(
            || format!("checks ref '{reference}' cannot be resolved against home '{home}'"),
        )?
    } else {
        reference.to_string()
    };
    let canonical = expanded.trim_end_matches('/');
    // A bare node URI is the same target as its checks collection, so it is
    // accepted and normalized rather than refused on a missing suffix.
    let canonical = match parse_uri(canonical) {
        Some(CairnResource::Node { .. }) | Some(CairnResource::Task { .. }) => {
            format!("{canonical}/checks")
        }
        _ => canonical.to_string(),
    };
    // A thread's checks is its job's, reached through the one thread mapping.
    let resolved = parse_uri(&canonical)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok());
    let (project, number, exec_seq, node_id, task_name) = match resolved {
        Some(CairnResource::NodeChecks {
            project,
            number,
            exec_seq,
            node_id,
        }) => (project, number, exec_seq, node_id, None),
        Some(CairnResource::TaskChecks {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }) => (project, number, exec_seq, node_id, Some(task_name)),
        _ => {
            return Err(format!(
                "checks ref must be a node or task checks URI \
                 (e.g. cairn://p/CAIRN/3427/1/builder/checks or cairn:~/checks); got '{reference}'"
            ))
        }
    };
    Ok(ChecksCoords {
        canonical,
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    })
}

/// Resolve an agent-supplied checks `ref` to the node and job it addresses.
pub async fn resolve_checks_target(
    orch: &Orchestrator,
    reference: &str,
    home: Option<&str>,
) -> Result<ChecksTarget, String> {
    let coords = checks_coords(reference, home)?;
    let ChecksCoords {
        canonical,
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    } = coords;
    let db = orch.db.for_project(&project).await;
    let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id(
        &db,
        &project,
        number,
        exec_seq,
        &node_id,
        task_name.as_deref(),
    )
    .await?;
    let label = match &task_name {
        None => node_id,
        Some(task_name) => format!("{node_id}/{task_name}"),
    };
    Ok(ChecksTarget {
        uri: canonical,
        job_id,
        label,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lane(name: &str, state: NodeCheckState) -> NodeCheckStatus {
        NodeCheckStatus {
            observation_id: None,
            citation: None,
            job_id: "job".to_string(),
            request_id: None,
            name: name.to_string(),
            state,
            policy: "advisory".to_string(),
            when: "review".to_string(),
            cached: None,
            duration_ms: None,
            ran_at: None,
            passed: None,
            failed: None,
            skipped: None,
            deferred: None,
            parser: None,
            complete: None,
            selection: None,
            suite_failures: None,
            failure_names: Vec::new(),
            output_tail: None,
            failure_kind: None,
            suppressed_after: None,
            executor: None,
            verified_on: None,
            notice: None,
            lint_findings: None,
            declared_unverified: None,
            progress: None,
            base_attribution: None,
            evidence: None,
            plan_audit_note: None,
        }
    }

    fn moving(settlement: &Settlement) -> &Moving {
        match settlement {
            Settlement::Moving(moving) => moving,
            Settlement::Settled { verdictless } => {
                panic!("expected a moving node, got settled with verdictless {verdictless:?}")
            }
        }
    }

    /// The whole point of the condition, and the specimen it was built from: two
    /// lanes green, two still executing. An orchestrator told this had settled
    /// would merge a PR whose tests had not finished.
    #[test]
    fn a_running_lane_is_never_settled() {
        let statuses = [
            lane("migrations", NodeCheckState::Passed),
            lane("rust-fmt", NodeCheckState::Passed),
            lane("rust-lint", NodeCheckState::Running),
            lane("rust-tests", NodeCheckState::Running),
        ];
        let settlement = classify(&statuses, HeadTurn::Idle, true);
        assert_eq!(
            moving(&settlement).running,
            vec!["rust-lint".to_string(), "rust-tests".to_string()]
        );
    }

    /// A node still working is still changing the tree its lanes describe, so an
    /// all-green reading of it is a verdict about a tree that is about to be
    /// replaced. Settling there would hand a merging orchestrator a green it
    /// would race the agent's next commit to act on.
    #[test]
    fn a_node_mid_turn_is_not_settled_even_when_every_lane_is_green() {
        let statuses = [
            lane("rust-tests", NodeCheckState::Passed),
            lane("typecheck", NodeCheckState::Passed),
        ];
        for turn in [HeadTurn::Live, HeadTurn::SelfSuspended] {
            let settlement = classify(&statuses, turn, false);
            assert!(
                moving(&settlement)
                    .reason
                    .contains("has not finished its turn"),
                "{turn:?} must read as unfinished work, got {settlement:?}"
            );
        }
        assert!(classify(&statuses, HeadTurn::Idle, false).is_settled());
    }

    /// A wave that has claimed its slot but not yet started a lane holds every
    /// lane pending. That is the ordinary launch window, not a dead wave.
    #[test]
    fn a_wave_in_flight_holds_pending_lanes_open() {
        let statuses = [lane("rust-tests", NodeCheckState::Pending)];
        let settlement = classify(&statuses, HeadTurn::Idle, true);
        assert_eq!(moving(&settlement).awaiting, vec!["rust-tests".to_string()]);
        assert!(
            moving(&settlement).only_awaiting_placement(),
            "an idle node whose only owed lanes are unstarted waits on placement alone"
        );
    }

    /// A wait is told its lanes are unplaced only when placement is the one
    /// thing holding it: a lane executing, or the node's own unfinished turn,
    /// is an answer still coming, however long it takes.
    #[test]
    fn only_unstarted_lanes_on_an_idle_node_read_as_awaiting_placement() {
        let executing = [
            lane("rust-tests", NodeCheckState::Running),
            lane("rust-lint", NodeCheckState::Pending),
        ];
        assert!(!moving(&classify(&executing, HeadTurn::Idle, true)).only_awaiting_placement());
        let pending = [lane("rust-tests", NodeCheckState::Pending)];
        assert!(!moving(&classify(&pending, HeadTurn::Live, true)).only_awaiting_placement());
    }

    /// The per-suite form IS the whole-node predicate over a one-member lane
    /// set, and this is what has to be true for that to hold: a wave in flight
    /// holds open the lanes it might still produce, not every lane there is.
    ///
    /// The two calls below are the two lane sets `node_checks_settlement` hands
    /// to `classify` for the same instant of the same node -- the whole node,
    /// and the node narrowed to `rust-tests`. `rust-tests` has returned;
    /// `rust-lint` is still going. A suite-scoped wait must be answered now.
    #[test]
    fn a_suite_that_has_returned_settles_while_the_rest_of_its_wave_runs() {
        let whole_node = [
            lane("rust-lint", NodeCheckState::Running),
            lane("rust-tests", NodeCheckState::Passed),
        ];
        assert!(
            !classify(&whole_node, HeadTurn::Idle, true).is_settled(),
            "the node as a whole is still moving"
        );

        let narrowed = [lane("rust-tests", NodeCheckState::Passed)];
        assert_eq!(
            classify(&narrowed, HeadTurn::Idle, true),
            Settlement::Settled {
                verdictless: Vec::new()
            },
            "a suite with a verdict must not be parked on unrelated lanes of its wave"
        );

        // The wave still holds open a selected lane that has NOT returned, which
        // is the signal's real job.
        let not_yet = [lane("rust-tests", NodeCheckState::Pending)];
        assert!(!classify(&not_yet, HeadTurn::Idle, true).is_settled());
    }

    /// The honest bound. A lane with no verdict, no wave to produce one, and an
    /// idle node has stopped -- an interrupted wave, a suppressed check, a tree
    /// identical to its base. Waiting for it is waiting forever, so it settles
    /// and says which lanes came back empty.
    #[test]
    fn a_lane_nothing_will_run_settles_as_verdictless() {
        let statuses = [
            lane("rust-tests", NodeCheckState::Passed),
            lane("rust-lint", NodeCheckState::Pending),
        ];
        assert_eq!(
            classify(&statuses, HeadTurn::Idle, false),
            Settlement::Settled {
                verdictless: vec!["rust-lint".to_string()]
            }
        );
    }

    fn snapshot(statuses: Vec<NodeCheckStatus>, turn: HeadTurn, in_flight: bool) -> ChecksSnapshot {
        let settlement = classify(&statuses, turn, in_flight);
        ChecksSnapshot {
            statuses,
            settlement,
            terminal_reason: None,
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        }
    }

    /// An unverified lane's resume line says `unverified` once, whether its
    /// reason was declared (a lint lane with no baseline) or derived from its
    /// result.
    #[test]
    fn an_unverified_lane_line_says_unverified_once() {
        let mut lint = lane("rust-lint", NodeCheckState::Unverified);
        lint.declared_unverified = Some("no baseline for main tree abc".to_string());
        let plain = lane("rust-tests", NodeCheckState::Unverified);
        let snap = snapshot(vec![lint, plain], HeadTurn::Idle, false);
        let line =
            |status: &NodeCheckStatus| snap.lane_line(status, format_status_annotation(status));
        assert_eq!(
            line(&snap.statuses[0]),
            "- rust-lint: unverified \u{2014} no baseline for main tree abc"
        );
        assert_eq!(
            line(&snap.statuses[1]),
            "- rust-tests: unverified \u{2014} no structured coverage result"
        );
    }

    /// The resume names the row a lane's reds were compared against: its own
    /// commit, platform and observation, or the base and platform that had
    /// none.
    #[test]
    fn an_attributed_lane_names_the_row_it_was_compared_against() {
        use crate::execution::checks_base::partition;
        use crate::execution::checks_base::tests::{failures, main_row};
        use crate::execution::checks_main::BaseMatch;
        let base = "887889f3c6440000";
        let row = main_row(base, &[("a", "failed")]);
        let mut linux = lane("rust-tests", NodeCheckState::Failed);
        linux.base_attribution = Some(partition(
            base,
            "linux",
            "rust-tests",
            &failures(&["a"]),
            Ok(Some((&row, BaseMatch::Commit))),
        ));
        let mut macos = lane("frontend-tests", NodeCheckState::Failed);
        macos.base_attribution = Some(partition(
            base,
            "macos",
            "frontend-tests",
            &failures(&["a"]),
            Ok(None),
        ));
        let lines = snapshot(vec![linux, macos], HeadTurn::Idle, false)
            .lane_account(None)
            .lines;
        for expected in [
            "; against main `887889f3c644` on linux \
             (cairn://p/cairn/check-observations/e884003b): 1 red at base on linux",
            "; against base `887889f3c644` on macos, no qualifying row: 1 unknown at base \
             (no complete run at base on macos)",
        ] {
            assert!(
                lines.iter().any(|line| line.ends_with(expected)),
                "{expected}: {lines:?}"
            );
        }
    }

    /// The cairn/4872 shape: a dormant node whose head a base advance moved,
    /// with review lanes nothing is going to produce. A waiter is owed a wave.
    #[test]
    fn a_settled_verdictless_review_lane_owes_a_wave() {
        assert!(owes_a_review_wave(&snapshot(
            vec![
                lane("rust-tests", NodeCheckState::Passed),
                lane("rust-lint", NodeCheckState::Pending),
            ],
            HeadTurn::Idle,
            false,
        )));
    }

    /// Nothing is owed when a review wave could not change the answer: every
    /// lane already holds a verdict, the only verdictless lane is a write lane a
    /// review wave never runs (cairn/4876), a wave is already in flight, or the
    /// node is still mid-turn and will arm its own wave when the turn ends.
    #[test]
    fn no_wave_is_owed_when_one_could_not_change_the_answer() {
        let mut write_lane = lane("rust-fmt", NodeCheckState::Pending);
        write_lane.when = "write".to_string();
        let cases = [
            snapshot(
                vec![lane("rust-tests", NodeCheckState::Failed)],
                HeadTurn::Idle,
                false,
            ),
            snapshot(
                vec![lane("rust-tests", NodeCheckState::Passed), write_lane],
                HeadTurn::Idle,
                false,
            ),
            snapshot(
                vec![lane("rust-tests", NodeCheckState::Pending)],
                HeadTurn::Idle,
                true,
            ),
            snapshot(
                vec![lane("rust-tests", NodeCheckState::Pending)],
                HeadTurn::Live,
                false,
            ),
        ];
        for case in &cases {
            assert!(!owes_a_review_wave(case), "{:?}", case.settlement);
        }

        // A retired node's verdictless review lane was abandoned with its
        // branch, and there is no branch left for a wave to run on.
        let mut retired = snapshot(
            vec![lane("rust-tests", NodeCheckState::Pending)],
            HeadTurn::Idle,
            false,
        );
        retired.retired = Some(Retirement {
            outcome: "merged".to_string(),
            head: Some("abc".to_string()),
        });
        assert!(!owes_a_review_wave(&retired));
    }

    /// A node that retired before any wave recorded a plan has no lanes on
    /// record. That empty set is an absence of evidence, so it must not read as
    /// the vacuous pass an empty lane set otherwise does.
    #[test]
    fn a_node_retired_with_no_lanes_on_record_is_incomplete_not_passed() {
        let mut snapshot = snapshot(Vec::new(), HeadTurn::Idle, false);
        assert_eq!(snapshot.verdict(), "passed");
        snapshot.retired = Some(Retirement {
            outcome: "merged".to_string(),
            head: None,
        });
        assert_eq!(snapshot.verdict(), "incomplete");
    }

    /// A check the impact gate excluded will never run, and that is a decided
    /// outcome rather than a gap. It settles without being reported as a lane
    /// that came back empty.
    #[test]
    fn a_not_applicable_lane_settles_without_counting_as_verdictless() {
        let statuses = [
            lane("rust-tests", NodeCheckState::Passed),
            lane("frontend-tests", NodeCheckState::NotApplicable),
        ];
        assert_eq!(
            classify(&statuses, HeadTurn::Idle, false),
            Settlement::Settled {
                verdictless: Vec::new()
            }
        );
    }

    /// The one word an orchestrator branches on. `incomplete` is its own answer:
    /// a lane that never ran is not a pass, and calling it a failure would send
    /// an agent hunting for a red suite that does not exist.
    #[test]
    fn verdict_separates_incomplete_from_passed_and_failed() {
        let snapshot = |statuses: Vec<NodeCheckStatus>| {
            let settlement = classify(&statuses, HeadTurn::Idle, false);
            ChecksSnapshot {
                statuses,
                settlement,
                terminal_reason: None,
                wave_state: None,
                retired: None,
                platform_gaps: Vec::new(),
            }
        };
        assert_eq!(
            snapshot(vec![lane("a", NodeCheckState::Passed)]).verdict(),
            "passed"
        );
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Passed),
                lane("b", NodeCheckState::Failed)
            ])
            .verdict(),
            "failed"
        );
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Passed),
                lane("b", NodeCheckState::Pending)
            ])
            .verdict(),
            "incomplete"
        );
        // A red lane beside an empty one is still red: the failure is the
        // actionable fact, and burying it under "incomplete" would hide it.
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Failed),
                lane("b", NodeCheckState::Pending)
            ])
            .verdict(),
            "failed"
        );
        // Nothing ran, because nothing applied. Saying "passed" here would be a
        // false statement about a suite that never executed -- which is exactly
        // what a single-suite wait asked about.
        assert_eq!(
            snapshot(vec![lane("a", NodeCheckState::NotApplicable)]).verdict(),
            "not_applicable"
        );
        // But a green node with an excluded lane beside it did pass.
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Passed),
                lane("b", NodeCheckState::NotApplicable)
            ])
            .verdict(),
            "passed"
        );
        // A lane this build cannot run never stands in for a pass, and never
        // blocks one either.
        assert_eq!(
            snapshot(vec![lane("landing-compile", NodeCheckState::Unsupported)]).verdict(),
            "not_applicable"
        );
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Passed),
                lane("landing-compile", NodeCheckState::Unsupported)
            ])
            .verdict(),
            "passed"
        );
    }

    #[test]
    fn a_checks_ref_accepts_the_shapes_an_agent_actually_holds() {
        let home = "cairn://p/cairn/3437/1/builder";
        for reference in [
            "cairn://p/cairn/3427/1/builder/checks",
            // The bare node URI names the same node; requiring the suffix would
            // be a spelling test, not a scoping one.
            "cairn://p/cairn/3427/1/builder",
            "cairn://p/cairn/3427/1/builder/checks/",
        ] {
            let coords = checks_coords(reference, Some(home)).expect(reference);
            assert_eq!(coords.canonical, "cairn://p/cairn/3427/1/builder/checks");
            assert_eq!(coords.number, 3427);
            assert_eq!(coords.node_id, "builder");
            assert_eq!(coords.task_name, None);
        }

        let own = checks_coords("cairn:~/checks", Some(home)).unwrap();
        assert_eq!(own.canonical, format!("{home}/checks"));

        // A project-relative ref names another node of the caller's project.
        for reference in ["cairn:@/3427/1/builder/checks", "cairn:@3427/1/builder"] {
            let coords = checks_coords(reference, Some(home)).expect(reference);
            assert_eq!(coords.canonical, "cairn://p/cairn/3427/1/builder/checks");
        }

        let task =
            checks_coords("cairn://p/cairn/3427/1/builder/task/review/checks", None).unwrap();
        assert_eq!(task.task_name.as_deref(), Some("review"));
    }

    /// A ref that names something other than a node's lanes is refused with the
    /// shape it should have had, not a bare parse failure.
    #[test]
    fn a_ref_that_is_not_a_node_is_refused_with_the_shape_it_needed() {
        for reference in [
            "cairn://p/cairn/3427",
            "cairn:~/terminal/dev",
            "cairn:@",
            "cairn:@/terminal/dev",
            "rust-tests",
            "",
        ] {
            checks_coords(reference, Some("cairn://p/cairn/1/1/builder")).expect_err(reference);
        }
        for reference in ["cairn:~/checks", "cairn:@/3427/1/builder/checks"] {
            assert!(checks_coords(reference, None)
                .unwrap_err()
                .contains("home node"));
        }
    }
}
