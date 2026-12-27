use crate::execution::checks_status::{
    format_status_annotation, main_only_notice, main_only_rollup, node_check_statuses,
    node_retirement, platform_gaps_for_job, unverified_words, NodeCheckState, NodeCheckStatus,
    RetiredNode,
};
use crate::execution::platform_gaps::{notice_lines, LaneVerdict, PlatformGap};

const PLATFORM_GAP_BOUND: std::time::Duration = std::time::Duration::from_secs(3);
use crate::messages::delivery::HeadTurn;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

pub(crate) const VERDICTLESS_DWELL_MS: i64 = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Settlement {
    Settled {
        verdictless: Vec<String>,
    },
    #[doc(hidden)]
    Moving(Moving),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Moving {
    #[doc(hidden)]
    pub running: Vec<String>,
    #[doc(hidden)]
    pub awaiting: Vec<String>,
    #[doc(hidden)]
    pub reason: String,
    #[doc(hidden)]
    pub waiting_on_turn: bool,
}

impl Moving {
    pub(crate) fn only_awaiting_placement(&self) -> bool {
        self.running.is_empty() && !self.waiting_on_turn && !self.awaiting.is_empty()
    }
}

impl Settlement {
    #[doc(hidden)]
    pub fn is_settled(&self) -> bool {
        matches!(self, Settlement::Settled { .. })
    }
}

#[doc(hidden)]
pub fn classify(statuses: &[NodeCheckStatus], turn: HeadTurn, wave_in_flight: bool) -> Settlement {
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
    let requested_pending = statuses.iter().any(open_pin_bump_lane);
    if requested_pending || (wave_in_flight && !pending.is_empty()) {
        return Settlement::Moving(Moving {
            running,
            awaiting: pending,
            reason: if requested_pending {
                "a pinBump platform lane is waiting to run"
            } else {
                "a check wave is in flight and has not selected these lanes yet"
            }
            .to_string(),
            waiting_on_turn: false,
        });
    }
    Settlement::Settled {
        verdictless: pending,
    }
}

fn open_pin_bump_lane(status: &NodeCheckStatus) -> bool {
    status.pin_bump_suite.is_some()
        && status.progress.is_some()
        && matches!(
            status.state,
            NodeCheckState::Pending | NodeCheckState::Running
        )
}

fn plural_lanes(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

#[derive(Debug, Clone)]
pub struct ChecksSnapshot {
    #[doc(hidden)]
    pub statuses: Vec<NodeCheckStatus>,
    #[doc(hidden)]
    pub settlement: Settlement,
    #[doc(hidden)]
    pub terminal_reason: Option<String>,
    #[doc(hidden)]
    pub wave_state: Option<String>,
    #[doc(hidden)]
    pub retired: Option<Retirement>,
    #[doc(hidden)]
    pub platform_gaps: Vec<PlatformGap>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Retirement {
    #[doc(hidden)]
    pub outcome: String,
    #[doc(hidden)]
    pub head: Option<String>,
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
    pub(crate) fn has_open_pin_bump_lanes(&self) -> bool {
        self.statuses.iter().any(open_pin_bump_lane)
    }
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

    pub(crate) fn outcome(&self) -> String {
        match &self.retired {
            Some(retired) if self.retired_unsettled() => {
                format!("{}_before_settlement", retired.outcome)
            }
            _ => "settled".to_string(),
        }
    }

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

    #[doc(hidden)]
    pub fn settlement_identity(&self) -> String {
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

    #[doc(hidden)]
    pub fn verdict(&self) -> &'static str {
        let verdictless = match &self.settlement {
            Settlement::Settled { verdictless } => !verdictless.is_empty(),
            Settlement::Moving(_) => return "moving",
        };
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

    #[doc(hidden)]
    pub fn lane_account(&self, stated_reason: Option<&str>) -> LaneAccount {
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

    fn lane_line(&self, status: &NodeCheckStatus, annotation: Option<String>) -> String {
        let state = self.state_label(status);
        let citation = status.citation_suffix();
        let line = match annotation {
            Some(annotation) if state == "unverified" => format!(
                "- {}: {}{citation}",
                status.name,
                unverified_words(Some(&annotation))
            ),
            Some(annotation) => format!("- {} [{state}] {annotation}{citation}", status.name),
            None => format!("- {} [{state}]{citation}", status.name),
        };
        let mut line = match &status.base_attribution {
            Some(attribution) => format!(
                "{line}; against {}: {}",
                attribution.compared(),
                attribution.headline()
            ),
            None => line,
        };
        if let Some(findings) = &status.lint_findings {
            for finding in findings.lines(status.citation.as_deref()) {
                line.push_str(&format!("\n  - {finding}"));
            }
        }
        line
    }
}

const LANE_GROUP_MIN: usize = 3;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct LaneAccount {
    #[doc(hidden)]
    pub lines: Vec<String>,
    pub(crate) reason_folded: bool,
    pub(crate) verdictless_grouped: bool,
}

fn has_own_detail(status: &NodeCheckStatus) -> bool {
    status.citation.is_some()
        || status.base_attribution.is_some()
        || status.lint_findings.is_some()
        || status.passed.is_some()
        || status.failed.is_some()
        || status.skipped.is_some()
}

struct LaneEntry<'a> {
    name: &'a str,
    state: &'static str,
    annotation: Option<String>,
    groupable: bool,
    line: String,
}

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

pub async fn node_checks_settlement(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
) -> Result<ChecksSnapshot, String> {
    node_checks_settlement_reading(orch, job_id, suite, TurnReading::Live).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnReading {
    Live,
    OwnWaiter,
}

const DELEGATION_DEPTH_BOUND: usize = 32;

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

pub async fn node_checks_settlement_for_waiter(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    waiter: &str,
) -> Result<(ChecksSnapshot, bool), String> {
    settlement_snapshot(orch, job_id, suite, TurnReading::Live, Some(waiter), None).await
}

pub(crate) async fn node_checks_settlement_at_head(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<ChecksSnapshot, String> {
    settlement_snapshot(orch, job_id, None, TurnReading::Live, None, Some(head))
        .await
        .map(|(snapshot, _)| snapshot)
}

pub async fn node_checks_settlement_reading(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    reading: TurnReading,
) -> Result<ChecksSnapshot, String> {
    settlement_snapshot(orch, job_id, suite, reading, None, None)
        .await
        .map(|(snapshot, _)| snapshot)
}

async fn settlement_snapshot(
    orch: &Orchestrator,
    job_id: &str,
    suite: Option<&str>,
    reading: TurnReading,
    waiter: Option<&str>,
    head: Option<&str>,
) -> Result<(ChecksSnapshot, bool), String> {
    let retired = node_retirement(orch, job_id).await;
    let lanes_on_record = retired
        .as_ref()
        .is_none_or(|retired| retired.plan.is_some());
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let attempt = crate::execution::checks_turn_end::current_turn_end_attempt(&db, job_id).await?;
    let durable_moving = attempt
        .as_ref()
        .is_some_and(|attempt| durable_moving_state(&attempt.state));
    let recorded = match head {
        Some(head) => {
            crate::execution::checks_status::node_check_statuses_at_head(orch, job_id, head).await
        }
        None => node_check_statuses(orch, job_id).await,
    };
    let statuses = match recorded {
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
        Some(_) if !lanes_on_record => statuses,
        Some(suite) => {
            let matched: Vec<NodeCheckStatus> = statuses
                .iter()
                .filter(|status| {
                    status.name == suite || status.pin_bump_suite.as_deref() == Some(suite)
                })
                .cloned()
                .collect();
            if matched.is_empty() {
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
    let wave_in_flight = retired.is_none() && (durable_moving || wave_running_here(orch, job_id));
    let mut settlement = classify(&statuses, turn, wave_in_flight);
    if suite.is_none()
        && retired.is_none()
        && settlement.is_settled()
        && durable_moving
        && attempt.as_ref().is_some_and(|attempt| {
            matches!(
                attempt.state.as_str(),
                "requested" | "claimed" | "runtime_started"
            )
        })
    {
        settlement = Settlement::Moving(Moving {
            running: Vec::new(),
            awaiting: Vec::new(),
            reason: "the review wave is determining which lanes to run".into(),
            waiting_on_turn: false,
        });
    }
    let platform_gaps = if suite.is_none() && settlement.is_settled() {
        tokio::time::timeout(
            PLATFORM_GAP_BOUND,
            platform_gaps_for_job(orch, job_id, head),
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

fn wave_running_here(orch: &Orchestrator, job_id: &str) -> bool {
    orch.turn_end_checks_in_flight(job_id) || orch.write_checks_in_flight(job_id)
}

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

fn durable_moving_state(state: &str) -> bool {
    matches!(
        state,
        "requested" | "claimed" | "runtime_started" | "submitted"
    )
}

#[doc(hidden)]
pub fn owes_a_review_wave(snapshot: &ChecksSnapshot) -> bool {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChecksTarget {
    pub uri: String,
    pub job_id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChecksCoords {
    pub(crate) canonical: String,
    pub(crate) project: String,
    pub(crate) number: i32,
    pub(crate) exec_seq: i32,
    pub(crate) node_id: String,
    pub(crate) task_name: Option<String>,
}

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
    let canonical = match parse_uri(canonical) {
        Some(CairnResource::Node { .. }) | Some(CairnResource::Task { .. }) => {
            format!("{canonical}/checks")
        }
        _ => canonical.to_string(),
    };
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
            pin_bump_suite: None,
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
            failures_account_for_red: false,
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

        let not_yet = [lane("rust-tests", NodeCheckState::Pending)];
        assert!(!classify(&not_yet, HeadTurn::Idle, true).is_settled());
    }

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
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Failed),
                lane("b", NodeCheckState::Pending)
            ])
            .verdict(),
            "failed"
        );
        assert_eq!(
            snapshot(vec![lane("a", NodeCheckState::NotApplicable)]).verdict(),
            "not_applicable"
        );
        assert_eq!(
            snapshot(vec![
                lane("a", NodeCheckState::Passed),
                lane("b", NodeCheckState::NotApplicable)
            ])
            .verdict(),
            "passed"
        );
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

        for reference in ["cairn:@/3427/1/builder/checks", "cairn:@3427/1/builder"] {
            let coords = checks_coords(reference, Some(home)).expect(reference);
            assert_eq!(coords.canonical, "cairn://p/cairn/3427/1/builder/checks");
        }

        let task =
            checks_coords("cairn://p/cairn/3427/1/builder/task/review/checks", None).unwrap();
        assert_eq!(task.task_name.as_deref(), Some("review"));
    }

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
