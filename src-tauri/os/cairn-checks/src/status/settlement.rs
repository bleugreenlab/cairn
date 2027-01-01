use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum HeadTurn {
    Idle,
    Live,
    SelfSuspended,
}

impl HeadTurn {
    #[doc(hidden)]
    pub fn mid_work_reason(self) -> Option<&'static str> {
        match self {
            HeadTurn::Idle => None,
            HeadTurn::Live => Some("its head turn is still live (the agent already resumed)"),
            HeadTurn::SelfSuspended => Some("it is self-suspended on its own pending work"),
        }
    }

    #[doc(hidden)]
    pub fn is_self_suspended(self) -> bool {
        matches!(self, HeadTurn::SelfSuspended)
    }
}

pub const VERDICTLESS_DWELL_MS: i64 = 10_000;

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
    pub fn only_awaiting_placement(&self) -> bool {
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
    let awaiting: Vec<String> = statuses
        .iter()
        .filter(|status| {
            status.state == NodeCheckState::Pending && !status.submission_ended_without_verdict()
        })
        .map(|status| status.name.clone())
        .collect();

    if !running.is_empty() {
        let reason = format!(
            "{} still executing",
            plural_lanes(running.len(), "lane is", "lanes are")
        );
        return Settlement::Moving(Moving {
            running,
            awaiting,
            reason,
            waiting_on_turn: turn.mid_work_reason().is_some(),
        });
    }
    if let Some(mid_work) = turn.mid_work_reason() {
        return Settlement::Moving(Moving {
            running,
            awaiting,
            reason: format!("the node has not finished its turn: {mid_work}"),
            waiting_on_turn: true,
        });
    }
    let requested_pending = statuses.iter().any(NodeCheckStatus::has_open_request);
    if requested_pending || (wave_in_flight && !awaiting.is_empty()) {
        return Settlement::Moving(Moving {
            running,
            awaiting,
            reason: if requested_pending {
                "a requested lane is waiting to run"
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

pub fn plural_lanes(count: usize, one: &str, many: &str) -> String {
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

impl ChecksSnapshot {
    pub fn has_open_requested_lanes(&self) -> bool {
        self.statuses.iter().any(NodeCheckStatus::has_open_request)
    }

    pub fn no_wave_owes_a_verdict(&self) -> bool {
        self.settlement.is_settled() && self.wave_verdictless().is_empty()
    }

    pub fn wave_verdictless(&self) -> Vec<String> {
        let Settlement::Settled { verdictless } = &self.settlement else {
            return Vec::new();
        };
        verdictless
            .iter()
            .filter(|name| {
                !self.statuses.iter().any(|status| {
                    status.name == **name && status.submission_ended_without_verdict()
                })
            })
            .cloned()
            .collect()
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

    pub fn outcome(&self) -> String {
        match &self.retired {
            Some(retired) if self.retired_unsettled() => {
                format!("{}_before_settlement", retired.outcome)
            }
            _ => "settled".to_string(),
        }
    }

    pub fn retirement_note(&self) -> Option<String> {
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

    pub fn wave_ending(&self) -> Option<String> {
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
        let reason = if self.wave_verdictless().is_empty() {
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

    pub fn all_review_lanes_compile_held(&self) -> bool {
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

    pub fn tally(&self) -> String {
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
                match annotation.as_deref() {
                    Some(notice) if status.when == "main" && notice == MAIN_ONLY_NOTICE => {
                        main_only.push(&status.name);
                        continue;
                    }
                    None if !["handoff", "batch"].contains(&status.when.as_str()) => {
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

    pub(super) fn lane_line(&self, status: &NodeCheckStatus, annotation: Option<String>) -> String {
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

pub const LANE_GROUP_MIN: usize = 3;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct LaneAccount {
    #[doc(hidden)]
    pub lines: Vec<String>,
    pub reason_folded: bool,
    pub verdictless_grouped: bool,
}

pub fn has_own_detail(status: &NodeCheckStatus) -> bool {
    status.citation.is_some()
        || status.base_attribution.is_some()
        || status.lint_findings.is_some()
        || status.passed.is_some()
        || status.failed.is_some()
        || status.skipped.is_some()
}

pub struct LaneEntry<'a> {
    pub name: &'a str,
    pub state: &'static str,
    pub annotation: Option<String>,
    pub groupable: bool,
    pub line: String,
}

pub fn group_lane_entries(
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

pub fn durable_moving_state(state: &str) -> bool {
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
        status.when == cairn_config::project_settings::CheckWhen::Review.as_str()
            && verdictless.contains(&status.name)
    })
}
