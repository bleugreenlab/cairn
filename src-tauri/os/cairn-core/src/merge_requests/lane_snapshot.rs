//! The check lanes a pull request's resolution recorded: the value journaled
//! in `pr_resolution_attributions.lane_snapshot` and handed back on the
//! [`SettlementReport`](crate::issues::status::SettlementReport), and the
//! classification of each lane's missing verdict.

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

/// The state of the work a pull request's resolution was made against: each
/// check lane's verdict, the producing execution's jobs, and the head the pull
/// request stood at. It is what shows, afterwards, that a merge landed with
/// lanes still waiting for a verdict.
///
/// The execution is named, never copied. Its snapshot (every agent's prompt,
/// the recipe graph, every skill) runs to hundreds of kilobytes and lives on
/// the execution's own resource.
///
/// Rows journaled before this shape also carry `execution.executionSnapshot`
/// and each lane's full status (output tails, failure names). [`Self::parse`]
/// reads both shapes and keeps only these fields. A failed lane's failing
/// tests are read through its cited observation when the row is rendered.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneSnapshot {
    pub execution: Option<ExecutionAtResolution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// The head the landing consumed, when it is not `head`: the landing
    /// carried the judged head onto its target before merging it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub landed_head: Option<String>,
    pub systematic_checks: Vec<LaneAtResolution>,
    /// The branch lanes (`write` and `review`) that applied to the change and
    /// had no verdict of their own on the head ([`LaneAtResolution::unverified`]).
    /// Absent when `unread` is set, and on rows journaled before it was
    /// recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unverified: Option<Vec<String>>,
    /// Applicable lanes answered by a pass on an earlier head with the same patch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credited: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credit_unread: Option<String>,
    /// Why the lanes could not be read when the resolution recorded them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unread: Option<String>,
    /// The change's platform-gated code ([`crate::execution::platform_gaps`]),
    /// every gap with each file's answering lane if one had a verdict on the
    /// head. Recorded for an agent's merge only; absent on an operator's, on
    /// rows journaled before it was, and when no planned or projected range
    /// matched the merged head.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform_gaps: Option<Vec<crate::execution::platform_gaps::PlatformGap>>,
}

/// Why a lane that applied to the change had no verdict of its own on the
/// head the resolution recorded.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "reason", rename_all = "camelCase")]
pub enum NoVerdict {
    /// No run of the lane was planned or submitted for the head.
    NeverRan,
    /// Planned or submitted, not yet started.
    Queued,
    Running,
    /// The command ended without a verdict.
    Ended {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    /// Declared in terms this build cannot run.
    Unsupported {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

/// A lane's red or non-verdict that is main's, not the branch's.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MainOwn {
    /// Held by a compile break on main at the branch's base (tenet 1230). The
    /// detail is the hold's own line, which names the repair incident when
    /// one is open.
    BaseCompileHold {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    /// Every failure in the lane is red on main at the branch's base.
    RedAtBase {
        base: String,
        /// The main row's observation the attribution read.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        observation: Option<String>,
        /// The platform that row ran on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        platform: Option<String>,
        /// The row's own commit, when it answered for the base by having the
        /// base's tree rather than being the base.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit: Option<String>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionAtResolution {
    pub id: Option<String>,
    pub execution_status: Option<String>,
    pub jobs: Vec<JobAtResolution>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JobAtResolution {
    #[serde(default)]
    pub node: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CarryCredit {
    pub head: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub passed: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation: Option<LaneObservation>,
    pub carries: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub earlier_base: Option<String>,
    pub carried_onto: String,
}

impl CarryCredit {
    pub fn verdict(&self) -> String {
        verdict_with_counts(self.state.clone(), self.passed, self.failed, self.skipped)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EarlierReading {
    pub head: String,
    pub state: String,
}

/// One check lane as it stood at the resolution. `state` is the lane's
/// [`NodeCheckState`](crate::execution::checks_status::NodeCheckState) word;
/// `pending` and `running` mean the lane had no verdict yet, and
/// `notApplicable` that the impact gate excluded it from the judged change.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneAtResolution {
    pub name: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ran_at: Option<i64>,
    /// The earlier head a verdict or retained pending review lane was judged
    /// against, when it is not the source head the pull request landed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_on: Option<LaneHead>,
    /// Where the lane's evidence lives. `None` only on rows journaled before
    /// lanes cited their observations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<LaneObservation>,
    /// What the cited observation records about a failed verdict. Read when
    /// the resolution is rendered, never stored.
    #[serde(skip)]
    pub failure: Option<ObservedFailure>,
    /// The review wave attempt this resolution cancelled while the lane was
    /// still waiting on it. Absent on rows journaled before it was recorded,
    /// which therefore cannot say whether their resolution cancelled a wave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_by: Option<String>,
    /// Why the lane had no verdict of its own. Absent on a lane with a
    /// verdict, on one whose non-verdict is `main_own`, and on rows journaled
    /// before it was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_verdict: Option<NoVerdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credited_from: Option<CarryCredit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier_reading: Option<EarlierReading>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_own: Option<MainOwn>,
}

/// Why a lane the resolution's own cascade cancelled has no observation.
pub const CANCELLED_BY_RESOLUTION: &str = "cancelled by this resolution";

/// A failed verdict as its observation holds it: the failure kind and the
/// first failing test names, with how many failed in all as the lane counted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObservedFailure {
    pub kind: Option<String>,
    pub names: Vec<String>,
    pub total: usize,
}

/// The evidence behind a lane's state at resolution. A cited observation
/// holds what the lane record leaves out (output tail, per-test results), so a
/// reader can recover why a lane was red; an absent one says why there is
/// nothing to cite rather than leaving the pointer null.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LaneObservation {
    Cited {
        id: String,
        /// The observation's resolvable address, when it has a public handle;
        /// observations recorded before handles existed are cited by id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        uri: Option<String>,
    },
    Absent {
        reason: String,
    },
}

impl LaneObservation {
    pub fn cell(observation: Option<&Self>) -> String {
        match observation {
            Some(Self::Cited { uri: Some(uri), .. }) => uri.clone(),
            Some(Self::Cited { id, uri: None }) => format!("observation `{id}`"),
            Some(Self::Absent { reason }) => format!("none: {reason}"),
            None => "not recorded".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LaneHead {
    pub head: String,
}

impl LaneAtResolution {
    pub fn from_status(status: &crate::execution::checks_status::NodeCheckStatus) -> Option<Self> {
        // The lane's public projection is the one serialization of its state,
        // so the stored words are the ones every other surface shows.
        serde_json::to_value(status)
            .ok()
            .and_then(|value| serde_json::from_value(value).ok())
    }

    /// Whether the lane held a verdict when the pull request resolved.
    pub fn has_verdict(&self) -> bool {
        !matches!(self.state.as_str(), "pending" | "running")
    }

    /// Whether the lane is one of the branch's own (`write` or `review`) and
    /// the impact gate kept it for the change.
    pub fn applies_to_branch(&self) -> bool {
        // A lane with no verdict on the merged head applied there, whatever
        // an older wave's reading in `state` says.
        matches!(self.when.as_deref(), Some("write" | "review"))
            && (self.no_verdict.is_some() || self.state != "notApplicable")
    }

    /// Whether the lane's verdict on the merged head was red: never an older
    /// wave's reading shown for a lane the merged head has no verdict for.
    pub fn red_on_head(&self) -> bool {
        self.state == "failed" && self.no_verdict.is_none()
    }

    fn seeks_carry_credit(&self) -> bool {
        self.unverified() && self.earlier_reading.is_none()
    }

    /// Whether the lane applied to the change and had no verdict of its own:
    /// a non-verdict that is main's own is not the branch's to answer.
    pub fn unverified(&self) -> bool {
        self.applies_to_branch()
            && self.no_verdict.is_some()
            && self.main_own.is_none()
            && !self.credited()
    }

    pub fn credited(&self) -> bool {
        self.credited_from.is_some()
    }

    pub fn verdict(&self) -> String {
        if let Some(credit) = &self.credited_from {
            return format!(
                "no verdict on this head; judged on `{}` (same patch): {}",
                short_head(&credit.head),
                credit.verdict()
            );
        }
        let mut state = match (self.state.as_str(), self.cancelled_by.as_deref()) {
            ("pending" | "running", Some(attempt)) => format!(
                "{}, no verdict; {CANCELLED_BY_RESOLUTION} (wave `{attempt}`)",
                self.state
            ),
            ("pending" | "running", None) => format!("{}, no verdict", self.state),
            ("notApplicable", _) => "not applicable".to_string(),
            (state, _) => state.to_string(),
        };
        if !self.has_verdict() {
            return state;
        }
        if let Some(kind) = self
            .failure
            .as_ref()
            .and_then(|failure| failure.kind.as_ref())
        {
            state.push_str(&format!(" ({kind})"));
        }
        verdict_with_counts(state, self.passed, self.failed, self.skipped)
    }
}

fn verdict_with_counts(
    state: String,
    passed: Option<usize>,
    failed: Option<usize>,
    skipped: Option<usize>,
) -> String {
    let counts = [(passed, "passed"), (failed, "failed"), (skipped, "skipped")]
        .into_iter()
        .filter_map(|(count, label)| count.filter(|n| *n > 0).map(|n| format!("{n} {label}")))
        .collect::<Vec<_>>();
    if counts.is_empty() {
        state
    } else {
        format!("{state} ({})", counts.join(", "))
    }
}

pub fn short_head(head: &str) -> &str {
    head.get(..12).unwrap_or(head)
}

/// Credit applicable lanes using the nearest recorded readings of the same patch.
pub async fn credit_from_identical_heads<Fut: std::future::Future<Output = LaneObservation>>(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    source: (&str, &str, &str),
    lanes: &mut [LaneAtResolution],
    mut observe: impl FnMut(Option<String>, String) -> Fut,
) -> Result<(), String> {
    let (project_id, branch, head) = source;
    use crate::execution::{
        checks_status::node_check_statuses_at_head, review_verdicts::proven_unchanged_predecessors,
    };
    let steps = proven_unchanged_predecessors(db, project_id, branch, head).await?;
    let Some(first) = steps.first() else {
        return Ok(());
    };
    for (index, step) in steps.iter().enumerate() {
        let statuses = node_check_statuses_at_head(orch, job_id, &step.head)
            .await
            .ok_or_else(|| {
                format!(
                    "the check projection for `{}` could not be read",
                    short_head(&step.head)
                )
            })?;
        let coordinate = CarryCoordinate {
            head: &step.head,
            carries: index + 1,
            earlier_base: steps
                .get(index + 1)
                .map(|older| older.carried_onto.as_str()),
            carried_onto: &first.carried_onto,
        };
        apply_carry_credit(lanes, &coordinate, &statuses);
        for credit in lanes
            .iter_mut()
            .filter_map(|lane| lane.credited_from.as_mut())
            .filter(|credit| credit.head == step.head)
        {
            let id = match &credit.observation {
                Some(LaneObservation::Cited { id, .. }) => Some(id.clone()),
                _ => None,
            };
            credit.observation = Some(observe(id, credit.state.clone()).await);
        }
        if !lanes.iter().any(LaneAtResolution::seeks_carry_credit) {
            break;
        }
    }
    Ok(())
}

pub struct CarryCoordinate<'a> {
    pub head: &'a str,
    pub carries: usize,
    pub earlier_base: Option<&'a str>,
    pub carried_onto: &'a str,
}

pub fn apply_carry_credit(
    lanes: &mut [LaneAtResolution],
    coordinate: &CarryCoordinate<'_>,
    statuses: &[crate::execution::checks_status::NodeCheckStatus],
) {
    use crate::execution::checks_status::NodeCheckState;
    for lane in lanes.iter_mut().filter(|lane| lane.seeks_carry_credit()) {
        let Some(status) = statuses.iter().find(|status| status.name == lane.name) else {
            continue;
        };
        let held = status.is_compile_held();
        if !held
            && matches!(
                status.state,
                NodeCheckState::Pending | NodeCheckState::Running
            )
        {
            continue;
        }
        if held || status.state != NodeCheckState::Passed {
            lane.earlier_reading = Some(EarlierReading {
                head: coordinate.head.to_string(),
                state: if held {
                    "held by a main compile break".to_string()
                } else {
                    status.state.settled_label().to_string()
                },
            });
            continue;
        }
        lane.credited_from = Some(CarryCredit {
            head: coordinate.head.to_string(),
            state: "passed".to_string(),
            passed: status.passed,
            failed: status.failed,
            skipped: status.skipped,
            observation: status
                .observation_id
                .as_ref()
                .map(|id| LaneObservation::Cited {
                    id: id.clone(),
                    uri: None,
                }),
            carries: coordinate.carries,
            earlier_base: coordinate.earlier_base.map(str::to_string),
            carried_onto: coordinate.carried_onto.to_string(),
        });
    }
}

fn json_part<T: serde::de::DeserializeOwned>(value: &serde_json::Value, key: &str) -> Option<T> {
    value
        .get(key)
        .cloned()
        .and_then(|part| serde_json::from_value(part).ok())
}

fn json_list<T: serde::de::DeserializeOwned>(value: &serde_json::Value, key: &str) -> Vec<T> {
    value
        .get(key)
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| serde_json::from_value(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

impl LaneSnapshot {
    /// Lines immediately after the merge summary for gaps without a verdict.
    pub fn platform_gap_merge_lines(&self) -> String {
        self.platform_gaps
            .iter()
            .flatten()
            .flat_map(crate::execution::platform_gaps::merge_lines)
            .map(|line| format!("\n{line}"))
            .collect()
    }

    /// Read a stored `lane_snapshot`, of either shape, field by field: a part
    /// that does not parse is absent rather than costing the rest.
    pub fn parse(stored: &str) -> Self {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(stored) else {
            return Self::default();
        };
        let execution = value
            .get("execution")
            .filter(|execution| execution.is_object())
            .map(|execution| ExecutionAtResolution {
                id: json_part(execution, "id"),
                execution_status: json_part(execution, "executionStatus"),
                jobs: json_list(execution, "jobs"),
            })
            .filter(|execution| {
                execution.id.is_some()
                    || execution.execution_status.is_some()
                    || !execution.jobs.is_empty()
            });
        Self {
            execution,
            head: json_part(&value, "head"),
            landed_head: json_part(&value, "landedHead"),
            systematic_checks: json_list(&value, "systematicChecks"),
            unverified: json_part(&value, "unverified"),
            credited: json_part(&value, "credited"),
            credit_unread: json_part(&value, "creditUnread"),
            unread: json_part(&value, "unread"),
            platform_gaps: json_part(&value, "platformGaps"),
        }
    }

    /// The names of the lanes [`LaneAtResolution::unverified`] holds of.
    pub fn unverified_lanes(&self) -> Vec<String> {
        self.systematic_checks
            .iter()
            .filter(|lane| lane.unverified())
            .map(|lane| lane.name.clone())
            .collect()
    }

    pub fn credited_lanes(&self) -> Vec<String> {
        self.systematic_checks
            .iter()
            .filter(|lane| lane.credited())
            .map(|lane| lane.name.clone())
            .collect()
    }

    /// A snapshot whose lanes could not be read, saying why.
    pub fn unread(head: Option<String>, reason: String) -> Self {
        Self {
            head,
            unread: Some(reason),
            ..Self::default()
        }
    }
}

/// Why `status` holds no verdict of the branch's own, and whether its red or
/// non-verdict is main's. `planned` says the in-flight review wave planned the
/// lane, which is what tells a queued lane from one that never ran.
pub fn classify_lane(
    status: &crate::execution::checks_status::NodeCheckStatus,
    planned: bool,
) -> (Option<NoVerdict>, Option<MainOwn>) {
    use crate::execution::checks_status::NodeCheckState;
    if status.is_compile_held() {
        let detail = status.notice.clone();
        return (None, Some(MainOwn::BaseCompileHold { detail }));
    }
    if status.state == NodeCheckState::Failed {
        // A lane with no failure the attribution placed on main is not
        // accounted for by it, however empty its branch-side buckets are.
        // Only a row that answers for the base accounts for anything.
        let accounted = status.base_attribution.as_ref().and_then(|attribution| {
            let row = attribution.base_row.found()?;
            (attribution.accounted_by_base()
                && !(attribution.red_at_base.is_empty()
                    && attribution.failing_differently.is_empty()
                    && attribution.intermittent_on_main.is_empty()))
            .then_some((attribution, row))
        });
        if let Some((attribution, row)) = accounted {
            let main_own = MainOwn::RedAtBase {
                base: attribution.base.clone(),
                observation: Some(row.observation.clone()),
                platform: Some(row.platform.clone()),
                commit: (row.matched == crate::execution::checks_main::BaseMatch::Tree)
                    .then(|| row.commit.clone()),
            };
            return (None, Some(main_own));
        }
    }
    let no_verdict = match status.state {
        NodeCheckState::Running => Some(NoVerdict::Running),
        NodeCheckState::Pending
            if planned || status.request_id.is_some() || status.progress.is_some() =>
        {
            Some(NoVerdict::Queued)
        }
        NodeCheckState::Pending => Some(NoVerdict::NeverRan),
        NodeCheckState::Unverified => Some(NoVerdict::Ended {
            detail: status
                .declared_unverified
                .clone()
                .or_else(|| status.notice.clone()),
        }),
        NodeCheckState::Unsupported => Some(NoVerdict::Unsupported {
            detail: status.notice.clone(),
        }),
        NodeCheckState::Passed | NodeCheckState::Failed | NodeCheckState::NotApplicable => None,
    };
    (no_verdict, None)
}

/// How long a resolution waits to read the lanes it records. The landing is
/// already authoritative, but the claim, the cascade and the merge's reply
/// wait on this read. Chosen above the slowest read the orchestrator logged
/// over eight days (16.4 s of 4,152; p99 4.0 s), so a bound that fires is a
/// stuck projection rather than a slow one.
pub const LANE_SNAPSHOT_BOUND: std::time::Duration = std::time::Duration::from_secs(20);

/// Why a lane whose status names no observation has none to cite.
fn absent_observation_reason(state: &str) -> &'static str {
    match state {
        "pending" | "running" => "no verdict at resolution",
        "notApplicable" => "the check does not apply",
        "unsupported" => "this build cannot run the check",
        _ => "its verdict row cites no observation",
    }
}

pub async fn lane_observation(
    db: &LocalDb,
    observation_id: Option<&str>,
    state: &str,
) -> LaneObservation {
    let Some(id) = observation_id else {
        return LaneObservation::Absent {
            reason: absent_observation_reason(state).to_string(),
        };
    };
    LaneObservation::Cited {
        id: id.to_string(),
        uri: observation_facts(db, id).await.and_then(|facts| facts.uri),
    }
}

/// What one observation row says about itself, for a lane that cites it.
struct ObservationFacts {
    /// Its resolvable address, when it has a public handle.
    uri: Option<String>,
    failed: bool,
    failure_kind: Option<String>,
}

async fn observation_facts(db: &LocalDb, id: &str) -> Option<ObservationFacts> {
    db.query_opt(
        "SELECT p.key, CAST(o.number AS TEXT), o.verdict, o.failure_kind
           FROM check_result_observations o
           JOIN projects p ON p.id = o.project_id
          WHERE o.id = ?1",
        (id.to_string(),),
        |row| {
            let key = row.text(0)?;
            Ok(ObservationFacts {
                uri: row
                    .opt_text(1)?
                    .map(|handle| format!("cairn://p/{key}/check-observations/{handle}")),
                failed: row.text(2)? == "failed",
                failure_kind: row.opt_text(3)?,
            })
        },
    )
    .await
    .ok()
    .flatten()
}

/// Fill each listed lane's citation from its observation: the address a row
/// journaled without one lacks and, for a failed verdict, the failure kind and
/// failing tests. Rows journaled before lanes cited observations, and lanes a
/// migration relinked, carry nothing else that says why a lane was red.
///
/// Bounded like the block it feeds: only the lanes the table lists are read,
/// a lane that was not red and already has its address is not read at all,
/// and only as many names are read as the block shows, across all lanes. How
/// many failed is the lane's own count, which the row kept.
pub async fn hydrate_lane_failures(
    db: &LocalDb,
    snapshot: &mut LaneSnapshot,
    max_rows: usize,
    max_names: usize,
) {
    let mut names_left = max_names;
    for lane in snapshot.systematic_checks.iter_mut().take(max_rows) {
        // Only a lane that was red at resolution shows failures; a pending or
        // running one shows no result, stale or not.
        let red = lane.state == "failed";
        let counted = lane.failed;
        let Some(LaneObservation::Cited { id, uri }) = &mut lane.observation else {
            continue;
        };
        if !red && uri.is_some() {
            continue;
        }
        let Some(facts) = observation_facts(db, id).await else {
            continue;
        };
        if uri.is_none() {
            *uri = facts.uri;
        }
        if !red || !facts.failed {
            continue;
        }
        let id = id.clone();
        let names = if names_left == 0 {
            Vec::new()
        } else {
            db.query_all(
                "SELECT test_id FROM check_test_results
                  WHERE observation_id = ?1 AND status = 'failed'
                  ORDER BY test_id LIMIT ?2",
                params![id.as_str(), names_left as i64],
                |row| row.text(0),
            )
            .await
            .unwrap_or_default()
        };
        names_left -= names.len().min(names_left);
        let total = counted.unwrap_or(0).max(names.len());
        lane.failure = Some(ObservedFailure {
            kind: facts.failure_kind,
            names,
            total,
        });
    }
}

/// The execution that produced a pull request's owner: a producing job, or a
/// `pr` action run (CAIRN-1220).
pub async fn execution_id_for_owner(db: &LocalDb, owner_id: &str) -> Option<String> {
    db.query_opt(
        "SELECT COALESCE((SELECT execution_id FROM jobs WHERE id = ?1),
                         (SELECT execution_id FROM action_runs WHERE id = ?1))",
        (owner_id.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
}

async fn execution_at_resolution(db: &LocalDb, owner_id: &str) -> Option<ExecutionAtResolution> {
    let id = execution_id_for_owner(db, owner_id).await?;
    let execution_status = db
        .query_opt(
            "SELECT status FROM executions WHERE id = ?1",
            (id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .ok()
        .flatten()
        .flatten();
    let jobs = db
        .query_all(
            "SELECT uri_segment, status FROM jobs WHERE execution_id = ?1 ORDER BY created_at, id",
            (id.clone(),),
            |row| {
                Ok(JobAtResolution {
                    node: row.opt_text(0)?,
                    status: row.opt_text(1)?,
                })
            },
        )
        .await
        .unwrap_or_default();
    Some(ExecutionAtResolution {
        id: Some(id),
        execution_status,
        jobs,
    })
}

pub struct LaneSnapshotContext<'a> {
    pub wave: Option<&'a ReviewWaveAtResolution>,
    pub agent_merge: bool,
}

pub async fn lane_snapshot_for_job(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    mr_id: &str,
    landed_source: Option<&str>,
    judged_source: Option<&str>,
    context: LaneSnapshotContext<'_>,
) -> LaneSnapshot {
    let LaneSnapshotContext { wave, agent_merge } = context;
    let recorded = db
        .query_opt(
            "SELECT head_sha, project_id, source_branch FROM merge_requests WHERE id = ?1",
            (mr_id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string());
    let recorded_head = recorded
        .as_ref()
        .ok()
        .and_then(|row| row.as_ref())
        .and_then(|(head, _, _)| head.clone());
    // The head a landing consumed outranks a cached PR head. Never the
    // recorded `merged_source_commit`: that is the cleanup coordinate, a
    // squash the landing moved the source onto, which no lane judged.
    // The head the merger decided on outranks the one the landing consumed:
    // a landing that carried the source onto its target consumed a commit
    // created during the merge, which no lane could have run on.
    let head = judged_source
        .or(landed_source)
        .map(str::to_string)
        .or(recorded_head);
    let landed_head = landed_source
        .filter(|landed| Some(*landed) != head.as_deref())
        .map(str::to_string);
    let lanes = bounded_lane_read(
        LANE_SNAPSHOT_BOUND,
        head.as_deref(),
        lanes_at_head(orch, db, job_id, head.as_deref(), wave),
    )
    .await;
    let mut snapshot = match lanes {
        Ok(systematic_checks) => LaneSnapshot {
            head,
            systematic_checks,
            ..LaneSnapshot::default()
        },
        Err(reason) => {
            log::warn!("PR owner {job_id}: the resolution's lane snapshot is unread: {reason}");
            LaneSnapshot::unread(head, reason)
        }
    };
    if snapshot.unread.is_none() {
        if agent_merge {
            if snapshot
                .systematic_checks
                .iter()
                .any(LaneAtResolution::unverified)
            {
                let read = match (recorded, snapshot.head.as_deref()) {
                    (Ok(Some((_, project, branch))), Some(head)) => {
                        bounded_credit_read(
                            CARRY_CREDIT_BOUND,
                            credit_from_identical_heads(
                                orch,
                                db,
                                job_id,
                                (&project, &branch, head),
                                &mut snapshot.systematic_checks,
                                |id, state| async move {
                                    lane_observation(db, id.as_deref(), &state).await
                                },
                            ),
                        )
                        .await
                    }
                    (Err(reason), _) => Err(reason),
                    _ => Err("the branch or its merged head was not recorded".to_string()),
                };
                snapshot.credit_unread = read.err();
            }
            snapshot.credited = Some(snapshot.credited_lanes());
            let gaps = tokio::time::timeout(
                PLATFORM_GAP_BOUND,
                crate::execution::checks_status::platform_gaps_for_job(
                    orch,
                    job_id,
                    snapshot.head.as_deref(),
                ),
            )
            .await
            .unwrap_or_else(|_| {
                log::debug!(
                    "PR owner {job_id}: platform gaps unread within {PLATFORM_GAP_BOUND:?}"
                );
                Vec::new()
            });
            snapshot.platform_gaps = Some(answered_gaps(gaps, &snapshot.systematic_checks));
        }
        snapshot.unverified = Some(snapshot.unverified_lanes());
    }
    snapshot.landed_head = landed_head;
    snapshot.execution = execution_at_resolution(db, job_id).await;
    snapshot
}

/// How long an agent's merge waits for its platform gaps. They are usually
/// remembered from the handoff notice; a cold read walks the touched crates'
/// module trees, and one that outlasts this records no gaps.
const PLATFORM_GAP_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// Every gap, each file marked with the lane whose verdict on the merged head,
/// red or green, answered it. All are stored, answered or not, so the share
/// of gated merges that had a platform verdict can be read from the record;
/// the reply names only what stayed unanswered.
fn answered_gaps(
    gaps: Vec<crate::execution::platform_gaps::PlatformGap>,
    lanes: &[LaneAtResolution],
) -> Vec<crate::execution::platform_gaps::PlatformGap> {
    let has_verdict = |name: &str| {
        lanes.iter().any(|lane| {
            lane.name == name
                && lane.no_verdict.is_none()
                && matches!(lane.state.as_str(), "passed" | "failed")
        })
    };
    gaps.into_iter()
        .map(|mut gap| {
            gap.answer(&has_verdict);
            gap
        })
        .collect()
}

// Credit is supplemental: allow about two p99 projection reads without
// delaying the authoritative resolution behind an arbitrarily long chain.
const CARRY_CREDIT_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

pub async fn bounded_credit_read(
    bound: std::time::Duration,
    read: impl std::future::Future<Output = Result<(), String>>,
) -> Result<(), String> {
    tokio::time::timeout(bound, read)
        .await
        .unwrap_or_else(|_| Err(format!("carry credit read exceeded {bound:?}")))
}

/// `head` as an unread reason names it.
fn head_label(head: Option<&str>) -> String {
    head.map(|head| format!("`{}`", short_head(head)))
        .unwrap_or_else(|| "the pull request's head".to_string())
}

/// `read`, or why its lanes are unread when it does not finish within `bound`.
pub async fn bounded_lane_read(
    bound: std::time::Duration,
    head: Option<&str>,
    read: impl std::future::Future<Output = Result<Vec<LaneAtResolution>, String>>,
) -> Result<Vec<LaneAtResolution>, String> {
    tokio::time::timeout(bound, read).await.unwrap_or_else(|_| {
        Err(format!(
            "the lanes on {} could not be read within {bound:?}",
            head_label(head)
        ))
    })
}

/// Each lane as the resolution found it at `head`, or why the check
/// projection could not be read.
async fn lanes_at_head(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    head: Option<&str>,
    wave: Option<&ReviewWaveAtResolution>,
) -> Result<Vec<LaneAtResolution>, String> {
    // The landed head owns its verdicts, including write checks performed
    // after an older review wave began.
    let statuses = match head {
        Some(head) => {
            crate::execution::checks_status::node_check_statuses_at_head(orch, job_id, head).await
        }
        None => crate::execution::checks_status::node_check_statuses(orch, job_id).await,
    }
    .ok_or_else(|| {
        format!(
            "the check projection for {} could not be read",
            head_label(head)
        )
    })?;
    let head = head.map(str::to_string);
    // Only review lanes still lacking a verdict may fall back to the retained
    // wave. Its coordinate remains explicit; it never hides a newer verdict.
    let wave_head = wave
        .and_then(|wave| wave.head.clone())
        .filter(|wave_head| Some(wave_head) != head.as_ref());
    let wave_statuses = match wave_head.as_deref() {
        Some(wave_head) => {
            crate::execution::checks_status::node_check_statuses_at_head(orch, job_id, wave_head)
                .await
                .unwrap_or_default()
        }
        None => Vec::new(),
    };
    let mut systematic_checks = Vec::with_capacity(statuses.len());
    for status in &statuses {
        let Some((mut lane, observed)) =
            lane_on_merged_head(status, wave, wave_head.as_deref(), &wave_statuses)
        else {
            continue;
        };
        lane.observation =
            Some(lane_observation(db, observed.observation_id.as_deref(), &lane.state).await);
        systematic_checks.push(lane);
    }
    Ok(systematic_checks)
}

/// The lane `status` reads on the merged head, and the status its evidence is
/// cited from. A review lane with no verdict there that the retained wave
/// planned shows the wave's reading at the wave's own head (`verifiedOn`), for
/// provenance only: whether the lane had a verdict, and whose a red is, are
/// always the merged head's, so an older wave's pass or red never answers for
/// a head it did not judge.
pub fn lane_on_merged_head<'a>(
    status: &'a crate::execution::checks_status::NodeCheckStatus,
    wave: Option<&ReviewWaveAtResolution>,
    wave_head: Option<&str>,
    wave_statuses: &'a [crate::execution::checks_status::NodeCheckStatus],
) -> Option<(
    LaneAtResolution,
    &'a crate::execution::checks_status::NodeCheckStatus,
)> {
    let mut lane = LaneAtResolution::from_status(status)?;
    let review = lane.when.as_deref() == Some("review");
    let in_wave = |named_only: bool| {
        review
            && wave.is_some_and(|wave| match wave.lanes.as_ref() {
                Some(names) => names.contains(&lane.name),
                None => !named_only,
            })
    };
    // `wave_head` is set only when the retained wave planned an older head;
    // its plan says nothing about whether this head's lane is queued.
    let (no_verdict, main_own) = classify_lane(status, wave_head.is_none() && in_wave(false));
    let mut observed = status;
    if !lane.has_verdict() && in_wave(true) {
        if let Some(earlier) = wave_statuses
            .iter()
            .find(|earlier| earlier.name == status.name)
        {
            if let Some(mut earlier_lane) = LaneAtResolution::from_status(earlier) {
                // The lane's cadence and policy are the merged head's; only
                // its reading and evidence come from the older coordinate.
                earlier_lane.when = lane.when.take();
                earlier_lane.policy = lane.policy.take();
                lane = earlier_lane;
                if lane.verified_on.is_none() {
                    lane.verified_on = wave_head.map(|head| LaneHead {
                        head: head.to_string(),
                    });
                }
                observed = earlier;
            }
        }
    }
    lane.no_verdict = no_verdict;
    lane.main_own = main_own;
    Some((lane, observed))
}

/// The review wave in flight for `job_id`, which resolving the issue
/// will cancel: its attempt id. A wave still planning has published no head,
/// and its attempt row names it.
pub struct ReviewWaveAtResolution {
    pub attempt: String,
    pub head: Option<String>,
    pub lanes: Option<std::collections::HashSet<String>>,
}

#[cfg(test)]
pub(crate) async fn lane_snapshot_for_test(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    head: &str,
    landed: &str,
) -> serde_json::Value {
    serde_json::to_value(
        lane_snapshot_for_job(
            orch,
            db,
            job_id,
            "mr-a",
            Some(landed),
            Some(head),
            LaneSnapshotContext {
                wave: None,
                agent_merge: false,
            },
        )
        .await,
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each missing verdict is told apart by why it is missing, and a red or
    /// hold that is main's own is never the branch's missing verdict.
    #[test]
    fn a_lane_without_a_verdict_says_why_and_mains_own_is_set_apart() {
        use crate::execution::checks_base::{partition, tests::main_row};
        use crate::execution::checks_main::BaseMatch;
        use crate::execution::checks_status::{test_status, NodeCheckState};
        let classify = |status: &crate::execution::checks_status::NodeCheckStatus, planned| {
            classify_lane(status, planned)
        };
        let pending = test_status("rust-tests", "advisory", "review", NodeCheckState::Pending);
        assert_eq!(classify(&pending, true), (Some(NoVerdict::Queued), None));
        assert_eq!(classify(&pending, false), (Some(NoVerdict::NeverRan), None));
        let mut submitted = pending.clone();
        submitted.request_id = Some("req".to_string());
        assert_eq!(classify(&submitted, false), (Some(NoVerdict::Queued), None));
        let running = test_status("rust-tests", "advisory", "review", NodeCheckState::Running);
        assert_eq!(classify(&running, true), (Some(NoVerdict::Running), None));
        let mut ended = test_status("lint", "advisory", "review", NodeCheckState::Unverified);
        ended.declared_unverified = Some("no test ran".to_string());
        assert_eq!(
            classify(&ended, false),
            (
                Some(NoVerdict::Ended {
                    detail: Some("no test ran".to_string())
                }),
                None
            )
        );
        let passed = test_status("lint", "advisory", "review", NodeCheckState::Passed);
        assert_eq!(classify(&passed, false), (None, None));

        let mut held = test_status(
            "rust-lint",
            "advisory",
            "review",
            NodeCheckState::Unverified,
        );
        held.failure_kind = Some(
            crate::execution::checks::CheckFailureKind::BaseCompileHeld
                .as_str()
                .into(),
        );
        held.notice = Some("held: main does not compile".to_string());
        assert_eq!(
            classify(&held, true),
            (
                None,
                Some(MainOwn::BaseCompileHold {
                    detail: Some("held: main does not compile".to_string())
                })
            )
        );

        let mut red = test_status("rust-tests", "advisory", "review", NodeCheckState::Failed);
        let mut row = main_row("base0123456789", &[]);
        row.reference = "cairn://p/cairn/check-observations/7".to_string();
        row.platform = "macos".to_string();
        let found = Ok(Some((&row, BaseMatch::Commit)));
        let mut attribution = partition("base0123456789", "macos", "rust-tests", &[], found);
        // An attribution that placed no failure on main accounts for none.
        red.base_attribution = Some(attribution.clone());
        assert_eq!(classify(&red, false), (None, None));
        attribution.red_at_base.push("a::test".to_string());
        red.base_attribution = Some(attribution.clone());
        assert_eq!(
            classify(&red, false),
            (
                None,
                Some(MainOwn::RedAtBase {
                    base: "base0123456789".to_string(),
                    observation: Some("cairn://p/cairn/check-observations/7".to_string()),
                    platform: Some("macos".to_string()),
                    commit: None,
                })
            )
        );
        // A row of another commit on the base's tree is named by its commit.
        let mut tree = main_row("same0tree0commit", &[]);
        tree.reference = row.reference.clone();
        let mut by_tree = partition(
            "base0123456789",
            "linux",
            "rust-tests",
            &[],
            Ok(Some((&tree, BaseMatch::Tree))),
        );
        by_tree.red_at_base.push("a::test".to_string());
        red.base_attribution = Some(by_tree);
        assert_eq!(
            classify(&red, false),
            (
                None,
                Some(MainOwn::RedAtBase {
                    base: "base0123456789".to_string(),
                    observation: Some("cairn://p/cairn/check-observations/7".to_string()),
                    platform: Some("linux".to_string()),
                    commit: Some("same0tree0commit".to_string()),
                })
            )
        );
        // With no row at the base nothing is main's, whatever the buckets say.
        let mut absent = partition("base0123456789", "macos", "rust-tests", &[], Ok(None));
        absent.red_at_base.push("a::test".to_string());
        red.base_attribution = Some(absent);
        assert_eq!(classify(&red, false), (None, None));
        attribution.green_at_base.push("b::test".to_string());
        red.base_attribution = Some(attribution);
        assert_eq!(
            classify(&red, false),
            (None, None),
            "a failure green at base is the branch's"
        );
    }
}
