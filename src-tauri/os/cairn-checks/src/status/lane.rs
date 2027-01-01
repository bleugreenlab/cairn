use super::*;

pub fn check_state_from_facts(passed: bool, parsed: Option<&VerdictFacts<'_>>) -> NodeCheckState {
    match verdict_evidence_from_facts(passed, parsed) {
        VerdictEvidence::Failed => NodeCheckState::Failed,
        VerdictEvidence::Verified => NodeCheckState::Passed,
        VerdictEvidence::Unverified(_) => NodeCheckState::Unverified,
    }
}

pub fn earlier_build_note(lane: &LaneRow) -> Option<String> {
    let build = lane.earlier_build.as_deref()?;
    Some(format!(
        "{EARLIER_BUILD_LEAD} ({build}); {EARLIER_BUILD_TAIL}"
    ))
}

pub const EARLIER_BUILD_LEAD: &str = "recorded at this head by an earlier Cairn build";

pub const EARLIER_BUILD_TAIL: &str =
    "a verdict is reused only by the build that recorded it, so a new wave on this head runs \
     the lane again";

pub fn without_earlier_build_note(notice: &str) -> Option<String> {
    let Some(start) = notice.find(EARLIER_BUILD_LEAD) else {
        return Some(notice.to_string());
    };
    let end = notice[start..]
        .find(EARLIER_BUILD_TAIL)
        .map_or(notice.len(), |at| start + at + EARLIER_BUILD_TAIL.len());
    let before = notice[..start].trim_end().trim_end_matches(';');
    let after = notice[end..]
        .trim_start()
        .trim_start_matches(';')
        .trim_start();
    let kept = match (before.is_empty(), after.is_empty()) {
        (true, true) => return None,
        (false, true) => before.to_string(),
        (true, false) => after.to_string(),
        (false, false) => format!("{before}; {after}"),
    };
    Some(kept)
}

pub enum GateLane {
    Clear,
    Failed,
    NoVerdict(String),
}

pub fn is_gate_policy(policy: &str) -> bool {
    policy == CheckPolicy::Gate.as_str()
}

pub fn gate_lane(lane: &NodeCheckStatus) -> GateLane {
    match lane_existence(lane, WaveCadence::default()) {
        None => GateLane::Clear,
        Some(LaneExistence::Complete) if lane.state == NodeCheckState::Failed => GateLane::Failed,
        Some(LaneExistence::Complete) => GateLane::Clear,
        Some(existence) => GateLane::NoVerdict(existence.describe()),
    }
}

pub fn handoff_gate_lane(lane: &NodeCheckStatus) -> GateLane {
    match gate_lane(lane) {
        GateLane::Clear
            if lane.state != NodeCheckState::Passed || lane.observation_id.is_none() =>
        {
            GateLane::NoVerdict(LaneExistence::Absent.describe())
        }
        gate => gate,
    }
}

pub fn lane_existence(status: &NodeCheckStatus, cadence: WaveCadence) -> Option<LaneExistence> {
    if status.is_compile_held() {
        return Some(LaneExistence::Unverified(UnverifiedReason::Declared(
            "held by a main compile break".to_string(),
        )));
    }
    match status.state {
        NodeCheckState::NotApplicable | NodeCheckState::Unsupported => None,
        NodeCheckState::Running => Some(LaneExistence::Pending { running: true }),
        NodeCheckState::Pending => Some(
            if cadence.covers(&status.when) || status.has_open_request() {
                LaneExistence::Pending { running: false }
            } else {
                LaneExistence::Absent
            },
        ),
        NodeCheckState::Passed | NodeCheckState::Failed | NodeCheckState::Unverified => {
            let facts = status.parser.as_deref().map(|parser| VerdictFacts {
                parser: std::borrow::Cow::Borrowed(parser),
                selection: std::borrow::Cow::Borrowed(
                    status.selection.as_deref().unwrap_or("unknown"),
                ),
                complete: status.complete.unwrap_or(false),
                passed: status.passed.unwrap_or(0),
                failed: status.failed.unwrap_or(0),
                skipped: status.skipped.unwrap_or(0),
                unverified: status
                    .declared_unverified
                    .as_deref()
                    .map(std::borrow::Cow::Borrowed),
            });
            Some(row_existence(
                status.state != NodeCheckState::Failed,
                status.failure_kind.as_deref(),
                status.suppressed_after,
                facts.as_ref(),
            ))
        }
    }
}

pub fn empty_status(
    name: &str,
    policy: &str,
    when: &str,
    state: NodeCheckState,
) -> NodeCheckStatus {
    NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        pin_bump_suite: None,
        name: name.to_string(),
        state,
        policy: policy.to_string(),
        when: when.to_string(),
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
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        unverified_reason: None,
        progress: None,
        base_attribution: None,
        failures_account_for_red: false,
        evidence: None,
        plan_audit_note: None,
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn test_status(name: &str, policy: &str, when: &str, state: NodeCheckState) -> NodeCheckStatus {
    empty_status(name, policy, when, state)
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeCheckStatus {
    #[doc(hidden)]
    pub job_id: String,
    #[doc(hidden)]
    pub request_id: Option<String>,
    #[serde(skip)]
    #[doc(hidden)]
    pub pin_bump_suite: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub citation: Option<String>,
    pub name: String,
    pub state: NodeCheckState,
    pub policy: String,
    #[doc(hidden)]
    pub when: String,
    #[doc(hidden)]
    pub cached: Option<bool>,
    #[doc(hidden)]
    pub duration_ms: Option<i64>,
    pub ran_at: Option<i64>,
    pub passed: Option<usize>,
    pub failed: Option<usize>,
    pub skipped: Option<usize>,
    #[doc(hidden)]
    pub deferred: Option<usize>,
    pub parser: Option<String>,
    pub complete: Option<bool>,
    pub selection: Option<String>,
    #[doc(hidden)]
    pub suite_failures: Option<usize>,
    pub failure_names: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub plan_audit_note: Option<String>,
    pub output_tail: Option<String>,
    pub failure_kind: Option<String>,
    #[doc(hidden)]
    pub suppressed_after: Option<i64>,
    #[doc(hidden)]
    pub executor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub notice: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declared_unverified: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unverified_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub progress: Option<LaneProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub base_attribution: Option<BaseAttribution>,
    #[serde(skip)]
    #[doc(hidden)]
    pub failures_account_for_red: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub evidence: Option<EvidenceReconciliation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub lint_findings: Option<crate::lint_baseline::UnattributedLintFindings>,
}

#[doc(hidden)]
pub fn row_evidence(
    row: &CheckResultCacheEntry,
    parsed: Option<&ParsedCheckResult>,
    expects_enumeration: Option<bool>,
) -> EvidenceReconciliation {
    reconcile_evidence(EvidenceInputs {
        parsed,
        failure_kind: row.failure_kind.as_deref(),
        expects_enumeration,
        persisted: None,
        reused_from: (row.cached == Some(true)).then(|| {
            format!(
                "the execution recorded for identical inputs at tree {}",
                row.tree_hash.get(..12).unwrap_or(&row.tree_hash)
            )
        }),
        retained_tally_mismatch: None,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeCheckState {
    Passed,
    Unverified,
    Failed,
    Running,
    Pending,
    NotApplicable,
    Unsupported,
}

impl NodeCheckState {
    pub fn settled_label(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Unverified => "unverified",
            Self::Failed => "failed",
            Self::Running => "running",
            Self::Pending => "no verdict recorded at this head",
            Self::NotApplicable => "not applicable",
            Self::Unsupported => "unsupported",
        }
    }
}

pub fn unsupported_lanes<'a>(
    job_id: &str,
    unsupported: &'a BTreeMap<String, UnsupportedCheck>,
) -> impl Iterator<Item = NodeCheckStatus> + 'a {
    let job_id = job_id.to_string();
    unsupported.iter().map(move |(name, check)| {
        let declared = |field: &str, default: &str| {
            check
                .declared
                .get(field)
                .and_then(serde_yaml::Value::as_str)
                .unwrap_or(default)
                .to_string()
        };
        NodeCheckStatus {
            observation_id: None,
            citation: None,
            job_id: job_id.clone(),
            request_id: None,
            pin_bump_suite: None,
            name: name.clone(),
            state: NodeCheckState::Unsupported,
            policy: declared("policy", CheckPolicy::Advisory.as_str()),
            when: declared("when", CheckWhen::Write.as_str()),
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
            notice: Some(check.notice.clone()),
            lint_findings: None,
            declared_unverified: None,
            unverified_reason: None,
            progress: None,
            base_attribution: None,
            failures_account_for_red: false,
            evidence: Some(crate::check_evidence::unsupported_evidence()),
            plan_audit_note: None,
        }
    })
}

#[doc(hidden)]
pub fn with_unsupported_lanes(
    mut statuses: Vec<NodeCheckStatus>,
    job_id: &str,
    unsupported: &BTreeMap<String, UnsupportedCheck>,
) -> Vec<NodeCheckStatus> {
    if unsupported.is_empty() {
        return statuses;
    }
    statuses.extend(unsupported_lanes(job_id, unsupported));
    statuses.sort_by(|a, b| a.name.cmp(&b.name));
    statuses
}

pub fn clear_conflicting_verdict(status: &mut NodeCheckStatus, diagnostic: &str) {
    status.state = NodeCheckState::Pending;
    status.request_id = None;
    status.observation_id = None;
    status.citation = None;
    status.cached = None;
    status.duration_ms = None;
    status.ran_at = None;
    status.passed = None;
    status.failed = None;
    status.skipped = None;
    status.deferred = None;
    status.parser = None;
    status.complete = None;
    status.selection = None;
    status.suite_failures = None;
    status.failure_names.clear();
    status.plan_audit_note = None;
    status.output_tail = None;
    status.failure_kind = None;
    status.suppressed_after = None;
    status.executor = None;
    status.notice = Some(format!("Conflicts with base: {diagnostic}. No current verdict; earlier observations remain in history."));
    status.declared_unverified = None;
    status.unverified_reason = None;
    status.progress = None;
    status.base_attribution = None;
    status.evidence = None;
}

pub fn append_durability_notices(
    statuses: &mut [NodeCheckStatus],
    durability: Result<Vec<ReviewDurabilityError>, String>,
) {
    for status in statuses
        .iter_mut()
        .filter(|status| status.when == CheckWhen::Review.as_str())
    {
        let notices = match &durability {
            Ok(errors) => errors
                .iter()
                .filter(|error| error.member == status.name)
                .map(|error| {
                    format!(
                        "{} persistence failed for {}: {}",
                        error.step, error.member, error.error
                    )
                })
                .collect::<Vec<_>>(),
            Err(error) => vec![format!("Review durability status unreadable: {error}")],
        };
        for message in notices {
            append_notice(status, &message);
        }
    }
}

pub fn append_notice(status: &mut NodeCheckStatus, message: &str) {
    let notice = status.notice.get_or_insert_with(String::new);
    if notice.contains(message) {
        return;
    }
    if !notice.is_empty() {
        notice.push(' ');
    }
    notice.push_str(message);
}

pub fn applicable_check_names(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    changed: &[cairn_core_base::jj::GraphFileChange],
    project_root: &Path,
    workspace: bool,
    main: bool,
) -> HashSet<String> {
    let expected_toolchain =
        crate::check_identity::expected_planning_toolchain(checks, project_root);
    let mut plans = plan_checks(checks, inputs, changed, &expected_toolchain);
    if workspace {
        crate::selection::consider_workspace_inputs(&mut plans);
    }
    plans
        .into_iter()
        .filter(|plan| {
            plan.applies
                || main && crate::selection::keyed_by_change(inputs.for_check(&plan.name), changed)
        })
        .map(|plan| plan.name)
        .collect()
}

#[doc(hidden)]
pub const MAIN_ONLY_NOTICE: &str = "main cadence only: runs on the default branch after merges";

pub fn main_only_rollup(names: &[&str]) -> String {
    format!("main cadence only ({}): {}", names.len(), names.join(", "))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneEvidence {
    Recorded,
    NotApplicable,
    Running,
    Pending,
}

pub fn lane_evidence(has_row: bool, not_applicable: bool, started: bool) -> LaneEvidence {
    if has_row {
        LaneEvidence::Recorded
    } else if not_applicable {
        LaneEvidence::NotApplicable
    } else if started {
        LaneEvidence::Running
    } else {
        LaneEvidence::Pending
    }
}

pub fn row_attempted_nothing(row: &CheckResultCacheEntry) -> bool {
    row.failure_kind
        .as_deref()
        .and_then(CheckFailureKind::from_stored)
        .is_some_and(CheckFailureKind::attempted_nothing)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WaveCadence {
    pub review: bool,
    pub write: bool,
}

impl WaveCadence {
    pub fn new(review: bool, write: bool) -> Self {
        Self { review, write }
    }

    pub fn any(self) -> bool {
        self.review || self.write
    }

    pub fn covers(self, when: &str) -> bool {
        (self.review && when == CheckWhen::Review.as_str())
            || (self.write && when == CheckWhen::Write.as_str())
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl WaveCadence {
    #[doc(hidden)]
    pub fn reviewing_for_test() -> Self {
        Self {
            review: true,
            write: false,
        }
    }

    #[doc(hidden)]
    pub fn writing_for_test() -> Self {
        Self {
            review: false,
            write: true,
        }
    }
}

impl NodeCheckStatus {
    #[doc(hidden)]
    pub fn is_compile_held(&self) -> bool {
        self.failure_kind.as_deref() == Some(CheckFailureKind::BaseCompileHeld.as_str())
    }

    pub fn is_submission_lane(&self) -> bool {
        [CheckWhen::Handoff.as_str(), CheckWhen::Batch.as_str()].contains(&self.when.as_str())
    }

    pub fn has_open_request(&self) -> bool {
        (self.pin_bump_suite.is_some() || self.is_submission_lane())
            && self.progress.is_some()
            && matches!(
                self.state,
                NodeCheckState::Pending | NodeCheckState::Running
            )
    }

    pub fn submission_ended_without_verdict(&self) -> bool {
        self.is_submission_lane()
            && self.state == NodeCheckState::Pending
            && self.progress.is_none()
    }
}

impl NodeCheckStatus {
    pub fn citation_suffix(&self) -> String {
        self.citation
            .as_deref()
            .map(|citation| format!(" {citation}"))
            .unwrap_or_default()
    }
}
