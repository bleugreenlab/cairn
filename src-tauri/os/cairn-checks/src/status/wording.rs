use super::*;

#[doc(hidden)]
pub fn unrecorded_output_tail(
    when: CheckWhen,
    started: bool,
    read_tail: impl FnOnce() -> Option<String>,
) -> Option<String> {
    if when == CheckWhen::Write && started {
        read_tail()
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn status_from_row(
    job_id: &str,
    request_id: Option<String>,
    command: Option<&str>,
    policy: CheckPolicy,
    when: CheckWhen,
    row: &CheckResultCacheEntry,
    executor: Option<String>,
    changed: Option<&BTreeSet<String>>,
) -> NodeCheckStatus {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<ParsedCheckResult>(s).ok());
    let failure_kind = row
        .failure_kind
        .as_deref()
        .and_then(CheckFailureKind::from_stored);
    let mut failure_names: Vec<String> = parsed
        .as_ref()
        .map(|p| p.failures.iter().map(|f| f.name.clone()).collect())
        .unwrap_or_default();
    if failure_kind == Some(CheckFailureKind::TimedOut) && failure_names.is_empty() {
        failure_names = extract_running_tests(&row.output_tail);
    }
    let output_tail = if row.passed {
        None
    } else {
        Some(format_failure_excerpt(
            parsed.as_ref(),
            row.output_tail.trim_end(),
        ))
        .filter(|s| !s.trim().is_empty())
    };
    let attempted_nothing = failure_kind.is_some_and(CheckFailureKind::attempted_nothing);
    let expects_enumeration = command.map(crate::check_parsers::is_test_runner_command);
    let evidence = row_evidence(row, parsed.as_ref(), expects_enumeration);
    let verdict = verdict_evidence_with_expectation(
        row.passed,
        parsed
            .as_ref()
            .map(ParsedCheckResult::verdict_facts)
            .as_ref(),
        expects_enumeration,
    );
    let state = if attempted_nothing {
        NodeCheckState::Unverified
    } else {
        match &verdict {
            VerdictEvidence::Failed => NodeCheckState::Failed,
            VerdictEvidence::Verified => NodeCheckState::Passed,
            VerdictEvidence::Unverified(_) => NodeCheckState::Unverified,
        }
    };
    let lint_findings = (state == NodeCheckState::Unverified)
        .then(|| {
            parsed.as_ref().and_then(|parsed| {
                crate::lint_baseline::unattributed_findings(&row.check_name, parsed, changed)
            })
        })
        .flatten();
    let failures_account_for_red = state == NodeCheckState::Failed
        && row.failure_kind.is_none()
        && !evidence.class.revokes_authority()
        && parsed
            .as_ref()
            .is_some_and(ParsedCheckResult::failures_account_for_red);
    NodeCheckStatus {
        observation_id: row.source_observation_id.clone(),
        citation: None,
        job_id: job_id.to_string(),
        request_id,
        pin_bump_suite: None,
        name: row.check_name.clone(),
        state,
        policy: policy.as_str().to_string(),
        when: when.as_str().to_string(),
        cached: row.cached,
        duration_ms: (!attempted_nothing).then_some(row.duration_ms),
        ran_at: Some(row.ran_at),
        passed: parsed.as_ref().map(|p| p.passed),
        failed: parsed.as_ref().map(|p| p.failed),
        skipped: parsed.as_ref().map(|p| p.skipped),
        deferred: parsed.as_ref().map(|p| p.deferred),
        parser: parsed.as_ref().map(|p| p.parser.clone()),
        complete: parsed.as_ref().map(|p| p.complete),
        selection: parsed.as_ref().map(|p| p.selection.clone()),
        suite_failures: parsed.as_ref().map(|p| p.suite_failures),
        failure_names,
        output_tail,
        failure_kind: row.failure_kind.clone(),
        suppressed_after: (row.infra_failure_streak >= crate::cache::OBSERVED_INFRA_FAILURE_BOUND)
            .then_some(row.infra_failure_streak),
        executor,
        notice: {
            let mut notices = Vec::new();
            if row.source_observation_evicted {
                notices.push("source observation evicted by retention".to_string());
            }
            if let Some(notice) = parsed.as_ref().and_then(ParsedCheckResult::transfer_notice) {
                notices.push(notice.to_string());
            }
            (!notices.is_empty()).then(|| notices.join(", "))
        },
        plan_audit_note: parsed
            .as_ref()
            .and_then(ParsedCheckResult::plan_audit_not_evaluated),
        lint_findings,
        declared_unverified: parsed.and_then(|p| p.unverified),
        unverified_reason: verdict.reason(),
        progress: None,
        base_attribution: None,
        failures_account_for_red,
        evidence: Some(evidence),
    }
}

pub fn status_fast_tier_label(status: &NodeCheckStatus) -> Option<String> {
    (status.selection.as_deref() == Some(crate::check_parsers::FAST_TIER_SELECTION)).then(|| {
        crate::check_parsers::fast_tier_label(
            status.passed.unwrap_or(0) + status.failed.unwrap_or(0),
            status.deferred.unwrap_or(0),
            status.skipped.unwrap_or(0),
        )
    })
}

pub fn annotation_with_notice(mut annotation: String, status: &NodeCheckStatus) -> String {
    if let Some(notice) = status.notice.as_deref().filter(|notice| !notice.is_empty()) {
        if !annotation.contains(notice) {
            if !annotation.is_empty() {
                annotation.push_str(", ");
            }
            annotation.push_str(notice);
        }
    }
    annotation
}

#[doc(hidden)]
pub fn format_status_annotation(status: &NodeCheckStatus) -> Option<String> {
    if status.is_compile_held() {
        return status.notice.clone();
    }
    if status.failure_kind.as_deref() == Some(CheckFailureKind::UnknownExecutorName.as_str()) {
        return Some(annotation_with_notice(
            configuration_warning(status.output_tail.as_deref()).to_string(),
            status,
        ));
    }
    if status.failure_kind.as_deref() == Some(CheckFailureKind::NotPlaceable.as_str()) {
        return Some(annotation_with_notice(
            not_placeable_annotation(status.output_tail.as_deref()),
            status,
        ));
    }
    if status.failure_kind.as_deref() == Some(CheckFailureKind::ConfigUnreadable.as_str()) {
        return Some(annotation_with_notice(
            UNREADABLE_CONFIG_ANNOTATION.to_string(),
            status,
        ));
    }
    if status.suppressed_after.is_some() {
        return Some(annotation_with_notice("suppressed".to_string(), status));
    }
    if status.state == NodeCheckState::Unsupported {
        return status.notice.clone();
    }
    if matches!(
        status.state,
        NodeCheckState::Running | NodeCheckState::Pending
    ) {
        if let Some(progress @ LaneProgress::Dispatching { .. }) = &status.progress {
            return Some(annotation_with_notice(progress.describe(0), status));
        }
    }
    let mut parts = Vec::new();
    match status.state {
        NodeCheckState::Unverified => {
            parts.push(unverified_words(status.unverified_reason.as_deref()));
        }
        NodeCheckState::Passed => {
            let test_counts = match (status.parser.as_deref(), status.passed, status.failed) {
                (Some(parser), Some(passed), Some(failed)) if is_test_runner_parser(parser) => {
                    Some((passed, failed))
                }
                _ => None,
            };
            if let Some(label) = status_fast_tier_label(status) {
                parts.push(label);
            } else if let Some((passed, failed)) = test_counts {
                let total = passed + failed;
                let skipped = status.skipped.unwrap_or(0);
                match (total, skipped) {
                    (0, 0) => parts.push("no tests matched the change".to_string()),
                    (0, skipped) => parts.push(format!("no tests ran, {skipped} skipped")),
                    (total, 0) => parts.push(format!("{total} tests")),
                    (total, skipped) => parts.push(format!("{total} tests, {skipped} skipped")),
                }
                if status.selection.as_deref() == Some("filtered") {
                    parts.push("filtered selection".to_string());
                }
            } else if let Some(ms) = status.duration_ms {
                parts.push(format_check_duration(ms));
            }
        }
        NodeCheckState::Failed => {
            if let Some(annotation) = failed_annotation(
                status
                    .failure_kind
                    .as_deref()
                    .and_then(CheckFailureKind::from_stored),
                status.duration_ms,
                status.passed,
                status.failed,
                status.suite_failures,
                &status.failure_names,
            ) {
                parts.push(annotation);
            }
            if let Some(label) = status_fast_tier_label(status) {
                parts.push(label);
            }
        }
        _ => {}
    }
    if let Some(note) = &status.plan_audit_note {
        parts.push(format!("plan audit: not evaluated ({note})"));
    }
    if let Some(machine) = &status.executor {
        parts.push(format!("on {machine}"));
    }
    if status.cached == Some(true) {
        parts.push("cached".to_string());
    }
    if let Some(notice) = &status.notice {
        parts.push(notice.clone());
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}

pub fn unverified_words(annotation: Option<&str>) -> String {
    match annotation {
        Some(annotation) if annotation.starts_with("unverified") => annotation.to_string(),
        Some(annotation) => format!("unverified \u{2014} {annotation}"),
        None => "unverified".to_string(),
    }
}

pub fn short_commit(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

#[doc(hidden)]
pub fn observation_citation(
    project_key: &str,
    check_name: &str,
    commit_sha: &str,
    number: u64,
) -> String {
    format!(
        "[{check_name}@{}]({})",
        short_commit(commit_sha),
        cairn_uri::build_project_check_observation_uri(project_key, number)
    )
}

// WHY: through `json_each` or a bare `project_id` filter, Turso walks the
// project's whole ledger by `(project_id, number)` (tens of seconds at 221k
// observations); one placeholder per id and `+project_id` keep each id a seek on
// the unique `id` index.
#[doc(hidden)]
pub fn observation_citations_sql(n: usize) -> String {
    format!(
        "SELECT id, check_name, commit_sha, number FROM check_result_observations
          WHERE +project_id = ? AND number IS NOT NULL AND id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

#[doc(hidden)]
pub async fn observation_citations(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    ids: Vec<String>,
) -> HashMap<String, String> {
    if ids.is_empty() {
        return HashMap::new();
    }
    use cairn_db::turso::Value as SqlValue;
    let (project_id, project_key) = (project_id.to_string(), project_key.to_string());
    db.read(|conn| {
        let (project_id, project_key, ids) = (project_id.clone(), project_key.clone(), ids.clone());
        Box::pin(async move {
            let mut citations = HashMap::new();
            for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                let params = std::iter::once(SqlValue::Text(project_id.clone()))
                    .chain(chunk.iter().cloned().map(SqlValue::Text))
                    .collect::<Vec<_>>();
                let mut rows = conn
                    .query(&observation_citations_sql(chunk.len()), params)
                    .await?;
                while let Some(row) = rows.next().await? {
                    let number = u64::try_from(row.i64(3)?).unwrap_or_default();
                    citations.insert(
                        row.text(0)?,
                        observation_citation(&project_key, &row.text(1)?, &row.text(2)?, number),
                    );
                }
            }
            Ok(citations)
        })
    })
    .await
    .map_err(|error| log::debug!("check observation citations unreadable: {error}"))
    .unwrap_or_default()
}

pub async fn cite_observations(db: &LocalDb, coords: &JobCoords, statuses: &mut [NodeCheckStatus]) {
    let ids = statuses
        .iter()
        .filter_map(|status| status.observation_id.clone())
        .collect::<Vec<_>>();
    let citations = observation_citations(db, &coords.project_id, &coords.project_key, ids).await;
    for status in statuses {
        status.citation = status
            .observation_id
            .as_ref()
            .and_then(|id| citations.get(id).cloned());
    }
}

pub fn not_placeable_annotation(output_tail: Option<&str>) -> String {
    let why = output_tail
        .and_then(|tail| tail.split(". ").next())
        .map(|sentence| sentence.trim().trim_end_matches('.'))
        .filter(|sentence| !sentence.is_empty())
        .unwrap_or("no machine in the fleet can run it");
    format!("not placeable — {why}; runs when a machine that satisfies it attaches")
}

pub const UNREADABLE_CONFIG_ANNOTATION: &str =
    "not run — this build cannot read the project's .cairn/config.yaml; runs once it loads";

pub fn configuration_warning(output_tail: Option<&str>) -> &str {
    output_tail
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .unwrap_or("Configuration error: unknown executor.name")
}

pub fn plan_audit_not_evaluated(target_results_json: Option<&str>) -> Option<String> {
    let json = target_results_json.filter(|json| json.contains("\"not-evaluated\""))?;
    serde_json::from_str::<ParsedCheckResult>(json)
        .ok()?
        .plan_audit_not_evaluated()
}

pub fn formatted_failure_names(status: &NodeCheckStatus) -> Option<String> {
    let parsed = ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: "node-status".to_string(),
        passed: status.passed.unwrap_or(0),
        failed: status.failed.unwrap_or(status.failure_names.len()),
        skipped: status.skipped.unwrap_or(0),
        suite_failures: status.suite_failures.unwrap_or(0),
        phases: None,
        deferred: 0,
        report: None,
        failures: status
            .failure_names
            .iter()
            .map(|name| crate::check_parsers::CheckFailure {
                name: name.clone(),
                message: None,
            })
            .collect(),
        unverified: None,
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    };
    format_failure_names(&parsed)
}
