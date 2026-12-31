use super::*;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct CancelledLane {
    pub name: String,
    pub input_hash: String,
    pub cause: String,
}

pub const WAKE_DETAILED_FAILURES: usize = 4;

pub const WAKE_EXCERPT_CHARS: usize = 600;

pub const WAKE_ROLLUP_NAMES: usize = 12;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct WaveCancellations {
    pub lanes: Vec<CancelledLane>,
    pub settled_at: i64,
    pub by_restart: bool,
}

#[doc(hidden)]
pub fn format_check_wake_body(
    lanes: &[LaneRow],
    unanswered: &[String],
    held: &[(String, String)],
    unsupported: &BTreeMap<String, UnsupportedCheck>,
    attributions: &HashMap<String, BaseAttribution>,
    cancellations: Option<&WaveCancellations>,
) -> Option<String> {
    let mut cancelled: Vec<&CancelledLane> = cancellations
        .map(|wave| {
            wave.lanes
                .iter()
                .filter(|cancelled| !unsupported.contains_key(&cancelled.name))
                .filter(|cancelled| {
                    !lanes.iter().any(|lane| {
                        lane.row.check_name == cancelled.name
                            && (lane.row.input_hash == cancelled.input_hash
                                || lane.row.ran_at > wave.settled_at)
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    cancelled.sort_by(|left, right| left.name.cmp(&right.name));
    cancelled.dedup_by(|left, right| left.name == right.name);
    let mut lanes: Vec<&LaneRow> = lanes
        .iter()
        .filter(|lane| !unsupported.contains_key(&lane.row.check_name))
        .filter(|lane| {
            !cancelled
                .iter()
                .any(|cancelled| cancelled.name == lane.row.check_name)
        })
        .collect();
    let unanswered: Vec<&String> = unanswered
        .iter()
        .filter(|name| !unsupported.contains_key(*name))
        .filter(|name| !cancelled.iter().any(|cancelled| &cancelled.name == *name))
        .collect();
    if lanes.is_empty()
        && unanswered.is_empty()
        && held.is_empty()
        && unsupported.is_empty()
        && cancelled.is_empty()
    {
        return None;
    }
    lanes.sort_by(|left, right| left.row.check_name.cmp(&right.row.check_name));
    let mut failing: Vec<&CheckResultCacheEntry> = Vec::new();
    let mut uncharged: Vec<&CheckResultCacheEntry> = Vec::new();
    let mut no_verdict: Vec<(&CheckResultCacheEntry, LaneExistence)> = Vec::new();
    let mut passing: Vec<String> = Vec::new();
    let mut not_applicable: Vec<String> = Vec::new();
    let mut unplaceable: Vec<String> = Vec::new();
    let mut unreadable: Vec<String> = Vec::new();
    let mut configuration_warnings = Vec::new();
    for lane in &lanes {
        let row = &lane.row;
        if row_attempted_nothing(row) {
            if row_kind_is(row, CheckFailureKind::UnknownExecutorName) {
                configuration_warnings.push(row);
            } else if row_kind_is(row, CheckFailureKind::ConfigUnreadable) {
                unreadable.push(row.check_name.clone());
            } else {
                unplaceable.push(row.check_name.clone());
            }
            continue;
        }
        match entry_existence(row) {
            LaneExistence::Complete if row.passed => passing.push(row.check_name.clone()),
            LaneExistence::Complete => match attributions.get(&row.check_name) {
                Some(attribution) if attribution.accounted_by_base() => uncharged.push(row),
                _ => failing.push(row),
            },
            LaneExistence::NoSelectableWork => not_applicable.push(row.check_name.clone()),
            existence => no_verdict.push((row, existence)),
        }
    }
    let mut without_verdict: Vec<(String, String)> = no_verdict
        .iter()
        .map(|(row, existence)| {
            (
                row.check_name.clone(),
                wake_no_verdict_detail(row, existence),
            )
        })
        .chain(unanswered.iter().map(|name| {
            (
                (*name).clone(),
                "no verdict recorded at this head".to_string(),
            )
        }))
        .chain(held.iter().cloned())
        .collect();
    without_verdict.sort_by(|left, right| left.0.cmp(&right.0));
    let silent = without_verdict.len() + cancelled.len();
    let judged = passing.len() + failing.len() + uncharged.len() + silent;
    let clean = failing.is_empty() && uncharged.is_empty() && silent == 0;
    let mut out = match (failing.len(), silent) {
        (failed, silent) if !uncharged.is_empty() => {
            let failed = match failed {
                0 => "none failing".to_string(),
                failed => format!("{failed} of {judged} failing"),
            };
            let silent = match silent {
                0 => String::new(),
                silent => format!(", {silent} without a verdict"),
            };
            let lanes = match uncharged.len() {
                1 => "1 lane".to_string(),
                red => format!("{red} lanes"),
            };
            format!(
                "Project checks on this node: {failed}{silent}; {lanes} red only with failures \
                 the exact base also fails or main fails now and then.\n"
            )
        }
        (0, 0) if passing.is_empty() => "Project checks on this node: no lane holds a verdict.".to_string(),
        (0, 0) => format!(
            "Project checks on this node: all {} passing ({}).",
            passing.len(),
            join_capped(&passing, WAKE_ROLLUP_NAMES)
        ),
        (0, silent) => format!(
            "Project checks on this node: none failing; {silent} of {judged} without a verdict.\n"
        ),
        (failed, 0) => format!("Project checks on this node: {failed} of {judged} failing.\n"),
        (failed, silent) => format!(
            "Project checks on this node: {failed} of {judged} failing, {silent} without a verdict.\n"
        ),
    };
    let reds: Vec<&CheckResultCacheEntry> = failing.iter().chain(&uncharged).copied().collect();
    for row in reds.iter().take(WAKE_DETAILED_FAILURES) {
        out.push_str(&format!(
            "\n- \u{2717} {} \u{2014} {}",
            row.check_name,
            wake_failure_detail(row, attributions.get(&row.check_name))
        ));
    }
    if reds.len() > WAKE_DETAILED_FAILURES {
        let rest: Vec<String> = reds
            .iter()
            .skip(WAKE_DETAILED_FAILURES)
            .map(|row| row.check_name.clone())
            .collect();
        out.push_str(&format!(
            "\n- \u{2717} also failing: {}",
            join_capped(&rest, WAKE_ROLLUP_NAMES)
        ));
    }
    for (name, detail) in without_verdict.iter().take(WAKE_DETAILED_FAILURES) {
        out.push_str(&format!("\n- \u{2298} {name} \u{2014} {detail}"));
    }
    if without_verdict.len() > WAKE_DETAILED_FAILURES {
        let rest: Vec<String> = without_verdict
            .iter()
            .skip(WAKE_DETAILED_FAILURES)
            .map(|(name, _)| name.clone())
            .collect();
        out.push_str(&format!(
            "\n- \u{2298} also without a verdict: {}",
            join_capped(&rest, WAKE_ROLLUP_NAMES)
        ));
    }
    let rerun = if cancellations.is_some_and(|wave| wave.by_restart) {
        "the runner's next boot re-runs its wave"
    } else {
        "it runs again the next time checks run for this tree"
    };
    for lane in cancelled.iter().take(WAKE_DETAILED_FAILURES) {
        out.push_str(&format!(
            "\n- \u{2298} {} \u{2014} cancelled before it produced a verdict on this head: {}; \
             no verdict was recorded, and {rerun}",
            lane.name, lane.cause
        ));
    }
    if cancelled.len() > WAKE_DETAILED_FAILURES {
        let rest: Vec<String> = cancelled
            .iter()
            .skip(WAKE_DETAILED_FAILURES)
            .map(|lane| lane.name.clone())
            .collect();
        out.push_str(&format!(
            "\n- \u{2298} also cancelled without a verdict: {}",
            join_capped(&rest, WAKE_ROLLUP_NAMES)
        ));
    }
    if !clean && !passing.is_empty() {
        out.push_str(&format!(
            "\n- \u{2713} passing: {}",
            join_capped(&passing, WAKE_ROLLUP_NAMES)
        ));
    }
    if !not_applicable.is_empty() {
        out.push_str(&format!(
            "\n- not applicable (nothing in their domain changed): {}",
            join_capped(&not_applicable, WAKE_ROLLUP_NAMES)
        ));
    }
    for row in configuration_warnings {
        out.push_str(&format!(
            "\n- ⚠ {}: {}",
            row.check_name,
            configuration_warning(Some(&row.output_tail)),
        ));
    }
    for (names, why) in [
        (
            &unplaceable,
            "not placeable (no machine in the fleet can run them yet)",
        ),
        (
            &unreadable,
            "not run (this build cannot read the project's .cairn/config.yaml)",
        ),
    ] {
        if !names.is_empty() {
            out.push_str(&format!(
                "\n- ⚠ {why}: {}",
                join_capped(names, WAKE_ROLLUP_NAMES)
            ));
        }
    }
    for (name, check) in unsupported {
        out.push_str(&format!("\n- {name}: {}", check.notice));
    }
    for lane in &lanes {
        if let Some(note) = newer_attempt_note(lane) {
            out.push_str(&format!("\n- {}: {note}", lane.row.check_name));
        }
        if let Some(note) = plan_audit_not_evaluated(lane.row.target_results_json.as_deref()) {
            out.push_str(&format!(
                "\n- {}: plan audit: not evaluated ({note})",
                lane.row.check_name
            ));
        }
    }
    Some(out)
}

pub fn wake_no_verdict_detail(row: &CheckResultCacheEntry, existence: &LaneExistence) -> String {
    match existence {
        LaneExistence::Breaker { after } => {
            format!("not run \u{2014} suppressed after {after} infrastructure failures")
        }
        LaneExistence::Died { .. } => {
            format!(
                "died without a verdict \u{2014} {}",
                wake_failure_detail(row, None)
            )
        }
        LaneExistence::Empty => {
            let parsed = row
                .target_results_json
                .as_deref()
                .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
            let reason = match verdict_evidence(row.passed, parsed.as_ref()) {
                VerdictEvidence::Unverified(reason) => reason.to_string(),
                _ => CheckFailureKind::Selection.describe(row.duration_ms),
            };
            format!("no verdict \u{2014} {reason}")
        }
        LaneExistence::Unverified(_) => entry_evidence(row).words(),
        other => format!("no verdict \u{2014} {}", other.describe()),
    }
}

pub fn wake_failure_detail(
    row: &CheckResultCacheEntry,
    attribution: Option<&BaseAttribution>,
) -> String {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
    let kind = row
        .failure_kind
        .as_deref()
        .and_then(CheckFailureKind::from_stored);
    let mut names: Vec<String> = parsed
        .as_ref()
        .map(|p| p.failures.iter().map(|f| f.name.clone()).collect())
        .unwrap_or_default();
    if kind == Some(CheckFailureKind::TimedOut) && names.is_empty() {
        names = extract_running_tests(&row.output_tail);
    }
    let annotation = failed_annotation(
        kind,
        Some(row.duration_ms),
        parsed.as_ref().map(|p| p.passed),
        parsed.as_ref().map(|p| p.failed),
        parsed.as_ref().map(|p| p.suite_failures),
        &names,
    )
    .unwrap_or_else(|| format!("exit {}", row.exit_code));

    let named = kind != Some(CheckFailureKind::TimedOut) && !names.is_empty();
    let header = match attribution.filter(|_| named) {
        Some(attribution) => {
            let mut header = format!("{annotation}; {}", attribution.headline());
            for line in attribution.line_texts() {
                header.push_str(&format!("\n    {line}"));
            }
            header
        }
        None if named => format!("{annotation}: {}", join_failure_names(&names)),
        None => annotation,
    };
    let report = parsed
        .as_ref()
        .and_then(|p| p.report.as_deref())
        .filter(|report| !report.trim().is_empty());
    let excerpt = match report {
        Some(report) => report_excerpt(report, row.output_tail.trim_end(), WAKE_EXCERPT_CHARS),
        None if named => return header,
        None => {
            let excerpt = format_failure_excerpt(parsed.as_ref(), row.output_tail.trim_end());
            anchored_tail(excerpt.trim_end(), WAKE_EXCERPT_CHARS)
        }
    };
    if excerpt.trim().is_empty() {
        return header;
    }
    let indented = excerpt
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{header}\n{indented}")
}
