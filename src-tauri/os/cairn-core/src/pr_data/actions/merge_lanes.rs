//! The paragraph an agent's merge reply ends with: which branch lanes that
//! applied to the change had no verdict on the head the merge landed. It reads
//! the lane snapshot the resolution recorded before its cascade cancelled the
//! review wave, so it says what the merge outran, not what is left after it.
//!
//! Agent-facing only. The operator's merge never renders it and it is never
//! told to the operator (tenets 1359 and 1500).

use super::resolution::{
    short_head, CarryCredit, LaneAtResolution, LaneObservation, LaneSnapshot, MainOwn, NoVerdict,
};

/// What the paragraph says beside the lanes themselves.
pub(super) struct MergeLaneContext<'a> {
    /// The merged node's `/checks`, which holds each lane's full detail.
    pub checks: Option<&'a str>,
    /// The merged issue repairs an open main incident, the one merge tenet
    /// 1529 lets land on named targeted evidence instead of every lane's
    /// verdict. Whether the merge note names that evidence is not known here.
    pub repairs_main: bool,
}

/// The paragraph for `lanes`: the snapshot the merge's resolution recorded,
/// or why it recorded none.
pub(super) fn merge_lanes_paragraph(
    lanes: Result<&LaneSnapshot, &str>,
    context: &MergeLaneContext<'_>,
) -> String {
    let checks = context.checks;
    let snapshot = match lanes {
        Ok(snapshot) => snapshot,
        Err(reason) => return unread(reason, checks),
    };
    if let Some(reason) = snapshot.unread.as_deref() {
        return unread(reason, checks);
    }
    let mut head = snapshot
        .head
        .as_deref()
        .map(|head| format!("the merged head `{}`", short_head(head)))
        .unwrap_or_else(|| "the merged head".to_string());
    // The landing's carry is Cairn's act, not a verdict the merger missed.
    if let Some(landed) = snapshot.landed_head.as_deref() {
        head.push_str(&format!(
            " (landed as `{}`, carried onto its target by the landing)",
            short_head(landed)
        ));
    }
    let applicable = snapshot
        .systematic_checks
        .iter()
        .filter(|lane| lane.applies_to_branch())
        .collect::<Vec<_>>();
    let unverified = applicable
        .iter()
        .copied()
        .filter(|lane| lane.unverified())
        .collect::<Vec<_>>();
    let mut groups: Vec<(&CarryCredit, Vec<(&str, &CarryCredit)>)> = Vec::new();
    for lane in &applicable {
        let Some(credit) = &lane.credited_from else {
            continue;
        };
        let line = (lane.name.as_str(), credit);
        match groups
            .iter_mut()
            .find(|(earlier, _)| earlier.head == credit.head)
        {
            Some((_, names)) => names.push(line),
            None => groups.push((credit, vec![line])),
        }
    }
    groups.sort_by_key(|(credit, _)| credit.carries);
    let credited = groups.iter().map(|(_, names)| names.len()).sum::<usize>();
    // A red main does not account for is the branch's own.
    let red = applicable
        .iter()
        .copied()
        .filter(|lane| lane.red_on_head() && lane.main_own.is_none())
        .collect::<Vec<_>>();
    let main_own = applicable
        .iter()
        .filter_map(|lane| {
            lane.main_own
                .as_ref()
                .map(|own| main_own_clause(&lane.name, own))
        })
        .collect::<Vec<_>>();
    // Code no branch lane compiles, which no main lane had answered on the
    // head: said right after the summary, whatever the lanes read. The record
    // keeps answered gaps too; only the unanswered files are named.
    let gap_lines: String = snapshot
        .platform_gaps
        .iter()
        .flatten()
        .flat_map(crate::execution::platform_gaps::merge_lines)
        .map(|line| format!("\n{line}"))
        .collect();
    if applicable.is_empty() {
        return format!("Branch lanes: none applies to this change on {head}.{gap_lines}");
    }
    let on_head = applicable.len() - unverified.len() - credited - main_own.len();
    let all_answered = unverified.is_empty() && red.is_empty() && main_own.is_empty();
    let mut out = if all_answered && credited == 0 {
        format!(
            "Branch lanes: every lane that applies to this change ({}) had a verdict on {head}.",
            applicable.len()
        )
    } else if all_answered {
        format!(
            "Branch lanes: every lane that applies to this change ({}) had a verdict: {on_head} on {head}, {credited} judged on the same patch at earlier heads.",
            applicable.len()
        )
    } else {
        let mut summary = format!(
            "Branch lanes on {head}: {} of {} that apply to this change had no verdict",
            unverified.len(),
            applicable.len()
        );
        if credited > 0 {
            summary.push_str(&format!(
                ", {on_head} had a verdict on this head, and {credited} were judged on earlier heads with the same patch"
            ));
        }
        match red.len() {
            0 => summary.push('.'),
            n if credited > 0 => {
                let verb = if n == 1 { "was" } else { "were" };
                summary.push_str(&format!("; {n} {verb} red on this head."));
            }
            1 => summary.push_str(", and 1 was red."),
            n => summary.push_str(&format!(", and {n} were red.")),
        }
        summary
    };
    out.push_str(&gap_lines);
    for lane in &unverified {
        out.push_str(&format!("\n- {}: {}", lane.name, no_verdict_reason(lane)));
    }
    for lane in &red {
        match lane.failed.filter(|failed| *failed > 0) {
            Some(failed) => out.push_str(&format!("\n- {}: red ({failed} failed)", lane.name)),
            None => out.push_str(&format!("\n- {}: red", lane.name)),
        }
    }
    if !main_own.is_empty() {
        out.push_str(&format!("\nMain's own: {}.", main_own.join("; ")));
    }
    for (credit, lanes) in groups {
        let carry = if credit.carries == 1 {
            "carry"
        } else {
            "carries"
        };
        let new_base = short_head(&credit.carried_onto);
        let base = match credit.earlier_base.as_deref() {
            Some(earlier) => format!("from `{}` onto `{new_base}`", short_head(earlier)),
            None => format!("onto base `{new_base}`"),
        };
        out.push_str(&format!(
            "
Judged on `{}` (the patch stayed unchanged across {} recorded {carry} {base}):",
            short_head(&credit.head),
            credit.carries,
        ));
        for (name, credit) in lanes {
            out.push_str(&format!(
                "
- {name}: {}{}",
                credit.verdict(),
                observation_suffix(credit.observation.as_ref()),
            ));
        }
    }
    if let Some(practice) = tenet_line(&unverified, &red, context.repairs_main) {
        out.push('\n');
        out.push_str(&practice);
    }
    let mut closing = Vec::new();
    if let Some(reason) = &snapshot.credit_unread {
        closing.push(format!(
            "Whether an earlier head with the same patch answered the remaining lanes could not be read ({}). The merge is unaffected.",
            reason.trim_end_matches('.')
        ));
    }
    if let Some(attempt) = applicable
        .iter()
        .find_map(|lane| lane.cancelled_by.as_deref())
    {
        closing.push(format!(
            "This merge cancelled review wave `{attempt}`; main's cadence runs the suites on the new tip."
        ));
    }
    if let (false, Some(checks)) = (unverified.is_empty() && red.is_empty(), checks) {
        closing.push(format!("Lane detail: {checks}"));
    }
    if !closing.is_empty() {
        out.push('\n');
        out.push_str(&closing.join(" "));
    }
    out
}

/// The line naming what the merge did against tenet 1529, or `None` when it
/// left nothing of the branch's own unanswered or red.
fn tenet_line(
    unverified: &[&LaneAtResolution],
    red: &[&LaneAtResolution],
    repairs_main: bool,
) -> Option<String> {
    let names = |lanes: &[&LaneAtResolution]| {
        lanes
            .iter()
            .map(|lane| lane.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut parts = Vec::new();
    if !unverified.is_empty() {
        parts.push(format!("without verdicts from: {}", names(unverified)));
    }
    if !red.is_empty() {
        parts.push(format!("over reds from: {}", names(red)));
    }
    if parts.is_empty() {
        return None;
    }
    let merged = format!("Merged {}", parts.join("; "));
    Some(if repairs_main {
        format!(
            "{merged}. This issue repairs an open main incident: tenet 1529 lets it merge on targeted evidence, which its merge note should name."
        )
    } else {
        format!(
            "{merged} (tenet 1529: an agent merges a head only once each branch lane that applies has a verdict on it, and not over a red of its own)."
        )
    })
}

fn unread(reason: &str, checks: Option<&str>) -> String {
    let read = checks
        .map(|checks| format!("; read {checks}"))
        .unwrap_or_default();
    format!(
        "Branch lanes: could not be read for the merged head ({}). The merge is unaffected{read}.",
        reason.trim_end_matches('.')
    )
}

fn no_verdict_reason(lane: &LaneAtResolution) -> String {
    let in_wave = |state: &str| match lane.cancelled_by.as_deref() {
        Some(attempt) => format!("{state} in review wave `{attempt}`, no verdict"),
        None => format!("{state}, no verdict"),
    };
    let reason = no_verdict_on_head(lane, in_wave);
    if let Some(earlier) = &lane.earlier_reading {
        return format!(
            "{reason} (an earlier head with the same patch read {} on `{}`)",
            earlier.state,
            short_head(&earlier.head),
        );
    }
    // An older wave's reading is shown for provenance; it is not this head's.
    match (&lane.verified_on, lane.state.as_str()) {
        (Some(earlier), state) if !matches!(state, "pending" | "running") => format!(
            "{reason} (an earlier wave read {state} on `{}`)",
            short_head(&earlier.head)
        ),
        _ => reason,
    }
}

fn no_verdict_on_head(lane: &LaneAtResolution, in_wave: impl Fn(&str) -> String) -> String {
    match &lane.no_verdict {
        // A row the run itself disowned: the lane's words, with the
        // observation that holds them.
        Some(NoVerdict::Ended {
            detail: Some(detail),
        }) if lane.state == "unverified" => {
            let cited = observation_suffix(lane.observation.as_ref());
            format!(
                "unverified \u{2014} {}{cited}",
                detail.trim_end_matches('.')
            )
        }
        Some(NoVerdict::Queued) => in_wave("queued"),
        Some(NoVerdict::Running) => in_wave("running"),
        Some(NoVerdict::NeverRan) => "never ran on this head".to_string(),
        Some(NoVerdict::Ended {
            detail: Some(detail),
        }) => {
            format!("ended without a verdict ({})", detail.trim_end_matches('.'))
        }
        Some(NoVerdict::Ended { detail: None }) => "ended without a verdict".to_string(),
        Some(NoVerdict::Unsupported { .. }) => "this build cannot run it".to_string(),
        None => "no verdict".to_string(),
    }
}

fn observation_suffix(observation: Option<&LaneObservation>) -> String {
    match observation {
        Some(LaneObservation::Cited { uri: Some(uri), .. }) => format!(" ({uri})"),
        Some(LaneObservation::Cited { id, uri: None }) => format!(" (observation `{id}`)"),
        _ => String::new(),
    }
}

fn main_own_clause(name: &str, own: &MainOwn) -> String {
    match own {
        MainOwn::BaseCompileHold {
            detail: Some(detail),
        } => format!(
            "{name} is held by a main compile break ({})",
            detail.trim_end_matches('.')
        ),
        MainOwn::BaseCompileHold { detail: None } => {
            format!("{name} is held by a main compile break")
        }
        MainOwn::RedAtBase {
            base,
            observation,
            platform,
            commit,
        } => {
            let mut clause = format!(
                "{name} failed only tests red on main at the base `{}`",
                short_head(base)
            );
            if let Some(platform) = platform {
                clause.push_str(&format!(" on {platform}"));
            }
            if let Some(observation) = observation {
                clause.push_str(&format!(" ({observation})"));
            }
            if let Some(commit) = commit {
                clause.push_str(&format!(
                    ", read from `{}`, which has the base's tree",
                    short_head(commit)
                ));
            }
            clause
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A lane whose row its run disowned names the run's reason in the words
    /// every surface uses, and the observation that holds them.
    #[test]
    fn an_unverified_lane_names_its_reason_and_observation() {
        const REASON: &str = "no baseline for main tree e67e1b2a197b (no recorded result carries a finding set for its inputs)";
        let mut unverified = lane(
            "rust-lint",
            "review",
            "unverified",
            Some(NoVerdict::Ended {
                detail: Some(REASON.to_string()),
            }),
        );
        unverified.observation = Some(LaneObservation::Cited {
            id: "obs".into(),
            uri: Some("cairn://p/cairn/check-observations/369655".into()),
        });
        let reply = merge_lanes_paragraph(Ok(&snapshot(vec![unverified])), &AGENT);
        assert!(
            reply.contains(&format!(
                "\n- rust-lint: unverified \u{2014} {REASON} (cairn://p/cairn/check-observations/369655)"
            )),
            "{reply}"
        );
        assert!(
            reply.contains("1 of 1 that apply to this change had no verdict"),
            "{reply}"
        );
    }

    fn lane(
        name: &str,
        when: &str,
        state: &str,
        no_verdict: Option<NoVerdict>,
    ) -> LaneAtResolution {
        LaneAtResolution {
            name: name.to_string(),
            state: state.to_string(),
            policy: Some("advisory".to_string()),
            when: Some(when.to_string()),
            passed: None,
            failed: None,
            skipped: None,
            ran_at: None,
            verified_on: None,
            observation: None,
            failure: None,
            cancelled_by: None,
            no_verdict,
            credited_from: None,
            earlier_reading: None,
            main_own: None,
        }
    }

    fn snapshot(lanes: Vec<LaneAtResolution>) -> LaneSnapshot {
        let mut snapshot = LaneSnapshot {
            head: Some("060f1aee6d16cafe".to_string()),
            systematic_checks: lanes,
            ..LaneSnapshot::default()
        };
        snapshot.unverified = Some(snapshot.unverified_lanes());
        snapshot
    }

    const AGENT: MergeLaneContext<'static> = MergeLaneContext {
        checks: Some("cairn://p/cairn/1/1/builder/checks"),
        repairs_main: false,
    };

    #[test]
    fn every_lane_with_a_verdict_is_one_line_counting_only_what_applies() {
        let lanes = snapshot(vec![
            lane("rust-tests", "review", "passed", None),
            lane("rust-fmt", "write", "passed", None),
            lane("dead-code", "review", "notApplicable", None),
            lane("macos-tests", "main", "pending", Some(NoVerdict::NeverRan)),
        ]);
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes: every lane that applies to this change (2) had a verdict on the merged head `060f1aee6d16`."
        );
    }

    fn credited(name: &str) -> LaneAtResolution {
        let mut lane = lane(name, "review", "pending", Some(NoVerdict::NeverRan));
        lane.credited_from = Some(CarryCredit {
            head: "0123456789ab".into(),
            state: "passed".into(),
            passed: Some(3),
            failed: None,
            skipped: None,
            observation: Some(LaneObservation::Cited {
                id: "obs".into(),
                uri: Some("cairn://p/cairn/check-observations/7".into()),
            }),
            carries: 1,
            earlier_base: Some("old".into()),
            carried_onto: "new".into(),
        });
        lane
    }

    #[test]
    fn credited_lanes_are_judged_on_an_earlier_head_not_the_merged_head() {
        let mut lanes = vec![lane("rust-lint", "review", "passed", None)];
        lanes.extend(
            [
                "frontend-tests",
                "lint",
                "rust-tests",
                "uri-wasm",
                "uri-wasm-inputs",
                "workspace-hack",
            ]
            .map(credited),
        );
        lanes[1].cancelled_by = Some("att-1".into());
        assert_eq!(
            merge_lanes_paragraph(Ok(&snapshot(lanes)), &AGENT),
            "Branch lanes: every lane that applies to this change (7) had a verdict: 1 on the merged head `060f1aee6d16`, 6 judged on the same patch at earlier heads.\n\
             Judged on `0123456789ab` (the patch stayed unchanged across 1 recorded carry from `old` onto `new`):\n\
             - frontend-tests: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             - lint: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             - rust-tests: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             - uri-wasm: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             - uri-wasm-inputs: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             - workspace-hack: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             This merge cancelled review wave `att-1`; main's cadence runs the suites on the new tip."
        );
    }

    #[test]
    fn only_uncredited_gaps_are_named_by_the_tenet() {
        let mut far = credited("lint");
        let credit = far.credited_from.as_mut().unwrap();
        credit.head = "far".into();
        credit.carries = 2;
        credit.earlier_base = None;
        let lanes = snapshot(vec![
            far,
            lane("typecheck", "review", "pending", Some(NoVerdict::NeverRan)),
            credited("rust-tests"),
        ]);
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes on the merged head `060f1aee6d16`: 1 of 3 that apply to this change had no verdict, 0 had a verdict on this head, and 2 were judged on earlier heads with the same patch.\n\
             - typecheck: never ran on this head\n\
             Judged on `0123456789ab` (the patch stayed unchanged across 1 recorded carry from `old` onto `new`):\n\
             - rust-tests: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             Judged on `far` (the patch stayed unchanged across 2 recorded carries onto base `new`):\n\
             - lint: passed (3 passed) (cairn://p/cairn/check-observations/7)\n\
             Merged without verdicts from: typecheck (tenet 1529: an agent merges a head only once each branch lane that applies has a verdict on it, and not over a red of its own).\n\
             Lane detail: cairn://p/cairn/1/1/builder/checks"
        );
    }

    #[test]
    fn unread_credit_keeps_the_merged_head_reading() {
        let mut lanes = snapshot(vec![lane(
            "typecheck",
            "review",
            "pending",
            Some(NoVerdict::NeverRan),
        )]);
        lanes.credit_unread = Some("carry credit read exceeded 10s".into());
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes on the merged head `060f1aee6d16`: 1 of 1 that apply to this change had no verdict.\n\
             - typecheck: never ran on this head\n\
             Merged without verdicts from: typecheck (tenet 1529: an agent merges a head only once each branch lane that applies has a verdict on it, and not over a red of its own).\n\
             Whether an earlier head with the same patch answered the remaining lanes could not be read (carry credit read exceeded 10s). The merge is unaffected. Lane detail: cairn://p/cairn/1/1/builder/checks"
        );
    }

    #[test]
    fn each_missing_verdict_says_why_and_names_the_cancelled_wave() {
        let mut queued = lane("rust-tests", "review", "pending", Some(NoVerdict::Queued));
        queued.cancelled_by = Some("att-1".to_string());
        let mut running = lane(
            "frontend-tests",
            "review",
            "running",
            Some(NoVerdict::Running),
        );
        running.cancelled_by = Some("att-1".to_string());
        let lanes = snapshot(vec![
            queued,
            running,
            lane("typecheck", "review", "pending", Some(NoVerdict::NeverRan)),
            lane(
                "lint",
                "review",
                "unverified",
                Some(NoVerdict::Ended {
                    detail: Some("no test ran.".to_string()),
                }),
            ),
            lane(
                "novel",
                "write",
                "unsupported",
                Some(NoVerdict::Unsupported { detail: None }),
            ),
            lane("rust-fmt", "write", "passed", None),
            lane("dead-code", "review", "notApplicable", None),
        ]);
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes on the merged head `060f1aee6d16`: 5 of 6 that apply to this change had no verdict.\n\
             - rust-tests: queued in review wave `att-1`, no verdict\n\
             - frontend-tests: running in review wave `att-1`, no verdict\n\
             - typecheck: never ran on this head\n\
             - lint: unverified — no test ran\n\
             - novel: this build cannot run it\n\
             Merged without verdicts from: rust-tests, frontend-tests, typecheck, lint, novel \
             (tenet 1529: an agent merges a head only once each branch lane that applies has a verdict on it, and not over a red of its own).\n\
             This merge cancelled review wave `att-1`; main's cadence runs the suites on the new tip. \
             Lane detail: cairn://p/cairn/1/1/builder/checks"
        );
    }

    /// A red main does not account for is the branch's own and is named; a
    /// merge that repairs main says it took the tenet's exemption instead.
    #[test]
    fn a_red_of_the_branchs_own_is_named_and_a_main_repair_is_exempt() {
        let mut red = lane("rust-tests", "review", "failed", None);
        red.failed = Some(3);
        let lanes = snapshot(vec![
            red,
            lane("rust-lint", "review", "pending", Some(NoVerdict::NeverRan)),
            lane("typecheck", "review", "passed", None),
        ]);
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes on the merged head `060f1aee6d16`: 1 of 3 that apply to this change had no verdict, and 1 was red.\n\
             - rust-lint: never ran on this head\n\
             - rust-tests: red (3 failed)\n\
             Merged without verdicts from: rust-lint; over reds from: rust-tests \
             (tenet 1529: an agent merges a head only once each branch lane that applies has a verdict on it, and not over a red of its own).\n\
             Lane detail: cairn://p/cairn/1/1/builder/checks"
        );
        let repair = MergeLaneContext {
            checks: None,
            repairs_main: true,
        };
        let reply = merge_lanes_paragraph(Ok(&lanes), &repair);
        assert!(
            reply.ends_with(
                "Merged without verdicts from: rust-lint; over reds from: rust-tests. \
                 This issue repairs an open main incident: tenet 1529 lets it merge on targeted evidence, which its merge note should name."
            ),
            "{reply}"
        );
    }

    #[test]
    fn main_own_lanes_are_listed_apart_and_never_counted() {
        let mut held = lane("rust-lint", "review", "unverified", None);
        held.main_own = Some(MainOwn::BaseCompileHold {
            detail: Some(
                "main does not compile at `abc`; repair cairn://p/cairn/9024.".to_string(),
            ),
        });
        let mut red = lane("rust-tests", "review", "failed", None);
        red.main_own = Some(MainOwn::RedAtBase {
            base: "feedfacecafe0123".to_string(),
            observation: Some("cairn://p/cairn/check-observations/7".to_string()),
            platform: Some("linux".to_string()),
            commit: None,
        });
        let lanes = snapshot(vec![held, red, lane("typecheck", "review", "passed", None)]);
        assert_eq!(lanes.unverified, Some(Vec::new()));
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes on the merged head `060f1aee6d16`: 0 of 3 that apply to this change had no verdict.\n\
             Main's own: rust-lint is held by a main compile break (main does not compile at `abc`; repair cairn://p/cairn/9024); \
             rust-tests failed only tests red on main at the base `feedfacecafe` on linux (cairn://p/cairn/check-observations/7)."
        );
    }

    fn mac_gap() -> crate::execution::platform_gaps::PlatformGap {
        crate::execution::platform_gaps::PlatformGap {
            os: "macos".into(),
            files: vec![crate::execution::platform_gaps::GapFile {
                file: "src-tauri/os/cairn-core/src/rebuilds.rs".into(),
                module: "rebuilds::consumer".into(),
                target: "lib".into(),
                tests: true,
                lanes: vec!["macos-tests".into()],
                runners: vec!["macos-tests".into()],
                recommended: vec!["macos-tests".into()],
                answered_by: None,
            }],
            answered: false,
        }
    }

    /// An unanswered gap is said right after the summary; a snapshot with no
    /// gaps, or only answered ones (stored for the measure), reads as before.
    #[test]
    fn an_unanswered_platform_gap_follows_the_summary() {
        let mut lanes = snapshot(vec![
            lane("rust-tests", "review", "passed", None),
            lane("typecheck", "review", "pending", Some(NoVerdict::NeverRan)),
        ]);
        let before = merge_lanes_paragraph(Ok(&lanes), &AGENT);
        lanes.platform_gaps = Some(Vec::new());
        assert_eq!(merge_lanes_paragraph(Ok(&lanes), &AGENT), before);
        let mut answered = mac_gap();
        answered.answer(&|lane| lane == "macos-tests");
        lanes.platform_gaps = Some(vec![answered]);
        assert_eq!(merge_lanes_paragraph(Ok(&lanes), &AGENT), before);
        lanes.platform_gaps = Some(vec![mac_gap()]);
        let reply = merge_lanes_paragraph(Ok(&lanes), &AGENT);
        assert!(
            reply.starts_with(
                "Branch lanes on the merged head `060f1aee6d16`: 1 of 2 that apply to this change had no verdict.\n\
                 - macOS-only code merged with no macOS verdict on this head: \
                 rebuilds.rs (rebuilds::consumer); main's macos-tests is its first.\n\
                 - typecheck: never ran on this head"
            ),
            "{reply}"
        );
        let none_apply = LaneSnapshot {
            head: Some("060f1aee6d16cafe".into()),
            platform_gaps: Some(vec![mac_gap()]),
            ..LaneSnapshot::default()
        };
        assert_eq!(
            merge_lanes_paragraph(Ok(&none_apply), &AGENT),
            "Branch lanes: none applies to this change on the merged head `060f1aee6d16`.\n\
             - macOS-only code merged with no macOS verdict on this head: \
             rebuilds.rs (rebuilds::consumer); main's macos-tests is its first."
        );
    }

    #[test]
    fn platform_gaps_round_trip_and_an_older_row_has_none() {
        let mut lanes = snapshot(vec![lane("rust-tests", "review", "passed", None)]);
        lanes.platform_gaps = Some(vec![mac_gap()]);
        let stored = serde_json::to_string(&lanes).unwrap();
        assert!(
            stored.contains("\"platformGaps\":[{\"os\":\"macos\""),
            "{stored}"
        );
        assert_eq!(
            LaneSnapshot::parse(&stored).platform_gaps,
            lanes.platform_gaps
        );
        lanes.platform_gaps = None;
        let older = serde_json::to_string(&lanes).unwrap();
        assert!(!older.contains("platformGaps"), "{older}");
        assert_eq!(LaneSnapshot::parse(&older).platform_gaps, None);
    }

    #[test]
    fn unread_lanes_say_why_and_where_to_look() {
        let unread = LaneSnapshot {
            unread: Some("the lanes on `060f1aee6d16` could not be read within 20s".to_string()),
            ..LaneSnapshot::default()
        };
        assert_eq!(
            merge_lanes_paragraph(Ok(&unread), &AGENT),
            "Branch lanes: could not be read for the merged head (the lanes on `060f1aee6d16` could not be read within 20s). \
             The merge is unaffected; read cairn://p/cairn/1/1/builder/checks."
        );
        assert_eq!(
            merge_lanes_paragraph(
                Err("the merge's resolution did not complete"),
                &MergeLaneContext {
                    checks: None,
                    repairs_main: false,
                },
            ),
            "Branch lanes: could not be read for the merged head (the merge's resolution did not complete). The merge is unaffected."
        );
    }
}
