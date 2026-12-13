//! The paragraph an agent's merge reply ends with: which branch lanes that
//! applied to the change had no verdict on the head the merge landed. It reads
//! the lane snapshot the resolution recorded before its cascade cancelled the
//! review wave, so it says what the merge outran, not what is left after it.
//!
//! Agent-facing only. The operator's merge never renders it and it is never
//! told to the operator (tenets 1359 and 1500).

use super::resolution::{
    short_head, LaneAtResolution, LaneObservation, LaneSnapshot, MainOwn, NoVerdict,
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
    if applicable.is_empty() {
        return format!("Branch lanes: none applies to this change on {head}.");
    }
    if unverified.is_empty() && red.is_empty() && main_own.is_empty() {
        return format!(
            "Branch lanes: every lane that applies to this change ({}) had a verdict on {head}.",
            applicable.len()
        );
    }
    let mut out = format!(
        "Branch lanes on {head}: {} of {} that apply to this change had no verdict",
        unverified.len(),
        applicable.len()
    );
    match red.len() {
        0 => out.push('.'),
        1 => out.push_str(", and 1 was red."),
        n => out.push_str(&format!(", and {n} were red.")),
    }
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
    if let Some(practice) = tenet_line(&unverified, &red, context.repairs_main) {
        out.push('\n');
        out.push_str(&practice);
    }
    let mut closing = Vec::new();
    if let Some(attempt) = unverified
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
            let cited = match &lane.observation {
                Some(LaneObservation::Cited { uri: Some(uri), .. }) => format!(" ({uri})"),
                Some(LaneObservation::Cited { id, uri: None }) => {
                    format!(" (observation `{id}`)")
                }
                _ => String::new(),
            };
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
        MainOwn::RedAtBase { base, observation } => {
            let mut clause = format!(
                "{name} failed only tests red on main at the base `{}`",
                short_head(base)
            );
            if let Some(observation) = observation {
                clause.push_str(&format!(" ({observation})"));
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

    /// A verdict kept across an unchanged replay is a verdict on the head.
    #[test]
    fn a_verdict_carried_from_an_unchanged_replay_counts() {
        let mut carried = lane("rust-tests", "review", "passed", None);
        carried.verified_on = Some(super::super::resolution::LaneHead {
            head: "0123456789ab".to_string(),
        });
        let lanes = snapshot(vec![carried]);
        assert!(merge_lanes_paragraph(Ok(&lanes), &AGENT)
            .contains("every lane that applies to this change (1) had a verdict"));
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
        });
        let lanes = snapshot(vec![held, red, lane("typecheck", "review", "passed", None)]);
        assert_eq!(lanes.unverified, Some(Vec::new()));
        assert_eq!(
            merge_lanes_paragraph(Ok(&lanes), &AGENT),
            "Branch lanes on the merged head `060f1aee6d16`: 0 of 3 that apply to this change had no verdict.\n\
             Main's own: rust-lint is held by a main compile break (main does not compile at `abc`; repair cairn://p/cairn/9024); \
             rust-tests failed only tests red on main at the base `feedfacecafe` (cairn://p/cairn/check-observations/7)."
        );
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
