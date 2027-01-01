use crate::execution::main_incidents_store::{open_test_incidents, OpenTestIncidents};
use cairn_checks::lane_snapshot::{MainOwn, NoVerdict};
use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
use cairn_core_base::storage::LocalDb;

pub async fn incidents_for_reds(
    db: &LocalDb,
    project_id: &str,
    statuses: &[NodeCheckStatus],
) -> Result<OpenTestIncidents, String> {
    if !statuses
        .iter()
        .any(|status| status.failures_account_for_red)
    {
        return Ok(OpenTestIncidents::new());
    }
    open_test_incidents(db, project_id)
        .await
        .map_err(|error| format!("main's open incidents could not be read: {error}"))
}

fn main_red(status: &NodeCheckStatus, incidents: &OpenTestIncidents) -> Option<MainOwn> {
    if !status.failures_account_for_red || status.failure_names.is_empty() {
        return None;
    }
    let at_base = status.base_attribution.as_ref();
    let mut red_at_base = false;
    let mut cited = Vec::<String>::new();
    for name in &status.failure_names {
        if at_base.is_some_and(|attribution| attribution.failed_at_base(name)) {
            red_at_base = true;
            continue;
        }
        for uri in incidents.get(name)? {
            if !cited.contains(uri) {
                cited.push(uri.clone());
            }
        }
    }
    let base = at_base
        .filter(|_| red_at_base)
        .and_then(|attribution| Some((attribution, attribution.base_row.found()?)));
    if !cited.is_empty() {
        return Some(MainOwn::OpenIncidents {
            incidents: cited,
            base_observation: base.map(|(_, row)| row.observation.clone()),
        });
    }
    base.map(|(attribution, row)| MainOwn::RedAtBase {
        base: attribution.base.clone(),
        observation: Some(row.observation.clone()),
        platform: Some(row.platform.clone()),
        commit: (row.matched == cairn_checks::cadence_rows::BaseMatch::Tree)
            .then(|| row.commit.clone()),
    })
}

pub fn classify_lane(
    status: &NodeCheckStatus,
    planned: bool,
    incidents: &OpenTestIncidents,
) -> (Option<NoVerdict>, Option<MainOwn>) {
    if status.is_compile_held() {
        let detail = status.notice.clone();
        return (None, Some(MainOwn::BaseCompileHold { detail }));
    }
    if status.state == NodeCheckState::Failed {
        if let Some(main_own) = main_red(status, incidents) {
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
        NodeCheckState::Pending if status.submission_ended_without_verdict() => {
            Some(NoVerdict::Ended {
                detail: status.notice.clone(),
            })
        }
        NodeCheckState::Pending => Some(NoVerdict::NeverRan),
        NodeCheckState::Unverified => Some(NoVerdict::Ended {
            detail: status
                .unverified_reason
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lane_without_a_verdict_says_why_and_mains_own_is_set_apart() {
        use crate::execution::checks_base::{partition, tests::main_row};
        use cairn_checks::cadence_rows::BaseMatch;
        use cairn_checks::status::lane::test_status;
        let classify = |status: &NodeCheckStatus, planned| {
            classify_lane(status, planned, &OpenTestIncidents::new())
        };
        let pending = test_status("rust-tests", "advisory", "review", NodeCheckState::Pending);
        assert_eq!(classify(&pending, true), (Some(NoVerdict::Queued), None));
        assert_eq!(classify(&pending, false), (Some(NoVerdict::NeverRan), None));
        let mut submitted = pending.clone();
        submitted.request_id = Some("req".to_string());
        assert_eq!(classify(&submitted, false), (Some(NoVerdict::Queued), None));
        let mut lost = test_status("rust-tests", "advisory", "handoff", NodeCheckState::Pending);
        lost.notice = Some("lost, no verdict".to_string());
        assert_eq!(
            classify(&lost, false),
            (
                Some(NoVerdict::Ended {
                    detail: Some("lost, no verdict".to_string())
                }),
                None
            )
        );
        lost.progress = Some(cairn_checks::board::LaneProgress::Queued { behind: None });
        assert_eq!(classify(&lost, false), (Some(NoVerdict::Queued), None));
        let running = test_status("rust-tests", "advisory", "review", NodeCheckState::Running);
        assert_eq!(classify(&running, true), (Some(NoVerdict::Running), None));
        let mut ended = test_status("lint", "advisory", "review", NodeCheckState::Unverified);
        assert_eq!(
            classify(&ended, false),
            (Some(NoVerdict::Ended { detail: None }), None)
        );
        ended.unverified_reason = Some("no test ran".to_string());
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
            cairn_checks::failure::CheckFailureKind::BaseCompileHeld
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
        red.failures_account_for_red = true;
        red.failure_names = vec!["a::test".to_string()];
        let mut row = main_row("base0123456789", &[]);
        row.reference = "cairn://p/cairn/check-observations/7".to_string();
        row.platform = "macos".to_string();
        let found = Ok(Some((&row, BaseMatch::Commit)));
        let mut attribution = partition("base0123456789", "macos", "rust-tests", &[], found);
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
        let mut absent = partition("base0123456789", "macos", "rust-tests", &[], Ok(None));
        absent.red_at_base.push("a::test".to_string());
        red.base_attribution = Some(absent);
        assert_eq!(classify(&red, false), (None, None));
        attribution.green_at_base.push("b::test".to_string());
        red.failure_names.push("b::test".to_string());
        red.base_attribution = Some(attribution);
        assert_eq!(
            classify(&red, false),
            (None, None),
            "a failure green at base is the branch's"
        );

        let incident = "cairn://p/cairn/11130".to_string();
        let incidents = OpenTestIncidents::from([("b::test".to_string(), vec![incident.clone()])]);
        let mixed = MainOwn::OpenIncidents {
            incidents: vec![incident.clone()],
            base_observation: Some("cairn://p/cairn/check-observations/7".to_string()),
        };
        assert_eq!(
            classify_lane(&red, false, &incidents),
            (None, Some(mixed.clone()))
        );
        red.failures_account_for_red = false;
        assert_eq!(classify_lane(&red, false, &incidents), (None, None));
    }
}
