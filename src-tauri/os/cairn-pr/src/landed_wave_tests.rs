use cairn_core::internal::execution::checks_status::projection_testing::landed_wave;

/// The order cairn/6681 resolved in. A review wave is submitted at the
/// judged head; one lane passes and one is still running; the target
/// advances; the merge lands and moves the node's branch onto the commit it
/// landed, which the target already contains; only then does the resolution
/// record its lanes and, through the issue's cascade, cancel the wave.
///
/// Read from the branch, that record measured an empty change against the
/// landed tree: every lane without a verdict at that tree, the passed one
/// included, read "not applicable". It is read at the judged head instead.
#[tokio::test]
async fn a_resolution_records_its_lanes_at_the_judged_head_after_the_landing_moved_the_branch() {
    let Some(fixture) = landed_wave().await else {
        return;
    };
    let head = &fixture.head;
    let landed = &fixture.landed;
    crate::actions::resolve_pr_node_landed(
        &fixture.orch,
        "job-a",
        Some(crate::actions::PrResolutionAttribution::operator_ui()),
        crate::actions::Landed {
            commit: Some(landed.as_str()),
            source: Some(landed.as_str()),
            consumed_source: Some(landed.as_str()),
            resolved_at: None,
        },
    )
    .await
    .unwrap();
    assert!(
        fixture.wave_cancelled(),
        "the resolution's cascade cancels the wave"
    );

    let attribution = crate::actions::latest_resolution_attribution(&fixture.db, "mr-a")
        .await
        .expect("the resolution journals its lanes");
    let snapshot = serde_json::to_value(&attribution.lane_snapshot).unwrap();
    assert_eq!(snapshot["head"], landed.as_str());
    let lane = |name: &str| {
        snapshot["systematicChecks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|lane| lane["name"] == name)
            .unwrap_or_else(|| panic!("{name} is recorded: {snapshot}"))
            .clone()
    };
    let passed = lane("lint-a");
    assert_eq!(passed["verifiedOn"]["head"], head.as_str(), "{snapshot}");
    assert_eq!(passed["state"], "passed", "{snapshot}");
    assert_eq!(passed["observation"]["kind"], "cited", "{snapshot}");
    assert_eq!(passed["observation"]["id"], "lint-a-pass", "{snapshot}");
    let write = lane("write-d");
    assert_eq!(write["state"], "failed", "{snapshot}");
    assert_eq!(write["observation"]["id"], "write-d-fail", "{snapshot}");
    assert!(write.get("verifiedOn").is_none(), "{snapshot}");
    let running = lane("tests-b");
    assert!(
        matches!(running["state"].as_str(), Some("pending" | "running")),
        "{snapshot}"
    );
    assert_eq!(running["cancelledBy"], "wave-1", "{snapshot}");
    let out_of_scope = lane("docs-c");
    assert!(
        matches!(out_of_scope["state"].as_str(), Some("pending" | "running")),
        "exclusion at the older wave head cannot prove exclusion after the fast-forward consumed the source range: {snapshot}"
    );
    assert!(out_of_scope.get("verifiedOn").is_none(), "{snapshot}");
    assert!(out_of_scope.get("cancelledBy").is_none(), "{snapshot}");
}
