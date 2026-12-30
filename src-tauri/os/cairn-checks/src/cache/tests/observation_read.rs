use super::*;

#[tokio::test]
async fn observation_test_pages_are_stable_filtered_and_exhaustive() {
    let db = cache_db().await;
    let mut write = observation("obs-pages", "commit-pages", "env-a");
    write.tests = (0..251)
        .map(|index| CheckTestResultRow {
            test_id: format!("case::{index:04}"),
            status: if index % 3 == 0 { "failed" } else { "passed" }.to_string(),
            duration_ms: None,
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        })
        .collect();
    record_fresh_check_observation(db.clone(), write).unwrap();

    let mut names = Vec::new();
    for offset in [0, 100, 200] {
        let page = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-pages",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            offset,
        )
        .unwrap()
        .unwrap();
        assert_eq!(page.test_total, 251);
        assert_eq!(page.test_offset, offset);
        names.extend(page.tests.into_iter().map(|test| test.test_id));
    }
    assert_eq!(names.len(), 251);
    let unique: std::collections::HashSet<_> = names.iter().collect();
    assert_eq!(unique.len(), 251, "page boundaries duplicated a test");
    assert!(
        names.windows(2).all(|pair| pair[0] < pair[1]),
        "pages must preserve stable test-name order"
    );

    let filtered = get_check_result_observation(
        db,
        "project-a",
        "commit-pages",
        "rust",
        "env-a",
        1,
        Some("failed"),
        Some("case::00"),
        Some(10),
        10,
    )
    .unwrap()
    .unwrap();
    assert_eq!(filtered.persisted_counts.passed, 167);
    assert_eq!(filtered.persisted_counts.failed, 84);
    assert_eq!(filtered.persisted_counts.total(), 251);
    assert_eq!(filtered.test_total, 34);
    assert_eq!(filtered.tests.len(), 10);
    assert!(filtered
        .tests
        .iter()
        .all(|test| test.status == "failed" && test.test_id.contains("case::00")));
}

#[tokio::test]
async fn a_red_evaluations_result_stays_readable_after_a_later_green_on_its_key() {
    let db = cache_db().await;
    let mut red = observation("obs-red", "commit-1", "env-a");
    red.exit_code = 1;
    red.verdict = "failed".to_string();
    red.complete = false;
    red.selection = Some("full".to_string());
    red.reusable = false;
    red.non_reusable_reason = Some("incomplete result".to_string());
    red.tests = vec![CheckTestResultRow {
        test_id: "src/a.test.ts > a breaks".to_string(),
        status: "failed".to_string(),
        duration_ms: Some(3),
        attempt_count: Some(1),
        failure_excerpt: Some("AssertionError: expected 1 to be 2".to_string()),
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: None,
        duration_approximate: false,
    }];
    record_fresh_check_observation(db.clone(), red).unwrap();
    let mut green = observation("obs-green", "commit-1", "env-a");
    green.ran_at = 200;
    record_fresh_check_observation(db.clone(), green).unwrap();

    let hot_source = db
        .query_one(
            "SELECT source_observation_id FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(hot_source, "obs-green");
    let (verdict, complete, selection, test_id, status, excerpt) = db
        .query_one(
            "SELECT o.verdict, o.complete, o.selection, t.test_id, t.status, t.failure_excerpt
                   FROM check_result_observations o
                   JOIN check_test_results t ON t.observation_id = o.id
                  WHERE o.id = 'obs-red'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.i64(1)?,
                    row.opt_text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.opt_text(5)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        (verdict.as_str(), complete, selection.as_deref()),
        ("failed", 0, Some("full"))
    );
    assert_eq!(
        (test_id.as_str(), status.as_str(), excerpt.as_deref()),
        (
            "src/a.test.ts > a breaks",
            "failed",
            Some("AssertionError: expected 1 to be 2")
        )
    );
}
