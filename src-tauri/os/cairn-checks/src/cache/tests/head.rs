use super::*;

#[tokio::test]
async fn overlapping_heads_cannot_reset_or_overwrite_each_other() {
    let db = cache_db().await;
    drive_to_bound(&db, "rust", "ih-rust");

    assert!(matches!(
        claim_check_execution(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-test", "commit-new"),
        )
        .unwrap(),
        CheckExecutionClaim::Clear { .. }
    ));

    let mut late_old = failing_result("project-a", "ih-rust", "rust", Some("infrastructure"));
    late_old.output_tail = "old-head diagnostic".to_string();
    store_check_result(db.clone(), late_old).unwrap();

    for attempt in 1..=OBSERVED_INFRA_FAILURE_BOUND {
        if attempt > 1 {
            assert!(matches!(
                claim_check_execution(
                    db.clone(),
                    "project-a",
                    "rust",
                    "ih-rust",
                    &InfraScopes::head_only("job-test", "commit-new"),
                )
                .unwrap(),
                CheckExecutionClaim::Clear { .. }
            ));
        }
        let mut failure = failing_result("project-a", "ih-rust", "rust", Some("infrastructure"));
        failure.environment_fingerprint = infra_suppression_scope("job-test", "commit-new");
        failure.output_tail = "new-head diagnostic".to_string();
        store_check_result(db.clone(), failure).unwrap();
    }

    assert!(matches!(
        claim_check_execution(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-test", "commit-new"),
        )
        .unwrap(),
        CheckExecutionClaim::Suppressed(_)
    ));
    let new_head = get_suppressed_check_result(
        db.clone(),
        "project-a",
        "rust",
        "ih-rust",
        &InfraScopes::head_only("job-test", "commit-new"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(new_head.evidence().output_tail, "new-head diagnostic");
    let old_head = get_suppressed_check_result(
        db,
        "project-a",
        "rust",
        "ih-rust",
        &InfraScopes::head_only("job-test", "commit-test"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(old_head.evidence().output_tail, "old-head diagnostic");
}
fn list_for_head(
    db: Arc<LocalDb>,
    tree_hash: &str,
    lanes: &[(&str, &str)],
    job_id: &str,
    commit_sha: &str,
) -> Vec<CheckResultCacheEntry> {
    let input_hashes = lanes
        .iter()
        .map(|(name, hash)| (name.to_string(), hash.to_string()))
        .collect();
    let head = OwnedHeadVerdictKeys {
        base_lint: None,
        tree_hash: tree_hash.to_string(),
        input_hashes,
        job_id: job_id.to_string(),
        commit_sha: commit_sha.to_string(),
        base_commit: None,
        earlier_builds: Vec::new(),
        governing_revision: ConfigRevision::InTreeCommit(commit_sha.into()),
        expected_toolchain: String::new(),
    };
    run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                list_check_results_for_inputs_conn(
                    conn,
                    "project-a",
                    &Default::default(),
                    head.keys(),
                )
                .await
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .unwrap()
    .into_iter()
    .map(|lane| lane.row)
    .collect()
}
#[tokio::test]
async fn head_listing_returns_a_verdict_carrying_a_real_environment_identity() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();

    let rows = list_for_head(
        db,
        "tree-commit-1",
        &[("rust", "input-rust")],
        "job-1",
        "commit-1",
    );
    assert_eq!(
        rows.iter()
            .map(|row| row.check_name.as_str())
            .collect::<Vec<_>>(),
        vec!["rust"],
        "the lane's own recorded verdict must reach the surface that renders it"
    );
    assert!(rows[0].passed);
}
#[tokio::test]
async fn head_listing_shows_only_this_heads_infrastructure_row() {
    let db = cache_db().await;
    store_check_result(
        db.clone(),
        CheckResultCacheWrite {
            environment_fingerprint: infra_suppression_scope("job-1", "commit-1"),
            ..failing_result("project-a", "tree-commit-1", "mine", Some("infrastructure"))
        },
    )
    .unwrap();
    store_check_result(
        db.clone(),
        CheckResultCacheWrite {
            environment_fingerprint: infra_suppression_scope("job-2", "commit-2"),
            ..failing_result(
                "project-a",
                "tree-commit-1",
                "theirs",
                Some("infrastructure"),
            )
        },
    )
    .unwrap();

    let rows = list_for_head(
        db,
        "tree-commit-1",
        &[("mine", "tree-commit-1"), ("theirs", "tree-commit-1")],
        "job-1",
        "commit-1",
    );
    assert_eq!(
        rows.iter()
            .map(|row| row.check_name.as_str())
            .collect::<Vec<_>>(),
        vec!["mine"]
    );
}
#[tokio::test]
async fn head_listing_holds_no_row_another_tree_wrote() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();

    assert!(list_for_head(
        db,
        "tree-commit-2",
        &[("rust", "input-rust")],
        "job-2",
        "commit-2",
    )
    .is_empty());
}
#[tokio::test]
async fn head_listing_keeps_the_newest_of_one_checks_per_environment_verdicts() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-green", "commit-1", "env-a"))
        .unwrap();
    let mut red = observation("obs-red", "commit-1", "env-b");
    red.ran_at = 200;
    red.verdict = "failed".to_string();
    red.exit_code = 1;
    red.tests[0].status = "failed".to_string();
    record_fresh_check_observation(db.clone(), red).unwrap();

    let rows = list_for_head(
        db,
        "tree-commit-1",
        &[("rust", "input-rust")],
        "job-1",
        "commit-1",
    );
    assert_eq!(rows.len(), 1, "one lane renders one state");
    assert!(
        !rows[0].passed,
        "the newer red must not hide behind an older green from another environment"
    );
}
