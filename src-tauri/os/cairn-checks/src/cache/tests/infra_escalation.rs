use super::*;

#[tokio::test]
async fn two_concurrent_evaluations_at_the_bound_cannot_both_execute() {
    let db = cache_db().await;
    for _ in 1..OBSERVED_INFRA_FAILURE_BOUND {
        assert!(evaluate_infra_failure(&db, "rust", "ih-rust"));
    }
    assert_eq!(
        streak_of(&db, "ih-rust", "rust").await,
        OBSERVED_INFRA_FAILURE_BOUND - 1,
        "the triple must start one retry short of the bound"
    );

    let racers: Vec<_> = (0..2)
        .map(|_| {
            let db = db.clone();
            tokio::task::spawn_blocking(move || {
                matches!(
                    claim_check_execution(
                        db,
                        "project-a",
                        "rust",
                        "ih-rust",
                        &InfraScopes::head_only("job-test", "commit-test"),
                    )
                    .unwrap(),
                    CheckExecutionClaim::Clear { .. }
                )
            })
        })
        .collect();
    let mut admitted = 0i64;
    for racer in racers {
        if racer.await.unwrap() {
            admitted += 1;
        }
    }

    assert_eq!(
        admitted, 1,
        "exactly one of two simultaneous evaluations may spend the last retry"
    );
    assert_eq!(
        streak_of(&db, "ih-rust", "rust").await,
        OBSERVED_INFRA_FAILURE_BOUND,
        "the refused evaluation must not have advanced the counter past the bound"
    );
}
#[tokio::test]
async fn concurrent_evaluations_of_a_healthy_triple_are_all_admitted() {
    let db = cache_db().await;
    let racers: Vec<_> = (0..OBSERVED_INFRA_FAILURE_BOUND + 3)
        .map(|_| {
            let db = db.clone();
            tokio::task::spawn_blocking(move || {
                matches!(
                    claim_check_execution(
                        db,
                        "project-a",
                        "rust",
                        "ih-rust",
                        &InfraScopes::head_only("job-test", "commit-test"),
                    )
                    .unwrap(),
                    CheckExecutionClaim::Clear { .. }
                )
            })
        })
        .collect();
    for racer in racers {
        assert!(
            racer.await.unwrap(),
            "a triple with no infrastructure history must never be refused"
        );
    }
}
#[tokio::test]
async fn only_infrastructure_kinds_advance_the_counter() {
    let db = cache_db().await;
    for kind in ["infrastructure", "timed_out"] {
        let hash = format!("ih-{kind}");
        store_check_result(
            db.clone(),
            failing_result("project-a", &hash, "rust", Some(kind)),
        )
        .unwrap();
        assert_eq!(
            streak_of(&db, &hash, "rust").await,
            1,
            "{kind} is an infrastructure failure"
        );
    }
    for kind in [Some("killed"), None] {
        let hash = format!("ih-{}", kind.unwrap_or("ordinary"));
        store_check_result(db.clone(), failing_result("project-a", &hash, "rust", kind)).unwrap();
        assert_eq!(
            streak_of(&db, &hash, "rust").await,
            0,
            "{kind:?} is a verdict about the change, not about Cairn"
        );
    }
}
#[tokio::test]
async fn a_genuine_verdict_clears_the_streak_and_the_escalation_stamp() {
    let db = cache_db().await;
    drive_to_bound(&db, "rust", "ih-rust");
    assert!(suppressed(&db, "rust", "ih-rust"));
    assert!(claim_infra_escalation(
        db.clone(),
        "project-a",
        "rust",
        "ih-rust",
        &infra_suppression_scope("job-test", "commit-test"),
    )
    .unwrap());

    store_check_result(
        db.clone(),
        failing_result("project-a", "ih-rust", "rust", None),
    )
    .unwrap();
    assert_eq!(streak_of(&db, "ih-rust", "rust").await, 0);
    assert!(!suppressed(&db, "rust", "ih-rust"));

    drive_to_bound(&db, "rust", "ih-rust");
    assert!(suppressed(&db, "rust", "ih-rust"));
    assert!(
        claim_infra_escalation(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &infra_suppression_scope("job-test", "commit-test"),
        )
        .unwrap(),
        "a relapse after a genuine verdict is a new escalation, not a duplicate"
    );
}
#[tokio::test]
async fn a_restamp_never_converts_a_verdict_into_a_suppression() {
    let db = cache_db().await;
    let scope = infra_suppression_scope("job-test", "commit-test");

    let mut red = failing_result("project-a", "input-rust", "rust", None);
    red.environment_fingerprint = scope.clone();
    store_check_result(db.clone(), red).unwrap();

    let mut restamp = failing_result("project-a", "input-rust", "rust", Some("infrastructure"));
    restamp.environment_fingerprint = scope.clone();
    restamp.cached = Some(true);
    restamp.output_tail = "a suppression trying to overwrite a verdict".to_string();
    store_check_result(db.clone(), restamp).unwrap();

    let stored = db
        .read(|conn| {
            let scope = scope.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT row_family, infra_failure_streak, output_tail
                               FROM check_result_cache
                              WHERE project_id='project-a' AND check_name='rust'
                                AND input_hash='input-rust' AND environment_fingerprint=?1",
                        (scope,),
                    )
                    .await?;
                let mut values = Vec::new();
                while let Some(row) = rows.next().await? {
                    values.push((row.text(0)?, row.i64(1)?, row.text(2)?));
                }
                Ok::<_, cairn_core_base::storage::DbError>(values)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        stored,
        vec![("verdict".to_string(), 0, "assertion failed".to_string())],
        "the agent's own red must survive a suppression re-stamp untouched"
    );
}
#[tokio::test]
async fn a_pass_clears_only_the_scopes_it_names() {
    let db = cache_db().await;
    drive_scope_to_bound(&db, "rust", "input-rust", "job-test", "commit-test");
    drive_scope_to_bound(&db, "rust", "input-rust", "job-other", "commit-other");

    let mut pass = observation("obs-pass-reset", "commit-test", "executor-environment");
    pass.job_id = Some("job-test".to_string());
    pass.infra_reset_scopes = vec![infra_suppression_scope("job-test", "commit-test")];
    record_fresh_check_observation(db.clone(), pass).unwrap();

    assert!(!get_suppressed_check_result(
        db.clone(),
        "project-a",
        "rust",
        "input-rust",
        &InfraScopes::head_only("job-test", "commit-test"),
    )
    .unwrap()
    .is_some());
    assert!(get_suppressed_check_result(
        db,
        "project-a",
        "rust",
        "input-rust",
        &InfraScopes::head_only("job-other", "commit-other"),
    )
    .unwrap()
    .is_some());
}
#[tokio::test]
async fn a_new_input_hash_starts_fresh_at_zero() {
    let db = cache_db().await;
    drive_to_bound(&db, "rust", "ih-old");
    assert!(suppressed(&db, "rust", "ih-old"));
    assert!(
        !suppressed(&db, "rust", "ih-new"),
        "a triple with no history of its own is never suppressed"
    );

    store_check_result(
        db.clone(),
        failing_result("project-a", "ih-new", "rust", Some("infrastructure")),
    )
    .unwrap();
}
#[tokio::test]
async fn an_unsuppressed_triple_never_escalates() {
    let db = cache_db().await;
    store_check_result(
        db.clone(),
        failing_result("project-a", "ih-rust", "rust", Some("infrastructure")),
    )
    .unwrap();
    assert!(!claim_infra_escalation(
        db.clone(),
        "project-a",
        "rust",
        "ih-rust",
        &infra_suppression_scope("job-test", "commit-test"),
    )
    .unwrap());
}
#[tokio::test]
async fn a_cache_hit_restamp_holds_the_counter_still() {
    let db = cache_db().await;
    drive_to_bound(&db, "rust", "ih-rust");
    assert!(claim_infra_escalation(
        db.clone(),
        "project-a",
        "rust",
        "ih-rust",
        &infra_suppression_scope("job-test", "commit-test"),
    )
    .unwrap());

    db.execute_script("UPDATE check_result_cache SET source_observation_evicted = 1;")
        .await
        .unwrap();
    let mut restamp = failing_result("project-a", "tree-later", "rust", Some("infrastructure"));
    restamp.input_hash = "ih-rust".to_string();
    restamp.cached = Some(true);
    store_check_result(db.clone(), restamp.clone()).unwrap();
    assert!(
        list_check_results(db.clone(), "project-a", "tree-later").unwrap()[0]
            .source_observation_evicted
    );

    assert_eq!(
        streak_of(&db, "tree-later", "rust").await,
        OBSERVED_INFRA_FAILURE_BOUND,
        "a re-stamp is not an attempt"
    );
    assert!(suppressed(&db, "rust", "ih-rust"));
    assert!(
        !claim_infra_escalation(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &infra_suppression_scope("job-test", "commit-test"),
        )
        .unwrap(),
        "a re-stamp must not reopen the escalation"
    );
    restamp.cached = Some(false);
    store_check_result(db.clone(), restamp).unwrap();
    assert!(
        !list_check_results(db, "project-a", "tree-later").unwrap()[0].source_observation_evicted
    );
}
