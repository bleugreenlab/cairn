use super::*;

fn lane_failure(
    id: &str,
    ran_at: i64,
    cadence: &str,
    input: &str,
    signature: &str,
    facts: &str,
) -> FreshCheckObservationWrite {
    let mut failure = observation(id, &format!("commit-{id}"), "env-a");
    failure.input_hash = input.to_string();
    failure.ran_at = ran_at;
    failure.cadence = cadence.to_string();
    failure.exit_code = -1;
    failure.verdict = "failed".to_string();
    failure.failure_kind = Some("infrastructure".to_string());
    failure.complete = false;
    failure.reusable = false;
    failure.non_reusable_reason = Some("infrastructure".to_string());
    failure.result_schema_version = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    failure.output_tail =
        "Cairn: infrastructure\nFailing step:\nskip-ledger: unknown reason".to_string();
    failure.tests = Vec::new();
    failure.failure_signature = Some(signature.to_string());
    failure.placement_facts = Some(facts.to_string());
    failure.sealed_coordinate = SealedCheckCoordinate::new(
        &failure.commit_sha,
        failure.governing_revision.clone(),
        &failure.tree_hash,
        &failure.input_hash,
    );
    failure
}
#[tokio::test]
async fn identical_review_infrastructure_reds_trip_the_lane_until_a_fact_moves() {
    let db = cache_db().await;
    let review = InfraScopes {
        lane_breaker: true,
        ..InfraScopes::head_only("job-test", "commit-test")
    };
    let facts = review.placement_facts();
    let held = |scopes: &InfraScopes, input: &str| {
        get_suppressed_check_result(db.clone(), "project-a", "rust", input, scopes).unwrap()
    };
    for (index, id) in ["r1", "r2"].into_iter().enumerate() {
        let failure = lane_failure(id, 100 + index as i64, "review", "in", "sig-a", &facts);
        record_fresh_check_observation(db.clone(), failure).unwrap();
    }
    let main = lane_failure("m1", 103, "main", "in", "sig-a", &facts);
    record_fresh_check_observation(db.clone(), main).unwrap();
    let other = lane_failure("o1", 104, "review", "in", "sig-b", &facts);
    record_fresh_check_observation(db.clone(), other).unwrap();
    assert!(
        held(&review, "in").is_none(),
        "two identical reds are not three"
    );

    let third = lane_failure("r3", 110, "review", "in", "sig-a", &facts);
    record_fresh_check_observation(db.clone(), third).unwrap();
    let tripped = held(&review, "in").expect("three identical review reds trip the lane");
    assert_eq!(tripped.domain, InfraRepairDomain::Lane);
    assert_eq!(tripped.streak(), 3);
    assert_eq!(tripped.lane_signature(), Some("sig-a"));
    assert_eq!(
        tripped.evidence().ran_at,
        110,
        "the newest failure stands for it"
    );
    assert!(
        matches!(
            claim_check_execution(db.clone(), "project-a", "rust", "in", &review).unwrap(),
            CheckExecutionClaim::Suppressed(_)
        ),
        "submission refuses a held lane, so no review wave can run it"
    );

    let manual = InfraScopes {
        lane_breaker: false,
        ..review.clone()
    };
    assert!(held(&manual, "in").is_none(), "a manual run is never held");
    assert!(held(&review, "in-new").is_none(), "a new input lifts it");
    let moved = InfraScopes {
        environments: vec![("machine-a".to_string(), infra_env_scope("repaired"))],
        ..review.clone()
    };
    assert!(
        held(&moved, "in").is_none(),
        "moved placement facts lift it"
    );
    let shown = |db: Arc<LocalDb>, restamped: bool| async move {
        db.read(move |conn| {
            Box::pin(async move {
                crate::lane_breaker::held_lane_conn(conn, "project-a", "rust", "in", restamped)
                    .await
            })
        })
        .await
        .unwrap()
    };
    assert_eq!(
        shown(db.clone(), false).await.map(|held| held.streak()),
        Some(3),
        "the lane projection shows the hold under the facts it last failed under"
    );
    let elsewhere = lane_failure("r4", 115, "review", "in", "sig-a", "facts-b");
    record_fresh_check_observation(db.clone(), elsewhere).unwrap();
    assert!(shown(db.clone(), false).await.is_none());
    assert_eq!(
        shown(db.clone(), true).await.map(|held| held.streak()),
        Some(3)
    );
    assert!(
        held(&review, "in").is_some(),
        "and the wave, asking under the tripped facts, still holds it"
    );

    let mut verdict = observation("v1", "commit-v1", "env-a");
    verdict.input_hash = "in".to_string();
    verdict.sealed_coordinate = SealedCheckCoordinate::new(
        &verdict.commit_sha,
        verdict.governing_revision.clone(),
        &verdict.tree_hash,
        &verdict.input_hash,
    );
    verdict.ran_at = 120;
    verdict.reusable = false;
    verdict.result_schema_version = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    record_fresh_check_observation(db.clone(), verdict).unwrap();
    assert!(held(&review, "in").is_none(), "a genuine verdict lifts it");
    assert!(
        shown(db.clone(), true).await.is_none(),
        "and the projection says so"
    );
}
#[tokio::test]
async fn a_failing_observation_stores_the_substrate_shape_it_concluded() {
    use crate::failure::SubstrateFailureShape;
    let db = cache_db().await;
    let mut preempted = lane_failure("p1", 100, "review", "in", "sig-p", "facts-a");
    preempted.failure_kind = Some("capacity".to_string());
    preempted.non_reusable_reason = Some("capacity".to_string());
    preempted.output_tail = "wording that names no shape".to_string();
    preempted.substrate_shape = Some(SubstrateFailureShape::CommandPreempted.stored().into());
    record_fresh_check_observation(db.clone(), preempted.clone()).unwrap();
    record_fresh_check_observation(db.clone(), preempted.clone())
        .expect("the identical record is idempotent");
    let mut reshaped = preempted.clone();
    reshaped.substrate_shape = Some(SubstrateFailureShape::Capacity.stored().into());
    assert!(
        record_fresh_check_observation(db.clone(), reshaped).is_err(),
        "the shape is one of the row's immutable fields"
    );

    let newest = db
        .read(|conn| {
            Box::pin(async move {
                crate::lane_breaker::newest_review_failure_conn(
                    conn,
                    "project-a",
                    "rust",
                    "in",
                    "capacity",
                )
                .await
            })
        })
        .await
        .unwrap()
        .expect("the capacity failure is the newest");
    assert_eq!(
        newest.substrate_shape,
        Some(SubstrateFailureShape::CommandPreempted)
    );
    assert_eq!(newest.placement_facts.as_deref(), Some("facts-a"));
}
#[tokio::test]
async fn the_lanes_nested_seatbelt_state_survives_the_store() {
    let db = cache_db().await;
    let lane = "unavailable (under the operator credential floor abababababab; launcher unconfined): refused (exit Some(71))";
    let mut recorded = observation("obs-nested", "commit-nested", "env-a");
    recorded.nested_sandbox_lane = Some(lane.to_string());
    let handle = recorded.public_handle.clone();
    record_fresh_check_observation(db.clone(), recorded.clone()).unwrap();
    record_fresh_check_observation(db.clone(), recorded).unwrap();
    let loaded = get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-nested",
        "rust",
        "env-a",
        1,
        None,
        None,
        Some(100),
        0,
    )
    .unwrap()
    .expect("fresh alias");
    assert_eq!(loaded.nested_sandbox_lane.as_deref(), Some(lane));
    let permalink = get_check_result_observation_by_handle(db.clone(), "project-a", &handle)
        .unwrap()
        .expect("the handle resolves");
    assert_eq!(permalink.nested_sandbox_lane.as_deref(), Some(lane));

    let plain = observation("obs-plain", "commit-plain", "env-a");
    let handle = plain.public_handle.clone();
    record_fresh_check_observation(db.clone(), plain).unwrap();
    let permalink = get_check_result_observation_by_handle(db.clone(), "project-a", &handle)
        .unwrap()
        .expect("the handle resolves");
    assert_eq!(permalink.nested_sandbox_lane, None);
}
