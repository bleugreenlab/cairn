use super::*;

fn record_infrastructure_death(db: &Arc<LocalDb>, id: &str, environment: &str, ran_at: i64) {
    let mut died = observation(id, "commit-1", environment);
    died.ran_at = ran_at;
    died.exit_code = 75;
    died.verdict = "failed".to_string();
    died.failure_kind = Some("infrastructure".to_string());
    died.reusable = false;
    died.non_reusable_reason = Some("infrastructure failure".to_string());
    died.output_tail = "cloud catalog lookup returned HTTP 404".to_string();
    died.tests.clear();
    record_fresh_check_observation(db.clone(), died).unwrap();
    store_check_result(
        db.clone(),
        CheckResultCacheWrite {
            input_hash: "input-rust".to_string(),
            environment_fingerprint: infra_suppression_scope("job-1", "commit-1"),
            ..failing_result("project-a", "tree-commit-1", "rust", Some("infrastructure"))
        },
    )
    .unwrap();
}
async fn pointers(db: &LocalDb, environment: &str) -> (String, String) {
    let alias = db
        .query_one(
            "SELECT source_observation_id FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'
                    AND environment_fingerprint=?1",
            (environment.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let hot = db
        .query_one(
            "SELECT source_observation_id FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'
                    AND environment_fingerprint=?1 AND row_family='verdict'",
            (environment.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    (alias, hot)
}
async fn assert_an_infrastructure_death_keeps(verdict: &str) {
    let db = cache_db().await;
    let mut answer = observation("obs-answer", "commit-1", "env-a");
    if verdict == "failed" {
        answer.exit_code = 1;
        answer.verdict = "failed".to_string();
        answer.tests[0].status = "failed".to_string();
        answer.output_tail = "assertion failed".to_string();
    }
    record_fresh_check_observation(db.clone(), answer).unwrap();
    record_infrastructure_death(&db, "obs-died", "env-a", 200);

    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM check_result_observations
                  WHERE id IN ('obs-answer','obs-died')",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        2,
        "{verdict}: both attempts stay recorded and citable"
    );
    assert_eq!(
        pointers(&db, "env-a").await,
        ("obs-answer".to_string(), "obs-answer".to_string()),
        "{verdict}: the attempt without a verdict must not displace the answer"
    );
    let sibling = db
        .query_one(
            "SELECT failure_kind FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'
                    AND environment_fingerprint=?1 AND row_family='infra_suppression'",
            (infra_suppression_scope("job-1", "commit-1"),),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        sibling.as_deref(),
        Some("infrastructure"),
        "{verdict}: the death is still recorded beside the answer, for the head that hit it"
    );
    let head = OwnedHeadVerdictKeys {
        base_lint: None,
        tree_hash: "tree-commit-1".to_string(),
        input_hashes: [("rust".to_string(), "input-rust".to_string())].into(),
        job_id: "job-1".to_string(),
        commit_sha: "commit-1".to_string(),
        base_commit: None,
        earlier_builds: Vec::new(),
        governing_revision: ConfigRevision::InTreeCommit("commit-1".into()),
        expected_toolchain: String::new(),
    };
    let reader = db.clone();
    let lanes = run_checkpoint_cache_db(async move {
        reader
            .read(move |conn| {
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
    .unwrap();
    assert_eq!(lanes.len(), 1, "{verdict}: one lane, one state");
    assert_eq!(lanes[0].row.passed, verdict == "passed");
    assert_eq!(
        lanes[0].row.failure_kind, None,
        "{verdict}: select_lane_row shows the answer"
    );
    let attempt = lanes[0]
        .newer_attempt
        .as_ref()
        .expect("the death is noted beside the answer");
    assert_eq!(attempt.failure_kind.as_deref(), Some("infrastructure"));
    crate::verdict::newer_attempt_note(&lanes[0]).unwrap();
    let reused = get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1)
        .unwrap()
        .expect("the answer stays reusable for these inputs");
    assert_eq!(reused.passed, verdict == "passed");
}
#[tokio::test]
async fn an_infrastructure_death_keeps_the_red_it_did_not_judge() {
    assert_an_infrastructure_death_keeps("failed").await;
}
#[tokio::test]
async fn an_infrastructure_death_keeps_a_legacy_alias_answer() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-answer", "commit-1", "env-a"))
        .unwrap();
    db.execute(
        "DELETE FROM check_result_commit_aliases
              WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO check_result_commit_aliases
                (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
                 source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
             VALUES ('project-a','commit-1','rust','env-a',1,'obs-answer','tree-commit-1',
                     'input-rust','fresh',100,NULL)",
        (),
    )
    .await
    .unwrap();

    record_infrastructure_death(&db, "obs-died", "env-a", 200);

    assert_eq!(
        pointers(&db, "env-a").await,
        ("obs-answer".to_string(), "obs-answer".to_string()),
        "the attempt without a verdict must not displace a legacy alias's answer"
    );
    let provenance = db
        .query_one(
            "SELECT defined_by_commit_sha FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        provenance, None,
        "the legacy alias itself is left unchanged"
    );
}
#[tokio::test]
async fn attempts_without_a_verdict_advance_until_an_answer_arrives() {
    let db = cache_db().await;
    record_infrastructure_death(&db, "obs-died-1", "env-a", 100);
    record_infrastructure_death(&db, "obs-died-2", "env-a", 200);
    assert_eq!(
        pointers(&db, "env-a").await,
        ("obs-died-2".to_string(), "obs-died-2".to_string()),
        "with no answer, the newest attempt stands alone"
    );

    let mut red = observation("obs-red", "commit-1", "env-a");
    red.ran_at = 300;
    red.exit_code = 1;
    red.verdict = "failed".to_string();
    red.tests[0].status = "failed".to_string();
    record_fresh_check_observation(db.clone(), red).unwrap();
    assert_eq!(
        pointers(&db, "env-a").await,
        ("obs-red".to_string(), "obs-red".to_string()),
        "an answer replaces the attempts before it"
    );
}
#[tokio::test]
async fn a_death_in_another_environment_leaves_this_environments_answer_alone() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-green", "commit-1", "env-a"))
        .unwrap();
    record_infrastructure_death(&db, "obs-died", "env-b", 200);

    assert_eq!(
        pointers(&db, "env-a").await,
        ("obs-green".to_string(), "obs-green".to_string())
    );
    assert_eq!(
        pointers(&db, "env-b").await,
        ("obs-died".to_string(), "obs-died".to_string())
    );
}
