use super::*;

#[tokio::test]
async fn cache_hit_adds_alias_without_rewriting_source_provenance() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();
    record_cached_check_observation(
        db.clone(),
        CachedCheckObservationWrite {
            manual_handle: None,
            project_id: "project-a".to_string(),
            commit_sha: "commit-2".to_string(),
            governing_revision: ConfigRevision::InTreeCommit("commit-2".into()),
            tree_hash: "tree-commit-2".to_string(),
            check_name: "rust".to_string(),
            input_hash: "input-rust".to_string(),
            environment_fingerprint: "env-a".to_string(),
            result_schema_version: 1,
            source_observation_id: "obs-1".to_string(),
            evaluated_at: 200,
        },
    )
    .unwrap();
    let cached = get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-2",
        "rust",
        "env-a",
        1,
        None,
        None,
        Some(100),
        0,
    )
    .unwrap()
    .expect("cached alias");
    assert_eq!(cached.disposition, "cached");
    assert_eq!(cached.evaluated_at, 200);
    assert_eq!(cached.ran_at, 100);
    assert_eq!(cached.executor_id.as_deref(), Some("executor-1"));

    let revision = |sha: &str| ConfigRevision::WorkspaceCommit {
        project_id: "project-a".into(),
        sha: sha.into(),
    };
    let original = revision("store-1");
    let mut source = observation("workspace-source", "same-code", "env-w");
    source.governing_revision = original.clone();
    source.sealed_coordinate = SealedCheckCoordinate::new(
        "same-code",
        original.clone(),
        source.tree_hash.clone(),
        source.input_hash.clone(),
    );
    record_fresh_check_observation(db.clone(), source.clone()).unwrap();
    assert!(db.execute("INSERT INTO check_result_commit_aliases (
            project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
            source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
            VALUES ('project-a','same-code','rust','env-w',1,'workspace-source',
                    'tree-same-code','input-rust','cached',200,'same-code')", ()).await.is_err());
    for (i, sha) in ["store-2", "store-3"].iter().enumerate() {
        let target = revision(sha);
        record_cached_check_observation(
            db.clone(),
            CachedCheckObservationWrite {
                manual_handle: None,
                project_id: "project-a".into(),
                commit_sha: "same-code".into(),
                governing_revision: target.clone(),
                tree_hash: source.tree_hash.clone(),
                check_name: "rust".into(),
                input_hash: source.input_hash.clone(),
                environment_fingerprint: "env-w".into(),
                result_schema_version: 1,
                source_observation_id: source.id.clone(),
                evaluated_at: 200 + i as i64,
            },
        )
        .unwrap();
        let alias = get_check_result_observation_at_revision(
            db.clone(),
            "project-a",
            "same-code",
            "rust",
            "env-w",
            1,
            Some(&target),
            None,
            None,
            None,
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(alias.governing_revision, Some(target));
        assert_eq!(alias.source_governing_revision, Some(original.clone()));
        assert_eq!(alias.source_commit_sha, "same-code");
    }
    for sha in ["store-2", "store-3"] {
        let target = revision(sha);
        let alias = get_check_result_observation_at_revision(
            db.clone(),
            "project-a",
            "same-code",
            "rust",
            "env-w",
            1,
            Some(&target),
            None,
            None,
            None,
            0,
        )
        .unwrap()
        .expect("both target revisions remain independently addressable");
        assert_eq!(alias.governing_revision, Some(target));
        assert_eq!(alias.observation_id, source.id);
    }
    let source_row = get_check_result_observation_by_id(db.clone(), "project-a", &source.id)
        .unwrap()
        .unwrap();
    assert_eq!(source_row.governing_revision, Some(original.clone()));
    assert!(source_row.defined_by_commit_sha.is_none());
    let platforms = vec!["linux".into()];
    let lookup = |revision| {
        get_reusable_check_result(
            db.clone(),
            ReusableCheckLookup {
                project_id: "project-a",
                check_name: "rust",
                input_hash: &source.input_hash,
                verdict_platforms: &platforms,
                executor_ids: None,
                check_semantics_id: cairn_checkenv::check_semantics_identity(),
                verdict_environment_hash: "env-w",
                result_schema_version: 1,
                governing_revision: revision,
            },
        )
        .unwrap()
    };
    let another_workspace = revision("store-4");
    let in_tree = ConfigRevision::InTreeCommit("same-code".into());
    assert!(lookup(&another_workspace).is_some());
    assert!(lookup(&in_tree).is_none());
    source.governing_revision = revision("store-4");
    source.id = "workspace-mismatch".into();
    source.public_handle = "workspace-mismatch000000".into();
    source.reusable = false;
    assert!(record_fresh_check_observation(db.clone(), source.clone()).is_err());
    source.governing_revision = ConfigRevision::InTreeCheckout;
    assert!(record_fresh_check_observation(db, source).is_err());
}

#[tokio::test]
async fn reused_observation_id_requires_exact_payload_without_extending_tests() {
    let db = cache_db().await;
    let original = observation("obs-1", "commit-1", "env-a");
    record_fresh_check_observation(db.clone(), original.clone()).unwrap();
    record_fresh_check_observation(db.clone(), original).unwrap();

    let mut conflicting = observation("obs-1", "commit-1", "env-a");
    conflicting.tests.push(CheckTestResultRow {
        test_id: "crate::must_not_appear".to_string(),
        status: "passed".to_string(),
        duration_ms: Some(2),
        attempt_count: Some(1),
        failure_excerpt: None,
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: None,
        duration_approximate: false,
    });
    assert!(record_fresh_check_observation(db.clone(), conflicting).is_err());

    let loaded = get_check_result_observation(
        db,
        "project-a",
        "commit-1",
        "rust",
        "env-a",
        1,
        None,
        None,
        Some(100),
        0,
    )
    .unwrap()
    .expect("original observation remains visible");
    assert_eq!(loaded.tests.len(), 1);
    assert_eq!(loaded.tests[0].test_id, "crate::passes");
}
#[tokio::test]
async fn later_fresh_observation_supersedes_alias_and_hot_projection() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();
    db.execute(
        "UPDATE check_result_cache SET source_observation_id=NULL, source_observation_evicted=1
              WHERE source_observation_id='obs-1'",
        (),
    )
    .await
    .unwrap();
    let retained = get_check_result(db.clone(), "project-a", "rust", "input-rust")
        .unwrap()
        .unwrap();
    assert!(retained.source_observation_evicted);
    assert!(retained.passed);
    let mut retry = observation("obs-2", "commit-1", "env-a");
    retry.ran_at = 200;
    retry.exit_code = 1;
    retry.verdict = "failed".to_string();
    retry.reusable = true;
    retry.output_tail = "retry result".to_string();
    record_fresh_check_observation(db.clone(), retry).unwrap();

    let observation_count = db
        .query_one(
            "SELECT COUNT(*) FROM check_result_observations WHERE id IN ('obs-1','obs-2')",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let alias_source = db
        .query_one(
            "SELECT source_observation_id FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let hot_source = db
        .query_one(
            "SELECT source_observation_id FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(observation_count, 2, "both immutable observations remain");
    assert_eq!(alias_source, "obs-2");
    assert_eq!(hot_source, "obs-2");
    let (evicted, passed) = db
        .query_one(
            "SELECT source_observation_evicted, passed FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(evicted, 0, "the retry's observation is live");
    assert_eq!(passed, 0);
}
