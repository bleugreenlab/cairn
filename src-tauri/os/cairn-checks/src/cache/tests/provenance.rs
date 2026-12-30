use super::*;

#[tokio::test]
async fn evaluated_defining_and_source_commits_round_trip_separately() {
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

    let fresh = get_check_result_observation(
        db.clone(),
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
    .expect("fresh alias");
    assert_eq!(fresh.defined_by_commit_sha.as_deref(), Some("commit-1"));
    assert_eq!(
        fresh.source_defined_by_commit_sha.as_deref(),
        Some("commit-1")
    );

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
    assert_eq!(cached.source_commit_sha, "commit-1");
    assert_eq!(
        cached.defined_by_commit_sha.as_deref(),
        Some("commit-2"),
        "the alias records the definition the reuse was admitted under"
    );
    assert_eq!(
        cached.source_defined_by_commit_sha.as_deref(),
        Some("commit-1"),
        "the source observation keeps its own defining commit"
    );

    let row = list_check_results(db.clone(), "project-a", "tree-commit-1")
        .unwrap()
        .pop()
        .expect("a hot row for the evaluated tree");
    assert_eq!(row.check_name, "rust");
    assert_eq!(row.tree_hash, "tree-commit-1");
    assert_eq!(row.defined_by_commit_sha.as_deref(), Some("commit-1"));

    let mut workspace = observation("obs-workspace", "commit-2", "env-a");
    workspace.governing_revision = ConfigRevision::WorkspaceCommit {
        project_id: "project-a".into(),
        sha: "store-newer".into(),
    };
    workspace.sealed_coordinate = SealedCheckCoordinate::new(
        &workspace.commit_sha,
        workspace.governing_revision.clone(),
        &workspace.tree_hash,
        &workspace.input_hash,
    );
    workspace.ran_at = 300;
    record_fresh_check_observation(db.clone(), workspace).unwrap();
    let read_in_tree = |commit: &str| {
        get_check_result_observation_at_revision(
            db.clone(),
            "project-a",
            commit,
            "rust",
            "env-a",
            1,
            Some(&ConfigRevision::InTreeCommit(commit.into())),
            None,
            None,
            None,
            0,
        )
        .unwrap()
        .unwrap()
    };
    assert_eq!(read_in_tree("commit-2").observation_id, "obs-1");
    let mut folded = observation("obs-folded", "fold-code", "env-a");
    folded.governing_revision = ConfigRevision::InTreeCommit("before-fold".into());
    folded.sealed_coordinate = SealedCheckCoordinate::new(
        &folded.commit_sha,
        folded.governing_revision.clone(),
        &folded.tree_hash,
        &folded.input_hash,
    );
    record_fresh_check_observation(db.clone(), folded).unwrap();
    assert_eq!(
        read_in_tree("fold-code").governing_revision,
        Some(ConfigRevision::InTreeCommit("before-fold".into()))
    );
    db.execute("INSERT INTO check_result_commit_aliases
            (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
             source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
            SELECT project_id,'legacy-code',check_name,environment_fingerprint,result_schema_version,
             source_observation_id,tree_hash,input_hash,disposition,evaluated_at,NULL
            FROM check_result_commit_aliases WHERE commit_sha='commit-2'", ()).await.unwrap();
    assert_eq!(read_in_tree("legacy-code").governing_revision, None);
}
#[tokio::test]
async fn observation_row_alone_retains_durable_evaluation_metadata() {
    let db = cache_db().await;
    let mut write = observation("obs-durable", "commit-durable", "environment-durable");
    write.reusable = false;
    write.non_reusable_reason = Some("unsealed execution coordinate".to_string());
    record_fresh_check_observation(db.clone(), write).unwrap();

    let metadata = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT commit_sha, tree_hash, input_hash, environment_fingerprint,
                            executor_id, executor_device_id, executor_connection_generation,
                            executor_slot_id, executor_lease_epoch, reusable, non_reusable_reason
                       FROM check_result_observations WHERE id='obs-durable'",
                        (),
                    )
                    .await?;
                let row = rows.next().await?.expect("durable observation");
                Ok::<_, cairn_core_base::storage::DbError>((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                    row.opt_text(5)?,
                    row.opt_i64(6)?,
                    row.opt_text(7)?,
                    row.opt_i64(8)?,
                    row.i64(9)? != 0,
                    row.opt_text(10)?,
                ))
            })
        })
        .await
        .unwrap();

    assert_eq!(metadata.4.as_deref(), Some("executor-1"));
    assert_eq!(metadata.5.as_deref(), Some("device-1"));
    assert_eq!(metadata.6, Some(2));
    assert_eq!(metadata.7.as_deref(), Some("cell-1"));
    assert_eq!(metadata.8, Some(3));
    assert!(!metadata.9);
    assert_eq!(
        metadata.10.as_deref(),
        Some("unsealed execution coordinate")
    );
}
#[tokio::test]
async fn infra_shaped_verdict_environment_cannot_cross_row_families() {
    let db = cache_db().await;
    let environment = infra_suppression_scope("job-evil", "commit-x");

    let mut verdict = observation("obs-evil-1", "commit-x", &environment);
    verdict.job_id = Some("job-evil".to_string());
    record_fresh_check_observation(db.clone(), verdict).unwrap();
    db.execute(
        "UPDATE check_result_cache
                SET infra_failure_streak=41, infra_escalated_at=123
              WHERE row_family='verdict' AND environment_fingerprint=?1",
        (environment.as_str(),),
    )
    .await
    .unwrap();

    drive_scope_to_bound(&db, "rust", "input-rust", "job-evil", "commit-x");
    assert!(get_suppressed_check_result(
        db.clone(),
        "project-a",
        "rust",
        "input-rust",
        &InfraScopes::head_only("job-evil", "commit-x"),
    )
    .unwrap()
    .is_some());

    let mut second_verdict = observation("obs-evil-2", "commit-x", &environment);
    second_verdict.job_id = Some("job-evil".to_string());
    second_verdict.infra_reset_scopes = vec![environment.clone()];
    second_verdict.ran_at = 200;
    record_fresh_check_observation(db.clone(), second_verdict).unwrap();

    let families = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT row_family, infra_failure_streak, infra_escalated_at
                   FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'
                  ORDER BY row_family",
                        (),
                    )
                    .await?;
                let mut values = Vec::new();
                while let Some(row) = rows.next().await? {
                    values.push((row.text(0)?, row.i64(1)?, row.opt_i64(2)?));
                }
                Ok::<_, cairn_core_base::storage::DbError>(values)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        families,
        vec![
            ("infra_suppression".to_string(), 0, None),
            ("verdict".to_string(), 41, Some(123)),
        ]
    );
    assert!(get_suppressed_check_result(
        db.clone(),
        "project-a",
        "rust",
        "input-rust",
        &InfraScopes::head_only("job-evil", "commit-x"),
    )
    .unwrap()
    .is_none());
    assert!(get_exact_reusable_check_result(
        db,
        "project-a",
        "rust",
        "input-rust",
        &environment,
        1
    )
    .unwrap()
    .is_some());
}
#[tokio::test]
async fn a_row_without_definition_provenance_is_never_an_exact_hit() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a")).unwrap();
    let hit = |db: Arc<LocalDb>| {
        get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1)
            .unwrap()
            .is_some()
    };
    assert!(hit(db.clone()), "a fully provenanced row is reusable");

    db.execute(
        "UPDATE check_result_cache SET defined_by_commit_sha = NULL, config_source = NULL WHERE check_name='rust'",
        (),
    )
    .await
    .unwrap();
    assert!(!hit(db.clone()), "a legacy hot row is not an exact hit");

    db.execute(
        "UPDATE check_result_cache SET defined_by_commit_sha = 'commit-1', config_source='in_tree' WHERE check_name='rust'",
        (),
    )
    .await
    .unwrap();
    assert!(hit(db.clone()));
    db.execute(
        "INSERT INTO check_result_observations (
                 id, project_id, commit_sha, tree_hash, check_name, input_hash,
                 environment_fingerprint, exit_code, verdict, complete, reusable,
                 parser_version, result_schema_version, ran_at, duration_ms, cadence,
                 output_tail
             ) VALUES ('obs-legacy','project-a','commit-0','tree-commit-0','rust','input-rust',
                       'env-a',0,'passed',1,1,1,1,1,1,'review','ok')",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE check_result_cache SET source_observation_id = 'obs-legacy' WHERE check_name='rust'",
        (),
    )
    .await
    .unwrap();
    assert!(
        !hit(db.clone()),
        "an observation with no defining commit cannot be reused"
    );
}
