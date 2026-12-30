use super::*;

#[tokio::test]
async fn manual_handle_migration_compacts_valid_legacy_parses_and_skips_malformed_json() {
    use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
    let root = tempfile::tempdir().unwrap();
    let db = LocalDb::open(root.path().join("manual-migration.db"))
        .await
        .unwrap();
    let position = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "manual_check_handles")
        .unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[..position].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/unused',1,1);
             INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail)
               VALUES('valid','p','commit','tree','rust','valid','env',0,'passed',1,1,1,1,1,1,'manual','ok'),
                     ('invalid','p','commit','tree','rust','invalid','env',0,'passed',1,1,1,1,1,1,'manual','ok'),
                     ('missing','p','commit','tree','rust','missing','env',0,'passed',1,1,1,1,1,1,'manual','ok');"
    ).await.unwrap();
    let valid = serde_json::json!({
        "parser":"nextest","complete":true,"selection":"fast","passed":9,"failed":0,
        "skipped":0,"deferred":3,"failures":[],
        "tests":[{"output":"x".repeat(100_000)}],"unknownLargeField":"x".repeat(100_000),
    })
    .to_string();
    for (id, parse) in [
        ("valid", valid.as_str()),
        ("invalid", "{broken"),
        ("missing", "{}"),
    ] {
        db.execute(
            "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,environment_fingerprint,result_schema_version,source_observation_id,exit_code,passed,output_tail,duration_ms,ran_at,target_results_json)
                 VALUES('p','tree',?1,'rust','env',1,?1,0,1,'ok',1,1,?2)",
            params![id,parse],
        ).await.unwrap();
    }
    MigrationRunner::new(vec![TURSO_MIGRATIONS[position]])
        .run(&db)
        .await
        .unwrap();
    let compact = db
        .query_one(
            "SELECT verdict_result_json FROM check_result_observations WHERE id='valid'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert!(compact.len() < 512, "{} bytes", compact.len());
    let parsed: crate::check_parsers::ParsedCheckResult = serde_json::from_str(&compact).unwrap();
    assert_eq!(
        parsed.fast_tier_label().as_deref(),
        Some("fast tier: 9 ran, 3 deferred")
    );
    assert!(db
        .query_one(
            "SELECT verdict_result_json FROM check_result_observations WHERE id='missing'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .is_none());
    assert!(db
        .query_one(
            "SELECT verdict_result_json FROM check_result_observations WHERE id='invalid'",
            (),
            |row| row.opt_text(0)
        )
        .await
        .unwrap()
        .is_none());
    assert!(
        db.execute(
            "UPDATE check_result_observations SET output_tail='changed' WHERE id='valid'",
            ()
        )
        .await
        .is_err(),
        "the immutable ledger trigger must be restored after backfill"
    );
}
#[test]
fn manual_verdict_summary_preserves_classification_without_the_manifest() {
    let json = serde_json::json!({
        "parser":"nextest","complete":true,"selection":"fast","passed":9,"failed":0,
        "skipped":2,"deferred":3,"unverified":null,"failures":[],
        "tests":[{"name":"large","output":"x".repeat(100_000)}],
        "report":"x".repeat(100_000),
    })
    .to_string();
    let compact = compact_verdict_result(Some(&json)).unwrap();
    assert!(compact.len() < 512, "{} bytes", compact.len());
    let parsed: crate::check_parsers::ParsedCheckResult = serde_json::from_str(&compact).unwrap();
    assert!(matches!(
        crate::verdict::verdict_evidence(true, Some(&parsed)),
        crate::verdict::VerdictEvidence::Verified
    ));
    let unverified = json.replace("\"unverified\":null", "\"unverified\":\"wrong runtime\"");
    let compact = compact_verdict_result(Some(&unverified)).unwrap();
    let parsed: crate::check_parsers::ParsedCheckResult = serde_json::from_str(&compact).unwrap();
    assert!(matches!(
        crate::verdict::verdict_evidence(true, Some(&parsed)),
        crate::verdict::VerdictEvidence::Unverified(_)
    ));
    assert!(compact_verdict_result(Some("{broken")).is_none());
}
#[tokio::test]
async fn manual_fresh_handle_attaches_with_the_ledger_or_records_unattached() {
    let db = cache_db().await;
    db.execute_script(
        "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
               VALUES('fresh-handle','project-a',1,'rust','requested','test','review_check','queued',1,1),('foreign-handle','project-b',1,'rust','requested','test','review_check','queued',1,1);",
    )
    .await
    .unwrap();
    let mut write = observation("manual-source", "commit-manual", "env-a");
    write.manual_handle = Some("fresh-handle".into());
    assert_eq!(
        record_fresh_check_observation(db.clone(), write.clone()).unwrap(),
        HandleAttachment::Attached
    );
    assert_eq!(
        record_fresh_check_observation(db.clone(), write).unwrap(),
        HandleAttachment::Attached,
        "re-recording against the open handle it already cites is idempotent"
    );
    let attached = db
        .query_one(
            format!(
                "SELECT observation_id,commit_sha,disposition,{}
             FROM check_requests WHERE id='fresh-handle'",
                check_request_payloads::outcome("check_requests"),
            ),
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        attached,
        (
            "manual-source".into(),
            "commit-manual".into(),
            "fresh".into(),
            None
        )
    );
    for (id, handle) in [
        ("foreign-handled", "foreign-handle"),
        ("retired-handled", "retired-handle"),
    ] {
        let mut unattached = observation(id, "commit-unattached", "env-a");
        unattached.manual_handle = Some(handle.into());
        let recorded = record_fresh_check_observation(db.clone(), unattached).unwrap();
        assert!(
            matches!(&recorded, HandleAttachment::Unavailable { handle: named, .. } if named == handle),
            "{recorded:?}"
        );
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_result_observations WHERE id=?1",
                (id.to_string(),),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            1,
            "the evidence commits without the handle"
        );
    }
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM check_requests
                  WHERE id IN ('foreign-handle','retired-handle') AND observation_id IS NOT NULL",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        0,
        "no handle is created or rewritten"
    );
}
#[tokio::test]
async fn settled_source_less_manual_response_accepts_only_exact_coordinate_evidence() {
    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        observation("later-physical-source", "commit-1", "env-a"),
    )
    .unwrap();
    db.execute_script(
        "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms,commit_sha,tree_hash,input_hash)
             VALUES('shutdown-handle','project-a',1,'rust','requested','test','review_check','queued',1,1,'commit-1','tree-commit-1','input-rust');
             INSERT INTO check_request_payloads(request_id,slot,payload_json)
             VALUES('shutdown-handle','outcome','{\"awaitingAdoption\":true}');",
    ).await.unwrap();
    for (project, commit, tree, input) in [
        ("project-b", "commit-1", "tree-commit-1", "input-rust"),
        ("project-a", "wrong-commit", "tree-commit-1", "input-rust"),
        ("project-a", "commit-1", "wrong-tree", "input-rust"),
        ("project-a", "commit-1", "tree-commit-1", "wrong-input"),
    ] {
        let attached = attach_manual_check_observation(
            &db,
            project,
            "shutdown-handle",
            "later-physical-source",
            commit,
            tree,
            input,
            "fresh",
        )
        .await;
        if project == "project-b" {
            assert!(attached.is_err(), "the source is not that project's");
        } else {
            assert!(
                matches!(attached, Ok(HandleAttachment::Unavailable { .. })),
                "{attached:?}"
            );
        }
    }
    assert_eq!(
        db.query_one(
            "SELECT observation_id FROM check_requests WHERE id='shutdown-handle'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap(),
        None
    );
    attach_manual_check_observation(
        &db,
        "project-a",
        "shutdown-handle",
        "later-physical-source",
        "commit-1",
        "tree-commit-1",
        "input-rust",
        "fresh",
    )
    .await
    .unwrap();
    let saved = db
        .query_one(
            format!(
                "SELECT observation_id,{} FROM check_requests WHERE id='shutdown-handle'",
                check_request_payloads::outcome("check_requests"),
            ),
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        saved,
        (
            "later-physical-source".into(),
            "{\"awaitingAdoption\":true}".into()
        )
    );
}
#[tokio::test]
async fn settled_manual_handle_replay_accepts_only_its_exact_association() {
    let db = cache_db().await;
    db.execute_script(
        "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
             VALUES('settled-handle','project-a',1,'rust','requested','test','review_check','queued',1,1);",
    )
    .await
    .unwrap();
    let mut write = observation("settled-source", "commit-1", "env-a");
    write.manual_handle = Some("settled-handle".into());
    record_fresh_check_observation(db.clone(), write).unwrap();
    record_fresh_check_observation(db.clone(), observation("other-source", "commit-1", "env-a"))
        .unwrap();
    db.write(|conn| {
        Box::pin(check_request_payloads::put(
            conn,
            "settled-handle",
            check_request_payloads::OUTCOME,
            r#"{"settled":true}"#,
        ))
    })
    .await
    .unwrap();

    assert_eq!(
        attach_manual_check_observation(
            &db,
            "project-a",
            "settled-handle",
            "settled-source",
            "commit-1",
            "tree-commit-1",
            "input-rust",
            "fresh",
        )
        .await
        .unwrap(),
        HandleAttachment::AlreadyAttached
    );
    for (project, source, commit, tree, input) in [
        (
            "project-a",
            "other-source",
            "commit-1",
            "tree-commit-1",
            "input-rust",
        ),
        (
            "project-a",
            "settled-source",
            "commit-2",
            "tree-commit-1",
            "input-rust",
        ),
        (
            "project-a",
            "settled-source",
            "commit-1",
            "different-tree",
            "input-rust",
        ),
        (
            "project-a",
            "settled-source",
            "commit-1",
            "tree-commit-1",
            "different-input",
        ),
        (
            "project-b",
            "settled-source",
            "commit-1",
            "tree-commit-1",
            "input-rust",
        ),
    ] {
        let attached = attach_manual_check_observation(
            &db,
            project,
            "settled-handle",
            source,
            commit,
            tree,
            input,
            "fresh",
        )
        .await;
        if project == "project-b" {
            assert!(attached.is_err(), "the source is not that project's");
        } else {
            assert!(
                matches!(attached, Ok(HandleAttachment::Unavailable { .. })),
                "a settled answer is never rewritten: {attached:?}"
            );
        }
    }
    let saved = db
        .query_one(
            format!(
                "SELECT observation_id,{} FROM check_requests WHERE id='settled-handle'",
                check_request_payloads::outcome("check_requests"),
            ),
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        saved,
        ("settled-source".into(), "{\"settled\":true}".into())
    );
}
#[tokio::test]
async fn manual_cached_handle_attachment_keeps_the_exact_source() {
    let db = cache_db().await;
    record_fresh_check_observation(db.clone(), observation("source-first", "commit-1", "env-a"))
        .unwrap();
    db.execute_script(
        "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
               VALUES('cached-handle','project-a',1,'rust','requested','test','review_check','queued',1,1);",
    )
    .await
    .unwrap();
    record_cached_check_observation(
        db.clone(),
        CachedCheckObservationWrite {
            manual_handle: Some("cached-handle".into()),
            project_id: "project-a".into(),
            commit_sha: "commit-2".into(),
            governing_revision: ConfigRevision::InTreeCommit("commit-2".into()),
            tree_hash: "tree-commit-2".into(),
            check_name: "rust".into(),
            input_hash: "input-rust".into(),
            environment_fingerprint: "env-a".into(),
            result_schema_version: 1,
            source_observation_id: "source-first".into(),
            evaluated_at: 200,
        },
    )
    .unwrap();
    record_fresh_check_observation(db.clone(), observation("source-later", "commit-1", "env-a"))
        .unwrap();
    let attached = db
        .query_one(
            format!(
                "SELECT observation_id,commit_sha,tree_hash,disposition,{}
             FROM check_requests WHERE id='cached-handle'",
                check_request_payloads::outcome("check_requests"),
            ),
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        attached,
        (
            "source-first".into(),
            "commit-2".into(),
            "tree-commit-2".into(),
            "cached".into(),
            None
        )
    );
}
