use cairn_core_base::execution_outputs::{load, prune_database, CaptureRoots};
use cairn_core_base::storage::migrated_test_db;

#[tokio::test]
async fn restart_settles_closed_unclaimed_receipts_without_closing_live_writers() {
    let db = migrated_test_db("execution_outputs_restart.db").await;
    cairn_common::scratch::testing::pin_private_root();
    let roots = CaptureRoots::home_only();
    db.execute_script(
        "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms,
                                         incarnation, attempt_id, ended_ms, \"end\")
         VALUES ('pre-grant', 'job', 'run', 'project', 1, 'runner-old', NULL, NULL, NULL),
                ('claimed', 'job', 'run', 'project', 1, 'runner-old', 'attempt', NULL, NULL),
                ('current', 'job', 'run', 'project', 2, 'runner-new', NULL, NULL, NULL),
                ('ended', 'job', 'run', 'project', 2, 'runner-new', NULL, 3, 'refused'),
                ('detached', 'job', 'run', 'project', 2, 'runner-new', NULL, 3, 'detached'),
                ('swept', 'job', 'run', 'project', 1, 'runner-gone', NULL, 3, 'dropped'),
                ('swept-claimed', 'job', 'run', 'project', 1, 'runner-gone', 'attempt', 3, 'dropped');
         INSERT INTO execution_outputs
            (id, owner_uri, slug, project_id, expiry_basis, request_id, writer_attempt,
             created_at, updated_at)
         SELECT request_id, 'cairn://p/test/1/1/builder/batches/' || request_id || '/items/0/output',
                '', project_id, 'exit', request_id, attempt_id, received_ms, received_ms
           FROM run_batch_requests;",
    )
    .await
    .unwrap();

    let sweep = cairn_fleet::queue::expire_previous_incarnations(&db, "runner-new")
        .await
        .unwrap();
    assert_eq!((sweep.incarnations_closed, sweep.entries_expired), (1, 0));
    prune_database(&db, &roots, 4).await.unwrap();
    for id in ["pre-grant", "ended", "swept"] {
        let record = load(&db, id).await.unwrap().unwrap();
        assert_eq!(record.capture, "incomplete");
        assert_eq!(record.exit_reason.as_deref(), Some("interrupted"));
    }
    for id in ["current", "claimed", "detached", "swept-claimed"] {
        assert!(load(&db, id).await.unwrap().unwrap().is_capturing(), "{id}");
    }
}
