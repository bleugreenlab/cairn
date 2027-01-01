use crate::node_scratch::test_sync_fixture::{world, World};
use cairn_codec::scratch_tree::ScratchRepo;
use cairn_core::internal::node_scratch::cas::testing::{
    ensure, migrate, pin, prepare_accepted_snapshot, publish_manifest, GitBlobReader, StagingPin,
};
use cairn_core::internal::node_scratch::cas::{
    delete_refs_sql, digest, get_bytes, load, load_accepted_snapshot, present, preview_tree,
    GitImportError,
};
use cairn_core::internal::node_scratch::owner::NodeScratch;
use cairn_core_base::node_scratch::merge::Tree;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use std::sync::Arc;

#[tokio::test]
async fn accepted_scratch_snapshot_survives_gc_after_head_moves_until_settlement() {
    use cairn_buckets::gc::{pass, GcState};
    use cairn_db::storage::requests::{HeldRunInputs, HeldRunScratch};

    let world = world(None).await;
    let orch = &world.orch;
    let scratch = seed_pin_test_legacy_head(&world).await;
    prepare_accepted_snapshot(orch, &scratch, scratch.head_identity())
        .await
        .unwrap();
    let scratch = world.scratch().await;
    let manifest = scratch.manifest_digest.clone().unwrap();
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('cohort','default','fenced_command','acting',1,1);
             INSERT INTO authorization_events(
                 id,scope_key,place_kind,action,scope_json,summary,outcome,reason,
                 principal_json,audience_json,workspace_id,decided_at)
             VALUES('auth','scope','install','act','{}','','direct','','{}','{}','default',1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,
                                  created_at,updated_at,current_attempt,number)
             VALUES('request','default','fenced_command','executor','cohort','acting',1,1,'attempt',1);
             INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,
                                          state,claim_id,updated_at)
             VALUES('attempt','cohort','auth','{}','acting','claim',1);
             INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json)
             VALUES('attempt','request','[]');",
    ).await.unwrap();
    let held = HeldRunInputs {
        request_id: "request".into(),
        root_attempt_id: "attempt".into(),
        project_id: scratch.project_id.clone(),
        commit: "commit".into(),
        scratch: Some(HeldRunScratch {
            id: scratch.id.clone(),
            head: scratch.head_commit.clone(),
            sequence: scratch.head_seq,
        }),
        local_issue: None,
    };
    db.execute(
        "UPDATE request_attempts SET held_run_inputs=?1 WHERE id='attempt'",
        (serde_json::to_string(&held).unwrap(),),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO request_scratch_snapshot_blobs(attempt_id,sha256,size_bytes,manifest_digest)
             SELECT 'attempt',b.sha256,b.size_bytes,s.manifest_digest
             FROM node_scratches s JOIN bucket_blobs b ON b.sha256=s.manifest_blob_sha256
             WHERE s.id=?1
             UNION ALL
             SELECT 'attempt',b.sha256,b.size_bytes,NULL
             FROM node_scratch_blob_refs r JOIN bucket_blobs b ON b.sha256=r.sha256
             WHERE r.scratch_id=?1",
        (scratch.id.clone(),),
    )
    .await
    .unwrap();
    let store = orch.buckets().unwrap().store().clone();
    let old_manifest_blob = db
        .query_opt_text(
            "SELECT manifest_blob_sha256 FROM node_scratches WHERE id=?1",
            (scratch.id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    let old_file = digest(b"legacy");
    let head = load(orch, &scratch).await.unwrap();
    let write_pin = StagingPin::new(db.clone(), scratch.id.clone());
    let published = publish_manifest(
        orch,
        &scratch,
        &head,
        Arc::new(Tree::new()),
        "writer",
        0,
        write_pin.id(),
    )
    .await;
    assert_ne!(write_pin.settle(published).await.unwrap(), manifest);

    let mut gc = GcState::default();
    let now = chrono::Utc::now().timestamp_millis();
    let report = pass(db, &store, &mut gc, now).await;
    assert!(report.errors.is_empty(), "{report:?}");
    let retained = load_accepted_snapshot(orch, "attempt", "claim")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.tree, head);
    assert_eq!(retained.manifest_digest, manifest);
    assert_eq!(
        get_bytes(orch, &old_file, 6).await.unwrap().as_ref(),
        b"legacy"
    );

    db.execute(
        "UPDATE request_attempts SET state='done',settled=1 WHERE id='attempt'",
        (),
    )
    .await
    .unwrap();
    assert!(load_accepted_snapshot(orch, "attempt", "claim")
        .await
        .is_err());
    let report = pass(db, &store, &mut gc, now).await;
    assert!(report.errors.is_empty(), "{report:?}");
    for sha in [old_manifest_blob, old_file] {
        assert!(db
            .query_opt_text("SELECT sha256 FROM bucket_blobs WHERE sha256=?1", (sha,))
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn migration_pin_swaps_to_durable_refs_and_does_not_touch_other_pins() {
    let world = world(None).await;
    let mut scratch = seed_pin_test_legacy_head(&world).await;
    let sha = digest(b"legacy");
    let hashes = std::collections::BTreeMap::from([(sha.clone(), 6)]);
    assert!(pin(&world.orch, &scratch.id, "other", &hashes, i64::MAX)
        .await
        .unwrap());

    let imported = migrate(&world.orch, &mut scratch, "migration")
        .await
        .unwrap();
    assert!(cairn_core_base::node_scratch::store::store_path(
        &world.orch.config_dir,
        &scratch.project_id,
        &scratch.id
    )
    .exists());
    let persisted = world.scratch().await;
    assert_eq!(persisted.manifest_digest, scratch.manifest_digest);
    assert!(persisted.manifest_digest.is_some());
    assert_eq!(load(&world.orch, &persisted).await.unwrap(), imported);
    let refs = world
        .orch
        .db
        .local
        .query_all(
            "SELECT sha256 FROM node_scratch_blob_refs WHERE scratch_id=?1",
            (scratch.id.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(refs, vec![sha]);
    assert_eq!(migration_test_pin_ids(&world).await, vec!["other"]);
}

#[tokio::test]
async fn migration_pin_is_released_when_manifest_publication_refuses_a_stale_head() {
    let world = world(None).await;
    let mut scratch = seed_pin_test_legacy_head(&world).await;
    scratch.head_seq += 1;

    let error = ensure(&world.orch, &mut scratch).await.unwrap_err();
    assert!(error.contains("scratch head moved"), "{error}");
    assert!(present(&world.orch, &digest(b"legacy"), 6).await.unwrap());
    assert!(migration_test_pin_ids(&world).await.is_empty());

    let persisted = world.scratch().await;
    assert_eq!(persisted.head_commit, scratch.head_commit);
    assert!(persisted.manifest_digest.is_none());
    let original = preview_tree(&world.orch, &persisted).await.unwrap();
    assert!(original.contains_key(b"legacy".as_slice()));
}

async fn seed_pin_test_legacy_head(world: &World) -> NodeScratch {
    use cairn_common::executor_protocol::ScratchBlob;
    use cairn_core_base::node_scratch::{merge::Tree, store};

    let scratch = world.scratch().await;
    let repo = store::open(&world.orch.config_dir, &scratch.project_id, &scratch.id).unwrap();
    let tree = Tree::from([(
        b"legacy".to_vec(),
        ScratchBlob {
            oid: store::write_blob(&repo, b"legacy").unwrap(),
            size: 6,
            mode: 0o100644,
            private: false,
        },
    )]);
    let commit = store::commit(&repo, &tree).unwrap();
    world.orch.db.local.execute(
        "UPDATE node_scratches SET head_commit=?2, head_seq=1, head_bytes=6, written_bytes=6 WHERE id=?1",
        (scratch.id.as_str(), commit.as_str()),
    ).await.unwrap();
    world.scratch().await
}

async fn migration_test_pin_ids(world: &World) -> Vec<String> {
    world.orch.db.local.query_all(
        "SELECT DISTINCT pin_id FROM node_scratch_blob_pins WHERE scratch_id=?1 ORDER BY pin_id",
        (world.scratch_id.clone(),),
        |row| row.text(0),
    ).await.unwrap()
}

#[tokio::test]
async fn migration_pin_is_released_when_import_is_cancelled() {
    use cairn_core::internal::node_scratch::owner::{self, ScratchOwner};

    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("scratch.db"))
            .await
            .unwrap(),
    );
    let scratch = owner::open_for_owner(
        &db,
        &ScratchOwner {
            job_id: "job".into(),
            uri: "cairn://p/nsc/1/1/builder".into(),
            project_id: "p".into(),
            thread_id: None,
            issue_id: Some("issue".into()),
        },
    )
    .await
    .unwrap();
    let pin = StagingPin::new(db.clone(), scratch.id.clone());
    db.execute(
        "INSERT INTO node_scratch_blob_pins(scratch_id,pin_id,sha256,expires_at)
             VALUES(?1,?2,?3,?4)",
        params![scratch.id.as_str(), pin.id(), digest(b"staged"), i64::MAX],
    )
    .await
    .unwrap();
    let task = cairn_common::task::spawn(async move {
        std::future::pending::<()>().await;
        drop(pin);
    });
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while db
            .query_opt(
                "SELECT pin_id FROM node_scratch_blob_pins WHERE scratch_id=?1",
                (scratch.id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled migration pin was not released");
}

#[tokio::test]
async fn removing_references_seeks_each_digest() {
    let world = world(None).await;
    let plan = cairn_db::storage::query_plan(
        &world.orch.db.local,
        &delete_refs_sql(3),
        vec![Value::Text(String::new()); 4],
    )
    .await;
    assert!(
        plan.contains("idx_node_scratch_blob_refs_digest (sha256=?)"),
        "{plan}"
    );
}

#[tokio::test]
async fn one_cat_file_process_reads_many_blobs() {
    let temp = tempfile::tempdir().unwrap();
    let repo = ScratchRepo::bare(temp.path().join("scratch.git"));
    repo.ensure().unwrap();
    let data = [b"\x00\xff\n".as_slice(), b"", b"link\ntarget"];
    let oids = data.map(|bytes| {
        let oid = repo
            .run(["hash-object", "-w", "--stdin"], Some(bytes))
            .unwrap();
        String::from_utf8(oid).unwrap().trim().to_owned()
    });
    let mut reader = GitBlobReader::start(&repo).unwrap();
    let pid = reader.pid().unwrap();
    for _ in 0..32 {
        for (oid, bytes) in oids.iter().zip(data) {
            assert_eq!(reader.read(oid, bytes.len() as u64).await.unwrap(), bytes);
            assert_eq!(reader.pid(), Some(pid));
        }
    }
    assert_eq!(
        reader
            .read(&oids[0].to_ascii_uppercase(), data[0].len() as u64)
            .await
            .unwrap(),
        data[0],
    );
    reader.finish().await.unwrap();

    let mut reader = GitBlobReader::start(&repo).unwrap();
    assert!(matches!(
        reader.read(&oids[0], 1).await,
        Err(GitImportError::Size)
    ));
}
