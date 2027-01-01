use cairn_core::internal::agent_process::stdin::{testing::resolve_stable_images, UnattachedImage};
use cairn_core_base::attachments::{AttachmentProvenance, AttachmentScope};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_projects_image_is_never_read() {
    let db = cairn_core_base::storage::migrated_test_db("stable-images-foreign.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','proj','/tmp/p',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('other','w','Other','agg','/tmp/o',1,1);",
    )
    .await
    .unwrap();
    let foreign = cairn_core_base::attachments::store_attachment_bytes(
        &db,
        &AttachmentScope::new("other", "agg"),
        b"\x89PNG\r\n\x1a\nforeign".to_vec(),
        "shot.png",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap()
    .uri;
    let local = cairn_core_base::attachments::store_attachment_bytes(
        &db,
        &AttachmentScope::new("p", "proj"),
        b"\x89PNG\r\n\x1a\nlocal".to_vec(),
        "shot.png",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap()
    .uri;
    let index_dir = tempfile::tempdir().unwrap();
    let state = cairn_core_base::db::DbState::new(
        Arc::new(db),
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(index_dir.path().join("search"))
                .unwrap(),
        ),
    );
    let text = format!("quoted: ![shot]({foreign})");

    let reads_before = state.local.read_statement_count();
    let (content, unattached) = resolve_stable_images(&state, "p", "proj", text.clone())
        .await
        .expect("another project's image does not fail the delivery");
    assert_eq!(state.local.read_statement_count(), reads_before);

    assert!(content.images.is_empty());
    assert_eq!(
        unattached,
        vec![UnattachedImage {
            uri: foreign.clone(),
            reason: "belongs to another project".to_string(),
        }]
    );
    assert_eq!(
        content.text,
        format!("{text}\n\nNot attached by Cairn: {foreign} belongs to another project.")
    );

    let missing = "cairn://p/proj/999999/images/999999";
    let (content, unattached) = resolve_stable_images(
        &state,
        "p",
        "proj",
        format!("{text}\n![missing]({missing})\n![local]({local})"),
    )
    .await
    .unwrap();
    let rewritten = content.with_text("replacement text");
    let [image] = rewritten.images.as_slice() else {
        panic!("only the readable, authorized image should be attached");
    };
    assert_eq!(image.stored_uri.as_deref(), Some(local.as_str()));
    assert_eq!(unattached.len(), 2);
    assert_eq!(unattached[1].uri, missing);
}
