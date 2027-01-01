use cairn_core::messages::queued::testing::{insert_question_answer_conn, restore_claimed};
use cairn_core::messages::queued::*;
use cairn_core_base::storage::LocalDb;

async fn migrated_db() -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("queued-messages.db").await;
    // WHY: The queue insert trigger advances history on the owning job row.
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('job-a','p','running',1,1),('job-b','p','running',1,1);",
    )
    .await
    .unwrap();
    db
}

#[tokio::test(flavor = "current_thread")]
async fn answer_receipts_survive_claims_and_are_not_operator_drafts() {
    let db = migrated_db().await;
    let provenance = cairn_core::turns::queries::ResolutionProvenance::new(
        cairn_common::identity::AppearanceTransport::ResourcePatch,
        Some("cairn://p/demo/t/execution".to_string()),
    );
    let expected = provenance.clone();
    db.write(|conn| {
        let provenance = provenance.clone();
        Box::pin(async move {
            insert_question_answer_conn(
                conn,
                "prompt-answer",
                "job-a",
                "answer body",
                Delivery::Steer,
                1,
                Some(&provenance),
            )
            .await?;
            insert_question_answer_conn(
                conn,
                "prompt-answer",
                "job-a",
                "changed",
                Delivery::Steer,
                2,
                None,
            )
            .await
        })
    })
    .await
    .unwrap();
    assert!(list_pending_for_job(&db, "job-a").unwrap().is_empty());
    assert!(find_for_job_async(&db, "job-a", "prompt-answer")
        .await
        .unwrap()
        .is_none());
    assert!(!update_content(&db, "prompt-answer", "edited").unwrap());
    assert!(set_delivery(&db, "prompt-answer", Delivery::Interrupt).is_err());
    delete(&db, "prompt-answer").unwrap();
    assert!(enqueue_idempotent(
        &db,
        "job-a",
        "answer body",
        Delivery::Steer,
        "prompt-answer",
    )
    .is_err());

    let messages = claim_steer_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message.kind, QueuedMessageKind::QuestionAnswer);
    assert_eq!(message.content, "answer body");
    let receipt = message.resolution.as_ref().unwrap();
    assert_eq!(receipt.id.as_deref(), Some(expected.id.as_str()));
    assert_eq!(receipt.actor, expected.actor);
    assert_eq!(receipt.surface, "resource_patch");
    restore_claimed(&db, std::slice::from_ref(&message.id)).unwrap();
    let resumed = claim_all_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(resumed[0].resolution, message.resolution);
    assert_eq!(resumed[0].render(), message.render());
}
