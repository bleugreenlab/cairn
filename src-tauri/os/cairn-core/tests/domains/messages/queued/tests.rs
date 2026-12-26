use cairn_core::messages::queued::*;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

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
async fn empty_tool_boundary_claim_does_not_open_a_write_transaction() {
    let db = migrated_db().await;
    let writes_before = db.write_transaction_count();

    let claimed = claim_steer_for_job_async(&db, "job-a").await.unwrap();

    assert!(claimed.is_empty());
    assert_eq!(db.write_transaction_count(), writes_before);
}

#[tokio::test(flavor = "current_thread")]
async fn enqueue_then_list_returns_pending_in_order() {
    let db = migrated_db().await;
    enqueue_async(&db, "job-a", "first", Delivery::Queue)
        .await
        .unwrap();
    enqueue_async(&db, "job-a", "second", Delivery::Steer)
        .await
        .unwrap();
    enqueue_async(&db, "job-b", "other", Delivery::Queue)
        .await
        .unwrap();

    let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].content, "first");
    assert_eq!(pending[1].content, "second");
    assert_eq!(pending[1].delivery, Delivery::Steer);
}

#[tokio::test(flavor = "current_thread")]
async fn request_id_is_idempotent_without_conflating_equal_content() {
    let db = migrated_db().await;
    use cairn_db::operator_deliveries::{AnnotationCommentRange, OperatorSource};
    let actor = cairn_common::identity::PrincipalRef::Machine {
        device_id: "fixture".into(),
    };
    let mut source = OperatorSource {
        text: String::new(),
        generated: "retry me".into(),
        attachment_uris: vec![],
        comment_ranges: Some(vec![AnnotationCommentRange { start: 0, end: 8 }]),
    };
    let send = |id: &str, source: &OperatorSource| {
        enqueue_idempotent_attributed(
            &db,
            "job-a",
            "retry me",
            Delivery::Queue,
            id,
            &actor,
            Some(source),
        )
    };
    let first = send("request-1", &source).unwrap();
    let retry = send("request-1", &source).unwrap();
    source.comment_ranges = None;
    assert!(send("request-1", &source)
        .unwrap_err()
        .contains("source authority"));
    send("request-2", &source).unwrap();

    assert_eq!(retry.id, first.id);
    let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(pending.len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn find_reports_a_request_row_pending_or_delivered_and_only_for_its_job() {
    let db = migrated_db().await;
    assert!(find_for_job_async(&db, "job-a", "request-1")
        .await
        .unwrap()
        .is_none());

    enqueue_idempotent(&db, "job-a", "hello", Delivery::Queue, "request-1").unwrap();
    let pending = find_for_job_async(&db, "job-a", "request-1")
        .await
        .unwrap()
        .expect("the enqueued row is found by its request id");
    assert_eq!(pending.delivered_at, None);

    claim_all_for_job_async(&db, "job-a").await.unwrap();
    let delivered = find_for_job_async(&db, "job-a", "request-1")
        .await
        .unwrap()
        .expect("a delivered row is still the record of the send");
    assert!(delivered.delivered_at.is_some());

    assert!(
        find_for_job_async(&db, "job-b", "request-1")
            .await
            .unwrap()
            .is_none(),
        "a request id does not read another job's message"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn tool_boundary_claim_takes_passive_steer_and_interrupt_but_skips_queue() {
    let db = migrated_db().await;
    enqueue_async(&db, "job-a", "q", Delivery::Queue)
        .await
        .unwrap();
    let passive = enqueue_async(&db, "job-a", "p", Delivery::Passive)
        .await
        .unwrap();
    let steer = enqueue_async(&db, "job-a", "s", Delivery::Steer)
        .await
        .unwrap();
    let interrupt = enqueue_async(&db, "job-a", "i", Delivery::Interrupt)
        .await
        .unwrap();

    let claimed = claim_steer_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(claimed.len(), 3, "tool boundary skips only queue rows");
    assert_eq!(claimed[0].id, passive.id);
    assert_eq!(claimed[1].id, steer.id);
    assert_eq!(claimed[2].id, interrupt.id);
    assert!(claimed.iter().all(|m| m.delivered_at.is_some()));

    let remaining = list_pending_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].content, "q");
}

#[tokio::test(flavor = "current_thread")]
async fn claim_all_sweeps_steer_and_queue_and_is_idempotent() {
    let db = migrated_db().await;
    enqueue_async(&db, "job-a", "q", Delivery::Queue)
        .await
        .unwrap();
    enqueue_async(&db, "job-a", "s", Delivery::Steer)
        .await
        .unwrap();

    let claimed = claim_all_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(claimed.len(), 2, "resume sweep takes everything pending");
    assert!(claimed.iter().all(|m| m.delivered_at.is_some()));

    let again = claim_all_for_job_async(&db, "job-a").await.unwrap();
    assert!(again.is_empty(), "delivered rows are not re-claimed");
}

#[tokio::test(flavor = "current_thread")]
async fn update_set_delivery_and_delete_affect_only_pending() {
    let db = migrated_db().await;
    let m = enqueue_async(&db, "job-a", "orig", Delivery::Queue)
        .await
        .unwrap();

    assert!(update_content(&db, &m.id, "edited").unwrap());
    set_delivery(&db, &m.id, Delivery::Steer).unwrap();
    let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(pending[0].content, "edited");
    assert_eq!(pending[0].delivery, Delivery::Steer);

    delete(&db, &m.id).unwrap();
    let pending = list_pending_for_job_async(&db, "job-a").await.unwrap();
    assert!(pending.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn update_reports_when_delivery_wins_the_race() {
    let db = migrated_db().await;
    let m = enqueue_async(&db, "job-a", "original", Delivery::Interrupt)
        .await
        .unwrap();
    claim_all_for_job_async(&db, "job-a").await.unwrap();

    assert!(!update_content(&db, &m.id, "revision").unwrap());
    let stored = db
        .query_one(
            "SELECT content FROM queued_messages WHERE id = ?1",
            params![m.id.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(stored, "original");
}

#[tokio::test(flavor = "current_thread")]
async fn a_delete_racing_the_claim_does_not_erase_a_delivered_message() {
    let db = migrated_db().await;
    let m = enqueue_async(
        &db,
        "job-a",
        "also ship the trusted producer",
        Delivery::Queue,
    )
    .await
    .unwrap();
    claim_all_for_job_async(&db, "job-a").await.unwrap();

    delete(&db, &m.id).unwrap();

    let surviving = db
        .query_one(
            "SELECT COUNT(*) FROM queued_messages WHERE id = ?1",
            params![m.id.as_str()],
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        surviving, 1,
        "a message the child has already read stays on the record"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn peek_count_matches_pending() {
    let db = migrated_db().await;
    enqueue_async(&db, "job-a", "a", Delivery::Queue)
        .await
        .unwrap();
    enqueue_async(&db, "job-a", "b", Delivery::Steer)
        .await
        .unwrap();
    enqueue_async(&db, "job-a", "c", Delivery::Passive)
        .await
        .unwrap();
    assert_eq!(
        peek_pending_count_for_job_async(&db, "job-a")
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        peek_waking_pending_count_for_job_async(&db, "job-a")
            .await
            .unwrap(),
        2,
        "passive rows do not wake idle jobs"
    );
    claim_all_for_job_async(&db, "job-a").await.unwrap();
    assert_eq!(
        peek_pending_count_for_job_async(&db, "job-a")
            .await
            .unwrap(),
        0
    );
}
