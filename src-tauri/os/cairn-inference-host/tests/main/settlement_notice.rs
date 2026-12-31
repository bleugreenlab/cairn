use cairn_core::messages::side_channel::{
    claim_pending_side_channel_for_job_async, peek_pending_side_channel_for_job_async,
    pending_owed_result_count, SideChannelOrigin,
};
use cairn_core_base::storage::{migrated_test_db, LocalDb};
use cairn_db::turso::params;
use cairn_inference_host::inference_generate::settlement::queue;

async fn seed_parent_job(db: &LocalDb, job_id: &str) {
    let job_id = job_id.to_string();
    db.write(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            conn.execute("INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1)", ()).await?;
            conn.execute("INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1)", ()).await?;
            conn.execute("INSERT OR IGNORE INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1)", ()).await?;
            conn.execute("INSERT OR IGNORE INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES(?1,'p','i','complete','s',1,1)", params![job_id.as_str()]).await?;
            Ok(())
        })
    }).await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_verification_result_is_queued_once_as_cairns_own_and_is_owed() {
    let db = migrated_test_db("side-channel.db").await;
    seed_parent_job(&db, "job-a").await;
    let content = "Cairn: verification v1 of draft profile d on pool box failed: out of memory.";
    assert!(queue(&db, "job-a", "v1", content, "failed").await.unwrap());
    assert!(
        queue(&db, "job-a", "v1", content, "failed").await.unwrap(),
        "a repeat finds it still owed"
    );
    assert_eq!(pending_owed_result_count(&db, "job-a").await, 1);
    let notice = peek_pending_side_channel_for_job_async(&db, "job-a")
        .await
        .unwrap()
        .remove(0);
    assert_eq!(
        notice.origin,
        SideChannelOrigin::InferenceVerification {
            verification: "v1".into()
        }
    );
    assert_eq!(notice.render(), content);
    assert_eq!(notice.channel_type(), "inference_verification");
    let claimed = claim_pending_side_channel_for_job_async(&db, "job-a")
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(
        !queue(&db, "job-a", "v1", content, "failed").await.unwrap(),
        "once delivered, a replay neither queues it again nor owes a wake"
    );
    assert_eq!(pending_owed_result_count(&db, "job-a").await, 0);
}
