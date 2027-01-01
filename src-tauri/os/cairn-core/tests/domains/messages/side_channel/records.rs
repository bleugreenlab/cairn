use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::side_channel::testing::{
    record_issue_message_side_channel_async, stamp_delivered_by_id_async,
};
use cairn_core::messages::side_channel::{
    claim_pending_side_channel_for_job_async, notice_from_wake,
    peek_pending_side_channel_for_job_async, pending_owed_result_count, SideChannelNotice,
    SideChannelOrigin,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use std::sync::Arc;
use tempfile::tempdir;

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("side-channel.db").await
}

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let temp = tempdir().unwrap();
    let config_dir = temp.keep();
    let index_path = config_dir.join("search-index.db");
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
    ));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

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

async fn seed_issue_job_run(db: &LocalDb, job_id: &str, run_id: &str, run_status: &str) {
    let job_id = job_id.to_string();
    let run_id = run_id.to_string();
    let run_status = run_status.to_string();
    db.write(|conn| {
        let job_id = job_id.clone();
        let run_id = run_id.clone();
        let run_status = run_status.clone();
        Box::pin(async move {
            conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj-1', 'default', 'Project', 'proj', '/tmp/repo', 1, 1)", ()).await?;
            conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-1', 'proj-1', 42, 'Issue', 'active', 1, 1)", ()).await?;
            conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)", ()).await?;
            conn.execute("INSERT OR IGNORE INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at) VALUES (?1, 'exec-1', 'builder', 'issue-1', 'proj-1', ?1, ?1, 'running', 1, 1)", params![job_id.as_str()]).await?;
            conn.execute("INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES (?1, 'proj-1', 'issue-1', ?2, ?3, 1, 1)", params![run_id.as_str(), job_id.as_str(), run_status.as_str()]).await?;
            Ok(())
        })
    }).await.unwrap();
}

// WHY: Seed the legacy row shape directly; the current producer writes to the attention ledger.
async fn insert_notice_for_test(
    db: &LocalDb,
    parent_job_id: &str,
    child_uri: &str,
    content: &str,
) -> SideChannelNotice {
    insert_notice_at_for_test(
        db,
        parent_job_id,
        child_uri,
        content,
        chrono::Utc::now().timestamp(),
    )
    .await
}

async fn insert_notice_at_for_test(
    db: &LocalDb,
    parent_job_id: &str,
    child_uri: &str,
    content: &str,
    created_at: i64,
) -> SideChannelNotice {
    seed_parent_job(db, parent_job_id).await;
    let rendered = format!("[Side-channel] the user messaged your child {child_uri}:\n{content}");
    let id = uuid::Uuid::new_v4().to_string();
    {
        let id = id.clone();
        let parent = parent_job_id.to_string();
        let child = child_uri.to_string();
        let rendered = rendered.clone();
        db.write(move |conn| {
            let id = id.clone();
            let parent = parent.clone();
            let child = child.clone();
            let rendered = rendered.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO suppressed_wakes
                           (id, subscription_id, job_id, source_kind, source_ref, fact_kind,
                            occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at)
                         VALUES (?1, NULL, ?2, 'issue', ?3, 'message', 1, ?3, ?4, ?5, ?5, NULL)",
                    params![id.as_str(), parent.as_str(), child.as_str(), rendered.as_str(), created_at],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    let wake = cairn_core::internal::orchestrator::wakes::SuppressedWake {
        id,
        subscription_id: None,
        job_id: parent_job_id.to_string(),
        source_kind: "issue".to_string(),
        source_ref: Some(child_uri.to_string()),
        fact_kind: Some("message".to_string()),
        occurrences: 1,
        latest_detail_uri: Some(child_uri.to_string()),
        late_tool_result: None,
        replay_pending: false,
        content: Some(rendered),
        created_at,
        updated_at: created_at,
        delivered_at: None,
    };
    notice_from_wake(wake)
}

async fn delivered_at_for_test(db: &LocalDb, id: &str) -> Option<i64> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT delivered_at FROM suppressed_wakes WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            Ok(rows
                .next()
                .await?
                .expect("seeded notice should exist")
                .get::<Option<i64>>(0)?)
        })
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn record_issue_message_side_channel_delivers_and_excludes_author() {
    let db = migrated_db().await;
    seed_issue_job_run(&db, "job-a", "run-a", "live").await;
    seed_issue_job_run(&db, "job-b", "run-b", "live").await;
    let orch = test_orchestrator(db);

    let delivered = record_issue_message_side_channel_async(
        &orch,
        "issue-1",
        "agent",
        "message for siblings",
        &["job-a"],
    )
    .await
    .unwrap();
    assert_eq!(delivered, 1);

    assert!(
        claim_pending_side_channel_for_job_async(&orch.db.local, "job-a")
            .await
            .unwrap()
            .is_empty()
    );
    let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, "job-b")
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        claimed[0].render(),
        "[Side-channel] an agent posted a message on this issue cairn://p/proj/42:\nmessage for siblings"
    );
    assert_eq!(claimed[0].channel_type(), "issue_message");
}

#[tokio::test(flavor = "current_thread")]
async fn run_batch_notice_round_trips_as_cairns_own_sentence() {
    let db = migrated_db().await;
    seed_parent_job(&db, "job-a").await;
    let sentence = "Your run batch 'cargo test' (cairn:~/batches/req-1) finished: succeeded, committed nothing.";
    let db_ref = &db;
    let queue = move || {
        db_ref.write(move |c| {
            Box::pin(async move {
                cairn_core::runs::batches::detached::queue_notice(
                    c,
                    "job-a",
                    "req-1",
                    sentence,
                    chrono::Utc::now().timestamp(),
                )
                .await
            })
        })
    };
    queue().await.unwrap();
    let notice = peek_pending_side_channel_for_job_async(&db, "job-a")
        .await
        .unwrap()
        .remove(0);
    assert_eq!(
        notice.origin,
        SideChannelOrigin::RunBatch {
            request_id: "req-1".into()
        }
    );
    assert_eq!(notice.render(), sentence);
    assert_eq!(notice.channel_type(), "run_batch");

    queue().await.unwrap();
    assert_eq!(pending_owed_result_count(&db, "job-a").await, 1);
    let claimed = claim_pending_side_channel_for_job_async(&db, "job-a")
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].render(), sentence);
    assert_eq!(pending_owed_result_count(&db, "job-a").await, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn manual_dismiss_still_stamps_one_row() {
    let db = migrated_db().await;
    let dismissed = insert_notice_for_test(&db, "parent-a", "cairn://p/p/1/1/first", "first").await;
    let sibling = insert_notice_for_test(&db, "parent-a", "cairn://p/p/1/1/second", "second").await;

    stamp_delivered_by_id_async(&db, &dismissed.id)
        .await
        .unwrap();

    assert!(delivered_at_for_test(&db, &dismissed.id).await.is_some());
    assert_eq!(delivered_at_for_test(&db, &sibling.id).await, None);
    let pending = peek_pending_side_channel_for_job_async(&db, "parent-a")
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, sibling.id);
}
