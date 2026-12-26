use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::side_channel::*;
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
async fn active_agent_job_ids_for_issue_returns_live_and_starting_deduped() {
    let db = migrated_db().await;
    seed_issue_job_run(&db, "job-live", "run-live", "live").await;
    seed_issue_job_run(&db, "job-starting", "run-starting", "starting").await;
    seed_issue_job_run(&db, "job-complete", "run-complete", "complete").await;
    seed_issue_job_run(&db, "job-live", "run-live-2", "live").await;

    let job_ids = cairn_core_base::jobs::queries::active_agent_job_ids_for_issue(&db, "issue-1")
        .await
        .unwrap();
    assert_eq!(
        job_ids,
        vec!["job-live".to_string(), "job-starting".to_string()]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn record_issue_comment_side_channel_delivers_to_active_jobs() {
    let db = migrated_db().await;
    seed_issue_job_run(&db, "job-a", "run-a", "live").await;
    seed_issue_job_run(&db, "job-b", "run-b", "starting").await;
    let orch = test_orchestrator(db);

    let delivered = record_issue_comment_side_channel_async(
        &orch,
        "issue-1",
        "user",
        "please consider this",
        None,
    )
    .await
    .unwrap();
    assert_eq!(delivered, 2);

    for job_id in ["job-a", "job-b"] {
        let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, job_id)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(
                claimed[0].render(),
                "[Side-channel] the user commented on this issue cairn://p/proj/42:\nplease consider this"
            );
        assert_eq!(claimed[0].channel_type(), "issue_comment");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn issue_message_notice_round_trips_origin_and_bare_content() {
    let db = migrated_db().await;
    seed_parent_job(&db, "job-a").await;
    let issue_uri = "cairn://p/proj/42";
    let rendered =
        "[Side-channel] the user posted a message on this issue cairn://p/proj/42:\nmessage body";
    let wake =
        cairn_core::internal::orchestrator::wakes::record_live_issue_message_side_channel_message(
            &db, "job-a", issue_uri, rendered,
        )
        .await
        .unwrap();

    let notice = notice_from_wake(wake);
    assert_eq!(
        notice.origin,
        SideChannelOrigin::IssueMessage {
            source: "user".to_string()
        }
    );
    assert_eq!(notice.content, "message body");
    assert_eq!(notice.render(), rendered);
    assert_eq!(notice.channel_type(), "issue_message");
}

#[tokio::test(flavor = "current_thread")]
async fn record_issue_comment_side_channel_no_active_jobs_is_noop() {
    let db = migrated_db().await;
    seed_issue_job_run(&db, "job-done", "run-done", "complete").await;
    let orch = test_orchestrator(db);

    let delivered = record_issue_comment_side_channel_async(
        &orch,
        "issue-1",
        "user",
        "no one is running",
        None,
    )
    .await
    .unwrap();
    assert_eq!(delivered, 0);
    let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, "job-done")
        .await
        .unwrap();
    assert!(claimed.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn record_issue_comment_side_channel_excludes_authoring_job() {
    let db = migrated_db().await;
    seed_issue_job_run(&db, "job-a", "run-a", "live").await;
    seed_issue_job_run(&db, "job-b", "run-b", "live").await;
    seed_issue_job_run(&db, "job-c", "run-c", "live").await;
    let orch = test_orchestrator(db);

    let delivered = record_issue_comment_side_channel_async(
        &orch,
        "issue-1",
        "agent",
        "sibling update",
        Some("job-b"),
    )
    .await
    .unwrap();
    assert_eq!(delivered, 2);

    assert_eq!(
        claim_pending_side_channel_for_job_async(&orch.db.local, "job-b")
            .await
            .unwrap()
            .len(),
        0
    );
    for job_id in ["job-a", "job-c"] {
        let claimed = claim_pending_side_channel_for_job_async(&orch.db.local, job_id)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        assert_eq!(
            claimed[0].render(),
            "[Side-channel] an agent commented on this issue cairn://p/proj/42:\nsibling update"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn issue_comment_notice_round_trips_origin_and_bare_content() {
    let db = migrated_db().await;
    seed_parent_job(&db, "job-a").await;
    let issue_uri = "cairn://p/proj/42";
    let rendered =
        "[Side-channel] the user commented on this issue cairn://p/proj/42:\ncomment body";
    let wake = cairn_core::internal::orchestrator::wakes::record_live_comment_side_channel_message(
        &db, "job-a", issue_uri, rendered,
    )
    .await
    .unwrap();

    let notice = notice_from_wake(wake);
    assert_eq!(
        notice.origin,
        SideChannelOrigin::IssueComment {
            source: "user".to_string()
        }
    );
    assert_eq!(notice.content, "comment body");
    assert_eq!(notice.render(), rendered);
    assert_eq!(notice.channel_type(), "issue_comment");

    let child =
        insert_notice_for_test(&db, "job-child", "cairn://p/proj/42/1/child", "child body").await;
    assert_eq!(child.origin, SideChannelOrigin::UserChild);
    assert_eq!(child.content, "child body");
    assert_eq!(child.channel_type(), "child_side_channel");
}

#[tokio::test(flavor = "current_thread")]
async fn claim_pending_side_channel_marks_delivered_and_filters_by_parent_job() {
    let db = migrated_db().await;
    let first = insert_notice_for_test(&db, "parent-a", "cairn://p/p/1/1/child", "one").await;
    let second = insert_notice_for_test(&db, "parent-a", "cairn://p/p/2/1/child", "two").await;
    insert_notice_for_test(&db, "parent-b", "cairn://p/p/3/1/child", "three").await;

    let claimed = claim_pending_side_channel_for_job_async(&db, "parent-a")
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);
    assert!(claimed.iter().all(|notice| notice.delivered_at.is_some()));
    let ids: std::collections::HashSet<&str> =
        claimed.iter().map(|notice| notice.id.as_str()).collect();
    assert!(ids.contains(first.id.as_str()));
    assert!(ids.contains(second.id.as_str()));

    let again = claim_pending_side_channel_for_job_async(&db, "parent-a")
        .await
        .unwrap();
    assert!(again.is_empty());

    let other = claim_pending_side_channel_for_job_async(&db, "parent-b")
        .await
        .unwrap();
    assert_eq!(other.len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn peek_and_claim_agree_across_a_mixed_age_fixture() {
    let db = migrated_db().await;
    let now = chrono::Utc::now().timestamp();
    let stale = insert_notice_at_for_test(
        &db,
        "parent-a",
        "cairn://p/p/1/1/stale",
        "stale",
        now - 24 * 60 * 60 - 1,
    )
    .await;
    insert_notice_at_for_test(&db, "parent-a", "cairn://p/p/1/1/older", "older", now - 60).await;
    insert_notice_at_for_test(&db, "parent-a", "cairn://p/p/1/1/newer", "newer", now - 30).await;

    let peeked = peek_pending_side_channel_for_job_async(&db, "parent-a")
        .await
        .unwrap();
    let claimed = claim_pending_side_channel_for_job_async(&db, "parent-a")
        .await
        .unwrap();
    assert_eq!(
        peeked.iter().map(|notice| &notice.id).collect::<Vec<_>>(),
        claimed.iter().map(|notice| &notice.id).collect::<Vec<_>>()
    );
    assert_eq!(peeked.len(), 2);
    assert_eq!(delivered_at_for_test(&db, &stale.id).await, None);
}
