//! Moved from cairn-core `routes/worker_posts_tests.rs`.

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::PostComment;
use cairn_core::routes::worker::fixture::*;
use cairn_core::routes::worker::posts_testing::*;
use cairn_core::routes::worker::*;

fn comment_uri(comment: &PostComment) -> String {
    format!("cairn://posts/{}/comments/{}", comment.post_id, comment.id)
}

async fn read(orch: &Orchestrator, uri: &str) -> String {
    let request = cairn_core::internal::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    cairn_resources::testing::read_cairn_resource(orch, &request, uri).await
}

/// Acceptance 2. Only structural references are mentions, and a qualified
/// thread name reaches the session the thread holds when the row is indexed.
#[tokio::test]
async fn bare_names_wake_no_one_and_a_qualified_thread_reaches_its_current_session() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;

    let prose = post(
        &orch,
        Some("p"),
        "Prose",
        "the ui thread should read src/lib, and cairn:// is a scheme",
        human(),
        None,
    )
    .await;
    let qualified = post(
        &orch,
        Some("p"),
        "Qualified",
        "cairn/ui should see this",
        human(),
        None,
    )
    .await;
    // The thread rotates to a new session after the mint, before delivery.
    db.execute_batch(
        "UPDATE jobs SET status = 'complete' WHERE id = 'watcher';
         INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher-b','t','p','running','thread',5,5);
         INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher-b-run','watcher-b','running',5,5);",
    )
    .await
    .unwrap();
    drain_fact_log(&orch).await;

    assert_eq!(
        fields(&row_of(&db, &post_uri(&prose)).await)["mentions"],
        serde_json::json!([])
    );
    assert_eq!(
        woke(&db, &post_uri(&prose)).await,
        vec![job("reader", None)]
    );
    assert_eq!(
        fields(&row_of(&db, &post_uri(&qualified)).await)["mentions"],
        serde_json::json!(["cairn://p/cairn/ui"])
    );
    assert_eq!(
        woke(&db, &post_uri(&qualified)).await,
        vec![job("reader", None), job("watcher-b", Some("mentions"))]
    );
    assert_eq!(events_received(&db, "watcher-b-run").await.len(), 1);
    assert!(events_received(&db, "watcher-run").await.is_empty());
}

/// Acceptance 4. A comment addresses its post's author and whoever it names,
/// never the Posts watchers; and a `mentions` trigger hears another thread's
/// post citing the post, in the same vocabulary.
#[tokio::test]
async fn a_comment_reaches_the_author_and_its_mentions_and_triggers_hear_citations() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    let design = post(
        &orch,
        Some("p"),
        "Design",
        "a proposal",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    let other = post(
        &orch,
        Some("p"),
        "Other",
        "elsewhere",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    let design_uri = post_uri(&design);
    standing_triggers(
        &db,
        "watcher2",
        &serde_json::json!([
            {"fact": "post_commented", "postUri": design_uri},
            {"fact": "post_created", "mentions": design_uri}
        ])
        .to_string(),
    )
    .await;
    // The citing thread holds the same citation trigger: its own post must
    // not wake it (the row's actor is its author).
    standing_triggers(
        &db,
        "watcher",
        &serde_json::json!([{"fact": "post_created", "mentions": design_uri}]).to_string(),
    )
    .await;
    drain_fact_log(&orch).await;

    let on_design = comment(&orch, &design, "cc cairn://p/cairn/ui", human(), None).await;
    let on_other = comment(&orch, &other, "unrelated", human(), None).await;
    let ui = agent("cairn://p/cairn/ui");
    let citing = post(
        &orch,
        Some("p"),
        "Citing",
        &format!("see {design_uri}"),
        ui.clone(),
        Some("watcher"),
    )
    .await;
    let uncited = post(
        &orch,
        Some("p"),
        "Uncited",
        "nothing cited",
        ui,
        Some("watcher"),
    )
    .await;
    drain_fact_log(&orch).await;

    let row = row_of(&db, &comment_uri(&on_design)).await;
    let stored = fields(&row);
    assert_eq!(stored["postAuthor"], WRITER_HOME);
    assert_eq!(stored["postUri"], design_uri.as_str());
    assert_eq!(
        stored["mentions"],
        serde_json::json!(["cairn://p/cairn/ui"])
    );
    assert_eq!(
        woke(&db, &comment_uri(&on_design)).await,
        vec![
            job("watcher", Some("mentions")),
            job("watcher2", None),
            job("writer", Some("postAuthor")),
        ],
        "the author, the mention, and the trigger; never the Posts watcher"
    );
    assert_eq!(
        woke(&db, &comment_uri(&on_other)).await,
        vec![job("writer", Some("postAuthor"))]
    );
    assert_eq!(
        woke(&db, &post_uri(&citing)).await,
        vec![job("reader", None), job("watcher2", None)],
        "another thread's citation of the post matches the same mentions clause; the author's own does not wake it"
    );
    assert_eq!(
        woke(&db, &post_uri(&uncited)).await,
        vec![job("reader", None)]
    );

    // The events view explains a mention wake as the row's own address.
    let explained = read(
        &orch,
        &format!(
            "cairn://p/cairn/events/{}?explain=cairn://p/cairn/ui",
            row.id
        ),
    )
    .await;
    assert!(
        explained.contains("- addressed via mentions:"),
        "{explained}"
    );
    assert!(
        !explained.contains("has no standing trigger"),
        "{explained}"
    );
    let member = read(&orch, &format!("cairn://p/cairn/events/{}", row.id)).await;
    assert!(member.contains("- post_comments.id: "), "{member}");
    assert!(member.contains("addressed via postAuthor"), "{member}");
}

/// Acceptance 7. The home feed reads `posts` and its own cursor, so posts
/// written through the log path read, re-lead, and acknowledge exactly as
/// before.
#[tokio::test]
async fn the_home_feed_reads_and_acknowledges_posts_written_through_the_log() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    let mut ids = Vec::new();
    for title in ["one", "two", "three"] {
        ids.push(post(&orch, None, title, title, human(), None).await.id);
    }
    drain_fact_log(&orch).await;

    let home =
        cairn_resources::testing::feed::resolve_feed_home(&db, &db, "cairn", 0, 0, "ui", None)
            .await
            .unwrap();
    let first = db.issue_feed_page(&home, Some(2)).await.unwrap();
    let shown = |page: &cairn_core::internal::storage::FeedPage| {
        page.posts.iter().map(|p| p.id).collect::<Vec<_>>()
    };
    assert_eq!(shown(&first), ids[..2]);
    assert_eq!(first.remaining_unread, 1);
    let again = db.issue_feed_page(&home, Some(2)).await.unwrap();
    assert_eq!(
        shown(&again),
        ids[..2],
        "an unacknowledged page leads again"
    );
    assert_ne!(again.token, first.token);
    assert_eq!(
        db.acknowledge_feed(&home, again.token.as_deref().unwrap())
            .await
            .unwrap(),
        cairn_core::internal::storage::FeedAck::Advanced {
            from: 0,
            to: ids[1]
        }
    );
    assert_eq!(
        shown(&db.issue_feed_page(&home, Some(2)).await.unwrap()),
        ids[2..]
    );
}

/// A comment has a canonical address of its own, which reads under its post.
#[tokio::test]
async fn a_comment_reads_at_its_own_uri_under_its_post() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    let written = post(&orch, None, "Design", "a proposal", human(), None).await;
    let reply = comment(&orch, &written, "a considered reply", human(), None).await;
    let rendered = read(&orch, &comment_uri(&reply)).await;
    assert!(
        rendered.starts_with(&format!("# On [Design]({})", post_uri(&written))),
        "{rendered}"
    );
    assert!(rendered.contains("a considered reply"), "{rendered}");
    let missing = read(&orch, &format!("cairn://posts/{}/comments/999", written.id)).await;
    assert!(missing.starts_with("Comment 999 not found"), "{missing}");
}
