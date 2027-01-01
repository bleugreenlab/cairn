use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::PostComment;
use cairn_core::routes::worker::fixture::*;
use cairn_core::routes::worker::posts_testing::*;
use cairn_core::routes::worker::*;
use cairn_db::storage::RowExt;

fn comment_uri(comment: &PostComment) -> String {
    format!("cairn://posts/{}/comments/{}", comment.post_id, comment.id)
}

async fn read(orch: &Orchestrator, uri: &str) -> String {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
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
        serde_json::json!(["cairn://p/cairn/t/ui"])
    );
    assert_eq!(
        woke(&db, &post_uri(&qualified)).await,
        vec![job("reader", None), job("watcher-b", Some("mentions"))]
    );
    assert_eq!(events_received(&db, "watcher-b-run").await.len(), 1);
    assert!(events_received(&db, "watcher-run").await.is_empty());
}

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
    standing_triggers(
        &db,
        "watcher",
        &serde_json::json!([{"fact": "post_created", "mentions": design_uri}]).to_string(),
    )
    .await;
    drain_fact_log(&orch).await;

    let on_design = comment(&orch, &design, "cc cairn://p/cairn/t/ui", human(), None).await;
    let on_other = comment(&orch, &other, "unrelated", human(), None).await;
    let ui = agent("cairn://p/cairn/t/ui");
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
        serde_json::json!(["cairn://p/cairn/t/ui"])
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

    let explained = read(
        &orch,
        &format!(
            "cairn://p/cairn/events/{}?explain=cairn://p/cairn/t/ui",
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
    let shown = |page: &cairn_core_base::storage::FeedPage| {
        page.posts.iter().map(|p| p.id).collect::<Vec<_>>()
    };
    assert_eq!(shown(&first), ids[..2]);
    assert_eq!(first.remaining, 1);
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
        cairn_core_base::storage::FeedAck::Advanced {
            from: 0,
            to: ids[1]
        }
    );
    assert_eq!(
        shown(&db.issue_feed_page(&home, Some(2)).await.unwrap()),
        ids[2..]
    );
}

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

#[tokio::test]
async fn a_scoped_comment_watch_delivers_once_and_obeys_its_lifecycle() {
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
    use cairn_resources::testing::mutations::dispatch_resource_change;
    use serde_json::json;

    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "change".to_string(),
        payload: json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let hidden = post(&orch, Some("q"), "Hidden", "proposal", human(), None).await;
    let watched = post(
        &orch,
        Some("p"),
        "Watched",
        "proposal",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    comment(&orch, &watched, "before the watch", human(), None).await;
    let uri = post_uri(&watched);
    let post_help = read(&orch, &format!("{uri}?affordance=full")).await;
    let watch_payload = format!(r#"subscribe:{{kind:"post",ref:"{uri}"}}"#);
    assert!(post_help.contains(&watch_payload), "{post_help}");
    let wakes_help = read(&orch, "cairn://help?kind=node-wakes").await;
    assert!(wakes_help.contains(r#"subscribe:{kind:"post",ref:"cairn://posts/1"}"#));
    let change = |key: &str, reference: &str, mode| ChangeItem {
        target: "cairn://p/cairn/t/feed/wakes".to_string(),
        mode,
        payload: Some(json!({(key): {"kind": "post", "ref": reference}})),
    };
    drain_fact_log(&orch).await;
    for preview in [true, false] {
        let mut errors = Vec::new();
        for reference in [post_uri(&hidden), "cairn://posts/99999".to_string()] {
            let item = change("subscribe", &reference, ChangeMode::Append);
            let failure = dispatch_resource_change(&orch, &request, 0, &item, preview)
                .await
                .unwrap_err();
            errors.push(failure.error);
        }
        assert_eq!(
            errors,
            [
                format!("Post {} not found.", hidden.id),
                "Post 99999 not found.".to_string(),
            ]
        );
    }
    let subscribe = change("subscribe", &uri, ChangeMode::Append);
    dispatch_resource_change(&orch, &request, 0, &subscribe, true)
        .await
        .unwrap();
    dispatch_resource_change(&orch, &request, 0, &subscribe, false)
        .await
        .unwrap();

    let other = post(&orch, None, "Other", "new post", human(), None).await;
    comment(&orch, &other, "unrelated reply", human(), None).await;
    drain_fact_log(&orch).await;
    assert!(events_received(&db, "reader-run").await.is_empty());

    let reply = comment(&orch, &watched, "matching reply", human(), None).await;
    drain_fact_log(&orch).await;
    let events = events_received(&db, "reader-run").await;
    assert_eq!(events.len(), 1);
    assert!(events[0].contains("matching reply"), "{}", events[0]);
    assert!(events[0].contains(&comment_uri(&reply)), "{}", events[0]);
    assert_eq!(events_received(&db, "writer-run").await.len(), 2);

    for (action, mode, body, count) in [
        ("mute", ChangeMode::Append, "muted reply", 2),
        ("unmute", ChangeMode::Patch, "cc cairn://p/cairn/t/feed", 3),
        ("unsubscribe", ChangeMode::Delete, "unsubscribed reply", 3),
    ] {
        let item = change(action, &uri, mode);
        dispatch_resource_change(&orch, &request, 0, &item, false)
            .await
            .unwrap();
        let reply = comment(&orch, &watched, body, human(), None).await;
        drain_fact_log(&orch).await;
        if action == "mute" {
            let action = db
                .query_opt_text(
                    "SELECT delivered_action FROM fact_log_wakes WHERE job_id = 'reader' ORDER BY id DESC LIMIT 1",
                    (),
                )
                .await
                .unwrap();
            assert_eq!(action.as_deref(), Some("suppressed"));
        }
        if action == "unmute" {
            assert_eq!(
                woke(&db, &comment_uri(&reply)).await,
                vec![
                    job("reader", Some("mentions")),
                    job("writer", Some("postAuthor"))
                ]
            );
            let measured = db
                .query_opt(
                    r#"SELECT count(DISTINCT r.id)
                         FROM delivery_receipts r, json_each(r.reasons_json) reason
                        WHERE r.state = 'delivered'
                          AND r.settled_at >= (unixepoch('now') - 604800) * 1000
                          AND reason.value ->> '$.kind' = 'trigger'
                          AND reason.value ->> '$.level' IN ('wake', 'interrupt')
                          AND EXISTS (
                              SELECT 1 FROM wake_subscriptions s
                               WHERE s.job_id = r.delivered_job_id
                                 AND s.source_kind = 'fact' AND s.state = 'active'
                                 AND s.source_ref = reason.value ->> '$.consumer'
                                 AND s.source_ref ->> '$.fact' = 'post_commented'
                                 AND s.source_ref ->> '$.postUri' IS NOT NULL
                          )"#,
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(measured, Some(2), "exclude automatic author delivery");
        }
        assert_eq!(
            events_received(&db, "reader-run").await.len(),
            count,
            "{action}"
        );
    }
}
