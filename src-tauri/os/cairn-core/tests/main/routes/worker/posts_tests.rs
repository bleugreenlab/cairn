use cairn_core::routes::worker::{drain_fact_log, posts_testing::*};
use cairn_core::routes::FactRegistry;
use cairn_core_base::storage::{LocalDb, RowExt};
async fn delivered(db: &LocalDb, job: &str) -> Vec<(String, i64)> {
    db.query_all(
        "SELECT COALESCE(delivered_action, 'pending'), count FROM fact_log_wakes WHERE job_id = ?1 ORDER BY id",
        (job.to_string(),),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
    .unwrap()
}
async fn push_wakes(db: &LocalDb, job: &str) -> Vec<String> {
    db.query_all(
        "SELECT wake FROM attention_pushes WHERE recipient = ?1 ORDER BY rowid",
        (job.to_string(),),
        |row| row.text(0),
    )
    .await
    .unwrap()
}
async fn mute_posts(db: &LocalDb, job: &str) {
    cairn_core::internal::orchestrator::wakes::mute(
        db,
        job,
        "fact",
        Some(FEED),
        Some(&["post_created".to_string()]),
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
}
async fn watch_issue(db: &LocalDb, job: &str) {
    cairn_core::internal::orchestrator::wakes::subscribe(
        db,
        job,
        "issue",
        Some("cairn://p/cairn/42"),
        None,
        "agent",
    )
    .await
    .unwrap();
}
#[tokio::test]
async fn a_post_citing_an_issue_wakes_each_watcher_once_and_never_its_author() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    for watcher in ["watcher", "watcher2", "writer"] {
        watch_issue(&db, watcher).await;
    }
    watch_posts(&db, "watcher2").await;
    watch_posts(&db, "writer").await;

    let written = post(
        &orch,
        Some("p"),
        "Status",
        "Please look at cairn://p/cairn/42 before Friday.",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    drain_fact_log(&orch).await;

    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM fact_log WHERE source = 'post_created'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
    let row = row_of(&db, &post_uri(&written)).await;
    assert_eq!(
        fields(&row)["mentions"],
        serde_json::json!(["cairn://p/cairn/42"])
    );
    assert_eq!(
        woke(&db, &post_uri(&written)).await,
        vec![
            job("watcher", Some("mentions")),
            job("watcher2", Some("mentions"))
        ],
        "a watcher that also watches Posts is woken once, and the author never"
    );
    assert_eq!(events_received(&db, "watcher-run").await.len(), 1);
    assert_eq!(events_received(&db, "watcher2-run").await.len(), 1);
    assert!(events_received(&db, "writer-run").await.is_empty());
}
#[tokio::test]
async fn addressed_is_true_exactly_when_a_post_names_a_home() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    let cases = [
        ("Nothing named here.", false),
        ("See cairn://posts/1 for context.", false),
        ("Please look at cairn://p/cairn/42 before Friday.", false),
        ("For cairn://p/cairn/t/ui to decide.", true),
        ("For cairn://p/cairn/42/1/builder to decide.", true),
        ("Ask cairn/other about it.", true),
        ("For cairn://p/cairn/all to hear.", false),
    ];
    for (content, addressed) in cases {
        let written = post(&orch, Some("p"), "Case", content, human(), None).await;
        assert_eq!(
            fields(&row_of(&db, &post_uri(&written)).await)["addressed"],
            serde_json::json!(addressed),
            "{content}"
        );
    }
}
#[tokio::test]
async fn a_project_post_stays_in_its_project_and_a_workspace_post_reaches_all() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    watch_posts(&db, "outsider").await;

    let text = "For cairn://p/other/t/ui as well.";
    let scoped = post(&orch, Some("p"), "Scoped", text, human(), None).await;
    let workspace = post(&orch, None, "Workspace", text, human(), None).await;
    drain_fact_log(&orch).await;

    assert_eq!(
        woke(&db, &post_uri(&scoped)).await,
        vec![job("reader", None)],
        "neither the mention nor the watch carries a cairn post into other"
    );
    assert_eq!(
        woke(&db, &post_uri(&workspace)).await,
        vec![job("outsider", Some("mentions")), job("reader", None)]
    );
}
#[tokio::test]
async fn the_wake_carries_the_writing_and_the_row_holds_no_body() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    let written = post(
        &orch,
        Some("p"),
        "Wake legibility",
        "Test post to see if the wake works",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    drain_fact_log(&orch).await;
    comment(&orch, &written, "A reply worth reading", human(), None).await;
    drain_fact_log(&orch).await;

    let row = row_of(&db, &post_uri(&written)).await;
    let stored = fields(&row);
    let registry = FactRegistry::default();
    let spec = registry.source("post_created").unwrap();
    assert!(stored
        .keys()
        .all(|key| spec.fields.get(key.as_str()).is_some_and(|f| f.stored)));
    assert_eq!(
        stored.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "addressed",
            "author",
            "authorIssue",
            "hasOwningThread",
            "mentions",
            "postUri",
            "project",
            "scope",
            "title"
        ]
    );
    assert_eq!(stored["author"], WRITER_HOME);
    assert_eq!(stored["scope"], "cairn");
    assert!(
        !row.fields_json.contains("Test post to see"),
        "{}",
        row.fields_json
    );
    assert_eq!(row.record_ref, post_uri(&written));
    assert_eq!(row.record_id, Some(written.id.to_string()));

    let received = events_received(&db, "reader-run").await;
    assert_eq!(received.len(), 1, "{received:?}");
    assert!(
        received[0].starts_with(&format!(
            "[Event] Wake legibility (post_created): cairn://p/cairn/events/{}",
            row.id
        )),
        "{}",
        received[0]
    );
    assert!(
        received[0].contains(&format!("[Wake legibility]({})", post_uri(&written))),
        "{}",
        received[0]
    );
    assert!(
        received[0].contains("wrote (quoted as written;")
            && received[0].contains("> Test post to see if the wake works"),
        "{}",
        received[0]
    );
    assert!(!received[0].contains("follow-up"), "{}", received[0]);

    let replies = events_received(&db, "writer-run").await;
    assert_eq!(replies.len(), 1, "{replies:?}");
    assert!(
        replies[0].contains(&format!("On [Wake legibility]({}):", post_uri(&written))),
        "{}",
        replies[0]
    );
    assert!(
        replies[0].contains("> A reply worth reading"),
        "{}",
        replies[0]
    );
}
#[test]
fn the_posts_domain_mints_and_never_pushes() {
    let source = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/orchestrator/wakes/posts.rs"
    ));
    for forbidden in ["attention_push", "push_with_fingerprint"] {
        assert!(
            !source.contains(forbidden),
            "orchestrator/wakes/posts.rs must not write attention ({forbidden})"
        );
    }
}
#[tokio::test]
async fn a_muted_posts_watch_rides_along() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    mute_posts(&db, "reader").await;
    post(
        &orch,
        Some("p"),
        "Quiet",
        "for whoever is listening",
        human(),
        None,
    )
    .await;
    drain_fact_log(&orch).await;

    assert_eq!(
        delivered(&db, "reader").await,
        vec![("suppressed".to_string(), 1)]
    );
    assert_eq!(events_received(&db, "reader-run").await.len(), 1);
    assert_eq!(push_wakes(&db, "reader").await, vec!["passive"]);
}
#[tokio::test]
async fn a_mention_wakes_a_home_whose_posts_watch_is_muted() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    mute_posts(&db, "reader").await;

    post(
        &orch,
        Some("p"),
        "Direct",
        "cairn://p/cairn/t/feed, look",
        human(),
        None,
    )
    .await;
    drain_fact_log(&orch).await;
    assert_eq!(
        delivered(&db, "reader").await,
        vec![("delivered".to_string(), 1)]
    );

    post(
        &orch,
        Some("p"),
        "Ambient",
        "nothing for anyone",
        human(),
        None,
    )
    .await;
    post(
        &orch,
        Some("p"),
        "Named",
        "cairn://p/cairn/t/feed again",
        human(),
        None,
    )
    .await;
    drain_fact_log(&orch).await;
    assert_eq!(
        delivered(&db, "reader").await,
        vec![("delivered".to_string(), 1), ("delivered".to_string(), 2)],
        "the mention folded into the muted watch's wake still wakes"
    );
    assert_eq!(push_wakes(&db, "reader").await, vec!["wake", "wake"]);
}
#[tokio::test]
async fn two_comments_in_one_window_are_one_wake_carrying_the_newer() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    let written = post(
        &orch,
        Some("p"),
        "Design",
        "a proposal",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    drain_fact_log(&orch).await;
    comment(&orch, &written, "first remark", human(), None).await;
    comment(&orch, &written, "second remark", human(), None).await;
    drain_fact_log(&orch).await;

    assert_eq!(
        delivered(&db, "writer").await,
        vec![("delivered".to_string(), 2)]
    );
    let received = events_received(&db, "writer-run").await;
    assert_eq!(received.len(), 1, "{received:?}");
    let lines: Vec<&str> = received[0].lines().collect();
    assert!(
        lines[0].starts_with("[Event] Comment on Design: first remark (post_commented): ")
            && lines[1].starts_with("[Event] Comment on Design: second remark (post_commented): "),
        "one line per comment: {}",
        received[0]
    );
    assert!(received[0].contains("> second remark"), "{}", received[0]);
    assert!(
        !received[0].contains("> first remark"),
        "only the newer comment's writing is carried: {}",
        received[0]
    );
}
#[tokio::test]
async fn a_reference_past_the_list_bound_still_addresses_and_matches() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    let citations: String = (1..=70).map(|n| format!("cairn://posts/{n} ")).collect();
    let long = post(
        &orch,
        Some("p"),
        "Many",
        &format!("{citations}and finally cairn/ui"),
        human(),
        None,
    )
    .await;
    standing_triggers(
        &db,
        "watcher2",
        r#"[{"fact":"post_created","mentions":"cairn://p/cairn/t/ui"}]"#,
    )
    .await;
    drain_fact_log(&orch).await;

    let mentions = fields(&row_of(&db, &post_uri(&long)).await)["mentions"].clone();
    assert_eq!(mentions.as_array().unwrap().len(), 71);
    assert_eq!(mentions[70], "cairn://p/cairn/t/ui");
    assert_eq!(
        woke(&db, &post_uri(&long)).await,
        vec![job("watcher", Some("mentions")), job("watcher2", None)]
    );
}
#[tokio::test]
async fn a_posts_watch_and_the_equivalent_trigger_are_one_row_whose_mute_holds() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    mute_posts(&db, "reader").await;
    let commented = r#"{"fact":"post_commented","postUri":"cairn://posts/1"}"#;
    let triggers = format!(r#"[{{"fact":"post_created"}},{commented}]"#);
    standing_triggers(&db, "reader", &triggers).await;
    cairn_core::internal::orchestrator::wakes::mute(
        &db,
        "reader",
        "fact",
        Some(commented),
        Some(&["post_commented".to_string()]),
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    standing_triggers(&db, "reader", &triggers).await;

    let rows: Vec<(String, String, String)> = db
        .query_all(
            "SELECT CASE WHEN id LIKE 'derived:thread:%' THEN 'derived' ELSE 'own' END, source_ref, state
               FROM wake_subscriptions WHERE job_id = 'reader' AND source_kind = 'fact' ORDER BY source_ref",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            ("derived".into(), commented.into(), "muted".into()),
            ("own".into(), FEED.into(), "muted".into()),
        ]
    );
    post(
        &orch,
        Some("p"),
        "Quiet",
        "for whoever listens",
        human(),
        None,
    )
    .await;
    drain_fact_log(&orch).await;
    assert_eq!(
        delivered(&db, "reader").await,
        vec![("suppressed".to_string(), 1)]
    );
}
#[tokio::test]
async fn a_rotated_author_home_is_not_woken_by_its_own_post() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    let own = post(
        &orch,
        Some("p"),
        "Note to self",
        "cairn/ui should remember this",
        agent("cairn://p/cairn/t/ui"),
        Some("watcher"),
    )
    .await;
    db.execute_batch(
        "UPDATE jobs SET status = 'complete' WHERE id = 'watcher';
         INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher-b','t','p','running','thread',5,5);
         INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher-b-run','watcher-b','running',5,5);",
    )
    .await
    .unwrap();
    watch_posts(&db, "watcher-b").await;
    drain_fact_log(&orch).await;

    assert_eq!(
        fields(&row_of(&db, &post_uri(&own)).await)["author"],
        "cairn://p/cairn/t/ui"
    );
    assert_eq!(woke(&db, &post_uri(&own)).await, vec![job("reader", None)]);
    assert!(events_received(&db, "watcher-b-run").await.is_empty());
}
#[tokio::test]
async fn a_post_naming_the_project_audience_reaches_only_whom_it_names() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;

    post(
        &orch,
        Some("p"),
        "Rebuild interface",
        "For cairn://p/cairn/all, and cairn://p/cairn/t/ui specifically.",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    drain_fact_log(&orch).await;

    let clauses = db
        .query_all(
            "SELECT job_id, clause_ref FROM fact_log_wakes WHERE source = 'post_created'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        clauses,
        vec![(
            "watcher".to_string(),
            "addressed:post_created.mentions".to_string()
        )],
        "only the mentioned thread hears the post"
    );
}
