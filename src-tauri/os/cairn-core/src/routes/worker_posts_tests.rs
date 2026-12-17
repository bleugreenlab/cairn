#![cfg_attr(not(test), allow(unused_imports, dead_code))]
pub use super::fixture::*;
pub use super::posts_testing::*;
use super::*;
use crate::models::CreatePost;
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
    crate::orchestrator::wakes::mute(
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
    crate::orchestrator::wakes::subscribe(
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
/// Acceptance 1. One row, one wake per watcher of the cited issue, once even
/// for a watcher that also watches Posts, and never the author's own home.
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
/// `addressed` is true exactly when a post names someone: a home (thread,
/// node, or qualified `project/thread`), a camp it cites, or the camp it is
/// posted to. A post that cites only an issue or another post named no one.
#[tokio::test]
async fn addressed_is_true_exactly_when_a_post_names_a_home_or_a_camp() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    db.ensure_base_camp("p", 1).await.unwrap();
    let cases = [
        ("Nothing named here.", false),
        ("See cairn://posts/1 for context.", false),
        ("Please look at cairn://p/cairn/42 before Friday.", false),
        ("For cairn://p/cairn/ui to decide.", true),
        ("For cairn://p/cairn/42/1/builder to decide.", true),
        ("Ask cairn/other about it.", true),
        ("For cairn://p/cairn/camps/base to hear.", true),
    ];
    for (content, addressed) in cases {
        let written = post(&orch, Some("p"), "Case", content, human(), None).await;
        assert_eq!(
            fields(&row_of(&db, &post_uri(&written)).await)["addressed"],
            serde_json::json!(addressed),
            "{content}"
        );
    }

    let camp_id = db
        .query_opt_text("SELECT id FROM camps WHERE slug = 'base'", ())
        .await
        .unwrap()
        .expect("base camp");
    let (author, appearance) = human();
    let camp_post = orch
        .db
        .local
        .create_post(CreatePost {
            project_id: Some("p".into()),
            camp_id: Some(camp_id),
            title: Some("To the camp".into()),
            content: "Nothing named in the text.".into(),
            author,
            appearance,
        })
        .await
        .unwrap();
    crate::orchestrator::wakes::mint_post_created(&orch, &camp_post, None)
        .await
        .unwrap()
        .expect("a camp post mints a row");
    let row = fields(&row_of(&db, &post_uri(&camp_post)).await);
    assert_eq!(row["camp"], "cairn://p/cairn/camps/base");
    assert_eq!(
        row["addressed"],
        serde_json::json!(true),
        "a camp post is addressed"
    );
}
/// Acceptance 3, as the worker's rule over post rows: a project post reaches no
/// home outside its project by mention or by watch; a workspace post reaches
/// both.
#[tokio::test]
async fn a_project_post_stays_in_its_project_and_a_workspace_post_reaches_all() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    watch_posts(&db, "reader").await;
    watch_posts(&db, "outsider").await;

    let text = "For cairn://p/other/ui as well.";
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
/// Acceptance 5. The wake hands over the writing; the row holds only the
/// registry's stored fields, no body.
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
    // The author's words travel attributed and quoted, never as the
    // deliverer's instruction.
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
/// Acceptance 6. The posts domain mints; it never writes attention itself.
#[test]
fn the_posts_domain_mints_and_never_pushes() {
    let source = include_str!("../orchestrator/wakes/posts.rs");
    for forbidden in ["attention_push", "push_with_fingerprint"] {
        assert!(
            !source.contains(forbidden),
            "orchestrator/wakes/posts.rs must not write attention ({forbidden})"
        );
    }
}
/// A muted Posts watch is still told, quietly: the wake rides along with the
/// next run instead of rousing it.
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
/// A mention wakes a home whose Posts watch is muted, alone or when it lands
/// in a wake the muted watch already opened: the more specific reason claims
/// the recipient.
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
        "cairn://p/cairn/feed, look",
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
        "cairn://p/cairn/feed again",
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
/// Two comments before a drain are one wake to the author, carrying the newer.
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
/// A post past the log's list bound still addresses its last reference, and a
/// trigger still matches on that last reference: reference sets are stored
/// whole.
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
        r#"[{"fact":"post_created","mentions":"cairn://p/cairn/ui"}]"#,
    )
    .await;
    drain_fact_log(&orch).await;

    let mentions = fields(&row_of(&db, &post_uri(&long)).await)["mentions"].clone();
    assert_eq!(mentions.as_array().unwrap().len(), 71);
    assert_eq!(mentions[70], "cairn://p/cairn/ui");
    assert_eq!(
        woke(&db, &post_uri(&long)).await,
        vec![job("watcher", Some("mentions")), job("watcher2", None)]
    );
}
/// An explicit or migrated Posts watch is exactly the scope a
/// `{fact: post_created}` standing trigger derives. Rebuilding the trigger
/// defers to the row the node holds, its mute included, instead of colliding
/// with it; and a mute on a derived trigger survives the rebuild that
/// re-derives it.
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
    crate::orchestrator::wakes::mute(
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
/// The author's home is excluded as it resolves when the row is indexed: a
/// thread that posts naming itself and then rotates sessions is not handed its
/// own writing on the new session, by mention or by watch.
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
        agent("cairn://p/cairn/ui"),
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
        "cairn://p/cairn/ui"
    );
    assert_eq!(woke(&db, &post_uri(&own)).await, vec![job("reader", None)]);
    assert!(events_received(&db, "watcher-b-run").await.is_empty());
}
/// A post that names base camp reaches every open thread passively, and a
/// thread it also names directly is woken: base camp's passive line never
/// lowers what a direct mention gives it.
#[tokio::test]
async fn a_post_naming_base_camp_reaches_every_thread_passively_and_a_mention_outranks_it() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    homes(&db).await;
    // `other` (watcher2), `ui` (watcher) and `feed` (reader) are base camp's.
    db.ensure_base_camp("p", 1).await.unwrap();

    post(
        &orch,
        Some("p"),
        "Rebuild interface",
        "For cairn://p/cairn/camps/base, and cairn://p/cairn/ui specifically.",
        agent(WRITER_HOME),
        Some("writer"),
    )
    .await;
    drain_fact_log(&orch).await;

    let mut clauses = db
        .query_all(
            "SELECT job_id, clause_ref FROM fact_log_wakes WHERE source = 'post_created'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    clauses.sort();
    assert_eq!(
        clauses,
        vec![
            (
                "reader".to_string(),
                "camp-passive:post_created.mentions".to_string()
            ),
            (
                "watcher".to_string(),
                "addressed:post_created.mentions".to_string()
            ),
            (
                "watcher2".to_string(),
                "camp-passive:post_created.mentions".to_string()
            ),
        ],
        "one wake per thread, at the highest level any route reached it"
    );
    assert!(
        !clauses
            .iter()
            .any(|(job, _)| job == "outsider" || job == "writer"),
        "another project's thread and the writer itself are never reached"
    );

    // A base camp member reads the camp's line, from the camp, with the
    // author's words quoted beneath it; the mentioned thread, reached louder
    // by its mention, reads an event.
    let (sender, told) = db
        .query_opt(
            "SELECT sender_name, content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'reader-run') ORDER BY rowid DESC LIMIT 1",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .expect("the base camp member was told");
    assert_eq!(sender, "cairn://p/cairn/camps/base");
    assert!(
        told.starts_with("From camp base: Rebuild interface \u{2014} "),
        "{told}"
    );
    assert!(
        told.contains("> For cairn://p/cairn/camps/base, and cairn://p/cairn/ui specifically."),
        "{told}"
    );
    let mentioned = events_received(&db, "watcher-run").await;
    assert!(
        mentioned
            .iter()
            .any(|line| line.starts_with("[Event] Rebuild interface (post_created): ")),
        "{mentioned:?}"
    );
}
