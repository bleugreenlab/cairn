use cairn_ingress::github::relay::{process_event, ProcessEventOutcome};
use serde_json::{json, Value};

fn comment(author: &str, author_type: &str, body: &str) -> Value {
    json!({
        "action": "created",
        "repository": {"full_name": "cairn/cairn"},
        "issue": {"number": 42, "pull_request": {"url": "https://api.github.test/pulls/42"}},
        "comment": {"id": 99, "body": body, "html_url": "https://github.test/cairn/cairn/pull/42#issuecomment-99", "user": {"login": author, "type": author_type}}
    })
}

#[tokio::test]
async fn a_replayed_mapped_mention_mints_one_fact_and_one_wake() {
    use cairn_core_base::services::testing::{MockGitClient, TestServicesBuilder};
    let temp = tempfile::tempdir().unwrap();
    let mut git = MockGitClient::new();
    git.expect_remote_get_url()
        .returning(|_| Ok("git@github.com:cairn/cairn.git".into()));
    let (orch, db) = cairn_core::routes::fixture::orchestrator_with(
        temp.path(),
        &[],
        TestServicesBuilder::new().with_git(git),
    )
    .await;
    cairn_core::routes::fixture::standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"github_comment"}]"#,
    )
    .await;
    let payload = comment("alice", "User", "@cairn-app please investigate");
    for _ in 0..2 {
        assert_eq!(
            process_event(
                &orch,
                101,
                "issue_comment",
                &payload,
                "cairn-app",
                cairn_core::routes::installation_machine_origin(&orch).unwrap()
            )
            .await
            .unwrap(),
            ProcessEventOutcome::Routed
        );
        cairn_routes::drain_fact_log(&orch).await;
    }
    for sql in [
            "SELECT COUNT(*) FROM fact_log WHERE source = 'github_comment'",
            "SELECT COUNT(*) FROM fact_log_wakes WHERE job_id = 'watcher'",
            "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'watcher-run') AND content LIKE '[Event]%'",
        ] {
            assert_eq!(db.query_opt_i64(sql, ()).await.unwrap(), Some(1), "{sql}");
        }
}
