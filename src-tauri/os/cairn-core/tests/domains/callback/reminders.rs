mod tests {
    use cairn_core::internal::callback::reminders::terminal_identity_and_slug;
    use cairn_core::internal::callback::reminders::testing::{
        self, augment_with_poll_nudge, terminal_read_request,
    };
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::Orchestrator;

    async fn orch_with_tracked_turn(run_id: &str, turn_id: &str) -> Orchestrator {
        let orch = testing::orch_with_tracked_turn(run_id, turn_id).await;
        crate::common::unit_test_defaults(&orch);
        orch
    }

    #[test]
    fn terminal_identity_and_slug_handles_home_relative_and_canonical() {
        assert_eq!(
            terminal_identity_and_slug("cairn:~/terminal/dev?new=true"),
            Some(("cairn:~/terminal/dev".to_string(), "dev".to_string()))
        );
        assert_eq!(
            terminal_identity_and_slug("cairn://p/cairn/1/1/builder/terminal/build"),
            Some((
                "cairn://p/cairn/1/1/builder/terminal/build".to_string(),
                "build".to_string()
            ))
        );
        assert_eq!(terminal_identity_and_slug("cairn:~/terminal/a/b"), None);
        assert_eq!(terminal_identity_and_slug("cairn:~/todos"), None);
    }

    async fn nudge_for(orch: &Orchestrator, request: &McpCallbackRequest) -> Vec<String> {
        let mut reminders = Vec::new();
        augment_with_poll_nudge(orch, request, &mut reminders).await;
        reminders
    }

    #[tokio::test]
    async fn a_code_callers_terminal_reads_neither_nudge_nor_count() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let model = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        let mut code = model.clone();
        code.payload
            .as_object_mut()
            .unwrap()
            .remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);

        for _ in 0..3 {
            assert!(nudge_for(&orch, &code).await.is_empty());
        }
        assert!(nudge_for(&orch, &model).await.is_empty(), "model read 1");
        assert!(nudge_for(&orch, &model).await.is_empty(), "model read 2");
        assert_eq!(nudge_for(&orch, &model).await.len(), 1, "model read 3");
    }

    #[tokio::test]
    async fn no_terminal_nudge_for_non_terminal_reads() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request(
            "run-1",
            serde_json::json!(["file:src/lib.rs", "cairn://p/cairn/1"]),
        );
        for _ in 0..5 {
            assert!(nudge_for(&orch, &req).await.is_empty());
        }
    }

    #[tokio::test]
    async fn terminal_poll_nudge_for_a_project_terminal_suggests_its_own_uri() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request(
            "run-1",
            serde_json::json!(["cairn://p/cairn/terminal/dev?new=true"]),
        );
        nudge_for(&orch, &req).await;
        nudge_for(&orch, &req).await;
        let fired = nudge_for(&orch, &req).await;
        assert_eq!(fired.len(), 1, "read 3 should nudge");
        assert!(
            fired[0].contains("ref:\"cairn://p/cairn/terminal/dev\""),
            "{}",
            fired[0]
        );
        assert!(
            !fired[0].contains("cairn:~/terminal/dev"),
            "a node-relative ref would name a different terminal: {}",
            fired[0]
        );
    }

    #[tokio::test]
    async fn terminal_poll_nudge_refires_on_every_third_read() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        let mut fired = Vec::new();
        for _ in 1..=6 {
            fired.push(!nudge_for(&orch, &req).await.is_empty());
        }
        assert_eq!(fired, vec![false, false, true, false, false, true]);
    }

    #[tokio::test]
    async fn active_subscription_suppresses_terminal_poll_nudge() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','running','s',1,1);
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-1','p','i','j','running',1,1);",
            )
            .await
            .unwrap();
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some("cairn://p/p/1/1/builder/terminal/dev"),
            Some(&["terminal_exit".to_string()]),
            "agent",
        )
        .await
        .unwrap();

        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        for _ in 0..3 {
            assert!(
                nudge_for(&orch, &req).await.is_empty(),
                "an active wake on the terminal should suppress the nudge"
            );
        }
    }

    #[tokio::test]
    async fn underscore_slug_does_not_cross_match_via_like_wildcard() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','running','s',1,1);
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-1','p','i','j','running',1,1);",
            )
            .await
            .unwrap();
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some("cairn://p/p/1/1/builder/terminal/axb"),
            Some(&["terminal_exit".to_string()]),
            "agent",
        )
        .await
        .unwrap();

        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/a_b"]));
        assert!(nudge_for(&orch, &req).await.is_empty(), "read 1");
        assert!(nudge_for(&orch, &req).await.is_empty(), "read 2");
        assert_eq!(
            nudge_for(&orch, &req).await.len(),
            1,
            "an unrelated same-shape slug must not suppress via a LIKE wildcard"
        );
    }
}
