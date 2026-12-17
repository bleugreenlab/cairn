use crate::secret_crossings_fixtures::*;
use cairn_mcp::dispatch::dispatch_tool;

#[tokio::test(flavor = "current_thread")]
async fn credential_shaped_content_that_is_not_registered_reaches_the_handler() {
    const SECRET: &str = "unrelated-Bn9Fj3Xq7Mc5Ht";
    let _guard = register("crossing-control", SECRET);
    let (_temp, orch) = fixture().await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','default','P','PRJ','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',1,'I','active',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, created_at, updated_at) VALUES ('j','e','i','p','running','builder',1,1);
             UPDATE runs SET job_id = 'j', issue_id = 'i' WHERE id = 'run-1';",
        )
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("config.yaml");
    let content = "api_key: ${LINEAR_KEY}\nAuthorization: Bearer abcdefghijklmnop\n";
    let request = write_request(&format!("file:{}", target.display()), content);

    let output = dispatch_tool(&orch, &request).await.into_inner();
    assert!(
        !output.content.contains("was refused"),
        "structural shapes must never reject an authored write: {}",
        output.content
    );
    assert!(
        output.content.contains("Refusing to commit"),
        "the write handler must have run as far as its commit posture: {}",
        output.content
    );
    assert!(output.content.contains(&target.display().to_string()));
}

mod callback_surface {
    use crate::secret_crossings_fixtures::*;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_mcp::dispatch::dispatch_tool;

    fn read_request(path: &str) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: Some("run-1".to_string()),
            tool: "read".to_string(),
            payload: serde_json::json!({ "path": path }),
            tool_use_id: None,
            origin: None,
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_model_write_carrying_a_registered_secret_is_refused_before_any_side_effect() {
        const SECRET: &str = "inbound-JqR7t2Vm9Xa4Zc";
        let _guard = register("crossing-inbound", SECRET);
        let (_temp, orch) = fixture().await;

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("leak.txt");
        let request = write_request(
            &format!("file:{}", target.display()),
            &format!("export TOKEN={SECRET}\n"),
        );

        let output = dispatch_tool(&orch, &request).await.into_inner();

        assert!(
            output.content.contains("was refused"),
            "expected a refusal, got: {}",
            output.content
        );
        assert!(
            !output.content.contains("\"applied\""),
            "the handler must never run, so no change report may exist: {}",
            output.content
        );
        assert!(
            !output.content.contains(SECRET),
            "the refusal must not echo the value"
        );
        assert!(
            !output.content.contains("crossing-inbound"),
            "the refusal must not name which secret matched"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reading_a_file_that_contains_a_registered_secret_returns_it_redacted() {
        const SECRET: &str = "onread-Cv4Gm8Pk2Zx6Ly";
        let _guard = register("crossing-read", SECRET);
        let (_temp, orch) = fixture().await;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("existing.env");
        let on_disk = format!("TOKEN={SECRET}\nSHA=f7d6a7a84a958f847a91f491cdb9908192b9a338\n");
        std::fs::write(&path, &on_disk).unwrap();

        let output = dispatch_tool(&orch, &read_request(&format!("file:{}", path.display())))
            .await
            .into_inner();

        assert!(
            !output.content.contains(SECRET),
            "the model must not observe the plaintext: {}",
            output.content
        );
        assert!(
            output.content.contains("[REDACTED]"),
            "the redaction must be visible, not silent: {}",
            output.content
        );
        assert!(
            output
                .content
                .contains("f7d6a7a84a958f847a91f491cdb9908192b9a338"),
            "an unrelated content hash must survive untouched: {}",
            output.content
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            on_disk,
            "reading must never rewrite the file on disk"
        );
    }
}
