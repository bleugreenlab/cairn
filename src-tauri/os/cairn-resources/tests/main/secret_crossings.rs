//! The secret_crossings tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/secret_crossings.rs`.

use crate::secret_crossings_fixtures::*;
use cairn_mcp::dispatch::dispatch_tool;

/// The control for the rejection tests above.
///
/// Without this, `!target.exists()` would pass for the boring reason that this
/// fixture's writes never reach the filesystem at all, and the rejection tests
/// would prove nothing. Here the *same* payload shape, differing only in that it
/// carries no registered value, reaches the write handler and gets its change
/// report back — so the gate, not the fixture, is what stopped the other calls.
#[tokio::test(flavor = "current_thread")]
async fn credential_shaped_content_that_is_not_registered_reaches_the_handler() {
    const SECRET: &str = "unrelated-Bn9Fj3Xq7Mc5Ht";
    let _guard = register("crossing-control", SECRET);
    let (_temp, orch) = fixture().await;
    // A write resolves its run's job and home before it applies anything, so
    // this run needs a real one: a job with no branch of its own, whose
    // commit posture refuses below.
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
    // Every structural heuristic fires on this, and none of them may block a
    // legitimate authored write.
    let content = "api_key: ${LINEAR_KEY}\nAuthorization: Bearer abcdefghijklmnop\n";
    let request = write_request(&format!("file:{}", target.display()), content);

    let output = dispatch_tool(&orch, &request).await.into_inner();
    assert!(
        !output.content.contains("was refused"),
        "structural shapes must never reject an authored write: {}",
        output.content
    );
    // The handler derives the commit message the write omitted, then stops at
    // its commit-posture check because the run's job has no branch of its
    // own. Reaching that check is the point: it runs after the secret gate, so
    // the gate let the content through. Whether authored content survives the
    // final-response guard unredacted is covered directly by
    // `security::sanitize::tests::exact_mode_leaves_ordinary_content_alone`.
    assert!(
        output.content.contains("Refusing to commit"),
        "the write handler must have run as far as its commit posture: {}",
        output.content
    );
    assert!(output.content.contains(&target.display().to_string()));
}

/// Tests that ran in cairn-core's integration binary until the callback
/// handlers they reach moved to cairn-mcp.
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
        // The write handler always answers with a change report, successful or not.
        // Its absence is the evidence that no handler ran at all — which is what
        // "before any side effect" means, and is stronger than checking one file.
        assert!(
            !output.content.contains("\"applied\""),
            "the handler must never run, so no change report may exist: {}",
            output.content
        );
        // The refusal must not become an oracle for probing the registry.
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

        // The file predates the registration and was authored outside the model, so
        // it is left alone on disk; only what the model *observes* is sanitized.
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
