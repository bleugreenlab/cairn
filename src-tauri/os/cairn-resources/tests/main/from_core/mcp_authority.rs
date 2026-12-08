//! Moved from cairn-core `mcp/handlers/authority.rs` (`tests`).

use cairn_core::internal::mcp::types::McpCallbackRequest;

/// Two items of one `write` that each cross an authority boundary raise a
/// card each under the one tool call, in turn, and both are reported once
/// the operator has answered both. The second card used to collide with the
/// first on `(run_id, tool_use_id)` and fail to store.
#[tokio::test]
async fn two_items_needing_approval_in_one_write_each_raise_a_card() {
    use cairn_core::internal::mcp::handlers::permission::{
        resolve_permission_request,
        testing::{desktop_approval, seed_allow_all_permission, test_orchestrator},
        PermissionAnswer, PermissionDecision,
    };
    use cairn_core::internal::storage::RowExt;

    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    orch.db
        .local
        .execute("DELETE FROM permission_requests", ())
        .await
        .unwrap();
    let server = |name: &str| {
        serde_json::json!({
            "target": "cairn://mcp",
            "mode": "create",
            "payload": { "name": name, "command": "npx", "args": [format!("{name}-mcp")] }
        })
    };
    let request = McpCallbackRequest {
        run_id: Some("run-1".to_string()),
        tool_use_id: Some("toolu-two-cards".to_string()),
        tool: "write".to_string(),
        cwd: "/wt".to_string(),
        payload: serde_json::json!({ "changes": [server("axon"), server("linear")] }),
        ..McpCallbackRequest::default()
    };

    let write = {
        let (orch, request) = (orch.clone(), request.clone());
        cairn_common::task::spawn(async move {
            cairn_core::internal::mcp::handlers::write::handle_write(&orch, &request).await
        })
    };
    for card in 1..=2 {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let pending = loop {
            let pending = orch
                .db
                .local
                .query_opt(
                    "SELECT id FROM permission_requests WHERE status = 'pending'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            if let Some(id) = pending {
                break id;
            }
            if write.is_finished() {
                panic!(
                    "the write ended before card {card}: {}",
                    write.await.unwrap()
                );
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the write never raised card {card}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        let raised: i64 = orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM permission_requests WHERE tool_use_id = 'toolu-two-cards'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(raised, card, "one card per item, raised in turn");
        resolve_permission_request(
            &orch,
            &pending,
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .unwrap();
    }

    let result = write.await.unwrap();
    let report: serde_json::Value = serde_json::from_str(&result)
        .unwrap_or_else(|error| panic!("not a change report ({error}): {result}"));
    assert!(report.get("failures").is_none(), "{result}");
    let applied: Vec<u64> = report["applied"]
        .as_array()
        .unwrap_or_else(|| panic!("nothing applied: {result}"))
        .iter()
        .filter_map(|change| change["index"].as_u64())
        .collect();
    assert_eq!(applied, [0, 1], "{result}");
}

/// The prompt the write raises next, once it is filed. Panics if the write
/// ends first or no card appears.
async fn next_card(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    write: &tokio::task::JoinHandle<String>,
    card: usize,
) -> String {
    use cairn_core::internal::storage::RowExt;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let pending = orch
            .db
            .local
            .query_opt(
                "SELECT id FROM permission_requests WHERE status = 'pending'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        if let Some(id) = pending {
            return id;
        }
        assert!(!write.is_finished(), "the write ended before card {card}");
        assert!(
            std::time::Instant::now() < deadline,
            "the write never raised card {card}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

fn two_mcp_servers(tool_use_id: &str) -> McpCallbackRequest {
    let server = |name: &str| {
        serde_json::json!({
            "target": "cairn://mcp",
            "mode": "create",
            "payload": { "name": name, "command": "npx", "args": [format!("{name}-mcp")] }
        })
    };
    McpCallbackRequest {
        run_id: Some("run-1".to_string()),
        tool_use_id: Some(tool_use_id.to_string()),
        tool: "write".to_string(),
        cwd: "/wt".to_string(),
        payload: serde_json::json!({ "changes": [server("axon"), server("linear")] }),
        ..McpCallbackRequest::default()
    }
}

/// A focused state-shape test, not an end-to-end one: it seeds by hand what a
/// slow-path resume leaves behind (the yielded asking turn, the first answer's
/// pending successor, an idle warm process whose accounting was retired) and
/// drives the re-dispatched write from there. No test drives a real suspend,
/// answer, re-dispatch chain end to end.
///
/// A slow-path resume re-dispatches the write after the first answer, and the
/// next item's card is answered inside the inline budget. That card's turn is
/// the first answer's still-pending successor, which no process serves; the
/// re-dispatch takes the answer and finishes the batch, and the successor is
/// left for the resume to drive. It used to fail the ownership check, so the
/// approved batch applied nothing (rs, 8 Dec: two operator allows dropped).
#[tokio::test]
async fn a_re_dispatched_write_takes_an_answer_given_inside_the_inline_budget() {
    use cairn_core::internal::agent_process::process::RunHandle;
    use cairn_core::internal::mcp::handlers::permission::{
        resolve_permission_request,
        testing::{
            desktop_approval, seed_allow_all_permission, seed_two_sessions, test_orchestrator,
        },
        PermissionAnswer, PermissionDecision,
    };
    use cairn_core::internal::storage::RowExt;

    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    orch.db
        .local
        .execute_script(
            "DELETE FROM permission_requests;
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES ('turn-pred','session-a','run-1','job-1',1,'yielded','user_message',1,1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at)
              VALUES ('turn-succ','session-a',NULL,'job-1',2,'turn-pred','pending','permission_response',1,1);
             UPDATE jobs SET current_session_id = 'session-a', current_turn_id = 'turn-succ' WHERE id = 'job-1';"
                .to_string(),
        )
        .await
        .unwrap();
    // The warm process the asking turn ran on: that turn's accounting was
    // retired when it durably suspended, and the process is idle.
    let mut handle = RunHandle::test_handle(Some("session-a"), Some("job-1"));
    handle.begin_turn("turn-pred");
    orch.process_state
        .register_process("run-1".into(), handle)
        .unwrap();
    let suspended = orch
        .process_state
        .capture_turn_owner("run-1", "turn-pred")
        .unwrap();
    assert!(orch
        .process_state
        .retire_turn_accounting_if_owned(&suspended));
    orch.process_state.transition_to_warm("run-1");

    let write = {
        let (orch, request) = (orch.clone(), two_mcp_servers("toolu-redispatch"));
        cairn_common::task::spawn(async move {
            cairn_core::internal::mcp::handlers::write::handle_write(&orch, &request).await
        })
    };
    for card in 1..=2 {
        let pending = next_card(&orch, &write, card).await;
        resolve_permission_request(
            &orch,
            &pending,
            PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval()),
        )
        .await
        .unwrap();
    }
    let result = write.await.unwrap();
    // The reply is the write's report as its client renders it: no failure
    // line, not an error.
    let shown = cairn_common::delivery::change_result_text(&result);
    assert!(!shown.is_error, "{}", shown.text);
    assert_eq!(shown.text, result);
    let report: serde_json::Value = serde_json::from_str(&result)
        .unwrap_or_else(|error| panic!("not a change report ({error}): {result}"));
    assert!(report.get("failures").is_none(), "{result}");
    assert_eq!(
        report["applied"].as_array().map(Vec::len),
        Some(2),
        "{result}"
    );
    // Each item's effect exists exactly once: the workspace registry holds
    // each server's command once.
    let settings =
        std::fs::read_to_string(orch.config_dir_for_test().join("settings.yaml")).unwrap();
    for server in ["axon-mcp", "linear-mcp"] {
        assert_eq!(settings.matches(server).count(), 1, "{settings}");
    }
    let state = orch
        .db
        .local
        .query_one(
            "SELECT state FROM turns WHERE id = 'turn-succ'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(state, "pending", "the resume drives the successor");
    let errors: i64 = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM permission_requests WHERE resume_error IS NOT NULL",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(errors, 0);
}

/// The turn that raised a card is durably settled (its accounting retired, as
/// a Stop or a suspension does) while its process still awaits the answer, so
/// the resolver leaves the act to the inline call, and that call no longer owns
/// its continuation. Its reply is an error led by the standard count line, and
/// the job is told exactly once which act was answered how and that it was not
/// performed.
#[tokio::test]
async fn an_answer_whose_call_lost_its_process_fails_the_write_and_tells_the_job_once() {
    use cairn_core::internal::agent_process::process::RunHandle;
    use cairn_core::internal::mcp::handlers::permission::{
        resolve_permission_request,
        testing::{
            desktop_approval, seed_allow_all_permission, seed_two_sessions, test_orchestrator,
        },
        PermissionAnswer, PermissionDecision,
    };
    use cairn_core::internal::storage::RowExt;

    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    seed_two_sessions(&orch).await;
    orch.db
        .local
        .execute_script(
            "DELETE FROM permission_requests;
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES ('turn-pred','session-a','run-1','job-1',1,'running','user_message',1,1);
             UPDATE jobs SET current_session_id = 'session-a', current_turn_id = 'turn-pred' WHERE id = 'job-1';"
                .to_string(),
        )
        .await
        .unwrap();
    let mut handle = RunHandle::test_handle(Some("session-a"), Some("job-1"));
    handle.begin_turn("turn-pred");
    orch.process_state
        .register_process("run-1".into(), handle)
        .unwrap();

    let write = {
        let (orch, request) = (orch.clone(), two_mcp_servers("toolu-lost"));
        cairn_common::task::spawn(async move {
            cairn_core::internal::mcp::handlers::write::handle_write(&orch, &request).await
        })
    };
    let pending = next_card(&orch, &write, 1).await;
    let waiting = orch
        .process_state
        .capture_turn_owner("run-1", "turn-pred")
        .unwrap();
    assert!(orch.process_state.retire_turn_accounting_if_owned(&waiting));
    let allow = || PermissionAnswer::from_operator(PermissionDecision::Allow, desktop_approval());
    resolve_permission_request(&orch, &pending, allow())
        .await
        .unwrap();

    let result = write.await.unwrap();
    let shown = cairn_common::delivery::change_result_text(&result);
    assert!(shown.is_error, "{}", shown.text);
    assert!(
        shown.text.starts_with(
            "2 of 2 changes failed: [0] cairn://mcp create: The permission answer (allow) was \
             recorded, but this inline call no longer owns its continuation"
        ),
        "{}",
        shown.text
    );

    // A second delivery of the same answer adds nothing.
    let _ = resolve_permission_request(&orch, &pending, allow()).await;
    let notices: Vec<String> = {
        let rows = orch
            .db
            .local
            .query_all(
                "SELECT content FROM queued_messages WHERE job_id = 'job-1'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        rows.into_iter()
            .filter(|content| content.contains("was answered"))
            .collect()
    };
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].contains("MCP server 'axon'"), "{}", notices[0]);
    assert!(notices[0].contains("(allow)"), "{}", notices[0]);
    assert!(notices[0].contains("was not performed"), "{}", notices[0]);
}
