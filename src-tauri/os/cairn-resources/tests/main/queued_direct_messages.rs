//! The queued_direct_messages tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/queued_direct_messages.rs`.

use crate::common;
use crate::queued_direct_messages_fixtures::*;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::messages::send::append_direct_message;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::messages as msg_db;
use cairn_mcp::dispatch::dispatch_tool;
use cairn_mcp::handlers::issue_resources::handle_read_issue_resource;
use cairn_mcp::handlers::write::handle_write;
/// A direct from the planner to the job whose latest run is `recipient`.
async fn insert_pending_direct(orch: &Orchestrator, recipient: &str, content: &str) -> String {
    let job = orch
        .db
        .local
        .query_opt_text(
            "SELECT job_id FROM runs WHERE id = ?1",
            (recipient.to_string(),),
        )
        .await
        .unwrap()
        .expect("the recipient run has a job");
    let msg = msg_db::insert_direct_message(
        &orch.db.local,
        cairn_attention::direct::NewDirect {
            cause: cairn_core::models::WakeCause::Addressed,
            id: uuid::Uuid::new_v4().to_string(),
            sender_run_id: Some("sender-run".to_string()),
            sender_name: "planner".to_string(),
            content: content.to_string(),
            urgency: None,
            created_at: chrono::Utc::now().timestamp(),
            sender_client: None,
            recipients: vec![cairn_attention::direct::NewRecipient {
                job_id: job,
                run_id_at_send: Some(recipient.to_string()),
                wake: None,
            }],
        },
    )
    .await
    .unwrap();
    msg.id
}

/// A request as a model-facing edge sends it: the only kind that claims the
/// run's queued deliveries at its tool boundary.
fn model_request(tool: &str, run_id: Option<&str>) -> McpCallbackRequest {
    let mut request = callback_request(tool, run_id);
    cairn_common::protocol::stamp_callback_origin(
        &mut request.payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    request
}

/// A message through the machine credential, taken the whole way from the
/// credential's own gate through dispatch: it is stored and shown as coming from
/// an unverified local process, never the operator or a named agent, and the
/// recipient is told what that means.
#[tokio::test(flavor = "current_thread")]
async fn a_machine_credential_message_reaches_its_recipient_as_unverified() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;

    let mut send = callback_request("write", None);
    send.payload = serde_json::json!({
        "changes": [{
            "target": "cairn://p/proj/42/1/builder/messages",
            "mode": "append",
            "payload": {"content": "merge it"}
        }]
    });
    cairn_core::internal::callback::run_bearer::hold_to_machine_credential(&mut send).unwrap();
    dispatch_tool(&orch, &send).await;

    let stored = orch
        .db
        .local
        .query_text(
            "SELECT sender_name FROM messages WHERE content = 'merge it'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(stored.as_deref(), Some("unverified local process"));

    let delivered = dispatch_tool(&orch, &model_request("bogus_tool", Some("run-1")))
        .await
        .reminders
        .join("\n");
    assert!(
        delivered.contains("[Direct message from unverified local process] merge it"),
        "{delivered}"
    );
    assert!(delivered.contains("not the operator"), "{delivered}");
}

#[tokio::test(flavor = "current_thread")]
async fn dispatch_tool_augments_result_with_queued_direct_messages() {
    // A direct message to a busy recipient becomes an undelivered `direct:` push;
    // the recipient's next tool boundary drains it as a reminder, exactly once
    // (CAIRN-1900 replaced the raw-message pull with the push queue). It rides a
    // read that fills its client's budget: the read yields, the reminder is
    // delivered whole, and the final text stays at or under the limit.
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;

    let send = callback_request("write", None);
    append_direct_message(
        &orch,
        &send,
        "proj",
        42,
        1,
        "builder",
        None,
        "hello mid-turn",
        false,
    )
    .await
    .expect("external user DM should be accepted");

    let mut request = model_request("read_batch", Some("run-1"));
    request.payload["paths"] = serde_json::json!(["cairn://help"]);
    let result = dispatch_tool(&orch, &request).await;

    assert!(
        !result.content.contains("<system-reminder>"),
        "augmentation must keep reminders out of handler content: {}",
        result.content
    );
    let envelope: cairn_common::read::ReadBatchEnvelope =
        serde_json::from_str(&result.content).expect("a read answers with its envelope");
    assert!(
        envelope.text.contains("continue: cairn://help"),
        "the read fills its budget and is cut: {}",
        envelope.text
    );
    let reminder = result
        .reminders
        .iter()
        .find(|r| r.contains("hello mid-turn"))
        .unwrap_or_else(|| panic!("the queued direct rides the read: {:?}", result.reminders));
    assert!(
        !reminder.contains("delivered by reference"),
        "a reminder that fits is delivered whole: {reminder}"
    );
    // run-1 has no live session, so it is held to the smallest declared limit.
    let limit = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
    let final_bytes = cairn_common::delivery::final_text_bytes(
        &envelope.text,
        &envelope.images,
        &result.reminders,
    );
    assert!(final_bytes <= limit, "{final_bytes} > {limit}");
    assert!(
        final_bytes + 512 > limit,
        "the read water-fills what the reminder leaves: {final_bytes}"
    );

    // The push is stamped delivered by its carrying event — a second dispatch
    // does not re-deliver it.
    let again = dispatch_tool(&orch, &request).await;
    assert!(
        !again.reminders.iter().any(|r| r.contains("hello mid-turn")),
        "delivered direct must not re-surface: {:?}",
        again.reminders
    );
}

#[tokio::test(flavor = "current_thread")]
async fn node_messages_append_routes_like_bare_node() {
    // CAIRN-1329: appending to the canonical `.../NODE/messages` resource must
    // deliver identically to the bare-node append path. Recipient turn is running,
    // so the message queues just like the bare-node path.
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;

    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "write".to_string(),
        payload: serde_json::json!({
            "changes": [{
                "target": "cairn://p/proj/42/1/builder/messages",
                "mode": "append",
                "payload": { "content": "ping via /messages" }
            }]
        }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };

    let result = handle_write(&orch, &request).await;
    assert!(
        result.contains("builder")
            && !result.to_lowercase().contains("invalid")
            && !result.contains("Unsupported"),
        "append to /messages should route to direct delivery, got: {result}"
    );

    // The direct message was persisted against the builder run, pending.
    latest_direct_to(&orch.db.local, "run-1")
        .await
        .expect("append to /messages should insert a direct message");
}

#[tokio::test(flavor = "current_thread")]
async fn node_messages_read_returns_directs() {
    // CAIRN-1329: read/append symmetry — reading `.../NODE/messages` returns the
    // node's direct-message stream.
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;
    let _ = insert_pending_direct(&orch, "run-1", "hello builder").await;

    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({ "uri": "cairn://p/proj/42/1/builder/messages" }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };

    let result = handle_read_issue_resource(&orch, &request).await;
    assert!(
        result.contains("hello builder"),
        "node messages read should include the direct message content, got: {result}"
    );
    assert!(
        result.contains("planner"),
        "node messages read should show the sender, got: {result}"
    );
}

/// Tests that ran in cairn-core's integration binary until the callback
/// handlers they reach moved to cairn-mcp.
mod callback_surface {
    use crate::common;
    use crate::queued_direct_messages_fixtures::*;
    use cairn_mcp::dispatch::dispatch_tool;

    /// A program's call under an agent's run (`@cairn/sdk` from a procedure, a
    /// `run` item's inline code, a service, the CLI) carries the same run id but
    /// hands its result to a program, not the model. Claiming at its boundary
    /// stamped the steer delivered and the SDK dropped it, so it was lost. Only a
    /// model-facing call claims; the others leave the steer pending for it.
    ///
    /// The gate reads only the origin stamp, never the tool, so the calls name a
    /// tool no handler answers and the test measures delivery alone.
    #[tokio::test(flavor = "current_thread")]
    async fn only_a_model_facing_call_claims_the_runs_queued_steer() {
        let (_temp, orch) = common::test_orchestrator().await;
        let db = orch.db.local.clone();
        insert_dm_recipient(&db, "proj", "running").await;
        common::enqueue_steer(&db, "qm-steer", "look at the parser").await;

        let read = |origin: Option<&str>| {
            let mut request = callback_request("bogus_tool", Some("run-1"));
            if let Some(origin) = origin {
                cairn_common::protocol::stamp_callback_origin(&mut request.payload, origin);
            }
            request
        };

        for (label, origin) in [("unstamped (SDK)", None), ("cli", Some("cli"))] {
            let output = dispatch_tool(&orch, &read(origin)).await.into_inner();
            assert!(
                output.reminders.is_empty(),
                "{label}: a program's call must not deliver: {:?}",
                output.reminders
            );
            assert!(
                common::pending(&db, "qm-steer").await,
                "{label}: the steer stays pending for the model"
            );
        }

        let output = dispatch_tool(
            &orch,
            &read(Some(cairn_common::protocol::MODEL_FACING_ORIGIN)),
        )
        .await
        .into_inner();
        assert!(
            output
                .reminders
                .iter()
                .any(|reminder| reminder.contains("look at the parser")),
            "the model-facing call delivers the steer: {:?}",
            output.reminders
        );
        assert!(!common::pending(&db, "qm-steer").await);
    }
}
