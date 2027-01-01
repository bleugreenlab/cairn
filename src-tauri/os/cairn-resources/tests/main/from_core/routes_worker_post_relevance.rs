use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::decide_fixtures::{self};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{Post, PostRouting};
use cairn_core::routes::worker::post_relevance_testing::*;
use cairn_core::routes::worker::posts_testing::{agent, human};
use cairn_core_base::storage::RowExt;
use cairn_uri::build_thread_uri;
use serde_json::json;
use serde_json::Value;

async fn other_directs(orch: &Orchestrator) -> Vec<(String, String)> {
    orch.db
        .local
        .query_all(
            "SELECT r.recipient_job_id, m.sender_name FROM messages m JOIN message_recipients r ON r.message_id = m.id
              WHERE m.channel_type = 'direct' AND m.sender_name != ?1 ORDER BY r.recipient_job_id, m.sender_name",
            (SENDER.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

async fn read_post(orch: &Orchestrator, post: &Post) -> String {
    cairn_resources::testing::posts::read_post(&orch.db.local, Some(orch), post.id, &[])
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unaddressed_post_reaches_the_thread_it_concerns_as_the_route_queued() {
    let (orch, server) = workspace(vec![choice_reply("devops", &[("devops", 0.82)])]).await;
    let published = publish(&orch, Some("p"), UNADDRESSED, human()).await;

    assert_eq!(published.fields()["addressed"], json!(false));
    assert_eq!(server.calls(), 1, "one decision, asked once");
    let devops = citation("devops", "0.82", "native");
    let body = delivered(&orch, &devops, &published).await;
    assert_eq!(
        thread_messages(&orch).await,
        [("devops".to_string(), SENDER.to_string(), body.clone())],
        "exactly one message, to the pick, from the route"
    );
    assert_eq!(
        directs_from(&orch, SENDER).await,
        [(session("devops"), Some("queue".to_string()))],
        "the route's wake queues for the thread's next turn rather than steering this one"
    );
    assert_eq!(
        operator_pushes(&orch).await,
        0,
        "a route's judgment never wakes a thread as the operator"
    );

    let firings = firings(&orch).await;
    let [firing] = firings.as_slice() else {
        panic!("one delivery and nothing dropped: {firings:#?}");
    };
    assert_eq!(
        (
            firing.status.as_str(),
            firing.sink_kind.as_str(),
            firing.sink_ref.clone(),
            firing.fact_log_id,
        ),
        (
            "fired",
            "message",
            Some(build_thread_uri(
                PROJECT,
                &cairn_uri::ThreadHome::top("devops")
            )),
            Some(published.row.id),
        )
    );
    let answers = &decision_record(firing)["answers"]["route"];
    assert_eq!(answers["outcome"], "admitted");
    assert_eq!(answers["measuredBy"], "native");
    assert_eq!(answers["citations"], json!([devops]));

    let (without, _, _) = decide_fixtures::workspace_with_server(
        cairn_core::credentials::CustomProtocol::Decisions,
        Some("gateway-key"),
        "typesafe-ai/jev",
        vec![],
    )
    .await;
    install(&without, false).await;
    let baseline = publish(&without, Some("p"), UNADDRESSED, human()).await;
    assert_eq!(woke(&published.row), woke(&baseline.row));
    assert!(
        woke(&published.row)
            .iter()
            .any(|(job, _)| *job == session("reader")),
        "the Posts feed still carries the post: {:?}",
        woke(&published.row)
    );
    assert_eq!(other_directs(&orch).await, other_directs(&without).await);

    let event = published.event();
    let rendered = read_post(&orch, &published.post).await;
    assert!(
        rendered.contains(&format!(
            "- Routed by Post relevance: {devops} (event {event})\n"
        )),
        "{rendered}"
    );
    let mut posts = vec![published.post.clone()];
    cairn_core::posts::attach_routing(&orch, &mut posts).await;
    assert_eq!(
        posts[0].routing,
        [PostRouting {
            route: "Post relevance".into(),
            citations: vec![devops.clone()],
            event: event.clone(),
        }]
    );
    assert!(
        !read_post(&without, &baseline.post)
            .await
            .contains("Routed by"),
        "a post no route delivered renders no attribution"
    );

    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some("r-devops".to_string()),
        tool: "change".to_string(),
        payload: json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let item = ChangeItem {
        target: cairn_uri::build_project_event_feedback_uri(PROJECT),
        mode: ChangeMode::Append,
        payload: Some(json!({"event": event, "verdict": "not_mine"})),
    };
    let labelled = cairn_resources::testing::mutations::dispatch_resource_change(
        &orch, &request, 0, &item, false,
    )
    .await
    .map(|applied| applied.summary)
    .unwrap_or_else(|failure| panic!("the decline is accepted: {}", failure.error));
    assert!(labelled.contains("not_mine"), "{labelled}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_naming_the_thread_wakes_it_by_mention_and_asks_no_decision() {
    let (orch, server) = workspace(vec![]).await;
    let published = publish(
        &orch,
        Some("p"),
        &format!("{UNADDRESSED} cairn://p/cairn/t/devops"),
        human(),
    )
    .await;

    assert_eq!(published.fields()["addressed"], json!(true));
    assert_eq!(server.calls(), 0, "no decision was asked");
    assert_eq!(
        published.row.route_state,
        cairn_core_base::storage::route_state::UNMATCHED
    );
    assert!(firings(&orch).await.is_empty());
    assert_nothing_delivered(&orch).await;
    assert!(
        woke(&published.row).contains(&(session("devops"), Some("mentions".to_string()))),
        "{:?}",
        woke(&published.row)
    );
    assert!(!read_post(&orch, &published.post)
        .await
        .contains("Routed by"));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_non_admitted_outcome_journals_its_own_unrouted_row_and_delivers_nothing() {
    let mut journaled = Vec::new();
    for reply in [
        choice_reply("devops", &[("devops", 0.4), ("docs", 0.3)]),
        json!({
            "model": "typesafe-ai/jev",
            "answers": [{"type": "refusal", "name": "route"}],
            "usage": {"input_tokens": 30, "output_tokens": 0}
        }),
        json!({"upstreamError": "gateway exploded"}),
    ] {
        let (orch, server) = workspace(vec![reply]).await;
        let published = publish(&orch, Some("p"), UNADDRESSED, human()).await;
        assert_eq!(server.calls(), 1);
        assert_nothing_delivered(&orch).await;
        journaled.push(one_unrouted(&orch, &published).await);
        assert!(
            !read_post(&orch, &published.post)
                .await
                .contains("Routed by"),
            "an unrouted post renders no attribution, and no 'not relevant' either"
        );
    }
    let outcomes: Vec<_> = journaled
        .iter()
        .map(|(outcome, _)| outcome.as_str())
        .collect();
    assert_eq!(outcomes, ["below_threshold", "refused", "failed"]);
    for (index, (_, reason)) in journaled.iter().enumerate() {
        for (_, other) in &journaled[index + 1..] {
            assert_ne!(reason, other, "each outcome journals its own reason");
        }
    }
}

use cairn_core::routes::worker::post_relevance_tests::client_request;

async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> cairn_core::internal::callback::dispatch_types::DispatchOutput {
    orch.callbacks()
        .dispatch_tool(orch, request)
        .await
        .into_inner()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clients_message_wakes_the_thread_as_a_client_and_a_stray_item_fails_alone() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let thread = "cairn://p/cairn/t/devops/messages";
    let (request, uri) = client_request(
        &orch,
        "operator",
        true,
        "write",
        json!({"changes": [
            {"target": thread, "mode": "append", "payload": {"content": "Is the release blocked?"}},
            {"target": "cairn://p/cairn/issues", "mode": "create", "payload": {"title": "x"}},
            {"target": thread, "mode": "append", "payload": {"content": "Second question."}},
        ]}),
    )
    .await;
    let output = dispatch(&orch, &request).await;
    assert_eq!(output.refusal, None, "{}", output.content);
    let report: Value = serde_json::from_str(&output.content).unwrap();
    let applied: Vec<u64> = report["applied"]
        .as_array()
        .unwrap()
        .iter()
        .map(|change| change["index"].as_u64().unwrap())
        .collect();
    assert_eq!(applied, [0, 2], "{report}");
    let failure = &report["failures"][0];
    assert_eq!(failure["index"], 1);
    let error = failure["error"].as_str().unwrap();
    assert!(
        error.starts_with(&format!(
            "Refused: client operator ({uri}) is an enrolled outside agent."
        )) && error.contains("This item did not apply."),
        "{error}"
    );

    assert!(thread_messages(&orch).await.is_empty());
    assert_eq!(
        directs_from(&orch, &uri).await.len(),
        2,
        "each message wakes the thread's session"
    );
    assert!(directs_from(&orch, &uri)
        .await
        .iter()
        .all(|(job, _)| *job == session("devops")));
    assert_eq!(
        operator_pushes(&orch).await,
        0,
        "a client is never the operator"
    );

    let stored: Vec<(Option<String>, Option<String>, Option<String>)> = orch
        .db
        .local
        .query_all(
            "SELECT sender_run_id, sender_appearance_json, sender_label FROM messages
              WHERE channel_type = 'direct' AND sender_name = ?1",
            (uri.clone(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(stored.len(), 2);
    let (run, appearance, label) = &stored[0];
    assert_eq!(*run, None);
    assert_eq!(label.as_deref(), Some("operator"));
    let appearance = appearance.as_deref().unwrap();
    let client_id = uri.rsplit('/').next().unwrap();
    assert!(appearance.contains(&format!("served-api-client:{client_id}")));
    assert!(appearance.contains("\"mcp\""), "{appearance}");
    assert!(!appearance.contains("cak-"), "no key material");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_to_a_client_is_read_and_watched_from_its_inbox() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let (read, uri) = client_request(&orch, "dig", true, "read_batch", json!({})).await;
    let inbox = format!("{uri}/messages");

    let reply = |payload: Value| McpCallbackRequest {
        tool: "write".into(),
        payload: json!({"changes": [{"target": inbox, "mode": "append", "payload": payload}]}),
        ..Default::default()
    };
    let output = dispatch(
        &orch,
        &reply(json!({"content": "x", "cc": ["cairn://p/cairn/t/devops"]})),
    )
    .await;
    assert!(
        output.content.contains("`cc` has no known meaning"),
        "a reply reaches only the client: {}",
        output.content
    );
    let output = dispatch(&orch, &reply(json!({"content": "Not blocked; ship it."}))).await;
    let report: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(report["applied"].as_array().unwrap().len(), 1, "{report}");
    let recipients: Vec<(Option<String>, Option<String>, Option<String>)> = orch
        .db
        .local
        .query_all(
            "SELECT recipient_job_id, wake, recipient_client_id FROM message_recipients",
            (),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        recipients,
        [(
            None,
            None,
            Some(uri.rsplit('/').next().unwrap().to_string())
        )],
        "a reply to a client names the client and wakes no job"
    );

    let mut read = read;
    read.payload = json!({"paths": [inbox]});
    let output = dispatch(&orch, &read).await;
    assert!(
        output.content.contains("Not blocked; ship it."),
        "{}",
        output.content
    );

    let mut watch = read.clone();
    watch.tool = "watch".into();
    watch.payload = json!({"issue_uri": inbox});
    let output = dispatch(&orch, &watch).await;
    let event: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(event["status"], "message", "{event}");
    assert_eq!(event["messages"][0]["content"], "Not blocked; ship it.");
    let cursor = event["updated_at"].as_i64().unwrap();
    assert!(
        cairn_core_base::messages::query_client_inbox(
            &orch.db.local,
            uri.rsplit('/').next().unwrap(),
            cairn_core_base::messages::InboxSide::Replies,
            Some(cursor),
            Some(10),
        )
        .await
        .unwrap()
        .0
        .is_empty(),
        "the cursor reads past the reply"
    );

    let mut own = read.clone();
    own.tool = "write".into();
    own.payload = json!({"changes": [
        {"target": inbox, "mode": "append", "payload": {"content": "talking to myself"}},
    ]});
    let output = dispatch(&orch, &own).await;
    assert!(
        output.content.contains("is an enrolled outside agent"),
        "a client may not write to an inbox: {}",
        output.content
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn issue_parent_facts_route_without_deciding_and_other_parents_classify() {
    let (orch, server) = workspace(vec![
        choice_reply("devops", &[("devops", 0.82)]),
        choice_reply("devops", &[("devops", 0.82)]),
    ])
    .await;
    orch.db
        .local
        .execute_batch(
            "INSERT INTO issues(id,project_id,number,title,parent_thread_id,created_at,updated_at)
         VALUES('owned','p',42,'Owned','t-docs',1,1);
         INSERT INTO issues(id,project_id,number,title,parent_issue_id,created_at,updated_at)
         VALUES('child','p',43,'Child','owned',1,1);
         INSERT INTO issues(id,project_id,number,title,created_at,updated_at)
         VALUES('orphan','p',44,'Orphan',1,1);",
        )
        .await
        .unwrap();
    for home in [
        "cairn://p/cairn/42/1/builder",
        "cairn://p/cairn/42/1/builder/task/explore",
    ] {
        let published = publish(&orch, Some("p"), UNADDRESSED, agent(home)).await;
        assert_eq!(
            server.calls(),
            0,
            "an ownership fact must never invoke the decider"
        );
        assert_eq!(published.fields()["owningThread"], "cairn://p/cairn/t/docs");
        assert_eq!(published.fields()["authorIssue"], "cairn://p/cairn/42");
        let messages = thread_messages(&orch).await;
        assert!(messages
            .iter()
            .all(|(thread, _, body)| thread == "docs" && body.contains("cairn://p/cairn/42")));
        assert!(firings(&orch).await.iter().all(|f| f
            .transforms_json
            .as_deref()
            .is_none_or(|history| history == "[]")));
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: Some("r-docs".into()),
            tool: "change".into(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let item = ChangeItem {
            target: cairn_uri::build_project_event_feedback_uri(PROJECT),
            mode: ChangeMode::Append,
            payload: Some(json!({"event": published.event(), "verdict": "not_mine"})),
        };
        cairn_resources::testing::mutations::dispatch_resource_change(
            &orch, &request, 0, &item, false,
        )
        .await
        .unwrap_or_else(|failure| panic!("fact delivery can be declined: {}", failure.error));
    }
    for (number, calls) in [(43, 1), (44, 2)] {
        let published = publish(
            &orch,
            Some("p"),
            UNADDRESSED,
            agent(&format!("cairn://p/cairn/{number}/1/builder")),
        )
        .await;
        assert_eq!(published.fields()["hasOwningThread"], false);
        assert!(!published.fields().contains_key("owningThread"));
        assert_eq!(server.calls(), calls);
    }
    assert_eq!(
        thread_messages(&orch)
            .await
            .iter()
            .filter(|(thread, _, _)| thread == "devops")
            .count(),
        2
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn no_spelling_of_a_forbidden_message_key_reaches_delivery() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let thread = "cairn://p/cairn/t/devops/messages";
    let variants = [
        ("URGENCY", json!("interrupt")),
        ("Urgency", json!("interrupt")),
        ("urgancy", json!("interrupt")),
        ("CC", json!(["cairn://p/cairn/t/general"])),
        ("Cc", json!(["cairn://p/cairn/t/general"])),
        ("ESCALATE", json!(true)),
        ("escalat", json!(true)),
    ];
    for (n, (written, value)) in variants.into_iter().enumerate() {
        let (request, uri) = client_request(
            &orch,
            &format!("variant{n}"),
            true,
            "write",
            json!({"changes": [{"target": thread, "mode": "append",
                                "payload": {"content": "hi", written: value}}]}),
        )
        .await;
        let output = dispatch(&orch, &request).await;
        let report: Value = serde_json::from_str(&output.content).unwrap_or(Value::Null);
        assert!(
            report["applied"].as_array().is_none_or(Vec::is_empty),
            "{written}: {}",
            output.content
        );
        assert!(directs_from(&orch, &uri).await.is_empty(), "{written}");
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_client_is_refused_outside_its_profile_with_a_tool_result() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let thread = "cairn://p/cairn/t/devops/messages";

    let (request, uri) = client_request(
        &orch,
        "dig",
        false,
        "write",
        json!({"changes": [{"target": thread, "mode": "append", "payload": {"content": "hi"}}]}),
    )
    .await;
    let output = dispatch(&orch, &request).await;
    assert!(
        output.content.contains(&format!(
            "Refused: client dig ({uri}) holds no grant for workspace/default/messages:write"
        )),
        "{}",
        output.content
    );
    assert!(directs_from(&orch, &uri).await.is_empty());

    let (run, uri) = client_request(
        &orch,
        "runner",
        true,
        "run",
        json!({"commands": [{"waitFor": {"duration": "1s"}}]}),
    )
    .await;
    let output = dispatch(&orch, &run).await;
    assert_eq!(
        output.refusal,
        Some(cairn_common::protocol::RefusalClass::OutOfScope)
    );
    assert!(
        output.content.starts_with(&format!(
            "Refused: client runner ({uri}) is an enrolled outside agent. Its grants \
             (workspace/default/messages:write, workspace/default:read)"
        )) && output.content.contains("this `run` call is none of those")
            && output.content.contains("Nothing ran."),
        "{}",
        output.content
    );

    let (mut claim, _) = client_request(
        &orch,
        "claimer",
        true,
        "read_batch",
        json!({"paths": ["cairn://p/cairn/t/devops"]}),
    )
    .await;
    claim.run_id = Some("r-devops".into());
    let output = dispatch(&orch, &claim).await;
    assert_eq!(
        output.content,
        "Refused: client claimer speaks for no run, and the request claims run r-devops. \
         Nothing ran. Send without the run id; a client key speaks only for the client."
    );

    let (read, reader) = client_request(
        &orch,
        "reader2",
        true,
        "read_batch",
        json!({"paths": ["cairn://db?sql=SELECT 1", "file:README.md", "cairn:~/todos"]}),
    )
    .await;
    let output = dispatch(&orch, &read).await;
    assert_eq!(output.refusal, None);
    assert!(
        output
            .content
            .contains("cairn://db is outside a client's read grant"),
        "{}",
        output.content
    );
    assert!(output.content.contains("speaks for no run, so it reads"));
    assert!(output.content.contains("has no home node"));
    let reader_id = reader.rsplit('/').next().unwrap();
    let attributed = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM authorization_events
              WHERE reason = 'api_client_correspondence'
                AND appearance_snapshot_json LIKE ?1",
            (format!("%served-api-client:{reader_id}%"),),
        )
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(
        attributed, 3,
        "each refused read target is journaled with the client's appearance"
    );

    for (n, target) in ["cairn://mcp/turso/tables", "cairn://search/web?q=cairn"]
        .into_iter()
        .enumerate()
    {
        let (single, _) = client_request(
            &orch,
            &format!("single{n}"),
            true,
            "read_issue_resource",
            json!({ "uri": target }),
        )
        .await;
        let output = dispatch(&orch, &single).await;
        assert!(
            output.content.contains("speaks for no run, so it reads"),
            "{target}: {}",
            output.content
        );
    }

    let journaled = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM authorization_events WHERE reason = 'api_client_correspondence'",
            (),
        )
        .await
        .unwrap()
        .unwrap_or(0);
    assert!(journaled >= 3, "refusals are journaled: {journaled}");
}

async fn label_as_devops(orch: &Orchestrator, payload: Value) -> Result<String, String> {
    let request = McpCallbackRequest {
        run_id: Some("r-devops".to_string()),
        tool: "change".to_string(),
        payload: json!({}),
        cwd: "/tmp".to_string(),
        ..Default::default()
    };
    let item = ChangeItem {
        target: cairn_uri::build_project_event_feedback_uri(PROJECT),
        mode: ChangeMode::Append,
        payload: Some(payload),
    };
    cairn_resources::testing::mutations::dispatch_resource_change(orch, &request, 0, &item, false)
        .await
        .map(|applied| applied.summary)
        .map_err(|failure| failure.error)
}

async fn route_messages_to(orch: &Orchestrator, thread: &str) -> usize {
    thread_messages(orch)
        .await
        .iter()
        .filter(|(name, sender, _)| name == thread && sender == SENDER)
        .count()
}

async fn devops_feedback(
    orch: &Orchestrator,
    event_id: i64,
) -> cairn_core_base::storage::route_feedback::RouteFeedbackRow {
    let rows = cairn_core_base::storage::route_feedback::list(
        &orch.db.local,
        &cairn_core_base::storage::route_feedback::RouteFeedbackFilter {
            event_id: Some(event_id),
            ..Default::default()
        },
        0,
        None,
    )
    .await
    .unwrap();
    let devops = build_thread_uri(PROJECT, &cairn_uri::ThreadHome::top("devops"));
    rows.into_iter()
        .find(|row| row.recipient_thread.as_deref() == Some(devops.as_str()))
        .unwrap_or_else(|| panic!("devops has its own feedback row for event {event_id}"))
}

async fn fact(orch: &Orchestrator, id: i64) -> cairn_core_base::storage::FactRow {
    cairn_core_base::storage::get_fact(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap()
}

fn hanging_post() -> String {
    format!("{UNADDRESSED} {}", cairn_core::routes::HANG_AFTER_DELIVERY)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_a_restart_interrupts_stays_labelable_and_is_never_resent() {
    let (orch, _server) = workspace(vec![choice_reply("devops", &[("devops", 0.82)])]).await;
    let (_post, row_id) = publish_undrained(&orch, Some("p"), &hanging_post(), human()).await;
    let dispatching = tokio::spawn({
        let orch = orch.clone();
        async move { cairn_core::routes::worker::drain_fact_log(&orch).await }
    });
    let landed = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while route_messages_to(&orch, "devops").await == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(landed.is_ok(), "the route's message reached devops");

    let journaled = firings(&orch).await;
    let [firing] = journaled.as_slice() else {
        panic!("the delivery's intent is journaled before it lands: {journaled:#?}");
    };
    assert_eq!(firing.status, "delivering");
    assert_eq!(
        decision_record(firing)["answers"]["route"]["outcome"],
        "admitted"
    );
    assert_eq!(
        fact(&orch, row_id).await.route_state,
        cairn_core_base::storage::route_state::RUNNING
    );
    let event = cairn_core::routes::worker::fact_row_uri(Some(PROJECT), row_id);
    let labelled = label_as_devops(&orch, json!({"event": event, "verdict": "not_mine"}))
        .await
        .unwrap_or_else(|error| panic!("the recipient labels while dispatch runs: {error}"));
    assert!(labelled.contains("not_mine"), "{labelled}");
    assert!(
        label_as_devops(
            &orch,
            json!({"event": event, "verdict": "reroute", "to": "cairn://p/cairn/t/ui"})
        )
        .await
        .is_ok(),
        "a recipient may also reroute mid-dispatch"
    );
    let mut outsider = McpCallbackRequest {
        run_id: Some("r-docs".to_string()),
        tool: "change".to_string(),
        cwd: "/tmp".to_string(),
        ..Default::default()
    };
    outsider.payload = json!({});
    let refused = cairn_resources::testing::mutations::dispatch_resource_change(
        &orch,
        &outsider,
        0,
        &ChangeItem {
            target: cairn_uri::build_project_event_feedback_uri(PROJECT),
            mode: ChangeMode::Append,
            payload: Some(json!({"event": event, "verdict": "not_mine"})),
        },
        false,
    )
    .await;
    assert!(
        refused.is_err_and(|failure| failure.error.starts_with("Nothing to disown")),
        "only the addressed thread disowns a live delivery"
    );

    dispatching.abort();
    let _ = dispatching.await;
    assert_eq!(
        fact(&orch, row_id).await.route_state,
        cairn_core_base::storage::route_state::RUNNING
    );

    let recovery = cairn_core_base::storage::recover_fact_log(&orch.db.local, 1, 0)
        .await
        .unwrap();
    assert_eq!((recovery.interrupted, recovery.interrupted_firings), (1, 1));
    assert_eq!(
        fact(&orch, row_id).await.route_state,
        cairn_core_base::storage::route_state::INTERRUPTED
    );
    assert_eq!(firings(&orch).await[0].status, "interrupted");

    let labelled = label_as_devops(&orch, json!({"event": event, "verdict": "not_mine"}))
        .await
        .unwrap_or_else(|error| panic!("the interrupted delivery is labelable: {error}"));
    assert!(labelled.contains("not_mine"), "{labelled}");
    let row = devops_feedback(&orch, row_id).await;
    assert_eq!(
        (
            row.verdict.as_deref(),
            row.outcome.as_str(),
            row.pick.as_deref(),
            row.probability
        ),
        (Some("not_mine"), "admitted", Some("devops"), Some(0.82))
    );

    cairn_core::routes::worker::drain_fact_log(&orch).await;
    cairn_core::routes::feedback::sweep_once(&orch, chrono::Utc::now().timestamp())
        .await
        .unwrap();
    assert_eq!(
        route_messages_to(&orch, "devops").await,
        1,
        "an interrupted delivery is never re-sent"
    );
    assert_eq!(
        devops_feedback(&orch, row_id).await.verdict.as_deref(),
        Some("not_mine"),
        "the sweep keeps the label"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_its_dispatch_times_out_during_is_interrupted_and_reroutes_once() {
    let (orch, _server) = workspace(vec![choice_reply("devops", &[("devops", 0.82)])]).await;
    let (_post, row_id) = publish_undrained(&orch, Some("p"), &hanging_post(), human()).await;
    cairn_core::routes::worker::drain_fact_log_within(&orch, std::time::Duration::from_secs(3))
        .await;

    let fact = fact(&orch, row_id).await;
    assert_eq!(
        (fact.route_state.as_str(), fact.route_note.as_deref()),
        (
            cairn_core_base::storage::route_state::FAILED,
            Some("timeout")
        )
    );
    let journaled = firings(&orch).await;
    let [firing] = journaled.as_slice() else {
        panic!("one journaled delivery: {journaled:#?}");
    };
    assert_eq!(
        (firing.status.as_str(), firing.error.as_deref()),
        (
            "interrupted",
            Some("the dispatch timed out during this delivery")
        )
    );
    assert_eq!(route_messages_to(&orch, "devops").await, 1);

    let event = cairn_core::routes::worker::fact_row_uri(Some(PROJECT), row_id);
    let docs = build_thread_uri(PROJECT, &cairn_uri::ThreadHome::top("docs"));
    let reroute = json!({"event": event, "verdict": "reroute", "to": docs});
    let applied = label_as_devops(&orch, reroute.clone())
        .await
        .unwrap_or_else(|error| panic!("the interrupted delivery reroutes: {error}"));
    assert!(
        applied.contains(&format!("Delivered the original message to {docs}")),
        "{applied}"
    );
    label_as_devops(&orch, reroute).await.unwrap();
    let docs_messages = thread_messages(&orch)
        .await
        .into_iter()
        .filter(|(name, _, _)| name == "docs")
        .collect::<Vec<_>>();
    let [(_, _, body)] = docs_messages.as_slice() else {
        panic!("docs receives the original payload exactly once: {docs_messages:#?}");
    };
    assert!(body.contains(UNADDRESSED), "{body}");
    let journaled = firings(&orch).await[0].payload_text.clone().unwrap();
    assert!(
        journaled.contains("named no thread; this route judged it yours"),
        "the route's rendered message differs from the post: {journaled}"
    );
    assert!(
        body.ends_with(&journaled),
        "a reroute carries the message the route sent, not the source post: {body}"
    );
}
