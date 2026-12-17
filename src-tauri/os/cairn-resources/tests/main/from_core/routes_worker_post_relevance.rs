//! Moved from cairn-core `routes/worker_post_relevance_tests.rs`.

use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::decide_fixtures::{self};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::RowExt;
use cairn_core::models::{Post, PostRouting};
use cairn_core::routes::worker::post_relevance_testing::*;
use cairn_core::routes::worker::posts_testing::{agent, human};
use cairn_uri::build_thread_uri;
use serde_json::json;
use serde_json::Value;

/// `(recipient job, sender)` of every direct message the route did not write.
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

/// Acceptance 2, 3 (attribution) and 6: one admitted pick hears the post as
/// the route, queued, with the decision cited; nobody else hears anything the
/// route did not cause; and the post renders the attribution by reference.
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

    // Everyone else is reached exactly as they would be with no route: the
    // feed reader by its standing trigger, and nobody by anything new.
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

    // The post renders the attribution by reference to the firing.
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

    // The receiving thread declines through the decision-route feedback
    // surface, against this route's event.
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

/// Acceptance 2, the trigger clause: the same post naming the thread reaches
/// it by its mention, and the route is never asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_post_naming_the_thread_wakes_it_by_mention_and_asks_no_decision() {
    let (orch, server) = workspace(vec![]).await;
    let published = publish(
        &orch,
        Some("p"),
        &format!("{UNADDRESSED} cairn://p/cairn/devops"),
        human(),
    )
    .await;

    assert_eq!(published.fields()["addressed"], json!(true));
    assert_eq!(server.calls(), 0, "no decision was asked");
    assert_eq!(
        published.row.route_state,
        cairn_core::internal::storage::route_state::UNMATCHED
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

/// Acceptance 3: below threshold, refusal and provider error each deliver
/// nothing and journal one unrouted row, and the three rows differ.
#[tokio::test(flavor = "multi_thread")]
async fn each_non_admitted_outcome_journals_its_own_unrouted_row_and_delivers_nothing() {
    let mut journaled = Vec::new();
    for reply in [
        // devops at 0.4 normalizes to 0.33, under the native floor.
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

/// The acceptance criterion for enrolled outside agents: a client's message
/// to a live thread is stored under the client's address with its verified
/// appearance, wakes the thread as a peer (never as the operator, whatever
/// the client calls itself), and the write reports it item by item; an item
/// outside the profile fails alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_clients_message_wakes_the_thread_as_a_client_and_a_stray_item_fails_alone() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let thread = "cairn://p/cairn/devops/messages";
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

    // A thread's /messages is its session's inbox: each append is a direct
    // message to the session, as an agent's would be.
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

/// A reply to a client lands in its inbox without waking anything; the
/// client reads it there and a watch on the inbox returns it. Neither a
/// client nor any cc may ride on an inbox append.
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
        &reply(json!({"content": "x", "cc": ["cairn://p/cairn/devops"]})),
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
        cairn_core::messages::db::query_client_inbox(
            &orch.db.local,
            uri.rsplit('/').next().unwrap(),
            cairn_core::messages::db::InboxSide::Replies,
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
        assert_eq!(published.fields()["owningThread"], "cairn://p/cairn/docs");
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

/// Whatever spelling a client gives `cc`, `urgency` or `escalate`, no variant
/// reaches delivery: the item fails and nothing is sent.
#[tokio::test(flavor = "multi_thread")]
async fn no_spelling_of_a_forbidden_message_key_reaches_delivery() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let thread = "cairn://p/cairn/devops/messages";
    let variants = [
        ("URGENCY", json!("interrupt")),
        ("Urgency", json!("interrupt")),
        ("urgancy", json!("interrupt")),
        ("CC", json!(["cairn://p/cairn/general"])),
        ("Cc", json!(["cairn://p/cairn/general"])),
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
/// A client that holds only what it was minted with cannot post, and no
/// client may run, claim a run, or read storage; each is told why as a tool
/// result, not a 401.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_is_refused_outside_its_profile_with_a_tool_result() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let thread = "cairn://p/cairn/devops/messages";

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
        json!({"paths": ["cairn://p/cairn/devops"]}),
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

    // The single-resource read is held to the same targets as the batch read.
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
