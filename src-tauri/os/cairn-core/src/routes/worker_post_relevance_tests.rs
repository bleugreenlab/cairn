#![cfg_attr(not(test), allow(unused_imports, dead_code))]
pub use super::post_relevance_testing::*;
use super::posts_tests::{agent, human};
use super::*;
use crate::mcp::types::McpCallbackRequest;
use crate::messages::delivery::{append_thread_message, ThreadSender};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::decide_fixtures::{self, Scripted};
use cairn_uri::build_thread_uri;
use serde_json::json;
use std::sync::Arc;
/// The URI the route's deliveries name it by, which a thread mutes.
fn route_uri() -> String {
    cairn_uri::build_route_uri(ROUTE)
}
/// A workspace whose one decision offer is a logprobs chat server.
async fn logprobs_workspace(named: &[(&str, f64)]) -> (Orchestrator, Arc<Scripted>) {
    let (orch, scripted, _) = decide_fixtures::workspace_with_server(
        crate::credentials::CustomProtocol::OpenAiChatCompletions,
        None,
        "qwen3",
        vec![decide_fixtures::with_logprobs(), logprobs_reply(named)],
    )
    .await;
    install(&orch, true).await;
    (orch, scripted)
}
/// A chat reply whose first token's logprobs put [`distribution`]`(named)`
/// on the option labels (`A` for the first chartered thread, and so on).
fn logprobs_reply(named: &[(&str, f64)]) -> Value {
    let labelled: Vec<(String, f64)> = distribution(named)
        .iter()
        .enumerate()
        .map(|(index, (_, p))| (char::from(b'A' + index as u8).to_string(), *p))
        .collect();
    let (best, best_p) = labelled
        .iter()
        .cloned()
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap();
    json!({"model": "qwen3", "choices": [{
        "message": {"role": "assistant", "content": best},
        "logprobs": {"content": [{"token": best, "logprob": best_p.ln(), "top_logprobs":
            labelled.iter().map(|(token, p)| json!({"token": token, "logprob": p.ln()})).collect::<Vec<_>>()
        }]}
    }]})
}
/// A workspace post has no project, so there are no chartered threads to
/// choose among: it journals `unanswerable` and asks nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_workspace_post_is_unanswerable_without_asking() {
    let (orch, server) = workspace(vec![]).await;
    let published = publish(&orch, None, UNADDRESSED, human()).await;
    assert_eq!(server.calls(), 0);
    assert_nothing_delivered(&orch).await;
    let firings = firings(&orch).await;
    let [firing] = firings.as_slice() else {
        panic!("one unrouted row: {firings:#?}");
    };
    assert_eq!(
        (firing.status.as_str(), firing.drop_reason.as_deref()),
        ("dropped", Some("unrouted"))
    );
    let answers = &decision_record(firing)["answers"]["route"];
    assert_eq!(answers["outcome"], "unanswerable");
    assert!(
        answers["reason"]
            .as_str()
            .unwrap()
            .contains("belongs to no project"),
        "{answers}"
    );
    assert_eq!(published.row.project_id, None);
}
/// Acceptance 4: the floors are keyed by method. devops at 0.55 normalizes to
/// 0.5, over the native floor (0.4) and under the logprobs floor (0.6), so the
/// same probabilities deliver when measured natively and not by logprobs.
#[tokio::test(flavor = "multi_thread")]
async fn a_confidence_between_the_floors_delivers_under_native_and_not_under_logprobs() {
    let named = [("devops", 0.55)];
    let (native, server) = workspace(vec![choice_reply("devops", &named)]).await;
    let published = publish(&native, Some("p"), UNADDRESSED, human()).await;
    assert_eq!(server.calls(), 1);
    let devops = citation("devops", "0.55", "native");
    assert_eq!(
        thread_messages(&native).await,
        [(
            "devops".to_string(),
            SENDER.to_string(),
            delivered(&native, &devops, &published).await
        )]
    );

    let (logprobs, server) = logprobs_workspace(&named).await;
    let published = publish(&logprobs, Some("p"), UNADDRESSED, human()).await;
    assert_eq!(
        server.calls(),
        2,
        "the offer's logprobs probe, then the question"
    );
    assert_nothing_delivered(&logprobs).await;
    let (outcome, reason) = one_unrouted(&logprobs, &published).await;
    assert_eq!(outcome, "below_threshold");
    assert_eq!(
        reason,
        "'route' picked 'devops' with logprobs confidence 0.50, below the logprobs threshold 0.60"
    );
}
/// Acceptance 5: the route's message obeys a mute on its sender, the route,
/// and only that. A muted Posts feed governs feed wakes, not the route.
#[tokio::test(flavor = "multi_thread")]
async fn a_thread_that_muted_the_route_keeps_the_message_without_a_wake_and_a_feed_mute_does_not_silence_it(
) {
    let (orch, _) = workspace(vec![choice_reply("devops", &[("devops", 0.82)])]).await;
    cairn_attention::wakes::mute(
        &orch.db.local,
        &session("devops"),
        "peer",
        Some(&route_uri()),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    let published = publish(&orch, Some("p"), UNADDRESSED, human()).await;
    let devops = citation("devops", "0.82", "native");
    assert_eq!(
        thread_messages(&orch).await,
        [(
            "devops".to_string(),
            SENDER.to_string(),
            delivered(&orch, &devops, &published).await
        )],
        "the conversation record is kept"
    );
    assert!(
        directs_from(&orch, SENDER).await.is_empty(),
        "the muted route wakes nothing"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM attention_pushes WHERE recipient = ?1",
                (session("devops"),),
            )
            .await
            .unwrap(),
        Some(0),
        "no push reaches the thread that muted the route"
    );

    let (orch, _) = workspace(vec![choice_reply("devops", &[("devops", 0.82)])]).await;
    super::fixture::standing_triggers(&orch.db.local, &session("devops"), &format!("[{FEED}]"))
        .await;
    cairn_attention::wakes::mute(
        &orch.db.local,
        &session("devops"),
        "fact",
        Some(FEED),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    publish(&orch, Some("p"), UNADDRESSED, human()).await;
    assert_eq!(
        directs_from(&orch, SENDER).await,
        [(session("devops"), Some("queue".to_string()))],
        "a muted Posts feed does not mute the route"
    );
}
/// A child's post reaches its parent thread passively. The owner delivery
/// keeps the conversation record and a passive direct, dispatches no turn for
/// the idle thread, and is carried by the thread's next wake. A post the
/// classifier routes still wakes its thread at `queue`.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_delivery_rides_along_and_the_classified_delivery_wakes() {
    let (orch, _) = workspace(vec![choice_reply("devops", &[("devops", 0.82)])]).await;
    let db = &orch.db.local;
    db.execute_batch(
        "INSERT INTO issues(id,project_id,number,title,parent_thread_id,created_at,updated_at)
           VALUES('owned','p',42,'Owned','t-docs',1,1);
         UPDATE jobs SET status = 'idle' WHERE id = 'j-docs';
         UPDATE runs SET status = 'complete' WHERE id = 'r-docs';",
    )
    .await
    .unwrap();
    publish(
        &orch,
        Some("p"),
        UNADDRESSED,
        agent("cairn://p/cairn/42/1/builder"),
    )
    .await;
    publish(&orch, Some("p"), UNADDRESSED, human()).await;

    assert_eq!(
        thread_messages(&orch)
            .await
            .into_iter()
            .map(|(thread, _, _)| thread)
            .collect::<Vec<_>>(),
        ["devops", "docs"],
        "both deliveries keep their conversation record"
    );
    assert_eq!(
        directs_from(&orch, SENDER).await,
        [
            (session("devops"), Some("queue".to_string())),
            (session("docs"), Some("passive".to_string())),
        ]
    );
    let rousing = |job: String| async move {
        cairn_attention::push::has_pending_waking_live(db, &job)
            .await
            .unwrap()
    };
    assert!(
        rousing(session("devops")).await,
        "the classified post wakes"
    );
    assert!(
        !rousing(session("docs")).await,
        "the owner delivery is no reason to resume the idle thread"
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM turns WHERE job_id = ?1",
            (session("docs"),)
        )
        .await
        .unwrap(),
        Some(0),
        "no turn is dispatched"
    );
    let carried = cairn_attention::push::list_pending_live(db, &session("docs"))
        .await
        .unwrap();
    assert_eq!(
        carried
            .iter()
            .map(|push| push.wake.as_str())
            .collect::<Vec<_>>(),
        ["passive"],
        "the thread's next wake drains it"
    );
}
/// The funnel's other senders are unchanged: the operator's own message is
/// still the operator's turn, steering.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_message_to_a_thread_still_steers_as_the_operator() {
    let (orch, _) = workspace(vec![]).await;
    append_thread_message(
        &orch,
        &orch.db.local,
        "t-devops",
        ThreadSender::Operator { name: "external" },
        "Take a look at the release.",
        DeliveryUrgency::Steer,
    )
    .await
    .unwrap();
    assert_eq!(
        directs_from(&orch, "external").await,
        [(session("devops"), Some("steer".to_string()))]
    );
    assert_eq!(operator_pushes(&orch).await, 1);
}
/// A post row minted directly with `author` as given, for a URI form the
/// post write path would have canonicalized away.
async fn publish_minted(orch: &Orchestrator, author: &str) -> Published {
    let (principal, appearance) = human();
    let post = orch
        .db
        .local
        .create_post(crate::models::CreatePost {
            project_id: Some("p".into()),
            camp_id: None,
            title: Some("Release notes".into()),
            content: UNADDRESSED.into(),
            author: principal,
            appearance,
        })
        .await
        .unwrap();
    let uri = format!("cairn://posts/{}", post.id);
    let fields = BTreeMap::from([
        ("postUri".to_string(), json!(uri)),
        ("scope".to_string(), json!(PROJECT)),
        ("project".to_string(), json!(PROJECT)),
        ("title".to_string(), json!("Release notes")),
        ("mentions".to_string(), json!([])),
        ("addressed".to_string(), json!(false)),
        ("author".to_string(), json!(author)),
    ]);
    let id = crate::routes::mint(
        orch,
        crate::routes::Mint {
            fact: crate::routes::RouteFact {
                source: "post_created".into(),
                identity: uri.clone(),
                fields,
                origin: None,
                summary: Some("Release notes".into()),
                route_provenance: None,
            },
            record_ref: uri,
            record_id: Some(post.id.to_string()),
            project_id: Some("p"),
            presence: crate::routes::Presence::Away,
            actor_job_id: None,
        },
    )
    .await
    .unwrap()
    .expect("a post_created row");
    drain_fact_log(orch).await;
    let row = crate::storage::get_fact(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap();
    Published { post, row }
}
/// A route never hands a thread its own post. The author's thread is pick 1
/// of 2; it drops as `actor` and pick 2 is delivered, and the Playground
/// preview shows the drop. Homes are compared resolved, so the author's home
/// written as `cairn://p/CAIRN/devops` (a different string naming the same
/// thread) drops just the same.
#[tokio::test(flavor = "multi_thread")]
async fn the_authors_own_thread_is_dropped_as_actor_and_the_other_pick_delivered() {
    // devops 0.48 and docs 0.47 normalize to 0.42 and 0.41, both admitted.
    let tie = [("devops", 0.48), ("docs", 0.47)];
    for author in ["cairn://p/cairn/devops", "cairn://p/CAIRN/devops"] {
        let (orch, server) = workspace(vec![
            choice_reply("devops", &tie),
            choice_reply("devops", &tie),
        ])
        .await;
        let published = if author == "cairn://p/cairn/devops" {
            // Through the real write path, which stores the canonical form.
            publish(&orch, Some("p"), UNADDRESSED, agent(author)).await
        } else {
            publish_minted(&orch, author).await
        };
        assert_eq!(published.fields()["author"], author, "stored as written");
        assert_eq!(server.calls(), 1);

        let citations = format!(
            "{}, {}",
            citation("devops", "0.48", "native"),
            citation("docs", "0.47", "native")
        );
        assert_eq!(
            thread_messages(&orch).await,
            [(
                "docs".to_string(),
                SENDER.to_string(),
                delivered(&orch, &citations, &published).await
            )],
            "{author}: only the thread that did not write the post hears it"
        );
        let journal: Vec<_> = firings(&orch)
            .await
            .into_iter()
            .map(|firing| (firing.status, firing.drop_reason, firing.sink_ref))
            .collect();
        assert_eq!(
            journal,
            [
                (
                    "dropped".to_string(),
                    Some("actor".to_string()),
                    Some(build_thread_uri(
                        PROJECT,
                        &cairn_uri::ThreadHome::top("devops")
                    ))
                ),
                (
                    "fired".to_string(),
                    None,
                    Some(build_thread_uri(
                        PROJECT,
                        &cairn_uri::ThreadHome::top("docs")
                    ))
                ),
            ],
            "{author}"
        );
        let mut posts = vec![published.post.clone()];
        crate::posts::attach_routing(&orch, &mut posts).await;
        assert_eq!(
            posts[0].routing[0].citations,
            [citation("docs", "0.47", "native")],
            "the attribution cites only the delivered pick"
        );

        let definition = crate::routes::parse_definition(
            &shipped_route(),
            &crate::routes::FactRegistry::default(),
        )
        .unwrap();
        let hydrated = crate::routes::log::hydrate(&orch, &published.row)
            .await
            .unwrap();
        let preview = crate::routes::test_definition(
            &orch,
            &definition,
            hydrated.fact,
            hydrated.presence,
            crate::routes::RouteContext {
                project_id: Some("p"),
                project_path: None,
                event: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            preview.sink_previews[0]["targets"],
            json!([
                {"address": build_thread_uri(PROJECT, &cairn_uri::ThreadHome::top("devops")), "dropped": "actor",
                 "error": format!("{} wrote this fact, and a route never delivers a fact to its own actor", build_thread_uri(PROJECT, &cairn_uri::ThreadHome::top("devops")))},
                {"address": build_thread_uri(PROJECT, &cairn_uri::ThreadHome::top("docs"))},
            ]),
            "{author}: the Playground shows the drop as a drop"
        );
    }
}
/// On an install with no decide offer the shipped route still loads, the
/// editor shows the blocking diagnostic, a firing journals `unanswerable`,
/// and the feed still carries the post.
#[tokio::test(flavor = "multi_thread")]
async fn with_no_decide_offer_the_route_is_incomplete_and_the_feed_still_carries_the_post() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, true).await;
    let definition =
        crate::routes::parse_definition(&shipped_route(), &crate::routes::FactRegistry::default())
            .unwrap();
    let diagnostics =
        crate::routes::decision::route_decision_diagnostics(&orch, &definition, Some("p")).await;
    assert!(
        diagnostics.iter().any(|diagnostic| diagnostic.blocking),
        "{diagnostics:?}"
    );
    assert!(
        !shipped_route().contains("models"),
        "the workspace default applies"
    );

    let published = publish(&orch, Some("p"), UNADDRESSED, human()).await;
    assert_nothing_delivered(&orch).await;
    let (outcome, _) = one_unrouted(&orch, &published).await;
    assert_eq!(outcome, "unanswerable");
    assert!(
        woke(&published.row)
            .iter()
            .any(|(job, _)| *job == session("reader")),
        "{:?}",
        woke(&published.row)
    );
}
/// An enrolled outside agent, holding the correspondent profile and named
/// "operator" to try to pass as one, writes through the real dispatcher.
pub async fn client_request(
    orch: &Orchestrator,
    name: &str,
    correspond: bool,
    tool: &str,
    payload: Value,
) -> (McpCallbackRequest, String) {
    use crate::orchestrator::served_api::clients;
    let (client, _key) = clients::mint(&orch.db.local, name).await.unwrap();
    if correspond {
        clients::grant_correspondence(
            &orch.db.local,
            &client,
            cairn_common::authorization::AuthorityProvenance {
                issuer: "served_api_client".into(),
                decision_actor: None,
                appearance_snapshot: None,
                approver: None,
                request_uri: None,
                node_uri: None,
                rationale: None,
            },
        )
        .await
        .unwrap();
    }
    let mut request = McpCallbackRequest {
        tool: tool.into(),
        payload,
        ..Default::default()
    };
    crate::mcp::api_client::bind(
        &mut request,
        crate::mcp::api_client::origin(&client).unwrap(),
    );
    (
        request,
        cairn_attention::message_render::client_uri(&client.id),
    )
}
pub async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> crate::dispatch::DispatchOutput {
    let cursors = std::sync::Mutex::new(std::collections::HashMap::new());
    crate::dispatch::dispatch_tool(orch, request, &cursors)
        .await
        .into_inner()
}
/// Replies written in the same second are each read once, in write order,
/// across pages: the inbox cursor is write order, not the timestamp.
#[tokio::test(flavor = "multi_thread")]
async fn same_second_replies_are_each_read_once_across_pages() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    install(&orch, false).await;
    let (_, uri) = client_request(&orch, "dig", true, "read_batch", json!({})).await;
    let client_id = uri.rsplit('/').next().unwrap().to_string();
    // Ids that sort against write order, so the order cannot come from them.
    for (id, content) in [("c", "first"), ("b", "second"), ("a", "third")] {
        let direct = cairn_attention::direct::NewDirect {
            cause: crate::models::WakeCause::Addressed,
            id: id.into(),
            sender_run_id: None,
            sender_name: "devops".into(),
            content: content.into(),
            urgency: None,
            created_at: 100,
            recipients: Vec::new(),
            sender_client: None,
        };
        crate::messages::db::insert_client_reply(&orch.db.local, direct, &client_id)
            .await
            .unwrap();
    }
    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
        let (page, last) = crate::messages::db::query_client_inbox(
            &orch.db.local,
            &client_id,
            crate::messages::db::InboxSide::Replies,
            cursor,
            Some(1),
        )
        .await
        .unwrap();
        if page.is_empty() {
            break;
        }
        seen.extend(page.into_iter().map(|message| message.content));
        cursor = last;
    }
    assert_eq!(seen, ["first", "second", "third"]);
}
/// Whatever spelling a client gives `cc`, `urgency` or `escalate`, no variant
/// reaches delivery: the item fails and nothing is sent.
#[tokio::test(flavor = "multi_thread")]
async fn no_spelling_of_a_forbidden_message_key_reaches_delivery() {
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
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
    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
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
    for (n, target) in ["cairn://mcp/turso/tables", "cairn://websearch?q=cairn"]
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
