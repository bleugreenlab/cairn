use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
    VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::decision::DecisionNode;
use cairn_core::routes::dispatcher::testing::*;
use cairn_core::routes::dispatcher::*;
use cairn_core::routes::{
    decision::{self as decisions, DecisionRun},
    definition::SinkUrgency,
    ArgumentBinding, Bindable, Presence, RouteFact, RouteGraph, RouteSink,
};
use cairn_core::routes::{parse_definition, FactRegistry, RouteDefinition};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, SearchIndex};
use serde_json::Value;
use std::sync::Arc;
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};

fn definition(yaml: &str) -> RouteDefinition {
    parse_definition(yaml, &FactRegistry::default()).expect("valid route")
}

fn attention_fact(text: &str) -> RouteFact {
    RouteFact {
        source: "attention".into(),
        identity: "event:1".into(),
        fields: BTreeMap::from([("text".into(), Value::String(text.into()))]),
        origin: None,
        summary: Some(text.into()),
        route_provenance: None,
    }
}

fn external_authorship() -> cairn_core_base::issues::authorship::IssueAuthorship {
    let principal = PrincipalRef::External {
        provider: "telegram".into(),
        namespace: "channel_sender".into(),
        id: "sender-42".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::ChannelAllowlist,
        VerificationStatus::Verified,
        None,
        None,
        None,
        None,
        VerificationStrength::new("allowlist").unwrap(),
        41,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ChannelReply,
        Address::Channel {
            provider: "telegram".into(),
            conversation: "chat-7".into(),
            sender: "sender-42".into(),
            observed_alias: Some("Ada".into()),
        },
        verification,
        42,
        None,
    )
    .unwrap();
    cairn_core_base::issues::authorship::IssueAuthorship::new(
        principal.clone(),
        AppearanceSnapshot::new(principal, evidence, Vec::new(), None).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn response_transforms_preserve_the_exact_origin_snapshot() {
    let definition = definition(
            "name: Preserve origin\ndescription: transforms content only\nnodes:\n  - id: input\n    type: trigger\n    when: { fact: attention }\n  - id: transform\n    type: response\n    response: conveyor\n  - id: issue\n    type: sink\n    sink: { kind: issue, labels: [routed] }\nedges:\n  - { from: input, to: transform }\n  - { from: transform, to: issue }\n",
        );
    let graph = RouteGraph::new(&definition).unwrap();
    let mut fact = attention_fact("original");
    fact.origin = Some(external_authorship());
    let expected = fact.origin.clone();
    let run: RunResponse = &|_, _| -> ResponseFuture { Box::pin(async { Ok("rewritten".into()) }) };
    let walked = walk(&graph, &fact, Presence::Away, run, &never_decides, None).await;
    assert_eq!(text_of(&walked.deliveries[0].fields), "rewritten");
    assert_eq!(fact.origin, expected);
}

#[tokio::test]
async fn issue_sink_refuses_missing_origin_before_reading_mutable_fields() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, _) = orchestrator(temp.path(), &[]).await;
    let error = fire_issue_sink(&orch, &BTreeMap::new(), &[], None, None)
        .await
        .unwrap_err();
    assert_eq!(error, "issue sink requires typed origin authorship");
}

#[test]
fn message_targets_resolve_to_useful_canonical_history_refs() {
    assert_eq!(
        resolve_message_target("cairn://p/cairn/42").unwrap(),
        (
            MessageTarget::Stream {
                project: "cairn".into(),
                number: Some(42)
            },
            "cairn://p/cairn/42".into()
        )
    );
    assert_eq!(
        resolve_message_target("cairn://p/cairn/devops").unwrap(),
        (
            MessageTarget::Thread {
                project: "cairn".into(),
                home: cairn_uri::ThreadHome::top("devops")
            },
            "cairn://p/cairn/devops".into()
        )
    );
    assert!(resolve_message_target("cairn://p/cairn/42/messages").is_err());
    assert!(resolve_message_target("cairn://p/cairn/devops/messages").is_err());
}

fn never_decides(_: &DecisionNode, _: String) -> DecisionFuture {
    unreachable!("this route asks no decision")
}

fn answering(
    answer: cairn_core::models::decision::DecisionAnswer,
) -> impl Fn(&DecisionNode, String) -> DecisionFuture + Sync {
    move |decision: &DecisionNode, _input: String| -> DecisionFuture {
        let run = DecisionRun {
            asked: decision.clone(),
            result: Ok(cairn_core::models::decision::Decision {
                provider: "fixture".into(),
                model: "jev".into(),
                answers: vec![answer.clone()],
                prompt_tokens: None,
                usage: Default::default(),
            }),
        };
        Box::pin(async move { run })
    }
}

fn target_choice(pick: &str, confidence: f64) -> cairn_core::models::decision::DecisionAnswer {
    cairn_core::models::decision::DecisionAnswer::Choice {
        legal_mass: None,
        name: "target".into(),
        measured_by: cairn_core::models::decision::MeasuredBy::Native,
        pick: pick.into(),
        confidence: Some(confidence),
        probabilities: vec![],
    }
}

fn no_response() -> impl Fn(&str, Value) -> ResponseFuture + Sync {
    |_: &str, _: Value| -> ResponseFuture { Box::pin(async { Err("no responses".into()) }) }
}

#[tokio::test]
async fn fixture_a_delivers_to_the_admitted_pick_with_the_answers_in_its_fields() {
    let definition = definition(cairn_core::routes::definition::FIXTURE_A);
    let graph = RouteGraph::new(&definition).unwrap();
    let decide = answering(target_choice("cairn://p/cairn/34", 0.8));
    let walked = walk(
        &graph,
        &channel_fact("the build is red"),
        Presence::Away,
        &no_response(),
        &decide,
        None,
    )
    .await;
    assert!(walked.unrouted.is_empty());
    let [delivery] = walked.deliveries.as_slice() else {
        panic!("one delivery: {}", walked.deliveries.len());
    };
    assert_eq!(delivery.fields["answers.target.pick"], "cairn://p/cairn/34");
    assert_eq!(
        text_of(&delivery.fields),
        "the build is red",
        "a decision passes content on"
    );
    assert_eq!(delivery.transforms[0]["decision"], "pick");
    let bindings = Bindings {
        graph: &graph,
        fields: &delivery.fields,
        outputs: &walked.outputs,
    };
    let RouteSink::Message { target, .. } = delivery.sink else {
        panic!("a message sink");
    };
    assert_eq!(
        message_targets(&bindings, target),
        vec![TargetPlan::Deliver {
            target: MessageTarget::Stream {
                project: "cairn".into(),
                number: Some(34)
            },
            canonical: "cairn://p/cairn/34".into()
        }]
    );
    let edge = walked
        .edges
        .iter()
        .find(|edge| edge["from"] == "pick")
        .unwrap();
    assert_eq!(edge["taken"], true);
}

#[tokio::test]
async fn a_refusal_a_low_pick_and_an_unmatched_edge_set_route_nowhere() {
    let fixture = definition(cairn_core::routes::definition::FIXTURE_A);
    let narrowed = definition(&cairn_core::routes::definition::FIXTURE_A.replace(
        "when: { answers.target.outcome: admitted, answers.target.confidence: { gte: 0.6 } }",
        "when: { answers.target.pick: 'cairn://p/cairn/12' }",
    ));
    let refusal = cairn_core::models::decision::DecisionAnswer::Refusal {
        name: "target".into(),
        measured_by: cairn_core::models::decision::MeasuredBy::Native,
        reason: Some("policy".into()),
    };
    for (route, answer, outcome) in [
        (&fixture, refusal, "refused"),
        (
            &fixture,
            target_choice("cairn://p/cairn/34", 0.3),
            "below_threshold",
        ),
        (
            &narrowed,
            target_choice("cairn://p/cairn/34", 0.9),
            "admitted",
        ),
    ] {
        let graph = RouteGraph::new(route).unwrap();
        let decide = answering(answer);
        let walked = walk(
            &graph,
            &channel_fact("hello"),
            Presence::Away,
            &no_response(),
            &decide,
            None,
        )
        .await;
        assert!(
            walked.deliveries.is_empty(),
            "{outcome}: nothing is delivered"
        );
        let [unrouted] = walked.unrouted.as_slice() else {
            panic!("{outcome}: one unrouted decision");
        };
        assert_eq!(unrouted.node_id, "pick");
        assert_eq!(unrouted.input, "hello");
        assert_eq!(
            unrouted.history[0]["answers"]["target"]["outcome"], outcome,
            "{:?}",
            unrouted.history
        );
        let edge = walked
            .edges
            .iter()
            .find(|edge| edge["from"] == "pick")
            .unwrap();
        assert_eq!(edge["taken"], false);
        assert!(!edge["failures"].as_array().unwrap().is_empty(), "{edge}");
    }
}

#[test]
fn a_bound_list_fans_out_to_the_cap_and_drops_the_rest_by_name() {
    let definition = definition(cairn_core::routes::definition::FIXTURE_A);
    let graph = RouteGraph::new(&definition).unwrap();
    let addresses: Vec<Value> = (1..=MAX_TARGETS_PER_SINK + 2)
        .map(|number| Value::String(format!("cairn://p/cairn/{number}")))
        .chain([Value::String("not a uri".into())])
        .collect();
    let fields = BTreeMap::from([("answers.target.picks".to_string(), Value::Array(addresses))]);
    let outputs = HashMap::new();
    let bindings = Bindings {
        graph: &graph,
        fields: &fields,
        outputs: &outputs,
    };
    let plans = message_targets(
        &bindings,
        &Bindable::Bound(ArgumentBinding::Field {
            field: "answers.target.picks".into(),
        }),
    );
    let reasons: Vec<&str> = plans
        .iter()
        .map(|plan| match plan {
            TargetPlan::Deliver { .. } => "deliver",
            TargetPlan::SinkDrop(drop) => drop.reason,
        })
        .collect();
    assert_eq!(
        reasons.iter().filter(|r| **r == "deliver").count(),
        MAX_TARGETS_PER_SINK
    );
    assert_eq!(reasons.iter().filter(|r| **r == "fan_out_limit").count(), 3);
    let missing = message_targets(
        &bindings,
        &Bindable::Bound(ArgumentBinding::Field {
            field: "answers.target.addresses".into(),
        }),
    );
    assert!(matches!(
        missing.as_slice(),
        [TargetPlan::SinkDrop(SinkDrop {
            reason: "unbound_target",
            ..
        })]
    ));
}

#[tokio::test]
async fn two_branches_off_one_trigger_carry_their_own_content_to_their_own_sink() {
    let definition = definition(
            "name: Split\ndescription: condensed to the phone, full text to the stream\nnodes:\n  - id: thread\n    type: trigger\n    when: { fact: attention }\n  - id: condense\n    type: response\n    response: conveyor\n  - id: phone\n    type: sink\n    sink: { kind: channel, register: notify }\n  - id: stream\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/1' }\nedges:\n  - { from: thread, to: condense }\n  - { from: condense, to: phone }\n  - { from: thread, to: stream }\n",
        );
    let graph = RouteGraph::new(&definition).unwrap();
    let run: RunResponse = &|_response: &str, _args: Value| -> ResponseFuture {
        Box::pin(async { Ok("condensed".to_string()) })
    };

    let walked = walk(
        &graph,
        &attention_fact("the whole long message"),
        Presence::Away,
        run,
        &never_decides,
        None,
    )
    .await;

    let content = |node_id: &str| {
        let delivery = walked
            .deliveries
            .iter()
            .find(|delivery| delivery.node_id == node_id)
            .expect("sink was delivered to");
        (
            text_of(&delivery.fields).to_owned(),
            delivery.transforms.len(),
        )
    };
    assert_eq!(content("phone"), ("condensed".to_string(), 1));
    assert_eq!(content("stream"), ("the whole long message".to_string(), 0));
}

#[tokio::test]
async fn a_shared_prefix_runs_once_however_many_sinks_hang_off_it() {
    let definition = definition(
            "name: Fan out\ndescription: one condense, two deliveries\nnodes:\n  - id: thread\n    type: trigger\n    when: { fact: attention }\n  - id: condense\n    type: response\n    response: conveyor\n  - id: phone\n    type: sink\n    sink: { kind: channel, register: notify }\n  - id: stream\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/1' }\nedges:\n  - { from: thread, to: condense }\n  - { from: condense, to: phone }\n  - { from: condense, to: stream }\n",
        );
    let graph = RouteGraph::new(&definition).unwrap();
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let run: RunResponse = &|_response: &str, _args: Value| -> ResponseFuture {
        Box::pin(async { Ok("condensed".to_string()) })
    };
    let counted: RunResponse = &|response: &str, args: Value| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        run(response, args)
    };

    let walked = walk(
        &graph,
        &attention_fact("long"),
        Presence::Away,
        counted,
        &never_decides,
        None,
    )
    .await;
    assert_eq!(walked.deliveries.len(), 2);
    assert!(walked
        .deliveries
        .iter()
        .all(|delivery| text_of(&delivery.fields) == "condensed"));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failed_response_records_itself_and_passes_its_input_through() {
    let definition = definition(
            "name: Chain\ndescription: two steps\nnodes:\n  - id: thread\n    type: trigger\n    when: { fact: attention }\n  - id: first\n    type: response\n    response: broken\n  - id: second\n    type: response\n    response: conveyor\n    args:\n      text: { field: text }\n  - id: stream\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/1' }\nedges:\n  - { from: thread, to: first }\n  - { from: first, to: second }\n  - { from: second, to: stream }\n",
        );
    let graph = RouteGraph::new(&definition).unwrap();
    let seen: std::sync::Mutex<Vec<Value>> = std::sync::Mutex::new(Vec::new());
    let run: RunResponse = &|response: &str, args: Value| -> ResponseFuture {
        let response = response.to_owned();
        Box::pin(async move {
            match response.as_str() {
                "broken" => Err("backend unavailable".into()),
                _ => Ok(format!(
                    "summary of {}",
                    args["text"].as_str().unwrap_or("")
                )),
            }
        })
    };
    let recording: RunResponse = &|response: &str, args: Value| {
        seen.lock().unwrap().push(args.clone());
        run(response, args)
    };

    let walked = walk(
        &graph,
        &attention_fact("original"),
        Presence::Away,
        recording,
        &never_decides,
        None,
    )
    .await;
    assert_eq!(
        seen.lock().unwrap()[1]["text"],
        Value::String("original".into())
    );
    let delivery = &walked.deliveries[0];
    assert_eq!(text_of(&delivery.fields), "summary of original");
    assert_eq!(delivery.transforms.len(), 2);
    assert_eq!(
        delivery.transforms[0]["status"],
        Value::String("failed".into())
    );
    assert_eq!(delivery.transforms[1]["status"], Value::String("ok".into()));
}

#[tokio::test]
async fn only_the_branches_below_a_matching_trigger_are_walked() {
    let definition = definition(
            "name: Two triggers\ndescription: each with its own sink\nnodes:\n  - id: attention\n    type: trigger\n    when: { fact: attention }\n  - id: comment\n    type: trigger\n    when: { fact: github_comment }\n  - id: stream\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/1' }\n  - id: board\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/2' }\nedges:\n  - { from: attention, to: stream }\n  - { from: comment, to: board }\n",
        );
    let graph = RouteGraph::new(&definition).unwrap();
    let run: RunResponse =
        &|_: &str, _: Value| -> ResponseFuture { Box::pin(async { Ok(String::new()) }) };
    let walked = walk(
        &graph,
        &attention_fact("hello"),
        Presence::Away,
        run,
        &never_decides,
        None,
    )
    .await;
    assert_eq!(walked.deliveries.len(), 1);
}

async fn orchestrator(
    temp: &Path,
    routes: &[(&str, &str)],
) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
    let config = temp.join("config");
    std::fs::create_dir_all(config.join("routes")).unwrap();
    for (name, body) in routes {
        std::fs::write(config.join(format!("routes/{name}.yaml")), body).unwrap();
    }
    let db = Arc::new(
        migrated_test_db(&format!(
            "route-{}.db",
            temp.file_name().unwrap().to_string_lossy()
        ))
        .await,
    );
    let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    (orch, db)
}

fn message_route(name: &str, extra: &str) -> String {
    format!("name: {name}\ndescription: Routes a thread update into an issue stream\nnodes:\n  - id: thread\n    type: trigger\n    when: {{ fact: attention }}\n  - id: stream\n    type: sink\n    sink: {{ kind: message, target: 'cairn://p/cairn/42' }}\nedges:\n  - {{ from: thread, to: stream }}\n{extra}")
}

#[tokio::test]
async fn message_sink_uses_normal_issue_stream_and_records_route_authorship() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(
        temp.path(),
        &[("message-test", &message_route("Message test", ""))],
    )
    .await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();

    dispatch(
        &orch,
        attention_fact("routed update"),
        Presence::Away,
        RouteContext {
            project_id: Some("p"),
            project_path: None,
            event: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
            db.query_text(
                "SELECT sender_name || ':' || content FROM messages WHERE channel_type = 'issue' AND channel_id = 'cairn/42'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("route:message-test:routed update")
        );
    let firing = cairn_core_base::storage::list_route_firings(&db, "workspace", "message-test", 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(firing.status, "fired");
    assert_eq!(firing.sink_ref.as_deref(), Some("cairn://p/cairn/42"));
    assert_eq!(firing.fact_summary.as_deref(), Some("routed update"));
    assert_eq!(firing.payload_text.as_deref(), Some("routed update"));
}

#[tokio::test]
async fn every_sink_journals_its_own_row_for_the_path_that_reached_it() {
    let temp = tempfile::tempdir().unwrap();
    let route = "name: Split\ndescription: one branch transformed, one not\nnodes:\n  - id: thread\n    type: trigger\n    when: { fact: attention }\n  - id: condense\n    type: response\n    response: conveyor\n  - id: transformed\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/42' }\n  - id: verbatim\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/43' }\nedges:\n  - { from: thread, to: condense }\n  - { from: condense, to: transformed }\n  - { from: thread, to: verbatim }\n";
    let (orch, db) = orchestrator(temp.path(), &[("split", route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    db.execute_batch(
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES('i2', 'p', 43, 'Second', 'active', 1, 1);",
    )
    .await
    .unwrap();

    dispatch(
        &orch,
        attention_fact("routed update"),
        Presence::Away,
        RouteContext {
            project_id: Some("p"),
            project_path: None,
            event: None,
        },
    )
    .await
    .unwrap();

    let firings = cairn_core_base::storage::list_route_firings(&db, "workspace", "split", 10)
        .await
        .unwrap();
    assert_eq!(firings.len(), 2, "one row per delivery");
    let row = |target: &str| {
        firings
            .iter()
            .find(|firing| firing.sink_ref.as_deref() == Some(target))
            .unwrap_or_else(|| panic!("a row for {target}"))
    };
    assert!(row("cairn://p/cairn/42")
        .transforms_json
        .as_deref()
        .unwrap()
        .contains("conveyor"));
    assert_eq!(
        row("cairn://p/cairn/43").transforms_json.as_deref(),
        Some("[]")
    );
}

#[tokio::test]
async fn a_deduped_firing_still_says_what_the_fact_was() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(
        temp.path(),
        &[(
            "dedupe-test",
            &message_route("Dedupe test", "dedupe: 10m\n"),
        )],
    )
    .await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let context = || RouteContext {
        project_id: Some("p"),
        project_path: None,
        event: None,
    };

    dispatch(
        &orch,
        attention_fact("routed update"),
        Presence::Away,
        context(),
    )
    .await
    .unwrap();
    dispatch(
        &orch,
        attention_fact("routed update"),
        Presence::Away,
        context(),
    )
    .await
    .unwrap();

    let dropped = cairn_core_base::storage::list_route_firings(&db, "workspace", "dedupe-test", 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        (dropped.status.as_str(), dropped.drop_reason.as_deref()),
        ("dropped", Some("dedupe"))
    );
    assert_eq!(dropped.fact_summary.as_deref(), Some("routed update"));
    assert_eq!(
        dropped.payload_text, None,
        "a firing that never reached its sink carried no payload"
    );
}

#[tokio::test]
async fn dedupe_records_one_drop_however_many_sinks_the_route_has() {
    let temp = tempfile::tempdir().unwrap();
    let route = "name: Two sinks\ndescription: both deduped together\nnodes:\n  - id: thread\n    type: trigger\n    when: { fact: attention }\n  - id: first\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/42' }\n  - id: second\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/43' }\nedges:\n  - { from: thread, to: first }\n  - { from: thread, to: second }\ndedupe: 10m\n";
    let (orch, db) = orchestrator(temp.path(), &[("two-sinks", route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    db.execute_batch(
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES('i2', 'p', 43, 'Second', 'active', 1, 1);",
    )
    .await
    .unwrap();
    let context = || RouteContext {
        project_id: Some("p"),
        project_path: None,
        event: None,
    };

    dispatch(&orch, attention_fact("update"), Presence::Away, context())
        .await
        .unwrap();
    dispatch(&orch, attention_fact("update"), Presence::Away, context())
        .await
        .unwrap();

    let firings = cairn_core_base::storage::list_route_firings(&db, "workspace", "two-sinks", 10)
        .await
        .unwrap();
    assert_eq!(
        firings.iter().filter(|f| f.status == "dropped").count(),
        1,
        "the fact reached no sink, so the drop is recorded once"
    );
    assert_eq!(firings.iter().filter(|f| f.status == "fired").count(), 2);
}

#[tokio::test]
async fn route_provenance_prevents_sink_reentry() {
    let temp = tempfile::tempdir().unwrap();
    let route = "name: loop\ndescription: guard\nnodes:\n  - id: attention\n    type: trigger\n    when: { fact: attention }\n  - id: out\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn' }\nedges:\n  - { from: attention, to: out }\n";
    let (orch, db) = orchestrator(temp.path(), &[("loop", route)]).await;
    dispatch(
        &orch,
        RouteFact {
            source: "attention".into(),
            identity: "route-produced".into(),
            fields: BTreeMap::new(),
            origin: None,
            summary: None,
            route_provenance: Some("origin".into()),
        },
        Presence::Away,
        RouteContext {
            project_id: None,
            project_path: None,
            event: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM route_firings", ())
            .await
            .unwrap(),
        Some(0)
    );
}

fn body_route(body: Option<&str>) -> String {
    let sink = "kind: message, target: 'cairn://p/cairn/42'";
    let body = body
        .map(|body| format!(", body: {}", serde_json::to_string(body).unwrap()))
        .unwrap_or_default();
    format!("name: Body\ndescription: deterministic text\nnodes:\n  - {{ id: input, type: trigger, when: {{ fact: attention }} }}\n  - {{ id: out, type: sink, sink: {{ {sink}{body} }} }}\nedges:\n  - {{ from: input, to: out }}\n")
}

#[tokio::test]
async fn sink_body_templates_live_preview_and_journal_agree() {
    let temp = tempfile::tempdir().unwrap();
    let route = body_route(Some("Via {{text}}."));
    let (orch, db) = orchestrator(temp.path(), &[("body", &route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let preview = test_definition(
        &orch,
        &definition(&route),
        attention_fact("hello {{literal}}"),
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap();
    assert_eq!(preview.sink_previews[0]["text"], "Via hello {{literal}}.");
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM route_firings", ())
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM messages", ())
            .await
            .unwrap(),
        Some(0)
    );
    dispatch(
        &orch,
        attention_fact("hello {{literal}}"),
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap();
    assert_eq!(
        issue_messages(&orch, 42).await.as_deref(),
        Some("route:body:Via hello {{literal}}.")
    );
    let firings = cairn_core_base::storage::list_route_firings(&db, "workspace", "body", 10)
        .await
        .unwrap();
    assert_eq!(firings.len(), 1);
    assert_eq!(firings[0].status, "fired");
    assert_eq!(
        firings[0].payload_text.as_deref(),
        Some("Via hello {{literal}}.")
    );
}

#[tokio::test]
async fn sink_body_templates_unbound_drop_before_delivery_and_preview_has_no_payload() {
    for empty_list in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let route = body_route(Some("Before {{text}} after"));
        let (orch, db) = orchestrator(temp.path(), &[("body", &route)]).await;
        db.execute_batch(PROJECT_FIXTURE).await.unwrap();
        let mut fact = attention_fact("upstream must never leak");
        if empty_list {
            fact.fields.insert("text".into(), serde_json::json!([]));
        } else {
            fact.fields.remove("text");
        }
        let preview = test_definition(
            &orch,
            &definition(&route),
            fact.clone(),
            Presence::Away,
            in_project(),
        )
        .await
        .unwrap();
        assert_eq!(preview.sink_previews[0]["dropped"], "unbound_template");
        assert_eq!(preview.sink_previews[0]["error"], "text");
        assert!(preview.sink_previews[0].get("text").is_none());
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM route_firings", ())
                .await
                .unwrap(),
            Some(0)
        );
        dispatch(&orch, fact, Presence::Away, in_project())
            .await
            .unwrap();
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM messages", ())
                .await
                .unwrap(),
            Some(0),
            "no message delivery"
        );
        let firings = cairn_core_base::storage::list_route_firings(&db, "workspace", "body", 10)
            .await
            .unwrap();
        assert_eq!(firings.len(), 1);
        assert_eq!(firings[0].status, "dropped");
        assert_eq!(firings[0].drop_reason.as_deref(), Some("unbound_template"));
        assert_eq!(firings[0].error.as_deref(), Some("text"));
        assert_eq!(firings[0].payload_text, None);
    }
}

#[tokio::test]
async fn sink_body_templates_name_the_fact_log_row_they_deliver_for() {
    let temp = tempfile::tempdir().unwrap();
    let route = body_route(Some("Re {{event}}"));
    let (orch, db) = orchestrator(temp.path(), &[("body", &route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let fact = attention_fact("hello");
    let (id, uri) = logged(&orch, &fact, Some("p")).await;
    assert_eq!(uri, format!("cairn://p/cairn/events/{id}"));
    let expected = format!("Re {uri}");

    dispatch(&orch, fact, Presence::Away, at_event(Some("p"), id, &uri))
        .await
        .unwrap();
    assert_eq!(
        issue_messages(&orch, 42).await,
        Some(format!("route:body:{expected}"))
    );
    let firings = cairn_core_base::storage::list_firings_for_fact(&db, id)
        .await
        .unwrap();
    let [firing] = firings.as_slice() else {
        panic!("one firing joins the row: {firings:?}");
    };
    assert_eq!(firing.status, "fired");
    assert_eq!(firing.payload_text.as_deref(), Some(expected.as_str()));
}

#[tokio::test]
async fn a_project_less_row_is_named_by_its_workspace_uri() {
    let temp = tempfile::tempdir().unwrap();
    let route = body_route(Some("Re {{event}}"));
    let (orch, db) = orchestrator(temp.path(), &[("body", &route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let fact = attention_fact("hello");
    let (id, uri) = logged(&orch, &fact, None).await;
    assert_eq!(uri, format!("cairn://routes/events/{id}"));
    dispatch(&orch, fact, Presence::Away, at_event(None, id, &uri))
        .await
        .unwrap();
    assert_eq!(
        issue_messages(&orch, 42).await,
        Some(format!("route:body:Re {uri}"))
    );
}

#[tokio::test]
async fn the_dry_run_binds_the_sample_row_or_a_marked_placeholder() {
    let temp = tempfile::tempdir().unwrap();
    let route = body_route(Some("Re {{event}}"));
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let fact = attention_fact("hello");
    let (id, uri) = logged(&orch, &fact, Some("p")).await;

    let sampled = test_definition(
        &orch,
        &definition(&route),
        fact.clone(),
        Presence::Away,
        at_event(Some("p"), id, &uri),
    )
    .await
    .unwrap();
    let preview = &sampled.sink_previews[0];
    assert_eq!(preview["text"], format!("Re {uri}"));
    assert!(preview.get("note").is_none(), "{preview}");

    let rowless = test_definition(
        &orch,
        &definition(&route),
        fact,
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap();
    let preview = &rowless.sink_previews[0];
    assert!(preview.get("dropped").is_none(), "{preview}");
    assert_eq!(preview["text"], format!("Re {EVENT_PLACEHOLDER}"));
    assert!(
        preview["note"]
            .as_str()
            .is_some_and(|note| note.contains("no fact log row")),
        "{preview}"
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM route_firings", ())
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test]
async fn sink_body_templates_rendered_empty_keeps_legacy_empty_content_path() {
    let temp = tempfile::tempdir().unwrap();
    let upstream = body_route(None);
    let template = body_route(Some("{{text}}"));
    let (orch, db) = orchestrator(
        temp.path(),
        &[("upstream", &upstream), ("template", &template)],
    )
    .await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    dispatch(&orch, attention_fact(""), Presence::Away, in_project())
        .await
        .unwrap();
    let legacy = cairn_core_base::storage::list_route_firings(&db, "workspace", "upstream", 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let rendered = cairn_core_base::storage::list_route_firings(&db, "workspace", "template", 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(rendered.status, legacy.status);
    assert_eq!(rendered.drop_reason, legacy.drop_reason);
    assert_eq!(rendered.error, legacy.error);
    assert_eq!(rendered.payload_text, legacy.payload_text);
    assert_ne!(rendered.drop_reason.as_deref(), Some("unbound_template"));
}

#[tokio::test]
async fn sink_body_templates_render_transformed_text_and_projected_provenance() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, _) = orchestrator(temp.path(), &[]).await;
    let template = "Routed to {{answers.thread.citations}}.\nVia {{conversationLabel}} from {{senderLabel}}. If this isn't yours, say so.\n{{text}}";
    let route = body_route(Some(template));
    let definition = definition(&body_route(None));
    let graph = RouteGraph::new(&definition).unwrap();
    let sink: RouteSink = serde_json::from_value(
        serde_json::json!({"kind":"message","target":"cairn://p/cairn/42","body":template}),
    )
    .unwrap();
    let fields = BTreeMap::from([
        (
            "text".into(),
            serde_json::json!("transformed producer text"),
        ),
        (
            "conversationLabel".into(),
            serde_json::json!("Ops · Telegram"),
        ),
        ("senderLabel".into(), serde_json::json!("operator")),
        (
            "answers.thread.citations".into(),
            serde_json::json!([
                "devops (0.82, native, rev 1a2b3c4d5e6f)",
                "execution (0.61, native, rev 9f8e7d6c5b4a)"
            ]),
        ),
    ]);
    let outputs = HashMap::new();
    let bindings = Bindings {
        graph: &graph,
        fields: &fields,
        outputs: &outputs,
    };
    let delivery = Delivery {
        node_id: "out",
        sink: &sink,
        fields: fields.clone(),
        transforms: Vec::new(),
    };
    let fact = RouteFact {
        source: "channel_message".into(),
        identity: "channel-message:preview".into(),
        fields: fields.clone(),
        origin: None,
        summary: None,
        route_provenance: None,
    };
    let preview = sink_preview(&orch, &delivery, &bindings, &fact).await;
    assert_eq!(preview["text"], "Routed to devops (0.82, native, rev 1a2b3c4d5e6f), execution (0.61, native, rev 9f8e7d6c5b4a).\nVia Ops · Telegram from operator. If this isn't yours, say so.\ntransformed producer text");
    assert!(route.contains("body:"));
}

#[test]
fn sink_body_templates_render_actual_decision_presentations() {
    use cairn_core::internal::orchestrator::decide::DecisionFailure;
    use cairn_core::models::decision::{
        Decision, DecisionAnswer, DecisionOption, DecisionQuestion, MeasuredBy, OptionProbability,
        QuestionKind, Thresholds,
    };
    let mut question = DecisionQuestion::choice(
        "thread",
        "Which thread?",
        vec![
            DecisionOption::new("execution", None),
            DecisionOption::new("devops", None),
        ],
    );
    if let QuestionKind::Choice { options, top_k, .. } = &mut question.kind {
        *top_k = Some(2);
        options[0].revision = Some("9f8e7d6c5b4a".into());
        options[1].revision = Some("1a2b3c4d5e6f".into());
    }
    let asked = DecisionNode {
        questions: vec![question],
        models: None,
        thresholds: Thresholds {
            native: Some(0.5),
            logprobs: None,
        },
    };
    let answered = |answer| {
        Ok(Decision {
            provider: "custom:x".into(),
            model: "jev".into(),
            answers: vec![answer],
            prompt_tokens: None,
            usage: Default::default(),
        })
    };
    let choice = |confidence, probability| {
        answered(DecisionAnswer::Choice {
            legal_mass: None,
            name: "thread".into(),
            measured_by: MeasuredBy::Native,
            pick: "devops".into(),
            confidence: Some(confidence),
            probabilities: vec![
                OptionProbability {
                    value: "execution".into(),
                    probability: 0.61,
                },
                OptionProbability {
                    value: "devops".into(),
                    probability,
                },
            ],
        })
    };
    let render = |template: &str, result: &Result<Decision, DecisionFailure>, native| {
        let mut asked = asked.clone();
        asked.thresholds.native = Some(native);
        let fields = decisions::answer_fields(&decisions::outcomes(&asked, result));
        let sink = RouteSink::Message {
            target: Bindable::Fixed("cairn://p/cairn/42".into()),
            body: Some(template.into()),
            urgency: SinkUrgency::Queue,
        };
        prepare_sink_text(&sink, &fields).map(|text| text.text)
    };
    assert_eq!(render("Routed to {{answers.thread.citations}}.", &choice(0.82, 0.82), 0.2).unwrap(),
            "Routed to devops (0.82, native, rev 1a2b3c4d5e6f), execution (0.61, native, rev 9f8e7d6c5b4a).");
    let mut low = choice(0.41, 0.41);
    if let Ok(result) = &mut low {
        if let DecisionAnswer::Choice { probabilities, .. } = &mut result.answers[0] {
            probabilities[0].probability = 0.2;
        }
    }
    assert_eq!(render("No thread claimed this (closest: {{answers.thread.citation}}). Start with @thread or #channel to route it.", &low, 0.5).unwrap(),
            "No thread claimed this (closest: devops (0.41, native, rev 1a2b3c4d5e6f)). Start with @thread or #channel to route it.");
    assert_eq!(
        render("Routed to {{answers.thread.citations}}.", &low, 0.5)
            .unwrap_err()
            .name,
        "answers.thread.citations"
    );
    for (result, reason) in [
        (
            answered(DecisionAnswer::Refusal {
                name: "thread".into(),
                measured_by: MeasuredBy::Native,
                reason: Some(" policy text ".into()),
            }),
            " policy text ",
        ),
        (
            answered(DecisionAnswer::Refusal {
                name: "thread".into(),
                measured_by: MeasuredBy::Native,
                reason: None,
            }),
            "the model refused to answer 'thread'",
        ),
        (
            Err(DecisionFailure::Unanswerable("no suitable offer".into())),
            "no suitable offer",
        ),
        (
            Err(DecisionFailure::Failed("provider failed".into())),
            "provider failed",
        ),
    ] {
        assert_eq!(render("Routing is unavailable: {{answers.thread.reason}}. Start with @thread or #channel to route it.", &result, 0.5).unwrap(),
                format!("Routing is unavailable: {reason}. Start with @thread or #channel to route it."));
    }
}

#[tokio::test]
async fn sink_body_templates_use_response_output_instead_of_original_fact_text() {
    let route = body_route(Some("Via {{text}}."))
        .replace(
            "  - { id: out,",
            "  - { id: transform, type: response, response: conveyor }\n  - { id: out,",
        )
        .replace(
            "  - { from: input, to: out }",
            "  - { from: input, to: transform }\n  - { from: transform, to: out }",
        );
    let definition = definition(&route);
    let graph = RouteGraph::new(&definition).unwrap();
    let fact = attention_fact("original text");
    let run: RunResponse =
        &|_, _| -> ResponseFuture { Box::pin(async { Ok("transformed producer text".into()) }) };
    let walked = walk(&graph, &fact, Presence::Away, run, &never_decides, None).await;
    assert_eq!(walked.deliveries.len(), 1);
    let delivery = &walked.deliveries[0];
    assert_eq!(
        prepare_sink_text(delivery.sink, &delivery.fields)
            .unwrap()
            .text,
        "Via transformed producer text."
    );
}

#[tokio::test]
async fn sink_body_templates_keep_prepared_payload_on_address_drops() {
    let temp = tempfile::tempdir().unwrap();
    let route = body_route(Some("Prepared {{text}}")).replace(
        "target: 'cairn://p/cairn/42'",
        "target: { field: detailUri }",
    );
    let (orch, db) = orchestrator(temp.path(), &[("body", &route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let fact = attention_fact("content");
    let previews = test_definition(
        &orch,
        &definition(&route),
        fact.clone(),
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap()
    .sink_previews;
    assert_eq!(previews[0]["text"], "Prepared content");
    dispatch(&orch, fact, Presence::Away, in_project())
        .await
        .unwrap();
    let firings = cairn_core_base::storage::list_route_firings(&db, "workspace", "body", 10)
        .await
        .unwrap();
    assert_eq!(firings.len(), 1);
    assert_eq!(firings[0].status, "dropped");
    assert_eq!(firings[0].drop_reason.as_deref(), Some("unbound_target"));
    assert_eq!(firings[0].payload_text.as_deref(), Some("Prepared content"));
}

#[tokio::test]
async fn sink_body_templates_message_fanout_delivers_one_prepared_body_per_target() {
    let temp = tempfile::tempdir().unwrap();
    let route = body_route(Some("Prepared {{text}}")).replace(
        "target: 'cairn://p/cairn/42'",
        "target: { field: detailUri }",
    );
    let (orch, db) = orchestrator(temp.path(), &[("body", &route)]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    db.execute_batch("INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES('i43', 'p', 43, 'Second', 'active', 1, 1);").await.unwrap();
    let mut fact = attention_fact("{{text}}");
    fact.fields.insert(
        "detailUri".into(),
        serde_json::json!(["cairn://p/cairn/42", "cairn://p/cairn/43"]),
    );
    dispatch(&orch, fact, Presence::Away, in_project())
        .await
        .unwrap();
    for number in [42, 43] {
        assert_eq!(
            issue_messages(&orch, number).await.as_deref(),
            Some("route:body:Prepared {{text}}")
        );
    }
    let firings = cairn_core_base::storage::list_route_firings(&db, "workspace", "body", 10)
        .await
        .unwrap();
    assert_eq!(firings.len(), 2);
    assert!(firings
        .iter()
        .all(|f| f.status == "fired" && f.payload_text.as_deref() == Some("Prepared {{text}}")));
}

#[tokio::test(flavor = "multi_thread")]
async fn sink_body_templates_sourced_probability_absent_drops_message_sink() {
    let route = cairn_core::routes::definition::FIXTURE_B.replace(
        "kind: message, target:",
        "kind: message, body: 'Probability {{answers.thread.probability.devops}}', target:",
    );
    let (orch, server) = deciding_workspace(
        vec![choice_reply("thread", "docs", &[("docs", 1.0)])],
        &[("body", &route)],
    )
    .await;
    orch.db.local.execute_batch("INSERT INTO threads(id, project_id, name, jurisdiction, status, attention, created_at, updated_at) VALUES
            ('t-devops', 'p', 'devops', 'Builds.', 'active', 'none', 1, 1),
            ('t-docs', 'p', 'docs', 'Documentation.', 'active', 'none', 1, 1);").await.unwrap();
    dispatch(&orch, channel_fact("content"), Presence::Away, in_project())
        .await
        .unwrap();
    assert_eq!(server.calls(), 1);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM messages", ())
            .await
            .unwrap(),
        Some(0)
    );
    let firings =
        cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", "body", 10)
            .await
            .unwrap();
    assert_eq!(firings.len(), 2);
    assert!(firings.iter().any(|f| f.sink_kind == "message"));
    assert!(firings.iter().any(|f| f.sink_kind == "channel"));
    for firing in firings {
        assert_eq!(firing.status, "dropped");
        if firing.sink_kind == "channel" {
            assert_eq!(firing.drop_reason.as_deref(), Some(RETIRED_CHANNEL_SINK));
            continue;
        }
        assert_eq!(firing.drop_reason.as_deref(), Some("unbound_template"));
        assert_eq!(
            firing.error.as_deref(),
            Some("answers.thread.probability.devops")
        );
        assert_eq!(firing.payload_text, None);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sink_body_templates_below_threshold_journals_unbound_message_citations() {
    let route = cairn_core::routes::definition::FIXTURE_B
        .replace(
            "    input: { field: text }",
            "    input: { field: text }\n    thresholds: { native: 0.6 }",
        )
        .replace(
            "kind: message, target:",
            "kind: message, body: 'Routed to {{answers.thread.citations}}.', target:",
        )
        .replace(
            "from: pick, to: deliver, when: { answers.thread.outcome: admitted }",
            "from: pick, to: deliver, when: { answers.thread.outcome: below_threshold }",
        );
    let (orch, server) = deciding_workspace(
        vec![choice_reply(
            "thread",
            "devops",
            &[("devops", 0.41), ("docs", 0.2)],
        )],
        &[("body", &route)],
    )
    .await;
    orch.db.local.execute_batch("INSERT INTO threads(id, project_id, name, jurisdiction, status, attention, created_at, updated_at) VALUES
            ('t-devops', 'p', 'devops', 'Builds.', 'active', 'none', 1, 1),
            ('t-docs', 'p', 'docs', 'Documentation.', 'active', 'none', 1, 1);").await.unwrap();
    dispatch(&orch, channel_fact("content"), Presence::Away, in_project())
        .await
        .unwrap();
    assert_eq!(server.calls(), 1);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM messages", ())
            .await
            .unwrap(),
        Some(0)
    );
    let firings =
        cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", "body", 10)
            .await
            .unwrap();
    assert_eq!(firings.len(), 2);
    assert!(firings.iter().any(|f| f.sink_kind == "message"));
    assert!(firings.iter().any(|f| f.sink_kind == "channel"));
    for firing in firings {
        assert_eq!(firing.status, "dropped");
        if firing.sink_kind == "channel" {
            assert_eq!(firing.drop_reason.as_deref(), Some(RETIRED_CHANNEL_SINK));
            continue;
        }
        assert_eq!(firing.drop_reason.as_deref(), Some("unbound_template"));
        assert_eq!(firing.error.as_deref(), Some("answers.thread.citations"));
        assert_eq!(firing.payload_text, None);
    }
}

#[tokio::test]
async fn test_definition_previews_without_delivering_or_journaling() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    db.execute_batch(PROJECT_FIXTURE).await.unwrap();
    let draft = definition(&message_route("Dry run", ""));

    let result = test_definition(
        &orch,
        &draft,
        attention_fact("preview only"),
        Presence::Away,
        RouteContext {
            project_id: Some("p"),
            project_path: None,
            event: None,
        },
    )
    .await
    .unwrap();

    assert!(result.matched);
    assert_eq!(result.sink_previews.len(), 1);
    assert_eq!(result.sink_previews[0]["text"], "preview only");
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM messages", ())
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM route_firings", ())
            .await
            .unwrap(),
        Some(0)
    );
}

async fn issue_messages(orch: &Orchestrator, number: i32) -> Option<String> {
    orch.db
            .local
            .query_opt_text(
                "SELECT sender_name || ':' || content FROM messages WHERE channel_type = 'issue' AND channel_id = ?1",
                (format!("cairn/{number}"),),
            )
            .await
            .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn fixture_a_fires_to_the_picked_issue_through_the_real_decide() {
    let (orch, server) = deciding_workspace(
        vec![choice_reply(
            "target",
            "cairn://p/cairn/34",
            &[("cairn://p/cairn/12", 0.05), ("cairn://p/cairn/34", 0.95)],
        )],
        &[("pick-issue", cairn_core::routes::definition::FIXTURE_A)],
    )
    .await;
    dispatch(
        &orch,
        channel_fact("the build is red"),
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap();
    assert_eq!(server.calls(), 1, "one decision, asked once");
    assert_eq!(
        issue_messages(&orch, 34).await.as_deref(),
        Some("route:pick-issue:the build is red")
    );
    assert_eq!(issue_messages(&orch, 12).await, None);
    let firing =
        cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", "pick-issue", 5)
            .await
            .unwrap();
    let [firing] = firing.as_slice() else {
        panic!("one firing: {firing:?}");
    };
    assert_eq!(firing.status, "fired");
    assert_eq!(firing.sink_ref.as_deref(), Some("cairn://p/cairn/34"));
    assert!(firing
        .transforms_json
        .as_deref()
        .unwrap()
        .contains("\"outcome\":\"admitted\""));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_decision_delivers_nothing_and_journals_one_unrouted_row() {
    let (orch, _) = deciding_workspace(
        vec![serde_json::json!({
            "model": "typesafe-ai/jev",
            "answers": [{"type": "refusal", "name": "target"}],
            "usage": {"input_tokens": 30, "output_tokens": 0}
        })],
        &[("pick-issue", cairn_core::routes::definition::FIXTURE_A)],
    )
    .await;
    dispatch(&orch, channel_fact("hello"), Presence::Away, in_project())
        .await
        .unwrap();
    assert_eq!(issue_messages(&orch, 34).await, None);
    assert_eq!(issue_messages(&orch, 12).await, None);
    let firings =
        cairn_core_base::storage::list_route_firings(&orch.db.local, "workspace", "pick-issue", 5)
            .await
            .unwrap();
    let [row] = firings.as_slice() else {
        panic!("one row: {firings:?}");
    };
    assert_eq!(
        (
            row.status.as_str(),
            row.drop_reason.as_deref(),
            row.sink_kind.as_str(),
            row.sink_ref.as_deref()
        ),
        ("dropped", Some("unrouted"), "decision", Some("pick"))
    );
    assert_eq!(row.payload_text.as_deref(), Some("hello"));
    assert!(row
        .transforms_json
        .as_deref()
        .unwrap()
        .contains("\"outcome\":\"refused\""));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dry_run_asks_the_decision_but_delivers_and_journals_nothing() {
    let (orch, server) = deciding_workspace(
        vec![choice_reply(
            "target",
            "cairn://p/cairn/34",
            &[("cairn://p/cairn/12", 0.05), ("cairn://p/cairn/34", 0.95)],
        )],
        &[],
    )
    .await;
    let draft = definition(cairn_core::routes::definition::FIXTURE_A);
    let result = test_definition(
        &orch,
        &draft,
        channel_fact("preview"),
        Presence::Away,
        in_project(),
    )
    .await
    .unwrap();
    assert_eq!(server.calls(), 1);
    assert_eq!(result.sink_previews[0]["target"], "cairn://p/cairn/34");
    let decision_edge = result
        .edges
        .iter()
        .find(|edge| edge["from"] == "pick")
        .unwrap();
    assert_eq!(decision_edge["taken"], true);
    let decision = result
        .nodes
        .iter()
        .find(|node| node["nodeId"] == "pick")
        .unwrap();
    assert_eq!(decision["answers"]["target"]["outcome"], "admitted");
    assert_eq!(issue_messages(&orch, 34).await, None);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM route_firings", ())
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test]
async fn an_issue_sink_files_and_starts_what_its_execution_says() {
    use cairn_core::execution::gates::sweep::testing::{count, env};

    let env = env("route-issue-sink.db").await;
    env.db
        .execute(
            "UPDATE projects SET next_issue_number = 100 WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
    let origin = cairn_core_base::issues::authorship::installation_machine_authorship(
        env.orch.anon_device_manager.device_id(),
        env.orch.services.clock.now(),
    )
    .unwrap();
    let fields = BTreeMap::from([
        ("project".to_string(), serde_json::json!("prj")),
        ("title".to_string(), serde_json::json!("From a route")),
    ]);
    let settings =
        |value| serde_json::from_value::<cairn_core::models::ExecutionSettings>(value).unwrap();
    let labels = ["github".to_string()];
    let started = "SELECT COUNT(*) FROM executions e JOIN issues i ON i.id = e.issue_id
                    WHERE i.number >= 100";

    fire_issue_sink(&env.orch, &fields, &labels, None, Some(&origin))
        .await
        .unwrap();
    assert_eq!(count(&env, started).await, 0);

    let defaults = settings(serde_json::json!({}));
    fire_issue_sink(&env.orch, &fields, &labels, Some(&defaults), Some(&origin))
        .await
        .unwrap();
    assert_eq!(count(&env, started).await, 1);
    assert_eq!(
        env.db
            .query_opt_text(
                "SELECT json_extract(snapshot, '$.recipe.name') FROM executions e
                   JOIN issues i ON i.id = e.issue_id WHERE i.number = 101",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("PR · plan · review")
    );

    let unknown = settings(serde_json::json!({"agent": "absent"}));
    let error = fire_issue_sink(&env.orch, &fields, &labels, Some(&unknown), Some(&origin))
        .await
        .unwrap_err();
    assert!(
        error.contains("was created, but execution start failed") && error.contains("absent"),
        "{error}"
    );
    assert_eq!(
        count(&env, "SELECT COUNT(*) FROM issues WHERE number >= 100").await,
        3
    );
    assert_eq!(count(&env, started).await, 1);
}
