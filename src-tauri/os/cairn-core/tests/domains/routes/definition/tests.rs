use cairn_core::models::decision::{OptionSource, QuestionKind};
use cairn_core::routes::definition::*;
use cairn_core::routes::predicate::FactRegistry;
use std::time::Duration;

#[test]
fn fixture_a_parses_validates_and_round_trips_with_positions() {
    let parsed = parse(FIXTURE_A).unwrap();
    let pick = parsed.nodes.iter().find(|node| node.id == "pick").unwrap();
    assert_eq!(pick.config.type_name(), "decision");
    assert_eq!(pick.position, Some(NodePosition { x: 240.0, y: 0.0 }));
    let RouteNodeConfig::Decision { decision, input } = &pick.config else {
        panic!("a decision node");
    };
    assert!(input.is_none(), "an unset input reads the arriving content");
    assert_eq!(decision.thresholds.native, Some(0.6));
    assert_eq!(parsed.edges[1].when.len(), 1);
    assert!(matches!(
        sink_of(&parsed, "deliver"),
        RouteSink::Message {
            target: Bindable::Bound(ArgumentBinding::Field { .. }),
            ..
        }
    ));

    let emitted = serde_yaml::to_string(&parsed).unwrap();
    assert!(emitted.contains("type: decision"), "{emitted}");
    assert!(emitted.contains("field: answers.target.pick"), "{emitted}");
    assert!(emitted.contains("gte: 0.6"), "{emitted}");
    let reparsed = parse(&emitted).unwrap();
    assert_eq!(serde_yaml::to_string(&reparsed).unwrap(), emitted);
    assert_eq!(
        serde_json::to_value(&reparsed.edges[0]).unwrap(),
        serde_json::json!({"from": "inbound", "to": "pick"})
    );
}

#[test]
fn fixture_b_loads_with_positions_omitted_and_a_declared_option_source() {
    let parsed = parse(FIXTURE_B).unwrap();
    assert!(parsed.nodes.iter().all(|node| node.position.is_none()));
    let RouteNodeConfig::Decision { decision, input } = &parsed.nodes[1].config else {
        panic!("a decision node");
    };
    assert!(matches!(input, Some(ArgumentBinding::Field { field }) if field == "text"));
    let question = &decision.questions[0];
    assert_eq!(
        question.option_source(),
        Some(OptionSource::CharteredThreads)
    );
    assert_eq!(question.top_k(), 2);
    assert!(matches!(&question.kind, QuestionKind::Choice { options, .. } if options.is_empty()));
    assert!(matches!(
        sink_of(&parsed, "ack_refused"),
        RouteSink::Channel {
            destination: Bindable::Fixed(ChannelDestination::Conversation(_)),
            ..
        }
    ));
    let emitted = serde_yaml::to_string(&parsed).unwrap();
    assert!(!emitted.contains("options"), "{emitted}");
    assert!(emitted.contains("source: chartered_threads"), "{emitted}");
    assert_eq!(
        serde_yaml::to_string(&parse(&emitted).unwrap()).unwrap(),
        emitted
    );
}

#[test]
fn answers_on_an_edge_no_declaring_decision_dominates_are_refused_by_name() {
    let skipped = FIXTURE_A
            .replace(
                "target: { field: answers.target.pick }",
                "target: 'cairn://p/cairn/12'",
            )
            .replace(
                "  - { from: inbound, to: pick }\n",
                "  - { from: inbound, to: pick }\n  - { from: inbound, to: deliver, when: { answers.target.outcome: admitted } }\n",
            );
    assert_eq!(
            parse(&skipped).unwrap_err(),
            "edge 'inbound' → 'deliver' reads answers.target.outcome, but no decision above it asks 'target'"
        );
    let renamed = FIXTURE_A.replace("answers.target.outcome", "answers.goal.outcome");
    assert!(parse(&renamed)
        .unwrap_err()
        .contains("no decision above it asks 'goal'"));
    let bypass = FIXTURE_A
            .replace(
                "  - { id: deliver,",
                "  - { id: direct, type: trigger, when: { fact: channel_message } }\n  - { id: deliver,",
            )
            .replace(
                "  - { from: inbound, to: pick }\n",
                "  - { from: inbound, to: pick }\n  - { from: direct, to: deliver }\n",
            );
    assert!(parse(&bypass)
        .unwrap_err()
        .contains("reads answers.target.pick, but no decision above it asks 'target'"));
    assert!(parse(
        &graph_route("{ kind: channel, register: notify }", "").replace(
            "when: { fact: attention }",
            "when: { fact: attention, answers.q.pick: a }"
        )
    )
    .unwrap_err()
    .contains("answers.* is only known below a decision"));
}

#[test]
fn an_edge_leaving_a_decision_must_say_when_it_is_taken() {
    let unconditional = FIXTURE_A.replace(
        ", when: { answers.target.outcome: admitted, answers.target.confidence: { gte: 0.6 } }",
        "",
    );
    assert_eq!(
            parse(&unconditional).unwrap_err(),
            "edge 'pick' → 'deliver' leaves a decision, so it needs a when clause (for example answers.target.outcome: admitted)"
        );
}

#[test]
fn answer_clause_values_are_checked_against_the_question() {
    let wrong_outcome = FIXTURE_A.replace("outcome: admitted", "outcome: raised");
    assert!(parse(&wrong_outcome)
        .unwrap_err()
        .contains("is one of admitted"));
    let compared_pick = FIXTURE_A.replace(
        "answers.target.confidence: { gte: 0.6 }",
        "answers.target.pick: { gte: 0.6 }",
    );
    assert!(parse(&compared_pick)
        .unwrap_err()
        .contains("is not a number"));
    let unknown_operator =
        FIXTURE_A.replace("confidence: { gte: 0.6 }", "confidence: { above: 0.6 }");
    assert!(parse(&unknown_operator)
        .unwrap_err()
        .contains("unknown comparison 'above'"));
    let undeclared_option = FIXTURE_A.replace(
        "answers.target.confidence: { gte: 0.6 }",
        "answers.target.probability.cairn://p/cairn/99: { gt: 0.5 }",
    );
    assert!(parse(&undeclared_option)
        .unwrap_err()
        .contains("has no answer"));
}

#[test]
fn a_bound_address_must_name_a_field_that_carries_one() {
    let text_destination = FIXTURE_B.replacen(
        "destination: { field: conversation }",
        "destination: { field: text }",
        1,
    );
    assert!(parse(&text_destination)
            .unwrap_err()
            .contains("channel sink 'ack_routed' destination is bound to 'text', which carries no conversation address"));
    let answer_destination = FIXTURE_B.replacen(
        "destination: { field: conversation }",
        "destination: { field: answers.thread.address }",
        1,
    );
    assert!(parse(&answer_destination)
        .unwrap_err()
        .contains("carries no conversation address"));
    let pick_target = FIXTURE_B.replace(
        "target: { field: answers.thread.addresses }",
        "target: { field: answers.thread.pick }",
    );
    assert!(
        parse(&pick_target)
            .unwrap_err()
            .contains("is bound to 'answers.thread.pick', which carries no message target"),
        "a thread name is not an address"
    );
    let unknown_shape = FIXTURE_B.replace(
        "target: { field: answers.thread.addresses }",
        "target: { fiel: answers.thread.addresses }",
    );
    assert!(parse(&unknown_shape)
        .unwrap_err()
        .contains("an address is a literal, or a binding"));
    let spelled = parse(&graph_route(
        "{ kind: message, target: { value: 'cairn://p/cairn/1' } }",
        "",
    ))
    .unwrap();
    assert!(serde_yaml::to_string(&spelled)
        .unwrap()
        .contains("target: cairn://p/cairn/1"));
}

#[test]
fn the_same_edge_with_two_conditions_is_refused_and_an_identical_one_folds() {
    let doubled = FIXTURE_A.replace(
            "  - { from: inbound, to: pick }\n",
            "  - { from: inbound, to: pick }\n  - { from: pick, to: deliver, when: { answers.target.outcome: below_threshold } }\n",
        );
    assert!(parse(&doubled)
        .unwrap_err()
        .contains("give one edge a list of when clauses instead"));
    let repeated = FIXTURE_A.replace(
        "  - { from: inbound, to: pick }\n",
        "  - { from: inbound, to: pick }\n  - { from: inbound, to: pick }\n",
    );
    assert!(parse(&repeated).is_ok());
}

#[test]
fn sink_body_templates_round_trip_and_validate_reaching_fields() {
    for kind in [
        "message, target: 'cairn://p/cairn/1'",
        "channel, destination: 'telegram:42'",
    ] {
        let yaml = graph_route(
            &format!("{{ kind: {kind}, body: 'Via {{text}}' }}").replace("{text}", "{{text}}"),
            "",
        );
        let parsed = parse(&yaml).unwrap();
        let emitted = serde_yaml::to_string(&parsed).unwrap();
        assert!(emitted.contains("body:"), "{emitted}");
        assert_eq!(
            serde_yaml::to_string(&parse(&emitted).unwrap()).unwrap(),
            emitted
        );
        let unknown = yaml.replace("{{text}}", "{{foo}}");
        assert_eq!(
            parse(&unknown).unwrap_err(),
            "sink 'sink-1' body names {{foo}}, which no field reaching it provides"
        );
        for blank in ["", "  "] {
            let blank = yaml.replace("Via {{text}}", blank);
            assert!(parse(&blank)
                .unwrap_err()
                .contains("sink 'sink-1' body must not be blank"));
        }
        assert!(parse(&yaml.replace("Via {{text}}", r"\{{foo}} {{ a b }}")).is_ok());
    }
}

#[test]
fn event_is_bound_on_every_node_whatever_reaches_it() {
    for kind in [
        "message, target: 'cairn://p/cairn/1'",
        "channel, destination: 'telegram:42'",
    ] {
        let yaml = graph_route(&format!("{{ kind: {kind}, body: '{{{{event}}}}' }}"), "");
        assert!(parse(&yaml).is_ok(), "{yaml}");
    }
    let below = FIXTURE_B.replace(
        "target: { field: answers.thread.addresses } }",
        "target: { field: answers.thread.addresses }, body: 'Re {{event}}' }",
    );
    assert!(parse(&below).is_ok());
    assert!(parse(&FIXTURE_B.replace("input: { field: text }", "input: { field: event }")).is_ok());
    let addressed = graph_route("{ kind: message, target: { field: event } }", "");
    assert!(parse(&addressed)
        .unwrap_err()
        .contains("carries no message target"));
}

#[test]
fn sink_body_templates_use_all_sources_and_dominating_declared_answers() {
    let body = FIXTURE_B.replace(
        "kind: channel, destination:",
        "kind: channel, body: '{{answers.thread.probability.devops}} {{text}}', destination:",
    );
    assert!(
        parse(&body).is_ok(),
        "concrete probability of sourced choice is declared"
    );
    assert!(parse(&body.replace("probability.devops", "imaginary"))
        .unwrap_err()
        .contains("has no answer"));
    let bypass = body.replace(
        "  - { from: inbound, to: pick }",
        "  - { from: inbound, to: pick }\n  - { from: inbound, to: ack_routed }",
    );
    assert!(parse(&bypass)
        .unwrap_err()
        .contains("no decision above it asks 'thread'"));
    let all_sources = graph_route(
        "{ kind: message, target: 'cairn://p/cairn/1', body: '{{conversation}}' }",
        "",
    )
    .replace(
        "when: { fact: attention }",
        "when: { fact: channel_message }",
    )
    .replace(
        "  - id: sink-1",
        "  - { id: second, type: trigger, when: { fact: attention } }\n  - id: sink-1",
    )
    .replace(
        "  - { from: trigger-1, to: sink-1 }",
        "  - { from: trigger-1, to: sink-1 }\n  - { from: second, to: sink-1 }",
    );
    assert_eq!(
        parse(&all_sources).unwrap_err(),
        "sink 'sink-1' body names {{conversation}}, which no field reaching it provides"
    );
    let ambiguous = body.replace("  - { from: inbound, to: pick }", "  - { from: inbound, to: earlier }\n  - { from: earlier, to: pick, when: { answers.thread.outcome: admitted } }")
            .replace("  - id: pick", "  - id: earlier\n    type: decision\n    questions: [ { name: thread, type: choice, instructions: First?, source: chartered_threads } ]\n  - id: pick");
    assert!(parse(&ambiguous).unwrap_err().contains("ambiguous"));
}

#[test]
fn literal_sinks_and_the_core_pack_routes_load_and_re_save_unchanged() {
    for name in ["github-mention", "post-relevance"] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../packs/core/routes/{name}.yaml"));
        let yaml = std::fs::read_to_string(path).unwrap();
        let parsed = parse(&yaml).unwrap();
        let emitted = serde_yaml::to_string(&parsed).unwrap();
        assert_eq!(
            serde_yaml::to_string(&parse(&emitted).unwrap()).unwrap(),
            emitted
        );
        assert!(!emitted.contains("when: []"), "{emitted}");
    }
    let literal = parse(&graph_route(
        "{ kind: message, target: 'cairn://p/cairn/1' }",
        "",
    ))
    .unwrap();
    let RouteNode { config, .. } = &literal.nodes[1];
    let RouteNodeConfig::Sink { sink } = config else {
        panic!("a sink");
    };
    assert_eq!(
        serde_json::to_value(sink).unwrap(),
        serde_json::json!({"kind": "message", "target": "cairn://p/cairn/1"})
    );
    let channel = parse(&graph_route(
        "{ kind: channel, destination: 'telegram:1234' }",
        "",
    ))
    .unwrap();
    let RouteNodeConfig::Sink { sink } = &channel.nodes[1].config else {
        panic!("a sink");
    };
    assert_eq!(
        serde_json::to_value(sink).unwrap(),
        serde_json::json!({"kind": "channel", "destination": "telegram:1234", "initiatedBy": null})
    );
    assert_eq!(
        serde_json::to_value(&literal.edges[0]).unwrap(),
        serde_json::json!({"from": "trigger-1", "to": "sink-1"})
    );
}

fn graph_route(sink: &str, tail: &str) -> String {
    format!(
            "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: {{ fact: attention }}\n  - id: sink-1\n    type: sink\n    sink: {sink}\nedges:\n  - {{ from: trigger-1, to: sink-1 }}\n{tail}"
        )
}

fn parse(yaml: &str) -> Result<RouteDefinition, String> {
    parse_definition(yaml, &FactRegistry::default())
}

fn sink_of(definition: &RouteDefinition, id: &str) -> RouteSink {
    match &definition
        .nodes
        .iter()
        .find(|node| node.id == id)
        .expect("node exists")
        .config
    {
        RouteNodeConfig::Sink { sink } => sink.clone(),
        other => panic!("expected a sink node, got {}", other.type_name()),
    }
}

#[test]
fn a_message_sink_urgency_is_passive_or_queue_and_defaults_to_queue() {
    let urgency = |sink: &str| match sink_of(&parse(&graph_route(sink, "")).unwrap(), "sink-1") {
        RouteSink::Message { urgency, .. } => urgency,
        other => panic!("a message sink: {other:?}"),
    };
    let thread = "kind: message, target: 'cairn://p/cairn/t/devops'";
    assert_eq!(urgency(&format!("{{ {thread} }}")), SinkUrgency::Queue);
    assert_eq!(
        urgency(&format!("{{ {thread}, urgency: queue }}")),
        SinkUrgency::Queue
    );
    assert_eq!(
        urgency(&format!("{{ {thread}, urgency: passive }}")),
        SinkUrgency::Passive
    );

    let emitted =
        |sink: String| serde_yaml::to_string(&parse(&graph_route(&sink, "")).unwrap()).unwrap();
    assert!(!emitted(format!("{{ {thread}, urgency: queue }}")).contains("urgency"));
    assert!(emitted(format!("{{ {thread}, urgency: passive }}")).contains("urgency: passive"));

    for refused in ["steer", "interrupt", "pasive"] {
        let error = parse(&graph_route(
            &format!("{{ {thread}, urgency: {refused} }}"),
            "",
        ))
        .unwrap_err();
        assert!(
            error.contains("`passive` or `queue`") && error.contains(&format!("`{refused}`")),
            "{refused}: {error}"
        );
    }
}

#[test]
fn a_legacy_linear_file_heals_into_the_graph_and_then_round_trips() {
    let legacy = "name: test\ndescription: test\nwhen:\n  - fact: attention\n  - fact: github_comment\ntransforms:\n  - response: conveyor\nto:\n  - { kind: channel, register: notify }\n  - { kind: message, target: 'cairn://p/cairn/1' }\ndedupe: 10m\n";
    let healed = parse(legacy).unwrap();
    assert_eq!(
        healed
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>(),
        ["trigger-1", "trigger-2", "response-1", "sink-1", "sink-2"]
    );
    assert_eq!(
        healed
            .edges
            .iter()
            .map(|edge| format!("{}->{}", edge.from, edge.to))
            .collect::<Vec<_>>(),
        [
            "trigger-1->response-1",
            "trigger-2->response-1",
            "response-1->sink-1",
            "response-1->sink-2",
        ]
    );

    let emitted = serde_yaml::to_string(&healed).unwrap();
    assert!(!emitted.contains("transforms:"), "emitted: {emitted}");
    assert!(emitted.contains("dedupe: 10m"), "emitted: {emitted}");
    let reparsed = parse(&emitted).unwrap();
    assert_eq!(serde_yaml::to_string(&reparsed).unwrap(), emitted);
}

#[test]
fn a_file_mixing_both_serializations_is_refused_rather_than_half_read() {
    parse(
            "name: test\ndescription: test\nwhen:\n  - fact: attention\nnodes: []\nto: { kind: channel, register: notify }\n",
        )
        .unwrap_err();
}

#[test]
fn positions_round_trip_through_the_yaml() {
    let parsed = parse(&graph_route("{ kind: channel, register: notify }", "")).unwrap();
    assert!(parsed.nodes.iter().all(|node| node.position.is_none()));
    assert!(!serde_yaml::to_string(&parsed).unwrap().contains("position"));

    let placed = parse(
            "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Attention\n    position: { x: 12.5, y: -40 }\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    position: { x: 12.5, y: 220 }\n    sink: { kind: channel, register: notify }\nedges:\n  - { from: trigger-1, to: sink-1 }\n",
        )
        .unwrap();
    assert_eq!(
        placed.nodes[0].position,
        Some(NodePosition { x: 12.5, y: -40.0 })
    );
    assert_eq!(placed.nodes[0].name, "Attention");
    let emitted = serde_yaml::to_string(&placed).unwrap();
    let reparsed = parse(&emitted).unwrap();
    assert_eq!(reparsed.nodes[0].position, placed.nodes[0].position);
    assert_eq!(serde_yaml::to_string(&reparsed).unwrap(), emitted);
}

#[test]
fn channel_destinations_round_trip_canonically_and_legacy_notify_heals() {
    let legacy = parse(&graph_route("{ kind: channel, register: notify }", "")).unwrap();
    let emitted = serde_yaml::to_string(&legacy).unwrap();
    assert!(emitted.contains("destination: subscriptions"), "{emitted}");
    assert!(!emitted.contains("register:"), "{emitted}");

    let directed = parse(&graph_route(
        "{ kind: channel, destination: ' TELEGRAM: 1234 ' }",
        "",
    ))
    .unwrap();
    let emitted = serde_yaml::to_string(&directed).unwrap();
    assert!(emitted.contains("destination: telegram:1234"), "{emitted}");
    assert_eq!(
        serde_yaml::to_string(&parse(&emitted).unwrap()).unwrap(),
        emitted
    );
}

#[test]
fn directed_channel_destinations_refuse_meaningless_initiators() {
    parse(&graph_route(
        "{ kind: channel, destination: 'telegram:123', initiatedBy: operator_subscription }",
        "",
    ))
    .unwrap_err();
}

#[test]
fn a_malformed_sink_reports_what_is_wrong_with_it() {
    parse(&graph_route("{ kind: channl, register: notify }", "")).unwrap_err();
    parse(&graph_route("{ kind: message }", "")).unwrap_err();
}

#[test]
fn a_node_may_only_carry_the_config_its_type_has() {
    let error = parse(
            "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n    sink: { kind: channel, register: notify }\n",
        )
        .unwrap_err();
    assert!(error.contains("cannot declare 'sink'"), "error: {error}");
    let error = parse(
            "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    positon: { x: 1, y: 1 }\n    when: { fact: attention }\n",
        )
        .unwrap_err();
    assert!(
        error.contains("positon"),
        "a typo is not silently dropped: {error}"
    );
}

#[test]
fn agent_is_an_unknown_type_and_decision_is_the_fourth() {
    let error = parse("name: test\ndescription: test\nnodes:\n  - id: judge\n    type: agent\n")
        .unwrap_err();
    assert!(
        error.contains(
            "unknown route node type 'agent', expected trigger, response, decision, or sink"
        ),
        "error: {error}"
    );
    let error =
        parse("name: test\ndescription: test\nnodes:\n  - id: n\n    type: sync\n").unwrap_err();
    assert!(
        error.contains("trigger, response, decision, or sink"),
        "error: {error}"
    );
    assert!(parse(FIXTURE_A).is_ok());
    let error = parse("name: test\ndescription: test\nnodes:\n  - id: d\n    type: decision\n")
        .unwrap_err();
    assert!(
        error.contains("decision node 'd' requires 'questions'"),
        "{error}"
    );
    let error = parse("name: test\ndescription: test\nnodes:\n  - id: d\n    type: decision\n    questions: []\n    sink: { kind: channel, register: notify }\n")
            .unwrap_err();
    assert!(
        error.contains("decision node 'd' cannot declare 'sink'"),
        "{error}"
    );
}

#[test]
fn a_route_must_have_a_trigger_and_a_sink_and_every_sink_is_validated() {
    assert!(parse("name: test\ndescription: test\nnodes: []\n")
        .unwrap_err()
        .contains("at least one trigger"));
    assert!(parse(
            "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n"
        )
        .unwrap_err()
        .contains("at least one sink"));
    let two_sinks = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\n  - id: sink-2\n    type: sink\n    sink: { kind: issue, labels: [] }\nedges:\n  - { from: trigger-1, to: sink-1 }\n  - { from: trigger-1, to: sink-2 }\n";
    assert!(parse(two_sinks).unwrap_err().contains("at least one label"));
}

#[test]
fn the_graph_must_be_acyclic_with_terminal_sinks_and_resolvable_edges() {
    let cyclic = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: a\n    type: response\n    response: conveyor\n  - id: b\n    type: response\n    response: conveyor\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\nedges:\n  - { from: trigger-1, to: a }\n  - { from: a, to: b }\n  - { from: b, to: a }\n  - { from: b, to: sink-1 }\n";
    assert!(parse(cyclic).unwrap_err().contains("acyclic"));

    let after_sink = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\n  - id: after\n    type: response\n    response: conveyor\nedges:\n  - { from: trigger-1, to: sink-1 }\n  - { from: sink-1, to: after }\n";
    assert!(parse(after_sink).unwrap_err().contains("terminal"));

    let dangling = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\nedges:\n  - { from: trigger-1, to: nowhere }\n";
    assert!(parse(dangling)
        .unwrap_err()
        .contains("unknown node 'nowhere'"));
}

#[test]
fn a_node_off_every_trigger_to_sink_path_is_rejected() {
    let orphan = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\n  - id: stranded\n    type: response\n    response: conveyor\nedges:\n  - { from: trigger-1, to: sink-1 }\n";
    assert!(parse(orphan)
        .unwrap_err()
        .contains("'stranded' is not reachable"));

    let discarded = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\n  - id: wasted\n    type: response\n    response: conveyor\nedges:\n  - { from: trigger-1, to: sink-1 }\n  - { from: trigger-1, to: wasted }\n";
    assert!(parse(discarded)
        .unwrap_err()
        .contains("'wasted' reaches no sink"));
}

#[test]
fn a_node_fed_by_two_response_nodes_is_refused_as_ambiguous() {
    let merge = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: left\n    type: response\n    response: conveyor\n  - id: right\n    type: response\n    response: conveyor\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\nedges:\n  - { from: trigger-1, to: left }\n  - { from: trigger-1, to: right }\n  - { from: left, to: sink-1 }\n  - { from: right, to: sink-1 }\n";
    assert!(parse(merge).unwrap_err().contains("ambiguous"));
}

#[test]
fn a_response_argument_may_read_an_upstream_node_but_not_a_sibling() {
    let chained = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: attention }\n  - id: first\n    type: response\n    response: conveyor\n  - id: second\n    type: response\n    response: conveyor\n    args:\n      text: { from: first }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\nedges:\n  - { from: trigger-1, to: first }\n  - { from: first, to: second }\n  - { from: second, to: sink-1 }\n";
    assert!(parse(chained).is_ok());

    let sideways = chained.replace("{ from: first }", "{ from: sink-1 }");
    assert!(parse(&sideways)
        .unwrap_err()
        .contains("not a response node"));

    let missing = chained.replace("{ from: first }", "{ from: nowhere }");
    assert!(parse(&missing)
        .unwrap_err()
        .contains("unknown node 'nowhere'"));
}

#[test]
fn a_node_binding_is_refused_when_a_second_trigger_can_skip_the_node_it_reads() {
    let skippable = "name: test\ndescription: test\nnodes:\n  - id: trigger-a\n    type: trigger\n    when: { fact: attention }\n  - id: trigger-b\n    type: trigger\n    when: { fact: github_comment }\n  - id: condense\n    type: response\n    response: conveyor\n  - id: consumer\n    type: response\n    response: conveyor\n    args:\n      text: { from: condense }\n  - id: sink-1\n    type: sink\n    sink: { kind: channel, register: notify }\nedges:\n  - { from: trigger-a, to: condense }\n  - { from: condense, to: consumer }\n  - { from: trigger-b, to: consumer }\n  - { from: consumer, to: sink-1 }\n";
    assert!(parse(skippable)
        .unwrap_err()
        .contains("does not run on every path"));

    let funnelled = skippable.replace(
        "  - { from: trigger-b, to: consumer }\n",
        "  - { from: trigger-b, to: condense }\n",
    );
    assert!(parse(&funnelled).is_ok());
}

#[test]
fn a_sink_binding_is_held_to_the_same_rule_as_a_response_argument() {
    let skippable = "name: test\ndescription: test\nnodes:\n  - id: trigger-a\n    type: trigger\n    when: { fact: attention }\n  - id: trigger-b\n    type: trigger\n    when: { fact: attention }\n  - id: address\n    type: response\n    response: conveyor\n  - id: sink-1\n    type: sink\n    sink: { kind: label, issue: { from: address }, labels: [signal] }\nedges:\n  - { from: trigger-a, to: address }\n  - { from: address, to: sink-1 }\n  - { from: trigger-b, to: sink-1 }\n";
    assert!(parse(skippable)
        .unwrap_err()
        .contains("does not run on every path"));
}

#[test]
fn a_field_binding_must_be_carried_by_every_trigger_that_feeds_it() {
    let both = "name: test\ndescription: test\nnodes:\n  - id: trigger-1\n    type: trigger\n    when: { fact: github_comment }\n  - id: trigger-2\n    type: trigger\n    when: { fact: attention }\n  - id: sink-1\n    type: sink\n    sink: { kind: label, issue: { field: detailUri }, labels: [signal] }\nedges:\n  - { from: trigger-1, to: sink-1 }\n  - { from: trigger-2, to: sink-1 }\n";
    assert!(parse(both).unwrap_err().contains("detailUri"));
    let narrowed = both
        .replace(
            "  - id: trigger-1\n    type: trigger\n    when: { fact: github_comment }\n",
            "",
        )
        .replace("  - { from: trigger-1, to: sink-1 }\n", "");
    assert!(parse(&narrowed).is_ok());
}

#[test]
fn label_sink_requires_explicit_binding_and_non_empty_labels() {
    let parsed = parse(&graph_route(
        "{ kind: label, issue: { field: detailUri }, labels: [needs-review] }",
        "",
    ))
    .unwrap();
    assert!(matches!(
        sink_of(&parsed, "sink-1"),
        RouteSink::Label { .. }
    ));
    assert!(parse(&graph_route(
        "{ kind: label, issue: { value: 'cairn://p/cairn/1' }, labels: [] }",
        ""
    ))
    .unwrap_err()
    .contains("at least one label"));
    assert!(parse(&graph_route(
        "{ kind: label, issue: 'cairn://p/cairn/1', labels: [bug] }",
        ""
    ))
    .unwrap_err()
    .contains("invalid route YAML"));
}

#[test]
fn message_sink_rejects_unsupported_project_subresources() {
    let error = parse(&graph_route(
        "{ kind: message, target: 'cairn://p/cairn/42/messages' }",
        "",
    ))
    .unwrap_err();
    assert!(error.contains("canonical project, issue, or thread URI"));
    assert!(parse(&graph_route(
        "{ kind: message, target: 'cairn://p/cairn/t/devops' }",
        "",
    ))
    .is_ok());
}

#[test]
fn dedupe_window_round_trips_through_its_own_serialization() {
    let parsed = parse(&graph_route(
        "{ kind: channel, register: notify }",
        "dedupe: 10m\n",
    ))
    .unwrap();
    assert_eq!(
        parsed.dedupe.map(|d| d.duration()),
        Some(Duration::from_secs(600))
    );

    let yaml = serde_yaml::to_string(&parsed).unwrap();
    assert!(yaml.contains("dedupe: 10m"), "emitted YAML was: {yaml}");
    assert_eq!(parse(&yaml).unwrap().dedupe, parsed.dedupe);

    for (input, expected) in [
        ("90s", "90s"),
        ("120s", "2m"),
        ("3600s", "1h"),
        ("45m", "45m"),
    ] {
        let parsed = parse(&graph_route(
            "{ kind: channel, register: notify }",
            &format!("dedupe: {input}\n"),
        ))
        .unwrap();
        assert_eq!(parsed.dedupe.unwrap().to_string(), expected);
    }
}

#[test]
fn a_route_file_the_old_serializer_rewrote_loads_and_heals() {
    let parsed = parse(&graph_route(
        "{ kind: channel, register: notify }",
        "dedupe:\n  secs: 600\n  nanos: 0\n",
    ))
    .unwrap();
    assert_eq!(parsed.dedupe.unwrap().duration(), Duration::from_secs(600));
    assert!(serde_yaml::to_string(&parsed)
        .unwrap()
        .contains("dedupe: 10m"));
}

#[test]
fn absent_dedupe_stays_absent_in_emitted_yaml() {
    let parsed = parse(&graph_route("{ kind: channel, register: notify }", "")).unwrap();
    assert!(!serde_yaml::to_string(&parsed).unwrap().contains("dedupe"));
}

fn issue_sink(extra: &str) -> Result<IssueSink, String> {
    let route = parse(&graph_route(
        &format!("{{ kind: issue, labels: [github], {extra} }}"),
        "",
    ))?;
    let sink = route.sinks().find_map(|sink| match sink {
        RouteSink::Issue(sink) => Some(sink.clone()),
        _ => None,
    });
    Ok(sink.unwrap())
}

#[test]
fn an_issue_sink_starts_work_only_when_execution_is_present() {
    let absent = issue_sink("").unwrap();
    assert!(absent.execution.is_none());
    assert_eq!(
        serde_json::to_value(RouteSink::Issue(absent)).unwrap(),
        serde_json::json!({"kind": "issue", "labels": ["github"]})
    );
    let defaults = issue_sink("execution: {}").unwrap();
    assert_eq!(defaults.execution, Some(Default::default()));
    assert_eq!(
        serde_json::to_value(RouteSink::Issue(defaults)).unwrap()["execution"],
        serde_json::json!({})
    );
    let chosen = issue_sink("execution: {deliver: report, skills: [investigate]}").unwrap();
    assert_eq!(
        serde_json::to_value(chosen.execution).unwrap(),
        serde_json::json!({"deliver": "report", "skills": ["investigate"]})
    );
}

#[test]
fn a_saved_null_recipe_loads_and_is_not_written_back() {
    let saved = issue_sink("recipe: null").unwrap();
    assert!(saved.execution.is_none());
    assert!(serde_json::to_value(RouteSink::Issue(saved))
        .unwrap()
        .get("recipe")
        .is_none());
}

#[test]
fn an_issue_sink_refuses_recipes_and_anything_but_literal_settings() {
    for (extra, expected) in [
        ("recipe: chore", "\"review\":false"),
        ("recipe: mine", "deliver?"),
        ("execution:", "omit the key"),
        ("execution: null", "omit the key"),
        ("execution: true", "omit the key"),
        ("execution: {plan: true}", "no key `plan`"),
        ("execution: {team: true}", "no key `team`"),
        ("execution: {branch: base}", "no key `branch`"),
        ("execution: {agent: null}", "execution.agent cannot be null"),
        ("execution: {agent: {field: author}}", "execution.agent"),
        ("execution: {skills: {field: labels}}", "execution.skills"),
        ("execution: {deliver: {field: kind}}", "execution.deliver"),
    ] {
        let refusal = issue_sink(extra).unwrap_err();
        assert!(refusal.contains(expected), "{extra}: {refusal}");
    }
}
