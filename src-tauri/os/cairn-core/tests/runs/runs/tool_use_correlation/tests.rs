use super::*;

fn run_wait(name: &str, id_key: &str, id: &str, duration: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        id_key: id,
        "input": {"commands": [{"waitFor": {"duration": duration}}]}
    })
}

fn wait_match(name: &str, input: &serde_json::Value) -> bool {
    (name == "run" || name.ends_with("__run"))
        && input == &serde_json::json!({"commands": [{"waitFor": {"duration": "3m"}}]})
}

#[test]
fn accepts_both_provider_id_spellings_and_namespaced_run() {
    for (key, name) in [("id", "run"), ("toolUseId", "mcp__cairn__run")] {
        let event =
            serde_json::json!({"toolUses": [run_wait(name, key, "provider-id", "3m")]}).to_string();
        assert_eq!(
            claim_from_events(&[event], &HashSet::new(), wait_match),
            Claim::One("provider-id".into())
        );
    }
}

#[test]
fn a_stringified_call_is_matched_as_the_call_it_holds() {
    let commands = serde_json::json!([{"waitFor": {"duration": "3m"}}]).to_string();
    let event = serde_json::json!({"toolUses": [
        {"id": "held", "name": "mcp__cairn__run", "input": {"commands": commands}}
    ]})
    .to_string();
    assert_eq!(
        claim_from_events(&[event], &HashSet::new(), wait_match),
        Claim::One("held".into())
    );
}

fn run_batch(id: &str, command: &str) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "name": "mcp__cairn__run",
        "input": {"commands": [{"command": command}]}
    })
}

fn batch_match(command: &'static str) -> impl Fn(&str, &serde_json::Value) -> bool {
    move |name, input| {
        (name == "run" || name.ends_with("__run"))
            && input == &serde_json::json!({"commands": [{"command": command}]})
    }
}

#[test]
fn the_recorded_input_is_found_by_its_id_in_either_spelling() {
    let events = vec![
            event(vec![run_batch("toolu_b", "cargo test")]),
            serde_json::json!({"toolUses":[{"toolUseId":"toolu_a","name":"run","input":{"commands":[{"command":"ls"}]}}]}).to_string(),
        ];
    assert_eq!(
        input_of(&events, "toolu_a").unwrap()["commands"][0]["command"],
        "ls"
    );
    assert_eq!(
        input_of(&events, "toolu_b").unwrap()["commands"][0]["command"],
        "cargo test"
    );
    assert_eq!(input_of(&events, "toolu_missing"), None);
}

fn event(tools: Vec<serde_json::Value>) -> String {
    serde_json::json!({"toolUses": tools}).to_string()
}

#[test]
fn a_claim_picks_the_matching_invocation_not_the_newest() {
    let rows = vec![event(vec![
        run_batch("toolu-mine", "sleep 300"),
        run_batch("toolu-sibling", "bun run check:rust"),
    ])];
    assert_eq!(
        claim_from_events(&rows, &HashSet::new(), batch_match("sleep 300")),
        Claim::One("toolu-mine".into())
    );
}

#[test]
fn indistinguishable_concurrent_invocations_are_refused_not_guessed() {
    let rows = vec![event(vec![
        run_batch("toolu-first", "sleep 300"),
        run_batch("toolu-second", "sleep 300"),
    ])];
    assert_eq!(
        claim_from_events(&rows, &HashSet::new(), batch_match("sleep 300")),
        Claim::Ambiguous(2)
    );
}

#[test]
fn an_answered_twin_leaves_the_open_invocation_claimable() {
    let rows = vec![
        event(vec![run_batch("toolu-second", "bun run test:rust")]),
        event(vec![run_batch("toolu-first", "bun run test:rust")]),
    ];
    let answered = HashSet::from(["toolu-first".to_string()]);
    assert_eq!(
        claim_from_events(&rows, &answered, batch_match("bun run test:rust")),
        Claim::One("toolu-second".into())
    );
}

#[test]
fn a_claim_ignores_unrelated_and_malformed_events() {
    let rows = vec![
        "not json".to_string(),
        event(vec![
            serde_json::json!({"id": "read-id", "name": "read", "input": {}}),
        ]),
        event(vec![run_batch("toolu-other", "echo other")]),
    ];
    assert_eq!(
        claim_from_events(&rows, &HashSet::new(), batch_match("sleep 300")),
        Claim::None
    );
}
