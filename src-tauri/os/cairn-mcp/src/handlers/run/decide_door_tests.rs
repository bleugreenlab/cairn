use super::resolve::resolve_run_item;
use cairn_core::credentials::CustomProtocol;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::decide::DecideOutcome;
use cairn_core::internal::orchestrator::decide_fixtures::{
    choosing_b, with_logprobs, workspace_with_server,
};
use cairn_core::internal::runs::batches::types::{RunItem, RunSpec};
use serde_json::{json, Value};

fn request(payload: Value) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: None,
        tool: "run".to_string(),
        tool_use_id: None,
        payload,
        origin: None,
    }
}

fn decide_item(timeout: Option<u32>) -> Value {
    json!({
        "target": "cairn://models/decide",
        "payload": {"args_json": {
            "model": "qwen3",
            "input": "The checkout page times out for every customer.",
            "questions": [{"name": "scale", "type": "choice", "instructions": "How large is this issue?",
                           "options": [{"value": "small"}, {"value": "large"}]}]
        }},
        "timeout": timeout,
    })
}

async fn run(orch: &cairn_core::internal::orchestrator::Orchestrator, commands: Value) -> String {
    let envelope = super::handle_run(orch, &request(json!({ "commands": commands }))).await;
    serde_json::from_str::<Value>(&envelope)
        .ok()
        .and_then(|value| value["text"].as_str().map(str::to_string))
        .unwrap_or(envelope)
}

#[tokio::test(flavor = "multi_thread")]
async fn normalized_keys_are_reported_once_even_when_parsing_fails() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let envelope = super::handle_run(
        &orch,
        &request(json!({"commands": [{"command": 9, "timout": 5}]})),
    )
    .await;
    let value: Value = serde_json::from_str(&envelope).expect("a run envelope");
    assert_eq!(value["invalid_input"], json!(true), "{envelope}");
    let text = value["text"].as_str().unwrap();
    assert!(
        text.matches("Adjusted:").count() == 1 && text.contains("commands[0].timout"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn every_run_target_resolves_to_its_own_spec() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    for target in cairn_common::contract::RUN_TARGETS {
        let sample = cairn_uri::samples::every_resource_variant()
            .into_iter()
            .find(|sample| sample.resource.kind() == target.kind)
            .expect("every run target has a URI");
        let item: RunItem = serde_json::from_value(json!({
            "target": sample.resource.to_uri(),
            "payload": {"args_json": {}},
            "timeout": 5000,
        }))
        .unwrap();
        let (_, spec) = resolve_run_item(&orch, &request(json!({})), None, &item).await;
        match spec {
            Ok(RunSpec::ModelDoor {
                door,
                args,
                timeout,
            }) => {
                assert_eq!(door.uri(), sample.resource.to_uri());
                assert_eq!(args, json!({}));
                assert_eq!(timeout, Some(5000));
            }
            Ok(_) => panic!("{:?} resolved to another spec", target.kind),
            Err(error) => panic!("{:?} did not resolve: {error}", target.kind),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_decide_item_returns_the_decision_and_stays_out_of_tree_bound_batches() {
    let (orch, server, key) = workspace_with_server(
        CustomProtocol::OpenAiChatCompletions,
        None,
        "qwen3",
        vec![with_logprobs(), choosing_b()],
    )
    .await;

    let text = run(&orch, json!([decide_item(None)])).await;
    let outcome: DecideOutcome = serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("the item body is a decision ({error}):\n{text}"));
    assert_eq!(outcome.offer.provider, key);
    assert_eq!(outcome.decision.answers[0].pick(), Some("large"));
    assert_eq!(server.calls(), 2);

    run(&orch, json!([decide_item(None), {"command": "true"}])).await;
    assert_eq!(server.calls(), 2, "a refused batch asks nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_embed_item_returns_its_vectors_in_the_text_and_the_envelope_data() {
    use cairn_core::internal::orchestrator::embed::testing::{hub_reply, workspace_with_hub};
    use cairn_core::internal::orchestrator::embed::EmbedOutcome;
    let (orch, _, key) = workspace_with_hub(vec![hub_reply(2)]).await;
    let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{
                "target": "cairn://models/embed",
                "payload": {"args_json": {"model": "qwen/qwen3-embedding-4b", "input": ["a", "b"], "purpose": "query"}}
            }]})),
        )
        .await;
    let envelope: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
    let data = envelope.data.expect("the envelope carries the item's data");
    let outcome: EmbedOutcome = serde_json::from_value(data[0].clone()).unwrap();
    assert_eq!(outcome.provider, key);
    assert_eq!((outcome.vectors.len(), outcome.dims), (2, 4));
    let text: EmbedOutcome = serde_json::from_str(&envelope.text).unwrap_or_else(|error| {
        panic!("a small reply is its own text ({error}): {}", envelope.text)
    });
    assert_eq!(text, outcome);

    let envelope = super::handle_run(
        &orch,
        &request(json!({"commands": [{"target": "cairn://models/embed",
                "payload": {"args_json": {"model": "big", "input": ["a"]}}}]})),
    )
    .await;
    let envelope: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
    assert_eq!(envelope.data, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_embed_reply_past_the_run_result_cap_arrives_whole_in_the_text() {
    use cairn_core::internal::orchestrator::embed::testing::workspace_with_hub_of;
    use cairn_core::internal::orchestrator::embed::EmbedOutcome;
    let vector = |seed: usize| -> Vec<f32> {
        (0..1536)
            .map(|i| ((seed * 1536 + i) as f32 * 0.618_034).sin() * 0.087_654_32)
            .collect()
    };
    let data: Vec<Value> = (0..3)
        .map(|index| json!({"index": index, "embedding": vector(index)}))
        .collect();
    let (orch, _, _) = workspace_with_hub_of(
        1536,
        vec![json!({"model": "qwen3-embedding-4b", "data": data, "usage": {"prompt_tokens": 3}})],
    )
    .await;
    let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{
                "target": "cairn://models/embed",
                "payload": {"args_json": {"model": "qwen/qwen3-embedding-4b", "input": ["one", "two", "three"]}}
            }]})),
        )
        .await;
    let envelope: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
    assert!(
        envelope.text.len() > cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
        "the reply is past the cap: {}",
        envelope.text.len()
    );
    let text: EmbedOutcome = serde_json::from_str(&envelope.text)
        .unwrap_or_else(|error| panic!("the text is the whole reply ({error})"));
    assert_eq!(text.dims, 1536);
    assert_eq!(text.vectors, (0..3).map(vector).collect::<Vec<_>>());
    let data: EmbedOutcome = serde_json::from_value(envelope.data.unwrap()[0].clone()).unwrap();
    assert_eq!(text, data);
}
