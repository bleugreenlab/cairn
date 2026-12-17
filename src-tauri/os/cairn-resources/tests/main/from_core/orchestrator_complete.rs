//! Moved from cairn-core `orchestrator/complete.rs` (`tests`).

use cairn_core::internal::orchestrator::complete::testing::*;
use cairn_core::internal::orchestrator::complete::COMPLETE_RESPONSE_ID;
use serde_json::json;

/// The door sends exactly what it was given to the named offer, answers
/// with the tokens and cost, and journals the call where response history
/// is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_goes_to_the_named_model_and_is_journaled() {
    let (orch, sent, key) = workspace(vec!["four"]).await;
    let outcome = complete(
        &orch,
        json!({"model": "qwen3", "system": "Answer in one word.", "prompt": "2+2?",
               "options": {"reasoningEffort": "low"}}),
    )
    .await
    .unwrap();
    assert_eq!(outcome.text, "four");
    assert_eq!(
        (outcome.provider.as_str(), outcome.model.as_str()),
        (key.as_str(), "qwen3")
    );
    assert_eq!(
        (
            outcome.usage.input_tokens,
            outcome.usage.output_tokens,
            outcome.cost
        ),
        (Some(12), Some(3), Some(0.0002))
    );
    assert_eq!(outcome.structured, None);
    assert_eq!(
        outcome.history,
        format!("cairn://responses/{COMPLETE_RESPONSE_ID}/history/1")
    );
    let request = sent.lock().unwrap()[0].clone();
    assert_eq!(request.system.as_deref(), Some("Answer in one word."));
    assert_eq!(request.messages.len(), 1);
    assert_eq!(request.options.reasoning_effort.as_deref(), Some("low"));

    let entry = cairn_resources::testing::read_cairn_resource(
        &orch,
        &cairn_core::internal::callback::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: None,
            tool: "read".into(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        },
        &outcome.history,
    )
    .await;
    assert!(
        entry.contains("four"),
        "the journal holds the answer: {entry}"
    );
}
