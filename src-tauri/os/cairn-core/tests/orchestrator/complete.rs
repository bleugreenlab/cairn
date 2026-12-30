pub use cairn_core::internal::orchestrator::complete::testing::*;

use cairn_core::internal::backends::CompletionRole;

use cairn_models::types::usage::MeteredUsage;
use serde_json::json;

#[tokio::test(flavor = "multi_thread")]
async fn completion_reply_preserves_unknown_zero_and_reported_usage_and_reasoning() {
    let mut zero_usage = usage(Some(0));
    for measure in &mut zero_usage.measures {
        measure.quantity = 0;
    }
    let (orch, _, _) = workspace_with_replies(vec![
        ("unknown", MeteredUsage::default(), None),
        ("zero", zero_usage, Some("visible zero")),
        ("reported", usage(Some(7)), Some("visible reported")),
    ])
    .await;
    for (text, input, output, detail, reasoning) in [
        ("unknown", None, None, None, None),
        ("zero", Some(0), Some(0), Some(0), Some("visible zero")),
        (
            "reported",
            Some(19),
            Some(3),
            Some(7),
            Some("visible reported"),
        ),
    ] {
        let outcome = complete(&orch, json!({"model": "qwen3", "prompt": "answer"}))
            .await
            .unwrap();
        let reply = serde_json::to_value(outcome).unwrap();
        assert_eq!(reply["text"], text);
        assert!(reply.get("segmentStats").is_none());
        assert_eq!(reply["reasoning"], json!(reasoning));
        assert_eq!(
            reply["usage"],
            json!({
                "inputTokens": input, "outputTokens": output,
                "cachedInputTokens": detail, "reasoningTokens": detail
            })
        );
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn messages_and_a_schema_round_trip_through_the_contract_retry() {
    let (orch, sent, _) = workspace_with_replies(vec![
        ("not json", usage(Some(99)), Some("rejected attempt")),
        (r#"{"answer": 4}"#, usage(Some(7)), Some("accepted attempt")),
    ])
    .await;
    let outcome = complete(
        &orch,
        json!({"model": "qwen3",
                   "messages": [{"role": "user", "content": "2+2?"},
                                {"role": "assistant", "content": "Shall I show working?"},
                                {"role": "user", "content": "No, just the number."}],
                   "output": {"type": "object", "properties": {"answer": {"type": "integer"}},
                              "required": ["answer"]}}),
    )
    .await
    .unwrap();
    assert_eq!(outcome.structured, Some(json!({"answer": 4})));
    assert_eq!(outcome.reasoning.as_deref(), Some("accepted attempt"));
    assert_eq!(outcome.usage.cached_input_tokens, Some(7));
    assert_eq!(outcome.usage.reasoning_tokens, Some(7));
    let rejected = outcome
        .rejected_usage
        .expect("the rejected attempt's usage");
    assert_eq!(rejected.cached_input_tokens, Some(99));
    assert_eq!(rejected.input_tokens, Some(111));
    assert_eq!(rejected.output_tokens, Some(3));
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 2, "one corrective retry");
    assert_eq!(sent[0].messages.len(), 3);
    assert_eq!(sent[0].messages[1].role, CompletionRole::Assistant);
    assert!(sent[0].output_schema.is_some());
    assert!(sent[1]
        .messages
        .last()
        .unwrap()
        .content
        .contains("violated"));
}
#[tokio::test(flavor = "multi_thread")]
async fn the_door_rejects_unlisted_segment_formats_before_dispatch() {
    use cairn_models::types::catalog::{SegmentCapabilities, ServedVerb, Verb, Wire};

    let (orch, sent, key) = workspace(vec!["mounted"]).await;
    let mut catalog = orch.cached_model_catalog_for_test(&key);
    catalog.models[0].serves = Some(vec![ServedVerb {
        verb: Verb::Complete(SegmentCapabilities {
            supports_segments: true,
            segment_codecs: vec!["rht_lm_k3v2".into()],
            segment_frames: vec!["inkling-file-v1".into()],
        }),
        wire: Wire::OpenAiChatCompletions,
    }]);
    orch.seed_model_catalog_for_test(catalog);
    let mut args = json!({
        "model": "qwen3",
        "prompt": "answer",
        "segments": [{"content": "fn a() {}", "path": "src/a.rs"}],
        "segmentCodec": "rht_lm_k3v2",
        "segmentFrame": "inkling-file-v1",
    });
    for (field, supported) in [
        ("segmentCodec", "rht_lm_k3v2"),
        ("segmentFrame", "inkling-file-v1"),
    ] {
        args[field] = json!("unlisted");
        let refusal = complete(&orch, args.clone()).await.unwrap_err();
        assert!(
            refusal.contains(&format!("does not advertise {field}")),
            "{refusal}"
        );
        assert!(refusal.contains(supported), "{refusal}");
        args[field] = json!(supported);
    }
    assert!(sent.lock().unwrap().is_empty());
    let outcome = complete(&orch, args).await.unwrap();
    assert_eq!(outcome.text, "mounted");
    assert_eq!(
        serde_json::to_value(outcome).unwrap()["segmentStats"],
        json!({"checkedHits": 0, "serverHits": 0, "built": 1})
    );
    let sent = sent.lock().unwrap();
    assert_eq!(sent[0].segments[0].path, "src/a.rs");
    assert_eq!(sent[0].segment_codec.as_deref(), Some("rht_lm_k3v2"));
    assert_eq!(sent[0].segment_frame.as_deref(), Some("inkling-file-v1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_refuses_naming_the_fix_and_sends_nothing() {
    let (orch, sent, _) = workspace(Vec::new()).await;
    orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
        backend: "claude".into(),
        models: cairn_models::types::catalog::claude_models(),
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    let serving = "offers that serve complete: claude/";
    for (args, expected) in [
            (json!({"prompt": "hi"}), "Name the model to complete with"),
            (json!({"model": "nowhere/model", "prompt": "hi"}), "no installed provider offers"),
            (json!({"model": "qwen3", "prompt": "hi", "messages": []}), "not both"),
            (json!({"model": "qwen3"}), "Give the text to complete"),
            (
                json!({"model": "qwen3", "messages": [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]}),
                "must end with a user message",
            ),
            (json!({"model": "qwen3", "prompt": "  "}), "Message 0 is empty"),
            (
                json!({"model": "qwen3", "prompt": "hi", "options": {"temperature": 0}}),
                "Unknown option 'temperature'; a completion takes reasoningEffort, serviceTier, fastMode",
            ),
            (json!({"model": "qwen3", "prompt": "hi", "output": "json"}), "must be a JSON Schema object"),
            (
                json!({"model": "qwen3", "prompt": "hi", "output": {"type": "nonsense"}}),
                "not a valid JSON Schema",
            ),
            (json!({"model": "qwen3", "text": "hi"}), "{model, prompt | messages, system?, options?, output?"),
            (json!({"model": "qwen3", "prompt": "hi", "segments": [{"content": ""}]}), "segment 0 has no content"),
            (json!({"model": "qwen3", "prompt": "hi", "segmentCodec": "codec"}), "segmentCodec is given without segments"),
            (json!({"model": "qwen3", "prompt": "hi", "segmentFrame": "frame"}), "segmentFrame is given without segments"),
            (json!({"model": "qwen3", "prompt": "hi", "segments": [{"content": "source"}]}), "does not advertise segment mounting for complete"),
        ] {
            let refusal = complete(&orch, args.clone()).await.unwrap_err();
            assert!(refusal.contains(expected), "{args}: {refusal}");
            if expected.starts_with("Name") || expected.starts_with("no installed") {
                assert!(refusal.contains(serving), "{args}: {refusal}");
                assert!(refusal.contains(" more"), "{args}: {refusal}");
            }
        }
    assert!(sent.lock().unwrap().is_empty(), "nothing was sent");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_whose_discovery_failed_is_refused_with_its_error_not_an_install() {
    let (orch, sent, _) = workspace(Vec::new()).await;
    let mut enabled = orch.enabled_providers();
    enabled.push("openrouter".into());
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
        backend: "openrouter".into(),
        models: Vec::new(),
        options: Vec::new(),
        refreshed_at: None,
        error: Some("OpenRouter model catalog request failed: connection refused".into()),
    });
    let refusal = complete(
        &orch,
        json!({"model": "openrouter/anthropic/claude-haiku-5.5", "prompt": "hi"}),
    )
    .await
    .unwrap_err();
    for expected in [
        "openrouter is installed, but its model discovery failed",
        "connection refused",
        "patch cairn://models/catalog",
    ] {
        assert!(refusal.contains(expected), "{refusal}");
    }
    assert!(!refusal.contains("install or"), "{refusal}");
    assert!(sent.lock().unwrap().is_empty());
}
