use crate::secret_crossings_fixtures::*;
use cairn_core::internal::agent_process::stream::TranscriptEvent;
use cairn_core::internal::dispatch::dispatch_tool;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::security::{Crossing, ObservedSafe};
use cairn_session::agent_process::stream::TranscriptJson;
#[test]
fn go_html_safe_json_secret_cannot_cross_the_final_response_guard() {
    const SECRET: &str = "SYNTH-é-<>&\u{2028}\u{2029}-Q7m2Zx9-RedTeam";
    let _guard = register("crossing-go-json-string", SECRET);
    // Independently authored Go encoding/json output. Go leaves `é` literal but
    // escapes HTML-sensitive ASCII and both Unicode line separators.
    let serialized = r#"{"credential":"SYNTH-é-\u003c\u003e\u0026\u2028\u2029-Q7m2Zx9-RedTeam"}"#;

    let output = ObservedSafe::observe(
        cairn_core::internal::dispatch::DispatchOutput {
            content: serialized.to_string(),
            reminders: Vec::new(),
            refusal: None,
        },
        Crossing::FinalResponse,
    );

    assert_eq!(output.content, r#"{"credential":"[REDACTED]"}"#);
}
#[test]
fn json_stringified_secret_cannot_cross_the_final_response_guard() {
    const SECRET: &str = "SYNTH-é-😀/Q7\"m2Zx9-RedTeam";
    let _guard = register("crossing-json-string", SECRET);
    // Independently authored ASCII-only JSON as emitted by Python's default
    // json.dumps, not serde_json (which leaves Unicode literal).
    let serialized = r#"{"credential":"SYNTH-\u00e9-\ud83d\ude00/Q7\"m2Zx9-RedTeam"}"#.to_string();

    let output = ObservedSafe::observe(
        cairn_core::internal::dispatch::DispatchOutput {
            content: serialized.clone(),
            reminders: Vec::new(),
            refusal: None,
        },
        Crossing::FinalResponse,
    );

    assert_eq!(output.content, r#"{"credential":"[REDACTED]"}"#);
}
fn read_request(path: &str) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some("run-1".to_string()),
        tool: "read".to_string(),
        payload: serde_json::json!({ "path": path }),
        tool_use_id: None,
        origin: None,
    }
}
#[tokio::test(flavor = "current_thread")]
async fn a_model_write_carrying_a_registered_secret_is_refused_before_any_side_effect() {
    const SECRET: &str = "inbound-JqR7t2Vm9Xa4Zc";
    let _guard = register("crossing-inbound", SECRET);
    let (_temp, orch) = fixture().await;

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("leak.txt");
    let request = write_request(
        &format!("file:{}", target.display()),
        &format!("export TOKEN={SECRET}\n"),
    );

    let output = dispatch_tool(&orch, &request).await.into_inner();

    assert!(
        output.content.contains("was refused"),
        "expected a refusal, got: {}",
        output.content
    );
    // The write handler always answers with a change report, successful or not.
    // Its absence is the evidence that no handler ran at all — which is what
    // "before any side effect" means, and is stronger than checking one file.
    assert!(
        !output.content.contains("\"applied\""),
        "the handler must never run, so no change report may exist: {}",
        output.content
    );
    // The refusal must not become an oracle for probing the registry.
    assert!(
        !output.content.contains(SECRET),
        "the refusal must not echo the value"
    );
    assert!(
        !output.content.contains("crossing-inbound"),
        "the refusal must not name which secret matched"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn reading_a_file_that_contains_a_registered_secret_returns_it_redacted() {
    const SECRET: &str = "onread-Cv4Gm8Pk2Zx6Ly";
    let _guard = register("crossing-read", SECRET);
    let (_temp, orch) = fixture().await;

    // The file predates the registration and was authored outside the model, so
    // it is left alone on disk; only what the model *observes* is sanitized.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing.env");
    let on_disk = format!("TOKEN={SECRET}\nSHA=f7d6a7a84a958f847a91f491cdb9908192b9a338\n");
    std::fs::write(&path, &on_disk).unwrap();

    let output = dispatch_tool(&orch, &read_request(&format!("file:{}", path.display())))
        .await
        .into_inner();

    assert!(
        !output.content.contains(SECRET),
        "the model must not observe the plaintext: {}",
        output.content
    );
    assert!(
        output.content.contains("[REDACTED]"),
        "the redaction must be visible, not silent: {}",
        output.content
    );
    assert!(
        output
            .content
            .contains("f7d6a7a84a958f847a91f491cdb9908192b9a338"),
        "an unrelated content hash must survive untouched: {}",
        output.content
    );
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        on_disk,
        "reading must never rewrite the file on disk"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn reminders_cross_the_final_response_guard_too() {
    const SECRET: &str = "reminder-Dq5Ns9Tj3Wb7Rf";
    let guard = register("crossing-reminder", SECRET);

    let output = ObservedSafe::observe(
        cairn_core::internal::dispatch::DispatchOutput {
            content: "ok".to_string(),
            reminders: vec![format!("a queued message mentioning {SECRET}")],
            refusal: None,
        },
        Crossing::FinalResponse,
    );

    assert!(!output.reminders[0].contains(SECRET));
    assert!(output.reminders[0].contains("[REDACTED]"));
    drop(guard);
}
#[test]
fn every_transcript_field_that_can_carry_backend_text_is_sanitized() {
    const SECRET: &str = "transcript-Ek7Uy1Io4Pa8Sd";
    let _guard = register("crossing-transcript", SECRET);

    // Built through the wire shape rather than the struct literal, so this test
    // also pins the field names the frontend and the transcript reader depend on.
    let event: TranscriptEvent = serde_json::from_value(serde_json::json!({
        "eventType": "assistant",
        "sessionId": "sess-1",
        "parentToolUseId": null,
        "content": format!("here it is: {SECRET}"),
        "thinking": format!("thinking about {SECRET}"),
        "toolName": "run",
        "toolInput": {"commands": [{"command": format!("echo {SECRET}")}]},
        "toolUses": [{"id": "toolu_1", "name": "run", "input": {"cmd": SECRET}}],
        "toolUseId": "toolu_1",
        "toolResult": format!("stdout: {SECRET}"),
        "isError": false,
        "raw": {"message": {"residue": SECRET}},
    }))
    .expect("transcript event deserializes from its wire shape");

    let json = event.observed().to_event_json();
    assert!(
        !json.contains(SECRET),
        "no transcript field may carry the plaintext: {json}"
    );
    assert!(json.contains("[REDACTED]"));
    // Identity fields must survive: redacting one would break reconstruction.
    assert!(json.contains("sess-1"));
    assert!(json.contains("toolu_1"));
}

#[test]
fn attention_attestation_does_not_survive_a_transcript_rewrite() {
    const SECRET: &str = "attention-test-Ek7Uy1Io4Pa8Sd";
    let _guard = register("crossing-attention-attestation", SECRET);
    let item = |header: &str, id: &str| {
        serde_json::json!({
            "event_type": "user",
            "content": format!("{header}écho"),
            "operator_message_id": id,
            "operator_content_range": {"start": header.len(), "end": header.len() + "écho".len()},
        })
    };
    let unchanged = item("ordinary header: ", "untouched");
    let event: TranscriptEvent = serde_json::from_value(serde_json::json!({
        "eventType": "attention:briefing",
        "isError": false,
        "raw": {"delivery_items": [item(&format!("{SECRET}: "), "scrubbed"), unchanged.clone()]},
    }))
    .unwrap();

    let json = event.observed().to_event_json();
    let event: serde_json::Value = serde_json::from_str(&json).unwrap();
    let items = event["raw"]["delivery_items"].as_array().unwrap();
    assert_eq!(items[0]["content"], "[REDACTED]: écho");
    assert!(items[0].get("operator_content_range").is_none());
    assert!(items[0].get("operator_message_id").is_none());
    assert_eq!(items[1], unchanged);
}
