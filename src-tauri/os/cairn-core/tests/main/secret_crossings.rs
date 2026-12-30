use crate::secret_crossings_fixtures::*;
use cairn_core::internal::agent_process::stream::{TranscriptEvent, TranscriptJson};

use cairn_core::internal::security::{Crossing, ObservedSafe};

#[test]
fn go_html_safe_json_secret_cannot_cross_the_final_response_guard() {
    const SECRET: &str = "SYNTH-é-<>&\u{2028}\u{2029}-Q7m2Zx9-RedTeam";
    let _guard = register("crossing-go-json-string", SECRET);
    // WHY: independently authored Go encoding/json output, which leaves `é` literal but
    // escapes HTML-sensitive ASCII and both Unicode line separators.
    let serialized = r#"{"credential":"SYNTH-é-\u003c\u003e\u0026\u2028\u2029-Q7m2Zx9-RedTeam"}"#;

    let output = ObservedSafe::observe(
        cairn_core::internal::callback::dispatch_types::DispatchOutput {
            content: serialized.to_string(),
            reminder_images: Vec::new(),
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
    // WHY: independently authored ASCII-only JSON as Python's default json.dumps
    // emits it; serde_json would leave the Unicode literal.
    let serialized = r#"{"credential":"SYNTH-\u00e9-\ud83d\ude00/Q7\"m2Zx9-RedTeam"}"#.to_string();

    let output = ObservedSafe::observe(
        cairn_core::internal::callback::dispatch_types::DispatchOutput {
            content: serialized.clone(),
            reminder_images: Vec::new(),
            reminders: Vec::new(),
            refusal: None,
        },
        Crossing::FinalResponse,
    );

    assert_eq!(output.content, r#"{"credential":"[REDACTED]"}"#);
}

#[tokio::test(flavor = "current_thread")]
async fn reminders_cross_the_final_response_guard_too() {
    const SECRET: &str = "reminder-Dq5Ns9Tj3Wb7Rf";
    let guard = register("crossing-reminder", SECRET);

    let output = ObservedSafe::observe(
        cairn_core::internal::callback::dispatch_types::DispatchOutput {
            content: "ok".to_string(),
            reminder_images: Vec::new(),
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

    // WHY: built through the wire shape to pin the field names the frontend and the
    // transcript reader depend on.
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
