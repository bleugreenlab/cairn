use cairn_core::internal::agent_process::stream::TranscriptEvent;
use cairn_core::internal::orchestrator::session::*;
use cairn_session::agent_process::stream::TranscriptJson;

fn recorded(segments: &[PromptSegment]) -> serde_json::Value {
    let full = flatten_prompt_segments(segments);
    let mut offset = 0;
    let map: Vec<_> = segments
            .iter()
            .map(|segment| {
                let span = serde_json::json!({"kind": segment.kind, "byteOffset": offset, "byteLen": segment.text.len()});
                offset += segment.text.len();
                span
            })
            .collect();
    let event = TranscriptEvent {
        event_type: "system:prompt".to_string(),
        session_id: None,
        parent_tool_use_id: None,
        content: Some(full.clone()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(serde_json::json!({
            "backend": "claude",
            "bytes": full.len(),
            "hash": sha256_hex(&full),
            "segments": map,
        })),
    };
    serde_json::from_str(&event.observed().to_event_json()).unwrap()
}

#[test]
fn a_recorded_launch_prompt_rebuilds_exactly_or_not_at_all() {
    let segments = assemble_prompt_segments(
        "cairn",
        Some("workspace"),
        Some("preferences"),
        None,
        Some("role\n<orientation/>"),
        Some("<orientation/>"),
    );
    let event = recorded(&segments);
    let rebuilt = recorded_prompt_segments(&event.to_string()).unwrap();
    assert_eq!(
        rebuilt
            .iter()
            .map(|segment| (segment.kind, segment.text.as_str()))
            .collect::<Vec<_>>(),
        segments
            .iter()
            .map(|segment| (segment.kind, segment.text.as_str()))
            .collect::<Vec<_>>()
    );

    let mut altered = event.clone();
    altered["content"] = serde_json::json!("cairn, archived");
    assert!(recorded_prompt_segments(&altered.to_string()).is_none());
    let mut unmapped = event;
    unmapped["raw"]["segments"] = serde_json::json!([]);
    assert!(recorded_prompt_segments(&unmapped.to_string()).is_none());
}
