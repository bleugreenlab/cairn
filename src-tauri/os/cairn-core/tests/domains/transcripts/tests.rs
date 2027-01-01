use cairn_core::transcripts::{format_transcript_full, LAUNCH_EVENT_TYPE, LAUNCH_LABEL};

#[test]
fn format_transcript_full_renders_core_event_types() {
    let events = vec![
        (
            "run-1".to_string(),
            0,
            "user".to_string(),
            serde_json::json!({"content":"hello"}).to_string(),
        ),
        (
            "run-1".to_string(),
            1,
            "assistant".to_string(),
            serde_json::json!({"content":"hi there"}).to_string(),
        ),
        (
            "run-1".to_string(),
            2,
            "tool_result".to_string(),
            serde_json::json!({"toolResult":"done"}).to_string(),
        ),
    ];

    let rendered = format_transcript_full(&events);
    assert!(rendered.contains("**User:** hello"));
    assert!(rendered.contains("**Assistant:** hi there"));
    assert!(rendered.contains("**Tool Result (tool):**\ndone"));
}

#[test]
fn format_transcript_full_labels_a_launch_prompt_without_claiming_a_speaker() {
    let task = "Fix the panic in the CLI logger";
    let events = vec![(
        "run-1".to_string(),
        0,
        LAUNCH_EVENT_TYPE.to_string(),
        serde_json::json!({ "content": task }).to_string(),
    )];

    let rendered = format_transcript_full(&events);
    assert!(
        rendered.contains(&format!("{}{task}", LAUNCH_LABEL)),
        "the task must survive a faithful rendering: {rendered}"
    );
}
