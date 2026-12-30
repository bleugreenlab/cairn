mod tests;

use cairn_core::authorization::fence::*;
use cairn_core::internal::callback::types::McpCallbackRequest;

#[test]
fn a_fenced_replay_selects_by_stream_not_command_and_withholds_batch_publication() {
    let first = serde_json::json!({"command": "same", "timeout": 1});
    let denied = serde_json::json!({"command": "same", "timeout": 2});
    let last = serde_json::json!({"command": "other"});
    let mut original = McpCallbackRequest {
        tool: "run".into(),
        tool_use_id: Some("call:one".into()),
        payload: serde_json::json!({
            "commands": [first, denied, last],
            "executor": {"name": "fixed"},
            "sequential": true,
            "commit_msg": "publish both",
            "conflict_markers_reason": "fixture",
        }),
        ..Default::default()
    };
    let selected = fenced_item_selection(&original, Some("call:one:1")).unwrap();
    assert_eq!(selected.request.tool_use_id, original.tool_use_id);
    assert_eq!(
        selected.request.payload,
        serde_json::json!({
            "commands": [denied],
            "executor": {"name": "fixed"},
            "sequential": true,
        })
    );
    assert!(selected.withheld_commit);
    assert_eq!(original.payload["commands"].as_array().unwrap().len(), 3);

    for stream in [
        None,
        Some("other:1"),
        Some("call:one:01"),
        Some("call:one:3"),
        Some("call:one:check-1"),
    ] {
        assert!(
            fenced_item_selection(&original, stream).is_none(),
            "{stream:?}"
        );
    }
    original.payload["commands"] = serde_json::json!([denied]);
    let legacy = fenced_item_selection(&original, None).unwrap();
    assert_eq!(legacy.request.payload, original.payload);
    for item in [
        serde_json::json!({}),
        serde_json::json!({"target": "cairn:~/tools/probe"}),
        serde_json::json!({"target": "cairn://p/test/t/harness/refusals/tools/probe"}),
    ] {
        original.payload["commands"] = serde_json::json!([item]);
        assert!(fenced_item_selection(&original, None).is_none());
    }
}
