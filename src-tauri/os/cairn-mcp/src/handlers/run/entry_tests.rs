use super::entry::{handle_run, refuse_malformed_items, wait_item};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::runs::batches::types::RunPayload;

#[cfg(test)]
#[tokio::test]
async fn run_handler_refuses_pins_before_dispatching_progressless_items() {
    use serde_json::json;

    let orch = cairn_core::internal::runs::batches::testing::env().await;
    for item in [
        json!({"waitFor":{"duration":"1s"},"pinned_metrics":[]}),
        json!({"code":"1","interpreter":"python","repl":"test","pinnedMetrics":[]}),
        json!({"target":"cairn://mcp/example/tool","pinned_metrics":[]}),
        json!({"target":"cairn://workflows/example","pinned_metrics":[]}),
        json!({"target":"cairn://responses/example","pinned_metrics":[]}),
        json!({"command":"true","pinned_metrics":["loss"," loss "]}),
    ] {
        let request = McpCallbackRequest {
            payload: json!({"commands":[item]}),
            ..Default::default()
        };
        let reply = handle_run(&orch, &request).await;
        assert!(reply.contains("commands[0].pinned_metrics"), "{reply}");
    }
}

#[cfg(test)]
#[test]
fn a_wait_is_alone_in_its_call() {
    use serde_json::json;
    let wait = json!({"waitFor": {"duration": "3m"}});
    let judged = |call: serde_json::Value| {
        let payload: RunPayload = serde_json::from_value(call).unwrap();
        refuse_malformed_items(&payload).unwrap();
        wait_item(&payload).unwrap().map(drop)
    };
    assert!(judged(json!({"commands": [wait]})).is_ok());
    for (call, said) in [
        (
            json!({"commands": [wait, {"command": "true"}]}),
            "only item",
        ),
        (json!({"commands": [wait], "branch": "main"}), "branch"),
        (json!({"commands": [wait], "commit_msg": "m"}), "commit_msg"),
        (
            json!({"commands": [wait], "sequential": true}),
            "sequential",
        ),
    ] {
        assert!(judged(call).unwrap_err().contains(said), "{said}");
    }
}

#[cfg(test)]
#[test]
fn one_malformed_item_refuses_the_whole_call_by_location() {
    use serde_json::json;
    for (item, said) in [
        (
            json!({"command": "a", "target": "b"}),
            "both `command` and `target`",
        ),
        (json!({"description": "nothing"}), "none of `command`"),
        (json!({"code": "1"}), "no `interpreter`"),
        (
            json!({"command": "a", "interpreter": "python"}),
            "no `code`",
        ),
        (
            json!({"code": "1", "interpreter": "python", "payload": {}}),
            "both `code` and `payload`",
        ),
        (
            json!({"repl": "r", "command": "a"}),
            "`repl` with `command`",
        ),
        (
            json!({"repl": "r", "code": "1"}),
            "`repl` but no `interpreter`",
        ),
    ] {
        let payload =
            serde_json::from_value(json!({"commands": [{"command": "true"}, item]})).unwrap();
        let refusal = refuse_malformed_items(&payload).unwrap_err();
        assert!(
            refusal.starts_with("commands[1]") && refusal.contains(said),
            "{refusal}"
        );
    }
    for (executor, said) in [
        (json!({"name": "m", "os": "linux"}), "never both"),
        (json!({}), "at least one"),
    ] {
        let payload = serde_json::from_value(
            json!({"commands": [{"command": "true"}], "executor": executor}),
        )
        .unwrap();
        assert!(refuse_malformed_items(&payload).unwrap_err().contains(said));
    }
}
