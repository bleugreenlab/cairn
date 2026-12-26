use cairn_core::execution::snapshot_edit::*;
use cairn_core::models::AgentSnapshot;

mod tests {
    use super::*;

    #[test]
    fn account_patch_preserves_latest_prompt_and_previous_overrides() {
        let latest: AgentSnapshot = serde_json::from_value(serde_json::json!({
            "id": "thread", "name": "Thread", "description": "", "prompt": "Latest definition",
            "editedKeys": ["selection"]
        }))
        .unwrap();
        let patch = serde_json::json!({
            "providerAccount": {"account": "work"},
            "editedKeys": ["prompt"], "editedAt": 42
        });
        let mut after =
            cairn_core::models::merge_agent_patch(Some(&latest), patch.as_object().unwrap())
                .unwrap();
        let changed = changed_keys(Some(&latest), &after);
        assert_eq!(changed, vec!["providerAccount"]);
        after.edited_keys.extend(changed);
        assert_eq!(after.prompt, "Latest definition");
        assert_eq!(
            after.edited_keys,
            ["providerAccount".to_string(), "selection".to_string()].into()
        );
        assert!(changed_keys(Some(&after), &after).is_empty());
    }
}
