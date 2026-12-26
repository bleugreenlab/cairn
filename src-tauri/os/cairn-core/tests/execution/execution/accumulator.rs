use cairn_core::execution::accumulator::*;
use cairn_core::models::{AccumulationScope, Recipe, RecipeNodeType};

mod tests {
    use super::*;
    use cairn_core::models::EventFilter;

    #[test]
    fn extract_group_key_snake_case_lookup() {
        let payload = serde_json::json!({"skillId": "code-review"});
        assert_eq!(
            extract_group_key(&payload, "skill_id"),
            Some("code-review".to_string())
        );
    }

    #[test]
    fn extract_group_key_number_field() {
        let payload = serde_json::json!({"issueNumber": 42});
        assert_eq!(
            extract_group_key(&payload, "issueNumber"),
            Some("42".to_string())
        );
    }

    #[test]
    fn extract_group_key_missing_field() {
        let payload = serde_json::json!({"skillId": "code-review"});
        assert_eq!(extract_group_key(&payload, "nonexistent"), None);
    }

    #[test]
    fn extract_group_key_null_field() {
        let payload = serde_json::json!({"skillId": null});
        assert_eq!(
            extract_group_key(&payload, "skillId"),
            Some("_null".to_string())
        );
    }

    #[test]
    fn policy_none_when_every_is_1() {
        let recipe = make_recipe(Some(EventFilter {
            job_status: None,
            skill_ids: None,
            node_filter: None,
            every: Some(1),
            group_by: Some("skillId".to_string()),
            accumulation_scope: None,
            time_window_secs: None,
        }));
        assert!(get_accumulation_policy(&recipe).is_none());
    }

    #[test]
    fn policy_some_when_every_gt_1() {
        let recipe = make_recipe(Some(EventFilter {
            job_status: None,
            skill_ids: Some(vec!["code-review".to_string()]),
            node_filter: None,
            every: Some(4),
            group_by: Some("skillId".to_string()),
            accumulation_scope: None,
            time_window_secs: None,
        }));
        let policy = get_accumulation_policy(&recipe).unwrap();
        assert_eq!(policy.every, 4);
        assert_eq!(policy.group_by, "skillId");
        assert_eq!(policy.scope, AccumulationScope::Project);
    }

    #[test]
    fn policy_respects_scope_override() {
        let recipe = make_recipe(Some(EventFilter {
            job_status: None,
            skill_ids: None,
            node_filter: None,
            every: Some(3),
            group_by: Some("status".to_string()),
            accumulation_scope: Some(AccumulationScope::Global),
            time_window_secs: Some(3600),
        }));
        let policy = get_accumulation_policy(&recipe).unwrap();
        assert_eq!(policy.scope, AccumulationScope::Global);
        assert_eq!(policy.time_window_secs, Some(3600));
    }

    #[test]
    fn accumulated_payload_structure() {
        let events = vec![
            serde_json::json!({"eventId": "e1", "skillId": "cr", "_accumulatedAt": 100}),
            serde_json::json!({"eventId": "e2", "skillId": "cr", "_accumulatedAt": 200}),
        ];
        let payload = build_accumulated_payload("cr", 2, &events, 100, 200);

        assert_eq!(payload["accumulated"], true);
        assert_eq!(payload["groupKey"], "cr");
        assert_eq!(payload["threshold"], 2);
        assert_eq!(payload["eventCount"], 2);
        assert_eq!(payload["firstEventAt"], 100);
        assert_eq!(payload["lastEventAt"], 200);

        let events = payload["events"].as_array().unwrap();
        assert!(events[0].get("_accumulatedAt").is_none());
        assert_eq!(events[0]["eventId"], "e1");
    }

    #[test]
    fn event_filter_backward_compat_no_new_fields() {
        let json = r#"{"jobStatus":["complete"]}"#;
        let filter: EventFilter = serde_json::from_str(json).unwrap();
        assert_eq!(filter.job_status, Some(vec!["complete".to_string()]));
        assert!(filter.every.is_none());
        assert!(filter.group_by.is_none());
        assert!(filter.accumulation_scope.is_none());
        assert!(filter.time_window_secs.is_none());
    }

    fn make_recipe(event_filter: Option<EventFilter>) -> Recipe {
        use cairn_core::models::{NodePosition, RecipeNode, RecipeTrigger, TriggerConfig};

        Recipe {
            execution: None,
            branch_targets: cairn_db::models::default_branch_targets(),
            id: "r1".to_string(),
            name: "Test".to_string(),
            description: None,
            trigger: RecipeTrigger::SkillCalled,
            workspace_id: None,
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![RecipeNode {
                id: "t1".to_string(),
                node_type: RecipeNodeType::Trigger,
                name: "Trigger".to_string(),
                position: NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: Some(TriggerConfig {
                    trigger_type: RecipeTrigger::SkillCalled,
                    scope: None,
                    schedule_config: None,
                    event_filter,
                }),
                agent_config: None,
                action_config: None,
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            }],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        }
    }
}
