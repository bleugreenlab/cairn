mod tests {
    use cairn_core::internal::callback::types::{AskUserPayload, TaskPayload};

    #[test]
    fn ask_user_payload_accepts_a_free_form_question_without_options() {
        let payload: AskUserPayload = serde_json::from_value(serde_json::json!({
            "questions": [{"question": "What should change?"}]
        }))
        .unwrap();
        assert_eq!(payload.questions.len(), 1);
        assert!(payload.questions[0].options.is_empty());
    }

    #[test]
    fn ask_user_payload_defaults_missing_multi_select_to_false() {
        let json = serde_json::json!({
            "questions": [{
                "question": "Continue?",
                "header": "Confirm",
                "options": [{"label": "Yes", "description": "Proceed"}]
            }]
        });

        let payload: AskUserPayload = serde_json::from_value(json).unwrap();
        assert!(!payload.questions[0].multi_select);
    }

    #[test]
    fn task_payload_description_is_required() {
        let missing = serde_json::json!({
            "subagentType": "Explore",
            "prompt": "map parser flow"
        });
        assert!(serde_json::from_value::<TaskPayload>(missing).is_err());

        let json = serde_json::json!({
            "subagentType": "Explore",
            "description": "map parser flow",
            "prompt": "trace the parser end to end"
        });
        let task: TaskPayload = serde_json::from_value(json).unwrap();
        assert_eq!(task.description, "map parser flow");
    }

    #[test]
    fn task_payload_parses_output_schema_preset_and_inline() {
        let json = serde_json::json!({
            "subagentType": "PR Review",
            "description": "review",
            "prompt": "review the diff",
            "outputSchema": "review"
        });
        let task: TaskPayload = serde_json::from_value(json).unwrap();
        assert!(matches!(
            task.output_schema,
            Some(cairn_core::models::OutputSchema::Preset(ref n)) if n == "review"
        ));

        let json = serde_json::json!({
            "subagentType": "Explore",
            "description": "score",
            "prompt": "return a score",
            "outputSchema": {"type": "object", "required": ["score"]}
        });
        let task: TaskPayload = serde_json::from_value(json).unwrap();
        assert!(matches!(
            task.output_schema,
            Some(cairn_core::models::OutputSchema::Custom(_))
        ));
    }
}
