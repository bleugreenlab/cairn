use cairn_core::execution::launch_preview::*;
use cairn_core::models::ModelSelection;

mod tests {
    use super::*;

    fn selection(backend: &str, model: &str) -> ModelSelection {
        ModelSelection {
            backend: backend.to_string(),
            model: model.into(),
        }
    }

    #[test]
    fn offers_drop_what_the_door_refuses_and_repeat_nothing() {
        let offered = admitted_offers(
            [
                "claude/sonnet",
                "codex/gpt-5",
                "claude/sonnet",
                "ollama/gemma4:e4b",
                "not a model ref",
            ]
            .into_iter(),
            &|selection: &ModelSelection| selection.backend != "codex",
        );
        assert_eq!(
            offered,
            vec![
                selection("claude", "sonnet"),
                selection("ollama", "gemma4:e4b")
            ]
        );
    }
}
