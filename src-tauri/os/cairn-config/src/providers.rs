use cairn_models_types::catalog::resolved_backend_for_model;

pub fn effective_backend_name(
    selection: Option<&crate::models::ModelSelection>,
    model: Option<&str>,
) -> Option<String> {
    let Some(model) = model else {
        return selection.map(|selection| selection.backend.clone());
    };
    // WHY: a selection naming the job's own model speaks for its provider,
    // because Ollama and custom model names carry none.
    match selection.filter(|selection| selection.model.as_str() == model) {
        Some(selection) => Some(selection.backend.clone()),
        None => Some(resolved_backend_for_model(model).to_string()),
    }
}

#[cfg(test)]
mod effective_selection_tests {
    use super::*;
    use crate::models::Model;
    fn selection(backend: &str, model: &str) -> crate::models::ModelSelection {
        crate::models::ModelSelection::new(backend, Model::new(model))
    }

    #[test]
    fn an_agent_default_never_reinterprets_the_job_model() {
        assert_eq!(
            effective_backend_name(Some(&selection("codex", "gpt-5.6-sol")), Some("fable"))
                .as_deref(),
            Some("claude")
        );
    }

    #[test]
    fn an_explicit_codex_model_resolves_to_codex() {
        assert_eq!(
            effective_backend_name(Some(&selection("claude", "fable")), Some("gpt-5.6-sol"))
                .as_deref(),
            Some("codex")
        );
    }

    #[test]
    fn a_matching_selection_speaks_for_its_model() {
        assert_eq!(
            effective_backend_name(Some(&selection("ollama", "gemma4:e4b")), Some("gemma4:e4b"))
                .as_deref(),
            Some("ollama")
        );
    }

    #[test]
    fn without_a_job_model_the_agent_selection_answers() {
        assert_eq!(
            effective_backend_name(Some(&selection("codex", "gpt-5.6-sol")), None).as_deref(),
            Some("codex")
        );
    }
}
