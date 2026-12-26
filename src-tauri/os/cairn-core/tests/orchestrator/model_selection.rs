use cairn_core::execution::model_selection::{
    select, ResolvedConstraints, SelectionContext, TopOfAllotment,
};
use cairn_core::internal::orchestrator::model_selection::*;
use cairn_core::models::PresetOptionValue;
use cairn_models::interface::Catalog;
use cairn_models::supply::SupplyInputs;
use cairn_models::types::catalog::VerbKind;

mod sub_model_tests {
    use super::*;
    use cairn_core::execution::model_selection::testing::{catalog, models, NOW};
    use cairn_core::execution::model_selection::NoLaunchRequirements;

    fn choose(
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        choose_in(catalog(), caller, model, effort)
    }

    fn choose_with_claude_cli(
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        let mut catalog = catalog();
        for provider in &mut catalog.providers {
            if provider.descriptor.key == "claude" {
                provider.serves = ServedVerb::conversation(Wire::ClaudeStreamJson);
            }
        }
        choose_in(catalog, caller, model, None)
    }

    fn choose_in(
        catalog: Catalog,
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        let models = models();
        let caller = CallerLevel {
            band: caller.0.map(str::to_string),
            effort: caller.1.map(str::to_string),
        };
        choose_sub_model(&models, &catalog, &caller, model, effort, |allotment| {
            let ctx = SelectionContext {
                models: &models,
                catalog: &catalog,
                requirements: &NoLaunchRequirements,
                supply: SupplyInputs {
                    store: None,
                    project_id: None,
                    role: None,
                    model: None,
                    committed: &[],
                    waiting: Some(&[]),
                    waiting_incomplete: false,
                    assignments_incomplete: false,
                    subscription_rates: &|_| None,
                    provider_windows: &|_| None,
                    now: NOW,
                },
            };
            select(
                &ctx,
                allotment,
                VerbKind::Complete,
                &ResolvedConstraints::default(),
                &TopOfAllotment,
            )
            .map_err(String::from)
        })
    }

    #[test]
    fn the_default_is_the_lowest_band_and_never_escalates() {
        let choice = choose((Some("lg"), None), None, None).unwrap();
        assert_eq!(choice.band.as_deref(), Some("sm"));
        assert_eq!(choice.model_ref, "claude/haiku");
        assert!(choose((None, None), None, None).is_ok());
        let refused = choose((None, None), Some("md"), None).unwrap_err();
        assert!(refused.contains("the lowest band"), "{refused}");
    }

    #[test]
    fn a_band_or_model_above_the_caller_is_refused_naming_both_bands() {
        assert_eq!(
            choose((Some("lg"), None), Some("md"), None)
                .unwrap()
                .band
                .as_deref(),
            Some("md")
        );
        let refused = choose((Some("sm"), None), Some("md"), None).unwrap_err();
        assert!(
            refused.contains("band md") && refused.contains("band, sm"),
            "{refused}"
        );
        let refused = choose((Some("md"), None), Some("claude/opus"), None).unwrap_err();
        assert!(
            refused.contains("band lg") && refused.contains("band, md"),
            "{refused}"
        );
        let refused = choose((Some("lg"), None), Some("codex/gpt-5.6-terra"), None).unwrap_err();
        assert!(refused.contains("on no band"), "{refused}");
    }

    #[test]
    fn offers_that_start_a_process_per_call_are_never_chosen() {
        let choice = choose_with_claude_cli((Some("lg"), None), Some("md")).unwrap();
        assert_eq!(choice.model_ref, "opencode-go/glm-5.3");
        let refused = choose_with_claude_cli((Some("lg"), None), None).unwrap_err();
        assert!(
            refused.contains("pool sm: claude/haiku completes only by starting a provider process"),
            "{refused}"
        );
        let refused =
            choose_with_claude_cli((Some("lg"), None), Some("claude/sonnet")).unwrap_err();
        assert!(refused.contains("claude-stream-json"), "{refused}");
    }

    #[test]
    fn effort_is_capped_at_the_callers_own() {
        let refused = choose((Some("lg"), Some("medium")), None, Some("high")).unwrap_err();
        assert!(
            refused.contains("above the caller's own effort, medium"),
            "{refused}"
        );
        let choice = choose((Some("lg"), Some("medium")), None, Some("low")).unwrap();
        assert_eq!(
            choice.options.get("reasoningEffort"),
            Some(&PresetOptionValue::Str("low".into()))
        );
        assert!(choose((Some("lg"), None), None, Some("max")).is_ok());
        assert!(choose((Some("lg"), None), None, Some("turbo")).is_err());
    }
}
