use cairn_core::execution::recipe_resolution::*;

mod tests {
    pub use super::testing::*;
    use super::*;
    fn candidate(id: &str, description: &str) -> RecipeCandidate {
        RecipeCandidate {
            id: id.to_string(),
            name: id.to_uppercase(),
            description: Some(description.to_string()),
        }
    }
    fn candidates() -> Vec<RecipeCandidate> {
        vec![
            candidate("build", "plan, then build"),
            candidate("chore", "build it"),
        ]
    }
    fn pick(recipe: &str) -> ChooserVerdict {
        ChooserVerdict::Pick {
            recipe: recipe.to_string(),
            reason: "a small fix".to_string(),
            confidence: Some(0.82),
            measured_by: "decide:qwen@v1".to_string(),
        }
    }
    fn set(id: &str) -> DefaultRecipe {
        DefaultRecipe {
            id: id.to_string(),
            set: true,
        }
    }
    fn unset() -> DefaultRecipe {
        DefaultRecipe {
            id: "build".to_string(),
            set: false,
        }
    }
    fn abstain() -> ChooserVerdict {
        ChooserVerdict::Abstain {
            measured_by: "decide:qwen@v1".to_string(),
            reason: "too close to call".to_string(),
        }
    }
    #[test]
    fn a_default_that_does_not_load_refuses_naming_the_setting_and_the_id() {
        settle(None, candidates(), None, set("gone"), |_| {
            Err("Recipe not found: gone".to_string())
        })
        .unwrap_err();
    }
    #[test]
    fn a_deciding_choosers_pick_in_the_set_is_chosen_with_its_answerer() {
        let resolved = settle(
            None,
            candidates(),
            Some((pick("build"), true)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(resolved.recipe, "build");
        assert_eq!(resolved.source, RecipeSource::Chosen);
        assert_eq!(resolved.measured_by, "decide:qwen@v1");
        assert_eq!(resolved.confidence, Some(0.82));
    }
    #[test]
    fn an_abstain_falls_back_to_the_default_labelled_as_a_fallback() {
        let resolved = settle(
            None,
            candidates(),
            Some((abstain(), true)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(resolved.source, RecipeSource::DefaultAfterAbstain);
        assert_eq!(
            resolved.abstain_reason.as_deref(),
            Some("too close to call")
        );
    }
    #[test]
    fn a_pick_outside_the_candidate_set_is_read_as_an_abstain() {
        let resolved = settle(
            None,
            candidates(),
            Some((pick("setup"), true)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(resolved.recipe, "chore");
        assert_eq!(resolved.source, RecipeSource::DefaultAfterAbstain);
        let opinion = resolved.chooser.unwrap();
        assert_eq!(opinion.recipe, None);
    }
    #[test]
    fn a_shadow_chooser_is_recorded_beside_what_ran() {
        let unnamed = settle(
            None,
            candidates(),
            Some((pick("build"), false)),
            set("chore"),
            loads,
        )
        .unwrap();
        assert_eq!(unnamed.recipe, "chore");
        assert_eq!(unnamed.source, RecipeSource::WorkspaceDefault);
        assert_eq!(
            unnamed.chooser.as_ref().unwrap().recipe.as_deref(),
            Some("build")
        );

        let named = settle(
            Some(FiledRecipe::named("chore")),
            candidates(),
            Some((pick("build"), true)),
            unset(),
            loads,
        )
        .unwrap();
        assert_eq!(named.recipe, "chore");
        assert_eq!(named.source, RecipeSource::Named);
        assert_eq!(
            named.chooser.as_ref().unwrap().recipe.as_deref(),
            Some("build")
        );
    }
    #[test]
    fn the_candidates_hash_ignores_order_and_moves_with_a_description() {
        let mut reversed = candidates();
        reversed.reverse();
        assert_eq!(candidates_hash(&candidates()), candidates_hash(&reversed));
        let mut edited = candidates();
        edited[0].description = Some("plan, then build, then review".into());
        assert_ne!(candidates_hash(&candidates()), candidates_hash(&edited));
    }
    #[test]
    fn a_former_name_as_default_is_carried_to_its_current_recipe_and_said() {
        let resolved = settle(None, candidates(), None, set("PlanBuild"), |id| {
            Ok(current_recipe_name(id).unwrap_or(id).to_string())
        })
        .unwrap();
        assert_eq!(resolved.recipe, "build");
        assert_eq!(resolved.former_name.as_deref(), Some("PlanBuild"));
        assert!(resolved
            .reason
            .contains("`PlanBuild`, the former name of `build`"));
        assert!(resolved
            .renamed_line()
            .unwrap()
            .starts_with("Filed on `build`: `PlanBuild` is its former name, which the workspace setting defaultRecipe still names"));

        let shipped = settle(None, candidates(), None, unset(), loads).unwrap();
        assert_eq!(shipped.recipe, "build");
        assert_eq!(shipped.measured_by, "defaultRecipe unset");
        assert_eq!(shipped.renamed_line(), None);
    }
}
