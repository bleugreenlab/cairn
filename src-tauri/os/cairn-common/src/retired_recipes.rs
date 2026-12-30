const EQUIVALENTS: &[(&str, &str)] = &[
    ("build", "{}"),
    ("planbuild", "{}"),
    ("chore", r#"{"addons":[],"review":false}"#),
    ("report", r#"{"deliver":"report"}"#),
    ("lead", r#"{"addons":["plan","team"]}"#),
    ("coordinator", r#"{"addons":["coordinate"],"review":false}"#),
    (
        "setup",
        r#"{"addons":[],"review":false,"skills":["setup","project-config"]}"#,
    ),
];

const SHIPPED_ADDRESSES: &[&str] = &["cairn://packs/core/recipes/", "cairn://recipes/"];

const GENERAL_SHAPE: &str = "{agent?, deliver?, addons?, review?, models?, skills?}";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsPlace {
    ExecutionObject,
    Payload,
}

pub fn names() -> impl Iterator<Item = &'static str> {
    EQUIVALENTS.iter().map(|(name, _)| *name)
}

pub fn equivalent(recipe: &str) -> Option<&'static str> {
    let recipe = recipe.trim();
    let name = SHIPPED_ADDRESSES
        .iter()
        .find_map(|address| recipe.strip_prefix(address))
        .unwrap_or(recipe);
    EQUIVALENTS
        .iter()
        .find(|(former, _)| former.eq_ignore_ascii_case(name))
        .map(|(_, settings)| *settings)
}

pub fn guidance(recipe: Option<&str>, place: SettingsPlace) -> String {
    let spelled = |settings: &str| match place {
        SettingsPlace::ExecutionObject => format!("`execution: {settings}`"),
        SettingsPlace::Payload => format!("`{settings}`"),
    };
    let recipe = recipe.map(str::trim).filter(|recipe| !recipe.is_empty());
    match recipe.and_then(|recipe| Some((recipe, equivalent(recipe)?))) {
        Some((recipe, settings)) => {
            format!("In place of `{recipe}`, send {}.", spelled(settings))
        }
        None => format!(
            "Describe the execution with {}; {} starts with the defaults: a reviewed PR, planned \
             first.",
            spelled(GENERAL_SHAPE),
            spelled("{}")
        ),
    }
}

pub fn refusal(key: &str, recipe: Option<&str>, place: SettingsPlace) -> String {
    format!(
        "`{key}` is not accepted: recipes are retired. {}",
        guidance(recipe, place)
    )
}

pub fn address_refusal(uri: &str) -> Option<String> {
    let address = uri.split('?').next()?.trim_end_matches('/');
    let segments: Vec<&str> = address.strip_prefix("cairn://")?.split('/').collect();
    if !matches!(
        segments.as_slice(),
        ["recipes", ..] | ["p" | "packs", _, "recipes", ..]
    ) {
        return None;
    }
    Some(format!(
        "`{address}` no longer opens: recipes are retired. {} The settings go in the payload when \
         you file an issue; cairn://skills/recipe-authoring explains them.",
        guidance(Some(address), SettingsPlace::ExecutionObject)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_shipped_name_and_address_answers_with_its_settings() {
        for name in names() {
            let settings = equivalent(name).unwrap();
            serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(settings).unwrap();
            for spelling in [
                name.to_ascii_uppercase(),
                format!(" {name} "),
                format!("cairn://recipes/{name}"),
                format!("cairn://packs/core/recipes/{name}"),
            ] {
                assert_eq!(equivalent(&spelling), Some(settings), "{spelling}");
            }
        }
        assert_eq!(
            refusal("payload.recipe", Some("chore"), SettingsPlace::Payload),
            "`payload.recipe` is not accepted: recipes are retired. In place of `chore`, send \
             `{\"addons\":[],\"review\":false}`."
        );
    }

    #[test]
    fn a_retired_address_answers_with_the_settings_that_replace_it() {
        for uri in [
            "cairn://recipes/chore",
            "cairn://recipes/chore/",
            "cairn://recipes/chore?format=json",
            "cairn://packs/core/recipes/chore",
        ] {
            let hint = address_refusal(uri).unwrap();
            assert!(
                hint.contains(r#"`execution: {"addons":[],"review":false}`"#),
                "{hint}"
            );
            assert!(hint.contains("cairn://skills/recipe-authoring"), "{hint}");
        }
        for uri in [
            "cairn://recipes",
            "cairn://recipes?limit=5",
            "cairn://recipes/chore/x",
            "cairn://recipes/autoresearch",
            "cairn://p/rs/recipes",
            "cairn://p/rs/recipes/build",
            "cairn://packs/other/recipes/build",
        ] {
            let hint = address_refusal(uri).unwrap();
            assert!(hint.contains(GENERAL_SHAPE), "{hint}");
        }
    }

    #[test]
    fn only_recipe_addresses_are_answered_as_retired() {
        for uri in [
            "cairn://inference/recipes",
            "cairn://p/cairn/t/ui/pages/recipes",
            "cairn://p/cairn/t/ui/buckets/recipes/a.txt",
            "cairn://recipesx",
            "cairn://p/recipes",
            "cairn:~/recipes",
            "file:recipes/build.yaml",
        ] {
            assert_eq!(address_refusal(uri), None, "{uri}");
        }
    }

    #[test]
    fn a_name_cairn_never_shipped_is_answered_with_the_general_shape() {
        for recipe in [
            None,
            Some(""),
            Some("autoresearch"),
            Some("cairn://p/rs/recipes/build"),
        ] {
            let refusal = refusal(
                "payload.execution.recipe",
                recipe,
                SettingsPlace::ExecutionObject,
            );
            assert!(refusal.contains(GENERAL_SHAPE), "{refusal}");
            assert!(refusal.contains("`execution: {}`"), "{refusal}");
        }
    }
}
