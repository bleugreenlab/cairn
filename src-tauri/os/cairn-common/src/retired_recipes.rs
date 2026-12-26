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
