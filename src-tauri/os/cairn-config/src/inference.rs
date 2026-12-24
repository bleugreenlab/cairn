use std::collections::{BTreeMap, BTreeSet};

use cairn_models_types::catalog::{Modality, VerbKind};
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InferenceSettings {
    #[serde(default, alias = "recipes", skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<String, InferenceProfileDeclaration>,
    // WHY: the retired `bginf` key is parsed and dropped, since refusing it under
    // deny_unknown_fields would fail the whole settings file.
    #[serde(
        default,
        rename = "bginf",
        skip_serializing,
        deserialize_with = "present"
    )]
    pub retired_bginf_link: bool,
}

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| true)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InferenceProfileDeclaration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verbs: Option<BTreeSet<VerbKind>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_modalities: Option<Vec<Modality>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_modalities: Option<Vec<Modality>>,
}

impl InferenceProfileDeclaration {
    fn validate(&self, profile: &str) -> Result<(), String> {
        let at = format!("inference.profiles.{profile}");
        if profile.trim().is_empty() {
            return Err("inference.profiles entries must name a profile id".into());
        }
        if self.verbs.as_ref().is_some_and(BTreeSet::is_empty) {
            return Err(format!("{at}.verbs names no verb"));
        }
        match (&self.input_modalities, &self.output_modalities) {
            (None, None) if self.verbs.is_none() => Err(format!("{at} declares nothing")),
            (None, None) => Ok(()),
            (Some(input), Some(output)) if !input.is_empty() && !output.is_empty() => Ok(()),
            (Some(_), Some(_)) => Err(format!("{at} declares an empty modality list")),
            _ => Err(format!(
                "{at} declares inputModalities and outputModalities together, or neither"
            )),
        }
    }
}

impl InferenceSettings {
    pub fn validate(&self) -> Result<(), String> {
        self.profiles
            .iter()
            .try_for_each(|(profile, declared)| declared.validate(profile))
    }
}

pub fn parse_settings_update(section: &serde_json::Value) -> Result<InferenceSettings, String> {
    if section.get("bginf").is_some() {
        return Err(
            "inference.bginf retired with bginf: the section takes only `profiles`, and writing it without `bginf` drops the link"
                .into(),
        );
    }
    let inference: InferenceSettings = match section {
        serde_json::Value::Null => Default::default(),
        other => serde_json::from_value(other.clone())
            .map_err(|_| "Invalid inference profile declarations")?,
    };
    if inference.profiles.keys().any(|id| {
        id.chars().any(|c| {
            c.is_control()
                || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
    }) {
        return Err("Inference profile ids must not contain control characters".into());
    }
    inference.validate()?;
    Ok(inference)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_retired_link_is_accepted_and_never_written() {
        let parsed: InferenceSettings = serde_yaml::from_str(
            "bginf: {url: 'http://10.20.20.16:4100', machines: {halo: fedora}}\nprofiles: {r: {verbs: [session]}}\n",
        )
        .unwrap();
        assert!(parsed.retired_bginf_link);
        assert!(parsed.profiles.contains_key("r"));
        let written = serde_yaml::to_string(&parsed).unwrap();
        let reread: InferenceSettings = serde_yaml::from_str(&written).unwrap();
        assert_eq!(reread.profiles, parsed.profiles);
    }

    #[test]
    fn declarations_written_as_recipes_load_and_are_written_as_profiles() {
        let parsed: InferenceSettings =
            serde_yaml::from_str("recipes: {dsv4f-tp2: {verbs: [session]}}\n").unwrap();
        assert!(parsed.profiles.contains_key("dsv4f-tp2"));
        let written = serde_yaml::to_string(&parsed).unwrap();
        assert!(written.starts_with("profiles:"), "{written}");
    }

    #[test]
    fn a_profile_declaration_parses_and_says_something_whole() {
        let parsed: InferenceSettings = serde_json::from_value(serde_json::json!({
            "profiles": {"dsv4f-tp2": {
                "verbs": ["complete", "session", "decide"],
                "inputModalities": ["text", "image"],
                "outputModalities": ["text"]
            }}
        }))
        .unwrap();
        parsed.validate().unwrap();
        let declared = &parsed.profiles["dsv4f-tp2"];
        assert_eq!(
            declared.verbs,
            Some(BTreeSet::from([
                VerbKind::Complete,
                VerbKind::Session,
                VerbKind::Decide
            ]))
        );
        assert_eq!(
            declared.input_modalities,
            Some(vec![Modality::Text, Modality::Image])
        );

        let refused = |declared: serde_json::Value| {
            let parsed: InferenceSettings =
                serde_json::from_value(serde_json::json!({"profiles": {"r": declared}})).unwrap();
            parsed.validate().unwrap_err()
        };
        refused(serde_json::json!({}));
        refused(serde_json::json!({"verbs": []}));
        refused(serde_json::json!({"inputModalities": ["text"]}));
        refused(serde_json::json!({
            "inputModalities": [], "outputModalities": ["text"]
        }));
        let verbs_only: InferenceSettings = serde_json::from_value(serde_json::json!({
            "profiles": {"r": {"verbs": ["embed"]}}
        }))
        .unwrap();
        assert!(verbs_only.validate().is_ok());
    }
}
