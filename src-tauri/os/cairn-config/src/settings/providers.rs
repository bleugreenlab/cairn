use crate::models::Settings;

use super::schema::SettingsFile;
use super::workspace::mutate_workspace_settings;

pub fn migrate_enabled_providers(
    config_dir: &std::path::Path,
    credentialed: &[String],
) -> Result<Option<Vec<String>>, String> {
    mutate_workspace_settings(config_dir, "cairn: record installed providers", |root| {
        let key = serde_yaml::Value::String("enabledProviders".to_string());
        if root.contains_key(&key) {
            return Ok(None);
        }
        let file: SettingsFile =
            serde_yaml::from_value(serde_yaml::Value::Mapping(root.clone()))
                .map_err(|error| format!("Failed to parse settings file: {error}"))?;
        let enabled = file.depended_on_providers(credentialed);
        let value = serde_yaml::to_value(&enabled)
            .map_err(|error| format!("Failed to serialize installed providers: {error}"))?;
        root.insert(key, value);
        Ok(Some(enabled))
    })
}

pub fn retire_built_in_providers(config_dir: &std::path::Path) -> Result<Vec<String>, String> {
    mutate_workspace_settings(config_dir, "cairn: retire built-in providers", |root| {
        let key = serde_yaml::Value::String("enabledProviders".to_string());
        let Some(serde_yaml::Value::Sequence(enabled)) = root.get_mut(&key) else {
            return Ok(Vec::new());
        };
        let mut retired = Vec::new();
        enabled.retain(|entry| match entry.as_str() {
            Some(provider) if cairn_models_types::catalog::is_built_in(provider) => {
                retired.push(provider.to_string());
                false
            }
            _ => true,
        });
        Ok(retired)
    })
}

#[derive(Debug, Default, Clone)]
pub struct ProviderNames(std::collections::HashMap<String, String>);

impl ProviderNames {
    pub fn new(names: impl IntoIterator<Item = (String, String)>) -> Self {
        Self(names.into_iter().collect())
    }

    fn label(&self, key: &str) -> String {
        self.0
            .get(key)
            .cloned()
            .or_else(|| {
                cairn_models_types::catalog::descriptor(key)
                    .map(|entry| entry.display_name.to_string())
            })
            .unwrap_or_else(|| key.to_string())
    }
}

pub(super) fn validate_enabled_providers(
    settings: &Settings,
    enablement_changed: bool,
    provider_names: &ProviderNames,
) -> Result<(), String> {
    use cairn_models_types::catalog;
    if enablement_changed && settings.enabled_providers.is_empty() {
        return Err(
            "A workspace needs at least one provider. Add a provider before removing this one."
                .to_string(),
        );
    }
    if let Some(unknown) = settings
        .enabled_providers
        .iter()
        .find(|key| !catalog::is_supported(key))
    {
        return Err(format!(
            "Unknown provider '{unknown}'. This version of Cairn ships: {}.",
            catalog::supported_keys().collect::<Vec<_>>().join(", ")
        ));
    }

    if enablement_changed {
        if let Some(built_in) = settings
            .enabled_providers
            .iter()
            .find(|key| catalog::is_built_in(key))
        {
            return Err(format!(
                "{} is built in: Cairn lists its models whenever it has something to serve, so a workspace never adds or removes it.",
                provider_names.label(built_in)
            ));
        }
    }

    let enabled = |key: &str| settings.enabled_providers.iter().any(|entry| entry == key);
    if settings.route_calls_via_openrouter && !enabled("openrouter") {
        return Err(
            "This workspace routes calls through OpenRouter. Turn that off in the same change, \
             or keep OpenRouter."
                .to_string(),
        );
    }

    Ok(())
}
