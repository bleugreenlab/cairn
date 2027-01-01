use cairn_config::allotment::{model_ref, AllotmentEntry, ModelsConfig, PoolKind};
use cairn_config::settings::{self, ProviderNames, SettingsFile};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use crate::credentials::ProviderMetadata;
use crate::models::{Settings, UpdateSettings};
use crate::orchestrator::model_defaults::ModelSetting;
use crate::orchestrator::Orchestrator;

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderEnablementIntent {
    enabled_providers: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "routeCallsViaOpenRouter",
        deserialize_with = "present_bool"
    )]
    route_calls_via_openrouter: Option<bool>,
}

fn present_bool<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<bool>, D::Error> {
    bool::deserialize(de).map(Some)
}

pub struct ProviderEnablementCandidate {
    pub digest: String,
    pub before: Value,
    pub after: Value,
    pub consequences: Vec<String>,
}

pub struct ProviderEnablementSnapshot {
    pub file: SettingsFile,
    pub settings: Settings,
    pub revision: String,
    pub accounts: BTreeMap<String, Vec<String>>,
}

impl ProviderEnablementSnapshot {
    fn load(orch: &Orchestrator, store: Option<&ProviderMetadata>) -> Result<Self, String> {
        let (file, revision) = settings::load_settings_file_with_revision(&orch.config_dir)?;
        let mut accounts: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for account in store
            .into_iter()
            .flat_map(|store| &store.accounts)
            .filter(|account| account.project_id.is_none())
        {
            for backend in account.compatible_backends() {
                accounts
                    .entry(backend)
                    .or_default()
                    .push(account.id.clone());
            }
        }
        for ids in accounts.values_mut() {
            ids.sort_unstable();
        }
        Ok(Self {
            settings: file.to_settings(),
            file,
            revision,
            accounts,
        })
    }

    pub fn digest(&self) -> Result<String, String> {
        let mut facts = json!({
            "enablement": effect_values(&self.settings),
            "models": self.settings.models,
            "legacyGrid": self.file.legacy_grid(),
            "accounts": self.accounts,
            "decisionModel": self.settings.decision_model,
            "imageModel": self.settings.image_model,
            "speechModel": self.settings.speech_model,
            "embeddingModel": self.settings.embedding_model,
        });
        facts.sort_all_objects();
        let bytes = serde_json::to_vec(&facts).map_err(|error| error.to_string())?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    pub fn candidate(
        &self,
        intent: &ProviderEnablementIntent,
    ) -> Result<(ProviderEnablementCandidate, UpdateSettings), String> {
        let before = &self.settings.enabled_providers;
        let requested = &intent.enabled_providers;
        let removing_router = before.iter().any(|key| key == "openrouter")
            && !requested.iter().any(|key| key == "openrouter");
        if intent.route_calls_via_openrouter.is_some()
            && (intent.route_calls_via_openrouter != Some(false) || !removing_router)
        {
            return Err("routeCallsViaOpenRouter can only be set to false when removing OpenRouter in the same change.".into());
        }
        let mut input = UpdateSettings {
            enabled_providers: (requested != before).then(|| requested.clone()),
            route_calls_via_openrouter: intent.route_calls_via_openrouter,
            ..Default::default()
        };
        let reconciled = settings::reconcile_settings_update(
            &self.file,
            input.clone(),
            &ProviderNames::default(),
        )?;
        let candidate = &reconciled.settings;
        let added: Vec<_> = candidate
            .enabled_providers
            .iter()
            .filter(|key| !before.contains(key))
            .collect();
        let removed: Vec<_> = before
            .iter()
            .filter(|key| !candidate.enabled_providers.contains(key))
            .collect();

        for key in &removed {
            if key.starts_with("custom:") {
                return Err(format!("Remove {key} through the custom-provider account lifecycle in Settings Accounts."));
            }
        }
        let mut consequences = Vec::new();
        for key in added {
            if key.starts_with("custom:") && !self.accounts.contains_key(key) {
                return Err(format!("No workspace account defines {key}. Add it through the custom-provider account lifecycle in Settings Accounts."));
            }
            consequences.push(if self.accounts.contains_key(key) {
                format!("{key}: enabled. Model discovery runs after saving.")
            } else {
                format!("{key}: enabled, no account yet. Model discovery runs after saving.")
            });
        }
        if !reconciled.placed.is_empty() {
            consequences.push(format!(
                "Placed from the legacy model grid: {}.",
                reconciled.placed.join(", ")
            ));
        }
        if !reconciled.removed.is_empty() {
            consequences.push(format!(
                "Removed from the model ladder or pools: {}.",
                reconciled.removed.join(", ")
            ));
        }
        consequences.extend(stranded_defaults(&self.settings, candidate, &removed));

        input.expected_revision = Some(self.revision.clone());
        Ok((
            ProviderEnablementCandidate {
                digest: self.digest()?,
                before: effect_values(&self.settings),
                after: effect_values(candidate),
                consequences,
            },
            input,
        ))
    }
}

pub fn effect_values(settings: &Settings) -> Value {
    let ladder: Vec<_> = settings
        .models
        .iter()
        .flat_map(|models| &models.ladder)
        .map(|rung| model_ref(&rung.model))
        .collect();
    let pools: BTreeMap<_, _> = settings
        .models
        .iter()
        .flat_map(|models| {
            models.pools.iter().map(|pool| {
                let members = pool_members(models, &pool.id);
                (
                    &pool.id,
                    members.into_iter().map(model_ref).collect::<Vec<_>>(),
                )
            })
        })
        .collect();
    json!({
        "enabledProviders": settings.enabled_providers,
        "routeCallsViaOpenRouter": settings.route_calls_via_openrouter,
        "models": {"ladder": ladder, "pools": pools},
    })
}

fn pool_members<'a>(models: &'a ModelsConfig, id: &str) -> Vec<&'a cairn_domain::ModelSelection> {
    match models.pool(id).map(|pool| &pool.kind) {
        Some(PoolKind::Set { members }) => members.iter().collect(),
        Some(PoolKind::Band) => models
            .ladder
            .iter()
            .filter(|rung| rung.band.as_deref() == Some(id))
            .map(|rung| &rung.model)
            .collect(),
        None => Vec::new(),
    }
}

fn stranded_defaults(before: &Settings, after: &Settings, removed: &[&String]) -> Vec<String> {
    let is_removed = |key: &str| removed.iter().any(|removed| removed.as_str() == key);
    ModelSetting::ALL
        .into_iter()
        .filter_map(|setting| {
            let value = setting.stored(before)?;
            let stranded = match AllotmentEntry::parse(value).ok()? {
                AllotmentEntry::Model(model) => is_removed(&model.backend),
                AllotmentEntry::Pool(pool) if setting == ModelSetting::Decision => {
                    before.models.as_ref().is_some_and(|models| {
                        pool_members(models, &pool)
                            .iter()
                            .any(|model| is_removed(&model.backend))
                    }) && !after.models.as_ref().is_some_and(|models| {
                        pool_members(models, &pool).iter().any(|model| {
                            after.enabled_providers.contains(&model.backend)
                                || cairn_models::types::catalog::is_built_in(&model.backend)
                        })
                    })
                }
                AllotmentEntry::Pool(_) => false,
            };
            stranded.then(|| {
                format!(
                    "{}: {value} will no longer be served after this change.",
                    setting.key()
                )
            })
        })
        .collect()
}

impl Orchestrator {
    pub(crate) fn provider_enablement_snapshot(&self) -> Result<(Value, String), String> {
        let store = self.provider_metadata()?;
        let snapshot = ProviderEnablementSnapshot::load(self, store.as_ref())?;
        Ok((
            json!(snapshot.settings.enabled_providers),
            snapshot.digest()?,
        ))
    }

    pub(crate) fn preview_provider_enablement(
        &self,
        intent: &ProviderEnablementIntent,
    ) -> Result<ProviderEnablementCandidate, String> {
        let store = self.provider_metadata()?;
        let snapshot = ProviderEnablementSnapshot::load(self, store.as_ref())?;
        snapshot.candidate(intent).map(|(candidate, _)| candidate)
    }

    pub(crate) fn apply_provider_enablement(
        &self,
        intent: &ProviderEnablementIntent,
        expected_digest: &str,
        attribution: Value,
    ) -> Result<(), String> {
        self.update_settings_under_fence_with(UpdateSettings::default(), Some(attribution), |_| {
            settings::with_settings_revision(&self.config_dir, None, || {
                self.edit_provider_metadata(|metadata| {
                    let snapshot = ProviderEnablementSnapshot::load(self, Some(metadata))?;
                    if snapshot.digest()? != expected_digest {
                        return Err("Settings changed; read this section and propose again".into());
                    }
                    let (candidate, input) = snapshot.candidate(intent)?;
                    if candidate.before == candidate.after {
                        return Ok((None, false));
                    }
                    let saved = settings::update_settings(
                        &self.config_dir,
                        input,
                        &ProviderNames::default(),
                    )?;
                    Ok((Some(saved), false))
                })
            })
        })
        .map(|_| ())
    }
}
