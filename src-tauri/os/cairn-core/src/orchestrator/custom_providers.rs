use crate::config::settings::ProviderNames;
use crate::credentials::{
    AccountInfo, ApiProvider, CustomEmbeddingModel, CustomHeader, CustomSampling, ProviderAuth,
};
use crate::models::{Settings, UpdateSettings};
use cairn_models::types::catalog::{self, CustomProvider, ProviderDescriptor};

use super::Orchestrator;

#[derive(Debug, Clone)]
pub struct InheritedCustomFields {
    pub api_key: Option<String>,
    pub headers: Vec<CustomHeader>,
    pub sampling: CustomSampling,
    pub max_output_tokens: i64,
    pub embeddings: Vec<CustomEmbeddingModel>,
}

impl Orchestrator {
    pub fn custom_providers(&self, project_id: Option<&str>) -> Vec<CustomProvider> {
        self.get_credential_store()
            .map(|store| cairn_models::catalog::custom_providers_in(&store, project_id))
            .unwrap_or_default()
    }

    pub fn provider_catalog(&self) -> Vec<ProviderDescriptor> {
        cairn_models::catalog::workspace_catalog_for(self.get_credential_store().as_ref())
    }

    pub(crate) fn provider_names(&self) -> ProviderNames {
        ProviderNames::new(self.custom_providers(None).into_iter().map(|provider| {
            (
                catalog::custom_key(&provider.account_id),
                provider.display_name,
            )
        }))
    }

    pub fn add_custom_provider(
        &self,
        label: String,
        auth: ProviderAuth,
        project_id: Option<String>,
    ) -> Result<AccountInfo, String> {
        let label = label.trim().to_string();
        if label.is_empty() {
            return Err("give this provider a name".to_string());
        }
        if !matches!(auth, ProviderAuth::CustomEndpoint { .. }) {
            return Err("a custom provider needs an endpoint".to_string());
        }
        let info = self.add_account(ApiProvider::Custom, label, auth, project_id)?;
        let key = catalog::custom_key(&info.id);
        let mut enabled = self.get_settings().enabled_providers;
        if !enabled.iter().any(|entry| entry == &key) {
            enabled.push(key);
        }
        if let Err(error) = self.update_settings(UpdateSettings {
            enabled_providers: Some(enabled),
            ..Default::default()
        }) {
            let _ = self.remove_account(&info.id);
            return Err(error);
        }
        Ok(info)
    }

    pub fn custom_provider_inherited_fields(&self, id: &str) -> Option<InheritedCustomFields> {
        let store = self.get_credential_store()?;
        store
            .accounts
            .iter()
            .find_map(|account| match &account.auth {
                ProviderAuth::CustomEndpoint {
                    api_key,
                    headers,
                    sampling,
                    max_output_tokens,
                    embeddings,
                    ..
                } if account.id == id && account.api_provider == ApiProvider::Custom => {
                    Some(InheritedCustomFields {
                        api_key: api_key.clone(),
                        headers: headers.clone(),
                        sampling: sampling.clone(),
                        max_output_tokens: *max_output_tokens,
                        embeddings: embeddings.clone(),
                    })
                }
                _ => None,
            })
    }

    pub fn update_custom_provider(
        &self,
        id: &str,
        label: Option<String>,
        auth: Option<ProviderAuth>,
    ) -> Result<AccountInfo, String> {
        let info = self.edit_account_store(|store| {
            let account = store
                .accounts
                .iter_mut()
                .find(|account| account.id == id && account.api_provider == ApiProvider::Custom)
                .ok_or_else(|| format!("Custom provider not found: {id}"))?;
            if let Some(label) = label {
                let label = label.trim().to_string();
                if label.is_empty() {
                    return Err("give this provider a name".to_string());
                }
                account.label = label;
            }
            if let Some(auth) = auth {
                if !matches!(auth, ProviderAuth::CustomEndpoint { .. }) {
                    return Err("a custom provider needs an endpoint".to_string());
                }
                account.auth = auth;
            }
            let info = AccountInfo::from(&*account);
            Ok(info)
        })?;
        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
        Ok(info)
    }

    pub fn remove_custom_provider(
        &self,
        id: &str,
        settings: UpdateSettings,
    ) -> Result<Settings, String> {
        let exists = self.get_credential_store().is_some_and(|store| {
            store
                .accounts
                .iter()
                .any(|account| account.id == id && account.api_provider == ApiProvider::Custom)
        });
        if !exists {
            return Err(format!("Custom provider not found: {id}"));
        }
        let key = catalog::custom_key(id);
        if settings
            .enabled_providers
            .as_ref()
            .is_some_and(|enabled| enabled.iter().any(|entry| entry == &key))
        {
            return Err("the change still installs the provider being removed".to_string());
        }
        let updated = self.update_settings(settings)?;
        self.remove_account(id)?;
        Ok(updated)
    }
}
