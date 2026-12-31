use crate::config::settings::ProviderNames;
use crate::credentials::{
    AccountInfo, ApiProvider, CustomEmbeddingModel, CustomHeader, CustomSampling, ProviderAuth,
};
use crate::models::{Settings, UpdateSettings};
use cairn_models::types::catalog::{self, CustomProvider, ProviderDescriptor};

use super::Orchestrator;

pub struct InheritedCustomFields {
    pub version: Option<cairn_secret_store::Expected>,
    pub sampling: CustomSampling,
    pub max_output_tokens: i64,
    pub embeddings: Vec<CustomEmbeddingModel>,
}

impl Orchestrator {
    pub fn custom_providers(
        &self,
        project_id: Option<&str>,
    ) -> Result<Vec<CustomProvider>, String> {
        Ok(self
            .provider_metadata()?
            .map(|metadata| cairn_models::catalog::custom_providers_in(&metadata.store, project_id))
            .unwrap_or_default())
    }

    pub fn provider_catalog(&self) -> Result<Vec<ProviderDescriptor>, String> {
        let metadata = self.provider_metadata()?;
        Ok(cairn_models::catalog::workspace_catalog_for(
            metadata.as_ref().map(|metadata| &metadata.store),
        ))
    }

    pub(crate) fn provider_names(&self) -> ProviderNames {
        ProviderNames::new(
            self.custom_providers(None)
                .unwrap_or_default()
                .into_iter()
                .map(|provider| {
                    (
                        catalog::custom_key(&provider.account_id),
                        provider.display_name,
                    )
                }),
        )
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

    pub fn custom_provider_inherited_fields(
        &self,
        id: &str,
    ) -> Result<InheritedCustomFields, String> {
        let metadata = self.provider_metadata()?.ok_or("No provider accounts")?;
        let account = metadata
            .accounts
            .iter()
            .find(|account| account.id == id && account.api_provider == ApiProvider::Custom)
            .ok_or_else(|| format!("Custom provider not found: {id}"))?;
        let version = self.account_slot(account)?.map(|(_, version)| version);
        let ProviderAuth::CustomEndpoint {
            sampling,
            max_output_tokens,
            embeddings,
            ..
        } = &account.auth
        else {
            return Err("The provider is not a custom endpoint".into());
        };
        Ok(InheritedCustomFields {
            version,
            sampling: sampling.clone(),
            max_output_tokens: *max_output_tokens,
            embeddings: embeddings.clone(),
        })
    }

    pub fn update_custom_provider(
        &self,
        id: &str,
        label: Option<String>,
        auth: Option<ProviderAuth>,
        expected: Option<cairn_secret_store::Expected>,
        preserve_key: bool,
        preserve_headers: bool,
    ) -> Result<AccountInfo, String> {
        use super::identity::PublishFailure;
        use std::cell::RefCell;

        let edit_guard = self.account_edit_guard()?;
        let info = self.with_account_leases(&[(ApiProvider::Custom, id.to_owned())], || {
            let sealed = RefCell::new(None);
            let retire = RefCell::new(None);
            let reviewed = RefCell::new(None);
            let outcome = self.publish_account_rows(
                |metadata| {
                    let index = metadata.accounts.iter().position(|account| {
                        account.id == id && account.api_provider == ApiProvider::Custom
                    }).ok_or_else(|| format!("Custom provider not found: {id}"))?;
                    let previous = metadata.accounts[index].clone();
                    let mut account = previous.clone();
                    if let Some(label) = label {
                        let label = label.trim();
                        if label.is_empty() {
                            return Err("give this provider a name".into());
                        }
                        account.label = label.to_owned();
                    }
                    if let Some(mut auth) = auth {
                        let ProviderAuth::CustomEndpoint { api_key, headers, .. } = &mut auth else {
                            return Err("a custom provider needs an endpoint".into());
                        };
                        let prior = self.account_slot(&previous)?;
                        if prior.as_ref().map(|(_, version)| version) != expected.as_ref() {
                            return Err("Custom provider credentials changed. Reopen the editor and retry.".into());
                        }
                        if prior.is_some() && (preserve_key || preserve_headers) {
                            let broker = self.provider_secret_backend()
                                .ok_or("The provider credential store is unavailable")?;
                            let (version, inherited) = previous
                                .resolve_brokered_auth_version(broker.as_ref(), "edit custom provider")
                                .map_err(|error| error.to_string())?;
                            if version != expected {
                                return Err("Custom provider credentials changed. Reopen the editor and retry.".into());
                            }
                            let ProviderAuth::CustomEndpoint {
                                api_key: previous_key,
                                headers: previous_headers,
                                ..
                            } = inherited else {
                                return Err("a custom provider needs an endpoint".into());
                            };
                            if preserve_key {
                                *api_key = previous_key.map(|key| key.expose().to_owned());
                            }
                            if preserve_headers {
                                *headers = previous_headers.into_iter().map(|header| CustomHeader {
                                    name: header.name,
                                    value: header.value.expose().to_owned(),
                                }).collect();
                            }
                        }
                        if api_key.is_none() && headers.is_empty() {
                            retire.replace(prior);
                        }
                        let input = account.try_map_auth(|_| Ok::<_, String>(auth))?;
                        let published = self.seal_provider_account(input, Some(&previous))?;
                        account = published.account.clone();
                        sealed.replace(Some(published));
                    }
                    reviewed.replace(Some(serde_json::to_value(&account).map_err(|_| "Could not compare custom provider metadata")?));
                    let info = metadata.account_info(&account);
                    metadata.accounts[index] = account;
                    Ok(info)
                },
                |metadata| {
                    let expected = reviewed.borrow();
                    metadata.accounts.iter().find(|account| account.id == id)
                        .and_then(|account| serde_json::to_value(account).ok())
                        .as_ref() == expected.as_ref()
                },
            );
            match outcome {
                Ok(info) => {
                    if let Some(slot) = retire.into_inner() {
                        self.remove_account_slot(&slot).map_err(|error| {
                            format!("Custom provider settings were saved, but its previous slot could not be removed: {error}")
                        })?;
                    }
                    Ok(info)
                }
                Err(failure) => {
                    if let Some(published) = sealed.into_inner() {
                        if published.replaced_existing_slot() {
                            return Err(format!(
                                "The provider credential was replaced, but its settings could not be confirmed. Check the settings before retrying: {}",
                                String::from(failure)
                            ));
                        }
                        if matches!(&failure, PublishFailure::Unpublished(_)) {
                            self.discard_sealed_account(&published)?;
                        }
                    }
                    Err(String::from(failure))
                }
            }
        })?;
        drop(edit_guard);
        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
        Ok(info)
    }

    pub fn remove_custom_provider(
        &self,
        id: &str,
        settings: UpdateSettings,
    ) -> Result<Settings, String> {
        let exists = self.provider_metadata()?.is_some_and(|store| {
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
