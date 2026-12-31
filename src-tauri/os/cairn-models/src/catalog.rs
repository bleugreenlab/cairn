use cairn_credentials::{ApiProvider, CredentialStore, ProviderAuth};
use cairn_models_types::catalog::{workspace_catalog, CustomProvider, ProviderDescriptor};

pub fn custom_providers_in<S>(
    store: &CredentialStore<S>,
    project_id: Option<&str>,
) -> Vec<CustomProvider> {
    store
        .accounts_for_provider(ApiProvider::Custom, project_id)
        .into_iter()
        .filter(|account| matches!(account.auth, ProviderAuth::CustomEndpoint { .. }))
        .map(|account| CustomProvider {
            account_id: account.id.clone(),
            display_name: account.label.clone(),
        })
        .collect()
}

pub fn workspace_catalog_for<S>(store: Option<&CredentialStore<S>>) -> Vec<ProviderDescriptor> {
    let customs = store
        .map(|store| custom_providers_in(store, None))
        .unwrap_or_default();
    workspace_catalog(&customs)
}
