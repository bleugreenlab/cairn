use cairn_common::workspace_teardown::ExportError;

use crate::credentials::{CredentialStore, ProviderAuth};
use crate::orchestrator::Orchestrator;

use super::scrub::ExportScrubSeed;

pub(super) async fn collect(orch: &Orchestrator) -> Result<ExportScrubSeed, ExportError> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        let mut seed = ExportScrubSeed::default();
        {
            let cached = orch
                .credential_store_handle()
                .lock()
                .map_err(|_| ExportError::Scrub)?;
            if let Some(store) = cached.as_ref() {
                collect_provider(store, &mut seed)?;
            }
        }
        if let Some(store) =
            crate::credentials::store::read_credential_store_for_export(orch.config_dir_path())
                .map_err(|_| ExportError::Scrub)?
        {
            collect_provider(&store, &mut seed)?;
        }
        crate::callback::auth::visit_stored_operator_secret(orch.config_dir_path(), |value| {
            seed.add_credential(value)
        })?;
        crate::security::secret_store::visit_export_secrets(orch.config_dir_path(), |value| {
            seed.add_credential(value)
        })?;
        Ok::<_, ExportError>(seed)
    })
    .await
    .map_err(|_| ExportError::Scrub)?
}

fn collect_provider(
    store: &CredentialStore,
    seed: &mut ExportScrubSeed,
) -> Result<(), ExportError> {
    for account in &store.accounts {
        match &account.auth {
            ProviderAuth::ApiKey { value } => seed.add_credential(value.as_bytes())?,
            ProviderAuth::OAuthToken { value } => collect_oauth(value, seed)?,
            ProviderAuth::ClaudeProfile { oauth } => {
                if let Some(oauth) = oauth {
                    collect_oauth(oauth, seed)?;
                }
            }
            ProviderAuth::ActualTarget { api_key, .. } => {
                if let Some(key) = api_key {
                    seed.add_credential(key.as_bytes())?;
                }
            }
            ProviderAuth::CustomEndpoint {
                api_key, headers, ..
            } => {
                if let Some(key) = api_key {
                    seed.add_credential(key.as_bytes())?;
                }
                for header in headers {
                    seed.add_credential(header.value.as_bytes())?;
                }
            }
            ProviderAuth::BaseUrl { .. } | ProviderAuth::AgyProfile => {}
        }
    }
    Ok(())
}

fn collect_oauth(value: &str, seed: &mut ExportScrubSeed) -> Result<(), ExportError> {
    seed.add_credential(value.as_bytes())?;
    if let Ok(tokens) = cairn_models::codex::tokens::parse_codex_oauth_tokens(value) {
        tokens.visit_secret_values(|_, token| seed.add_credential(token.as_bytes()))?;
    } else if let Ok(oauth) = cairn_models::claude::tokens::ClaudeOAuth::parse(value) {
        oauth.visit_secret_values(|token| seed.add_credential(token.as_bytes()))?;
    }
    Ok(())
}
