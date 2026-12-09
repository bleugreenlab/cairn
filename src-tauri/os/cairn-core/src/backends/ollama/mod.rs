//! Native Ollama HTTP backend and local model discovery.

mod adapter;
pub(crate) mod models;

use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::credentials::{ApiProvider, ProviderAuth};
use crate::orchestrator::Orchestrator;
use cairn_models::types::catalog::DiscoveredModel;

pub(crate) const OLLAMA_BACKEND_KEY: &str = "ollama";
pub(crate) const OLLAMA_BACKEND_NAME: &str = "Ollama";

#[derive(Debug, Clone, Copy)]
pub struct OllamaBackend;

/// Resolve a model to the highest-priority configured host serving it. When the
/// catalog is cold, prefer the first configured host so first launch remains possible.
#[allow(dead_code)]
pub(crate) fn ollama_host_for_model(orch: &Orchestrator, model: &str) -> Option<(String, String)> {
    ollama_host_for_model_in_project(orch, model, None)
}

fn ollama_host_for_model_in_project(
    orch: &Orchestrator,
    model: &str,
    project_id: Option<&str>,
) -> Option<(String, String)> {
    let store = orch.get_credential_store()?;
    let accounts: Vec<_> = store
        .accounts_for_provider(ApiProvider::Ollama, project_id)
        .into_iter()
        .filter_map(|account| match &account.auth {
            ProviderAuth::BaseUrl { url } => Some((account.id.clone(), url.clone())),
            _ => None,
        })
        .collect();
    let served_ids = orch
        .get_model_catalog()
        .into_iter()
        .find(|c| c.backend == OLLAMA_BACKEND_KEY)
        .and_then(|catalog| {
            catalog
                .models
                .into_iter()
                .find(|entry| entry.model == model || entry.id == model)
        })
        .map(|entry| entry.serving_account_ids);
    select_priority_host(accounts, served_ids.as_deref())
}

/// Pick the first configured account that serves `model`. An empty or absent
/// serving list means the catalog is cold or the model predates discovery, so
/// fall back to the highest-priority host to keep first launch possible.
fn select_priority_host(
    accounts: Vec<(String, String)>,
    served_ids: Option<&[String]>,
) -> Option<(String, String)> {
    let first = accounts.first().cloned()?;
    let Some(served_ids) = served_ids.filter(|ids| !ids.is_empty()) else {
        return Some(first);
    };
    accounts
        .into_iter()
        .find(|(id, _)| served_ids.iter().any(|served| served == id))
        .or(Some(first))
}

impl AgentBackend for OllamaBackend {
    fn name(&self) -> &str {
        OLLAMA_BACKEND_NAME
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::window_share_delivery_bytes(context_window_tokens)
    }

    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }
    fn serves(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Vec<cairn_models::types::catalog::ServedVerb> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        ServedVerb::conversation(Wire::OpenAiChatCompletions)
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err("Ollama discovery requires configured hosts".to_string())
    }

    /// An Ollama host is a machine the operator runs: there is no provider
    /// to retain anything.
    fn zero_data_retention(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
        _provider: &str,
        model: &str,
    ) -> Result<crate::backends::retention::ZdrMet, String> {
        Ok(crate::backends::retention::ZdrMet {
            basis: cairn_models::interface::retention::ZdrBasis::OperatorHardware,
            detail: format!("{model} runs on an Ollama host the operator runs"),
            exclude: Vec::new(),
        })
    }
    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<(), String> {
        let configured = orch
            .get_credential_store()
            .map(|store| {
                store
                    .accounts_for_provider(ApiProvider::Ollama, project_id)
                    .into_iter()
                    .any(|account| matches!(account.auth, ProviderAuth::BaseUrl { .. }))
            })
            .unwrap_or(false);
        if configured {
            Ok(())
        } else {
            Err("needs a configured Ollama host".to_string())
        }
    }
    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        self.response_completion_availability(orch, project_id)?;
        let store = orch
            .get_credential_store()
            .ok_or_else(|| "needs a configured Ollama host".to_string())?;
        let scoped_accounts: Vec<_> = store
            .accounts_for_provider(ApiProvider::Ollama, project_id)
            .into_iter()
            .map(|account| account.id.as_str())
            .collect();
        let discovered = orch
            .get_model_catalog()
            .into_iter()
            .find(|entry| entry.backend == OLLAMA_BACKEND_KEY && entry.error.is_none())
            .and_then(|entry| {
                entry
                    .models
                    .into_iter()
                    .find(|entry| entry.model == model || entry.id == model)
            });
        match discovered {
            Some(entry)
                if entry.serving_account_ids.iter().any(|account_id| {
                    scoped_accounts.iter().any(|scoped| *scoped == account_id)
                }) =>
            {
                Ok(())
            }
            _ => Err(format!(
                "{model} is not available on a configured Ollama host"
            )),
        }
    }
    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        let adapter =
            adapter::OllamaAdapter::new(orch, &request.model, request.project_id.as_deref())
                .map_err(|_| CompletionError::BackendUnavailable)?;
        Ok(adapter.complete(orch.models_runtime().complete.as_ref(), request)?)
    }
    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::InProcess
    }
    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        let model = config
            .model
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
        let adapter = adapter::OllamaAdapter::new(orch, &model, Some(&config.project_id))?;
        crate::backends::http_loop::start_session(config, orch, adapter)
    }
    fn supports_resume(&self) -> bool {
        true
    }
    fn supports_warm_processes(&self) -> bool {
        false
    }
    fn runtime_launch_capability(
        &self,
        _launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        Ok(crate::backends::stateless_http_runtime_capability(
            "ollama-http",
        ))
    }
    /// The host the launch would be routed to, as the adapter resolves it.
    fn launch_needs_host_network(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: Option<&str>,
    ) -> bool {
        ollama_host_for_model_in_project(orch, model.unwrap_or_default(), project_id)
            .is_none_or(|(_, url)| crate::backends::endpoint_needs_host_network(&url))
    }
    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::select_priority_host;

    fn hosts() -> Vec<(String, String)> {
        vec![
            ("high".into(), "http://high".into()),
            ("low".into(), "http://low".into()),
        ]
    }

    fn served(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| (*id).to_string()).collect()
    }

    #[test]
    fn routing_uses_highest_priority_serving_host() {
        assert_eq!(
            select_priority_host(hosts(), Some(&served(&["high", "low"]))),
            Some(("high".into(), "http://high".into()))
        );
        assert_eq!(
            select_priority_host(hosts(), Some(&served(&["low"]))),
            Some(("low".into(), "http://low".into()))
        );
    }

    #[test]
    fn routing_falls_back_to_first_host_when_catalog_is_cold_or_stale() {
        assert_eq!(
            select_priority_host(hosts(), None),
            Some(("high".into(), "http://high".into()))
        );
        assert_eq!(
            select_priority_host(hosts(), Some(&served(&["removed"]))),
            Some(("high".into(), "http://high".into()))
        );
    }
}
