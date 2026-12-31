#[doc(hidden)]
pub mod adapter;
#[doc(hidden)]
pub mod models;

use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::credentials::{ApiProvider, ProviderAuth};
use crate::orchestrator::Orchestrator;
use cairn_models::types::catalog::DiscoveredModel;

#[doc(hidden)]
pub const OLLAMA_BACKEND_KEY: &str = "ollama";
#[doc(hidden)]
pub const OLLAMA_BACKEND_NAME: &str = "Ollama";

#[derive(Debug, Clone, Copy)]
pub struct OllamaBackend;

pub(crate) struct OllamaHost {
    pub(crate) account_id: String,
    pub(crate) label: String,
    pub(crate) url: String,
}

pub(crate) fn ollama_hosts(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> Result<Vec<OllamaHost>, String> {
    let Some(metadata) = orch.provider_metadata()? else {
        return Ok(Vec::new());
    };
    Ok(metadata
        .accounts_for_provider(ApiProvider::Ollama, project_id)
        .into_iter()
        .filter_map(|account| match &account.auth {
            ProviderAuth::BaseUrl { url } => Some(OllamaHost {
                account_id: account.id.clone(),
                label: account.label.clone(),
                url: url.clone(),
            }),
            _ => None,
        })
        .collect())
}

fn ollama_host_for_model_in_project(
    orch: &Orchestrator,
    model: &str,
    project_id: Option<&str>,
) -> Result<Option<(String, String)>, String> {
    let accounts = ollama_hosts(orch, project_id)?
        .into_iter()
        .map(|host| (host.account_id, host.url))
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
    Ok(select_priority_host(accounts, served_ids.as_deref()))
}

#[doc(hidden)]
pub fn select_priority_host(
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
        if ollama_hosts(orch, project_id)?.is_empty() {
            Err("needs a configured Ollama host".to_string())
        } else {
            Ok(())
        }
    }
    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        let hosts = ollama_hosts(orch, project_id)?;
        if hosts.is_empty() {
            return Err("needs a configured Ollama host".to_string());
        }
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
                if entry
                    .serving_account_ids
                    .iter()
                    .any(|account_id| hosts.iter().any(|host| host.account_id == *account_id)) =>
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
                .map_err(CompletionError::Upstream)?;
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
    fn replays_stored_transcript(&self) -> bool {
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
    fn launch_needs_host_network(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: Option<&str>,
    ) -> bool {
        ollama_host_for_model_in_project(orch, model.unwrap_or_default(), project_id)
            .ok()
            .flatten()
            .is_none_or(|(_, url)| crate::backends::endpoint_needs_host_network(&url))
    }
    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
