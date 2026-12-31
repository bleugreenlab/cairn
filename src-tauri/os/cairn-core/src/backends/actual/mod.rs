#[doc(hidden)]
pub mod adapter;
pub mod models;

use crate::backends::session_login::{account_removed, refused_login, SessionLogin};
use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::credentials::{
    ActualTargetKind, ApiProvider, CredentialAccess, LoginError, ProviderAuth, SecretRef,
};
use crate::orchestrator::Orchestrator;
use cairn_models::types::catalog::DiscoveredModel;

pub(crate) use cairn_models::types::catalog::ACTUAL_BACKEND_KEY;
#[doc(hidden)]
pub const ACTUAL_BACKEND_NAME: &str = "Actual";

pub const DEFAULT_LOCAL_BASE_URL: &str = "http://127.0.0.1:8080";
pub const DEFAULT_RELAY_BASE_URL: &str = "https://api.actual.inc";

#[derive(Debug, Clone, Copy)]
pub struct ActualBackend;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Target<K = String> {
    #[doc(hidden)]
    pub account_id: String,
    #[doc(hidden)]
    pub label: String,
    #[doc(hidden)]
    pub kind: ActualTargetKind,
    #[doc(hidden)]
    pub base_url: String,
    #[doc(hidden)]
    pub api_key: Option<K>,
    #[doc(hidden)]
    pub cluster_id: Option<String>,
}

impl<K> Target<K> {
    fn from_auth(account_id: String, label: String, auth: ProviderAuth<K>) -> Option<Self> {
        match auth {
            ProviderAuth::ActualTarget {
                kind,
                base_url,
                api_key,
                cluster_id,
            } => Some(Self {
                account_id,
                label,
                kind,
                base_url,
                api_key,
                cluster_id,
            }),
            _ => None,
        }
    }
}

impl Target {
    pub(crate) fn redact_credential(&self, text: String) -> String {
        match self.api_key.as_deref() {
            Some(key) if !key.is_empty() && text.contains(key) => {
                text.replace(key, "[redacted credential]")
            }
            _ => text,
        }
    }

    pub(crate) fn headers(&self) -> Vec<(String, String)> {
        let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
        if let Some(api_key) = &self.api_key {
            headers.push(("authorization".to_string(), format!("Bearer {api_key}")));
        }
        if let Some(cluster_id) = &self.cluster_id {
            headers.push(("x-cluster-id".to_string(), cluster_id.clone()));
        }
        headers
    }

    #[doc(hidden)]
    pub fn url(&self, path: &str) -> String {
        format!(
            "{}/{}",
            self.base_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        )
    }
}

pub(crate) fn targets_in_project(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> Result<Vec<Target<SecretRef>>, String> {
    let Some(metadata) = orch.provider_metadata()? else {
        return Ok(Vec::new());
    };
    Ok(metadata
        .accounts_for_provider(ApiProvider::Actual, project_id)
        .into_iter()
        .filter_map(|account| {
            Target::from_auth(
                account.id.clone(),
                account.label.clone(),
                account.auth.clone(),
            )
        })
        .collect())
}

pub(crate) fn resolve_target(
    orch: &Orchestrator,
    selected: &Target<SecretRef>,
    access: CredentialAccess,
) -> Result<Target, LoginError> {
    let auth = crate::backends::custom::resolve_endpoint(
        orch,
        ApiProvider::Actual,
        &selected.account_id,
        "Actual request",
        access,
    )?
    .try_map_secrets(|_, key| Ok::<_, LoginError>(key.expose().to_string()))?;
    Target::from_auth(selected.account_id.clone(), selected.label.clone(), auth)
        .ok_or_else(|| format!("{} is no longer an Actual target", selected.label).into())
}

fn target_named(
    orch: &Orchestrator,
    account_id: &str,
    project_id: Option<&str>,
) -> Result<Target<SecretRef>, LoginError> {
    targets_in_project(orch, project_id)
        .map_err(LoginError::Unavailable)?
        .into_iter()
        .find(|target| target.account_id == account_id)
        .ok_or_else(|| account_removed(ACTUAL_BACKEND_NAME))
}

pub(crate) fn target_for_model(
    orch: &Orchestrator,
    model: &str,
    project_id: Option<&str>,
) -> Result<Target<SecretRef>, LoginError> {
    let targets = targets_in_project(orch, project_id).map_err(LoginError::Unavailable)?;
    if targets.is_empty() {
        return Err("No Actual target configured. Add a local instance or a Private Relay target under Settings, Providers, Actual."
            .into());
    }
    let serving = orch
        .get_model_catalog()
        .into_iter()
        .find(|catalog| catalog.backend == ACTUAL_BACKEND_KEY)
        .and_then(|catalog| {
            catalog
                .models
                .into_iter()
                .find(|entry| entry.model == model || entry.id == model)
        })
        .map(|entry| entry.serving_account_ids);
    select_priority_target(targets, serving.as_deref()).ok_or_else(|| {
        format!(
            "No configured Actual target serves {model}. Discovery reported this model on \
             Actual targets that are not configured here; add that target, or refresh the \
             model list if the model has moved."
        )
        .into()
    })
}

#[doc(hidden)]
pub fn select_priority_target<K>(
    targets: Vec<Target<K>>,
    serving: Option<&[String]>,
) -> Option<Target<K>> {
    let Some(serving) = serving.filter(|ids| !ids.is_empty()) else {
        return targets.into_iter().next();
    };
    targets
        .into_iter()
        .find(|target| serving.contains(&target.account_id))
}

impl AgentBackend for ActualBackend {
    fn name(&self) -> &str {
        ACTUAL_BACKEND_NAME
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
        Err("Actual discovery requires configured targets".to_string())
    }

    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<(), String> {
        if targets_in_project(orch, project_id)?.is_empty() {
            return Err("needs a configured Actual instance or Private Relay target".to_string());
        }
        Ok(())
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        self.response_completion_availability(orch, project_id)?;
        target_for_model(orch, model, project_id)?;
        Ok(())
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        let adapter = adapter::ActualAdapter::new(
            orch,
            &request.model,
            request.project_id.as_deref(),
            SessionLogin {
                access: CredentialAccess::PromptAllowed,
                account_id: None,
            },
        )
        .map_err(|refusal| CompletionError::Upstream(refusal.error.into()))?;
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
        let adapter =
            adapter::ActualAdapter::new(orch, &model, Some(&config.project_id), config.login())
                .map_err(|refusal| refused_login(orch, &config.run_id, refusal))?;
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
            "actual-http",
        ))
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
