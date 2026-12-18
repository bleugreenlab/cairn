mod adapter;
pub mod models;

use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::credentials::{ActualTargetKind, ApiProvider, ProviderAuth};
use crate::orchestrator::Orchestrator;
use cairn_models::types::catalog::DiscoveredModel;

pub(crate) use cairn_models::types::catalog::ACTUAL_BACKEND_KEY;
pub(crate) const ACTUAL_BACKEND_NAME: &str = "Actual";

pub const DEFAULT_LOCAL_BASE_URL: &str = "http://127.0.0.1:8080";
pub const DEFAULT_RELAY_BASE_URL: &str = "https://api.actual.inc";

#[derive(Debug, Clone, Copy)]
pub struct ActualBackend;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) account_id: String,
    pub(crate) label: String,
    pub(crate) kind: ActualTargetKind,
    pub(crate) base_url: String,
    pub(crate) api_key: Option<String>,
    pub(crate) cluster_id: Option<String>,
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

    pub(crate) fn url(&self, path: &str) -> String {
        format!(
            "{}/{}",
            self.base_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        )
    }
}

pub(crate) fn targets_in_project(orch: &Orchestrator, project_id: Option<&str>) -> Vec<Target> {
    let Some(store) = orch.get_credential_store() else {
        return Vec::new();
    };
    store
        .accounts_for_provider(ApiProvider::Actual, project_id)
        .into_iter()
        .filter_map(|account| match &account.auth {
            ProviderAuth::ActualTarget {
                kind,
                base_url,
                api_key,
                cluster_id,
            } => Some(Target {
                account_id: account.id.clone(),
                label: account.label.clone(),
                kind: *kind,
                base_url: base_url.clone(),
                api_key: api_key.clone(),
                cluster_id: cluster_id.clone(),
            }),
            _ => None,
        })
        .collect()
}

pub(crate) fn target_for_model(
    orch: &Orchestrator,
    model: &str,
    project_id: Option<&str>,
) -> Result<Target, String> {
    let targets = targets_in_project(orch, project_id);
    if targets.is_empty() {
        return Err("No Actual target configured. Add a local instance or a Private Relay target under Settings, Providers, Actual."
            .to_string());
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
    })
}

fn select_priority_target(targets: Vec<Target>, serving: Option<&[String]>) -> Option<Target> {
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
        if targets_in_project(orch, project_id).is_empty() {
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
        target_for_model(orch, model, project_id).map(|_| ())
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        let adapter =
            adapter::ActualAdapter::new(orch, &request.model, request.project_id.as_deref())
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
        let adapter = adapter::ActualAdapter::new(orch, &model, Some(&config.project_id))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn target(id: &str, kind: ActualTargetKind) -> Target {
        Target {
            account_id: id.to_string(),
            label: id.to_string(),
            kind,
            base_url: format!("http://{id}"),
            api_key: None,
            cluster_id: None,
        }
    }

    fn targets() -> Vec<Target> {
        vec![
            target("high", ActualTargetKind::Local),
            target("low", ActualTargetKind::Local),
        ]
    }

    fn ids(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn routing_picks_the_highest_priority_target_that_serves_the_model() {
        assert_eq!(
            select_priority_target(targets(), Some(&ids(&["high", "low"])))
                .unwrap()
                .account_id,
            "high"
        );
        assert_eq!(
            select_priority_target(targets(), Some(&ids(&["low"])))
                .unwrap()
                .account_id,
            "low"
        );
    }

    #[test]
    fn routing_falls_back_to_the_first_target_only_when_the_catalog_is_cold() {
        for serving in [None, Some(ids(&[]).as_slice())] {
            assert_eq!(
                select_priority_target(targets(), serving)
                    .unwrap()
                    .account_id,
                "high"
            );
        }
        assert_eq!(select_priority_target(Vec::new(), None), None);
    }

    #[test]
    fn routing_declines_rather_than_sending_a_model_to_a_target_the_catalog_excluded() {
        assert_eq!(
            select_priority_target(targets(), Some(ids(&["gone"]).as_slice())),
            None
        );
    }

    #[test]
    fn urls_join_with_exactly_one_separator() {
        let mut subject = target("t", ActualTargetKind::Local);
        subject.base_url = "http://127.0.0.1:8080/".to_string();
        assert_eq!(subject.url("/v1/models"), "http://127.0.0.1:8080/v1/models");
        subject.base_url = "http://127.0.0.1:8080".to_string();
        assert_eq!(subject.url("v1/models"), "http://127.0.0.1:8080/v1/models");
    }
}
