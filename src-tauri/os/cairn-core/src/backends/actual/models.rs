use super::Target;
use crate::credentials::ActualTargetKind;
use crate::orchestrator::Orchestrator;
use cairn_models::types::catalog::{DiscoveredModel, ACTUAL_BACKEND_KEY};
use cairn_models::types::tokenizers::{tokenizer_for, TokenizerRef};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::error::Error;
use std::time::Duration;

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetState {
    Ready,
    NoModelLoaded,
    Unauthorized,
    Unreachable,
    DiscoveryUnsupported,
}

impl TargetState {
    pub fn summary(self, kind: ActualTargetKind) -> &'static str {
        match (self, kind) {
            (TargetState::Ready, _) => "Ready",
            (TargetState::NoModelLoaded, _) => {
                "Reachable, but no model is loaded. Download and load a model on this device."
            }
            (TargetState::Unauthorized, ActualTargetKind::Relay) => {
                "Actual rejected this credential. Check the ac_ inference credential."
            }
            (TargetState::Unauthorized, ActualTargetKind::Local) => {
                "This instance asked for a credential. Loopback normally needs none."
            }
            (TargetState::Unreachable, ActualTargetKind::Local) => {
                "Cannot reach this instance. Check that Actual is running on this machine."
            }
            (TargetState::Unreachable, ActualTargetKind::Relay) => {
                "Cannot reach Actual Private Relay."
            }
            (TargetState::DiscoveryUnsupported, _) => {
                "Reachable, but it does not list models, so its inventory is unknown."
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActualTargetStatus {
    pub account_id: String,
    pub label: String,
    pub kind: &'static str,
    pub base_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    pub state: TargetState,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub models: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct ModelsResponse {
    #[serde(default)]
    data: Vec<ModelEntry>,
}

#[derive(Debug, Deserialize)]
struct ModelEntry {
    id: String,
    #[serde(default, alias = "context_window")]
    context_length: Option<i64>,
}

pub fn probe_targets_blocking(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> Vec<ActualTargetStatus> {
    super::targets_in_project(orch, project_id)
        .into_iter()
        .map(|target| probe_target(&target))
        .collect()
}

pub(crate) fn probe_target(target: &Target) -> ActualTargetStatus {
    probe_target_with_models(target).0
}

fn probe_target_with_models(target: &Target) -> (ActualTargetStatus, Vec<(String, Option<i64>)>) {
    let (state, detail, models) = match fetch_models(target) {
        Ok(models) => (TargetState::Ready, None, models),
        Err(failure) => (
            failure.state,
            failure
                .detail
                .map(|detail| target.redact_credential(detail)),
            Vec::new(),
        ),
    };
    let status = ActualTargetStatus {
        account_id: target.account_id.clone(),
        label: target.label.clone(),
        kind: target.kind.as_str(),
        base_url: target.base_url.clone(),
        cluster_id: target.cluster_id.clone(),
        state,
        summary: state.summary(target.kind).to_string(),
        detail,
        models: models.iter().map(|(id, _)| id.clone()).collect(),
    };
    (status, models)
}

#[derive(Debug)]
struct ProbeFailure {
    state: TargetState,
    detail: Option<String>,
}

fn fetch_models(target: &Target) -> Result<Vec<(String, Option<i64>)>, ProbeFailure> {
    let client = cairn_tls::blocking_client_builder()
        .connect_timeout(DISCOVERY_TIMEOUT)
        .timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|error| ProbeFailure {
            state: TargetState::Unreachable,
            detail: Some(error_with_causes("client failed", &error)),
        })?;
    let mut request = client.get(target.url("/v1/models"));
    for (name, value) in target.headers() {
        request = request.header(name, value);
    }
    let response = request.send().map_err(|error| ProbeFailure {
        state: TargetState::Unreachable,
        detail: Some(error_with_causes("models request failed", &error)),
    })?;
    let status = response.status().as_u16();
    let body = response.text().unwrap_or_default();
    classify(status, &body)
}

fn classify(status: u16, body: &str) -> Result<Vec<(String, Option<i64>)>, ProbeFailure> {
    match status {
        200 => {
            let parsed: ModelsResponse =
                serde_json::from_str(body).map_err(|error| ProbeFailure {
                    state: TargetState::DiscoveryUnsupported,
                    detail: Some(format!("models response was not a model list: {error}")),
                })?;
            Ok(parsed
                .data
                .into_iter()
                .map(|entry| (entry.id, entry.context_length))
                .collect())
        }
        503 => Err(ProbeFailure {
            state: TargetState::NoModelLoaded,
            detail: detail_of(body),
        }),
        401 | 403 => Err(ProbeFailure {
            state: TargetState::Unauthorized,
            detail: detail_of(body),
        }),
        404 | 405 | 501 => Err(ProbeFailure {
            state: TargetState::DiscoveryUnsupported,
            detail: detail_of(body),
        }),
        other => Err(ProbeFailure {
            state: TargetState::Unreachable,
            detail: Some(format!(
                "models returned HTTP {other}{}",
                detail_of(body)
                    .map(|detail| format!(": {detail}"))
                    .unwrap_or_default()
            )),
        }),
    }
}

fn detail_of(body: &str) -> Option<String> {
    const MAX: usize = 200;
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut rest = trimmed.chars();
    let clipped: String = rest.by_ref().take(MAX).collect();
    Some(if rest.next().is_some() {
        format!("{clipped}...")
    } else {
        clipped
    })
}

fn error_with_causes(context: &str, error: &dyn Error) -> String {
    let mut message = format!("{context}: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}

pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
) -> (Vec<DiscoveredModel>, Option<String>) {
    let targets = super::targets_in_project(orch, None);
    if targets.is_empty() {
        return (
            vec![],
            Some("No Actual instance or Private Relay target configured".into()),
        );
    }
    let mut statuses = Vec::with_capacity(targets.len());
    let mut context_windows: BTreeMap<String, Option<i64>> = BTreeMap::new();
    for target in &targets {
        let (status, models) = probe_target_with_models(target);
        for (id, window) in models {
            context_windows.entry(id).or_insert(window);
        }
        statuses.push(status);
    }
    let models = merge_targets(&statuses, &context_windows);
    let problems: Vec<String> = statuses
        .iter()
        .filter(|status| status.state != TargetState::Ready)
        .map(|status| format!("{}: {}", status.label, status.summary))
        .collect();
    let error = (!problems.is_empty()).then(|| problems.join("; "));
    (models, error)
}

fn merge_targets(
    statuses: &[ActualTargetStatus],
    context_windows: &BTreeMap<String, Option<i64>>,
) -> Vec<DiscoveredModel> {
    let mut merged: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for status in statuses {
        for model in &status.models {
            merged
                .entry(model.clone())
                .or_default()
                .push(status.account_id.clone());
        }
    }
    merged
        .into_iter()
        .map(|(id, serving_account_ids)| DiscoveredModel {
            maker: None,
            display_name: display_name_for(&id),
            model: id.clone(),
            description: None,
            hidden: false,
            is_default: false,
            default_reasoning_effort: None,
            supported_reasoning_efforts: vec![],
            context_window: context_windows.get(&id).copied().flatten(),
            canonical_slug: None,
            serving_account_ids,
            pricing: None,
            supported_parameters: vec![],
            router: false,
            modalities: None,
            serves: None,
            availability: None,
            availability_by_verb: Default::default(),
            tokenizer: tokenizer_for_registry_id(&id),
            id,
        })
        .collect()
}

fn tokenizer_for_registry_id(id: &str) -> Option<TokenizerRef> {
    let repository = id.split_once('@').map_or(id, |(repository, _)| repository);
    tokenizer_for(ACTUAL_BACKEND_KEY, id, Some(repository))
}

fn display_name_for(id: &str) -> String {
    match id.split_once('@') {
        Some((name, _revision)) if !name.is_empty() => name.to_string(),
        _ => id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(account: &str, models: &[&str]) -> ActualTargetStatus {
        ActualTargetStatus {
            account_id: account.into(),
            label: account.into(),
            kind: "local",
            base_url: format!("http://{account}"),
            cluster_id: None,
            state: TargetState::Ready,
            summary: "Ready".into(),
            detail: None,
            models: models.iter().map(|m| (*m).to_string()).collect(),
        }
    }

    #[test]
    fn a_model_list_becomes_inventory() {
        let body = r#"{"object":"list","data":[
            {"id":"google/gemma-4-e2b-it@abc123","object":"model","context_length":131072},
            {"id":"qwen/qwen3.8-27b@def456","object":"model"}
        ]}"#;
        let models = classify(200, body).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].1, Some(131072));
        assert_eq!(models[1].1, None);
    }

    #[test]
    fn a_registry_id_selects_the_tokenizer_of_its_repository() {
        let family =
            |id: &str| tokenizer_for_registry_id(id).map(|tokenizer| tokenizer.family.to_string());
        assert_eq!(
            family("google/gemma-4-e2b-it@abc123").as_deref(),
            Some("gemma-4")
        );
        assert_eq!(
            family("qwen/qwen3.8-27b@def456").as_deref(),
            Some("qwen3.8")
        );
        assert_eq!(family("someone/unpinned-model@0"), None);
    }

    #[test]
    fn a_503_means_no_model_loaded_not_a_dead_target() {
        let failure = classify(503, "no model loaded").unwrap_err();
        assert_eq!(failure.state, TargetState::NoModelLoaded);
        assert_eq!(failure.detail.as_deref(), Some("no model loaded"));
    }

    #[test]
    fn a_plain_text_401_classifies_without_parsing_the_body() {
        let failure = classify(401, "missing_or_malformed_credential").unwrap_err();
        assert_eq!(failure.state, TargetState::Unauthorized);
        assert_eq!(
            failure.detail.as_deref(),
            Some("missing_or_malformed_credential")
        );
    }

    #[test]
    fn a_target_that_does_not_list_models_says_so_rather_than_looking_empty() {
        for status in [404, 405, 501] {
            assert_eq!(
                classify(status, "").unwrap_err().state,
                TargetState::DiscoveryUnsupported,
                "HTTP {status}"
            );
        }
        assert_eq!(
            classify(200, "<html>hi</html>").unwrap_err().state,
            TargetState::DiscoveryUnsupported
        );
    }

    #[test]
    fn an_unexpected_status_keeps_its_evidence() {
        let failure = classify(500, "boom").unwrap_err();
        assert_eq!(failure.state, TargetState::Unreachable);
        assert!(failure.detail.unwrap().contains("HTTP 500"));
    }

    #[test]
    fn long_error_bodies_are_bounded() {
        assert_eq!(detail_of("   "), None);
    }

    #[test]
    fn a_multibyte_character_across_the_limit_is_clipped_rather_than_panicking() {
        let straddling = format!("{}\u{e9}{}", "x".repeat(199), "y".repeat(50));
        let detail = detail_of(&straddling).expect("a non-empty body has a detail");
        assert!(detail.ends_with("..."), "{detail}");
        assert!(detail.starts_with(&"x".repeat(199)), "{detail}");

        let cjk = "\u{6f22}".repeat(400);
        let detail = detail_of(&cjk).expect("a non-empty body has a detail");
        assert_eq!(
            detail.chars().count(),
            203,
            "200 characters plus the ellipsis"
        );

        let exact = "\u{6f22}".repeat(200);
        assert_eq!(detail_of(&exact), Some(exact));
    }

    #[test]
    fn serving_targets_follow_configured_priority_and_merge() {
        let merged = merge_targets(
            &[
                status("high", &["shared", "only-high"]),
                status("low", &["shared"]),
            ],
            &BTreeMap::new(),
        );
        assert_eq!(merged.len(), 2);
        let shared = merged.iter().find(|m| m.model == "shared").unwrap();
        assert_eq!(shared.serving_account_ids, vec!["high", "low"]);
        let only = merged.iter().find(|m| m.model == "only-high").unwrap();
        assert_eq!(only.serving_account_ids, vec!["high"]);
    }

    #[test]
    fn a_target_that_is_not_ready_contributes_no_models() {
        let mut unloaded = status("cold", &[]);
        unloaded.state = TargetState::NoModelLoaded;
        assert!(merge_targets(&[unloaded], &BTreeMap::new()).is_empty());
    }

    #[test]
    fn display_names_drop_the_revision_but_values_keep_it() {
        let merged = merge_targets(
            &[status("t", &["google/gemma-4-e2b-it@905e84b5", "plain-id"])],
            &BTreeMap::new(),
        );
        let pinned = merged
            .iter()
            .find(|m| m.model == "google/gemma-4-e2b-it@905e84b5")
            .unwrap();
        assert_eq!(pinned.id, "google/gemma-4-e2b-it@905e84b5");
    }
}
