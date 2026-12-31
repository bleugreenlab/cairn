use super::Target;
use crate::credentials::{ActualTargetKind, SecretRef};
use crate::orchestrator::Orchestrator;
use cairn_models::discovery::{Deadline, DiscoveryFailure};
use cairn_models::types::catalog::{DiscoveredModel, ACTUAL_BACKEND_KEY};
use cairn_models::types::tokenizers::{tokenizer_for, TokenizerRef};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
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
    CredentialUnavailable,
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
            (TargetState::CredentialUnavailable, _) => "Saved credential can't be read right now.",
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
) -> Result<Vec<ActualTargetStatus>, String> {
    Ok(super::targets_in_project(orch, project_id)?
        .iter()
        .map(|target| probe_configured(orch, target, Deadline::after(DISCOVERY_TIMEOUT)).status)
        .collect())
}

fn probe_configured(
    orch: &Orchestrator,
    configured: &Target<SecretRef>,
    deadline: Deadline,
) -> Probe {
    match super::resolve_target(
        orch,
        configured,
        crate::credentials::CredentialAccess::NoPrompt,
    ) {
        Ok(target) => probe_target_with_models(&target, deadline),
        Err(reason) => Probe {
            status: status_of(
                configured,
                TargetState::CredentialUnavailable,
                Some(reason.into()),
                &[],
            ),
            models: Vec::new(),
            transient: true,
            retry_after: None,
        },
    }
}

fn status_of<K>(
    target: &Target<K>,
    state: TargetState,
    detail: Option<String>,
    models: &[(String, Option<i64>)],
) -> ActualTargetStatus {
    ActualTargetStatus {
        account_id: target.account_id.clone(),
        label: target.label.clone(),
        kind: target.kind.as_str(),
        base_url: target.base_url.clone(),
        cluster_id: target.cluster_id.clone(),
        state,
        summary: state.summary(target.kind).to_string(),
        detail,
        models: models.iter().map(|(id, _)| id.clone()).collect(),
    }
}

struct Probe {
    status: ActualTargetStatus,
    models: Vec<(String, Option<i64>)>,
    transient: bool,
    retry_after: Option<Duration>,
}

fn probe_target_with_models(target: &Target, deadline: Deadline) -> Probe {
    let (state, detail, models, transient, retry_after) = match fetch_models(target, deadline) {
        Ok(models) => (TargetState::Ready, None, models, false, None),
        Err(failure) => (
            failure.state,
            failure
                .detail
                .map(|detail| target.redact_credential(detail)),
            Vec::new(),
            failure.transient,
            failure.retry_after,
        ),
    };
    Probe {
        status: status_of(target, state, detail, &models),
        models,
        transient,
        retry_after,
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub struct ProbeFailure {
    #[doc(hidden)]
    pub state: TargetState,
    #[doc(hidden)]
    pub detail: Option<String>,
    #[doc(hidden)]
    pub transient: bool,
    retry_after: Option<Duration>,
}

impl ProbeFailure {
    fn answered(status: u16, state: TargetState, detail: Option<String>) -> Self {
        Self {
            state,
            detail,
            transient: DiscoveryFailure::http(status, None, "").transient,
            retry_after: None,
        }
    }
}

impl From<DiscoveryFailure> for ProbeFailure {
    fn from(failure: DiscoveryFailure) -> Self {
        Self {
            state: TargetState::Unreachable,
            detail: Some(failure.message),
            transient: failure.transient,
            retry_after: failure.retry_after,
        }
    }
}

fn fetch_models(
    target: &Target,
    deadline: Deadline,
) -> Result<Vec<(String, Option<i64>)>, ProbeFailure> {
    let timeout = deadline.cap(DISCOVERY_TIMEOUT)?;
    let client = cairn_tls::blocking_client_builder()
        .connect_timeout(timeout)
        .timeout(timeout)
        .build()
        .map_err(|error| DiscoveryFailure::transport("client failed", error))?;
    let mut request = client.get(target.url("/v1/models"));
    for (name, value) in target.headers() {
        request = request.header(name, value);
    }
    let response = request
        .send()
        .map_err(|error| DiscoveryFailure::transport("models request failed", error))?;
    let retry_after = cairn_models::wire::retry_after(response.headers());
    let status = response.status().as_u16();
    let body = match response.text() {
        Err(error) if status == 200 => {
            return Err(DiscoveryFailure::transport("models body failed", error).into())
        }
        body => body.unwrap_or_default(),
    };
    classify(status, &body).map_err(|failure| ProbeFailure {
        retry_after,
        ..failure
    })
}

#[doc(hidden)]
pub fn classify(status: u16, body: &str) -> Result<Vec<(String, Option<i64>)>, ProbeFailure> {
    match status {
        200 => {
            let parsed: ModelsResponse = serde_json::from_str(body).map_err(|error| {
                ProbeFailure::answered(
                    status,
                    TargetState::DiscoveryUnsupported,
                    Some(format!("models response was not a model list: {error}")),
                )
            })?;
            Ok(parsed
                .data
                .into_iter()
                .map(|entry| (entry.id, entry.context_length))
                .collect())
        }
        503 => Err(ProbeFailure::answered(
            status,
            TargetState::NoModelLoaded,
            detail_of(body),
        )),
        401 | 403 => Err(ProbeFailure::answered(
            status,
            TargetState::Unauthorized,
            detail_of(body),
        )),
        404 | 405 | 501 => Err(ProbeFailure::answered(
            status,
            TargetState::DiscoveryUnsupported,
            detail_of(body),
        )),
        other => Err(ProbeFailure::answered(
            status,
            TargetState::Unreachable,
            Some(format!(
                "models returned HTTP {other}{}",
                detail_of(body)
                    .map(|detail| format!(": {detail}"))
                    .unwrap_or_default()
            )),
        )),
    }
}

#[doc(hidden)]
pub fn detail_of(body: &str) -> Option<String> {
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

pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
    previous: &[DiscoveredModel],
    deadline: Deadline,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    let targets = match super::targets_in_project(orch, None) {
        Ok(targets) => targets,
        Err(error) => return (vec![], Some(DiscoveryFailure::transient(error))),
    };
    if targets.is_empty() {
        return (
            vec![],
            Some(DiscoveryFailure::settled(
                "No Actual instance or Private Relay target configured",
            )),
        );
    }
    let mut statuses = Vec::with_capacity(targets.len());
    let mut failures = Vec::new();
    let mut context_windows: BTreeMap<String, Option<i64>> = BTreeMap::new();
    for target in &targets {
        let probe = probe_configured(orch, target, deadline);
        for (id, window) in probe.models {
            context_windows.entry(id).or_insert(window);
        }
        if probe.status.state != TargetState::Ready {
            let reason = match (probe.status.state, &probe.status.detail) {
                (TargetState::CredentialUnavailable, Some(detail)) => detail,
                _ => &probe.status.summary,
            };
            failures.push(DiscoveryFailure {
                transient: probe.transient,
                retry_after: probe.retry_after,
                ..DiscoveryFailure::settled(format!("{}: {reason}", probe.status.label))
            });
        }
        statuses.push(probe.status);
    }
    let mut models = merge_targets(&statuses, &context_windows);
    if !models.is_empty() {
        keep_unread_targets(&mut models, previous, &statuses);
    }
    (models, DiscoveryFailure::joined(failures))
}

fn keep_unread_targets(
    models: &mut Vec<DiscoveredModel>,
    previous: &[DiscoveredModel],
    statuses: &[ActualTargetStatus],
) {
    let unread = |id: &String| {
        statuses.iter().any(|status| {
            status.state == TargetState::CredentialUnavailable && status.account_id == *id
        })
    };
    for known in previous {
        let serving: Vec<String> = known
            .serving_account_ids
            .iter()
            .filter(|id| unread(id))
            .cloned()
            .collect();
        if serving.is_empty() {
            continue;
        }
        match models.iter_mut().find(|model| model.id == known.id) {
            Some(model) => model.serving_account_ids.extend(serving),
            None => models.push(DiscoveredModel {
                serving_account_ids: serving,
                ..known.clone()
            }),
        }
    }
}

#[doc(hidden)]
pub fn merge_targets(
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

#[doc(hidden)]
pub fn tokenizer_for_registry_id(id: &str) -> Option<TokenizerRef> {
    let repository = id.split_once('@').map_or(id, |(repository, _)| repository);
    tokenizer_for(ACTUAL_BACKEND_KEY, id, Some(repository))
}

fn display_name_for(id: &str) -> String {
    match id.split_once('@') {
        Some((name, _revision)) if !name.is_empty() => name.to_string(),
        _ => id.to_string(),
    }
}
