#[cfg(any(test, feature = "test-utils"))]
pub mod testing {

    pub const LISTING: &str = r#"{"models": [
        {"description": "General-purpose system one model.", "name": "jev-latest", "release_date": "2026-09-15"},
        {"description": "Next.", "name": "jev-next", "release_date": "2026-11-01"}
    ]}"#;
}

use std::time::Duration;

use reqwest::header::{HeaderValue, AUTHORIZATION};
use serde::Deserialize;

use crate::backends::{AgentBackend, SessionConfig};
use crate::credentials::{ApiProvider, CredentialAccess, ProviderAuth, SecretRef};
use crate::models::decision::DecisionFailure;
use crate::orchestrator::Orchestrator;
use cairn_common::security::BrokeredSecret;
use cairn_models::discovery::{answered, shown_body, DiscoveryFailure};
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::SelectedOffer;
use cairn_models::types::catalog::{
    DiscoveredModel, Modalities, Modality, ModelPricing, Price, ServedVerb, Verb, Wire,
};
use cairn_models::types::decision::MeasuredBy;
use cairn_models::types::usage::{Charge, Meter};
use cairn_models::wire::decisions::http::DecisionsEndpoint;

pub use cairn_models::types::catalog::TYPESAFE_BACKEND_KEY;
pub(crate) const TYPESAFE_BACKEND_NAME: &str = "TypeSafe";

const TYPESAFE_API_BASE: &str = "https://api.typesafe.ai/v1";

#[cfg(test)]
pub(crate) static TEST_LISTING_BASE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

fn listing_base() -> &'static str {
    #[cfg(test)]
    if let Some(base) = TEST_LISTING_BASE.get() {
        return base;
    }
    TYPESAFE_API_BASE
}

const LISTING_TIMEOUT: Duration = Duration::from_secs(20);

const CONTEXT_WINDOW: i64 = 64_000;

const INPUT_USD_PER_TOKEN: &str = "0.000000042";

pub const CONTEXT_LIMITS: &str = "TypeSafe's Jev reads at most 64k tokens per request (the input and every question together) and 32k per question (the input and any one question). Shorten the input or split the questions across decisions. The TypeSafe-Danger-Zone-Long-Context: true header raises both limits to 262k, more slowly and less accurately; Cairn does not send it.";

const DECIDES_ONLY: &str = "TypeSafe answers decisions only (System One); it cannot run an agent or a response. Choose a chat provider for this.";

const DECLARED: [(&str, &str, &str); 4] = [
    (
        "jev-1.14.0",
        "Jev 1.14",
        "Jev 1.14, released 2026-10-14. A versioned id: its answers never move under you.",
    ),
    (
        "jev-1.13.0",
        "Jev 1.13",
        "Jev 1.13. A versioned id: its answers never move under you.",
    ),
    (
        "jev-latest",
        "Jev (latest)",
        "TypeSafe's alias for its most recent stable Jev release. It moves when a new release ships; each answer names the version that gave it.",
    ),
    (
        "jev-preview",
        "Jev (preview)",
        "TypeSafe's alias for its most recent Jev release, official or not. It moves ahead of jev-latest when a preview build ships.",
    ),
];

#[derive(Debug, Clone, Copy)]
pub struct TypeSafeBackend;

fn typesafe_key_slot(orch: &Orchestrator) -> Result<Option<SecretRef>, String> {
    Ok(orch.provider_metadata()?.and_then(|metadata| {
        let account =
            metadata.best_account_for(ApiProvider::TypeSafe, TYPESAFE_BACKEND_KEY, None, None)?;
        match &account.auth {
            ProviderAuth::ApiKey { value } => Some(value.clone()),
            _ => None,
        }
    }))
}

fn typesafe_api_key(
    orch: &Orchestrator,
    access: CredentialAccess,
) -> Result<Option<BrokeredSecret>, String> {
    typesafe_key_slot(orch)?
        .map(|slot| {
            orch.resolve_provider_api_key_with_access(
                ApiProvider::TypeSafe,
                &slot,
                "TypeSafe request",
                access,
            )
        })
        .transpose()
        .map_err(String::from)
}

fn decide() -> Vec<ServedVerb> {
    vec![ServedVerb {
        verb: Verb::Decide(cairn_models::types::decision::DecideCapabilities::measured(
            MeasuredBy::Native,
        )),
        wire: Wire::SystemOne,
    }]
}

#[doc(hidden)]
pub fn jev(id: &str, name: &str, description: Option<String>, priced: bool) -> DiscoveredModel {
    DiscoveredModel {
        maker: None,
        id: id.to_string(),
        model: id.to_string(),
        display_name: name.to_string(),
        description,
        hidden: false,
        is_default: id == "jev-latest",
        default_reasoning_effort: None,
        supported_reasoning_efforts: Vec::new(),
        context_window: priced.then_some(CONTEXT_WINDOW),
        canonical_slug: None,
        serving_account_ids: Vec::new(),
        pricing: priced.then(|| ModelPricing {
            prices: vec![
                Price {
                    meter: Meter::tokens(Charge::Input),
                    usd: INPUT_USD_PER_TOKEN.to_string(),
                },
                Price {
                    meter: Meter::tokens(Charge::Output),
                    usd: "0".to_string(),
                },
            ],
            unplaced: Default::default(),
        }),
        supported_parameters: Vec::new(),
        router: false,
        modalities: Some(Modalities {
            input: vec![Modality::Text],
            output: vec![Modality::from("decisions")],
        }),
        serves: Some(decide()),
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer: None,
    }
}

#[doc(hidden)]
pub fn declared_models() -> Vec<DiscoveredModel> {
    DECLARED
        .iter()
        .map(|(id, name, description)| jev(id, name, Some(description.to_string()), true))
        .collect()
}

#[derive(Debug, Deserialize)]
struct ListingResponse {
    models: Vec<ListedModel>,
}

#[derive(Debug, Deserialize)]
struct ListedModel {
    name: String,
    #[serde(default)]
    description: Option<String>,
}

fn decode_listing(body: &str) -> Result<Vec<ListedModel>, String> {
    serde_json::from_str::<ListingResponse>(body)
        .map(|listing| listing.models)
        .map_err(|error| {
            format!(
                "unreadable TypeSafe model listing: {error}: {}",
                shown_body(body)
            )
        })
}

pub fn assemble(
    listing: Option<Result<String, DiscoveryFailure>>,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    let Some(listing) = listing else {
        return (
            Vec::new(),
            Some(DiscoveryFailure::settled(
                "No TypeSafe API key is configured. Add one in Settings → Providers.",
            )),
        );
    };
    let mut models = declared_models();
    let listed =
        match listing.and_then(|body| decode_listing(&body).map_err(DiscoveryFailure::settled)) {
            Ok(listed) => listed,
            Err(error) => return (models, Some(error)),
        };
    for entry in listed {
        if models.iter().any(|model| model.id == entry.name) {
            continue;
        }
        models.push(jev(&entry.name, &entry.name, entry.description, false));
    }
    (models, None)
}

fn list_models(key: BrokeredSecret) -> Result<String, DiscoveryFailure> {
    let api_key = key.expose();
    let bearer = HeaderValue::from_str(&format!("Bearer {api_key}")).map_err(|error| {
        DiscoveryFailure::settled(format!("invalid TypeSafe API key header: {error}"))
    })?;
    let client = cairn_tls::blocking_client_builder()
        .timeout(LISTING_TIMEOUT)
        .build()
        .map_err(|error| {
            DiscoveryFailure::transport("TypeSafe model listing client failed", error)
        })?;
    answered(
        "TypeSafe model listing",
        client
            .get(format!("{}/models", listing_base()))
            .header(AUTHORIZATION, bearer),
        Some(cairn_models::wire::upstream_error_detail),
    )
    .map_err(|failure| {
        let failure = if failure.status == Some(401) {
            failure.reworded(|error| format!("TypeSafe rejected the API key: {error}"))
        } else {
            failure
        };
        failure.redacting([api_key])
    })
}

pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
    previous: &[DiscoveredModel],
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    match typesafe_api_key(orch, CredentialAccess::NoPrompt) {
        Ok(key) => assemble(key.map(list_models)),
        Err(error) => {
            // WHY: a failure with no models keeps the stored ones and the time they were read.
            let models = if previous.is_empty() {
                declared_models()
            } else {
                Vec::new()
            };
            (models, Some(DiscoveryFailure::transient(error)))
        }
    }
}

pub(crate) fn decision_endpoint(api_key: &str) -> DecisionsEndpoint {
    DecisionsEndpoint {
        provider_name: TYPESAFE_BACKEND_NAME.to_string(),
        backend_key: TYPESAFE_BACKEND_KEY.to_string(),
        url: format!("{TYPESAFE_API_BASE}/systemone"),
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            ("authorization".to_string(), format!("Bearer {api_key}")),
        ],
        context_limits: Some(CONTEXT_LIMITS.to_string()),
        connect_timeout: None,
        extras: Default::default(),
        withdrawal: None,
    }
}

impl AgentBackend for TypeSafeBackend {
    fn name(&self) -> &str {
        TYPESAFE_BACKEND_NAME
    }

    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err("TypeSafe discovery requires the workspace's API key".to_string())
    }

    fn serves(&self, orch: &Orchestrator, _project_id: Option<&str>) -> Vec<ServedVerb> {
        // WHY: this answer has no error to carry, so an unreadable store still offers decisions and
        // the route refuses with the reason; an empty list would say no key is configured.
        match typesafe_key_slot(orch) {
            Ok(None) => Vec::new(),
            Ok(Some(_)) | Err(_) => decide(),
        }
    }

    fn decision_route(
        &self,
        orch: &Orchestrator,
        _project_id: Option<&str>,
        offer: &SelectedOffer,
        _admitted: &crate::backends::Admitted,
    ) -> Result<(DecisionRoute, String), DecisionFailure> {
        match offer.served.wire {
            Wire::SystemOne => {
                let api_key = typesafe_api_key(orch, CredentialAccess::PromptAllowed)
                    .map_err(DecisionFailure::Failed)?
                    .ok_or_else(|| {
                        DecisionFailure::Failed(
                            "TypeSafe needs an API key to answer a decision".to_string(),
                        )
                    })?;
                Ok((
                    DecisionRoute::SystemOne {
                        packers: Vec::new(),
                        endpoint: decision_endpoint(api_key.expose()),
                        capabilities: cairn_models::types::decision::DecideCapabilities::measured(
                            MeasuredBy::Native,
                        ),
                    },
                    offer.model.clone(),
                ))
            }
            wire => Err(DecisionFailure::Failed(format!(
                "TypeSafe answers no decision over {wire}"
            ))),
        }
    }

    fn response_completion_availability(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Result<(), String> {
        Err(DECIDES_ONLY.to_string())
    }

    fn start_session(
        &self,
        _config: SessionConfig,
        _orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        Err(DECIDES_ONLY.to_string())
    }

    fn supports_resume(&self) -> bool {
        false
    }

    fn supports_warm_processes(&self) -> bool {
        false
    }

    fn runtime_launch_capability(
        &self,
        _launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        Ok(crate::backends::stateless_http_runtime_capability(
            "typesafe-http",
        ))
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
