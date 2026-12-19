//! The orchestrator's side of the cairn-models facet's `embed` verb.
//!
//! The facet embeds; this module decides where. It offers Cairn's own cloud
//! gateway in the catalog whenever this device holds a Cairn token, resolves
//! an explicitly named model to an offer through the facet's selector
//! ([`cairn_models::interface::Catalog::embedding_offer`]), builds that
//! provider's route from this workspace's keys and hosts, and runs the facet's
//! blocking `embed` through the runtime's one [`Complete`].
//!
//! The door always takes a model. Stored vectors are keyed by `(model, width)`,
//! so letting the catalog pick would let a catalog change switch vector spaces
//! underneath them, and would let an unset model land on the cloud gateway
//! without the consent its caller gates.
//!
//! Cairn's own consumers reach this door through [`Orchestrator::embedder`]:
//! the one selected model ([`Orchestrator::embedding_selection`], the
//! `embeddingModel` setting) behind the shared health gate
//! (`crate::embeddings::embedder`). The selection is read on every call, so a
//! settings change takes effect without respawning anything; what it means
//! for the vectors already stored is `crate::embeddings::space`'s concern.
//!
//! [`Complete`]: cairn_models::interface::complete::Complete

use cairn_config::library::LibraryRoots;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_models::embed::{embed, gateway, openai};
use cairn_models::interface::complete::CompletionError;
use cairn_models::interface::embed::{
    EmbedCall, EmbedError, EmbedRequest, EmbedRoute, Embeddings, Purpose, Width, EMBED_TIMEOUT,
};
use cairn_models::interface::retention::{CostSource, Requirements, ZeroDataRetention};
use cairn_models::interface::{
    Catalog, CatalogProvider, ModelScope, Models, NoOffer, SelectedOffer,
};
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::catalog::{
    self, DiscoveredModel, Modalities, Modality, ProviderModelCatalog, ServedVerb, Verb, Wire,
};
use cairn_models::types::embedding::{
    EmbeddingCapabilities, CAIRN_GATEWAY_EMBED_MODEL, CAIRN_GATEWAY_KEY,
};
use cairn_models::types::usage::{BillingUnit, Charge};

use super::{resolve_embed_token, Orchestrator};
use crate::backends::custom::CustomProviderConfig;
use crate::backends::launch::admit_route;
use crate::backends::Admitted;
use crate::credentials::{ApiProvider, ProviderAuth};
use crate::embeddings::embedder::{Corpus, EmbedSource, FacetEmbedder, Once, SelectedEmbedOffer};
use crate::embeddings::{Embed, EmbedSpace, Trigger};

/// A synthetic setup request never waits for a deployment to load.
const ACTIVATION_TIMEOUT: Duration = Duration::from_secs(8);

/// How long a search query's resolved route (endpoint, served name and
/// credential) is trusted before it is resolved again, so a rotated token or a
/// moved endpoint is picked up even when no call has failed on it.
const QUERY_ROUTE_TTL: Duration = Duration::from_secs(300);

/// One value resolved for one key (the embedding selection), resolved again
/// when the key changes, when it ages past its TTL, or when [`Self::call`]
/// finds the place it names gone.
struct Resolved<R> {
    ttl: Duration,
    entry: Mutex<Option<(String, Instant, Arc<R>)>>,
}

impl<R> Resolved<R> {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entry: Mutex::new(None),
        }
    }

    fn entry(&self) -> std::sync::MutexGuard<'_, Option<(String, Instant, Arc<R>)>> {
        self.entry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn current(&self, key: &str) -> Option<Arc<R>> {
        self.entry()
            .as_ref()
            .filter(|(held, at, _)| held == key && at.elapsed() < self.ttl)
            .map(|(_, _, value)| value.clone())
    }

    fn store(&self, key: &str, value: R) -> Arc<R> {
        let value = Arc::new(value);
        *self.entry() = Some((key.to_string(), Instant::now(), value.clone()));
        value
    }

    /// `send` on the value for `key`. When it fails as `lost` says the place
    /// the value named is gone (a refused connection, a withdrawn endpoint, a
    /// rejected credential), the value is dropped, resolved once more and
    /// sent on again; a value resolved for this very call is not resolved
    /// twice.
    fn call<T, E>(
        &self,
        key: &str,
        resolve: impl Fn() -> Result<R, E>,
        send: impl Fn(&R) -> Result<T, E>,
        lost: impl Fn(&E) -> bool,
    ) -> Result<T, E> {
        let (value, fresh) = match self.current(key) {
            Some(value) => (value, false),
            None => (self.store(key, resolve()?), true),
        };
        match send(&value) {
            Err(error) if lost(&error) => {
                *self.entry() = None;
                if fresh {
                    return Err(error);
                }
                let value = self.store(key, resolve()?);
                send(&value)
            }
            sent => sent,
        }
    }
}

#[derive(Clone)]
struct WorkspaceOffer {
    requested: String,
    selection: String,
    offer: SelectedEmbedOffer,
    space: EmbedSpace,
}

/// Where a search query is embedded: the route, the name the engine is sent,
/// what the offer declares, and the name its vectors are labelled with.
pub(crate) struct QueryRoute {
    route: EmbedRoute,
    sent: String,
    label: String,
    capabilities: EmbeddingCapabilities,
}

/// What the embedding door keeps between calls.
pub(crate) struct EmbedCaches {
    active: Mutex<Option<WorkspaceOffer>>,
    activation_error: Mutex<Option<(u64, String)>>,
    probes: Mutex<std::collections::HashMap<u64, bool>>,
    query_route: Resolved<QueryRoute>,
}

struct PendingWorkspaceProbe<'a> {
    revisions: &'a Mutex<std::collections::HashMap<u64, bool>>,
    revision: Option<u64>,
}

impl PendingWorkspaceProbe<'_> {
    fn take_retry(&mut self) -> bool {
        self.revision.take().is_some_and(|revision| {
            self.revisions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&revision)
                .unwrap_or_default()
        })
    }
}

impl Drop for PendingWorkspaceProbe<'_> {
    fn drop(&mut self) {
        self.take_retry();
    }
}

impl Default for EmbedCaches {
    fn default() -> Self {
        Self {
            active: Mutex::default(),
            activation_error: Mutex::default(),
            probes: Mutex::default(),
            query_route: Resolved::new(QUERY_ROUTE_TTL),
        }
    }
}

/// Whether a failed query attempt says its route is gone rather than that the
/// provider failed on it: the connection was refused or cut, the deployment
/// was withdrawn (stopped, or failed over to its standby), or the credential
/// was rejected.
fn route_lost(failure: &Once) -> bool {
    matches!(
        failure,
        Once::Failed(EmbedError::Completion(
            CompletionError::Unreachable(_)
                | CompletionError::Withdrawn(_)
                | CompletionError::Http {
                    status: 401 | 403,
                    ..
                }
        ))
    )
}

/// Whether texts are what is searched or what searches, as the embed door
/// takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EmbedPurpose {
    #[default]
    Document,
    Query,
}

/// What `run cairn://models/embed` takes. Nothing here is chosen for the
/// caller: no workspace default, no best offer.
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EmbedDoorRequest {
    /// A catalog id or `provider/model`. Optional only so its absence is
    /// refused by name.
    #[serde(default)]
    pub model: Option<String>,
    pub input: Vec<String>,
    #[serde(default)]
    pub purpose: EmbedPurpose,
    /// Exactly this width; absent is the model's native one.
    #[serde(default)]
    pub width: Option<u32>,
    /// Whether the run door saves the reply into the caller's `$TMPDIR`
    /// (`cairn-mcp`'s `handlers/run/embed.rs`). Embedding ignores it.
    #[serde(default = "saved_by_default")]
    pub save: bool,
    /// What the deployment that embeds must keep to (zero data retention).
    #[serde(default)]
    pub requirements: Requirements,
}

fn saved_by_default() -> bool {
    true
}

/// Input tokens, when the provider reported them.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbedUsage {
    pub input_tokens: Option<u64>,
}

/// What the embed door returns: one vector per text in input order, and the
/// exact `(model, dims)` the facet reports for them.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbedOutcome {
    pub vectors: Vec<Vec<f32>>,
    pub model: String,
    pub dims: u32,
    pub provider: String,
    pub usage: EmbedUsage,
    /// USD: what every provider request reported, or the catalog's list
    /// price for the tokens reported when a request reported no cost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_source: Option<CostSource>,
    pub latency_ms: u64,
    /// How a zero-data-retention requirement was met, when one applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_data_retention: Option<ZeroDataRetention>,
}

/// How many offers a refusal names as the ones that do serve `embed`.
const ALTERNATIVES_NAMED: usize = 3;

/// The offers serving `embed` in scope, named `provider/model`: at most
/// [`ALTERNATIVES_NAMED`], then how many more. Empty when there are none.
fn embed_offers_named(catalog: &Catalog) -> String {
    let all: Vec<String> = catalog
        .offers_serving(VerbKind::Embed)
        .into_iter()
        .map(|offer| format!("{}/{}", offer.provider, offer.model))
        .collect();
    let mut named = all
        .iter()
        .take(ALTERNATIVES_NAMED)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if all.len() > ALTERNATIVES_NAMED {
        named.push_str(&format!(" and {} more", all.len() - ALTERNATIVES_NAMED));
    }
    named
}

/// Sets its flag when dropped: the embedding future it lives in was
/// abandoned (or finished, when setting it no longer matters).
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The selected model, as this workspace reaches it.
struct WorkspaceEmbedSource {
    orch: Orchestrator,
}

impl EmbedSource for WorkspaceEmbedSource {
    fn space_state(&self) -> Option<&crate::embeddings::SpaceState> {
        Some(&self.orch.embed_space)
    }

    fn selection(&self) -> Option<String> {
        self.orch
            .active_workspace_offer()
            .map(|active| active.selection)
    }

    fn configured(&self) -> bool {
        self.orch.active_workspace_offer().is_some()
    }

    fn offer(&self) -> Option<SelectedEmbedOffer> {
        self.orch
            .active_workspace_offer()
            .map(|active| active.offer)
    }

    fn space(&self) -> Option<EmbedSpace> {
        self.orch
            .active_workspace_offer()
            .map(|active| active.space)
    }

    fn embed(
        &self,
        selection: &str,
        request: &EmbedRequest,
        cancel: &AtomicBool,
    ) -> Result<Embeddings, EmbedError> {
        self.orch
            .embed_cancellable(
                &ModelScope::default(),
                selection,
                request,
                &Requirements::default(),
                Some(cancel),
            )
            .map(|(reply, _)| reply)
    }

    fn embed_once(
        &self,
        selection: &str,
        request: &EmbedRequest,
        within: Duration,
        cancel: &AtomicBool,
    ) -> Result<Embeddings, Once> {
        self.orch
            .embed_query_once(selection, request, within, cancel)
    }
}

/// The resource-recall corpus as this workspace holds it: the private
/// database and every open team replica, and the workspace's skills.
#[async_trait::async_trait]
impl crate::embeddings::resources::ResourceSource for Orchestrator {
    async fn corpus_dbs(&self) -> Vec<Arc<cairn_core_base::storage::LocalDb>> {
        self.db.all_dbs().await
    }

    fn issue_sender(&self) -> Option<crate::embeddings::worker::EmbedSender> {
        self.embed_tx.lock().ok()?.clone()
    }

    fn skills(&self) -> Vec<crate::embeddings::resources::ResourceTarget> {
        crate::config::skills::list_skills(&LibraryRoots::workspace(&self.config_dir))
            .unwrap_or_default()
            .into_iter()
            .filter_map(|skill| match skill {
                crate::config::ConfigResult::Ok(skill) if !skill.is_project_scoped() => Some(
                    crate::embeddings::resources::skill_embed_target(&skill.id, &skill.description),
                ),
                _ => None,
            })
            .collect()
    }
}

/// The Cairn gateway as a catalog provider: one model, Cohere Embed v4, at the
/// gateway's fixed width. Probed by nothing; present when a token resolves.
fn cairn_gateway_provider() -> CatalogProvider {
    let model = DiscoveredModel {
        maker: None,
        id: CAIRN_GATEWAY_EMBED_MODEL.to_string(),
        model: CAIRN_GATEWAY_EMBED_MODEL.to_string(),
        display_name: "Cohere Embed v4".to_string(),
        description: Some(
            "Cohere Embed v4 on Amazon Bedrock, through Cairn's cloud gateway.".to_string(),
        ),
        hidden: false,
        is_default: false,
        default_reasoning_effort: None,
        supported_reasoning_efforts: Vec::new(),
        context_window: None,
        canonical_slug: None,
        serving_account_ids: Vec::new(),
        pricing: None,
        supported_parameters: Vec::new(),
        router: false,
        modalities: Some(Modalities {
            input: vec![Modality::Text],
            output: vec![Modality::Embeddings],
        }),
        // Cohere's tokenizer has no pin; the gateway counts tokens itself.
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer: None,
        serves: Some(vec![ServedVerb {
            verb: Verb::Embed(EmbeddingCapabilities::cairn_gateway()),
            wire: Wire::CairnEmbed,
        }]),
    };
    CatalogProvider {
        descriptor: catalog::cairn_gateway_descriptor(),
        installed: true,
        models: Some(ProviderModelCatalog {
            backend: CAIRN_GATEWAY_KEY.to_string(),
            models: vec![model],
            options: Vec::new(),
            refreshed_at: None,
            error: None,
        }),
        serves: Vec::new(),
        unable: Vec::new(),
        alias_resolutions: Vec::new(),
    }
}

impl Orchestrator {
    /// The requested workspace embedding model. An absent or blank setting is off.
    pub fn embedding_selection(&self) -> Option<String> {
        self.get_settings()
            .embedding_model
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    }

    fn active_workspace_offer(&self) -> Option<WorkspaceOffer> {
        let requested = self.embedding_selection()?;
        self.embed_caches
            .active
            .lock()
            .ok()?
            .as_ref()
            .filter(|active| active.requested == requested)
            .cloned()
    }

    pub(crate) fn pause_workspace_embeddings(&self) {
        *self
            .embed_caches
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        *self
            .embed_caches
            .activation_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.embed_gate.reset();
        self.embed_space.retire();
    }

    pub(crate) fn retry_workspace_embedding_for(&self, provider: &str) {
        if self.active_workspace_offer().is_some() {
            return;
        }
        let Some(selection) = self.embedding_selection() else {
            return;
        };
        // Provider-qualified choices get only their own host's readiness
        // events. Bare IDs may themselves contain a slash; an explicit
        // reselection remains available for those legacy settings.
        if !selection.starts_with(&format!("{provider}/")) {
            return;
        }
        let orch = self.clone();
        let provider = provider.to_owned();
        self.spawn_detached(async move {
            if let Err(error) = orch
                .activate_embedding(Trigger::SettingsChange, Some(&provider))
                .await
            {
                log::debug!("embedding setup after provider refresh: {error}");
            }
        });
    }

    pub(crate) async fn activate_requested_embedding(
        &self,
        trigger: Trigger,
    ) -> Result<(), String> {
        self.activate_embedding(trigger, None).await
    }

    async fn activate_embedding(
        &self,
        trigger: Trigger,
        provider: Option<&str>,
    ) -> Result<(), String> {
        let mut expected_revision = None;
        loop {
            let (selection, revision, mut probe) = {
                let _transition = self.embed_space.lock.lock().await;
                let Some(selection) = self.embedding_selection() else {
                    return Ok(());
                };
                if self.active_workspace_offer().is_some() {
                    return Ok(());
                }
                let revision = cairn_config::settings::embedding_intent_revision(&self.config_dir)?;
                if expected_revision.is_some_and(|expected| revision != expected)
                    || provider
                        .is_some_and(|provider| !selection.starts_with(&format!("{provider}/")))
                {
                    return Ok(());
                }
                let revisions = &self.embed_caches.probes;
                {
                    use std::collections::hash_map::Entry;
                    let mut pending = revisions
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match pending.entry(revision) {
                        Entry::Occupied(mut slot) => {
                            if provider.is_some() {
                                *slot.get_mut() = true;
                            }
                            return Ok(());
                        }
                        Entry::Vacant(slot) => {
                            slot.insert(false);
                        }
                    }
                }
                (
                    selection,
                    revision,
                    PendingWorkspaceProbe {
                        revisions,
                        revision: Some(revision),
                    },
                )
            };
            let verified = async {
                let recorded = crate::embeddings::space::recorded_space(&self.db.local)
                    .await
                    .map_err(|error| error.to_string())?;
                let orch = self.clone();
                // A legacy bare model ID that already has a recorded provider
                // must not resolve to another provider if the original disappeared.
                let requested = recorded
                    .as_ref()
                    .filter(|space| space.model == selection)
                    .map_or_else(
                        || selection.clone(),
                        |space| format!("{}/{}", space.provider, space.model),
                    );
                tokio::task::spawn_blocking(move || {
                    orch.verify_workspace_offer(&requested, recorded.as_ref())
                })
                .await
                .map_err(|error| error.to_string())?
            }
            .await;
            let _transition = self.embed_space.lock.lock().await;
            if cairn_config::settings::embedding_intent_revision(&self.config_dir)? != revision
                || self.embedding_selection().as_deref() != Some(selection.as_str())
            {
                return Ok(());
            }
            let outcome = match verified {
                Ok(mut active) => {
                    active.requested = selection;
                    self.publish_workspace_offer(active, trigger).await
                }
                Err(error) => Err(error),
            };
            if let Err(error) = &outcome {
                *self
                    .embed_caches
                    .activation_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((revision, error.clone()));
            }
            let retry = probe.take_retry();
            drop(probe);
            drop(_transition);
            if outcome.is_ok() || !retry {
                return outcome;
            }
            expected_revision = Some(revision);
        }
    }

    /// Complete one durable managed setup operation. The callback compares the
    /// operation ID, exact offer, and captured intent revision in the setup
    /// owner's record and marks it complete in the same settings transaction.
    /// Managed setup fills an unset selection. Clear a prior manual choice
    /// before capturing intent. False means the operation is no longer eligible.
    pub async fn activate_managed_embedding(
        &self,
        exact_offer: &str,
        operation_id: &str,
        revision: u64,
        complete_operation: impl FnOnce(
            &mut serde_yaml::Mapping,
            &str,
            &str,
            u64,
        ) -> Result<bool, String>,
    ) -> Result<bool, String> {
        if cairn_config::settings::embedding_intent_revision(&self.config_dir)? != revision
            || self.embedding_selection().is_some()
        {
            return Ok(false);
        }
        let orch = self.clone();
        let requested = exact_offer.to_string();
        let active =
            tokio::task::spawn_blocking(move || orch.verify_workspace_offer(&requested, None))
                .await
                .map_err(|error| error.to_string())??;
        if active.selection != exact_offer {
            return Err(format!(
                "managed setup offer {exact_offer} resolved to {}",
                active.selection
            ));
        }
        let _transition = self.embed_space.lock.lock().await;
        let committed = cairn_config::settings::commit_managed_embedding(
            &self.config_dir,
            exact_offer,
            revision,
            |root| complete_operation(root, operation_id, exact_offer, revision),
        )?;
        if committed {
            let outcome = self
                .publish_workspace_offer(active, Trigger::SettingsChange)
                .await;
            if let Err(error) = &outcome {
                *self
                    .embed_caches
                    .activation_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((revision + 1, error.clone()));
            }
            let _ = self.services.emitter.emit(
                "config-changed",
                serde_json::json!({"entity_type": "settings"}),
            );
            outcome?;
        }
        Ok(committed)
    }

    async fn publish_workspace_offer(
        &self,
        active: WorkspaceOffer,
        trigger: Trigger,
    ) -> Result<(), String> {
        let keeper = self.space_keeper();
        keeper
            .reconcile_locked(active.space.clone(), trigger)
            .await
            .map_err(|error| error.to_string())?;
        *self
            .embed_caches
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(active);
        *self
            .embed_caches
            .activation_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        if let Some(vibes) = &self.vibe_state {
            match crate::embeddings::vibe_recompute::load_stored_axes(keeper.db()).await {
                Ok(sets) => sets.into_iter().for_each(|set| vibes.insert(set)),
                Err(error) => log::warn!("loading embedding axes failed: {error}"),
            }
        }
        keeper.wake_sweeps();
        Ok(())
    }

    fn verify_workspace_offer(
        &self,
        selection: &str,
        recorded: Option<&EmbedSpace>,
    ) -> Result<WorkspaceOffer, String> {
        let scope = ModelScope::default();
        let catalog = self.catalog(&scope).map_err(|error| error.to_string())?;
        let mut request = EmbedRequest {
            texts: vec!["Cairn embedding setup verification".into()],
            purpose: Purpose::Document,
            width: Corpus::Turns.width(),
        };
        let (selected, capabilities) =
            catalog
                .embedding_offer(Some(selection), &request)
                .map_err(|error| match error {
                    EmbedError::NoOffer(refusal) => refusal
                        .detail
                        .unwrap_or_else(|| "The selected embedding model is not offered".into()),
                    error => error.to_string(),
                })?;
        let exact = format!("{}/{}", selected.provider, selected.model);
        let mut space = EmbedSpace {
            provider: selected.provider.clone(),
            model: selected.model.clone(),
            turn_dims: Corpus::Turns.width().on(&capabilities),
            resource_dims: Corpus::Resources.width().on(&capabilities),
        };
        if let Some(held) = recorded.filter(|held| {
            held.provider == space.provider
                && held.model == space.model
                && held.turn_dims.is_some()
                && held.resource_dims.is_some()
                && space
                    .turn_dims
                    .is_none_or(|width| held.turn_dims == Some(width))
                && space
                    .resource_dims
                    .is_none_or(|width| held.resource_dims == Some(width))
        }) {
            space = held.clone();
        } else {
            let route = self
                .resolve_query_route(&exact, &request)
                .map_err(|why| match why {
                    Once::NotReady(reason) => reason,
                    Once::Failed(error) => error.to_string(),
                })?;
            let probe = |request: &EmbedRequest| {
                cairn_models::embed::embed_once(
                    self.models_runtime.complete.as_ref(),
                    EmbedCall {
                        route: &route.route,
                        model: &route.sent,
                        capabilities: &route.capabilities,
                        request,
                        timeout: ACTIVATION_TIMEOUT,
                        cancel: None,
                    },
                )
                .map(|reply| reply.dims)
                .map_err(|error| error.to_string())
            };
            space.turn_dims = Some(probe(&request)?);
            if Corpus::Turns.width().on(&capabilities).is_some()
                && Corpus::Turns.width().on(&capabilities)
                    == Corpus::Resources.width().on(&capabilities)
            {
                space.resource_dims = space.turn_dims;
            } else {
                request.width = Corpus::Resources.width();
                space.resource_dims = Some(probe(&request)?);
            }
        }
        Ok(WorkspaceOffer {
            requested: selection.to_owned(),
            selection: exact,
            offer: SelectedEmbedOffer {
                provider: selected.provider,
                model: selected.model,
                capabilities,
            },
            space,
        })
    }

    /// Choosing an embedding model puts history in scope. Device registration
    /// and account sign-in are independent of this choice.
    pub fn history_consented(&self) -> bool {
        self.embedding_selection().is_some()
    }

    #[cfg(test)]
    pub(crate) fn start_test_embed_worker(&self, embedder: Arc<dyn Embed>) {
        let (tx, rx) = crate::embeddings::worker::EmbedSender::channel();
        *self.embed_tx.lock().unwrap() = Some(tx);
        let _worker = crate::embeddings::spawn_embed_worker(
            rx,
            embedder,
            self.db.clone(),
            None,
            self.services.emitter.clone(),
            self.session_visibility(),
        );
    }

    /// Embed `issue`'s sanitized title and full description for recall, as the agent `write` path does
    /// when it creates or patches one. `db` is the database that owns it.
    pub async fn enqueue_issue_embed(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        issue: &crate::models::Issue,
    ) {
        let key = db
            .query_opt(
                "SELECT key FROM projects WHERE id = ?1",
                (issue.project_id.clone(),),
                |row| cairn_core_base::storage::RowExt::text(row, 0),
            )
            .await;
        match key {
            Ok(Some(key)) => self.enqueue_resource_embed(
                &cairn_uri::build_issue_uri(&key, issue.number),
                crate::embeddings::resources::issue_embed_text(
                    &issue.title,
                    Some(&issue.description),
                ),
            ),
            Ok(None) => {}
            Err(error) => log::warn!(
                "embeddings: resolving the project of issue {} failed: {error}",
                issue.id
            ),
        }
    }

    /// Where embedding is: the selection, the gate, and how far each corpus
    /// is embedded in the active space. The one source the Settings page,
    /// `cairn://models/embeddings` and agents read.
    pub async fn embedding_status(&self) -> crate::embeddings::status::EmbeddingStatus {
        let selection = self.embedding_selection();
        let keeper = self.space_keeper();
        crate::embeddings::status::embedding_status(&keeper, selection.as_deref(), |selection| {
            self.embedding_unavailable_reason(selection)
        })
        .await
    }

    /// Pause or resume the history backfill (the turn sweep's backward walk
    /// and deferred retry, and the resource sweep) without touching the
    /// model or its vectors, and answer with the status as it now stands.
    /// The one control `cairn://models/embeddings` and Settings both use.
    pub async fn set_embedding_backfill_paused(
        &self,
        paused: bool,
    ) -> Result<crate::embeddings::status::EmbeddingStatus, String> {
        self.space_keeper()
            .set_backfill_paused(paused)
            .await
            .map_err(|error| format!("recording the backfill pause failed: {error}"))?;
        log::info!(
            "embeddings: history backfill {} by the operator",
            if paused { "paused" } else { "resumed" }
        );
        Ok(self.embedding_status().await)
    }

    /// Report the last activation result, without rediscovering on status reads.
    fn embedding_unavailable_reason(&self, selection: &str) -> Option<String> {
        if let Ok(revision) = cairn_config::settings::embedding_intent_revision(&self.config_dir) {
            if let Some((_, reason)) = self
                .embed_caches
                .activation_error
                .lock()
                .ok()
                .and_then(|failure| failure.clone())
                .filter(|(failed_at, _)| *failed_at == revision)
            {
                return Some(reason);
            }
        }
        if selection.split('/').next() == Some(CAIRN_GATEWAY_KEY) && self.embed_token().is_none() {
            return Some("no Cairn token on this device; sign in to Cairn, or let it reach Cairn's API to register".to_string());
        }
        None
    }

    /// The door Cairn's own consumers embed through: the selected model,
    /// behind the gate they all share.
    pub fn embedder(&self) -> Arc<dyn Embed> {
        Arc::new(FacetEmbedder::new(
            Arc::new(WorkspaceEmbedSource { orch: self.clone() }),
            self.embed_gate.clone(),
        ))
    }

    /// The gateway's catalog entry, when this device holds a Cairn token.
    /// Every install registers an anonymous one, so this is normally present.
    pub(crate) fn embed_gateway_provider(&self) -> Option<CatalogProvider> {
        self.embed_token().map(|_| cairn_gateway_provider())
    }

    fn embed_token(&self) -> Option<String> {
        resolve_embed_token(&self.account_manager, &self.anon_device_manager)
    }

    /// Embed `request` on `model` (a model id or catalog id, never empty), one
    /// vector per text in input order, at the width asked for or the model's
    /// native one. Blocking: it posts to the provider.
    pub fn embed_blocking(
        &self,
        scope: &ModelScope,
        model: &str,
        request: &EmbedRequest,
    ) -> Result<Embeddings, EmbedError> {
        self.embed_cancellable(scope, model, request, &Requirements::default(), None)
            .map(|(embeddings, _)| embeddings)
    }

    /// [`Self::embed_blocking`] held to `requirements`, which are admitted on
    /// the offer before anything is sent, ending before its next sub-batch
    /// once `cancel` is set.
    fn embed_cancellable(
        &self,
        scope: &ModelScope,
        model: &str,
        request: &EmbedRequest,
        requirements: &Requirements,
        cancel: Option<&AtomicBool>,
    ) -> Result<(Embeddings, Admitted), EmbedError> {
        if model.trim().is_empty() {
            return Err(EmbedError::InvalidRequest(
                "name the embedding model: stored vectors are keyed by it, so it is never chosen implicitly"
                    .to_string(),
            ));
        }
        let catalog = self.catalog(scope).map_err(|error| {
            EmbedError::Unsupported(format!("the model catalog is unavailable: {error}"))
        })?;
        let (offer, capabilities) = catalog.embedding_offer(Some(model), request)?;
        let admitted = admit_route(
            self,
            &offer,
            requirements,
            scope.project_id.as_deref(),
            VerbKind::Embed,
        )
        .map_err(EmbedError::Unsupported)?;
        // An inference engine answers to its own name for the model; the
        // vectors still carry the name the caller asked by.
        let (route, sent) = self.embed_route(scope, &offer, &admitted)?;
        let mut embeddings = embed(
            self.models_runtime.complete.as_ref(),
            EmbedCall {
                route: &route,
                model: &sent,
                capabilities: &capabilities,
                request,
                timeout: EMBED_TIMEOUT,
                cancel,
            },
        )?;
        embeddings.model = offer.model.clone();
        Ok((embeddings, admitted))
    }

    /// Embed a search query on `model` once, within `within`, on the route
    /// [`EmbedCaches`] holds for it: no catalog, admission or route resolved
    /// per call, and no wait for an inference deployment to load. One that is
    /// not ready declines; nothing falls back to another model. Blocking.
    fn embed_query_once(
        &self,
        model: &str,
        request: &EmbedRequest,
        within: Duration,
        cancel: &AtomicBool,
    ) -> Result<Embeddings, Once> {
        let generation = self.embed_space.generation();
        self.embed_caches.query_route.call(
            &format!("{generation}:{model}"),
            || self.resolve_query_route(model, request),
            |route| {
                cairn_models::embed::embed_once(
                    self.models_runtime.complete.as_ref(),
                    EmbedCall {
                        route: &route.route,
                        model: &route.sent,
                        capabilities: &route.capabilities,
                        request,
                        timeout: within,
                        cancel: Some(cancel),
                    },
                )
                .map(|mut embeddings| {
                    embeddings.model = route.label.clone();
                    embeddings
                })
                .map_err(Once::Failed)
            },
            route_lost,
        )
    }

    /// Where a query on `model` goes now, admitted as any embedding is.
    fn resolve_query_route(&self, model: &str, request: &EmbedRequest) -> Result<QueryRoute, Once> {
        let scope = ModelScope::default();
        let unsupported = |why: String| Once::Failed(EmbedError::Unsupported(why));
        let catalog = self
            .catalog(&scope)
            .map_err(|error| unsupported(format!("the model catalog is unavailable: {error}")))?;
        let (offer, capabilities) = catalog
            .embedding_offer(Some(model), request)
            .map_err(Once::Failed)?;
        let admitted = admit_route(
            self,
            &offer,
            &Requirements::default(),
            None,
            VerbKind::Embed,
        )
        .map_err(unsupported)?;
        let (route, sent) = if offer.provider == crate::backends::inference::INFERENCE_BACKEND_KEY {
            crate::backends::inference::embed_route_now(self, &offer.model)
                .map_err(unsupported)?
                .ok_or_else(|| Once::NotReady(format!("{} is not loaded", offer.model)))?
        } else {
            (
                self.provider_embed_route(&scope, &offer, &admitted)
                    .map_err(Once::Failed)?,
                offer.model.clone(),
            )
        };
        Ok(QueryRoute {
            route,
            sent,
            label: offer.model,
            capabilities,
        })
    }

    /// [`Self::embed_blocking`], off the async runtime. Dropping the future
    /// releases the caller at once; the blocking worker then sends no further
    /// sub-batch, so it ends within the one request in flight
    /// ([`EMBED_TIMEOUT`]).
    pub async fn embed(
        &self,
        scope: ModelScope,
        model: String,
        request: EmbedRequest,
    ) -> Result<Embeddings, EmbedError> {
        self.embed_requiring(scope, model, request, Requirements::default())
            .await
            .map(|(embeddings, _)| embeddings)
    }

    /// [`Self::embed`] held to `requirements`, with how a zero-retention
    /// requirement was met when one applied.
    async fn embed_requiring(
        &self,
        scope: ModelScope,
        model: String,
        request: EmbedRequest,
        requirements: Requirements,
    ) -> Result<(Embeddings, Option<ZeroDataRetention>), EmbedError> {
        let orch = self.clone();
        let cancel = Arc::new(AtomicBool::new(false));
        let _cancel_on_drop = CancelOnDrop(cancel.clone());
        // Someone is waiting on a direct embed, so the workspace's background
        // embedding holds back until it settles, whichever model it names.
        let slot = self
            .embed_gate
            .admit(crate::embeddings::Lane::Interactive)
            .await;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            orch.embed_cancellable(&scope, &model, &request, &requirements, Some(&cancel))
                .map(|(embeddings, admitted)| {
                    let retention = admitted
                        .zero_data_retention()
                        .map(|admitted| admitted.report.clone());
                    (embeddings, retention)
                })
        })
        .await
        .map_err(|error| {
            EmbedError::Completion(CompletionError::Upstream(format!(
                "the embedding task failed: {error}"
            )))
        })?
    }

    /// Embed `request`'s texts with the model it names, and only that model:
    /// the door behind `run cairn://models/embed`. A model that serves no
    /// embeddings is refused naming the offers that do; a width the offer
    /// cannot return is refused by the facet's own selector, naming the widths
    /// it can. Usage is returned, not recorded, as it is for every embedding
    /// consumer.
    pub async fn embed_named(
        &self,
        project_id: Option<&str>,
        request: EmbedDoorRequest,
    ) -> Result<EmbedOutcome, String> {
        let started = Instant::now();
        let scope = ModelScope {
            project_id: project_id.map(str::to_string),
        };
        let catalog = self
            .catalog(&scope)
            .map_err(|error| format!("the model catalog is unavailable: {error}"))?;
        let Some(model) = request
            .model
            .as_deref()
            .map(str::trim)
            .filter(|model| !model.is_empty())
        else {
            let lead = "Name the model to embed with (a catalog id, or provider/model): this door never chooses one, because vectors are only comparable within one model";
            let offers = embed_offers_named(&catalog);
            return Err(if offers.is_empty() {
                let nothing = NoOffer {
                    verb: VerbKind::Embed,
                    requested: None,
                    detail: None,
                    ambiguous: false,
                };
                format!("{lead}. {nothing}")
            } else {
                format!("{lead}; offers that serve embed: {offers}.")
            });
        };
        let width = match request.width {
            None => Width::Native,
            Some(0) => {
                return Err(
                    "`width` must be at least 1; omit it for the model's native width.".to_string(),
                )
            }
            Some(width) => Width::Exactly(width),
        };
        // The serves gate first, at the native width every embedding offer
        // admits, so a model that does not embed at all is told apart from one
        // that cannot return the width asked for.
        let any_width = EmbedRequest {
            texts: Vec::new(),
            purpose: Purpose::Document,
            width: Width::Native,
        };
        if let Err(error) = catalog.embedding_offer(Some(model), &any_width) {
            return Err(match error {
                EmbedError::NoOffer(mut refusal) => {
                    let offers = embed_offers_named(&catalog);
                    if !offers.is_empty() && !refusal.ambiguous {
                        let suffix = format!("offers that serve embed: {offers}");
                        refusal.detail = Some(match refusal.detail.take() {
                            Some(detail) => format!("{detail}; {suffix}"),
                            None => suffix,
                        });
                    }
                    refusal.to_string()
                }
                other => other.to_string(),
            });
        }
        let (embeddings, zero_data_retention) = self
            .embed_requiring(
                scope,
                model.to_string(),
                EmbedRequest {
                    texts: request.input,
                    purpose: match request.purpose {
                        EmbedPurpose::Document => Purpose::Document,
                        EmbedPurpose::Query => Purpose::Query,
                    },
                    width,
                },
                request.requirements,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (cost, cost_source) = self.call_cost(
            project_id,
            &embeddings.provider,
            &embeddings.model,
            &embeddings.usage,
        );
        Ok(EmbedOutcome {
            usage: EmbedUsage {
                input_tokens: embeddings
                    .usage
                    .quantity(Charge::Input, BillingUnit::Tokens),
            },
            cost,
            cost_source,
            vectors: embeddings.vectors,
            model: embeddings.model,
            dims: embeddings.dims,
            provider: embeddings.provider,
            latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            zero_data_retention,
        })
    }

    /// Where `offer` is embedded, with this workspace's credentials for it,
    /// and the model id it is sent there: the offer's own, except on Cairn's
    /// inference deployments, whose engines answer to their served names.
    ///
    /// `admitted` is the call's admission ([`admit_route`]), which a route that
    /// carries a retention routing preference (OpenRouter's) sends.
    pub(crate) fn embed_route(
        &self,
        scope: &ModelScope,
        offer: &SelectedOffer,
        admitted: &Admitted,
    ) -> Result<(EmbedRoute, String), EmbedError> {
        let provider = offer.provider.as_str();
        if provider == crate::backends::inference::INFERENCE_BACKEND_KEY {
            return crate::backends::inference::embed_route(self, &offer.model)
                .map_err(EmbedError::Unsupported);
        }
        let route = self.provider_embed_route(scope, offer, admitted)?;
        Ok((route, offer.model.clone()))
    }

    fn provider_embed_route(
        &self,
        scope: &ModelScope,
        offer: &SelectedOffer,
        admitted: &Admitted,
    ) -> Result<EmbedRoute, EmbedError> {
        let provider = offer.provider.as_str();
        let unavailable = |why: String| EmbedError::Unsupported(format!("{provider} {why}"));
        if provider == CAIRN_GATEWAY_KEY {
            let token = self.embed_token().ok_or_else(|| {
                unavailable(
                    "has no Cairn token on this device; sign in to Cairn, or let it reach Cairn's API to register"
                        .to_string(),
                )
            })?;
            return Ok(gateway::route_for(&self.api_config.base_url, &token));
        }
        if provider == crate::backends::openrouter::OPENROUTER_BACKEND_KEY {
            return crate::backends::openrouter::embed_route(self, admitted).map_err(unavailable);
        }
        if provider == "ollama" {
            return self
                .ollama_embed_route(scope, &offer.model)
                .map_err(unavailable);
        }
        if let Some(account_id) = catalog::custom_account_id(provider) {
            let config =
                CustomProviderConfig::resolve(self, account_id, scope.project_id.as_deref())
                    .map_err(unavailable)?;
            return Ok(openai::route_for(
                &config.backend_key(),
                &config.display_name,
                &config.base_url,
                None,
                &config.headers,
            ));
        }
        Err(unavailable(
            "has no embedding route in this build".to_string(),
        ))
    }

    /// The OpenAI-compatible route on the Ollama host that serves `model`:
    /// the first of its serving hosts, else the first configured host.
    fn ollama_embed_route(&self, scope: &ModelScope, model: &str) -> Result<EmbedRoute, String> {
        let serving: Vec<String> = self
            .model_catalog
            .read()
            .ok()
            .and_then(|catalog| catalog.get("ollama").cloned())
            .and_then(|catalog| {
                catalog
                    .models
                    .into_iter()
                    .find(|known| known.model == model)
            })
            .map(|known| known.serving_account_ids)
            .unwrap_or_default();
        let store = self
            .get_credential_store()
            .ok_or_else(|| "has no identity store".to_string())?;
        let hosts: Vec<(String, String)> = store
            .accounts_for_provider(ApiProvider::Ollama, scope.project_id.as_deref())
            .into_iter()
            .filter_map(|account| match &account.auth {
                ProviderAuth::BaseUrl { url } => Some((account.id.clone(), url.clone())),
                _ => None,
            })
            .collect();
        let url = serving
            .iter()
            .find_map(|id| hosts.iter().find(|(host, _)| host == id))
            .or_else(|| hosts.first())
            .map(|(_, url)| url.clone())
            .ok_or_else(|| "has no host configured".to_string())?;
        Ok(openai::route_for(
            "ollama",
            "Ollama",
            &format!("{}/v1", url.trim_end_matches('/')),
            None,
            &[],
        ))
    }
}

/// The scripted hub these tests embed on, shared with the run handler's tests
/// of the embed door and the read page's.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    #[cfg(test)]
    use std::time::Duration;

    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionError, CompletionReply,
    };
    use serde_json::{json, Value};

    use crate::credentials::{
        CustomEmbeddingModel, CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth,
    };
    use crate::orchestrator::Orchestrator;

    /// A query route held by the embed source is resolved once and reused;
    /// a refused connection drops it and resolves again once, so the call
    /// reaches the endpoint the deployment moved to; and a new selection is
    /// a new route.
    #[test]
    fn a_query_route_is_resolved_again_when_its_endpoint_is_gone() {
        use super::{route_lost, EmbedError, Once, Resolved};
        let routes: Resolved<String> = Resolved::new(std::time::Duration::from_secs(300));
        let endpoint = Mutex::new("sp1".to_string());
        let resolved = Mutex::new(0);
        let resolve = || -> Result<String, Once> {
            *resolved.lock().unwrap() += 1;
            Ok(endpoint.lock().unwrap().clone())
        };
        let live = Mutex::new("sp1".to_string());
        let send = |route: &String| -> Result<String, Once> {
            if *route == *live.lock().unwrap() {
                Ok(route.clone())
            } else {
                Err(Once::Failed(EmbedError::Completion(
                    CompletionError::Unreachable(format!("{route} refused the connection")),
                )))
            }
        };
        let call = |selection: &str| routes.call(selection, resolve, send, route_lost).unwrap();

        assert_eq!(call("m"), "sp1");
        assert_eq!(call("m"), "sp1");
        assert_eq!(*resolved.lock().unwrap(), 1, "the route is reused");

        // The deployment fails over to its standby.
        *endpoint.lock().unwrap() = "fedora".to_string();
        *live.lock().unwrap() = "fedora".to_string();
        assert_eq!(call("m"), "fedora");
        assert_eq!(*resolved.lock().unwrap(), 2, "resolved again once");
        assert_eq!(call("m"), "fedora");
        assert_eq!(*resolved.lock().unwrap(), 2);

        assert_eq!(call("other"), "fedora");
        assert_eq!(
            *resolved.lock().unwrap(),
            3,
            "a new selection resolves its own"
        );

        // A route that fails just after being resolved is not resolved twice.
        *live.lock().unwrap() = "nowhere".to_string();
        let fresh: Resolved<String> = Resolved::new(std::time::Duration::from_secs(300));
        assert!(fresh.call("m", resolve, send, route_lost).is_err());
        assert_eq!(*resolved.lock().unwrap(), 4);
    }

    #[cfg(test)]
    type HeldReply = (
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );

    /// An embeddings server that answers from a script and records requests.
    #[derive(Default)]
    pub struct Scripted {
        replies: Mutex<VecDeque<Value>>,
        pub(super) requests: Mutex<Vec<(&'static str, Value)>>,
        #[cfg(test)]
        next_reply: Mutex<Option<HeldReply>>,
    }

    impl Scripted {
        /// A server that answers each request with the next of `replies`.
        pub fn answering(replies: Vec<Value>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                ..Self::default()
            }
        }

        #[cfg(test)]
        pub(super) fn hold_next_reply(
            &self,
        ) -> (
            tokio::sync::oneshot::Receiver<()>,
            std::sync::mpsc::Sender<()>,
        ) {
            let (release, held) = std::sync::mpsc::channel();
            let (started, observed) = tokio::sync::oneshot::channel();
            *self.next_reply.lock().unwrap() = Some((started, held));
            (observed, release)
        }

        /// Every request body, in order.
        pub fn bodies(&self) -> Vec<Value> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(_, body)| body.clone())
                .collect()
        }

        /// How many texts each request carried, in order.
        pub fn batch_sizes(&self) -> Vec<usize> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(_, body)| body["input"].as_array().map_or(0, Vec::len))
                .collect()
        }
    }

    /// An OpenAI-wire reply of `count` four-wide vectors, each starting with
    /// its in-batch index so order can be read back.
    pub fn hub_reply(count: usize) -> Value {
        let data: Vec<Value> = (0..count)
            .map(|index| json!({"index": index, "embedding": [index as f32, 0.5, 0.5, 0.5]}))
            .collect();
        json!({"model": "qwen3-embedding-4b", "data": data, "usage": {"prompt_tokens": count}})
    }

    impl Complete for Scripted {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            self.requests
                .lock()
                .unwrap()
                .push((call.wire.family(), call.body));
            #[cfg(test)]
            {
                let held = self.next_reply.lock().unwrap().take();
                if let Some((started, held)) = held {
                    let _ = started.send(());
                    let _ = held.recv_timeout(Duration::from_secs(10));
                }
            }
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("a request the script did not expect");
            if call.wire.family() == "gateway-embed" {
                Ok(CompletionReply::GatewayEmbed(
                    serde_json::from_value(reply).unwrap(),
                ))
            } else {
                Ok(CompletionReply::Embeddings(
                    serde_json::from_value(reply).unwrap(),
                ))
            }
        }
    }

    /// A workspace whose one provider is a chat hub declaring one embedding
    /// model, answering from `replies`.
    pub async fn workspace_with_hub(replies: Vec<Value>) -> (Orchestrator, Arc<Scripted>, String) {
        workspace_with_hub_of(4, replies).await
    }

    /// [`workspace_with_hub`] whose embedding model is `dims` wide.
    pub async fn workspace_with_hub_of(
        dims: u32,
        replies: Vec<Value>,
    ) -> (Orchestrator, Arc<Scripted>, String) {
        let mut orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let scripted = Arc::new(Scripted::answering(replies));
        orch.models_runtime = crate::orchestrator::models::ModelRuntime {
            complete: scripted.clone(),
            ..orch.models_runtime.clone()
        };
        let auth = ProviderAuth::custom_endpoint(
            "http://hub.invalid/v1",
            CustomProtocol::OpenAiChatCompletions,
            Some("sk-hub"),
            &[],
            CustomModelPolicy::Explicit {
                ids: vec!["big".into()],
            },
            CustomSampling::default(),
            1,
        )
        .unwrap()
        .with_embedding_models(vec![CustomEmbeddingModel {
            id: "qwen/qwen3-embedding-4b".into(),
            dims,
            widths: Default::default(),
        }])
        .unwrap();
        let account = orch.add_custom_provider("Hub".into(), auth, None).unwrap();
        let key = cairn_models::types::catalog::custom_key(&account.id);
        orch.refresh_provider_model_catalog_blocking(&key);
        (orch, scripted, key)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::testing::*;
    use std::sync::Arc;

    use cairn_models::interface::embed::{EmbedError, EmbedRequest, EmbedRoute, Purpose, Width};
    use cairn_models::interface::{ModelScope, Models, SelectedOffer};
    use cairn_models::types::catalog::{ServedVerb, Verb, VerbKind, Wire};
    use cairn_models::types::embedding::{EmbeddingCapabilities, CAIRN_GATEWAY_KEY};
    use serde_json::json;

    use crate::credentials::{ApiProvider, ProviderAuth};

    fn offer(provider: &str, model: &str) -> SelectedOffer {
        SelectedOffer {
            provider: provider.into(),
            model: model.into(),
            served: ServedVerb {
                verb: Verb::Embed(EmbeddingCapabilities::cairn_gateway()),
                wire: Wire::OpenAiEmbeddings,
            },
        }
    }

    fn header_names(route: &EmbedRoute) -> Vec<String> {
        let EmbedRoute::OpenAi(endpoint) = route else {
            panic!("an OpenAI route")
        };
        endpoint
            .headers
            .iter()
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn url(route: &EmbedRoute) -> &str {
        match route {
            EmbedRoute::OpenAi(endpoint) => &endpoint.url,
            EmbedRoute::Gateway(endpoint) => &endpoint.url,
        }
    }

    fn request(purpose: Purpose) -> EmbedRequest {
        EmbedRequest {
            texts: vec!["what is cairn".into()],
            purpose,
            width: Width::Native,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_declared_hub_model_embeds_through_the_runtime_keyed_by_the_offer() {
        let (orch, server, key) = workspace_with_hub(vec![json!({
            "model": "qwen3-embedding-4b",
            "data": [{"index": 0, "embedding": [0.1, 0.2, 0.3, 0.4]}],
            "usage": {"prompt_tokens": 7}
        })])
        .await;
        let result = orch
            .embed(
                ModelScope::default(),
                "qwen/qwen3-embedding-4b".into(),
                request(Purpose::Query),
            )
            .await
            .unwrap();
        assert_eq!(result.provider, key);
        assert_eq!(result.model, "qwen/qwen3-embedding-4b");
        assert_eq!(result.dims, 4);
        let requests = server.requests.lock().unwrap().clone();
        assert_eq!(requests[0].0, "embeddings");
        // Qwen3's query instruction, from the family table.
        assert!(requests[0].1["input"][0]
            .as_str()
            .unwrap()
            .starts_with("Instruct: "));

        // The chat model is not offered for embed, nor the embedding model
        // for chat.
        let catalog = orch.catalog(&ModelScope::default()).unwrap();
        let embedders: Vec<_> = catalog
            .offers_serving(VerbKind::Embed)
            .into_iter()
            .map(|offer| offer.model)
            .collect();
        assert_eq!(embedders, ["qwen/qwen3-embedding-4b"]);
        let hub_chat: Vec<_> = catalog
            .offers_serving(VerbKind::Complete)
            .into_iter()
            .filter(|offer| offer.provider == key)
            .map(|offer| offer.model)
            .collect();
        assert_eq!(hub_chat, ["big"]);

        let (route, sent) = orch
            .embed_route(
                &ModelScope::default(),
                &offer(&key, "qwen/qwen3-embedding-4b"),
                &unrequired(),
            )
            .unwrap();
        assert_eq!(url(&route), "http://hub.invalid/v1/embeddings");
        assert_eq!(
            sent, "qwen/qwen3-embedding-4b",
            "a hub is sent the offer's id"
        );
        assert!(header_names(&route).contains(&"authorization".to_string()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_never_chooses_a_model_implicitly() {
        let (orch, server, _) = workspace_with_hub(vec![]).await;
        let error = orch
            .embed_blocking(&ModelScope::default(), "  ", &request(Purpose::Document))
            .unwrap_err();
        assert!(matches!(error, EmbedError::InvalidRequest(_)), "{error:?}");
        let error = orch
            .embed_blocking(&ModelScope::default(), "big", &request(Purpose::Document))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("No embedding-capable model serves 'big'"),
            "{error}"
        );
        assert!(server.requests.lock().unwrap().is_empty());
    }

    fn door(model: Option<&str>, texts: usize, width: Option<u32>) -> super::EmbedDoorRequest {
        super::EmbedDoorRequest {
            model: model.map(str::to_string),
            input: (0..texts).map(|index| format!("text {index}")).collect(),
            purpose: super::EmbedPurpose::Document,
            width,
            save: true,
            requirements: Default::default(),
        }
    }

    /// The gate's proof for a route asked for directly, under no requirement.
    fn unrequired() -> crate::backends::Admitted {
        crate::backends::Admitted::for_test(None)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_zero_retention_embedding_on_openrouter_carries_zdr_and_a_hosted_hub_is_refused() {
        use crate::backends::retention::fixtures::{install_openrouter, zdr_list};
        use cairn_models::interface::retention::{CostSource, Requirements, ZdrBasis};
        use cairn_models::types::catalog::{ModelPricing, Price, ProviderModelCatalog};
        use cairn_models::types::usage::{Charge, Meter};

        let (mut orch, server, _) = workspace_with_hub(vec![hub_reply(2)]).await;
        install_openrouter(&orch);
        let mut model = super::cairn_gateway_provider()
            .models
            .unwrap()
            .models
            .remove(0);
        model.id = "openai/text-embedding-3-small".into();
        model.model = model.id.clone();
        model.serves = Some(vec![ServedVerb {
            verb: Verb::Embed(EmbeddingCapabilities {
                native_dims: Some(4),
                ..EmbeddingCapabilities::cairn_gateway()
            }),
            wire: Wire::OpenAiEmbeddings,
        }]);
        model.pricing = Some(ModelPricing {
            prices: vec![Price {
                meter: Meter::tokens(Charge::Input),
                usd: "0.00000002".into(),
            }],
            ..ModelPricing::default()
        });
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: "openrouter".into(),
            models: vec![model],
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
        zdr_list(
            &mut orch,
            &[("openai/text-embedding-3-small", "OpenAI", "openai", false)],
        );

        let mut request = door(Some("openrouter/openai/text-embedding-3-small"), 2, None);
        request.requirements = Requirements::zero_data_retention();
        let outcome = orch.embed_named(None, request).await.unwrap();
        assert_eq!(server.bodies()[0]["provider"], json!({"zdr": true}));
        assert_eq!(
            outcome
                .zero_data_retention
                .map(|report| report.satisfied_by),
            Some(ZdrBasis::OpenRouterZdrRouting)
        );
        // The reply reported two tokens and no cost: priced at the list rate.
        assert_eq!(outcome.cost_source, Some(CostSource::Catalog));
        assert!((outcome.cost.unwrap() - 2.0 * 2e-8).abs() < 1e-15);

        let mut request = door(Some(HUB_MODEL), 2, None);
        request.requirements = Requirements::zero_data_retention();
        let refused = orch.embed_named(None, request).await.unwrap_err();
        assert!(refused.contains("hub.invalid, a public host"), "{refused}");
        assert!(
            refused.contains(
                "Offers that can serve it with zero retention: openrouter/openai/text-embedding-3-small"
            ),
            "{refused}"
        );
        assert_eq!(server.bodies().len(), 1, "the refusal sent nothing");
    }

    const HUB_MODEL: &str = "qwen/qwen3-embedding-4b";

    /// The door embeds on exactly the model named, reports the facet's
    /// `(model, dims)`, and leaves an over-limit batch to the facet, which
    /// splits it within the offer's declared limit and keeps input order.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_embeds_with_the_named_model_and_the_facet_splits_the_batch() {
        let (orch, server, key) = workspace_with_hub(vec![hub_reply(32), hub_reply(8)]).await;
        let outcome = orch
            .embed_named(None, door(Some(HUB_MODEL), 40, None))
            .await
            .unwrap();
        assert_eq!(
            (
                outcome.provider.as_str(),
                outcome.model.as_str(),
                outcome.dims
            ),
            (key.as_str(), HUB_MODEL, 4)
        );
        assert_eq!(server.batch_sizes(), [32, 8], "the hub's declared limit");
        assert_eq!(outcome.vectors.len(), 40);
        assert_eq!(outcome.vectors[31][0], 31.0);
        assert_eq!(
            outcome.vectors[33][0], 1.0,
            "the second batch follows the first"
        );
        assert_eq!(outcome.usage.input_tokens, Some(40));
        assert_eq!(outcome.cost, None, "the hub reports no cost");

        // The provider-qualified form names the same offer.
        let (orch, _, key) = workspace_with_hub(vec![hub_reply(1)]).await;
        let outcome = orch
            .embed_named(None, door(Some(&format!("{key}/{HUB_MODEL}")), 1, None))
            .await
            .unwrap();
        assert_eq!(outcome.model, HUB_MODEL);
    }

    /// Every refusal comes before any request and names what would work.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_refuses_naming_the_fix_and_asks_nothing() {
        let (orch, server, key) = workspace_with_hub(vec![]).await;
        let serving = format!("offers that serve embed: {key}/{HUB_MODEL}");

        for unnamed in [None, Some("  ")] {
            let refusal = orch
                .embed_named(None, door(unnamed, 1, None))
                .await
                .unwrap_err();
            assert!(
                refusal.starts_with("Name the model to embed with"),
                "{refusal}"
            );
            assert!(refusal.contains(&serving), "{refusal}");
        }

        // A chat model on the same hub serves no embeddings.
        let refusal = orch
            .embed_named(None, door(Some("big"), 1, None))
            .await
            .unwrap_err();
        assert!(
            refusal.starts_with("No embedding-capable model serves 'big'"),
            "{refusal}"
        );
        assert!(refusal.contains(&serving), "{refusal}");

        let refusal = orch
            .embed_named(None, door(Some("nowhere/model"), 1, None))
            .await
            .unwrap_err();
        assert!(
            refusal.contains("no installed provider offers"),
            "{refusal}"
        );
        assert!(refusal.contains(&serving), "{refusal}");

        // A width the offer cannot return names the one it can.
        let refusal = orch
            .embed_named(None, door(Some(HUB_MODEL), 1, Some(2)))
            .await
            .unwrap_err();
        assert!(refusal.contains("only its native 4, not 2"), "{refusal}");
        let refusal = orch
            .embed_named(None, door(Some(HUB_MODEL), 1, Some(0)))
            .await
            .unwrap_err();
        assert!(refusal.contains("`width` must be at least 1"), "{refusal}");

        let refusal = orch
            .embed_named(None, door(Some(HUB_MODEL), 0, None))
            .await
            .unwrap_err();
        assert!(refusal.contains("there are no texts to embed"), "{refusal}");
        assert!(server.batch_sizes().is_empty(), "nothing was asked");

        let bare = crate::orchestrator::models::testing::bare_orchestrator().await;
        let refusal = bare
            .embed_named(None, door(None, 1, None))
            .await
            .unwrap_err();
        assert!(
            refusal.contains("No embedding-capable model is configured"),
            "{refusal}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_provider_resolves_its_own_route() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let scope = ModelScope::default();

        // No device token in a bare workspace: no gateway offer, and a
        // gateway route says why.
        let catalog = orch.catalog(&scope).unwrap();
        assert!(!catalog
            .providers
            .iter()
            .any(|provider| provider.descriptor.key == CAIRN_GATEWAY_KEY));
        let refusal = orch
            .embed_route(
                &scope,
                &offer(CAIRN_GATEWAY_KEY, "cohere-embed-v4"),
                &unrequired(),
            )
            .unwrap_err();
        assert!(refusal.to_string().contains("no Cairn token"), "{refusal}");

        orch.add_account(
            ApiProvider::OpenRouter,
            "OpenRouter".into(),
            ProviderAuth::ApiKey {
                value: "sk-or-test".into(),
            },
            None,
        )
        .unwrap();
        let (route, sent) = orch
            .embed_route(
                &scope,
                &offer("openrouter", "openai/text-embedding-3-small"),
                &unrequired(),
            )
            .unwrap();
        assert_eq!(url(&route), "https://openrouter.ai/api/v1/embeddings");
        assert_eq!(sent, "openai/text-embedding-3-small");
        let names = header_names(&route);
        assert!(names.contains(&"authorization".to_string()), "{names:?}");
        assert!(names.contains(&"http-referer".to_string()), "{names:?}");

        orch.add_account(
            ApiProvider::Ollama,
            "Studio".into(),
            ProviderAuth::base_url("http://studio.invalid:11434").unwrap(),
            None,
        )
        .unwrap();
        let (route, sent) = orch
            .embed_route(
                &scope,
                &offer("ollama", "nomic-embed-text:latest"),
                &unrequired(),
            )
            .unwrap();
        assert_eq!(url(&route), "http://studio.invalid:11434/v1/embeddings");
        assert_eq!(sent, "nomic-embed-text:latest");
        assert!(header_names(&route).is_empty());

        assert!(orch
            .embed_route(&scope, &offer("claude", "opus"), &unrequired())
            .unwrap_err()
            .to_string()
            .contains("no embedding route"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn without_a_device_token_embedding_is_off_not_failing() {
        use crate::embeddings::{Corpus, EmbedFailure, Lane};
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let embedder = orch.embedder();
        assert!(!embedder.ready());
        assert_eq!(
            embedder
                .embed(
                    Lane::Interactive,
                    Corpus::Resources,
                    Purpose::Document,
                    vec!["x".into()]
                )
                .await,
            Err(EmbedFailure::Unconfigured)
        );
        let health = embedder.health();
        assert!(!health.configured);
        assert_eq!(health.unavailable_since, None);
        assert_eq!(embedder.active(Corpus::Resources), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_selection_is_the_setting_and_choosing_one_is_consent() {
        use crate::models::UpdateSettings;
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        assert_eq!(orch.embedding_selection(), None);
        assert!(!orch.history_consented(), "no account, no choice");

        orch.store_settings_unchecked_for_test(UpdateSettings {
            embedding_model: Some(Some(" \t ".into())),
            ..Default::default()
        });
        assert_eq!(orch.embedding_selection(), None);
        assert!(!orch.embedder().ready());

        orch.store_settings_unchecked_for_test(UpdateSettings {
            embedding_model: Some(Some(" ollama/nomic-embed-text ".into())),
            ..Default::default()
        });
        assert_eq!(
            orch.embedding_selection(),
            Some("ollama/nomic-embed-text".into())
        );
        assert!(orch.history_consented());

        orch.update_settings(UpdateSettings {
            embedding_model: Some(None),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(orch.embedding_selection(), None);
        assert!(!orch.history_consented());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_width_probe_does_not_replace_the_recorded_space() {
        use crate::embeddings::space::recorded_space;
        use crate::models::UpdateSettings;
        use cairn_core_base::storage::RowExt;
        let (orch, server, key) = workspace_with_hub_of(8, vec![hub_reply(1)]).await;
        orch.db.local.execute(
            "UPDATE embedding_state
             SET provider = 'prior', model = 'm', turn_dims = 4, resource_dims = 4, turn_walk_head = 99
             WHERE id = 1",
            (),
        ).await.unwrap();
        orch.db.local
            .execute_script(
                "INSERT INTO vibe_axes(model, dims, axes, counts, created_at)
                   VALUES ('axis:v1:5:prior:m:4', 4, '[1,0,0,0]', '[3,3]', 1);
                 INSERT INTO runs(id, created_at, updated_at) VALUES ('color-run', 1, 1);
                 INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                   VALUES ('colored-event', 'color-run', 1, 1, 'assistant', '{}', 1);
                 INSERT INTO event_vibes(event_id, css_color, phase, friction, model, created_at, revision)
                   VALUES ('colored-event', '#123456', 0.25, 0.5, 'm', 1, 7);",
            )
            .await
            .unwrap();
        let retained = || async {
            orch.db
                .local
                .query_one(
                    "SELECT axes, counts, css_color, revision, turn_walk_head
                       FROM vibe_axes, event_vibes, embedding_state
                      WHERE vibe_axes.model = 'axis:v1:5:prior:m:4'
                        AND event_id = 'colored-event' AND embedding_state.id = 1",
                    (),
                    |row| {
                        Ok((
                            row.text(0)?,
                            row.text(1)?,
                            row.text(2)?,
                            row.i64(3)?,
                            row.i64(4)?,
                        ))
                    },
                )
                .await
                .unwrap()
        };
        let history = retained().await;
        assert_eq!(
            history,
            ("[1,0,0,0]".into(), "[3,3]".into(), "#123456".into(), 7, 99)
        );
        assert!(orch.embedding_selection().is_none());
        orch.space_keeper()
            .reconcile(super::Trigger::Startup)
            .await
            .unwrap();
        assert_eq!(retained().await, history);

        let prior = recorded_space(&orch.db.local).await.unwrap();
        orch.store_settings_unchecked_for_test(UpdateSettings {
            embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
            ..Default::default()
        });
        assert!(orch
            .activate_requested_embedding(super::Trigger::SettingsChange)
            .await
            .is_err());
        assert_eq!(orch.embedder().space(), None);
        assert_eq!(recorded_space(&orch.db.local).await.unwrap(), prior);
        assert_eq!(server.bodies().len(), 1);
        assert!(matches!(
            orch.embedding_status().await.state,
            crate::embeddings::status::EmbeddingState::Unavailable { .. }
        ));
        for _ in 0..2 {
            orch.space_keeper()
                .reconcile(super::Trigger::Sweep)
                .await
                .unwrap();
        }
        assert_eq!(
            server.bodies().len(),
            1,
            "sweeps do not re-probe a failed choice"
        );
        assert_eq!(retained().await, history);

        orch.update_settings(UpdateSettings {
            embedding_model: Some(None),
            ..Default::default()
        })
        .unwrap();
        assert!(orch.embedding_selection().is_none());
        orch.space_keeper()
            .reconcile(super::Trigger::Sweep)
            .await
            .unwrap();
        assert_eq!(retained().await, history);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_verified_width_change_replaces_the_space_for_the_same_offer() {
        use crate::embeddings::space::recorded_space;
        use crate::models::UpdateSettings;

        let (orch, server, key) = workspace_with_hub(vec![hub_reply(1)]).await;
        let db = &orch.db.local;
        db.execute(
            "UPDATE embedding_state
             SET provider = ?1, model = ?2, turn_dims = 8, resource_dims = 8, turn_walk_head = 99
             WHERE id = 1",
            (key.as_str(), HUB_MODEL),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO resource_embeddings (uri, embedding, model, dims, created_at, updated_at)
             VALUES ('cairn://p/prj/1', zeroblob(32), ?1, 8, 1, 1)",
            (HUB_MODEL,),
        )
        .await
        .unwrap();

        orch.store_settings_unchecked_for_test(UpdateSettings {
            embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
            ..Default::default()
        });
        orch.activate_requested_embedding(super::Trigger::SettingsChange)
            .await
            .unwrap();
        let active = orch.embedder().space().unwrap();
        assert_eq!(active.turn_dims, Some(4));
        assert_eq!(active.resource_dims, Some(4));
        assert_eq!(recorded_space(db).await.unwrap(), Some(active));
        assert_eq!(
            crate::embeddings::space::tests::count(
                db,
                "SELECT COUNT(*) FROM resource_embeddings WHERE dims = 8",
            )
            .await,
            0
        );
        assert_eq!(
            crate::embeddings::space::tests::count(
                db,
                "SELECT COUNT(*) FROM embedding_state WHERE turn_walk_head IS NOT NULL",
            )
            .await,
            0
        );
        assert_eq!(server.bodies().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn managed_activation_commits_once_and_a_clear_retires_old_intent_after_restart() {
        use crate::models::UpdateSettings;
        let (orch, server, key) = workspace_with_hub(vec![hub_reply(1)]).await;
        let exact = format!("{key}/{HUB_MODEL}");
        let before = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
        orch.with_embedding_settings_fence(true, || {
            orch.update_settings_under_fence(UpdateSettings {
                embedding_model: Some(None),
                ..Default::default()
            })
        })
        .await
        .unwrap();
        let builder = crate::orchestrator::OrchestratorBuilder::new(
            orch.db.clone(),
            orch.services.clone(),
            orch.config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .subscriptions(Arc::new(cairn_models::subscription::Unsubscribed));
        let config_dir = orch.config_dir.clone();
        drop(orch);
        let credentials = crate::credentials::store::load_credential_store(&config_dir)
            .expect("read persisted credentials")
            .expect("the custom provider persisted its credentials");
        let mut orch = builder.credential_store(Some(credentials)).build();
        orch.models_runtime = crate::orchestrator::models::ModelRuntime {
            complete: server.clone(),
            ..orch.models_runtime.clone()
        };
        orch.refresh_provider_model_catalog_blocking(&key);
        assert!(orch.embedding_selection().is_none());

        assert!(!orch
            .activate_managed_embedding(&exact, "stale", before, |_, _, _, _| {
                panic!("stale setup cannot touch the durable record")
            })
            .await
            .unwrap());
        assert!(server.bodies().is_empty());

        let current = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
        assert!(orch
            .activate_managed_embedding(&exact, "current", current, |root, id, offer, seen| {
                assert_eq!((id, offer, seen), ("current", exact.as_str(), current));
                root.insert("testSetupCompleted".into(), true.into());
                Ok(true)
            })
            .await
            .unwrap());
        assert_eq!(orch.embedding_selection().as_deref(), Some(exact.as_str()));
        assert_eq!(orch.embedder().space().unwrap().provider, key);
        assert!(!orch
            .activate_managed_embedding(&exact, "current", current, |_, _, _, _| {
                panic!("duplicate setup cannot touch the durable record")
            })
            .await
            .unwrap());
        assert_eq!(server.bodies().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn managed_reconcile_failure_keeps_the_prior_space_and_can_retry() {
        use crate::embeddings::space::recorded_space;
        use crate::embeddings::status::EmbeddingState;
        let (orch, _, key) = workspace_with_hub(vec![hub_reply(1), hub_reply(1)]).await;
        let db = &orch.db.local;
        db.execute_script(
            "UPDATE embedding_state SET provider = 'prior', model = 'm', turn_dims = 4,
                 resource_dims = 4, turn_walk_head = 99 WHERE id = 1;
             CREATE TRIGGER deny_embedding_switch BEFORE UPDATE OF provider ON embedding_state
             BEGIN SELECT RAISE(ABORT, 'fixture reconciliation failure'); END;",
        )
        .await
        .unwrap();
        let prior = recorded_space(db).await.unwrap();
        let exact = format!("{key}/{HUB_MODEL}");
        let revision = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
        let error = orch
            .activate_managed_embedding(&exact, "operation", revision, |root, _, _, _| {
                root.insert("testSetupCompleted".into(), true.into());
                Ok(true)
            })
            .await
            .unwrap_err();
        assert!(error.contains("fixture reconciliation failure"), "{error}");
        let status = orch.embedding_status().await;
        assert_eq!(status.selection.as_deref(), Some(exact.as_str()));
        assert_eq!(status.space, None);
        assert!(matches!(status.state, EmbeddingState::Unavailable { .. }));
        assert_eq!(recorded_space(db).await.unwrap(), prior);

        db.execute("DROP TRIGGER deny_embedding_switch", ())
            .await
            .unwrap();
        orch.activate_requested_embedding(super::Trigger::Startup)
            .await
            .unwrap();
        assert_eq!(orch.embedder().space().unwrap().provider, key);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn manual_clear_wins_while_a_managed_probe_is_in_flight() {
        use crate::embeddings::space::recorded_space;
        use crate::models::UpdateSettings;
        let (orch, server, key) = workspace_with_hub(vec![hub_reply(1)]).await;
        let (started, release) = server.hold_next_reply();
        let revision = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
        let candidate = format!("{key}/{HUB_MODEL}");
        let managed = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                orch.activate_managed_embedding(&candidate, "operation", revision, |_, _, _, _| {
                    panic!("a superseded operation must not touch settings")
                })
                .await
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();

        orch.update_settings(UpdateSettings {
            embedding_model: Some(None),
            ..Default::default()
        })
        .unwrap();
        release.send(()).unwrap();
        assert!(!managed.await.unwrap().unwrap());
        assert_eq!(recorded_space(&orch.db.local).await.unwrap(), None);
        assert_eq!(orch.embedding_selection(), None);
        assert_eq!(orch.embedder().space(), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn readiness_during_startup_coalesces_and_does_not_replay_superseded_intent() {
        use crate::embeddings::space::recorded_space;
        use crate::models::UpdateSettings;

        for supersede in [false, true] {
            let (orch, server, key) = workspace_with_hub(vec![hub_reply(0), hub_reply(1)]).await;
            orch.store_settings_unchecked_for_test(UpdateSettings {
                embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
                ..Default::default()
            });
            let (started, release) = server.hold_next_reply();
            let startup = cairn_common::task::spawn({
                let orch = orch.clone();
                async move {
                    orch.activate_requested_embedding(super::Trigger::Startup)
                        .await
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), started)
                .await
                .unwrap()
                .unwrap();

            for _ in 0..2 {
                orch.activate_embedding(super::Trigger::SettingsChange, Some(&key))
                    .await
                    .unwrap();
            }
            assert_eq!(server.bodies().len(), 1);
            if supersede {
                orch.update_settings(UpdateSettings {
                    embedding_model: Some(None),
                    ..Default::default()
                })
                .unwrap();
            }
            release.send(()).unwrap();
            startup.await.unwrap().unwrap();
            assert_eq!(server.bodies().len(), if supersede { 1 } else { 2 });
            let active = orch.embedder().space();
            assert_eq!(active.is_some(), !supersede);
            assert_eq!(recorded_space(&orch.db.local).await.unwrap(), active);
        }
    }

    /// Migration labels existing vectors; it does not select their provider.
    #[tokio::test(flavor = "multi_thread")]
    async fn migrated_gateway_vectors_stay_inaccessible_and_intact_without_selection() {
        use crate::embeddings::space::recorded_space;
        use crate::embeddings::{EmbedSpace, Reconciled, Trigger};
        use cairn_core_base::storage::{
            LocalDb, MigrationRunner, RowExt, SearchIndex, TURSO_MIGRATIONS,
        };
        use cairn_models::types::embedding::CAIRN_GATEWAY_EMBED_MODEL;

        let migration = include_str!("../../../../turso_migrations/0285_embedding_space.sql");
        assert!(migration.contains(&format!("current_pos, '{CAIRN_GATEWAY_EMBED_MODEL}'")));

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let db = LocalDb::open(root.join("orch.db")).await.unwrap();
        let head: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version() < "0285")
            .cloned()
            .collect();
        MigrationRunner::new(head).run(&db).await.unwrap();
        let wide = crate::embeddings::vector::to_bytes(&vec![0.5; 1536]);
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'prj', '/tmp/prj', 1, 1);
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s', 'job', 1, 1);
             INSERT INTO turn_embeddings (turn_id, session_id, sequence, embedding, model, dims, created_at, updated_at)
               VALUES ('t-tomb', 's', 1, x'', 'cohere-embed-v4', 0, 1, 1);",
        )
        .await
        .unwrap();
        for (table, sql) in [
            (
                "turn",
                "INSERT INTO turn_embeddings (turn_id, session_id, sequence, embedding, model, dims, created_at, updated_at)
                 VALUES ('t-vec', 's', 2, ?1, 'cohere-embed-v4', 1536, 1, 1)",
            ),
            (
                "resource",
                "INSERT INTO resource_embeddings (uri, embedding, model, dims, created_at, updated_at)
                 VALUES ('cairn://p/prj/1', ?1, 'cohere-embed-v4', 1536, 1, 1)",
            ),
            ("position", "UPDATE sessions SET current_pos = ?1 WHERE id = 's'"),
        ] {
            db.execute(sql, cairn_db::turso::params![wide.clone()])
                .await
                .unwrap_or_else(|error| panic!("seeding the {table} row: {error}"));
        }
        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();

        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search));
        let services =
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
        let mut orch = crate::orchestrator::OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .subscriptions(Arc::new(cairn_models::subscription::Unsubscribed))
        .build();
        let scripted = Arc::new(Scripted::answering(vec![json!({
            "embeddings": [vec![0.5; 1536]],
            "model": CAIRN_GATEWAY_EMBED_MODEL,
            "dims": 1536,
            "input_tokens": 2,
        })]));
        orch.models_runtime = crate::orchestrator::models::ModelRuntime {
            complete: scripted.clone(),
            ..orch.models_runtime.clone()
        };
        orch.anon_device_manager
            .store_token_for_test("header.payload.sig")
            .await;

        let gateway = EmbedSpace {
            provider: CAIRN_GATEWAY_KEY.into(),
            model: CAIRN_GATEWAY_EMBED_MODEL.into(),
            turn_dims: Some(1536),
            resource_dims: Some(1536),
        };
        assert_eq!(orch.embedder().space(), None);
        let local = orch.db.local.clone();
        assert_eq!(recorded_space(&local).await.unwrap(), Some(gateway));

        let counts = || async {
            local
                .query_one(
                    "SELECT (SELECT COUNT(*) FROM turn_embeddings),
                            (SELECT COUNT(*) FROM resource_embeddings),
                            (SELECT COUNT(*) FROM session_positions)",
                    (),
                    |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
                )
                .await
                .unwrap()
        };
        assert_eq!(counts().await, (2, 1, 1));
        let keeper = orch.space_keeper();
        for trigger in [Trigger::Startup, Trigger::Sweep] {
            assert_eq!(
                keeper.reconcile(trigger).await.unwrap(),
                Reconciled::Unresolved
            );
        }
        let mut sweep = crate::embeddings::turns::TurnSweep::new(keeper);
        for _ in 0..2 {
            sweep.step(orch.history_consented()).await;
        }
        let workspace = orch.embedder();
        assert!(matches!(
            workspace
                .embed_query(
                    super::Corpus::Turns,
                    "old history".into(),
                    std::time::Duration::from_secs(1)
                )
                .await,
            Err(crate::embeddings::EmbedFailure::Unconfigured)
        ));
        assert!(
            scripted.bodies().is_empty(),
            "workspace work made no gateway request"
        );
        assert_eq!(counts().await, (2, 1, 1), "nothing re-embeds");

        let named = format!("{CAIRN_GATEWAY_KEY}/{CAIRN_GATEWAY_EMBED_MODEL}");
        let reply = orch
            .embed_named(None, door(Some(&named), 1, None))
            .await
            .unwrap();
        assert_eq!(reply.dims, 1536);
        assert_eq!(scripted.requests.lock().unwrap()[0].0, "gateway-embed");
        assert_eq!(scripted.bodies().len(), 1);
        assert_eq!(
            orch.embedding_selection(),
            None,
            "the named door does not select a workspace model"
        );
    }
}
