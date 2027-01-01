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
use cairn_models::interface::{Catalog, CatalogProvider, ModelScope, Models, SelectedOffer};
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
use cairn_embeddings::embedder::{Corpus, EmbedSource, FacetEmbedder, Once, SelectedEmbedOffer};
use cairn_embeddings::{Embed, EmbedSpace, Trigger};

const ACTIVATION_TIMEOUT: Duration = Duration::from_secs(8);

const QUERY_PLAN_TTL: Duration = Duration::from_secs(300);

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

struct VerifiedOffer {
    active: WorkspaceOffer,
    probe_error: Option<String>,
}

// WHY: this outlives the request, and a route carries its provider's authorization headers, so the
// route is resolved for each send and never kept here.
pub(crate) struct QueryPlan {
    offer: SelectedOffer,
    admitted: Admitted,
    capabilities: EmbeddingCapabilities,
}

pub(crate) struct EmbedCaches {
    active: Mutex<Option<WorkspaceOffer>>,
    activation_error: Mutex<Option<(u64, String)>>,
    probes: Mutex<std::collections::HashMap<u64, bool>>,
    query_plan: Resolved<QueryPlan>,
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
            query_plan: Resolved::new(QUERY_PLAN_TTL),
        }
    }
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EmbedPurpose {
    #[default]
    Document,
    Query,
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EmbedDoorRequest {
    #[serde(default)]
    pub model: Option<String>,
    pub input: Vec<String>,
    #[serde(default)]
    pub purpose: EmbedPurpose,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default = "saved_by_default")]
    pub save: bool,
    #[serde(default)]
    pub requirements: Requirements,
}

fn saved_by_default() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbedUsage {
    pub input_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbedOutcome {
    pub vectors: Vec<Vec<f32>>,
    pub model: String,
    pub dims: u32,
    pub provider: String,
    pub usage: EmbedUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_source: Option<CostSource>,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_data_retention: Option<ZeroDataRetention>,
}

const ALTERNATIVES_NAMED: usize = 3;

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

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct WorkspaceEmbedSource {
    orch: Orchestrator,
}

impl EmbedSource for WorkspaceEmbedSource {
    fn space_state(&self) -> Option<&cairn_embeddings::SpaceState> {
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

#[async_trait::async_trait]
impl cairn_embeddings::resources::ResourceSource for Orchestrator {
    async fn corpus_dbs(&self) -> Vec<Arc<cairn_core_base::storage::LocalDb>> {
        self.db.all_dbs().await
    }

    fn issue_sender(&self) -> Option<cairn_embeddings::worker::EmbedSender> {
        self.embed_tx.lock().ok()?.clone()
    }

    async fn approved_tenets(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        since: Option<i64>,
    ) -> cairn_core_base::storage::DbResult<Vec<cairn_embeddings::resources::ResourceTarget>> {
        let projects = db
            .query_all("SELECT id FROM projects", (), |row| {
                cairn_core_base::storage::RowExt::text(row, 0)
            })
            .await?;
        let mut tenets = Vec::new();
        for project_id in projects {
            let views = cairn_tenets::list(
                db,
                &project_id,
                &cairn_tenets::TenetFilter {
                    statuses: vec![cairn_tenets::TenetStatus::Approved],
                    ..Default::default()
                },
            )
            .await
            .map_err(cairn_core_base::storage::DbError::Row)?;
            tenets.extend(
                views
                    .into_iter()
                    .filter(|view| since.is_none_or(|since| view.row.created_at >= since))
                    .map(|view| {
                        (
                            view.row.created_at,
                            cairn_embeddings::resources::ResourceTarget {
                                text: cairn_tenets::evidence::vectors::tenet_embed_text(&view),
                                uri: view.uri,
                            },
                        )
                    }),
            );
        }
        tenets.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.uri.cmp(&a.1.uri)));
        Ok(tenets.into_iter().map(|(_, target)| target).collect())
    }

    fn skills(&self) -> Vec<cairn_embeddings::resources::ResourceTarget> {
        cairn_config::skills::list_skills(&LibraryRoots::workspace(&self.config_dir))
            .unwrap_or_default()
            .into_iter()
            .filter_map(|skill| match skill {
                crate::config::ConfigResult::Ok(skill) if !skill.is_project_scoped() => Some(
                    cairn_embeddings::resources::skill_embed_target(&skill.id, &skill.description),
                ),
                _ => None,
            })
            .collect()
    }
}

#[doc(hidden)]
pub fn cairn_gateway_provider() -> CatalogProvider {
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
        availability: None,
        availability_by_verb: Default::default(),
        // WHY: Cohere's tokenizer has no pin; the gateway counts tokens itself.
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
        discovery: None,
        alias_resolutions: Vec::new(),
    }
}

impl Orchestrator {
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

    #[doc(hidden)]
    pub async fn activate_requested_embedding(&self, trigger: Trigger) -> Result<(), String> {
        self.activate_embedding(trigger, None).await
    }

    #[doc(hidden)]
    pub async fn activate_embedding(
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
                let recorded = cairn_embeddings::space::recorded_space(&self.db.local)
                    .await
                    .map_err(|error| error.to_string())?;
                let orch = self.clone();
                let requested = recorded
                    .as_ref()
                    .filter(|space| space.model == selection)
                    .map_or_else(
                        || selection.clone(),
                        |space| format!("{}/{}", space.provider, space.model),
                    );
                tokio::task::spawn_blocking(move || {
                    orch.verify_workspace_offer(&requested, recorded.as_ref(), trigger)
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
            let mut probe_error = None;
            let outcome = match verified {
                Ok(mut verified) => {
                    // WHY: publishing wakes the sweeps, which must already see the pause.
                    if let Some(error) = &verified.probe_error {
                        self.embed_gate.pause(&selection, error);
                    }
                    probe_error = verified.probe_error;
                    verified.active.requested = selection;
                    self.publish_workspace_offer(verified.active, trigger).await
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
            if outcome.is_ok() {
                return probe_error.map_or(Ok(()), Err);
            }
            if !retry {
                return outcome;
            }
            expected_revision = Some(revision);
        }
    }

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
        let VerifiedOffer { active, .. } = tokio::task::spawn_blocking(move || {
            orch.verify_workspace_offer(&requested, None, Trigger::SettingsChange)
        })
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
            match cairn_embeddings::vibe_recompute::load_stored_axes(keeper.db()).await {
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
        trigger: Trigger,
    ) -> Result<VerifiedOffer, String> {
        let scope = ModelScope::default();
        let catalog = self.catalog(&scope).map_err(|error| error.to_string())?;
        let request = EmbedRequest {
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
        let offered = EmbedSpace {
            provider: selected.provider.clone(),
            model: selected.model.clone(),
            turn_dims: Corpus::Turns.width().on(&capabilities),
            resource_dims: Corpus::Resources.width().on(&capabilities),
        };
        let held = recorded.filter(|held| {
            held.provider == offered.provider
                && held.model == offered.model
                && held.turn_dims.is_some()
                && held.resource_dims.is_some()
                && offered
                    .turn_dims
                    .is_none_or(|width| held.turn_dims == Some(width))
                && offered
                    .resource_dims
                    .is_none_or(|width| held.resource_dims == Some(width))
        });
        let (space, probe_error) = match held {
            Some(held) if trigger != Trigger::SettingsChange => (held.clone(), None),
            held => match (self.probe_space(&exact, request, offered), held) {
                (Ok(space), _) => (space, None),
                (Err(error), Some(held)) => (held.clone(), Some(error)),
                (Err(error), None) => return Err(error),
            },
        };
        Ok(VerifiedOffer {
            active: WorkspaceOffer {
                requested: selection.to_owned(),
                selection: exact,
                offer: SelectedEmbedOffer {
                    provider: selected.provider,
                    model: selected.model,
                    capabilities,
                },
                space,
            },
            probe_error,
        })
    }

    fn probe_space(
        &self,
        exact: &str,
        mut request: EmbedRequest,
        mut space: EmbedSpace,
    ) -> Result<EmbedSpace, String> {
        let (plan, (route, sent)) = self
            .plan_query(exact, &request)
            .and_then(|plan| {
                let route = self.query_route(&plan)?;
                Ok((plan, route))
            })
            .map_err(|why| match why {
                Once::NotReady(reason) => reason,
                Once::Failed(error) => error.to_string(),
            })?;
        let probe = |request: &EmbedRequest| {
            cairn_models::embed::embed_once(
                self.models_runtime.complete.as_ref(),
                EmbedCall {
                    route: &route,
                    model: &sent,
                    capabilities: &plan.capabilities,
                    request,
                    timeout: ACTIVATION_TIMEOUT,
                    cancel: None,
                },
            )
            .map(|reply| reply.dims)
            .map_err(|error| error.to_string())
        };
        let one_width = space.turn_dims.is_some() && space.turn_dims == space.resource_dims;
        space.turn_dims = Some(probe(&request)?);
        if one_width {
            space.resource_dims = space.turn_dims;
        } else {
            request.width = Corpus::Resources.width();
            space.resource_dims = Some(probe(&request)?);
        }
        Ok(space)
    }

    pub fn history_consented(&self) -> bool {
        self.embedding_selection().is_some()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn start_test_embed_worker(&self, embedder: Arc<dyn Embed>) {
        let (tx, rx) = cairn_embeddings::worker::EmbedSender::channel();
        *self.embed_tx.lock().unwrap() = Some(tx);
        let _worker = cairn_embeddings::spawn_embed_worker(
            rx,
            embedder,
            self.db.clone(),
            None,
            self.services.emitter.clone(),
            self.session_visibility(),
        );
    }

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
                cairn_embeddings::resources::issue_embed_text(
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

    pub async fn embedding_status(&self) -> cairn_embeddings::status::EmbeddingStatus {
        let selection = self.embedding_selection();
        let keeper = self.space_keeper();
        cairn_embeddings::status::embedding_status(&keeper, selection.as_deref(), |selection| {
            self.embedding_unavailable_reason(selection)
        })
        .await
    }

    pub async fn set_embedding_backfill_paused(
        &self,
        paused: bool,
    ) -> Result<cairn_embeddings::status::EmbeddingStatus, String> {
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

    pub fn embedder(&self) -> Arc<dyn Embed> {
        Arc::new(FacetEmbedder::new(
            Arc::new(WorkspaceEmbedSource { orch: self.clone() }),
            self.embed_gate.clone(),
        ))
    }

    pub(crate) fn embed_gateway_provider(&self) -> Option<CatalogProvider> {
        self.embed_token().map(|_| cairn_gateway_provider())
    }

    fn embed_token(&self) -> Option<String> {
        resolve_embed_token(&self.account_manager, &self.anon_device_manager)
    }

    pub fn embed_blocking(
        &self,
        scope: &ModelScope,
        model: &str,
        request: &EmbedRequest,
    ) -> Result<Embeddings, EmbedError> {
        self.embed_cancellable(scope, model, request, &Requirements::default(), None)
            .map(|(embeddings, _)| embeddings)
    }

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

    fn embed_query_once(
        &self,
        model: &str,
        request: &EmbedRequest,
        within: Duration,
        cancel: &AtomicBool,
    ) -> Result<Embeddings, Once> {
        let generation = self.embed_space.generation();
        self.embed_caches.query_plan.call(
            &format!("{generation}:{model}"),
            || self.plan_query(model, request),
            |plan| {
                let (route, sent) = self.query_route(plan)?;
                cairn_models::embed::embed_once(
                    self.models_runtime.complete.as_ref(),
                    EmbedCall {
                        route: &route,
                        model: &sent,
                        capabilities: &plan.capabilities,
                        request,
                        timeout: within,
                        cancel: Some(cancel),
                    },
                )
                .map(|mut embeddings| {
                    embeddings.model = plan.offer.model.clone();
                    embeddings
                })
                .map_err(Once::Failed)
            },
            route_lost,
        )
    }

    fn plan_query(&self, model: &str, request: &EmbedRequest) -> Result<QueryPlan, Once> {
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
        Ok(QueryPlan {
            offer,
            admitted,
            capabilities,
        })
    }

    fn query_route(&self, plan: &QueryPlan) -> Result<(EmbedRoute, String), Once> {
        let offer = &plan.offer;
        if offer.provider == crate::backends::inference::INFERENCE_BACKEND_KEY {
            return crate::backends::inference::embed_route_now(self, &offer.model)
                .map_err(|why| Once::Failed(EmbedError::Unsupported(why)))?
                .ok_or_else(|| Once::NotReady(format!("{} is not loaded", offer.model)));
        }
        let route = self
            .provider_embed_route(&ModelScope::default(), offer, &plan.admitted)
            .map_err(Once::Failed)?;
        Ok((route, offer.model.clone()))
    }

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
        let slot = self
            .embed_gate
            .admit(cairn_embeddings::Lane::Interactive)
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
                let nothing = catalog.nothing_serves(VerbKind::Embed);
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

    #[doc(hidden)]
    pub fn embed_route(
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
        let hosts = crate::backends::ollama::ollama_hosts(self, scope.project_id.as_deref())?;
        let url = serving
            .iter()
            .find_map(|id| hosts.iter().find(|host| host.account_id == *id))
            .or_else(|| hosts.first())
            .map(|host| host.url.clone())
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

#[cfg(test)]
mod query_credential_tests {
    use super::testing::{hub_reply, workspace_with_hub};
    use super::*;
    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionReply, CompletionWire,
    };
    use cairn_secret_store::{Expected, SlotValue};

    #[derive(Default)]
    struct Authorizations(Mutex<Vec<String>>);

    impl Complete for Authorizations {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let CompletionWire::Embeddings(endpoint) = call.wire else {
                panic!("a hub embeds over the OpenAI wire");
            };
            let sent = endpoint
                .headers
                .iter()
                .find(|(name, _)| name == "authorization")
                .map(|(_, value)| value.clone());
            self.0.lock().unwrap().push(sent.unwrap_or_default());
            Ok(CompletionReply::Embeddings(
                serde_json::from_value(hub_reply(1)).unwrap(),
            ))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_repeated_query_sends_the_key_its_slot_holds_now() {
        let (mut orch, _, key) = workspace_with_hub(Vec::new()).await;
        let sent = Arc::new(Authorizations::default());
        orch.models_runtime.complete = sent.clone();
        let ask = |orch: &Orchestrator| {
            orch.embed_query_once(
                &format!("{key}/qwen/qwen3-embedding-4b"),
                &EmbedRequest {
                    texts: vec!["what is cairn".into()],
                    purpose: Purpose::Query,
                    width: Width::Native,
                },
                Duration::from_secs(5),
                &AtomicBool::new(false),
            )
        };
        ask(&orch).unwrap();

        let metadata = orch.provider_metadata().unwrap().unwrap();
        let account = &metadata.accounts[0];
        let (locator, label) = crate::credentials::provider_slot(account).unwrap();
        let secrets = orch.provider_secret_backend().unwrap();
        let held = secrets.lookup(&locator).unwrap().unwrap();
        let rotated = secrets
            .put(
                account.api_provider.as_str(),
                locator.clone(),
                label,
                SlotValue::single(
                    crate::credentials::API_KEY_FIELD,
                    zeroize::Zeroizing::new("sk-hub-replaced".into()),
                ),
                held.provenance,
            )
            .unwrap();
        ask(&orch).unwrap();
        assert_eq!(
            *sent.0.lock().unwrap(),
            ["Bearer sk-hub", "Bearer sk-hub-replaced"]
        );

        assert!(secrets
            .remove_if(&locator, &Expected::from(&rotated))
            .unwrap());
        assert!(ask(&orch).is_err(), "an earlier key is not reused");
        assert_eq!(sent.0.lock().unwrap().len(), 2);
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    #[cfg(any(test, feature = "test-utils"))]
    use std::time::Duration;

    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionError, CompletionReply,
    };
    use serde_json::{json, Value};

    use crate::credentials::{
        CustomEmbeddingModel, CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth,
    };
    use crate::orchestrator::Orchestrator;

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

        *live.lock().unwrap() = "nowhere".to_string();
        let fresh: Resolved<String> = Resolved::new(std::time::Duration::from_secs(300));
        assert!(fresh.call("m", resolve, send, route_lost).is_err());
        assert_eq!(*resolved.lock().unwrap(), 4);
    }

    #[cfg(any(test, feature = "test-utils"))]
    type HeldReply = (
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );

    #[derive(Default)]
    pub struct Scripted {
        replies: Mutex<VecDeque<Result<Value, CompletionError>>>,
        pub requests: Mutex<Vec<(&'static str, Value)>>,
        #[cfg(any(test, feature = "test-utils"))]
        next_reply: Mutex<Option<HeldReply>>,
    }

    impl Scripted {
        pub fn answering(replies: Vec<Value>) -> Self {
            Self {
                replies: Mutex::new(replies.into_iter().map(Ok).collect()),
                ..Self::default()
            }
        }

        #[cfg(any(test, feature = "test-utils"))]
        pub fn then_answer(&self, reply: Value) {
            self.replies.lock().unwrap().push_back(Ok(reply));
        }

        #[cfg(any(test, feature = "test-utils"))]
        pub fn then_fail(&self, error: CompletionError) {
            self.replies.lock().unwrap().push_back(Err(error));
        }

        #[cfg(any(test, feature = "test-utils"))]
        pub fn hold_next_reply(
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

        pub fn bodies(&self) -> Vec<Value> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(_, body)| body.clone())
                .collect()
        }

        pub fn batch_sizes(&self) -> Vec<usize> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(_, body)| body["input"].as_array().map_or(0, Vec::len))
                .collect()
        }
    }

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
            #[cfg(any(test, feature = "test-utils"))]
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
                .expect("a request the script did not expect")?;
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

    pub async fn workspace_with_hub(replies: Vec<Value>) -> (Orchestrator, Arc<Scripted>, String) {
        workspace_with_hub_of(4, replies).await
    }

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
