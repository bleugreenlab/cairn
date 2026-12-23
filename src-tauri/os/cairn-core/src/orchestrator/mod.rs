use crate::fleet::CoreFleetInternal as _;
use crate::fleet::DispatchFleetExt as _;
use crate::fleet::DispatchFleetInternal as _;
use crate::fleet::DrainProjectionFleetExt as _;
use crate::fleet::PurposeFleetInternal2 as _;
use crate::fleet::ResidencyRoutesFleetInternal as _;
use cairn_common::task::spawn_onto;
pub mod account_events;
pub mod account_manager;
pub mod agents;
mod agy_profiles;
pub mod attention;
pub mod attention_delivery;
pub mod attention_push;
pub mod attention_retirement;
pub mod base_advance;
pub mod branch_recovery;
pub mod build_change;
pub mod build_services;
pub mod catch_up;
mod claude_credentials;
pub mod config_resource;
mod config_store_write;
pub mod conflict_session;
pub mod conflict_wake;
pub mod custom_providers;
pub mod decide;
pub(crate) mod decide_adapters;
mod subscription_periods;
#[cfg(any(test, feature = "test-utils"))]
pub use decide::testing as decide_fixtures;
pub use decide::DecideRequest;
pub(crate) use decide::{
    DecideOutcome, DecisionAccounting, DecisionBudget, DecisionFailure, NamedDecision,
};
pub use decide_adapters::{AdapterBinding, AdapterStaging, AdapterUse, DecideCaller};
pub mod base_branch_sync;
pub mod complete;
pub mod embed;
pub(crate) mod stranded_checkout;
#[cfg(any(test, feature = "test-utils"))]
pub mod unlanded_default;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod unlanded_default;
pub mod upstream_merge;
pub mod upstream_sync;
pub use decide::DecisionDiagnostic;
pub mod docs;
mod fleet_host;
pub use fleet_host::ResidencyPorts;
pub mod generation_cache;
pub mod identity;
pub mod image;
pub mod inference;
pub mod inference_catalog;
pub mod inference_control;
pub mod inference_generate;
pub mod inference_import;
pub(crate) mod inference_keys;
pub mod inference_metrics;
pub mod inference_models;
pub mod inference_options;
pub mod inference_overview;
pub mod inference_pins;
pub mod inference_reverify;
pub mod inference_route;
pub mod inference_run;
pub mod inference_verify;
pub mod inference_wording;
mod integrity_sweep;
pub mod landing;
pub mod lifecycle;
mod maintenance;
pub mod merge_queue;
pub mod model_defaults;
pub mod model_selection;
pub mod models;
mod models_aliases;
mod object_plane;
pub mod parent_wake;
pub(crate) mod pipe_floor;
pub mod provider_pool;
pub mod recipes;
pub mod replay_base;
pub mod served_api;
pub mod session;
pub(crate) mod settings;
mod sign_in_notices;
pub(crate) mod weight_peers;
pub use sign_in_notices::time_left as sign_in_time_left;
pub mod host_network;
pub mod runner_storage;
pub mod skills;
pub mod speak;
pub mod startup_readiness;
pub use startup_readiness::StartupReadiness;
mod store_lock;
pub(crate) mod stored_status_announcements;
mod sweep_tick;
pub(crate) use store_lock::branch_preparation_operation;
pub use store_lock::describe_preparation_wait;
use store_lock::summarize_bounded;
pub use store_lock::BatchAdmission;
#[cfg(test)]
pub(crate) use store_lock::BranchAdmissionRefusal;
pub use store_lock::BranchReservation;
pub(crate) use store_lock::BranchWritePermit;
#[cfg(test)]
use store_lock::JJ_STORE_LOCK_SAMPLE_CAPACITY;
pub use store_lock::{
    acquire_store_lock, EdgeHold, JjStoreGuard, JjStoreLockMetrics, JjStoreOperationTrace,
    JjStorePhaseTimer, StoreLockClass, StoreLockTimedOut, STORE_LOCK_TIMEOUT,
};
pub(crate) use store_lock::{BranchReservations, ReservedElsewhere};
mod usage_readings;
pub mod usage_refresh;
pub mod wakes;
pub mod workflow_configs;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use tokio::sync::broadcast;
use tokio::sync::Mutex as TokioMutex;

use crate::agent_process::process::AgentProcessState;
use crate::backends::backend_for_name;
use crate::callback::auth::McpAuthState;
use crate::credentials::{CredentialStore, CredentialStoreHandle};
use crate::effects::executor::EffectExecutor;
use crate::effects::types::WorkflowEffect;
use crate::embeddings::{
    spawn_embed_worker, turns::SemanticSearch, EmbedGate, EmbedJob, PositionConfig, PositionKind,
    PositionMeta, SpaceKeeper, SpaceState, Trigger, VibeState,
};
use crate::gateway::McpGateway;
use crate::models::{get_latest_context_token_event, ContextTokenState, TriggerEvent};
use crate::notify::Notifier;
use cairn_core_base::api::ApiConfig;
use cairn_core_base::db::DbState;
use cairn_core_base::services::{ChildProcess, PtyState, Services};
use cairn_models::types::catalog::ProviderModelCatalog;
use cairn_models::types::usage::ProviderUsageSnapshot;

pub use account_manager::AccountManager;
pub use attention::{AttentionEvent, AttentionFact, AttentionFactKey};
pub use cairn_core_base::account::AnonDeviceManager;

type CallSettlementLocks = HashMap<(String, String), Arc<Mutex<()>>>;
type MergeQueueBranchGates = HashMap<(String, String), Arc<TokioMutex<()>>>;

fn shared_keyed_lock<K, L>(map: &Mutex<HashMap<K, Arc<L>>>, key: K) -> Arc<L>
where
    K: Eq + std::hash::Hash,
    L: Default,
{
    let mut locks = map.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    locks.retain(|_, lock| Arc::strong_count(lock) > 1);
    locks.entry(key).or_default().clone()
}
type ReviewLogGeneration = Arc<Mutex<Option<String>>>;
type ProviderUsageSnapshots = Arc<cairn_models::usage::book::UsageBook>;
pub(crate) type ProviderUsageCaptures = Arc<Mutex<HashSet<(String, String)>>>;

pub struct OrchestratorBuilder {
    db: Arc<DbState>,
    bucket_store: Option<Arc<crate::buckets::BucketBlobStore>>,
    remote_archive: Option<Arc<cairn_core_base::archival::remote::RemoteArchive>>,
    services: Arc<Services>,
    surfaces: crate::surface_ports::SurfacePorts,
    process_state: Arc<AgentProcessState>,
    mcp_auth: Arc<McpAuthState>,
    warm_gc: Option<Arc<crate::agent_process::gc::WarmProcessGC>>,
    pty_state: Arc<PtyState>,
    repl_state: Arc<crate::execution::repl::state::ReplState>,
    permission_responses: broadcast::Sender<(String, String)>,
    run_completions: broadcast::Sender<String>,
    prompt_responses: broadcast::Sender<(String, crate::resource_support::values::AnsweredPrompt)>,
    browser_bridge_responses: broadcast::Sender<(String, String)>,
    browser_nav_events: broadcast::Sender<cairn_core_base::browsers::BrowserNavEvent>,
    trigger_events: broadcast::Sender<TriggerEvent>,
    attention_changed: broadcast::Sender<AttentionEvent>,
    containment_grants: Arc<crate::authorization::containment_grants::ContainmentGrants>,
    credential_store: Option<CredentialStore>,
    subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    models_runtime: Option<models::ModelRuntime>,
    managed_tools: Option<cairn_models::managed::ManagedTools>,
    mcp_binary_path: String,
    jj_binary_path: String,
    config_dir: PathBuf,
    schema_dir: Option<PathBuf>,
    mcp_callback_port: u16,
    vibe_state: Option<Arc<VibeState>>,
    account_manager: Arc<AccountManager>,
    notifier: Notifier,
    pending_deliveries_cache: Arc<generation_cache::PendingDeliveriesCache>,
    gate_inputs: Arc<generation_cache::GateInputGenerations>,
    context_lists: Arc<config_resource::ContextListCache>,
    hold_sources: Arc<crate::notifications::HoldRegistry>,
    api_config: ApiConfig,
    effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    browser_command_tx: Option<cairn_core_base::browsers::BrowserCommandTx>,
    model_catalog: Arc<RwLock<HashMap<String, ProviderModelCatalog>>>,
    catalog_rediscovery: bool,
    host_memory: Arc<dyn crate::agent_process::memory::MemoryProbe>,
    provider_usage_snapshots: ProviderUsageSnapshots,
    provider_usage_captures: ProviderUsageCaptures,
    drain_book: Arc<cairn_models::usage::drain::DrainBook>,
    reconciled_subscriptions: subscription_periods::ReconciledSubscriptions,
    context_token_snapshots: Arc<RwLock<HashMap<String, ContextTokenState>>>,
    recent_turn_end_check_requests: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    artifact_revision_quiet: std::time::Duration,
    automatic_compute_budget: std::time::Duration,
    boot_at: i64,
    startup_readiness: startup_readiness::StartupReadiness,
    host_network: Arc<cairn_core_base::services::host_network::HostNetwork>,
    library: crate::library::LibraryContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TurnEndCancelReason {
    IssueResolved = 0,
    BranchAdvanced = 1,
    UserRequested = 2,
}

impl TurnEndCancelReason {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::IssueResolved => "its issue resolved",
            Self::BranchAdvanced => "its branch advanced",
            Self::UserRequested => "a user requested cancellation",
        }
    }

    // WHY: keep this exhaustive and adjacent to the decoder: a variant encoded but
    // not decoded would park `cancelled()` forever after its one notification.
    fn to_discriminant(self) -> u8 {
        match self {
            Self::IssueResolved => 0,
            Self::BranchAdvanced => 1,
            Self::UserRequested => 2,
        }
    }

    fn from_discriminant(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::IssueResolved),
            1 => Some(Self::BranchAdvanced),
            2 => Some(Self::UserRequested),
            NOT_CANCELLED => None,
            _ => None,
        }
    }
}

const NOT_CANCELLED: u8 = u8::MAX;

fn runner_gone() -> String {
    "the runner is shutting down".to_string()
}

#[cfg(any(test, feature = "test-utils"))]
pub const FIXTURE_COMPUTE_BUDGET: std::time::Duration = std::time::Duration::from_secs(120);

fn default_jj_binary_path() -> String {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(sidecar) = cairn_vcs::jj::testing::provisioned_jj() {
        return sidecar.to_string_lossy().into_owned();
    }
    "jj".to_string()
}

#[cfg(not(any(test, feature = "test-utils")))]
fn default_managed_tools() -> cairn_models::managed::ManagedTools {
    cairn_models::managed::ManagedTools::for_host()
}

#[cfg(any(test, feature = "test-utils"))]
fn default_managed_tools() -> cairn_models::managed::ManagedTools {
    cairn_models::managed::testing::installed_tools()
}

#[cfg(any(test, feature = "test-utils"))]
pub fn provider_test_key_store() -> CredentialStore {
    use cairn_core_base::identity::CredentialStoreExt;
    CredentialStore::from_user_identity(&cairn_core_base::identity::UserIdentity {
        user_id: "test-user".to_string(),
        email: "test@example.com".to_string(),
        name: "Test User".to_string(),
        claude_auth: Some(crate::credentials::ClaudeAuth::ApiKey(
            "test-anthropic-key".to_string(),
        )),
        codex_auth: Some(crate::credentials::CodexAuth::ApiKey(
            "test-openai-key".to_string(),
        )),
        github_token: None,
    })
}

impl OrchestratorBuilder {
    pub fn new(
        db: Arc<DbState>,
        services: Arc<Services>,
        config_dir: PathBuf,
        surfaces: crate::surface_ports::SurfacePorts,
    ) -> Self {
        let process_state = Arc::new(AgentProcessState::default());
        let mcp_auth = Arc::new(McpAuthState::new(config_dir.clone()));
        let pty_state = Arc::new(PtyState::default());
        let repl_state = Arc::new(crate::execution::repl::state::ReplState::default());
        let permission_responses = broadcast::channel(16).0;
        let run_completions = broadcast::channel(64).0;
        let prompt_responses = broadcast::channel(16).0;
        let browser_bridge_responses = broadcast::channel(16).0;
        let browser_nav_events = broadcast::channel(64).0;
        let trigger_events = broadcast::channel(256).0;
        let attention_changed = broadcast::channel(64).0;
        let containment_grants = Arc::default();
        let credential_store = None;
        // WHY: the emitter is wrapped here rather than in `build()` so `Notifier`
        // is bound to the wrapped one too; pending-delivery announcements use the
        // host's raw emitter, because an announcement is not a write.
        let dbs = Arc::downgrade(&db);
        let hold_sources = Arc::new(crate::notifications::HoldRegistry::default());
        let pending_deliveries_cache_slot: Arc<
            std::sync::OnceLock<std::sync::Weak<generation_cache::PendingDeliveriesCache>>,
        > = Arc::default();
        let pending_expiries: Arc<Mutex<HashMap<String, i64>>> = Arc::default();
        let pending_deliveries_cache = generation_cache::PendingDeliveriesCache::new(
            "pending deliveries projection",
            generation_cache::PENDING_DELIVERIES_FLOOR,
            generation_cache::rebuild_with({
                let dbs = dbs.clone();
                let slot = pending_deliveries_cache_slot.clone();
                move |job_id: String| {
                    let dbs = dbs.clone();
                    let slot = slot.clone();
                    let expiries = pending_expiries.clone();
                    async move {
                        let dbs = dbs.upgrade().ok_or_else(runner_gone)?;
                        let items =
                            crate::messages::pending::rebuild_pending_deliveries(&dbs, &job_id)
                                .await?;
                        let expiry = crate::messages::pending::next_expiry(&items);
                        let newly_due = expiries.lock().is_ok_and(|mut expiries| match expiry {
                            Some(at) => expiries.insert(job_id.clone(), at) != Some(at),
                            None => {
                                expiries.remove(&job_id);
                                false
                            }
                        });
                        if let (true, Some(at), Some(cache)) = (
                            newly_due,
                            expiry,
                            slot.get().and_then(std::sync::Weak::upgrade),
                        ) {
                            let wait = (at - chrono::Utc::now().timestamp()).max(0) as u64 + 1;
                            cache.invalidate_after(
                                &job_id,
                                std::time::Duration::from_secs(wait),
                                "pending-delivery-expired",
                            );
                        }
                        Ok(Arc::new(items))
                    }
                }
            }),
            {
                let emitter = services.emitter.clone();
                Arc::new(move |job_id: &str| {
                    let _ = emitter.emit(
                        "db-change",
                        crate::notify::pending_deliveries_published_db_change(job_id),
                    );
                })
            },
        );
        let _ = pending_deliveries_cache_slot.set(Arc::downgrade(&pending_deliveries_cache));
        let gate_inputs = Arc::new(generation_cache::GateInputGenerations::default());
        let context_lists = Arc::new(config_resource::ContextListCache::default());
        stored_status_announcements::install(&db, &services.emitter);
        merge_queue::install_issue_projection();
        let services = Arc::new(Services {
            process: services.process.clone(),
            git: services.git.clone(),
            http: services.http.clone(),
            emitter: Arc::new(generation_cache::ProjectionInvalidatingEmitter::new(
                services.emitter.clone(),
                pending_deliveries_cache.clone(),
                gate_inputs.clone(),
                context_lists.clone(),
            )),
            clock: services.clock.clone(),
            fs: services.fs.clone(),
            pty_factory: services.pty_factory.clone(),
        });
        let account_manager = Arc::new(AccountManager::new(db.clone(), services.emitter.clone()));
        let notifier = Notifier::new(services.emitter.clone());
        let recent_turn_end_check_requests = Arc::new(Mutex::new(HashMap::new()));

        Self {
            db,
            bucket_store: None,
            remote_archive: None,
            services,
            surfaces,
            process_state,
            mcp_auth,
            warm_gc: None,
            pty_state,
            repl_state,
            permission_responses,
            run_completions,
            prompt_responses,
            browser_bridge_responses,
            browser_nav_events,
            trigger_events,
            attention_changed,
            containment_grants,
            credential_store,
            subscriptions: Arc::new(cairn_models::subscription::Unsubscribed),
            models_runtime: None,
            managed_tools: None,
            mcp_binary_path: "cairn-cmd".to_string(),
            jj_binary_path: default_jj_binary_path(),
            config_dir,
            schema_dir: None,
            mcp_callback_port: 0,
            vibe_state: None,
            account_manager,
            notifier,
            pending_deliveries_cache,
            gate_inputs,
            context_lists,
            hold_sources,
            api_config: ApiConfig::default(),
            effect_tx: None,
            browser_command_tx: None,
            model_catalog: Arc::new(RwLock::new(HashMap::new())),
            catalog_rediscovery: !cfg!(any(test, feature = "test-utils")),
            host_memory: default_host_memory(),
            provider_usage_snapshots: Arc::new(cairn_models::usage::book::UsageBook::new()),
            provider_usage_captures: Arc::new(Mutex::new(HashSet::new())),
            drain_book: Arc::new(cairn_models::usage::drain::DrainBook::new()),
            reconciled_subscriptions: Arc::default(),
            context_token_snapshots: Arc::new(RwLock::new(HashMap::new())),
            recent_turn_end_check_requests,
            artifact_revision_quiet: crate::execution::artifact_revisions::DEFAULT_QUIET_PERIOD,
            automatic_compute_budget: cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET,
            boot_at: chrono::Utc::now().timestamp(),
            startup_readiness: startup_readiness::StartupReadiness::ready(),
            host_network: Arc::default(),
            library: crate::library::LibraryContext::configured(),
        }
    }

    pub fn host_network(
        mut self,
        host_network: Arc<cairn_core_base::services::host_network::HostNetwork>,
    ) -> Self {
        self.host_network = host_network;
        self
    }

    pub fn bucket_store(mut self, store: Option<Arc<crate::buckets::BucketBlobStore>>) -> Self {
        self.bucket_store = store;
        self
    }

    pub fn remote_archive(
        mut self,
        archive: Option<Arc<cairn_core_base::archival::remote::RemoteArchive>>,
    ) -> Self {
        self.remote_archive = archive;
        self
    }

    pub fn startup_recovery_pending(mut self) -> Self {
        self.startup_readiness = startup_readiness::StartupReadiness::pending();
        self
    }

    pub fn artifact_revision_quiet(mut self, quiet: std::time::Duration) -> Self {
        self.artifact_revision_quiet = quiet;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn fixture_compute_budgets(mut self) -> Self {
        self.automatic_compute_budget = FIXTURE_COMPUTE_BUDGET;
        self
    }

    pub fn boot_at(mut self, boot_at: i64) -> Self {
        self.boot_at = boot_at;
        self
    }

    #[cfg(feature = "test-utils")]
    pub fn library_context(mut self, library: crate::library::LibraryContext) -> Self {
        self.library = library;
        self
    }

    pub fn process_state(mut self, process_state: Arc<AgentProcessState>) -> Self {
        self.process_state = process_state;
        self
    }

    pub fn mcp_auth(mut self, mcp_auth: Arc<McpAuthState>) -> Self {
        self.mcp_auth = mcp_auth;
        self
    }

    pub fn warm_gc(
        mut self,
        warm_gc: Option<Arc<crate::agent_process::gc::WarmProcessGC>>,
    ) -> Self {
        self.warm_gc = warm_gc;
        self
    }

    pub fn pty_state(mut self, pty_state: Arc<PtyState>) -> Self {
        self.pty_state = pty_state;
        self
    }

    pub fn repl_state(mut self, repl_state: Arc<crate::execution::repl::state::ReplState>) -> Self {
        self.repl_state = repl_state;
        self
    }

    pub fn permission_responses(
        mut self,
        permission_responses: broadcast::Sender<(String, String)>,
    ) -> Self {
        self.permission_responses = permission_responses;
        self
    }

    pub fn run_completions(mut self, run_completions: broadcast::Sender<String>) -> Self {
        self.run_completions = run_completions;
        self
    }

    pub fn prompt_responses(
        mut self,
        prompt_responses: broadcast::Sender<(
            String,
            crate::resource_support::values::AnsweredPrompt,
        )>,
    ) -> Self {
        self.prompt_responses = prompt_responses;
        self
    }

    pub fn trigger_events(mut self, trigger_events: broadcast::Sender<TriggerEvent>) -> Self {
        self.trigger_events = trigger_events;
        self
    }

    pub fn attention_changed(
        mut self,
        attention_changed: broadcast::Sender<AttentionEvent>,
    ) -> Self {
        self.attention_changed = attention_changed;
        self
    }

    pub fn credential_store(mut self, credential_store: Option<CredentialStore>) -> Self {
        self.credential_store = credential_store;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn provider_test_keys(self) -> Self {
        self.credential_store(Some(provider_test_key_store()))
    }

    pub fn subscriptions(
        mut self,
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    ) -> Self {
        self.subscriptions = subscriptions;
        self
    }

    pub fn models_runtime(mut self, runtime: models::ModelRuntime) -> Self {
        self.models_runtime = Some(runtime);
        self
    }

    pub fn managed_tools(mut self, tools: cairn_models::managed::ManagedTools) -> Self {
        self.managed_tools = Some(tools);
        self
    }

    pub fn mcp_binary_path(mut self, mcp_binary_path: impl Into<String>) -> Self {
        self.mcp_binary_path = mcp_binary_path.into();
        self
    }

    pub fn jj_binary_path(mut self, jj_binary_path: impl Into<String>) -> Self {
        self.jj_binary_path = jj_binary_path.into();
        self
    }

    pub fn schema_dir(mut self, schema_dir: Option<PathBuf>) -> Self {
        self.schema_dir = schema_dir;
        self
    }

    pub fn mcp_callback_port(mut self, mcp_callback_port: u16) -> Self {
        self.mcp_callback_port = mcp_callback_port;
        self
    }

    pub fn vibe_state(mut self, vibe_state: Option<Arc<VibeState>>) -> Self {
        self.vibe_state = vibe_state;
        self
    }

    pub fn account_manager(mut self, account_manager: Arc<AccountManager>) -> Self {
        self.account_manager = account_manager;
        self
    }

    pub fn notifier(mut self, notifier: Notifier) -> Self {
        self.notifier = notifier;
        self
    }

    pub fn api_config(mut self, api_config: ApiConfig) -> Self {
        self.api_config = api_config;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn catalog_rediscovery(mut self, enabled: bool) -> Self {
        self.catalog_rediscovery = enabled;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn host_memory(
        mut self,
        probe: Arc<dyn crate::agent_process::memory::MemoryProbe>,
    ) -> Self {
        self.host_memory = probe;
        self
    }

    pub fn effect_tx(
        mut self,
        effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    ) -> Self {
        self.effect_tx = effect_tx;
        self
    }

    pub fn browser_command_tx(
        mut self,
        browser_command_tx: Option<cairn_core_base::browsers::BrowserCommandTx>,
    ) -> Self {
        self.browser_command_tx = browser_command_tx;
        self
    }

    // WHY: no task spawned here may hold a strong `Orchestrator` clone, or every
    // channel it owns stays open after the caller drops it; long-lived workers
    // start through the host-called `start_*` methods.
    pub fn build(self) -> Orchestrator {
        // WHY: Turso's sync IO builds its rustls client as its thread spawns, so the
        // provider is installed here, before any team replica can open.
        cairn_tls::install_crypto_provider();

        // WHY: loading the root store here keeps a TLS client build from querying
        // the OS trust store on whichever runtime worker polls it.
        cairn_tls::preload();

        let private_lanes = Arc::new(crate::execution::jobs::PrivateLaneLedger::default());
        let admission_renewal = crate::execution::jobs::AdmissionRenewal::new(
            self.db.local.clone(),
            self.process_state.clone(),
        );
        let provider_admission_cache = crate::runtime_admission::provider_admission_cache(
            &self.db,
            &private_lanes,
            &self.process_state,
            self.config_dir.clone(),
            self.boot_at,
            self.services.emitter.clone(),
        );
        let anon_device_manager = Arc::new(
            AnonDeviceManager::new(self.db.clone(), self.api_config.clone())
                .with_installation_secrets(Arc::new(
                    crate::security::broker::store::BrokerInstallationSecrets {
                        issuer: self.api_config.base_url().to_owned(),
                    },
                )),
        );
        let fleet = crate::fleet::Fleet::with_residency_route_path(
            self.config_dir.join("build-slot-residency-routes.json"),
        )
        .with_publication_observer(crate::runs::batches::detached::note_publishing)
        .with_facts_observer(|change| {
            use crate::operator_requests::republish::{signal, FactsInput};
            use cairn_fleet::host::FleetFactsChange;
            signal(match change {
                FleetFactsChange::Executor(id) => FactsInput::Executor(id.to_owned()),
                FleetFactsChange::Drains => FactsInput::Drains,
            });
        });
        // WHY: the runner-event journal attaches first so its `runner_started` row
        // opens the incarnation, where its connection generations begin.
        let runner_incarnation = format!("runner-{}", cairn_fleet::unix_time_ms());
        fleet.attach_runner_event_journal(self.db.local.clone(), runner_incarnation.clone());
        fleet.attach_queue_journal(self.db.local.clone(), runner_incarnation);
        fleet.spawn_placement_counter_log();
        fleet.attach_preparation_store(self.db.local.clone());
        fleet.attach_learned_requirements_store(self.db.local.clone());
        // WHY: debts reload before any purpose item is admitted, so nothing
        // dispatches beside work a machine still runs from before a restart.
        fleet.attach_purpose_debt_journal(self.db.local.clone());
        // WHY: until this trust load lands every project reads as untrusted,
        // which fails closed.
        let trust_dbs = self.db.clone();
        spawn_onto(
            tokio::runtime::Handle::try_current().ok().as_ref(),
            async move {
                if let Err(error) = crate::projects::library_trust::refresh(&trust_dbs, None).await
                {
                    log::warn!("project library trust did not load: {error}");
                }
            },
            || {
                log::error!(
                    "project library trust could not load; every project reads as untrusted"
                )
            },
        );
        let managed_tools = self.managed_tools;
        let models_runtime = self.models_runtime.unwrap_or_else(|| {
            models::ModelRuntime::local(
                self.services.process.clone(),
                managed_tools.unwrap_or_else(default_managed_tools),
            )
        });
        let credential_store =
            CredentialStoreHandle::new(self.config_dir.clone(), self.credential_store);
        let supply_changed = Arc::new(tokio::sync::Notify::new());
        credential_store.set_change_listener({
            let supply_changed = supply_changed.clone();
            Arc::new(move || supply_changed.notify_one())
        });
        let runtime = tokio::runtime::Handle::try_current().ok();
        let object_grant_signer = Arc::<object_plane::grant_signer::GrantSigner>::default();
        let object_plane = Arc::new(cairn_core_base::object_plane::ObjectPlaneState::default());
        let build_service_runtime =
            Arc::<Mutex<HashMap<String, build_services::BuildServiceRuntimeDiagnostic>>>::default();
        let residency_ports = Arc::new(ResidencyPorts {
            fleet: fleet.clone(),
            db: self.db.clone(),
            config_dir: self.config_dir.clone(),
            mcp_auth: self.mcp_auth.clone(),
            object_plane: object_plane.clone(),
            object_grant_signer: object_grant_signer.clone(),
            anon_device_manager: anon_device_manager.clone(),
            build_service_runtime: build_service_runtime.clone(),
            runtime: runtime.clone(),
        });
        let orchestrator = Orchestrator {
            db: self.db,
            remote_archive: self.remote_archive,
            services: self.services,
            #[cfg(any(test, feature = "test-utils"))]
            replacement_lifecycle_hook: None,
            surfaces: self.surfaces,
            process_state: self.process_state,
            mcp_auth: self.mcp_auth,
            run_bearers: Arc::new(crate::callback::run_bearer::RunBearerBook::default()),
            project_services: Arc::new(crate::project_services::ProjectServices::default()),
            warm_gc: self.warm_gc,
            pty_state: self.pty_state,
            bucket_store: self.bucket_store,
            execution_output_writers: Arc::default(),
            repl_state: self.repl_state,
            project_overlays: Arc::new(
                cairn_core_base::git::overlay::ProjectOverlayRegistry::default(),
            ),
            park_slots: Arc::new(crate::orchestrator::lifecycle::ParkSlots::default()),
            quiesce: Arc::default(),
            turn_end_tails: Arc::default(),
            permission_waiters: Arc::default(),
            steerable_calls: Arc::default(),
            resolution_responses: Arc::default(),
            approval_keys: Arc::default(),
            page_renders: Arc::default(),
            host_scratch: Arc::default(),
            relay: Arc::default(),
            private_lanes,
            admission_renewal,
            pipe_health: cairn_common::pipe_health::PipeHealthMonitor::new(),
            pipe_floor: Arc::default(),
            provider_admission_cache,
            agent_memory: Arc::default(),
            startup_readiness: self.startup_readiness,
            host_network: self.host_network,
            runner_storage: Arc::default(),
            start_attempts: Arc::default(),
            restart_resume_boot_pass_over: Arc::default(),
            fleet,
            residency_ports,
            object_grant_signer,
            object_plane,
            permission_responses: self.permission_responses,
            run_completions: self.run_completions,
            prompt_responses: self.prompt_responses,
            browser_bridge_responses: self.browser_bridge_responses,
            browser_nav_events: self.browser_nav_events,
            browser_network: Arc::new(
                cairn_core_base::browser_network::BrowserNetworkArchive::default(),
            ),
            fact_log: crate::routes::FactLogHandle::default(),
            trigger_events: self.trigger_events,
            attention_changed: self.attention_changed,
            containment_grants: self.containment_grants,
            claude_feeds: cairn_models::claude::feeds::ClaudeCredentialFeeds::new(
                credential_store.clone(),
            ),
            credential_store,
            account_edits: Arc::default(),
            pending_account_sign_ins: Arc::default(),
            subscriptions: self.subscriptions,
            agy_profiles: Arc::default(),
            models_runtime,
            decision_observations: Arc::default(),
            decision_segment_ids: Arc::new(decide::decision_segment_cache(&self.config_dir)),
            decision_staged_adapters: Arc::default(),
            recipe_chooser: Arc::default(),
            token_forecaster: Arc::default(),
            mcp_binary_path: self.mcp_binary_path,
            jj_binary_path: self.jj_binary_path,
            config_dir: self.config_dir,
            automatic_compute_budget: self.automatic_compute_budget,
            schema_dir: self.schema_dir,
            mcp_callback_port: self.mcp_callback_port,
            boot_at: self.boot_at,
            library: self.library,
            runtime,
            attached_ui: Arc::new(Mutex::new(AttachedUi::default())),
            vibe_state: self.vibe_state,
            embed_tx: Arc::new(Mutex::new(None)),
            session_visibility: Default::default(),
            embed_join: Default::default(),
            era_summary_tx: crate::threads::era_worker::sender_slot(),
            tenet_evidence_hint: Arc::new(tokio::sync::Notify::new()),
            supply_changed,
            embed_gate: Arc::new(EmbedGate::default()),
            embed_caches: Arc::new(embed::EmbedCaches::default()),
            inference_availability: Arc::default(),
            embed_space: Arc::new(SpaceState::default()),
            semantic_search: Arc::new(SemanticSearch::new()),
            search_records: Arc::default(),
            anon_device_manager,
            account_manager: self.account_manager,
            notifier: self.notifier,
            api_config: self.api_config,
            effect_tx: self.effect_tx,
            effect_permits: cairn_workflow::runtime::EffectPermits::default(),
            execution_sweeps: Arc::new(cairn_workflow::advancement::ExecutionSweeps::new()),
            browser_command_tx: self.browser_command_tx,
            browser_loading: Arc::new(Mutex::new(HashMap::new())),
            executor: Arc::new(OnceLock::new()),
            merge_queue: Default::default(),
            mcp_gateway: Arc::new(OnceLock::new()),
            model_catalog: self.model_catalog,
            settings_memo: Arc::default(),
            models_memo: Arc::default(),
            claude_alias_cache: Arc::new(generation_cache::GenerationCache::new(
                "Claude alias observations",
            )),
            catalog_rediscovery: self.catalog_rediscovery,
            host_memory: self.host_memory,
            provider_usage_snapshots: self.provider_usage_snapshots,
            provider_usage_captures: self.provider_usage_captures,
            drain_book: self.drain_book,
            reconciled_subscriptions: self.reconciled_subscriptions,
            sidebar_active_issues: Arc::new(std::sync::RwLock::new(None)),
            sidebar_active_issues_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            sidebar_active_issues_rebuild: Arc::new(TokioMutex::new(())),
            sidebar_active_issues_rebuild_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            launch_admission_waits: Arc::default(),
            sweep_pulse: Arc::new(crate::execution::gates::pulse::SweepPulse::new()),
            write_stops: Arc::default(),
            context_token_snapshots: self.context_token_snapshots,
            execution_locks: Arc::new(Mutex::new(HashMap::new())),
            merge_queue_branch_gates: Arc::default(),
            job_launch_locks: Arc::new(Mutex::new(HashMap::new())),
            call_settlement_locks: Arc::new(Mutex::new(HashMap::new())),
            terminal_completion_claims: Arc::new(Mutex::new(HashMap::new())),
            job_launch_claims: Arc::new(Mutex::new(HashMap::new())),
            parent_resumes_in_flight: Default::default(),
            jj_store_locks: Arc::new(Mutex::new(HashMap::new())),
            backups: Arc::new(crate::backup::BackupService::new()),
            jj_store_lock_metrics: Arc::new(Mutex::new(HashMap::new())),
            jj_store_lock_queued: Arc::default(),
            branch_reservations: Arc::default(),
            check_request_preparations: Arc::default(),
            base_branch_sync: Arc::default(),
            upstream_sync: Arc::default(),
            build_service_children: Arc::new(Mutex::new(HashMap::new())),
            build_service_reconcile: Arc::new(Mutex::new(())),
            build_service_runtime,
            compile_cache_service: Arc::new(RwLock::new(None)),
            codemap_refresh_in_flight: Arc::new(Mutex::new(HashSet::new())),
            impact_graphs: Arc::default(),
            session_reseed_fallback_attempted: Arc::new(Mutex::new(HashSet::new())),
            suspension_resolvers: Arc::new(Mutex::new(HashSet::new())),
            wait_triggers: Arc::new(Mutex::new(HashSet::new())),
            adoption: Arc::default(),
            turn_end_checks_in_flight: Arc::new(Mutex::new(HashMap::new())),
            review_deferrals: Arc::default(),
            review_durability_errors: Arc::new(Mutex::new(HashMap::new())),
            review_log_generations: Arc::new(Mutex::new(HashMap::new())),
            recent_turn_end_check_requests: self.recent_turn_end_check_requests,
            main_cadence: Arc::new(Mutex::new(Default::default())),
            artifact_revisions: Arc::new(
                crate::execution::artifact_revisions::RevisionDeliveries::new(
                    self.artifact_revision_quiet,
                ),
            ),
            write_checks_in_flight: Arc::new(Mutex::new(HashMap::new())),
            lane_claims: Arc::new(Default::default()),
            late_write_checks: Arc::new(Default::default()),
            write_wave_boards: Arc::new(Default::default()),
            node_check_status_cache: Arc::new(
                crate::execution::checks_status::NodeCheckStatusCache::default(),
            ),
            pr_refresh_cache: Arc::new(
                crate::orchestrator::generation_cache::GenerationCache::new(
                    "pr refresh projection",
                ),
            ),
            pending_deliveries_cache: self.pending_deliveries_cache,
            gate_inputs: self.gate_inputs,
            context_lists: self.context_lists,
            hold_sources: self.hold_sources,
            operator_requests: Arc::new(
                crate::operator_requests::registry::RequestRegistry::default(),
            ),
            invoke_authority: Arc::new(std::sync::Mutex::new(Some(
                crate::operator_requests::InvokeAuthority::new(),
            ))),
            codex_pool: Arc::new(crate::backends::codex::pool::CodexAppServerPool::new(
                self.boot_at,
            )),
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            orchestrator
                .provider_admission_cache
                .bind_runtime(handle.clone());
            orchestrator.admission_renewal.start(&handle);
            let mut provider_admission_changes =
                orchestrator.db.local.subscribe_provider_admission_changes();
            let provider_admission_cache = Arc::downgrade(&orchestrator.provider_admission_cache);
            cairn_common::task::spawn_on(&handle, async move {
                while provider_admission_changes.changed().await.is_ok() {
                    let Some(cache) = provider_admission_cache.upgrade() else {
                        break;
                    };
                    cache.invalidate(
                        crate::runtime_admission::PROVIDER_ADMISSION_KEY,
                        "provider-admission-commit",
                    );
                }
            });
            orchestrator
                .pending_deliveries_cache
                .bind_runtime(handle.clone());
        }
        crate::fleet::initialization::register(&orchestrator);
        if let Err(error) = crate::operator_requests::create_thread::register(&orchestrator) {
            tracing::error!(%error, "create_thread consumer registration failed");
        }
        if let Err(error) = crate::operator_requests::create_bucket::register(&orchestrator) {
            tracing::error!(%error, "create_bucket consumer registration failed");
        }
        if let Err(error) = crate::operator_requests::settings_change::register(&orchestrator) {
            tracing::error!(%error, "settings_change consumer registration failed");
        }
        if let Err(error) = crate::operator_requests::search_upgrade::register(&orchestrator) {
            tracing::error!(%error, "search_upgrade consumer registration failed");
        }
        if let Err(error) = crate::operator_requests::grant::register(&orchestrator) {
            tracing::error!(%error, "grant consumer registration failed");
        }
        orchestrator
    }
}

const FLEET_STARTUP_GRACE_SECS: i64 = 90;

pub(crate) const PROCESS_SWEEP_INTERVAL_SECS: u64 = 30;
const _: () = assert!(
    PROCESS_SWEEP_INTERVAL_SECS as i64
        <= crate::runs::watchdog_ledger::WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS
);

fn fleet_is_warming(executor_count: usize, boot_at: i64, captured_at_unix_ms: u64) -> bool {
    executor_count == 0
        && captured_at_unix_ms / 1_000
            < boot_at.saturating_add(FLEET_STARTUP_GRACE_SECS).max(0) as u64
}

fn executor_health_reasons(
    executor: &cairn_common::executor_protocol::ExecutorHealthSnapshot,
) -> Vec<cairn_common::executor_protocol::SubstrateHealthReason> {
    use cairn_common::executor_protocol::{
        DiskHealthStatus, ExecutorHealthStatus, SubstrateHealthReason,
    };

    let id = executor.identity.executor_id.clone();
    let mut reasons = Vec::new();
    if executor.status == ExecutorHealthStatus::Stale {
        reasons.push(SubstrateHealthReason::StaleExecutor {
            executor_id: id.clone(),
        });
    }
    if executor.host.pressure.is_some() {
        reasons.push(SubstrateHealthReason::HostPressure {
            executor_id: id.clone(),
        });
    }
    if executor.telemetry_stale {
        reasons.push(SubstrateHealthReason::StaleTelemetry {
            executor_id: id.clone(),
            age_ms: executor.liveness_age_ms.unwrap_or_default(),
        });
    }
    match executor.disk.status {
        DiskHealthStatus::Pressured => reasons.push(SubstrateHealthReason::DiskPressured {
            executor_id: id.clone(),
        }),
        DiskHealthStatus::Full => reasons.push(SubstrateHealthReason::DiskFull {
            executor_id: id.clone(),
        }),
        DiskHealthStatus::Unknown | DiskHealthStatus::Ok | DiskHealthStatus::Tight => {}
    }
    // WHY: reclamation is judged apart from the physical verdict: a stuck janitor
    // degrades a roomy volume, and a peer that does not report it says nothing.
    if executor
        .disk
        .reclamation
        .as_ref()
        .is_some_and(|reclamation| reclamation.is_outstanding())
    {
        reasons.push(SubstrateHealthReason::StorageCleanupFailed {
            executor_id: id.clone(),
        });
    }
    // WHY: only placement inputs count; a permanent diagnostic gap, such as the
    // daemon's own size off macOS, would hold healthy executors at unknown forever.
    for (measurement, reason) in executor.machine.placement_gaps() {
        reasons.push(SubstrateHealthReason::MeasurementUnavailable {
            executor_id: id.clone(),
            measurement,
            reason,
        });
    }
    if executor.disk.cleanup_blocked {
        reasons.push(SubstrateHealthReason::StorageCleanupFailed {
            executor_id: id.clone(),
        });
    }
    if let Some(accounting) = executor
        .machine
        .disk_accounting
        .value()
        .filter(|accounting| accounting.is_partial())
    {
        reasons.push(SubstrateHealthReason::DiskAccountingPartial {
            executor_id: id.clone(),
            skipped_entries: accounting.skipped_count(),
            skipped: accounting.skipped.clone(),
        });
    }
    reasons
}

fn substrate_health_status(
    reasons: &[cairn_common::executor_protocol::SubstrateHealthReason],
) -> cairn_common::executor_protocol::SubstrateHealthStatus {
    use cairn_common::executor_protocol::{SubstrateHealthReason, SubstrateHealthStatus};

    if reasons.iter().any(|reason| {
        matches!(
            reason,
            SubstrateHealthReason::NoExecutors
                | SubstrateHealthReason::DiskFull { .. }
                | SubstrateHealthReason::StorageCleanupFailed { .. }
        )
    }) {
        SubstrateHealthStatus::Blocked
    } else if reasons.is_empty() {
        SubstrateHealthStatus::Healthy
    } else if reasons
        .iter()
        .all(|reason| matches!(reason, SubstrateHealthReason::MeasurementUnavailable { .. }))
    {
        SubstrateHealthStatus::Unknown
    } else {
        SubstrateHealthStatus::Degraded
    }
}

#[derive(Clone)]
pub struct TurnEndCancel {
    inner: Arc<TurnEndCancelInner>,
}

struct TurnEndCancelInner {
    attempt_id: String,
    reason: AtomicU8,
    notify: tokio::sync::Notify,
    status: Mutex<Option<TurnEndCheckRuntimeStatus>>,
    // WHY: set only under the in-flight map's lock, which a release also holds
    // while removing its entry, so no refused turn end is missed.
    owed: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
pub struct TurnEndCheckRuntimeStatus {
    pub plan: Arc<crate::execution::checks_turn_end::WavePlan>,
    pub request_ids: HashMap<String, String>,
    pub attempt_id: String,
    pub planned_at_unix_ms: u64,
    pub board: Option<crate::execution::checks::CheckStatusBoard>,
    pub submitted_at_unix_ms: Option<u64>,
}

fn now_unix_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

impl Default for TurnEndCancel {
    fn default() -> Self {
        Self::for_attempt("")
    }
}

impl TurnEndCancel {
    fn for_attempt(attempt_id: &str) -> Self {
        Self {
            inner: Arc::new(TurnEndCancelInner {
                attempt_id: attempt_id.to_string(),
                reason: AtomicU8::new(NOT_CANCELLED),
                notify: tokio::sync::Notify::new(),
                status: Mutex::new(None),
                owed: std::sync::atomic::AtomicBool::new(false),
            }),
        }
    }
}

impl TurnEndCancel {
    pub(crate) fn attempt_id(&self) -> &str {
        &self.inner.attempt_id
    }

    pub(crate) fn cancel(&self, reason: TurnEndCancelReason) {
        if self
            .inner
            .reason
            .compare_exchange(
                NOT_CANCELLED,
                reason.to_discriminant(),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
        {
            // WHY: `notify_one` stores a permit when no waiter is parked, so a cancel
            // racing ahead of the runner's `cancelled().await` is not lost.
            self.inner.notify.notify_one();
        }
    }

    fn is_cancelled(&self) -> bool {
        self.inner.reason.load(Ordering::SeqCst) != NOT_CANCELLED
    }

    pub(crate) fn cancel_reason(&self) -> Option<TurnEndCancelReason> {
        TurnEndCancelReason::from_discriminant(self.inner.reason.load(Ordering::SeqCst))
    }

    fn owe_successor(&self) {
        self.inner.owed.store(true, Ordering::SeqCst);
    }

    fn owes_successor(&self) -> bool {
        self.inner.owed.load(Ordering::SeqCst)
    }

    fn same_wave(&self, other: &TurnEndCancel) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) async fn cancelled(&self) -> TurnEndCancelReason {
        loop {
            if let Some(reason) =
                TurnEndCancelReason::from_discriminant(self.inner.reason.load(Ordering::SeqCst))
            {
                return reason;
            }
            self.inner.notify.notified().await;
        }
    }

    pub(crate) fn set_runtime_status(
        &self,
        attempt_id: &str,
        plan: Arc<crate::execution::checks_turn_end::WavePlan>,
    ) {
        if let Ok(mut status) = self.inner.status.lock() {
            *status = Some(TurnEndCheckRuntimeStatus {
                plan,
                request_ids: HashMap::new(),
                attempt_id: attempt_id.to_string(),
                planned_at_unix_ms: now_unix_ms(),
                board: None,
                submitted_at_unix_ms: None,
            });
        }
    }

    pub(crate) fn set_wave_board(&self, board: crate::execution::checks::CheckStatusBoard) {
        if let Ok(mut status) = self.inner.status.lock() {
            if let Some(status) = status.as_mut() {
                status.board = Some(board);
            }
        }
    }

    pub(crate) fn mark_wave_submitted(&self) {
        if let Ok(mut status) = self.inner.status.lock() {
            if let Some(status) = status.as_mut() {
                status.submitted_at_unix_ms = Some(now_unix_ms());
            }
        }
    }

    fn runtime_status(&self) -> Option<TurnEndCheckRuntimeStatus> {
        self.inner.status.lock().ok()?.clone()
    }

    fn set_request_id(&self, check_name: String, request_id: String) {
        if let Ok(mut status) = self.inner.status.lock() {
            if let Some(status) = status.as_mut() {
                status.request_ids.insert(check_name, request_id);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnEndSlotHeld;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TurnEndSuccessor {
    None,
    Arm,
    IfHeadMoved { sealed: String },
}

pub struct TurnEndSlot {
    orch: Orchestrator,
    job_id: String,
    attempt_id: String,
    cancel: TurnEndCancel,
    settled: bool,
}

pub(crate) const TURN_END_ABANDONED_REASON: &str =
    "turn-end wave ended without recording an outcome";

const TURN_END_TERMINAL_WRITE_ATTEMPTS: u32 = 3;

impl TurnEndSlot {
    pub(crate) fn cancel(&self) -> &TurnEndCancel {
        &self.cancel
    }

    pub(crate) fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    pub(crate) async fn finish(mut self, state: &str, reason: &str) {
        self.settled = true;
        let short = &self.job_id[..self.job_id.len().min(8)];
        let mut attempt = 1;
        loop {
            match crate::execution::checks_turn_end::transition_turn_end_attempt(
                &self.orch,
                &self.job_id,
                &self.attempt_id,
                state,
                Some(reason),
            ) {
                Ok(()) => break,
                Err(error) if attempt < TURN_END_TERMINAL_WRITE_ATTEMPTS => {
                    log::warn!(
                        "turn-end checks for job {short}: terminal {state} write failed \
                         (attempt {attempt}): {error}; retrying"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(50 << attempt)).await;
                    attempt += 1;
                }
                Err(error) => {
                    log::error!(
                        "turn-end checks for job {short}: terminal {state} was not persisted \
                         after {attempt} attempts ({error}); releasing the slot anyway so the \
                         next turn end can claim it"
                    );
                    break;
                }
            }
        }
        let successor = self.release();
        crate::execution::checks_turn_end::settle_released_turn_end_slot(
            &self.orch,
            &self.job_id,
            successor,
        )
        .await;
    }

    fn release(&self) -> TurnEndSuccessor {
        if !self.orch.end_turn_end_checks(&self.job_id, &self.cancel) {
            return TurnEndSuccessor::None;
        }
        match self.cancel.cancel_reason() {
            Some(TurnEndCancelReason::BranchAdvanced) => return TurnEndSuccessor::Arm,
            Some(_) => return TurnEndSuccessor::None,
            None => {}
        }
        if !self.cancel.owes_successor() {
            return TurnEndSuccessor::None;
        }
        match self.cancel.runtime_status() {
            Some(status) => TurnEndSuccessor::IfHeadMoved {
                sealed: status.plan.head.clone(),
            },
            None => TurnEndSuccessor::Arm,
        }
    }
}

impl Drop for TurnEndSlot {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        if let Err(error) = crate::execution::checks_turn_end::abandon_turn_end_attempt(
            &self.orch,
            &self.job_id,
            &self.attempt_id,
            TURN_END_ABANDONED_REASON,
        ) {
            log::error!(
                "turn-end checks for job {}: could not record the abandoned attempt ({error}); \
                 releasing the slot anyway",
                &self.job_id[..self.job_id.len().min(8)]
            );
        }
        let mut successor = self.release();
        // WHY: arming synchronously holds the slot before anyone sees it free; not
        // while unwinding, since its database work could panic again and abort.
        if successor == TurnEndSuccessor::Arm && !std::thread::panicking() {
            crate::orchestrator::lifecycle::arm_turn_end_successor_now(&self.orch, &self.job_id);
            successor = TurnEndSuccessor::None;
        }
        let orch = self.orch.clone();
        let job_id = self.job_id.clone();
        self.orch.spawn_detached(async move {
            crate::execution::checks_turn_end::settle_released_turn_end_slot(
                &orch, &job_id, successor,
            )
            .await;
        });
    }
}

#[derive(Debug, Default)]
struct AttachedUi {
    next_generation: u64,
    current: Option<(u64, u32)>,
}

#[derive(Clone)]
pub struct Orchestrator {
    pub db: Arc<DbState>,
    pub remote_archive: Option<Arc<cairn_core_base::archival::remote::RemoteArchive>>,
    pub services: Arc<Services>,
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) replacement_lifecycle_hook:
        Option<Arc<crate::messages::replacement_lifecycle_tests::LifecycleHook>>,
    surfaces: crate::surface_ports::SurfacePorts,
    pub process_state: Arc<AgentProcessState>,
    pub mcp_auth: Arc<McpAuthState>,
    pub run_bearers: Arc<crate::callback::run_bearer::RunBearerBook>,
    pub project_services: Arc<crate::project_services::ProjectServices>,
    pub warm_gc: Option<Arc<crate::agent_process::gc::WarmProcessGC>>,
    pub pty_state: Arc<PtyState>,
    pub(crate) bucket_store: Option<Arc<crate::buckets::BucketBlobStore>>,
    pub(crate) execution_output_writers: Arc<cairn_core_base::execution_outputs::WriterBook>,
    pub repl_state: Arc<crate::execution::repl::state::ReplState>,
    project_overlays: Arc<cairn_core_base::git::overlay::ProjectOverlayRegistry>,

    pub(crate) park_slots: Arc<crate::orchestrator::lifecycle::ParkSlots>,
    pub quiesce: Arc<crate::teardown::QuiesceGate>,
    pub(crate) turn_end_tails: Arc<crate::orchestrator::lifecycle::TurnEndTails>,
    pub(crate) permission_waiters: Arc<crate::authorization::permission::PermissionWaiters>,
    pub(crate) steerable_calls: Arc<crate::runs::batches::open_calls::SteerableCalls>,
    pub(crate) resolution_responses:
        Arc<Mutex<HashMap<String, Option<crate::transitions::Resolution>>>>,
    pub approval_keys: Arc<crate::approvals_client::ApprovalKeys>,
    pub(crate) page_renders: Arc<crate::pages::RenderSlots>,
    pub host_scratch: Arc<crate::scratch::residences::ResidenceState>,
    pub relay: Arc<crate::ingress::channel::RelaySignals>,
    pub(crate) private_lanes: Arc<crate::execution::jobs::PrivateLaneLedger>,
    pub(crate) admission_renewal: Arc<crate::execution::jobs::AdmissionRenewal>,
    pub(crate) pipe_health: cairn_common::pipe_health::PipeHealthMonitor,
    pub(crate) pipe_floor: Arc<pipe_floor::PipeFloorShared>,
    pub(crate) provider_admission_cache: Arc<crate::runtime_admission::ProviderAdmissionCache>,
    pub agent_memory: Arc<crate::agent_process::live_memory::AgentMemorySampler>,
    pub startup_readiness: startup_readiness::StartupReadiness,
    pub host_network: Arc<cairn_core_base::services::host_network::HostNetwork>,
    runner_storage: Arc<runner_storage::RunnerStorage>,
    pub(crate) start_attempts: Arc<crate::backends::start_attempt::StartAttempts>,
    restart_resume_boot_pass_over: Arc<std::sync::atomic::AtomicBool>,

    pub(crate) permission_responses: broadcast::Sender<(String, String)>,
    pub run_completions: broadcast::Sender<String>,
    pub prompt_responses:
        broadcast::Sender<(String, crate::resource_support::values::AnsweredPrompt)>,

    pub browser_bridge_responses: broadcast::Sender<(String, String)>,

    pub browser_nav_events: broadcast::Sender<cairn_core_base::browsers::BrowserNavEvent>,

    pub browser_network: Arc<cairn_core_base::browser_network::BrowserNetworkArchive>,

    pub fact_log: crate::routes::FactLogHandle,

    pub trigger_events: broadcast::Sender<TriggerEvent>,

    pub attention_changed: broadcast::Sender<AttentionEvent>,

    pub containment_grants: Arc<crate::authorization::containment_grants::ContainmentGrants>,

    credential_store: CredentialStoreHandle,
    account_edits: Arc<std::sync::Mutex<()>>,
    pub(crate) pending_account_sign_ins:
        crate::operator_requests::settings_change::PendingAccountsSignIns,
    claude_feeds: cairn_models::claude::feeds::ClaudeCredentialFeeds,

    subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    models_runtime: models::ModelRuntime,
    agy_profiles: Arc<agy_profiles::AgyProfiles>,
    decision_observations: Arc<decide::DecisionObservations>,
    decision_segment_ids: Arc<cairn_models::decide::segments::SegmentIds>,
    decision_staged_adapters: Arc<decide_adapters::StagedAdapters>,
    recipe_chooser: Arc<std::sync::OnceLock<crate::execution::recipe_resolution::InstalledChooser>>,
    token_forecaster:
        Arc<std::sync::OnceLock<Arc<dyn crate::judgment::token_forecast::TokenForecaster>>>,

    pub(crate) mcp_binary_path: String,
    pub jj_binary_path: String,
    pub config_dir: PathBuf,
    pub(crate) automatic_compute_budget: std::time::Duration,
    build_service_runtime: Arc<
        Mutex<HashMap<String, crate::orchestrator::build_services::BuildServiceRuntimeDiagnostic>>,
    >,
    turn_end_checks_in_flight: Arc<Mutex<HashMap<String, TurnEndCancel>>>,
    pub(crate) review_deferrals: Arc<crate::execution::checks_turn_end::ReviewDeferrals>,
    review_durability_errors:
        Arc<Mutex<HashMap<String, Vec<crate::execution::checks_turn_end::ReviewDurabilityError>>>>,
    review_log_generations: Arc<Mutex<HashMap<String, ReviewLogGeneration>>>,
    recent_turn_end_check_requests: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    pub(crate) main_cadence: Arc<Mutex<crate::execution::checks_main::CadenceSlots>>,
    pub(crate) artifact_revisions: Arc<crate::execution::artifact_revisions::RevisionDeliveries>,
    write_checks_in_flight: Arc<Mutex<HashMap<String, usize>>>,
    pub(crate) lane_claims: Arc<crate::execution::lane_claims::LaneClaims>,
    pub(crate) late_write_checks: Arc<crate::execution::late_write_checks::LateWriteChecks>,
    pub(crate) write_wave_boards: Arc<crate::execution::checks::WriteWaveBoards>,
    pub(crate) node_check_status_cache: Arc<crate::execution::checks_status::NodeCheckStatusCache>,
    pr_refresh_cache: Arc<
        crate::orchestrator::generation_cache::GenerationCache<
            Arc<crate::merge_requests::snapshot::PrSnapshot>,
        >,
    >,
    pub(crate) pending_deliveries_cache: Arc<generation_cache::PendingDeliveriesCache>,
    pub(crate) gate_inputs: Arc<generation_cache::GateInputGenerations>,
    pub(crate) context_lists: Arc<config_resource::ContextListCache>,
    pub(crate) hold_sources: Arc<crate::notifications::HoldRegistry>,
    pub(crate) operator_requests: Arc<crate::operator_requests::registry::RequestRegistry>,
    invoke_authority: Arc<std::sync::Mutex<Option<crate::operator_requests::InvokeAuthority>>>,
    pub fleet: crate::fleet::Fleet,
    residency_ports: Arc<ResidencyPorts>,
    pub(crate) object_grant_signer: Arc<object_plane::grant_signer::GrantSigner>,
    pub object_plane: Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    // WHY: owned here, not in `process_state.processes`, so warm-process GC never
    // treats the shared Codex pool as an evictable per-session process.
    pub(crate) codex_pool: Arc<crate::backends::codex::pool::CodexAppServerPool>,
    pub schema_dir: Option<PathBuf>,
    pub mcp_callback_port: u16,
    pub boot_at: i64,
    pub library: crate::library::LibraryContext,
    // WHY: work is often triggered from plain OS threads with no runtime context,
    // so background work runs on this handle rather than the caller's.
    runtime: Option<tokio::runtime::Handle>,
    attached_ui: Arc<Mutex<AttachedUi>>,
    vibe_state: Option<Arc<VibeState>>,
    session_visibility: crate::embeddings::visibility::SessionVisibility,
    embed_join: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    embed_tx: Arc<std::sync::Mutex<Option<crate::embeddings::worker::EmbedSender>>>,
    era_summary_tx: crate::threads::era_worker::EraSummarySender,
    tenet_evidence_hint: Arc<tokio::sync::Notify>,
    supply_changed: Arc<tokio::sync::Notify>,
    embed_gate: Arc<EmbedGate>,
    embed_caches: Arc<embed::EmbedCaches>,
    inference_availability: Arc<std::sync::Mutex<crate::backends::inference::AvailabilitySnapshot>>,
    embed_space: Arc<SpaceState>,
    semantic_search: Arc<SemanticSearch>,
    search_records: Arc<crate::search::SearchRecords>,

    pub account_manager: Arc<AccountManager>,

    pub anon_device_manager: Arc<AnonDeviceManager>,

    pub notifier: Notifier,

    api_config: ApiConfig,

    pub effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    pub(crate) effect_permits: cairn_workflow::runtime::EffectPermits,
    pub(crate) execution_sweeps: Arc<cairn_workflow::advancement::ExecutionSweeps>,

    pub browser_command_tx: Option<cairn_core_base::browsers::BrowserCommandTx>,

    pub browser_loading: Arc<Mutex<HashMap<String, bool>>>,

    pub(crate) executor: Arc<OnceLock<Arc<dyn EffectExecutor>>>,

    merge_queue: merge_queue::ports::MergeQueuePorts,

    mcp_gateway: Arc<OnceLock<Arc<dyn McpGateway>>>,

    claude_alias_cache:
        Arc<generation_cache::GenerationCache<Vec<cairn_models::interface::AliasResolution>>>,

    model_catalog: Arc<RwLock<HashMap<String, ProviderModelCatalog>>>,
    settings_memo: Arc<cairn_config::file_memo::FileMemo<(), crate::models::Settings>>,
    pub models_memo: Arc<
        cairn_config::file_memo::FileMemo<Option<PathBuf>, cairn_config::allotment::ModelsConfig>,
    >,
    // WHY: off in test builds: a full refresh reaches every enabled provider over
    // the network and stamps errors over whatever catalog the test seeded.
    catalog_rediscovery: bool,
    pub(crate) host_memory: Arc<dyn crate::agent_process::memory::MemoryProbe>,
    pub provider_usage_snapshots: ProviderUsageSnapshots,
    pub(crate) provider_usage_captures: ProviderUsageCaptures,
    pub(crate) drain_book: Arc<cairn_models::usage::drain::DrainBook>,
    pub(crate) reconciled_subscriptions: subscription_periods::ReconciledSubscriptions,
    pub sidebar_active_issues:
        Arc<std::sync::RwLock<Option<Vec<crate::models::SidebarActiveIssue>>>>,
    sidebar_active_issues_generation: Arc<std::sync::atomic::AtomicU64>,
    pub sidebar_active_issues_rebuild: Arc<TokioMutex<()>>,
    sidebar_active_issues_rebuild_count: Arc<std::sync::atomic::AtomicU64>,
    pub launch_admission_waits: Arc<crate::orchestrator::wakes::LaunchAdmissionWaits>,
    pub sweep_pulse: Arc<crate::execution::gates::pulse::SweepPulse>,
    pub write_stops: Arc<crate::callback::write_replay::WriteStops>,
    context_token_snapshots: Arc<RwLock<HashMap<String, ContextTokenState>>>,

    execution_locks: Arc<Mutex<HashMap<String, Arc<TokioMutex<()>>>>>,
    merge_queue_branch_gates: Arc<Mutex<MergeQueueBranchGates>>,

    // WHY: a `std` mutex because the launch funnels are synchronous and block on
    // `run_db`; it is not reentrant, so acquire it at exactly one level.
    job_launch_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,

    call_settlement_locks: Arc<Mutex<CallSettlementLocks>>,

    terminal_completion_claims: Arc<Mutex<HashMap<String, Arc<TerminalCompletionOwner>>>>,

    // WHY: a cold start's process registers after an await the launch lock's
    // guard cannot cross, so this claim carries admission across that gap; it is
    // in memory and RAII-released so no crash can leave a job unable to resume.
    job_launch_claims: Arc<Mutex<HashMap<String, String>>>,
    pub(crate) parent_resumes_in_flight:
        crate::execution::delegation::runtime::resume::ParentResumesInFlight,

    // WHY: keyed by store path, not execution, because concurrent jj ops on one
    // store from forked operation logs mint divergent conflicted changes.
    jj_store_locks: Arc<Mutex<HashMap<String, Arc<store_lock::PriorityLock>>>>,
    pub(crate) backups: Arc<crate::backup::BackupService>,
    jj_store_lock_metrics: Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
    jj_store_lock_queued: Arc<tokio::sync::Notify>,
    branch_reservations: Arc<BranchReservations>,

    pub(crate) check_request_preparations:
        Arc<crate::orchestrator::base_advance::preparation::SharedPreparations>,

    pub(crate) base_branch_sync: Arc<crate::orchestrator::base_branch_sync::BaseBranchSyncRegistry>,
    pub(crate) upstream_sync: Arc<crate::orchestrator::upstream_sync::UpstreamSyncRegistry>,

    build_service_children: Arc<Mutex<HashMap<String, Box<dyn ChildProcess>>>>,

    // WHY: a settings restart, the supervisor tick and a startup launch can
    // arrive at once and would race on one port into competing daemons.
    build_service_reconcile: Arc<Mutex<()>>,

    compile_cache_service:
        Arc<RwLock<Option<crate::orchestrator::build_services::ObservedCompileCacheService>>>,

    // WHY: a second code-map request is dropped, not queued: the running pass
    // re-reads the base after each round and covers whatever advanced.
    pub(crate) codemap_refresh_in_flight: Arc<Mutex<HashSet<String>>>,

    pub(crate) impact_graphs: Arc<crate::projects::impact::ImpactGraphs>,

    // WHY: one reseed attempt per session: the fallback's fresh session passes no
    // `--resume`, so a second attempt is a duplicate or an unfixable failure.
    pub(crate) session_reseed_fallback_attempted: Arc<Mutex<HashSet<String>>>,

    pub(crate) suspension_resolvers: Arc<Mutex<HashSet<String>>>,
    pub(crate) wait_triggers: Arc<Mutex<HashSet<String>>>,
    pub(crate) adoption: Arc<crate::runs::batches::adopted::AdoptionState>,
}

fn resolve_embed_token(account: &AccountManager, anon: &AnonDeviceManager) -> Option<String> {
    account
        .get_jwt()
        .ok()
        .flatten()
        .or_else(|| anon.get_anon_jwt().ok().flatten())
}

struct TerminalCompletionOwner {
    turn_id: String,
}

pub(crate) struct TerminalCompletionGuard {
    claims: Arc<Mutex<HashMap<String, Arc<TerminalCompletionOwner>>>>,
    run_id: String,
    owner: Arc<TerminalCompletionOwner>,
}

impl Drop for TerminalCompletionGuard {
    fn drop(&mut self) {
        let mut claims = self.claims.lock().unwrap_or_else(|p| p.into_inner());
        if claims
            .get(&self.run_id)
            .is_some_and(|owner| Arc::ptr_eq(owner, &self.owner))
        {
            claims.remove(&self.run_id);
        }
    }
}

pub struct JobLaunchClaim {
    claims: Arc<Mutex<HashMap<String, String>>>,
    job_id: String,
}

impl Drop for JobLaunchClaim {
    fn drop(&mut self) {
        self.claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.job_id);
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub const TEST_HOST_MEMORY: crate::agent_process::memory::SystemMemory =
    crate::agent_process::memory::SystemMemory {
        total: 64 << 30,
        available: 48 << 30,
    };

fn default_host_memory() -> Arc<dyn crate::agent_process::memory::MemoryProbe> {
    #[cfg(any(test, feature = "test-utils"))]
    {
        Arc::new(crate::agent_process::memory::StubMemoryProbe::new(Some(
            TEST_HOST_MEMORY,
        )))
    }
    #[cfg(not(any(test, feature = "test-utils")))]
    {
        Arc::new(crate::agent_process::memory::OsMemoryProbe)
    }
}

impl Orchestrator {
    pub fn residency_ports(&self) -> &Arc<ResidencyPorts> {
        &self.residency_ports
    }

    #[cfg(test)]
    pub(crate) fn replace_object_plane_for_test(
        &mut self,
        plane: Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    ) {
        Arc::make_mut(&mut self.residency_ports).object_plane = plane.clone();
        self.object_plane = plane;
    }

    #[cfg(test)]
    pub(crate) fn replace_fleet_for_test(&mut self, fleet: crate::fleet::Fleet) {
        Arc::make_mut(&mut self.residency_ports).fleet = fleet.clone();
        self.fleet = fleet;
    }

    pub fn output_access(&self) -> cairn_core_base::execution_outputs::OutputAccess<'_> {
        cairn_core_base::execution_outputs::OutputAccess {
            db: &self.db,
            writers: &self.execution_output_writers,
            config_dir: &self.config_dir,
        }
    }

    pub fn take_invoke_authority(&self) -> Option<crate::operator_requests::InvokeAuthority> {
        self.invoke_authority
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    pub async fn recover_ordinary_admissions_on_startup(&self) {
        crate::execution::jobs::recover_ordinary_admissions_on_startup(self).await;
    }

    pub async fn await_host_network_reconciled(&self) {
        if !self
            .host_network
            .wait_reconciled(std::time::Duration::from_secs(10))
            .await
        {
            log::warn!("host network not reconciled before startup readiness");
        }
    }

    pub fn mark_startup_recovery_ready(&self) {
        if !self.startup_readiness.mark_ready() {
            return;
        }
        self.supply_changed().notify_one();
        let orch = self.clone();
        self.spawn_blocking_detached(move || {
            crate::execution::jobs::promote_private_lanes_blocking(&orch);
            crate::execution::jobs::promote_call_lanes(&orch);
            if let Err(error) = cairn_core_base::storage::run_db_blocking(|| async {
                crate::execution::queue::settle(&orch).await
            }) {
                log::warn!("Startup queue settlement failed: {error}");
            }
        });
    }

    pub async fn private_lane_budgets(
        &self,
    ) -> cairn_core_base::storage::DbResult<Vec<cairn_core_base::storage::LaneBudget>> {
        crate::execution::jobs::private_lane_budgets(self).await
    }

    pub fn runtime_admission_api_config(&self) -> ApiConfig {
        self.api_config.clone()
    }

    pub(crate) fn spawn_blocking_detached(&self, task: impl FnOnce() + Send + 'static) {
        match &self.runtime {
            Some(runtime) => {
                runtime.spawn_blocking(task);
            }
            None => {
                std::thread::spawn(task);
            }
        }
    }
    #[track_caller]
    pub(crate) fn spawn_detached(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        self.spawn_detached_or(task, || {});
    }

    #[track_caller]
    pub(crate) fn spawn_detached_or(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
        on_spawn_failure: impl FnOnce() + Send + 'static,
    ) {
        spawn_onto(self.runtime.as_ref(), task, on_spawn_failure);
    }

    pub fn enqueue_thread_era_summary(&self, job_id: impl Into<String>, seq: i32) -> bool {
        crate::threads::era_worker::enqueue(&self.era_summary_tx, job_id, seq)
    }

    pub fn notify_tenet_evidence(&self) {
        self.tenet_evidence_hint.notify_one();
    }

    pub(crate) fn tenet_evidence_hint(&self) -> Arc<tokio::sync::Notify> {
        self.tenet_evidence_hint.clone()
    }

    pub(crate) fn supply_changed(&self) -> Arc<tokio::sync::Notify> {
        self.supply_changed.clone()
    }

    pub fn invalidate_sidebar_active_issues(&self) {
        self.sidebar_active_issues_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if let Ok(mut snapshot) = self.sidebar_active_issues.write() {
            *snapshot = None;
        }
    }

    pub fn sidebar_active_issues_generation(&self) -> u64 {
        self.sidebar_active_issues_generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn begin_sidebar_active_issues_rebuild(&self) {
        self.sidebar_active_issues_rebuild_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn sidebar_active_issues_rebuild_count(&self) -> u64 {
        self.sidebar_active_issues_rebuild_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn publish_sidebar_active_issues(
        &self,
        generation: u64,
        issues: Vec<crate::models::SidebarActiveIssue>,
    ) -> Result<(), String> {
        let mut snapshot = self
            .sidebar_active_issues
            .write()
            .map_err(|error| error.to_string())?;
        if self.sidebar_active_issues_generation() == generation {
            *snapshot = Some(issues);
        }
        Ok(())
    }

    pub fn fleet_warming_up(&self, executor_count: usize, captured_at_unix_ms: u64) -> bool {
        fleet_is_warming(executor_count, self.boot_at, captured_at_unix_ms)
    }

    pub fn substrate_health_snapshot(
        &self,
    ) -> cairn_common::executor_protocol::SubstrateHealthSnapshot {
        use cairn_common::executor_protocol::{
            CellInventoryHealth, CellLifecycleCensus, ExecutorHealthStatus,
            InventoryAuthorityState, PersistentCellLifecycle, StoreLockHealth,
            SubstrateHealthReason, SubstrateHealthSnapshot, SUBSTRATE_HEALTH_SCHEMA_VERSION,
        };
        let captured_at_unix_ms = self.services.clock.now_u64().saturating_mul(1_000);
        let fleet = self.fleet.snapshot();
        let executors = self.fleet.executor_health(captured_at_unix_ms);
        let mut occupancy = CellLifecycleCensus {
            total: fleet.cells.len(),
            ..CellLifecycleCensus::default()
        };
        for cell in &fleet.cells {
            match cell.lifecycle {
                PersistentCellLifecycle::Materializing => occupancy.provisioning += 1,
                PersistentCellLifecycle::Idle => occupancy.idle += 1,
                PersistentCellLifecycle::Active => occupancy.running += 1,
                PersistentCellLifecycle::Deleting => occupancy.retired += 1,
                PersistentCellLifecycle::Quarantined => occupancy.quarantined += 1,
            }
        }
        let mut inventory = CellInventoryHealth {
            authority: if executors.is_empty()
                || executors.iter().any(|executor| {
                    executor.status != ExecutorHealthStatus::Online
                        || executor.inventory.authority != InventoryAuthorityState::Authoritative
                }) {
                InventoryAuthorityState::Unknown
            } else {
                InventoryAuthorityState::Authoritative
            },
            ..CellInventoryHealth::default()
        };
        for executor in &executors {
            inventory.checked_out_count += executor.inventory.checked_out_count;
            inventory.idle_count += executor.inventory.idle_count;
            inventory.idle_retention_budget_total = inventory
                .idle_retention_budget_total
                .saturating_add(executor.inventory.idle_retention_budget_total);
            inventory.idle_retention_pressured |= executor.inventory.idle_retention_pressured;
            inventory.excess_idle_count = inventory
                .excess_idle_count
                .saturating_add(executor.inventory.excess_idle_count);
            inventory.transient_occupancy += executor.inventory.transient_occupancy;
            inventory.resident_occupancy += executor.inventory.resident_occupancy;
            inventory.active_transient_reservation.memory_bytes = inventory
                .active_transient_reservation
                .memory_bytes
                .saturating_add(executor.inventory.active_transient_reservation.memory_bytes);
            inventory.active_transient_reservation.disk_growth_bytes = inventory
                .active_transient_reservation
                .disk_growth_bytes
                .saturating_add(
                    executor
                        .inventory
                        .active_transient_reservation
                        .disk_growth_bytes,
                );
            inventory.active_transient_reservation.concurrency_units = inventory
                .active_transient_reservation
                .concurrency_units
                .saturating_add(
                    executor
                        .inventory
                        .active_transient_reservation
                        .concurrency_units,
                );
            inventory.active_resident_reservation.memory_bytes = inventory
                .active_resident_reservation
                .memory_bytes
                .saturating_add(executor.inventory.active_resident_reservation.memory_bytes);
            inventory.active_resident_reservation.disk_growth_bytes = inventory
                .active_resident_reservation
                .disk_growth_bytes
                .saturating_add(
                    executor
                        .inventory
                        .active_resident_reservation
                        .disk_growth_bytes,
                );
            inventory.active_resident_reservation.concurrency_units = inventory
                .active_resident_reservation
                .concurrency_units
                .saturating_add(
                    executor
                        .inventory
                        .active_resident_reservation
                        .concurrency_units,
                );
            inventory.retirement_in_progress |= executor.inventory.retirement_in_progress;
            if executor.inventory.sweep_status
                == cairn_common::executor_protocol::StorageSweepStatus::InFlight
            {
                inventory.sweep_status =
                    cairn_common::executor_protocol::StorageSweepStatus::InFlight;
            } else if inventory.sweep_status
                == cairn_common::executor_protocol::StorageSweepStatus::NotStarted
            {
                inventory.sweep_status = executor.inventory.sweep_status;
            }
            if executor.inventory.last_reclaimed_at_unix_ms > inventory.last_reclaimed_at_unix_ms {
                inventory.last_reclaimed_cell_id =
                    executor.inventory.last_reclaimed_cell_id.clone();
                inventory.last_reclaimed_at_unix_ms = executor.inventory.last_reclaimed_at_unix_ms;
                inventory.last_reclaimed_bytes = executor.inventory.last_reclaimed_bytes;
            }
        }
        let store_locks = self
            .jj_store_lock_metrics
            .lock()
            .unwrap()
            .iter()
            .map(|(store, metrics)| StoreLockHealth {
                store: store.clone(),
                waiter_count: metrics.waiter_count(),
                waits: summarize_bounded(&metrics.waits_ms),
                holds: summarize_bounded(&metrics.holds_ms),
            })
            .collect::<Vec<_>>();
        let warming_up = self.fleet_warming_up(executors.len(), captured_at_unix_ms);
        let mut reasons = Vec::new();
        if executors.is_empty() && !warming_up {
            reasons.push(SubstrateHealthReason::NoExecutors);
        }
        for executor in &executors {
            reasons.extend(executor_health_reasons(executor));
        }
        let status = substrate_health_status(&reasons);
        let enrolled_remotes = self.fleet.unattached_enrolled_remotes();
        let publishers = crate::fleet::publishers::fleet_publishers(
            &executors,
            &enrolled_remotes,
            &self.fleet.publisher_hosts(),
            captured_at_unix_ms,
        );
        SubstrateHealthSnapshot {
            schema_version: SUBSTRATE_HEALTH_SCHEMA_VERSION,
            captured_at_unix_ms,
            status,
            reasons,
            warming_up,
            executors,
            // WHY: read from the supervisor's cache; probing the daemon here would
            // tie the panel's responsiveness to the health of what it reports on.
            compile_cache: self.compile_cache_health(),
            occupancy,
            inventory,
            fleet,
            store_locks,
            // WHY: kept out of every verdict above: an unreachable enrolled machine
            // says nothing about the attached ones, and the fleet would read
            // degraded whenever this runner went offline.
            enrolled_remotes,
            publishers,
            drain_initialization_error: self.fleet.drain_initialization_error(),
        }
    }

    pub(crate) fn is_cell_request_in_flight(&self, request_id: &str) -> bool {
        self.fleet.is_request_in_flight(request_id)
    }

    pub fn cancel_cell_request(&self, request_id: &str) -> crate::fleet::CancelOutcome {
        let cancelled = self.fleet.cancel_request(request_id);
        if cancelled != crate::fleet::CancelOutcome::Unknown {
            let _ = self
                .services
                .emitter
                .emit("substrate-health-change", serde_json::json!({}));
        }
        cancelled
    }

    pub fn builder(
        db: Arc<DbState>,
        services: Arc<Services>,
        config_dir: PathBuf,
        surfaces: crate::surface_ports::SurfacePorts,
    ) -> OrchestratorBuilder {
        OrchestratorBuilder::new(db, services, config_dir, surfaces)
    }

    pub fn project_overlays(&self) -> &cairn_core_base::git::overlay::ProjectOverlayRegistry {
        &self.project_overlays
    }

    pub fn resources(&self) -> &Arc<dyn crate::resource_support::port::ResourcePort> {
        &self.surfaces.resources
    }

    pub fn callbacks(&self) -> &dyn crate::callback::port::CallbackPort {
        self.surfaces.callbacks.as_ref()
    }

    pub fn codex_pool(&self) -> &Arc<crate::backends::codex::pool::CodexAppServerPool> {
        &self.codex_pool
    }

    pub fn steerable_calls(&self) -> &Arc<crate::runs::batches::open_calls::SteerableCalls> {
        &self.steerable_calls
    }

    pub fn gate_inputs(&self) -> &Arc<generation_cache::GateInputGenerations> {
        &self.gate_inputs
    }

    pub fn resolution_responses(
        &self,
    ) -> &Arc<Mutex<HashMap<String, Option<crate::transitions::Resolution>>>> {
        &self.resolution_responses
    }

    pub fn pr(&self) -> &dyn crate::merge_requests::port::PrPort {
        self.surfaces.pr.as_ref()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn config_dir_for_test(&self) -> &std::path::Path {
        &self.config_dir
    }

    pub fn set_executor(
        &self,
        executor: Arc<dyn EffectExecutor>,
    ) -> Result<(), Arc<dyn EffectExecutor>> {
        self.executor.set(executor)
    }

    pub(crate) fn recipe_chooser(
        &self,
    ) -> Option<crate::execution::recipe_resolution::InstalledChooser> {
        self.recipe_chooser.get().cloned()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn install_recipe_chooser_for_test(
        &self,
        chooser: crate::execution::recipe_resolution::InstalledChooser,
    ) {
        let _ = self.recipe_chooser.set(chooser);
    }

    #[expect(
        dead_code,
        reason = "cairn/6268's filing placement is the consumer; it swaps its no-forecaster state for this"
    )]
    pub(crate) fn token_forecaster(
        &self,
    ) -> Arc<dyn crate::judgment::token_forecast::TokenForecaster> {
        match self.token_forecaster.get() {
            Some(installed) => installed.clone(),
            None => crate::judgment::token_forecast::production(self),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn install_token_forecaster_for_test(
        &self,
        forecaster: Arc<dyn crate::judgment::token_forecast::TokenForecaster>,
    ) {
        let _ = self.token_forecaster.set(forecaster);
    }

    pub fn attach_ui_pid(&self, pid: u32) -> u64 {
        let mut guard = self.attached_ui.lock().unwrap_or_else(|e| e.into_inner());
        let generation = guard.next_generation;
        guard.next_generation = guard.next_generation.wrapping_add(1);
        let replaced = guard.current.replace((generation, pid));
        log::info!(
            "desktop ui attached: pid={pid} generation={generation} replaced={}",
            Self::describe_ui_registration(replaced)
        );
        generation
    }

    pub fn detach_ui_pid(&self, generation: u64) {
        let mut guard = self.attached_ui.lock().unwrap_or_else(|e| e.into_inner());
        match guard.current {
            Some((current, pid)) if current == generation => {
                guard.current = None;
                log::info!("desktop ui detached: pid={pid} generation={generation}");
            }
            other => log::info!(
                "desktop ui detach ignored: generation={generation} is not current (current={})",
                Self::describe_ui_registration(other)
            ),
        }
    }

    fn describe_ui_registration(registration: Option<(u64, u32)>) -> String {
        registration.map_or_else(
            || "none".to_string(),
            |(generation, pid)| format!("pid={pid} generation={generation}"),
        )
    }

    pub fn attached_ui_pid(&self) -> Option<u32> {
        self.attached_ui
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .map(|(_, pid)| pid)
    }

    pub fn set_browser_loading(&self, browser_id: &str, loading: bool) {
        if let Ok(mut map) = self.browser_loading.lock() {
            map.insert(browser_id.to_string(), loading);
        }
    }

    pub fn is_browser_loading(&self, browser_id: &str) -> bool {
        self.browser_loading
            .lock()
            .ok()
            .and_then(|map| map.get(browser_id).copied())
            .unwrap_or(false)
    }

    pub fn set_mcp_gateway(&self, gateway: Arc<dyn McpGateway>) -> Result<(), Arc<dyn McpGateway>> {
        self.mcp_gateway
            .set(crate::gateway::untrusted::UntrustedGateway::wrap(gateway))
    }

    pub fn mcp_gateway(&self) -> Option<&Arc<dyn McpGateway>> {
        self.mcp_gateway.get()
    }

    pub(crate) fn merge_queue_branch_gate(
        &self,
        project_id: &str,
        issue_id: &str,
    ) -> Arc<TokioMutex<()>> {
        shared_keyed_lock(
            &self.merge_queue_branch_gates,
            (project_id.to_string(), issue_id.to_string()),
        )
    }

    pub fn execution_lock(&self, execution_id: &str) -> Arc<TokioMutex<()>> {
        shared_keyed_lock(&self.execution_locks, execution_id.to_string())
    }

    pub(crate) fn claim_terminal_completion(
        &self,
        run_id: &str,
        turn_id: &str,
    ) -> Option<TerminalCompletionGuard> {
        let mut claims = self
            .terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if claims.contains_key(run_id) {
            return None;
        }
        let owner = Arc::new(TerminalCompletionOwner {
            turn_id: turn_id.to_string(),
        });
        claims.insert(run_id.to_string(), owner.clone());
        Some(TerminalCompletionGuard {
            claims: self.terminal_completion_claims.clone(),
            run_id: run_id.to_string(),
            owner,
        })
    }

    pub(crate) fn has_terminal_completion_claim(&self, run_id: &str) -> bool {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(run_id)
    }

    pub(crate) fn terminal_completion_turn_ids(&self) -> Vec<String> {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|owner| owner.turn_id.clone())
            .collect()
    }

    pub(crate) fn is_turn_terminal_claimed(&self, turn_id: &str) -> bool {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|owner| owner.turn_id == turn_id)
    }

    pub(crate) fn call_settlement_lock(&self, run_id: &str, turn_id: &str) -> Arc<Mutex<()>> {
        shared_keyed_lock(
            &self.call_settlement_locks,
            (run_id.to_string(), turn_id.to_string()),
        )
    }

    pub fn job_launch_lock(&self, job_id: &str) -> Arc<Mutex<()>> {
        shared_keyed_lock(&self.job_launch_locks, job_id.to_string())
    }

    pub fn claim_job_launch(&self, job_id: &str, run_id: &str) -> JobLaunchClaim {
        self.job_launch_claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(job_id.to_string(), run_id.to_string());
        JobLaunchClaim {
            claims: self.job_launch_claims.clone(),
            job_id: job_id.to_string(),
        }
    }

    pub fn claimed_launch_run(&self, job_id: &str) -> Option<String> {
        self.job_launch_claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(job_id)
            .cloned()
    }

    pub(crate) fn work_observer_source(
        &self,
    ) -> crate::execution::jobs::liveness::WorkObserverSource {
        crate::execution::jobs::liveness::WorkObserverSource::new(
            Arc::downgrade(&self.db),
            Arc::downgrade(&self.process_state),
            Arc::downgrade(&self.job_launch_claims),
            self.boot_at,
        )
    }

    pub fn claimed_launch_job_ids(&self) -> std::collections::HashSet<String> {
        self.job_launch_claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    pub fn emit_attention_event(&self, event: AttentionEvent) {
        let _ = self.emit_attention_event_recorded(event);
    }

    pub(crate) fn emit_attention_event_recorded(
        &self,
        mut event: AttentionEvent,
    ) -> Result<usize, String> {
        if event.route_provenance.is_none() {
            event.route_provenance = crate::routes::current_provenance();
        }
        let key = event.fact.key();
        log::debug!(
            "attention_emit: issue={} kind={} status={} attention={}",
            event.issue_id,
            key.kind,
            event.status,
            event.attention
        );
        let recorded = match &event.fact {
            AttentionFact::ExternalMessageReply { .. } => {
                let _ = crate::orchestrator::wakes::route_child_attention(
                    self,
                    &event.issue_id,
                    &event.issue_uri,
                    &event.attention.to_string(),
                    key.kind,
                    key.detail_uri.as_deref(),
                    event.fact.urgency(),
                );
                Ok(0)
            }
            _ => crate::orchestrator::attention_delivery::create_resolved_push(self, &event),
        };
        let _ = self.attention_changed.send(event);
        recorded
    }

    pub async fn wake_for_issue(&self, issue_id: &str) {
        let db =
            match cairn_core_base::issues::queries::owning_db_for_issue(&self.db, issue_id).await {
                Ok(db) => db,
                Err(e) => {
                    log::debug!("wake_for_issue skip ({}): {}", issue_id, e);
                    return;
                }
            };
        let ctx = match attention::read_issue_for_attention(&db, issue_id).await {
            Ok(ctx) => ctx,
            Err(e) => {
                log::debug!("wake_for_issue skip ({}): {}", issue_id, e);
                return;
            }
        };
        let issue_uri = ctx.issue_uri();
        let Some(idle) = attention::idle_fact_for_issue(&db, issue_id, &ctx, None).await else {
            return;
        };
        self.emit_attention_event(AttentionEvent {
            issue_id: issue_id.to_string(),
            issue_uri,
            fact: idle.fact,
            attention: ctx.attention,
            status: ctx.status,
            updated_at: idle.updated_at,
            route_provenance: None,
        });
    }

    pub fn semantic_search(&self) -> &Arc<SemanticSearch> {
        &self.semantic_search
    }

    pub(crate) fn search_records(&self) -> &Arc<crate::search::SearchRecords> {
        &self.search_records
    }

    pub fn start_background_workers(&self) {
        crate::threads::era_worker::spawn(self.clone(), &self.era_summary_tx);
        crate::tenets::evidence::spawn(self.clone());
        if let Err(error) = crate::fleet::lift_drain::install(self) {
            tracing::error!(%error, "lift_drain adapter registration failed");
        }
        if let Err(error) = crate::operator_requests::fenced_command::consumer::install(self) {
            tracing::error!(%error, "fenced_command adapter registration failed");
        }
        if let Err(error) = crate::operator_requests::secret_slot::install(self) {
            tracing::error!(%error, "secret_slot component registration failed");
        }
        {
            let orch = self.clone();
            cairn_common::task::spawn(async move {
                crate::security::mac_key_notices::refresh(&orch).await;
            });
        }
        if let Err(error) = crate::operator_requests::upstream_contribution::install(self) {
            tracing::error!(%error, "upstream_contribution consumer registration failed");
        }
        crate::operator_requests::create_thread::spawn_recovery(self.clone());
        crate::operator_requests::create_bucket::spawn_recovery(self.clone());
        crate::operator_requests::search_upgrade::spawn_boot(self.clone());
        #[cfg(target_os = "macos")]
        if let Err(error) = crate::rebuilds::consumer::install(self) {
            tracing::error!(%error, "rebuild adapter registration failed");
        }
        crate::operator_requests::delivery::spawn(self.clone());
        crate::operator_requests::republish::spawn(self.clone());
        crate::orchestrator::wakes::conditions::install_evaluator(self.clone());
        crate::orchestrator::host_network::spawn(self);
        crate::orchestrator::runner_storage::spawn(self);
        crate::orchestrator::inference_control::spawn_deployment_control(self.clone());
        crate::fleet::models::spawn(self.clone());
        crate::judgment::token_forecast::worker::spawn(self.clone());
        self.search_records.reserve_ahead(&self.db.local);
        let orch = self.clone();
        self.spawn_detached(async move {
            let mut ticks = tokio::time::interval(std::time::Duration::from_secs(60));
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                if let Err(error) = crate::fleet::absence::sweep(&orch).await {
                    log::warn!("executor absence monitor: {error}; retried next pass");
                }
            }
        });
        crate::orchestrator::inference_verify::spawn_recovery(self.clone());
        crate::orchestrator::inference_metrics::spawn_engine_metrics(self.clone());
        crate::node_scratch::lifecycle::ensure_subscribed(self);
        let (object_plane, config_dir) = (self.object_plane.clone(), self.config_dir.clone());
        self.spawn_detached(async move {
            let _ = tokio::task::spawn_blocking(move || {
                object_plane.reclaim_orphaned_uploads(&config_dir)
            })
            .await;
        });
        let orchestrator = self.object_grant_issuer();
        if let Some(writer) = self
            .object_plane
            .grant_events
            .writer(self.db.local.clone(), orchestrator)
        {
            self.spawn_detached(writer.run());
        }
        let mirror_orch = self.clone();
        self.spawn_detached(async move {
            let interval = std::time::Duration::from_secs(30);
            let mut ticks =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let orch = mirror_orch.clone();
                orch.object_plane.prune_replication();
                let _ = tokio::task::spawn_blocking(move || {
                    orch.refresh_object_mirror_assignments(None)
                })
                .await;
            }
        });
        let config_dir = self.config_dir.clone();
        self.spawn_detached(async move {
            let mut ticks = tokio::time::interval(std::time::Duration::from_secs(24 * 60 * 60));
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let home = config_dir.clone();
                match tokio::task::spawn_blocking(move || {
                    cairn_core_base::project_config_store::sweep_views(&home, Default::default())
                })
                .await
                {
                    Ok(Ok(swept)) if swept != Default::default() => {
                        log::info!("project config views retired: {swept:?}");
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => log::warn!("project config view retention: {error}"),
                    Err(error) => log::warn!("project config view retention task: {error}"),
                }
            }
        });
        self.agent_memory
            .start(self.process_state.clone(), self.services.emitter.clone());
    }

    pub fn session_visibility(&self) -> &crate::embeddings::visibility::SessionVisibility {
        &self.session_visibility
    }

    pub async fn stop_embed_worker(&self) {
        if let Some(sender) = self.embed_tx.lock().unwrap().take() {
            sender.close();
        }
        let worker = self.embed_join.lock().unwrap().take();
        if let Some(worker) = worker {
            if let Err(error) = worker.await {
                log::warn!("Embedding worker stopped before its final flush: {error}");
            }
        }
    }

    pub fn start_embed_worker(&self) {
        let mut running = self.embed_join.lock().unwrap();
        if running.as_ref().is_some_and(|worker| !worker.is_finished()) {
            return;
        }
        let (tx, rx) = crate::embeddings::worker::EmbedSender::channel();
        let worker = spawn_embed_worker(
            rx,
            self.embedder(),
            self.db.clone(),
            self.vibe_state.clone(),
            self.services.emitter.clone(),
            self.session_visibility(),
        );
        if let Some(previous) = self.embed_tx.lock().unwrap().replace(tx) {
            previous.close();
        }
        *running = Some(worker);
        drop(running);

        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let keeper = orch.space_keeper();
            if let Err(error) = orch.activate_requested_embedding(Trigger::Startup).await {
                log::warn!("embedding setup at startup: {error}");
            }
            let consented: Arc<dyn Fn() -> bool + Send + Sync> = {
                let orch = orch.clone();
                Arc::new(move || orch.history_consented())
            };
            crate::embeddings::turns::spawn_turn_embedding_sweep(keeper.clone(), consented.clone());
            orch.semantic_search().spawn_keeper(keeper.clone());
            crate::embeddings::resources::spawn_resource_sweep(
                keeper.clone(),
                consented.clone(),
                Arc::new(orch.clone()),
            );
            if let Some(vibes) = orch.vibe_state.clone() {
                crate::embeddings::vibe_recompute::spawn_vibe_axes_recompute(
                    keeper, vibes, consented,
                );
            }
        });
    }

    pub fn space_keeper(&self) -> Arc<SpaceKeeper> {
        Arc::new(SpaceKeeper::with_state(
            self.db.local.clone(),
            self.embedder(),
            self.embed_tx.clone(),
            self.embed_space.clone(),
        ))
    }

    pub(crate) fn remember_review_durability_error(
        &self,
        job_id: &str,
        failure: crate::execution::checks_turn_end::ReviewDurabilityError,
    ) {
        let mut errors = self
            .review_durability_errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let errors = errors.entry(job_id.to_string()).or_default();
        if !errors.contains(&failure) {
            errors.push(failure);
        }
    }

    pub(crate) fn review_durability_errors(
        &self,
        job_id: &str,
    ) -> Vec<crate::execution::checks_turn_end::ReviewDurabilityError> {
        self.review_durability_errors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .cloned()
            .unwrap_or_default()
    }

    fn review_log_generation(&self, job_id: &str) -> ReviewLogGeneration {
        self.review_log_generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(job_id.to_string())
            .or_default()
            .clone()
    }

    pub(crate) fn register_review_log_generation(&self, job_id: &str, attempt_id: &str) {
        *self
            .review_log_generation(job_id)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(attempt_id.to_string());
    }

    // WHY: `write` runs under the per-job generation lock, which slot acquisition
    // takes after the in-flight lock, so `write` must never re-enter slot acquisition.
    pub(crate) fn with_current_review_log_generation<T>(
        &self,
        job_id: &str,
        attempt_id: &str,
        write: impl FnOnce() -> T,
    ) -> Option<T> {
        let generation = self.review_log_generation(job_id);
        let current = generation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if current.as_deref() != Some(attempt_id) {
            return None;
        }
        Some(write())
    }

    pub fn try_begin_turn_end_checks(
        &self,
        job_id: &str,
        attempt_id: &str,
    ) -> Result<TurnEndSlot, TurnEndSlotHeld> {
        let mut map = self
            .turn_end_checks_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.contains_key(job_id) {
            return Err(TurnEndSlotHeld);
        }
        // WHY: registration and writes share the generation lock, so a detached old
        // writer already inside it finishes before the new generation is installed.
        self.register_review_log_generation(job_id, attempt_id);
        let cancel = TurnEndCancel::for_attempt(attempt_id);
        map.insert(job_id.to_string(), cancel.clone());
        drop(map);
        if let Ok(mut jobs) = self.recent_turn_end_check_requests.lock() {
            jobs.remove(job_id);
        }
        self.invalidate_node_check_status(job_id, "check-submission");
        Ok(TurnEndSlot {
            orch: self.clone(),
            job_id: job_id.to_string(),
            attempt_id: attempt_id.to_string(),
            cancel,
            settled: false,
        })
    }

    pub(crate) fn owe_turn_end_successor(&self, job_id: &str) -> bool {
        let map = self
            .turn_end_checks_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match map.get(job_id) {
            Some(holder) => {
                holder.owe_successor();
                true
            }
            None => false,
        }
    }

    fn end_turn_end_checks(&self, job_id: &str, owner: &TurnEndCancel) -> bool {
        let released = {
            let mut map = self
                .turn_end_checks_in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if map.get(job_id).is_some_and(|held| held.same_wave(owner)) {
                map.remove(job_id);
                true
            } else {
                false
            }
        };
        self.invalidate_node_check_status(job_id, "check-settlement");
        released
    }

    pub fn turn_end_checks_in_flight(&self, job_id: &str) -> bool {
        self.turn_end_checks_in_flight
            .lock()
            .map(|map| map.contains_key(job_id))
            .unwrap_or(false)
    }

    pub(crate) fn begin_write_checks(&self, job_id: &str) {
        if let Ok(mut jobs) = self.write_checks_in_flight.lock() {
            *jobs.entry(job_id.to_string()).or_default() += 1;
        }
        self.invalidate_node_check_status(job_id, "head-tree-or-write-check-submission");
    }

    pub(crate) fn end_write_checks(&self, job_id: &str) {
        if let Ok(mut jobs) = self.write_checks_in_flight.lock() {
            if let Some(count) = jobs.get_mut(job_id) {
                *count -= 1;
                if *count == 0 {
                    jobs.remove(job_id);
                }
            }
        }
        self.invalidate_node_check_status(job_id, "write-check-settlement-or-result");
    }

    pub(crate) fn write_checks_in_flight(&self, job_id: &str) -> bool {
        self.write_checks_in_flight
            .lock()
            .map(|jobs| jobs.contains_key(job_id))
            .unwrap_or(false)
    }

    pub fn turn_end_check_runtime_status(&self, job_id: &str) -> Option<TurnEndCheckRuntimeStatus> {
        self.turn_end_checks_in_flight
            .lock()
            .ok()?
            .get(job_id)?
            .runtime_status()
    }

    pub(crate) fn recent_turn_end_check_request_ids(
        &self,
        job_id: &str,
    ) -> HashMap<String, String> {
        self.recent_turn_end_check_requests
            .lock()
            .ok()
            .and_then(|jobs| jobs.get(job_id).cloned())
            .unwrap_or_default()
    }

    pub(crate) fn set_turn_end_check_request_id(
        &self,
        job_id: &str,
        check_name: String,
        request_id: String,
    ) {
        if let Ok(mut jobs) = self.recent_turn_end_check_requests.lock() {
            jobs.entry(job_id.to_string())
                .or_default()
                .insert(check_name.clone(), request_id.clone());
        }
        if let Ok(checks) = self.turn_end_checks_in_flight.lock() {
            if let Some(cancel) = checks.get(job_id) {
                cancel.set_request_id(check_name, request_id);
            }
        }
    }

    pub(crate) fn turn_end_wave_handle(&self, job_id: &str) -> Option<TurnEndCancel> {
        self.turn_end_checks_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .cloned()
    }

    pub fn cancel_turn_end_checks(&self, job_id: &str, reason: TurnEndCancelReason) -> bool {
        let signalled = match self.turn_end_checks_in_flight.lock() {
            Ok(map) => match map.get(job_id) {
                Some(cancel) => {
                    cancel.cancel(reason);
                    true
                }
                None => false,
            },
            Err(_) => false,
        };
        self.invalidate_node_check_status(job_id, "cancellation");
        signalled
    }

    pub fn invalidate_node_check_status(&self, job_id: &str, reason: &'static str) {
        self.node_check_status_cache.invalidate(job_id, reason);
    }

    pub(crate) fn invalidate_project_check_results(&self, project_id: &str) {
        self.node_check_status_cache
            .invalidate_project_results(project_id);
    }

    pub fn pr_refresh_cache(
        &self,
    ) -> &crate::orchestrator::generation_cache::GenerationCache<
        Arc<crate::merge_requests::snapshot::PrSnapshot>,
    > {
        &self.pr_refresh_cache
    }
    pub fn invalidate_pr_refresh(&self, job_id: &str, reason: &'static str) {
        self.pr_refresh_cache.invalidate(job_id, reason);
    }

    pub fn register_hold_source(&self, source: Arc<dyn crate::notifications::HoldSource>) {
        self.hold_sources.register(source);
        self.announce_holds_changed();
    }

    pub(crate) fn announce_holds_changed(&self) {
        let _ = self.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": crate::notifications::HOLDS_TABLE, "action": "update"}),
        );
    }

    pub fn start_anon_device(&self) {
        let orch = self.clone();
        let anon = self.anon_device_manager.clone();
        cairn_common::task::spawn(async move {
            loop {
                let gateway = cairn_models::types::embedding::CAIRN_GATEWAY_KEY;
                let gateway_requested = orch.embedding_selection().is_some_and(|selection| {
                    selection
                        .split_once('/')
                        .is_some_and(|(provider, _)| provider == gateway)
                });
                let needs_activation =
                    gateway_requested && anon.get_anon_jwt().ok().flatten().is_none();
                anon.ensure_registered().await;
                if needs_activation && anon.get_anon_jwt().ok().flatten().is_some() {
                    orch.retry_workspace_embedding_for(
                        cairn_models::types::embedding::CAIRN_GATEWAY_KEY,
                    );
                }
                tokio::time::sleep(tokio::time::Duration::from_secs(12 * 3600)).await;
            }
        });
    }

    pub async fn run_archival_maintenance(&self) {
        match cairn_core_base::archival::run_archival_sweep(&self.db.local).await {
            Ok(summary) => log::info!(
                "archival sweep: {} executions archived, {} failed ({})",
                summary.executions,
                summary.failed,
                summary.archive,
            ),
            Err(e) => log::warn!("archival sweep failed: {e}"),
        }
    }

    pub async fn run_archive_offload(&self) {
        let report = cairn_core_base::archival::offload::run_offload_pass(
            &self.db.local,
            cairn_core_base::archival::offload::OffloadBudget::PRODUCTION,
        )
        .await;
        if report.error.is_some() {
            log::warn!("archive offload: {report}");
        } else {
            log::info!("archive offload: {report}");
        }
    }

    pub async fn history_window(&self) -> cairn_db::storage::history_pack::budget::HistoryWindow {
        let settings = crate::config::settings::load_archive_settings(&self.config_dir);
        cairn_db::storage::history_pack::budget::current_window(
            &self.db.local,
            settings.hot_window_secs(),
            u64::try_from(settings.db_budget_bytes()).unwrap_or(0),
        )
        .await
    }

    pub async fn run_history_pack(&self) {
        let settings = crate::config::settings::load_archive_settings(&self.config_dir);
        let window = self.history_window().await;
        if window.pressure {
            log::info!("history pack: storage pressure, {window}");
        }
        let report = cairn_core_base::archival::pack::run_pack_pass(
            &self.db.local,
            cairn_core_base::archival::pack::PackPolicy {
                window_secs: window.window_secs,
                bytes_per_row: settings.estimate_bytes_per_event_row,
            },
            cairn_core_base::archival::pack::PackBudget::PRODUCTION,
        )
        .await;
        if report.halted || !report.failed.is_empty() || report.has_sha_mismatches() {
            log::warn!("history pack: {report}");
        } else {
            log::info!("history pack: {report}");
        }
    }

    pub fn db_budget_bytes(&self) -> i64 {
        crate::config::settings::load_archive_settings(&self.config_dir).db_budget_bytes()
    }

    pub(crate) fn config_dir_path(&self) -> &std::path::Path {
        &self.config_dir
    }

    pub fn check_in_risk(&self) -> crate::judgment::check_in_risk::CheckInRiskService {
        crate::judgment::check_in_risk::CheckInRiskService::new(self.clone())
    }

    // WHY: only the private database is evicted; a delete in a team replica would
    // replicate to every member.
    pub async fn run_retention_maintenance(
        &self,
        state: &mut cairn_db::storage::retention::EvictorState,
    ) {
        use cairn_db::storage::retention::{run_pass, EvictorBudget, PassEnd};
        let window = self.history_window().await;
        state.history_window = Some(window.window_secs);
        log::info!("retention pass: history {window}");
        let report = run_pass(
            &self.db.local,
            chrono::Utc::now().timestamp(),
            EvictorBudget::PRODUCTION,
            state,
        )
        .await;
        let failed = report.end == PassEnd::FoldFailed
            || report.folds.iter().any(|fold| !fold.succeeded())
            || report.rules.iter().any(|rule| rule.error.is_some());
        if failed {
            log::warn!("retention pass: {report}");
        } else {
            log::info!("retention pass: {report}");
        }
        {
            use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};
            self.fleet.runner_events().record(
                RunnerEvent::new(RunnerEventKind::RetentionPass)
                    .cause(report.to_string())
                    .detail(report.to_json()),
            );
        }
        match crate::execution::main_incidents_store::source_health(
            &self.db.local,
            None,
            None,
            chrono::Utc::now().timestamp(),
        )
        .await
        {
            Ok(health) if health.holds_anything() => log::warn!("retention hold: {health}"),
            Err(error) => log::warn!("retention incident holds could not be read: {error}"),
            _ => {}
        }
    }

    pub async fn run_integrity_sweep_when_host_allows(
        &self,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        integrity_sweep::run(&self.db.local, &self.fleet, shutdown).await;
    }

    pub fn spawn_integrity_sweep(&self, shutdown: tokio::sync::watch::Receiver<bool>) {
        let db = self.db.local.clone();
        let fleet = self.fleet.clone();
        cairn_common::task::spawn(async move { integrity_sweep::run(&db, &fleet, shutdown).await });
    }

    pub fn spawn_thread_object_drops(&self) {
        let db = self.db.local.clone();
        cairn_common::task::spawn(async move {
            match cairn_core_base::projects::thread_objects::drop_retired(&db).await {
                Ok(0) => {}
                Ok(dropped) => {
                    log::info!("dropped {dropped} thread objects of deleted projects");
                }
                Err(error) => {
                    log::warn!("thread objects of deleted projects are still owed a drop: {error}")
                }
            }
        });
    }

    pub fn spawn_attention_retirement_backfill(&self) {
        let db = self.db.local.clone();
        cairn_common::task::spawn(async move {
            if let Err(e) =
                crate::orchestrator::attention_retirement::run_retirement_backfill(&db).await
            {
                log::warn!("attention retirement backfill failed: {e}");
            }
        });
    }

    pub fn spawn_scratch_maintenance(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let mut interval =
                tokio::time::interval(crate::scratch::residences::MAINTENANCE_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                let Some(_pass) = orch.quiesce.admit() else {
                    continue;
                };
                crate::scratch::residences::maintain(&orch).await;
            }
        });
    }

    pub fn spawn_toolchain_identity_refresh(&self) {
        cairn_common::task::spawn(async move {
            let every = cairn_checkenv::HOST_IDENTITY_REFRESH_INTERVAL;
            let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                match tokio::task::spawn_blocking(cairn_checkenv::refresh_toolchain_identity).await
                {
                    Ok(Some(identity)) => log::info!(
                        "the host toolchain identity changed to {identity}; expectations and keys from here use it"
                    ),
                    Ok(None) => {}
                    Err(error) => log::warn!("host toolchain re-probe failed: {error}"),
                }
            }
        });
    }

    pub fn spawn_archival_maintenance(&self) {
        cairn_core_base::execution_outputs::spawn_maintenance(
            self.db.clone(),
            self.config_dir.clone(),
        );
        use cairn_core_base::archival::offload::OFFLOAD_ENV;
        let offload_setting = std::env::var(OFFLOAD_ENV).ok();
        let offload = cairn_core_base::archival::switch_enabled(offload_setting.as_deref());
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let mut interval =
                tokio::time::interval(cairn_core_base::archival::sweep::SWEEP_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                let Some(_pass) = orch.quiesce.admit() else {
                    continue;
                };
                orch.run_archival_maintenance().await;
            }
        });
        use cairn_core_base::archival::offload::FIRST_PASS_DELAY;
        if offload {
            log::info!(
                "archive offload: on ({OFFLOAD_ENV}={offload_setting:?}), first pass in {FIRST_PASS_DELAY:?}, then every {:?}",
                cairn_core_base::archival::sweep::SWEEP_INTERVAL
            );
            let orch = self.clone();
            cairn_common::task::spawn(async move {
                let period = cairn_core_base::archival::sweep::SWEEP_INTERVAL;
                let mut interval = tokio::time::interval_at(
                    tokio::time::Instant::now() + FIRST_PASS_DELAY,
                    period,
                );
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    interval.tick().await;
                    let Some(_pass) = orch.quiesce.admit() else {
                        continue;
                    };
                    orch.run_archive_offload().await;
                }
            });
        } else {
            log::warn!(
                "archive offload: off ({OFFLOAD_ENV}={offload_setting:?}); inline archival bytes stay in the database"
            );
        }
        use cairn_core_base::archival::pack::{PACK_ENV, PACK_FIRST_PASS_DELAY};
        let pack_setting = std::env::var(PACK_ENV).ok();
        if cairn_core_base::archival::switch_enabled(pack_setting.as_deref()) {
            let window_days =
                crate::config::settings::load_archive_settings(&self.config_dir).hot_window_days();
            log::info!(
                "history pack: on ({PACK_ENV}={pack_setting:?}), scopes resolved executions and pre-compaction thread ranges, hot window {window_days} d, first pass in {}s, then every {}s",
                PACK_FIRST_PASS_DELAY.as_secs(),
                cairn_core_base::archival::sweep::SWEEP_INTERVAL.as_secs()
            );
            let orch = self.clone();
            cairn_common::task::spawn(async move {
                let period = cairn_core_base::archival::sweep::SWEEP_INTERVAL;
                let mut interval = tokio::time::interval_at(
                    tokio::time::Instant::now() + PACK_FIRST_PASS_DELAY,
                    period,
                );
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    interval.tick().await;
                    let Some(_pass) = orch.quiesce.admit() else {
                        continue;
                    };
                    orch.run_history_pack().await;
                }
            });
        } else {
            log::warn!(
                "history pack: off ({PACK_ENV}={pack_setting:?}); no history packs are written"
            );
        }
        use cairn_core_base::archival::remote_migration::{
            should_spawn, MIGRATE_ENV, MIGRATE_FIRST_PASS_DELAY, MIGRATE_INTERVAL,
        };
        let migrate_setting = std::env::var(MIGRATE_ENV).ok();
        if let Some(archive) = self.remote_archive.clone() {
            if should_spawn(Some(&archive), migrate_setting.as_deref()) {
                log::info!(
                    "archive migration: on ({MIGRATE_ENV}={migrate_setting:?}), draining {} to {}, first pass in {}s",
                    archive.legacy_root().map(|root| root.display().to_string()).unwrap_or_default(),
                    archive.description(),
                    MIGRATE_FIRST_PASS_DELAY.as_secs(),
                );
                self.db.mark_archive_drain_spawned();
                let db = self.db.local.clone();
                let gate = self.quiesce.clone();
                cairn_common::task::spawn(async move {
                    tokio::time::sleep(MIGRATE_FIRST_PASS_DELAY).await;
                    loop {
                        let Some(pass) = gate.admit() else {
                            tokio::time::sleep(MIGRATE_INTERVAL).await;
                            continue;
                        };
                        let report = cairn_core_base::archival::remote_migration::run_migration_pass(
                            &db,
                            &archive,
                            cairn_core_base::archival::remote_migration::MigrateBudget::PRODUCTION,
                        )
                        .await;
                        drop(pass);
                        if report.halted.is_some()
                            || !report.failed.is_empty()
                            || !report.corrupt.is_empty()
                        {
                            log::warn!("archive migration: {report}");
                        } else {
                            log::info!("archive migration: {report}");
                        }
                        tokio::time::sleep(if report.settled {
                            cairn_core_base::archival::sweep::SWEEP_INTERVAL
                        } else {
                            MIGRATE_INTERVAL
                        })
                        .await;
                    }
                });
            } else if archive.legacy_root().is_some() {
                log::warn!(
                    "archive migration: off ({MIGRATE_ENV}={migrate_setting:?}); the file archive stays where it is and is read through"
                );
            }
        }
        crate::buckets::gc::spawn(self);
        use cairn_db::storage::retention::{evictor_enabled, EVICTOR_ENV};
        let setting = std::env::var(EVICTOR_ENV).ok();
        if !evictor_enabled(setting.as_deref()) {
            log::warn!("retention evictor: off ({EVICTOR_ENV}={setting:?}); nothing is evicted");
            return;
        }
        log::info!(
            "retention evictor: on ({EVICTOR_ENV}={setting:?}), every {:?}, at most {} fold(s) a pass",
            cairn_db::storage::retention::PASS_INTERVAL,
            cairn_db::storage::retention::EvictorBudget::PRODUCTION.folds_per_pass,
        );
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let period = cairn_db::storage::retention::PASS_INTERVAL;
            let mut interval =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut state = cairn_db::storage::retention::EvictorState::default();
            loop {
                interval.tick().await;
                orch.run_retention_maintenance(&mut state).await;
            }
        });
    }

    pub async fn run_analytics_rollup_backfill(&self) {
        if let Err(e) = cairn_analytics::run_historical_backfill(&self.db.local).await {
            log::warn!("analytics rollup backfill failed: {e}");
        }
    }

    pub fn spawn_analytics_rollup_backfill(&self) {
        let db = self.db.local.clone();
        cairn_common::task::spawn(async move {
            if let Err(e) = cairn_analytics::run_historical_backfill(&db).await {
                log::warn!("analytics rollup backfill failed: {e}");
            }
        });
    }

    pub async fn run_delegated_packet_backfill(&self) {
        match cairn_workflow::delegated_packets::run_backfill(&self.db.local).await {
            Ok(report) if report.packets > 0 || !report.completed => {
                log::info!("delegated packet backfill: {report:?}");
            }
            Ok(_) => {}
            Err(e) => log::warn!("delegated packet backfill failed: {e}"),
        }
    }

    pub fn spawn_delegated_packet_backfill(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_delegated_packet_backfill().await });
    }

    pub fn spawn_changed_files_backfill(&self) {
        let db = self.db.local.clone();
        cairn_common::task::spawn(async move {
            match crate::merge_requests::changed_files_backfill::run_changed_files_backfill(&db)
                .await
            {
                Ok(report) if report.filled > 0 || report.unreadable > 0 => {
                    log::info!("changed-files backfill: {report:?}");
                }
                Ok(_) => {}
                Err(error) => log::warn!("{error}"),
            }
        });
    }

    pub async fn run_cached_result_slimming(&self) {
        use crate::execution::cached_result_slimming::{slim_cached_results, SlimmingBudget};
        match slim_cached_results(&self.db.local, SlimmingBudget::PRODUCTION).await {
            Ok(report) if report.rows_read > 0 => log::info!(
                "cached result slimming: read {} rows, rewrote {} ({} -> {} bytes), {} changed \
                 under the walk, {} fold(s){}",
                report.rows_read,
                report.rewritten,
                report.bytes_before,
                report.bytes_after,
                report.contended,
                report.folds,
                if report.completed { "; complete" } else { "" },
            ),
            Ok(_) => {}
            Err(e) => log::warn!("cached result slimming failed: {e}"),
        }
    }

    pub fn spawn_cached_result_slimming(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_cached_result_slimming().await });
    }

    pub async fn run_skill_prompt_sharing(&self) {
        use crate::execution::skill_prompt_sharing::{share_snapshot_skill_prompts, PAGE_PAUSE};
        match share_snapshot_skill_prompts(&self.db.local, PAGE_PAUSE).await {
            Ok(report) if report.rows_read > 0 => log::info!(
                "skill prompt sharing: read {} snapshots in {} pages, rewrote {} ({} -> {} bytes), \
                 {} changed under the walk, longest write {} ms, {} fold(s){}",
                report.rows_read,
                report.pages,
                report.rewritten,
                report.bytes_before,
                report.bytes_after,
                report.contended,
                report.longest_write.as_millis(),
                report.folds,
                if report.completed { "; complete" } else { "" },
            ),
            Ok(_) => {}
            Err(e) => log::warn!("skill prompt sharing failed: {e}"),
        }
    }

    pub fn spawn_skill_prompt_sharing(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_skill_prompt_sharing().await });
    }

    pub async fn run_check_pass_backlog(&self) {
        use crate::execution::check_pass_backlog::drain_check_pass_backlog;
        match drain_check_pass_backlog(&self.db.local).await {
            Ok(Some(report)) => log::info!(
                "check pass backlog: folded {} rows in {} pages, longest write {} ms, \
                 stood aside {} time(s), stalled {} time(s), {} fold(s){}",
                report.folded,
                report.pages,
                report.longest_write.as_millis(),
                report.yields,
                report.stalls,
                report.folds,
                if report.completed { "; complete" } else { "" },
            ),
            Ok(None) => {}
            Err(e) => log::warn!("check pass backlog failed: {e}"),
        }
    }

    pub fn spawn_check_pass_backlog(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_check_pass_backlog().await });
    }

    pub fn spawn_recipe_scheduler(&self) {
        crate::execution::scheduler::spawn_recipe_scheduler(self.clone());
    }

    pub fn spawn_durable_wait_scheduler(&self) {
        crate::runs::durable_suspend::spawn_scheduler(self.clone());
    }

    pub async fn reconcile_owned_waits(&self) {
        crate::runs::durable_suspend::reconcile(self).await;
    }

    pub(crate) fn restart_resume_boot_pass_over(&self) -> bool {
        self.restart_resume_boot_pass_over
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn mark_restart_resume_boot_pass_over(&self) {
        self.restart_resume_boot_pass_over
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn spawn_restart_resume_obligation(&self) -> tokio::task::JoinHandle<()> {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let boot = orch.clone();
            if let Err(error) = tokio::task::spawn_blocking(move || {
                crate::runs::queries::resume_jobs_interrupted_by_restart(
                    &boot,
                    chrono::Utc::now().timestamp(),
                )
            })
            .await
            {
                log::warn!("Boot resume of restart-interrupted jobs did not complete: {error}");
            }
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(PROCESS_SWEEP_INTERVAL_SECS));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                interval.tick().await;
                let pass = orch.clone();
                if let Err(error) = tokio::task::spawn_blocking(move || {
                    crate::runs::queries::resume_owed_restart_turns(
                        &pass,
                        chrono::Utc::now().timestamp(),
                    )
                })
                .await
                {
                    log::warn!("Restart resume pass did not complete: {error}");
                }
            }
        })
    }

    pub async fn redispatch_crashed_workflows(&self) {
        crate::execution::jobs::redispatch_crashed_workflows(self).await;
    }

    pub async fn heal_stuck_delegated_children(&self) {
        for db in self.db.all_dbs().await {
            match cairn_workflow::transitions::outcome::repair_false_completion(&db).await {
                Ok(changed) if changed > 0 => {
                    log::info!("Reprojected {changed} falsely complete issues")
                }
                Ok(_) => {}
                Err(error) => log::warn!("Failed to repair completion projections: {error}"),
            }
        }
        crate::execution::advancement::heal_stuck_delegated_children(self).await;
    }

    pub async fn replay_owed_turn_end_tails(&self) {
        let orch = self.clone();
        if let Err(error) = tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::replay_owed_turn_end_tails(&orch)
        })
        .await
        {
            log::error!("Owed turn-end tail replay failed: {error}");
        }
    }

    pub async fn deliver_pending_artifact_revisions_on_startup(&self) {
        crate::execution::artifact_revisions::deliver_pending_revisions(self).await;
    }

    pub async fn fail_orphaned_calls_on_startup(
        &self,
        orphans: std::sync::Arc<dyn crate::agent_process::orphan::ProcessTable>,
    ) {
        crate::execution::jobs::fail_orphaned_calls_on_startup(self, orphans).await;
    }

    pub async fn log_unconfirmed_launch_sessions_on_startup(&self) {
        crate::sessions::log_unconfirmed_launch_sessions_on_startup(self).await;
    }

    pub async fn recover_inline_account_attempts_on_startup(&self) {
        if let Err(error) =
            crate::operator_requests::settings_change::recover_inline_account_attempts(self).await
        {
            tracing::warn!(%error, "Could not settle interrupted Accounts confirmations");
        }
    }

    pub async fn reconcile_turn_end_check_attempts_on_startup(&self) {
        crate::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(self).await;
    }

    pub fn spawn_main_cadence_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::execution::checks_main::arm_at_boot(&orch).await;
        });
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::execution::checks::requests::rearm_at_boot(&orch).await;
        });
    }

    pub fn main_cadence_backstop_wired(&self) -> bool {
        crate::execution::checks_main::backstop::wired(self)
    }

    pub fn spawn_publications_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::publications::boot(&orch).await;
        });
    }

    pub fn spawn_services_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            cairn_fleet::project_services::sources::start_at_boot(&orch).await;
        });
    }

    pub fn spawn_default_advance_reconcile(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::projects::crud::reconcile_project_repositories(&orch.db.local).await;
            // WHY: the catch-up and merges resolve onto the stored default branch,
            // so this repair must land first.
            crate::projects::crud::reconcile_default_branches(&orch).await;

            crate::orchestrator::base_advance::reconcile_startup_remote_default_advances(&orch)
                .await;
            // WHY: what follows waits for the catch-up so it reads the base tip the
            // runner just brought current.
            crate::search::sources::start(&orch).await;
            crate::execution::checks_main::origin_observed(&orch).await;
            cairn_fleet::project_services::sources::start_project_launch_services(&orch).await;
            crate::orchestrator::base_branch_sync::spawn_base_branch_poll(&orch);
            crate::orchestrator::wakes::evaluate_pending_rebuild_wakes(&orch).await;
            crate::orchestrator::wakes::measures::validate_pending_measures_at_boot(&orch).await;
            crate::orchestrator::wakes::metrics::validate_pending_metrics_at_boot(&orch).await;
            crate::issues::criteria::start_awaiting_boot_at_boot(&orch).await;
        });
    }

    pub fn spawn_base_advance_upkeep(&self) {
        let orch = self.clone();
        let queue = Arc::new(crate::orchestrator::base_advance::retirement::LegacyQueue::default());
        cairn_common::task::spawn(async move {
            let mut recovered = false;
            loop {
                let (pass, queue) = (orch.clone(), queue.clone());
                let retired = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let reported = retired.clone();
                let joined = crate::orchestrator::base_advance::supervised_sweep_pass(async move {
                    let complete =
                        crate::orchestrator::base_advance::retirement::upkeep_pass(&pass, &queue)
                            .await;
                    reported.store(complete, std::sync::atomic::Ordering::SeqCst);
                })
                .await;
                if let Err(error) = joined {
                    log::error!(
                        "base advance upkeep pass ended abnormally; retrying on the next cycle: \
                         {error}"
                    );
                }
                if !recovered && retired.load(std::sync::atomic::Ordering::SeqCst) {
                    recovered = true;
                    let recovery = orch.clone();
                    cairn_common::task::spawn(async move {
                        crate::orchestrator::base_advance::regenerate::recover_after_restart(
                            &recovery,
                        )
                        .await;
                        crate::orchestrator::base_advance::serve_pending_replay_requests(
                            &recovery, None,
                        )
                        .await;
                    });
                }
                tokio::time::sleep(crate::orchestrator::base_advance::retirement::UPKEEP_INTERVAL)
                    .await;
            }
        });
    }

    fn send_embed_job(&self, job: EmbedJob) {
        if let Ok(guard) = self.embed_tx.lock() {
            if let Some(tx) = guard.as_ref() {
                let _ = tx.send(job);
            }
        }
    }

    pub(crate) fn enqueue_event_embed(&self, session_id: &str, event_id: &str, text: String) {
        self.send_embed_job(EmbedJob::Event {
            session_id: session_id.to_owned(),
            event_id: event_id.to_string(),
            text,
            position: None,
        });
    }

    pub(crate) fn enqueue_position_embed(
        &self,
        session_id: &str,
        event_id: &str,
        kind: PositionKind,
        text: String,
        tokens: Option<i32>,
    ) {
        let weight = PositionConfig::default().weight_for(kind, tokens, &text);
        self.send_embed_job(EmbedJob::Event {
            session_id: session_id.to_owned(),
            event_id: event_id.to_string(),
            text,
            position: Some(PositionMeta::new(session_id, kind, weight)),
        });
    }

    pub fn enqueue_resource_embed(&self, uri: &str, text: String) {
        self.send_embed_job(EmbedJob::resource(uri, text));
    }

    pub fn enqueue_resource_delete(&self, uri: &str) {
        self.send_embed_job(EmbedJob::ResourceDelete {
            uri: uri.to_string(),
        });
    }

    pub(crate) fn collect_warm_if_needed(&self) -> Vec<String> {
        self.collect_warm(crate::agent_process::gc::SpawnRoom::NextProcess)
    }

    fn run_gc_lookup<T, F, Fut>(lookup: F) -> Option<T>
    where
        T: Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = T>,
    {
        cairn_core_base::storage::run_db_blocking(
            move || async move { Ok::<_, String>(lookup().await) },
        )
        .map_err(|error| log::error!("GC: database lookup failed: {error}"))
        .ok()
    }

    #[cfg(feature = "test-utils")]
    pub fn collect_warm_for_test(
        &self,
        spawn_room: crate::agent_process::gc::SpawnRoom,
    ) -> Vec<String> {
        self.collect_warm(spawn_room)
    }

    #[cfg(feature = "test-utils")]
    pub fn base_branch_sync(&self) -> &Arc<base_branch_sync::BaseBranchSyncRegistry> {
        &self.base_branch_sync
    }

    #[cfg(feature = "test-utils")]
    pub fn upstream_sync(&self) -> &Arc<upstream_sync::UpstreamSyncRegistry> {
        &self.upstream_sync
    }

    #[cfg(feature = "test-utils")]
    pub fn hold_sources(&self) -> &Arc<crate::notifications::HoldRegistry> {
        &self.hold_sources
    }

    #[cfg(feature = "test-utils")]
    pub fn automatic_compute_budget(&self) -> std::time::Duration {
        self.automatic_compute_budget
    }

    pub(crate) fn collect_warm(
        &self,
        spawn_room: crate::agent_process::gc::SpawnRoom,
    ) -> Vec<String> {
        let Some(gc) = self.warm_gc.as_ref().cloned() else {
            return Vec::new();
        };
        let process_state = self.process_state.clone();
        let dbs = self.db.clone();
        let Some(plan) = Self::run_gc_lookup(move || async move {
            gc.plan_evictions(&process_state, &dbs, spawn_room).await
        })
        .flatten() else {
            return Vec::new();
        };
        plan.walk(|run_id| self.retire_for_memory(run_id))
    }

    pub(crate) fn evict_one_warm_unit(
        &self,
        unit_holders: &std::collections::HashSet<String>,
    ) -> Option<String> {
        let gc = self.warm_gc.as_ref().cloned()?;
        let process_state = self.process_state.clone();
        let dbs = self.db.clone();
        let holders = unit_holders.clone();
        let order = Self::run_gc_lookup(move || async move {
            gc.unit_eviction_order(&process_state, &dbs, &holders).await
        })?;
        order
            .into_iter()
            .find(|run_id| self.retire_for_memory(run_id))
    }

    fn retire_for_memory(&self, run_id: &str) -> bool {
        #[cfg(test)]
        crate::agent_process::gc::test_hooks::before_warm_eviction_stop(&self.db.local, run_id);
        let short = &run_id[..run_id.len().min(8)];
        match lifecycle::retire_unowned_idle(self, run_id, lifecycle::RetireGrounds::MemoryPressure)
        {
            Ok(_) => {
                log::info!("GC: retired warm process {short}");
                true
            }
            Err(lifecycle::NotRetired::TeardownFailed(error)) => {
                log::error!("GC: could not stop warm process {run_id}: {error}");
                false
            }
            Err(refusal) => {
                log::info!(
                    "GC: left warm process {short} running: {}",
                    refusal.describe()
                );
                false
            }
        }
    }

    pub fn spawn_process_sweep(&self) {
        const SWEEP_INTERVAL: std::time::Duration =
            std::time::Duration::from_secs(PROCESS_SWEEP_INTERVAL_SECS);
        let recover = self.clone();
        cairn_common::task::spawn(async move {
            if let Err(error) = recover.recover_agy_profiles().await {
                log::warn!("Could not recover Antigravity profile operations: {error}");
            } else {
                recover.spawn_agy_usage_refresh();
            }
        });
        let orch = self.clone();
        let sign_in_notices = Arc::new(sign_in_notices::SignInExpiryNotices::new(
            self.credential_store.clone(),
        ));
        self.register_hold_source(sign_in_notices.clone());
        self.register_hold_source(crate::config::keychain_read::health_source(
            self.services.emitter.clone(),
        ));
        self.register_hold_source(crate::security::secret_store::start(
            self.services.emitter.clone(),
        ));
        self.spawn_pipe_floor();
        {
            let orch = self.clone();
            cairn_common::task::spawn(async move {
                let mut interval = tokio::time::interval(SWEEP_INTERVAL);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let workflow = crate::workflow_host::runtime(&orch);
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        cairn_workflow::advancement::recompute::repair_owed_sweeps(&workflow)
                    })
                    .await
                    {
                        log::error!("Owed execution sweep repair pass panicked: {error}");
                    }
                }
            });
        }
        cairn_common::task::spawn(async move {
            {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    orch.migrate_claude_homes();
                    orch.reconcile_subscription_periods();
                });
            }
            let mut interval = tokio::time::interval(SWEEP_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                interval.tick().await;
                {
                    let orch = orch.clone();
                    let sign_in_notices = sign_in_notices.clone();
                    tokio::task::spawn_blocking(move || {
                        orch.sweep_claude_credentials();
                        orch.keep_codex_logins_alive();
                        if sign_in_notices.changed(chrono::Utc::now().timestamp()) {
                            orch.announce_holds_changed();
                        }
                    });
                }
                orch.process_sweep_tick().await;
            }
        });
    }

    async fn process_sweep_tick(&self) {
        use crate::execution::{advancement, handoff_followup, jobs};

        let tick = sweep_tick::SweepTick::start();
        let orch = self.clone();
        // WHY: before the reconciler, which would otherwise settle a claim an
        // earlier runner left on its cut turn once the claim is 300 s old.
        {
            let orch = orch.clone();
            if let Err(error) = tick
                .blocking(move |tick| {
                    tick.run("hand_over_dead_recovery_claims", || {
                        lifecycle::hand_over_dead_recovery_claims(
                            &orch,
                            orch.boot_at,
                            chrono::Utc::now().timestamp(),
                        );
                    });
                })
                .await
            {
                log::error!("watchdog claim handover task failed: {error}");
            }
        }
        for db in orch.db.all_dbs().await {
            let reconciled = tick
                .time(
                    "reconcile_watchdog_leases",
                    crate::runs::watchdog_reconciler::reconcile_watchdog_leases(
                        &db,
                        crate::runs::watchdog_reconciler::ReconcileScope::Periodic,
                        chrono::Utc::now().timestamp(),
                        crate::runs::watchdog_reconciler::DEFAULT_HEARTBEAT_GRACE_SECS,
                        &orch,
                    ),
                )
                .await;
            match reconciled {
                Ok(report) => log::info!(
                    "Codex watchdog periodic reconciliation: inspected={}, recovered={}, lost_claim={}, failed={}, ambiguous_clock={}",
                    report.inspected,
                    report.recovered,
                    report.lost_claim,
                    report.recovery_failed,
                    report.ambiguous_clock
                ),
                Err(error) => {
                    log::error!("Codex watchdog periodic reconciliation failed: {error}")
                }
            }
            tick.time(
                "sweep_give_up_notices",
                lifecycle::sweep_give_up_notices(&orch, &db),
            )
            .await;
        }
        let workflow = crate::workflow_host::runtime(&orch);
        tick.time(
            "heal_failed_dependencies",
            cairn_workflow::advancement::recompute::heal_failed_dependencies(&workflow),
        )
        .await;
        tick.time(
            "sweep_stalled_children",
            lifecycle::sweep_stalled_children(&orch),
        )
        .await;
        tick.time(
            "sweep_turnless_calls",
            advancement::sweep_turnless_calls(&orch),
        )
        .await;
        tick.time(
            "heal_parked_parents",
            advancement::heal_parked_parents(&orch),
        )
        .await;
        tick.time(
            "sweep_unresumed_children",
            lifecycle::sweep_unresumed_children(&orch),
        )
        .await;
        tick.time(
            "sweep_stranded_yields",
            handoff_followup::sweep_stranded_yields(&orch),
        )
        .await;
        tick.time(
            "prune_ended_sessions",
            crate::authorization::containment_grants::prune_ended_sessions(&orch),
        )
        .await;
        tick.time("merge_queue_repair", merge_queue::repair::sweep(&orch))
            .await;
        tick.time(
            "sweep_undelivered_conflict_wakes",
            conflict_wake::sweep_undelivered(&orch),
        )
        .await;
        let swept = tick
            .blocking(move |tick| {
                tick.run("reap_stale_runs", || {
                    crate::runs::reap::reap_stale_runs(&orch);
                });
                tick.run("heal_settled_call_admissions", || {
                    jobs::heal_settled_call_admissions(&orch, None);
                });
                tick.run("sweep_missing_callbacks", || {
                    lifecycle::sweep_missing_callbacks(&orch);
                });
                tick.run("sweep_stranded_watchdog_jobs", || {
                    lifecycle::sweep_stranded_watchdog_jobs(&orch);
                });
                // WHY: before the warm trim, so a job whose warm process alone can
                // continue it is continued there rather than evicted.
                tick.run("sweep_unowned_running", || {
                    lifecycle::sweep_unowned_running(&orch);
                });
                tick.run("sweep_dead_air", || {
                    lifecycle::sweep_dead_air(&orch);
                });
                tick.run("resume_stranded_markers", || {
                    crate::execution::delegation::runtime::resume::resume_stranded_markers(&orch);
                });
                tick.run("sweep_process_lifetimes", || {
                    lifecycle::sweep_process_lifetimes(&orch);
                });
                tick.run("collect_warm", || {
                    orch.collect_warm(crate::agent_process::gc::SpawnRoom::None);
                });
                tick.run("trim_idle_pipe_budget", || {
                    orch.trim_idle_pipe_budget();
                });
                // WHY: after the warm trim, so a queue head measures the memory
                // that trim freed.
                tick.run("withdraw_orphaned_ordinary_admissions", || {
                    jobs::withdraw_orphaned_ordinary_admissions(&orch);
                });
                tick.run("promote_private_lanes", || {
                    jobs::promote_private_lanes_blocking(&orch);
                });
                tick.run("promote_call_lanes", || {
                    jobs::promote_call_lanes(&orch);
                });
                if let Some(gc) = orch.warm_gc.as_ref() {
                    tick.run("cleanup_stale_views", || {
                        gc.cleanup_stale_views();
                    });
                }
            })
            .await;
        if let Err(error) = swept {
            log::warn!("Process sweep task failed: {error}");
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn seed_model_catalog_for_test(&self, catalog: ProviderModelCatalog) {
        self.model_catalog
            .write()
            .unwrap()
            .insert(catalog.backend.clone(), catalog);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn cached_model_catalog_for_test(&self, backend: &str) -> ProviderModelCatalog {
        self.model_catalog.read().unwrap()[backend].clone()
    }

    pub fn get_model_catalog(&self) -> Vec<ProviderModelCatalog> {
        let mut providers: Vec<_> = match self.model_catalog.read() {
            Ok(catalog) => catalog.values().cloned().collect(),
            Err(_) => return Vec::new(),
        };
        for provider in &mut providers {
            if provider.backend == crate::backends::inference::INFERENCE_BACKEND_KEY {
                crate::backends::inference::live_catalog(self, provider);
            }
        }
        providers.sort_by(|a, b| a.backend.cmp(&b.backend));
        providers
    }

    pub fn store_provider_usage_snapshot(&self, snapshot: ProviderUsageSnapshot) {
        self.store_provider_account_usage_snapshot(None, snapshot);
    }

    pub fn store_provider_account_usage_snapshot(
        &self,
        account_id: Option<String>,
        snapshot: ProviderUsageSnapshot,
    ) {
        let Some(stored) = self
            .provider_usage_snapshots
            .record(account_id.as_deref(), snapshot)
        else {
            return;
        };
        self.record_usage_readings(account_id.as_deref(), &stored);
        let _ = self.services.emitter.emit(
            "provider-usage-updated",
            serde_json::json!({
                "backend": stored.backend,
                "accountId": account_id,
                "snapshot": stored,
            }),
        );
    }

    pub(crate) fn clear_provider_account_usage_snapshot(&self, backend: &str, account_id: &str) {
        self.provider_usage_snapshots
            .remove(backend, Some(account_id));
        self.store_provider_account_usage_snapshot(
            Some(account_id.to_string()),
            ProviderUsageSnapshot {
                backend: backend.to_string(),
                source: "credential_generation".to_string(),
                captured_at: chrono::Utc::now().timestamp(),
                unsupported_reason: Some(
                    "Usage is refreshing after this profile signed in.".to_string(),
                ),
                ..Default::default()
            },
        );
    }

    pub fn store_context_token_snapshot(&self, state: ContextTokenState) {
        let Some(session_id) = state.session_id.clone() else {
            return;
        };
        {
            let Ok(mut guard) = self.context_token_snapshots.write() else {
                return;
            };
            guard.insert(session_id.clone(), state.clone());
        }

        let _ = self.services.emitter.emit(
            "context-tokens-updated",
            serde_json::json!({
                "sessionId": session_id,
                "state": state,
            }),
        );
    }

    pub async fn get_context_token_state(&self, session_id: &str) -> Option<ContextTokenState> {
        if let Some(state) = self
            .context_token_snapshots
            .read()
            .ok()
            .and_then(|guard| guard.get(session_id).cloned())
        {
            return Some(state);
        }

        // WHY: a team session's events live in its synced replica; a replica that
        // is not open yields no snapshot rather than the private database's empty one.
        let db = match cairn_core_base::routing::owning_db_for_session(&self.db, session_id).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!("Failed to resolve owning database for context token state: {error}");
                return None;
            }
        };
        let snapshot = match get_latest_context_token_event(db.clone(), session_id).await {
            Ok(snapshot) => snapshot,
            Err(error) => {
                log::warn!("Failed to derive context token state from events: {error}");
                None
            }
        };
        let Some(snapshot) = snapshot else {
            let mut estimate = cairn_db::storage::get_latest_context_estimate(db, session_id)
                .await
                .inspect_err(|error| log::warn!("Failed to read a context estimate: {error}"))
                .ok()
                .flatten()?;
            if estimate.context_window.is_none() {
                estimate.context_window = self.context_window_for_context_tokens(
                    &estimate.backend,
                    estimate.model.as_deref(),
                );
            }
            if let Ok(mut guard) = self.context_token_snapshots.write() {
                guard.insert(session_id.to_string(), estimate.clone());
            }
            return Some(estimate);
        };
        let context_window = if snapshot
            .backend
            .eq_ignore_ascii_case(crate::backends::CLAUDE_FAMILY_BACKEND)
        {
            use cairn_models::types::catalog::{
                claude_reported_context_window, claude_session_window,
            };
            let resolved = snapshot.resolved_model.as_deref();
            let reported = snapshot
                .model_usage
                .as_ref()
                .and_then(|usage| claude_reported_context_window(usage, resolved));
            claude_session_window(reported, resolved, snapshot.model.as_deref())
        } else {
            self.context_window_for_context_tokens(&snapshot.backend, snapshot.model.as_deref())
        };
        let state = snapshot.into_state(context_window);

        if let Ok(mut guard) = self.context_token_snapshots.write() {
            guard.insert(session_id.to_string(), state.clone());
        }
        Some(state)
    }

    pub(crate) fn context_window_for_context_tokens(
        &self,
        backend: &str,
        model: Option<&str>,
    ) -> Option<i64> {
        let catalog = self.model_catalog.read().ok();
        let discovered = catalog
            .as_ref()
            .and_then(|catalog| catalog.get(&backend.to_lowercase()))
            .map(|entry| entry.models.as_slice())
            .unwrap_or_default();
        cairn_models::types::catalog::context_window(backend, model, discovered)
    }

    pub(crate) fn raw_inference_models(
        &self,
    ) -> Result<Vec<cairn_models::types::catalog::DiscoveredModel>, String> {
        let catalog = self
            .model_catalog
            .read()
            .map_err(|error| error.to_string())?;
        Ok(catalog
            .get(crate::backends::inference::INFERENCE_BACKEND_KEY)
            .map(|entry| entry.models.clone())
            .unwrap_or_default())
    }

    fn refresh_provider_model_catalog_blocking(&self, backend_name: &str) -> ProviderModelCatalog {
        let backend = backend_for_name(Some(backend_name));
        let (mut models, error) = if let Some(account_id) =
            cairn_models::types::catalog::custom_account_id(backend_name)
        {
            match crate::backends::custom::CustomProviderConfig::resolve(self, account_id, None) {
                Ok(config) => crate::backends::custom::models::discover_blocking(&config),
                Err(error) => (Vec::new(), Some(error)),
            }
        } else if backend_name == "claude" {
            crate::backends::claude::discover_catalog_blocking(self)
        } else if backend_name == "codex" {
            crate::backends::codex::discover_catalog_blocking(self)
        } else if backend_name == "ollama" {
            crate::backends::ollama::models::discover_catalog_blocking(self)
        } else if backend_name == crate::backends::actual::ACTUAL_BACKEND_KEY {
            crate::backends::actual::models::discover_catalog_blocking(self)
        } else if backend_name == crate::backends::inference::INFERENCE_BACKEND_KEY {
            crate::backends::inference::discover_catalog_blocking(self)
        } else if backend_name == crate::backends::openrouter::OPENROUTER_BACKEND_KEY {
            let previous = self
                .model_catalog
                .read()
                .ok()
                .and_then(|catalog| catalog.get(backend_name).map(|entry| entry.models.clone()))
                .unwrap_or_default();
            crate::backends::openrouter::discover_catalog_blocking(&previous)
        } else if backend_name == crate::backends::typesafe::TYPESAFE_BACKEND_KEY {
            crate::backends::typesafe::discover_catalog_blocking(self)
        } else {
            match backend.discover_models() {
                Ok(models) => (models, None),
                Err(error) => (Vec::new(), Some(error)),
            }
        };
        let mut refreshed_at = error.is_none().then(|| chrono::Utc::now().timestamp());
        if error.is_some() {
            if let Some(previous) = self
                .model_catalog
                .read()
                .ok()
                .and_then(|catalog| catalog.get(backend_name).cloned())
            {
                if models.is_empty() {
                    models = previous.models;
                    refreshed_at = previous.refreshed_at;
                } else if cairn_models::types::catalog::custom_account_id(backend_name).is_some() {
                    for model in previous.models {
                        if !models.iter().any(|known| known.id == model.id) {
                            models.push(model);
                        }
                    }
                }
            }
        }
        let entry = ProviderModelCatalog {
            backend: backend_name.to_string(),
            models,
            options: backend.option_descriptors(),
            refreshed_at,
            error,
        };
        let published = if let Ok(mut catalog) = self.model_catalog.write() {
            catalog.insert(backend_name.to_string(), entry.clone());
            true
        } else {
            false
        };
        crate::token_meters::set_offer_tokenizers(backend_name, &entry.models);
        if published {
            self.retry_workspace_embedding_for(backend_name);
        }
        entry
    }

    fn refresh_model_catalog(&self) {
        if !self.catalog_rediscovery {
            return;
        }
        let mut backends = self.enabled_providers();
        let inference = crate::backends::inference::INFERENCE_BACKEND_KEY;
        if !backends.iter().any(|key| key == inference) {
            backends.push(inference.to_string());
        }
        for backend_name in backends {
            self.refresh_provider_model_catalog_blocking(&backend_name);
        }
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "model_catalog"}),
        );
    }

    pub async fn run_provider_model_catalog_refresh(
        &self,
        backend: &str,
    ) -> Result<ProviderModelCatalog, String> {
        let backend = backend.to_ascii_lowercase();
        if !cairn_models::types::catalog::is_supported(&backend) {
            return Err(format!("Unsupported backend: {backend}"));
        }
        if !self.provider_enabled(&backend) && !cairn_models::types::catalog::is_built_in(&backend)
        {
            return Err(format!(
                "{backend} is not enabled in this workspace. Add it from Settings → Providers first."
            ));
        }
        let orch = self.clone();
        let name = backend.clone();
        tokio::task::spawn_blocking(move || {
            let mut catalog = orch.refresh_provider_model_catalog_blocking(&name);
            if name == crate::backends::inference::INFERENCE_BACKEND_KEY {
                crate::backends::inference::live_catalog(&orch, &mut catalog);
            }
            catalog
        })
        .await
        .map_err(|e| format!("model catalog refresh task failed: {e}"))
    }

    // WHY: discovery builds `reqwest::blocking` clients, whose runtimes panic when
    // dropped in an async context, so the refresh runs on a dedicated thread.
    pub fn spawn_model_catalog_refresh(&self) {
        let orch = self.clone();
        std::thread::spawn(move || {
            orch.refresh_model_catalog();
        });
    }

    pub(crate) fn spawn_provider_model_catalog_refresh(&self, backends: Vec<String>) {
        if !self.catalog_rediscovery {
            return;
        }
        let orch = self.clone();
        std::thread::spawn(move || {
            for backend in &backends {
                orch.refresh_provider_model_catalog_blocking(backend);
            }
            let _ = orch.services.emitter.emit(
                "config-changed",
                serde_json::json!({"entity_type": "model_catalog"}),
            );
        });
    }
}

#[cfg(test)]
mod detach_tests;

#[cfg(test)]
pub(crate) mod launch_coverage_tests;
#[cfg(all(test, unix))]
mod launch_env_tests;
#[cfg(test)]
mod typesafe_tests;

#[cfg(any(test, feature = "test-utils"))]
pub mod typesafe_testing {
    use super::decide::DecideRequest;
    use super::models::ModelRuntime;
    use super::Orchestrator;
    use crate::backends::typesafe::{assemble, TYPESAFE_BACKEND_KEY};

    use crate::credentials::{ApiProvider, ProviderAuth};

    use crate::models::UpdateSettings;
    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire,
    };

    use cairn_models::types::catalog::ProviderModelCatalog;
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    pub const KEY: &str = "ts-test-key";

    pub const LISTING: &str = crate::backends::typesafe::testing::LISTING;

    pub struct TypeSafeServer {
        pub sent: Mutex<Vec<SentRequest>>,
        pub too_long: bool,
    }

    impl Complete for TypeSafeServer {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let CompletionWire::SystemOne(endpoint) = call.wire else {
                panic!("expected System One, got {}", call.wire.family());
            };
            self.sent.lock().unwrap().push((
                endpoint.url.clone(),
                endpoint.headers.clone(),
                endpoint.context_limits.clone(),
                call.body,
            ));
            if self.too_long {
                return Err(CompletionError::ContextExceeded(format!(
                    "TypeSafe refused the decision as longer than the model's context (max_tokens_exceeded). {}",
                    endpoint.context_limits.as_deref().unwrap_or_default()
                )));
            }
            Ok(CompletionReply::SystemOne(
                serde_json::from_value(json!({
                    "model": "jev-1.14.0",
                    "answers": {
                        "is_bug": {"type": "noul", "noul": 0.93},
                        "team": {"type": "choice", "choice": "payments", "confidence": 0.71,
                                 "probabilities": {"account": 0.02, "frontend": 0.17, "payments": 0.81}}
                    },
                    "usage": {"input_tokens": 212, "output_tokens": 9}
                }))
                .unwrap(),
            ))
        }
    }

    pub async fn workspace(keyed: bool, too_long: bool) -> (Orchestrator, Arc<TypeSafeServer>) {
        let mut orch = super::models::testing::bare_orchestrator().await;
        let server = Arc::new(TypeSafeServer {
            sent: Mutex::new(Vec::new()),
            too_long,
        });
        orch.models_runtime = ModelRuntime {
            complete: server.clone(),
            ..orch.models_runtime.clone()
        };
        let mut enabled = orch.enabled_providers();
        enabled.push(TYPESAFE_BACKEND_KEY.to_string());
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(enabled),
            ..Default::default()
        })
        .unwrap();
        if keyed {
            orch.add_account(
                ApiProvider::TypeSafe,
                "TypeSafe API key".into(),
                ProviderAuth::ApiKey { value: KEY.into() },
                None,
            )
            .unwrap();
        }
        let (models, error) = assemble(keyed.then(|| Ok(LISTING.to_string())));
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: TYPESAFE_BACKEND_KEY.into(),
            models,
            options: Vec::new(),
            refreshed_at: Some(1_790_000_000),
            error,
        });
        (orch, server)
    }

    pub fn request(model: &str) -> DecideRequest {
        serde_json::from_value(json!({
            "model": model,
            "input": "My checkout page shows a blank screen after I click Pay.",
            "questions": [
                {"name": "is_bug", "type": "predicate", "instructions": "Is this a defect?"},
                {"name": "team", "type": "choice", "instructions": "Which team?",
                 "options": [{"value": "account"}, {"value": "frontend"}, {"value": "payments"}]}
            ]
        }))
        .unwrap()
    }

    pub type SentRequest = (String, Vec<(String, String)>, Option<String>, Value);
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::account::jwt::encrypt_jwt_for_storage;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    use cairn_core_base::services::EventEmitter;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use cairn_models::types::catalog::DiscoveredModel;

    #[test]
    fn startup_silence_warms_until_deadline_then_becomes_evidence() {
        let boot_at = 1_000;
        assert!(fleet_is_warming(0, boot_at, 1_089_999));
        assert!(!fleet_is_warming(0, boot_at, 1_090_000));
        assert!(!fleet_is_warming(1, boot_at, 1_001_000));
    }

    #[test]
    fn keyed_lock_maps_prune_only_unreferenced_locks() {
        let map: Mutex<HashMap<String, Arc<Mutex<()>>>> = Mutex::new(HashMap::new());
        let held = shared_keyed_lock(&map, "job-held".to_string());
        let guard = held.lock().unwrap();
        let waiter = shared_keyed_lock(&map, "job-held".to_string());
        assert!(Arc::ptr_eq(&held, &waiter), "one lock per key");
        drop(shared_keyed_lock(&map, "job-done".to_string()));

        let other = shared_keyed_lock(&map, "job-other".to_string());
        let keys: HashSet<String> = map.lock().unwrap().keys().cloned().collect();
        assert_eq!(
            keys,
            HashSet::from(["job-held".to_string(), "job-other".to_string()]),
            "the abandoned lock went; the held one stayed"
        );

        drop(waiter);
        let again = shared_keyed_lock(&map, "job-held".to_string());
        assert!(
            Arc::ptr_eq(&held, &again),
            "still held, so still the same lock"
        );
        assert!(again.try_lock().is_err(), "and it is still locked");
        drop(guard);
        drop((held, again, other));

        let fresh = shared_keyed_lock(&map, "job-next".to_string());
        assert_eq!(map.lock().unwrap().len(), 1, "released locks are pruned");
        drop(fresh);
    }

    async fn test_db() -> Arc<DbState> {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("orch.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        Arc::new(DbState::new(Arc::new(local), search))
    }

    #[tokio::test(start_paused = true)]
    async fn an_admission_commit_signal_invalidates_the_orchestrator_cache() {
        let db = test_db().await;
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = OrchestratorBuilder::new(
            db.clone(),
            services,
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let key = crate::runtime_admission::PROVIDER_ADMISSION_KEY;

        orch.provider_admission_cache.get(key).await.unwrap();
        orch.provider_admission_cache.settle(key).await;
        let generation = orch.provider_admission_cache.generation(key);
        let rebuilds = orch.provider_admission_cache.rebuilds();

        db.local.provider_admission_changed();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while orch.provider_admission_cache.generation(key) == generation {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the database signal must reach the cache listener");
        orch.provider_admission_cache.settle(key).await;

        assert_eq!(
            orch.provider_admission_cache.rebuilds(),
            rebuilds + 1,
            "the listener must drive one fresh admission snapshot"
        );
    }

    #[tokio::test]
    async fn a_process_sweep_tick_names_its_async_and_blocking_sub_sweeps() {
        let orch = OrchestratorBuilder::new(
            test_db().await,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let capture = cairn_common::logging::ProfilerCapture::install();
        orch.process_sweep_tick().await;

        let ticks = capture.span_meta("process_sweep");
        assert_eq!(ticks.len(), 1, "{ticks:?}");
        let sweeps = ticks[0]["sweeps"].as_str().expect("sub-sweeps recorded");
        for name in [
            "heal_failed_dependencies",
            "sweep_stranded_yields",
            "sweep_process_lifetimes",
        ] {
            assert!(
                sweeps
                    .split(',')
                    .filter_map(|part| part.split_once('='))
                    .any(|(part, ms)| part == name && ms.parse::<f64>().is_ok()),
                "{name} is missing from {sweeps}"
            );
        }
    }

    #[tokio::test]
    async fn clones_taken_before_first_use_share_one_semantic_search() {
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = OrchestratorBuilder::new(
            test_db().await,
            services,
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let clone = orch.clone();
        assert!(Arc::ptr_eq(orch.semantic_search(), clone.semantic_search()));
    }

    #[tokio::test]
    async fn a_default_test_orchestrator_drives_the_provisioned_jj() {
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = OrchestratorBuilder::new(
            test_db().await,
            services,
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        match cairn_vcs::jj::testing::provisioned_jj() {
            Some(sidecar) => assert_eq!(
                std::path::Path::new(&orch.jj_binary_path),
                sidecar.as_path(),
                "a test orchestrator must drive the build slot's provisioned jj, not PATH's"
            ),
            None => assert_eq!(
                orch.jj_binary_path, "jj",
                "with no provisioned sidecar, PATH is the documented fallback"
            ),
        }
    }

    fn healthy_non_macos_executor() -> cairn_common::executor_protocol::ExecutorHealthSnapshot {
        use cairn_common::executor_protocol::{
            AdmissionHealth, CpuPressure, DiskAccounting, DiskHealth, DiskHealthStatus,
            ExecutorAdvertisement, ExecutorCapabilities, ExecutorHealthSnapshot,
            ExecutorHealthStatus, ExecutorIdentity, ExecutorRuntimePolicy, HostHealth,
            MachineMemory, MachineTelemetry, MachineVolume, ProcessTelemetry,
        };
        use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

        let identity = ExecutorIdentity {
            device_id: "device".into(),
            executor_id: "bglab-win".into(),
            display_name: "bglab-win".into(),
        };
        ExecutorHealthSnapshot {
            drain_state: Default::default(),
            build_volume: None,
            model_residents: Vec::new(),
            publish_kinds: Vec::new(),
            effective_publish_isolation: None,
            identity: identity.clone(),
            public_name: "bglab-win".into(),
            colocated: false,
            status: ExecutorHealthStatus::Online,
            heartbeat_age_ms: 0,
            liveness_age_ms: Some(0),
            telemetry_stale: false,
            advertisement: ExecutorAdvertisement {
                identity,
                capabilities: ExecutorCapabilities {
                    cross_linux_targets: Vec::new(),
                    os: "windows".into(),
                    arch: "x86_64".into(),
                    logical_cores: 16,
                    concurrency_capacity: None,
                    toolchains: Vec::new(),
                    projects_served: Vec::new(),
                    disk_budget_bytes: None,
                    memory_budget_bytes: None,
                    sandbox: None,
                    toolchain_detection: None,
                    build_prerequisites: None,
                    containment: None,
                    page_call_programs: None,
                    github_credential: None,
                    publish_isolation: None,
                    windows_isolation: None,
                    machine_services: Vec::new(),
                    credential_floor_service_residents: false,
                    resident_output_end: false,
                    terminal_command_hold: false,
                    service_recovery: false,
                    service_bounds: None,
                    fence_unavailable: None,
                },
                current_load: 0,
                observed_at_unix_ms: 0,
                liveness_observed_at_unix_ms: Some(0),
                facts_stale_refresh_blocked: None,
                last_refresh: None,
                node_scratches: Vec::new(),
            },
            admission: AdmissionHealth::default(),
            queues: Vec::new(),
            host: HostHealth::default(),
            disk: DiskHealth {
                status: DiskHealthStatus::Ok,
                ..DiskHealth::default()
            },
            machine: MachineTelemetry {
                outside_cpu: Measurement::measured(
                    10,
                    cairn_common::executor_protocol::OutsideCpu {
                        window_ms: 5_000,
                        ..Default::default()
                    },
                ),
                host_temp: None,
                storage_guard: None,
                build_volume: None,
                build_disk_accounting: None,
                restored_holdings: None,
                former_build_roots: Vec::new(),
                cpu: Measurement::measured(
                    10,
                    CpuPressure {
                        utilization: 0.4,
                        user: 0.3,
                        system: 0.1,
                        logical_cores: 16,
                        clusters: None,
                    },
                ),
                memory: Measurement::measured(
                    10,
                    MachineMemory {
                        total_bytes: 64_000,
                        available_bytes: 40_000,
                    },
                ),
                volume: Measurement::measured(
                    10,
                    MachineVolume {
                        total_inodes: None,
                        free_inodes: None,
                        total_bytes: 900_000,
                        free_bytes: 400_000,
                    },
                ),
                disk_accounting: Measurement::measured(10, DiskAccounting::default()),
                process: ProcessTelemetry {
                    resident_bytes: Measurement::measured(10, 17_000),
                    physical_footprint_bytes: Measurement::unavailable(
                        10,
                        MeasurementGap::UnsupportedPlatform,
                    ),
                    virtual_bytes: Measurement::unavailable(
                        10,
                        MeasurementGap::UnsupportedPlatform,
                    ),
                    allocator: Measurement::unavailable(10, MeasurementGap::UnsupportedPlatform),
                    retained: Default::default(),
                },
            },
            inventory: Default::default(),
            connection_generation: 1,
            applied_policy: ExecutorRuntimePolicy::default(),
            drain_mode: false,
            role: Default::default(),
            resident_processes: Default::default(),
            command_processes: Default::default(),
            evicted_cells: Vec::new(),
            unadopted_cells: Vec::new(),
            busy_declined_cells: Vec::new(),
            repository_faults: Vec::new(),
            removed_cairn_refs: Vec::new(),
            quarantines: None,
            build_skew: None,
            stopped_commands: Vec::new(),
            memory_record: Default::default(),
        }
    }

    #[test]
    fn a_healthy_non_macos_executor_stays_healthy_despite_its_unsupported_footprint() {
        use cairn_common::executor_protocol::{MachineMeasurement, SubstrateHealthStatus};
        use cairn_common::wire_vocabulary::MeasurementGap;

        let executor = healthy_non_macos_executor();
        assert_eq!(
            executor.machine.gaps(),
            vec![
                (
                    MachineMeasurement::ProcessPhysicalFootprint,
                    MeasurementGap::UnsupportedPlatform
                ),
                (
                    MachineMeasurement::ProcessVirtual,
                    MeasurementGap::UnsupportedPlatform
                ),
                (
                    MachineMeasurement::ProcessAllocator,
                    MeasurementGap::UnsupportedPlatform
                )
            ]
        );
        assert_eq!(executor.machine.placement_gaps(), vec![]);

        let reasons = executor_health_reasons(&executor);
        assert_eq!(
            reasons,
            vec![],
            "a healthy machine must say nothing; a reason a working platform \
             emits forever makes the whole vocabulary unreadable"
        );
        assert_eq!(
            substrate_health_status(&reasons),
            SubstrateHealthStatus::Healthy
        );
    }

    #[test]
    fn a_missing_placement_input_still_reaches_the_verdict() {
        use cairn_common::executor_protocol::{
            MachineMeasurement, SubstrateHealthReason, SubstrateHealthStatus,
        };
        use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

        let mut executor = healthy_non_macos_executor();
        executor.machine.memory = Measurement::unavailable(10, MeasurementGap::SamplingFailed);
        executor.machine.disk_accounting =
            Measurement::unavailable(10, MeasurementGap::SamplingFailed);

        let reasons = executor_health_reasons(&executor);
        assert_eq!(
            reasons,
            vec![SubstrateHealthReason::MeasurementUnavailable {
                executor_id: "bglab-win".into(),
                measurement: MachineMeasurement::Memory,
                reason: MeasurementGap::SamplingFailed,
            }]
        );
        assert_eq!(
            substrate_health_status(&reasons),
            SubstrateHealthStatus::Unknown
        );
    }

    #[test]
    fn substrate_health_status_precedence_reaches_unknown() {
        use cairn_common::executor_protocol::{
            MachineMeasurement, SkippedEntry, SkippedEntryOperation, SkippedEntryReason,
            SubstrateHealthReason, SubstrateHealthStatus,
        };
        use cairn_common::wire_vocabulary::MeasurementGap;

        assert_eq!(
            substrate_health_status(&[
                SubstrateHealthReason::MeasurementUnavailable {
                    executor_id: "one".into(),
                    measurement: MachineMeasurement::Volume,
                    reason: MeasurementGap::SamplingFailed,
                },
                SubstrateHealthReason::StaleExecutor {
                    executor_id: "one".into(),
                },
            ]),
            SubstrateHealthStatus::Degraded
        );
        assert_eq!(
            substrate_health_status(&[SubstrateHealthReason::DiskAccountingPartial {
                executor_id: "one".into(),
                skipped_entries: 2,
                skipped: vec![SkippedEntry {
                    path: "build-slots/slot-3".into(),
                    operation: SkippedEntryOperation::ReadDirectory,
                    reason: SkippedEntryReason::PermissionDenied,
                }],
            }]),
            SubstrateHealthStatus::Degraded
        );
        assert_eq!(
            substrate_health_status(&[SubstrateHealthReason::StaleTelemetry {
                executor_id: "one".into(),
                age_ms: 600_000,
            }]),
            SubstrateHealthStatus::Degraded,
            "aged facts degrade the snapshot; they do not make it unknown, because \
             the facts are still there"
        );
        assert_eq!(
            substrate_health_status(&[SubstrateHealthReason::NoExecutors]),
            SubstrateHealthStatus::Blocked
        );
    }

    #[tokio::test]
    async fn build_spawns_nothing_that_outlives_the_orchestrator() {
        let db = test_db().await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let orch = Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .browser_command_tx(Some(tx))
        .build();
        drop(orch);
        let closed = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv()).await;
        assert!(
            matches!(closed, Ok(None)),
            "browser command channel stayed open after drop(orch): build() spawned a task holding an Orchestrator clone"
        );
    }

    #[tokio::test]
    async fn store_phase_trace_is_correlated_bounded_and_does_not_retain_guard() {
        let db = test_db().await;
        let config_dir = tempfile::tempdir().unwrap().keep();
        let orch = Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let store = config_dir.join("jj-stores").join("phase-test");

        let guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "phase operation",
            )
            .await;
        let trace = guard.trace();
        let correlation = trace.correlation_id.clone();
        let phase = trace.phase("local mutation");
        drop(guard);

        orch.acquire_jj_store_lock_with_timeout(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            "phase overlap probe",
            Some(std::time::Duration::from_millis(100)),
        )
        .await
        .expect("phase instrumentation does not retain the guard");
        drop(phase);

        for _ in 0..(JJ_STORE_LOCK_SAMPLE_CAPACITY + 20) {
            drop(trace.phase("local mutation"));
        }

        let all = orch.jj_store_lock_metrics.lock().unwrap();
        let metrics = all.get(store.to_string_lossy().as_ref()).unwrap();
        let samples = metrics
            .phase_ms
            .get("phase operation/local mutation")
            .unwrap();
        assert_eq!(samples.len(), JJ_STORE_LOCK_SAMPLE_CAPACITY);
        assert!(!correlation.is_empty());
    }

    #[tokio::test]
    async fn aborted_store_lock_waiter_releases_registration() {
        let db = test_db().await;
        let config_dir = tempfile::tempdir().unwrap().keep();
        let orch = Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let store = config_dir.join("jj-stores").join("abort-test");
        let held = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "abort test holder",
            )
            .await;
        let waiting_orch = orch.clone();
        let waiting_store = store.clone();
        let waiter = cairn_common::task::spawn(async move {
            waiting_orch
                .acquire_jj_store_lock_with_timeout(
                    &waiting_store,
                    crate::orchestrator::StoreLockClass::Foreground,
                    "aborted waiter",
                    None,
                )
                .await
        });

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let waiter_count = orch
                    .substrate_health_snapshot()
                    .store_locks
                    .iter()
                    .find(|lock| lock.store == store.to_string_lossy())
                    .map_or(0, |lock| lock.waiter_count);
                if waiter_count == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the blocked acquisition registers as a waiter");

        waiter.abort();
        let _ = waiter.await;
        assert_eq!(
            orch.substrate_health_snapshot()
                .store_locks
                .iter()
                .find(|lock| lock.store == store.to_string_lossy())
                .unwrap()
                .waiter_count,
            0
        );
        drop(held);
    }

    #[tokio::test]
    async fn a_waiting_branch_preparation_reports_its_holder_and_queue_position() {
        let db = test_db().await;
        let config_dir = tempfile::tempdir().unwrap().keep();
        let orch = Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let store = config_dir.join("jj-stores").join("preparation-wait");
        let held = orch
            .acquire_jj_store_lock(
                &store,
                StoreLockClass::Background,
                "sibling reconcile (test): feature",
            )
            .await;
        assert!(orch.branch_preparation_wait("job-1").is_none());

        let waiting_orch = orch.clone();
        let waiting_store = store.clone();
        let preparation = cairn_common::task::spawn(async move {
            drop(
                waiting_orch
                    .acquire_jj_store_lock(
                        &waiting_store,
                        StoreLockClass::Foreground,
                        branch_preparation_operation("job-1"),
                    )
                    .await,
            );
        });
        let (status, position, _) =
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    if let Some(wait) = orch.branch_preparation_wait("job-1") {
                        break wait;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the queued preparation is visible");
        assert_eq!(position, 0);
        assert_eq!(
            status
                .holder
                .as_ref()
                .map(|(operation, _)| operation.as_str()),
            Some("sibling reconcile (test): feature")
        );

        drop(held);
        preparation.await.unwrap();
        assert!(orch.branch_preparation_wait("job-1").is_none());
    }

    #[tokio::test]
    async fn store_lock_timeout_returns_without_acquiring_and_releases_waiter() {
        let db = test_db().await;
        let config_dir = tempfile::tempdir().unwrap().keep();
        let orch = Orchestrator::builder(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let store = config_dir.join("jj-stores").join("timeout-test");
        let held = orch
            .hold_jj_store_lock_on_another_task(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "timeout test holder",
            )
            .await;

        let result = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "timeout test waiter",
                Some(std::time::Duration::from_millis(10)),
            )
            .await;
        assert!(result.is_err(), "a bounded waiter must time out");

        held.release().await;
        orch.acquire_jj_store_lock_with_timeout(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
            "timeout test retry",
            Some(std::time::Duration::from_millis(100)),
        )
        .await
        .expect("the lock remains usable after a timed-out waiter");

        let snapshot = orch.substrate_health_snapshot();
        let lock = snapshot
            .store_locks
            .iter()
            .find(|lock| lock.store == store.to_string_lossy())
            .expect("the per-store lock metrics remain queryable");
        assert_eq!(lock.waiter_count, 0);
        assert!(lock.waits.sample_count >= 3);
        assert!(lock.waits.max_ms.is_some_and(|wait| wait >= 10));
        assert!(lock.holds.sample_count >= 1);
        assert!(lock.waits.sample_count <= JJ_STORE_LOCK_SAMPLE_CAPACITY as u64);
        assert!(lock.holds.sample_count <= JJ_STORE_LOCK_SAMPLE_CAPACITY as u64);
    }

    #[tokio::test]
    async fn review_request_ids_survive_settlement_until_the_next_wave() {
        let orch = Orchestrator::builder(
            test_db().await,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        let slot = orch
            .try_begin_turn_end_checks("job-1", "attempt-1")
            .expect("the slot is free");
        orch.set_turn_end_check_request_id(
            "job-1",
            "rust-tests".to_string(),
            "request-1".to_string(),
        );
        drop(slot);
        assert_eq!(
            orch.recent_turn_end_check_request_ids("job-1")
                .get("rust-tests")
                .map(String::as_str),
            Some("request-1")
        );

        let _slot = orch
            .try_begin_turn_end_checks("job-1", "attempt-2")
            .expect("the slot is free again");
        assert!(orch.recent_turn_end_check_request_ids("job-1").is_empty());
    }

    async fn insert_account_jwt(db: &DbState, jwt: &str) {
        let enc = encrypt_jwt_for_storage(jwt).unwrap();
        db.local
            .write(|conn| {
                let enc = enc.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO account (user_id, email, name, device_id, plan,
                             jwt_encrypted, jwt_expires_at, org_memberships, connected_at, updated_at)
                         VALUES ('u1','a@b.com','A','dev','free', ?1, ?2, NULL, 0, 0)",
                        (enc.as_str(), chrono::Utc::now().timestamp() + 3600),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    async fn insert_anon_jwt(db: &DbState, jwt: &str) {
        let enc = encrypt_jwt_for_storage(jwt).unwrap();
        db.local
            .write(|conn| {
                let enc = enc.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO anon_device (device_id, jwt_encrypted, jwt_expires_at,
                             created_at, updated_at)
                         VALUES ('anon-dev', ?1, ?2, 0, 0)",
                        (enc.as_str(), chrono::Utc::now().timestamp() + 3600),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    async fn insert_expired_account_jwt(db: &DbState, jwt: &str) {
        let enc = encrypt_jwt_for_storage(jwt).unwrap();
        db.local
            .write(|conn| {
                let enc = enc.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO account (user_id, email, name, device_id, plan,
                             jwt_encrypted, jwt_expires_at, org_memberships, connected_at, updated_at)
                         VALUES ('u1','a@b.com','A','dev','free', ?1, ?2, NULL, 0, 0)",
                        (enc.as_str(), chrono::Utc::now().timestamp() - 10),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    fn managers(db: Arc<DbState>) -> (Arc<AccountManager>, Arc<AnonDeviceManager>) {
        let account = Arc::new(AccountManager::new(
            db.clone(),
            Arc::new(CapturingEmitter::new()),
        ));
        let anon = Arc::new(AnonDeviceManager::new(db, ApiConfig::default()));
        (account, anon)
    }

    #[derive(Clone, Default)]
    struct RecordingEmitter {
        events: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    }

    impl EventEmitter for RecordingEmitter {
        fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push((event.to_string(), payload));
            Ok(())
        }

        fn emit_empty(&self, event: &str) -> Result<(), String> {
            self.emit(event, serde_json::Value::Null)
        }
    }

    #[tokio::test]
    async fn context_token_snapshot_round_trips_and_emits() {
        let db = test_db().await;
        let emitter = RecordingEmitter::default();
        let captured_events = emitter.events.clone();
        let services = Arc::new(TestServicesBuilder::new().with_emitter(emitter).build());
        let orch = OrchestratorBuilder::new(
            db,
            services,
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let state = ContextTokenState {
            run_id: "run-1".to_string(),
            session_id: Some("session-1".to_string()),
            backend: "codex".to_string(),
            model: Some("gpt-5".to_string()),
            used_tokens: 18_676,
            context_window: Some(258_400),
            auto_compact_limit: None,
            reasoning_tokens: Some(0),
            last_output_tokens: Some(5),
            captured_at: 123,
            estimate: false,
        };

        orch.store_context_token_snapshot(state.clone());

        assert_eq!(
            orch.get_context_token_state("session-1").await,
            Some(state.clone())
        );
        let payloads: Vec<_> = captured_events
            .lock()
            .unwrap()
            .iter()
            .filter(|(event, _)| event == "context-tokens-updated")
            .map(|(_, payload)| payload.clone())
            .collect();
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0]["sessionId"], "session-1");
        assert_eq!(payloads[0]["state"]["usedTokens"], 18_676);
    }

    #[tokio::test]
    async fn codex_context_token_state_does_not_fall_back_to_turn_sum() {
        let db = test_db().await;
        db.local
            .execute_script(
                "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-ctx', 'default', 'Context Project', 'CTX', '/tmp/ctx', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('job-ctx', 'project-ctx', 'running', 'gpt-5', 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-ctx', 'job-ctx', 'codex', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-ctx', 'project-ctx', 'job-ctx', 'exited', 'session-ctx', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-old', 'run-ctx', 'session-ctx', 1, 10, 'result:success', '{}',
                    NULL, 10, 100, 999, NULL, 25, 3);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-latest', 'run-ctx', 'session-ctx', 2, 20, 'result:success', '{}',
                    NULL, 20, 200, 999, NULL, 50, 7);
                ",
            )
            .await
            .unwrap();

        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.model_catalog.write().unwrap().insert(
            "codex".to_string(),
            ProviderModelCatalog {
                backend: "codex".to_string(),
                models: vec![DiscoveredModel {
                    maker: None,
                    id: "gpt-5".to_string(),
                    model: "gpt-5".to_string(),
                    display_name: "GPT-5".to_string(),
                    description: None,
                    hidden: false,
                    is_default: true,
                    default_reasoning_effort: None,
                    supported_reasoning_efforts: Vec::new(),
                    context_window: Some(258_400),
                    canonical_slug: None,
                    serving_account_ids: Vec::new(),
                    pricing: None,
                    supported_parameters: Vec::new(),
                    router: false,
                    modalities: None,
                    serves: None,
                    availability: None,
                    availability_by_verb: Default::default(),
                    tokenizer: None,
                }],
                options: Vec::new(),
                refreshed_at: Some(20),
                error: None,
            },
        );

        assert!(orch.get_context_token_state("session-ctx").await.is_none());
    }

    #[tokio::test]
    async fn claude_context_token_state_derives_full_model_id_from_event_data() {
        let db = test_db().await;
        db.local
            .execute_script(
                "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-claude-ctx', 'default', 'Claude Context Project', 'CLCTX', '/tmp/clctx', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('job-claude-ctx', 'project-claude-ctx', 'running', NULL, 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-claude-ctx', 'job-claude-ctx', 'claude', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-claude-ctx', 'project-claude-ctx', 'job-claude-ctx', 'exited', 'session-claude-ctx', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-assistant-final', 'run-claude-ctx', 'session-claude-ctx', 10, 10, 'assistant',
                    json_object('raw', json_object('message', json_object('model', 'claude-opus-5-5'))),
                    NULL, 10, 7, 31468, 6200, 38, 12);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-result-cumulative', 'run-claude-ctx', 'session-claude-ctx', 11, 11, 'result:success', '{}',
                    NULL, 11, 7, 118888, 37711, 439, NULL);
                ",
            )
            .await
            .unwrap();

        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        let state = orch
            .get_context_token_state("session-claude-ctx")
            .await
            .unwrap();
        assert_eq!(state.run_id, "run-claude-ctx");
        assert_eq!(state.backend, "claude");
        assert_eq!(state.model, Some("claude-opus-5-5".to_string()));
        assert_eq!(state.context_window, Some(1_000_000));
        assert_eq!(state.used_tokens, 37_713);
        assert_ne!(state.used_tokens, 157_045);
        assert_eq!(state.reasoning_tokens, Some(12));
        assert_eq!(state.last_output_tokens, Some(38));
        assert_eq!(state.captured_at, 10);
    }

    fn occupancy_of(state: &ContextTokenState) -> Option<(i64, i64)> {
        Some((state.used_tokens, state.context_window?))
    }

    async fn insert_model_less_claude_session(db: &DbState, prefix: &str, init_data: Option<&str>) {
        let init = init_data
            .map(|data| {
                format!(
                    "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                        parent_tool_use_id, created_at)
                     VALUES ('{prefix}-init', '{prefix}-run', '{prefix}-session', 1, 5, 'system:init',
                        '{data}', NULL, 5);"
                )
            })
            .unwrap_or_default();
        db.local
            .execute_script(format!(
                "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('{prefix}-project', 'default', 'Model-less', '{prefix}', '/tmp/{prefix}', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('{prefix}-job', '{prefix}-project', 'running', NULL, 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('{prefix}-session', '{prefix}-job', 'CLAUDE', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('{prefix}-run', '{prefix}-project', '{prefix}-job', 'exited', '{prefix}-session', 1, 1);
                {init}
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('{prefix}-assistant', '{prefix}-run', '{prefix}-session', 2, 10, 'assistant', '{{}}',
                    NULL, 10, 4, 150000, 19000, 996, NULL);
                "
            ))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn claude_context_token_state_falls_back_to_the_init_reported_model() {
        use cairn_models::continuation::window_pressure_reached;
        let db = test_db().await;
        insert_model_less_claude_session(
            &db,
            "CLINIT",
            Some(r#"{"raw":{"model":"claude-opus-5-5"}}"#),
        )
        .await;
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        let state = orch
            .get_context_token_state("CLINIT-session")
            .await
            .unwrap();
        assert_eq!(state.model.as_deref(), Some("claude-opus-5-5"));
        assert_eq!(state.context_window, Some(1_000_000));
        assert_eq!(state.used_tokens, 170_000);
        assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
    }

    async fn insert_claude_session(
        db: &DbState,
        prefix: &str,
        job_model: &str,
        init_model: &str,
        model_usage: Option<&str>,
        used: i64,
    ) {
        let result = model_usage
            .map(|usage| {
                format!(
                    "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                        parent_tool_use_id, created_at)
                     VALUES ('{prefix}-result', '{prefix}-run', '{prefix}-session', 3, 11,
                        'result:success', '{{\"raw\":{{\"modelUsage\":{usage}}}}}', NULL, 11);"
                )
            })
            .unwrap_or_default();
        db.local
            .execute_script(format!(
                "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('{prefix}-project', 'default', 'Claude', '{prefix}', '/tmp/{prefix}', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('{prefix}-job', '{prefix}-project', 'running', '{job_model}', 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('{prefix}-session', '{prefix}-job', 'CLAUDE', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('{prefix}-run', '{prefix}-project', '{prefix}-job', 'exited', '{prefix}-session', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at)
                 VALUES ('{prefix}-init', '{prefix}-run', '{prefix}-session', 1, 5, 'system:init',
                    '{{\"raw\":{{\"model\":\"{init_model}\"}}}}', NULL, 5);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('{prefix}-assistant', '{prefix}-run', '{prefix}-session', 2, 10, 'assistant', '{{}}',
                    NULL, 10, 0, {used}, 0, 0, NULL);
                {result}
                "
            ))
            .await
            .unwrap();
    }

    async fn claude_state(db: Arc<DbState>, session_id: &str) -> ContextTokenState {
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.get_context_token_state(session_id).await.unwrap()
    }

    #[tokio::test]
    async fn a_default_tier_sonnet_5_5_session_is_not_compacted_at_160k() {
        use cairn_models::continuation::window_pressure_reached;
        let db = test_db().await;
        insert_claude_session(&db, "SON55", "sonnet", "claude-sonnet-5-5", None, 160_000).await;

        let state = claude_state(db, "SON55-session").await;
        assert_eq!(state.model.as_deref(), Some("sonnet"));
        assert_eq!(state.context_window, Some(1_000_000));
        assert_eq!(state.used_tokens, 160_000);
        assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
        assert!(window_pressure_reached(Some((160_000, 200_000)), 0.8));
    }

    #[tokio::test]
    async fn an_older_clis_haiku_4_5_session_keeps_its_200k_window() {
        use cairn_models::continuation::window_pressure_reached;
        let db = test_db().await;
        insert_claude_session(
            &db,
            "HAI45",
            "haiku",
            "claude-haiku-4-5-20251001",
            Some(r#"{"claude-haiku-4-5-20251001":{"contextWindow":200000}}"#),
            170_000,
        )
        .await;

        let state = claude_state(db, "HAI45-session").await;
        assert_eq!(state.context_window, Some(200_000));
        assert!(window_pressure_reached(occupancy_of(&state), 0.8));
    }

    #[tokio::test]
    async fn the_window_the_cli_reported_outranks_the_table() {
        let db = test_db().await;
        insert_claude_session(
            &db,
            "SON5",
            "sonnet",
            "claude-sonnet-5",
            Some(r#"{"claude-sonnet-5":{"contextWindow":1000000}}"#),
            170_000,
        )
        .await;

        let state = claude_state(db, "SON5-session").await;
        assert_eq!(state.context_window, Some(1_000_000));
    }

    #[tokio::test]
    async fn claude_context_token_state_without_any_model_has_no_window() {
        use cairn_models::continuation::window_pressure_reached;
        let db = test_db().await;
        insert_model_less_claude_session(&db, "CLNONE", None).await;
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        let state = orch
            .get_context_token_state("CLNONE-session")
            .await
            .unwrap();
        assert_eq!(state.model, None);
        assert_eq!(state.used_tokens, 170_000);
        assert_eq!(state.context_window, None);
        assert_eq!(occupancy_of(&state), None);
        assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
    }

    #[tokio::test]
    async fn openrouter_context_window_sourced_from_catalog_not_hardcoded() {
        let db = test_db().await;
        db.local
            .execute_script(
                "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-or', 'default', 'OR Project', 'ORP', '/tmp/orp', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('job-or', 'project-or', 'running', 'anthropic/claude-sonnet-4.5', 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-or', 'job-or', 'openrouter', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-or', 'project-or', 'job-or', 'exited', 'session-or', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-or', 'run-or', 'session-or', 1, 10, 'assistant', '{}',
                    NULL, 10, 10, 0, 0, 40, 5);
                ",
            )
            .await
            .unwrap();

        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.model_catalog.write().unwrap().insert(
            "openrouter".to_string(),
            ProviderModelCatalog {
                backend: "openrouter".to_string(),
                models: vec![DiscoveredModel {
                    maker: None,
                    id: "anthropic/claude-sonnet-4.5".to_string(),
                    model: "anthropic/claude-sonnet-4.5".to_string(),
                    display_name: "Claude Sonnet 4.5".to_string(),
                    description: None,
                    hidden: false,
                    is_default: false,
                    default_reasoning_effort: None,
                    supported_reasoning_efforts: Vec::new(),
                    context_window: Some(200_000),
                    canonical_slug: None,
                    serving_account_ids: Vec::new(),
                    pricing: None,
                    supported_parameters: Vec::new(),
                    router: false,
                    modalities: None,
                    serves: None,
                    availability: None,
                    availability_by_verb: Default::default(),
                    tokenizer: None,
                }],
                options: Vec::new(),
                refreshed_at: Some(10),
                error: None,
            },
        );

        let state = orch.get_context_token_state("session-or").await.unwrap();
        assert_eq!(state.backend, "openrouter");
        assert_eq!(state.model, Some("anthropic/claude-sonnet-4.5".to_string()));
        assert_eq!(state.context_window, Some(200_000));
        assert_ne!(state.context_window, Some(1_000_000));
    }

    #[tokio::test]
    async fn embed_token_prefers_account_jwt() {
        let db = test_db().await;
        insert_account_jwt(&db, "account-jwt").await;
        use cairn_core_base::account::anon_device::{InstallationCredential, InstallationSecrets};

        struct BoundInstallation;
        impl InstallationSecrets for BoundInstallation {
            fn load(&self) -> Result<Option<InstallationCredential>, String> {
                Ok(Some(InstallationCredential {
                    seed: String::new(),
                    device_id: Some("install_test".into()),
                    token: Some("bound-jwt".into()),
                    expires_at: chrono::Utc::now().timestamp() + 3600,
                }))
            }

            fn save(&self, _: &InstallationCredential) -> Result<(), String> {
                unreachable!()
            }
        }

        let (account, _) = managers(db.clone());
        let anon = AnonDeviceManager::new(db, ApiConfig::default())
            .with_installation_secrets(Arc::new(BoundInstallation));
        assert_eq!(anon.get_anon_jwt().unwrap().as_deref(), Some("bound-jwt"));
        assert_eq!(
            resolve_embed_token(&account, &anon),
            Some("account-jwt".to_string())
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn signed_in_device_does_not_select_a_workspace_embedding_offer() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        insert_account_jwt(&orch.db, "account-jwt").await;
        assert_eq!(
            resolve_embed_token(&orch.account_manager, &orch.anon_device_manager).as_deref(),
            Some("account-jwt")
        );
        assert_eq!(orch.embedding_selection(), None);
        assert!(!orch.history_consented());
        assert!(!orch.embedder().ready());
    }

    #[tokio::test]
    async fn embed_token_falls_back_to_anon_when_no_account() {
        let db = test_db().await;
        insert_anon_jwt(&db, "anon-jwt").await;
        let (account, anon) = managers(db);
        assert_eq!(
            resolve_embed_token(&account, &anon),
            Some("anon-jwt".to_string())
        );
    }

    #[tokio::test]
    async fn embed_token_skips_expired_account_jwt_for_anon() {
        let db = test_db().await;
        insert_expired_account_jwt(&db, "stale-account-jwt").await;
        insert_anon_jwt(&db, "anon-jwt").await;
        let (account, anon) = managers(db);
        assert_eq!(
            resolve_embed_token(&account, &anon),
            Some("anon-jwt".to_string())
        );
    }

    #[tokio::test]
    async fn embed_token_none_when_account_expired_and_no_anon() {
        let db = test_db().await;
        insert_expired_account_jwt(&db, "stale-account-jwt").await;
        let (account, anon) = managers(db);
        assert_eq!(resolve_embed_token(&account, &anon), None);
    }
}
