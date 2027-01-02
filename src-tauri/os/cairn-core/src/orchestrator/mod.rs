use crate::fleet::PurposeFleetInternal2 as _;
use cairn_common::task::spawn_onto;
use cairn_fleet::handle::CoreFleetInternal as _;
use cairn_fleet::handle::DispatchFleetExt as _;
use cairn_fleet::handle::DrainProjectionFleetExt as _;
use cairn_fleet::handle::ResidencyRoutesFleetInternal as _;
pub mod account_events;
pub mod account_manager;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod account_notice;
#[cfg(not(any(test, feature = "test-utils")))]
mod account_notice;
pub mod addons;
pub mod agent_summary;
pub mod agents;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod agy_profiles;
#[cfg(not(any(test, feature = "test-utils")))]
mod agy_profiles;
pub mod attention;
pub mod attention_delivery;
pub mod attention_push;
pub mod attention_retirement;
pub mod base_advance;
pub mod branch_recovery;
pub mod build_change;
pub mod build_services;
#[doc(hidden)]
pub mod catalog_discovery;
pub mod catch_up;
pub mod check_config_boot;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod claude_credentials;
#[cfg(not(any(test, feature = "test-utils")))]
mod claude_credentials;
pub mod config_resource;
mod config_store_write;
pub mod conflict_session;
pub mod conflict_wake;
pub mod custom_providers;
pub mod decide;
#[doc(hidden)]
pub mod decide_adapters;
pub mod device_sign_ins;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod subscription_periods;
#[cfg(not(any(test, feature = "test-utils")))]
mod subscription_periods;
#[cfg(any(test, feature = "test-utils"))]
pub use decide::testing as decide_fixtures;
pub use decide::NamedDecision;
pub(crate) use decide::{DecideOutcome, DecisionAccounting, DecisionBudget};
pub use decide_adapters::{AdapterBinding, AdapterStaging, AdapterUse, DecideCaller};
pub mod base_branch_sync;
pub mod complete;
pub mod embed;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod stranded_checkout;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod stranded_checkout;
#[cfg(any(test, feature = "test-utils"))]
pub mod unlanded_default;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod unlanded_default;
pub mod upstream_merge;
pub mod upstream_resolution;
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
pub mod inference_keys;
pub mod inference_pins;
pub mod inference_route;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod integrity_sweep;
#[cfg(not(any(test, feature = "test-utils")))]
mod integrity_sweep;
pub mod landing;
pub mod lifecycle;
mod maintenance;
pub mod model_defaults;
pub mod model_selection;
pub mod models;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod models_aliases;
#[cfg(not(any(test, feature = "test-utils")))]
mod models_aliases;
mod object_plane;
pub mod owned_workspace_settings;
pub mod parent_wake;
#[doc(hidden)]
pub mod pipe_floor;
pub mod provider_pool;
mod provider_startup;
pub use provider_startup::ProviderReadiness;
pub mod render_slots;
pub mod replay_base;
pub mod served_api;
pub mod session;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod settings;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod settings;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod sign_in_notices;
#[cfg(not(any(test, feature = "test-utils")))]
mod sign_in_notices;
pub use sign_in_notices::time_left as sign_in_time_left;
pub mod host_network;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod installation_read;
#[cfg(not(any(test, feature = "test-utils")))]
mod installation_read;
pub mod runner_storage;
pub mod skills;
pub mod speak;
pub mod startup_readiness;
pub use startup_readiness::StartupReadiness;
#[doc(hidden)]
pub mod store_lock;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod sweep_tick;
#[cfg(not(any(test, feature = "test-utils")))]
mod sweep_tick;
pub(crate) use store_lock::branch_preparation_operation;
pub use store_lock::describe_preparation_wait;
use store_lock::summarize_bounded;
pub use store_lock::BatchAdmission;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use store_lock::BranchAdmissionRefusal;
pub use store_lock::BranchReservation;
pub(crate) use store_lock::BranchWritePermit;
pub use store_lock::{
    acquire_store_lock, EdgeHold, JjStoreGuard, JjStoreLockMetrics, JjStoreOperationTrace,
    JjStorePhaseTimer, StoreLockClass, StoreLockTimedOut, STORE_LOCK_TIMEOUT,
};
pub(crate) use store_lock::{BranchReservations, ReservedElsewhere};
#[doc(hidden)]
pub mod usage_readings;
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
use crate::callback::auth::McpAuthState;
#[cfg(any(test, feature = "test-utils"))]
use crate::credentials::CredentialStore;
use crate::credentials::CredentialStoreHandle;
use crate::effects::executor::EffectExecutor;
use crate::effects::types::WorkflowEffect;
use crate::gateway::McpGateway;
use crate::models::{get_latest_context_token_event, ContextTokenState, TriggerEvent};
use crate::notify::Notifier;
use cairn_core_base::api::ApiConfig;
use cairn_core_base::db::DbState;
use cairn_core_base::services::{ChildProcess, PtyState, Services};
use cairn_embeddings::{
    spawn_embed_worker, turns::SemanticSearch, EmbedGate, EmbedJob, PositionConfig, PositionKind,
    PositionMeta, SpaceKeeper, SpaceState, Trigger, VibeState,
};
use cairn_models::types::catalog::ProviderModelCatalog;
use cairn_models::types::usage::ProviderUsageSnapshot;

pub use account_manager::AccountManager;
pub use attention::{AttentionEvent, AttentionFact, AttentionFactKey};
pub use cairn_core_base::account::AnonDeviceManager;

type CallSettlementLocks = HashMap<(String, String), Arc<Mutex<()>>>;

#[doc(hidden)]
pub fn shared_keyed_lock<K, L>(map: &Mutex<HashMap<K, Arc<L>>>, key: K) -> Arc<L>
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
    bucket_store: Option<Arc<cairn_buckets::BucketBlobStore>>,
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
    prompt_responses: broadcast::Sender<(
        String,
        cairn_core_base::resource_support::values::AnsweredPrompt,
    )>,
    browser_bridge_responses: broadcast::Sender<(String, String)>,
    browser_nav_events: broadcast::Sender<cairn_core_base::browsers::BrowserNavEvent>,
    trigger_events: broadcast::Sender<TriggerEvent>,
    attention_changed: broadcast::Sender<AttentionEvent>,
    containment_grants: Arc<crate::authorization::containment_grants::ContainmentGrants>,
    #[cfg(any(test, feature = "test-utils"))]
    credential_store: Option<CredentialStore>,
    provider_secrets: Option<Arc<dyn crate::credentials::AccountSecrets>>,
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
    context_lists: Arc<config_resource::ContextListCache>,
    hold_sources: Arc<crate::notifications::HoldRegistry>,
    api_config: ApiConfig,
    effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    browser_command_tx: Option<cairn_core_base::browsers::BrowserCommandTx>,
    browser_host: Option<cairn_core_base::browsers::BrowserHostProbe>,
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
    boot_at_ms: i64,
    startup_readiness: startup_readiness::StartupReadiness,
    quiet: bool,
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
pub(crate) fn test_provider_broker(
    config_dir: &std::path::Path,
) -> Arc<dyn crate::credentials::AccountSecrets> {
    use cairn_secret_store::{SealedFileStore, DEFAULT_DEADLINE};

    #[cfg(unix)]
    let custody = Arc::new(cairn_secret_store::custody::KeyFileCustody::new(
        config_dir.join("test-provider-custody").join("key"),
    ));
    #[cfg(not(unix))]
    let custody = Arc::new(cairn_secret_store::custody::MemoryCustody::new());

    Arc::new(crate::security::broker::store::BrokerAccountSecrets::over(
        Arc::new(SealedFileStore::open(config_dir, custody, DEFAULT_DEADLINE)),
    ))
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
        let context_lists = Arc::new(config_resource::ContextListCache::default());
        cairn_core_base::stored_status_announcements::install(&db, &services.emitter);
        let services = Arc::new(Services {
            process: services.process.clone(),
            git: services.git.clone(),
            http: services.http.clone(),
            emitter: Arc::new(generation_cache::ProjectionInvalidatingEmitter::new(
                services.emitter.clone(),
                pending_deliveries_cache.clone(),
                context_lists.clone(),
            )),
            clock: services.clock.clone(),
            fs: services.fs.clone(),
            pty_factory: services.pty_factory.clone(),
        });
        let account_manager = Arc::new(
            AccountManager::new(db.clone(), services.emitter.clone()).with_tokens(Arc::new(
                crate::security::broker::store::BrokerAccountTokens,
            )),
        );
        let notifier = Notifier::new(services.emitter.clone());
        let recent_turn_end_check_requests = Arc::new(Mutex::new(HashMap::new()));

        Self {
            db,
            bucket_store: Some(Arc::new(cairn_buckets::BucketBlobStore::local(&config_dir))),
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
            #[cfg(any(test, feature = "test-utils"))]
            credential_store: None,
            provider_secrets: None,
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
            context_lists,
            hold_sources,
            api_config: ApiConfig::default(),
            effect_tx: None,
            browser_command_tx: None,
            browser_host: None,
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
            boot_at_ms: chrono::Utc::now().timestamp_millis(),
            startup_readiness: startup_readiness::StartupReadiness::ready(),
            quiet: false,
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

    pub fn bucket_store(mut self, store: Option<Arc<cairn_buckets::BucketBlobStore>>) -> Self {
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

    // WHY: for an installation that is moving. Journals, renewals and loads that an ordinary build
    // starts would write to a database being copied, so none of them is attached.
    pub fn quiet(mut self) -> Self {
        self.quiet = true;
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
        self.boot_at_ms = boot_at.saturating_mul(1000);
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
            cairn_core_base::resource_support::values::AnsweredPrompt,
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

    #[cfg(any(test, feature = "test-utils"))]
    pub fn provider_secrets(
        mut self,
        secrets: Arc<dyn crate::credentials::AccountSecrets>,
    ) -> Self {
        self.provider_secrets = Some(secrets);
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn credential_store(mut self, credential_store: Option<CredentialStore>) -> Self {
        self.credential_store = credential_store;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn provider_test_keys(self) -> Self {
        self.credential_store(Some(provider_test_key_store()))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn provider_test_custody(self) -> Self {
        let secrets = test_provider_broker(&self.config_dir);
        self.provider_secrets(secrets)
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

    pub fn browser_host(mut self, probe: cairn_core_base::browsers::BrowserHostProbe) -> Self {
        self.browser_host = Some(probe);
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
        let (codex_changes, mut codex_snapshot_changes) = tokio::sync::mpsc::channel(1);
        let codex_pool = Arc::new(
            crate::backends::codex::pool::CodexAppServerPool::new(self.boot_at)
                .with_snapshot_changed(move || {
                    let _ = codex_changes.try_send(());
                }),
        );
        let provider_admission_cache = crate::runtime_admission::provider_admission_cache(
            &self.db,
            &private_lanes,
            &self.process_state,
            &codex_pool,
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
                ))
                .with_tokens(Arc::new(
                    crate::security::broker::store::BrokerAccountTokens,
                )),
        );
        // WHY: `device_id` is synchronous and creates a missing row. Once background tasks run, it
        // could wait for a write lock held by a task of the very thread it blocks.
        if let Err(error) = anon_device_manager.resolve_device_id_blocking() {
            log::warn!("this installation's device id is not resolved yet: {error}");
        }
        let fleet = cairn_fleet::Fleet::with_residency_route_path(
            self.config_dir.join("build-slot-residency-routes.json"),
        )
        .with_publication_observer(crate::runs::batches::detached::note_publishing)
        .with_facts_observer(crate::fleet::republish_run_request_facts);
        #[cfg(test)]
        fleet.enter_test_admission();
        // WHY: the runner-event journal attaches first so its `runner_started` row
        // opens the incarnation, where its connection generations begin.
        if !self.quiet {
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
                    if let Err(error) =
                        crate::projects::library_trust::refresh(&trust_dbs, None).await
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
        }
        let quiet = self.quiet;
        let managed_tools = self.managed_tools;
        let models_runtime = self.models_runtime.unwrap_or_else(|| {
            models::ModelRuntime::local(
                self.services.process.clone(),
                managed_tools.unwrap_or_else(default_managed_tools),
            )
        });
        #[cfg(any(test, feature = "test-utils"))]
        let initial_credentials = self.credential_store;
        #[cfg(any(test, feature = "test-utils"))]
        let provider_secrets = self.provider_secrets.or_else(|| {
            initial_credentials
                .as_ref()
                .map(|_| test_provider_broker(&self.config_dir))
        });
        #[cfg(not(any(test, feature = "test-utils")))]
        let provider_secrets = self.provider_secrets;
        #[cfg(not(any(test, feature = "test-utils")))]
        let initial_credentials = None;
        let credential_store =
            CredentialStoreHandle::new(self.config_dir.clone(), initial_credentials.clone());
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
            linear: Arc::default(),
            private_lanes,
            admission_renewal,
            pipe_health: cairn_common::pipe_health::PipeHealthMonitor::new(),
            pipe_floor: Arc::default(),
            provider_admission_cache,
            agent_memory: Arc::default(),
            agent_summary: Arc::default(),
            startup_readiness: self.startup_readiness,
            host_network: self.host_network,
            runner_storage: Arc::default(),
            start_attempts: Arc::default(),
            unrecorded_losses: Arc::default(),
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
            claude_feeds: cairn_models::claude::feeds::ClaudeCredentialFeeds::default(),
            credential_store,
            provider_secrets,
            account_edits: Arc::default(),
            pending_account_sign_ins: Arc::default(),
            pending_github_connect: Arc::default(),
            settings_github_connect: Arc::default(),
            subscriptions: self.subscriptions,
            agy_profiles: Arc::default(),
            models_runtime,
            decision_observations: Arc::default(),
            segment_ids: Arc::new(decide::decision_segment_cache(&self.config_dir)),
            decision_staged_adapters: Arc::default(),
            token_forecaster: Arc::default(),
            mcp_binary_path: self.mcp_binary_path,
            jj_binary_path: self.jj_binary_path,
            config_dir: self.config_dir,
            automatic_compute_budget: self.automatic_compute_budget,
            schema_dir: self.schema_dir,
            mcp_callback_port: self.mcp_callback_port,
            boot_at: self.boot_at,
            boot_at_ms: self.boot_at_ms,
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
            browser_host: self.browser_host,
            browser_loading: Arc::new(Mutex::new(HashMap::new())),
            browser_refusals: Arc::default(),
            browser_turns: Arc::default(),
            executor: Arc::new(OnceLock::new()),
            mcp_gateway: Arc::new(OnceLock::new()),
            model_catalog: self.model_catalog,
            settings_memo: Arc::default(),
            models_memo: Arc::default(),
            claude_alias_cache: Arc::new(generation_cache::GenerationCache::new(
                "Claude alias observations",
            )),
            catalog_rediscovery: self.catalog_rediscovery,
            catalog_discovery: Arc::default(),
            provider_startup: Arc::default(),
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
            paced_readings: Arc::default(),
            sweep_pulse: Arc::new(crate::execution::gates::pulse::SweepPulse::new()),
            write_stops: Arc::default(),
            context_token_snapshots: self.context_token_snapshots,
            execution_locks: Arc::new(Mutex::new(HashMap::new())),
            job_launch_locks: Arc::new(Mutex::new(HashMap::new())),
            call_settlement_locks: Arc::new(Mutex::new(HashMap::new())),
            terminal_completion_claims: Arc::new(Mutex::new(HashMap::new())),
            job_launch_claims: Arc::new(Mutex::new(HashMap::new())),
            job_openings: Default::default(),
            parent_resumes_in_flight: Default::default(),
            jj_store_locks: Arc::new(Mutex::new(HashMap::new())),
            backups: Arc::new(crate::backup_coordination::BackupService::new()),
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
            announced_settings: Arc::default(),
            impact_graphs: Arc::default(),
            institutions: Arc::default(),
            session_reseed_fallback_attempted: Arc::new(Mutex::new(HashSet::new())),
            suspension_resolvers: Arc::default(),
            wait_triggers: Arc::new(Mutex::new(HashSet::new())),
            adoption: Arc::default(),
            turn_end_checks_in_flight: Arc::new(Mutex::new(HashMap::new())),
            review_deferrals: Arc::default(),
            parked_review_lanes: Default::default(),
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
            context_lists: self.context_lists,
            hold_sources: self.hold_sources,
            operator_requests: Arc::new(
                crate::operator_requests::registry::RequestRegistry::default(),
            ),
            invoke_authority: Arc::new(std::sync::Mutex::new(Some(
                crate::operator_requests::InvokeAuthority::new(),
            ))),
            codex_pool,
        };
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(seed) = initial_credentials {
            if matches!(orchestrator.provider_metadata(), Ok(None)) {
                orchestrator
                    .credential_store
                    .update_metadata(
                        || {
                            let accounts = seed
                                .accounts
                                .into_iter()
                                .map(|account| {
                                    orchestrator
                                        .seal_provider_account(account, None)
                                        .map(|sealed| sealed.account)
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            Ok(CredentialStore {
                                user_id: seed.user_id,
                                accounts,
                                git_identities: seed.git_identities,
                                project_overrides: seed.project_overrides,
                                retired_logins: seed.retired_logins,
                                config_dir: orchestrator.config_dir.clone(),
                            }
                            .into())
                        },
                        |_| Ok(((), true)),
                    )
                    .expect("seed sealed test provider accounts");
            }
        }
        if let Some(handle) = tokio::runtime::Handle::try_current()
            .ok()
            .filter(|_| !quiet)
        {
            orchestrator
                .provider_admission_cache
                .bind_runtime(handle.clone());
            orchestrator.admission_renewal.start(&handle);
            let cache = Arc::downgrade(&orchestrator.provider_admission_cache);
            cairn_common::task::spawn_on(&handle, async move {
                while codex_snapshot_changes.recv().await.is_some() {
                    let Some(cache) = cache.upgrade() else {
                        break;
                    };
                    cache.invalidate(
                        crate::runtime_admission::PROVIDER_ADMISSION_KEY,
                        "codex-pool-lifecycle",
                    );
                }
            });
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
        if let Err(error) = crate::operator_requests::project_preferences::register(&orchestrator) {
            tracing::error!(%error, "project_preferences consumer registration failed");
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

#[doc(hidden)]
pub fn fleet_is_warming(executor_count: usize, boot_at: i64, captured_at_unix_ms: u64) -> bool {
    executor_count == 0
        && captured_at_unix_ms / 1_000
            < boot_at.saturating_add(FLEET_STARTUP_GRACE_SECS).max(0) as u64
}

#[doc(hidden)]
pub fn executor_health_reasons(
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

#[doc(hidden)]
pub fn substrate_health_status(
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
    pub board: Option<cairn_checks::board::CheckStatusBoard>,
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

    #[doc(hidden)]
    pub fn cancel(&self, reason: TurnEndCancelReason) {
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

    #[doc(hidden)]
    pub fn is_cancelled(&self) -> bool {
        self.inner.reason.load(Ordering::SeqCst) != NOT_CANCELLED
    }

    #[doc(hidden)]
    pub fn cancel_reason(&self) -> Option<TurnEndCancelReason> {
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

    #[doc(hidden)]
    pub async fn cancelled(&self) -> TurnEndCancelReason {
        loop {
            if let Some(reason) =
                TurnEndCancelReason::from_discriminant(self.inner.reason.load(Ordering::SeqCst))
            {
                return reason;
            }
            self.inner.notify.notified().await;
        }
    }

    #[doc(hidden)]
    pub fn set_runtime_status(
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

    #[doc(hidden)]
    pub fn set_wave_board(&self, board: cairn_checks::board::CheckStatusBoard) {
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
    #[doc(hidden)]
    pub fn cancel(&self) -> &TurnEndCancel {
        &self.cancel
    }

    #[doc(hidden)]
    pub fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    #[doc(hidden)]
    pub async fn finish(mut self, state: &str, reason: &str) {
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
    pub bucket_store: Option<Arc<cairn_buckets::BucketBlobStore>>,
    pub(crate) execution_output_writers: Arc<cairn_core_base::execution_outputs::WriterBook>,
    pub repl_state: Arc<crate::execution::repl::state::ReplState>,
    project_overlays: Arc<cairn_core_base::git::overlay::ProjectOverlayRegistry>,

    #[doc(hidden)]
    pub park_slots: Arc<crate::orchestrator::lifecycle::ParkSlots>,
    pub quiesce: Arc<cairn_core_base::quiesce::QuiesceGate>,
    #[doc(hidden)]
    pub turn_end_tails: Arc<crate::orchestrator::lifecycle::TurnEndTails>,
    #[doc(hidden)]
    pub permission_waiters: Arc<crate::authorization::permission::PermissionWaiters>,
    pub(crate) steerable_calls: Arc<crate::runs::batches::open_calls::SteerableCalls>,
    #[doc(hidden)]
    pub resolution_responses: Arc<Mutex<HashMap<String, Option<crate::transitions::Resolution>>>>,
    pub approval_keys: Arc<crate::approvals_client::ApprovalKeys>,
    pub page_renders: Arc<render_slots::RenderSlots>,
    pub host_scratch: Arc<crate::scratch::residences::ResidenceState>,
    pub relay: Arc<crate::ingress::channel::RelaySignals>,
    pub linear: Arc<crate::linear::LinearSignals>,
    pub private_lanes: Arc<crate::execution::jobs::PrivateLaneLedger>,
    pub admission_renewal: Arc<crate::execution::jobs::AdmissionRenewal>,
    pub(crate) pipe_health: cairn_common::pipe_health::PipeHealthMonitor,
    pub(crate) pipe_floor: Arc<pipe_floor::PipeFloorShared>,
    #[doc(hidden)]
    pub provider_admission_cache: Arc<crate::runtime_admission::ProviderAdmissionCache>,
    pub agent_memory: Arc<crate::agent_process::live_memory::AgentMemorySampler>,
    agent_summary: Arc<agent_summary::AgentSummary>,
    pub startup_readiness: startup_readiness::StartupReadiness,
    pub host_network: Arc<cairn_core_base::services::host_network::HostNetwork>,
    runner_storage: Arc<runner_storage::RunnerStorage>,
    pub start_attempts: Arc<crate::backends::start_attempt::StartAttempts>,
    pub(crate) unrecorded_losses: Arc<crate::runs::durable_suspend::UnrecordedLosses>,
    restart_resume_boot_pass_over: Arc<std::sync::atomic::AtomicBool>,

    #[doc(hidden)]
    pub permission_responses: broadcast::Sender<(String, String)>,
    pub run_completions: broadcast::Sender<String>,
    pub prompt_responses: broadcast::Sender<(
        String,
        cairn_core_base::resource_support::values::AnsweredPrompt,
    )>,

    pub browser_bridge_responses: broadcast::Sender<(String, String)>,

    pub browser_nav_events: broadcast::Sender<cairn_core_base::browsers::BrowserNavEvent>,

    pub browser_network: Arc<cairn_core_base::browser_network::BrowserNetworkArchive>,

    pub fact_log: crate::routes::FactLogHandle,

    pub trigger_events: broadcast::Sender<TriggerEvent>,

    pub attention_changed: broadcast::Sender<AttentionEvent>,

    pub containment_grants: Arc<crate::authorization::containment_grants::ContainmentGrants>,

    credential_store: CredentialStoreHandle,
    provider_secrets: Option<Arc<dyn crate::credentials::AccountSecrets>>,
    account_edits: Arc<std::sync::Mutex<()>>,
    pub(crate) pending_account_sign_ins:
        crate::operator_requests::settings_change::PendingAccountsSignIns,
    pub(crate) pending_github_connect:
        crate::operator_requests::settings_change::PendingGitHubConnections,
    pub(crate) settings_github_connect: Arc<crate::github::manifest::SettingsConnect>,
    claude_feeds: cairn_models::claude::feeds::ClaudeCredentialFeeds,

    #[doc(hidden)]
    pub subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    #[doc(hidden)]
    pub models_runtime: models::ModelRuntime,
    agy_profiles: Arc<agy_profiles::AgyProfiles>,
    decision_observations: Arc<decide::DecisionObservations>,
    #[doc(hidden)]
    pub segment_ids: Arc<cairn_models::decide::segments::SegmentIds>,
    pub decision_staged_adapters: Arc<decide_adapters::StagedAdapters>,
    token_forecaster:
        Arc<std::sync::OnceLock<Arc<dyn cairn_judgment::token_forecast::TokenForecaster>>>,

    pub(crate) mcp_binary_path: String,
    pub jj_binary_path: String,
    pub config_dir: PathBuf,
    #[doc(hidden)]
    pub automatic_compute_budget: std::time::Duration,
    #[doc(hidden)]
    pub build_service_runtime: Arc<
        Mutex<HashMap<String, crate::orchestrator::build_services::BuildServiceRuntimeDiagnostic>>,
    >,
    turn_end_checks_in_flight: Arc<Mutex<HashMap<String, TurnEndCancel>>>,
    #[doc(hidden)]
    pub review_deferrals: Arc<crate::execution::checks_turn_end::ReviewDeferrals>,
    pub(crate) parked_review_lanes:
        crate::execution::checks_base_compile::review::ParkedReviewLanes,
    review_durability_errors:
        Arc<Mutex<HashMap<String, Vec<crate::execution::checks_turn_end::ReviewDurabilityError>>>>,
    review_log_generations: Arc<Mutex<HashMap<String, ReviewLogGeneration>>>,
    recent_turn_end_check_requests: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    #[doc(hidden)]
    pub main_cadence: Arc<Mutex<cairn_checks::main_cadence::CadenceSlots>>,
    pub(crate) artifact_revisions: Arc<crate::execution::artifact_revisions::RevisionDeliveries>,
    write_checks_in_flight: Arc<Mutex<HashMap<String, usize>>>,
    pub lane_claims: Arc<cairn_checks::run::lane_claims::LaneClaims>,
    #[doc(hidden)]
    pub late_write_checks: Arc<crate::execution::late_write_checks::LateWriteChecks>,
    pub write_wave_boards: Arc<cairn_checks::board::WriteWaveBoards>,
    #[doc(hidden)]
    pub node_check_status_cache: Arc<crate::execution::checks_status::NodeCheckStatusCache>,
    pr_refresh_cache: Arc<
        crate::orchestrator::generation_cache::GenerationCache<
            Arc<cairn_core_base::merge_requests::snapshot::PrSnapshot>,
        >,
    >,
    pub(crate) pending_deliveries_cache: Arc<generation_cache::PendingDeliveriesCache>,
    pub context_lists: Arc<config_resource::ContextListCache>,
    pub(crate) hold_sources: Arc<crate::notifications::HoldRegistry>,
    #[doc(hidden)]
    pub operator_requests: Arc<crate::operator_requests::registry::RequestRegistry>,
    invoke_authority: Arc<std::sync::Mutex<Option<crate::operator_requests::InvokeAuthority>>>,
    pub fleet: cairn_fleet::Fleet,
    residency_ports: Arc<ResidencyPorts>,
    pub(crate) object_grant_signer: Arc<object_plane::grant_signer::GrantSigner>,
    pub object_plane: Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    // WHY: owned here, not in `process_state.processes`, so warm-process GC never
    // treats the shared Codex pool as an evictable per-session process.
    #[doc(hidden)]
    pub codex_pool: Arc<crate::backends::codex::pool::CodexAppServerPool>,
    pub schema_dir: Option<PathBuf>,
    pub mcp_callback_port: u16,
    pub boot_at: i64,
    #[doc(hidden)]
    pub boot_at_ms: i64,
    pub library: crate::library::LibraryContext,
    // WHY: work is often triggered from plain OS threads with no runtime context,
    // so background work runs on this handle rather than the caller's.
    runtime: Option<tokio::runtime::Handle>,
    attached_ui: Arc<Mutex<AttachedUi>>,
    vibe_state: Option<Arc<VibeState>>,
    session_visibility: cairn_embeddings::visibility::SessionVisibility,
    embed_join: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    embed_tx: Arc<std::sync::Mutex<Option<cairn_embeddings::worker::EmbedSender>>>,
    era_summary_tx: crate::threads::era_worker::EraSummarySender,
    tenet_evidence_hint: Arc<tokio::sync::Notify>,
    supply_changed: Arc<tokio::sync::Notify>,
    embed_gate: Arc<EmbedGate>,
    embed_caches: Arc<embed::EmbedCaches>,
    inference_availability: Arc<std::sync::Mutex<crate::backends::inference::AvailabilitySnapshot>>,
    embed_space: Arc<SpaceState>,
    semantic_search: Arc<SemanticSearch>,
    search_records: Arc<crate::search_port::SearchRecords>,

    pub account_manager: Arc<AccountManager>,

    pub anon_device_manager: Arc<AnonDeviceManager>,

    pub notifier: Notifier,

    api_config: ApiConfig,

    pub effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    pub(crate) effect_permits: cairn_workflow::runtime::EffectPermits,
    pub(crate) execution_sweeps: Arc<cairn_workflow::advancement::ExecutionSweeps>,

    pub browser_command_tx: Option<cairn_core_base::browsers::BrowserCommandTx>,

    browser_host: Option<cairn_core_base::browsers::BrowserHostProbe>,

    pub browser_loading: Arc<Mutex<HashMap<String, bool>>>,

    browser_refusals: Arc<Mutex<HashMap<String, cairn_core_base::browsers::BrowserRefusal>>>,

    browser_turns: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,

    pub(crate) executor: Arc<OnceLock<Arc<dyn EffectExecutor>>>,

    mcp_gateway: Arc<OnceLock<Arc<dyn McpGateway>>>,

    claude_alias_cache:
        Arc<generation_cache::GenerationCache<Vec<cairn_models::interface::AliasResolution>>>,

    #[doc(hidden)]
    pub model_catalog: Arc<RwLock<HashMap<String, ProviderModelCatalog>>>,
    settings_memo: Arc<cairn_config::file_memo::FileMemo<(), crate::models::Settings>>,
    pub models_memo: Arc<
        cairn_config::file_memo::FileMemo<Option<PathBuf>, cairn_config::allotment::ModelsConfig>,
    >,
    // WHY: off in test builds: a full refresh reaches every enabled provider over
    // the network and stamps errors over whatever catalog the test seeded.
    #[doc(hidden)]
    pub catalog_rediscovery: bool,
    #[doc(hidden)]
    pub catalog_discovery: Arc<catalog_discovery::CatalogDiscovery>,
    provider_startup: Arc<provider_startup::ProviderStartup>,
    pub(crate) host_memory: Arc<dyn crate::agent_process::memory::MemoryProbe>,
    pub provider_usage_snapshots: ProviderUsageSnapshots,
    #[doc(hidden)]
    pub provider_usage_captures: ProviderUsageCaptures,
    pub drain_book: Arc<cairn_models::usage::drain::DrainBook>,
    pub(crate) reconciled_subscriptions: subscription_periods::ReconciledSubscriptions,
    pub sidebar_active_issues:
        Arc<std::sync::RwLock<Option<Vec<crate::models::SidebarActiveIssue>>>>,
    sidebar_active_issues_generation: Arc<std::sync::atomic::AtomicU64>,
    pub sidebar_active_issues_rebuild: Arc<TokioMutex<()>>,
    sidebar_active_issues_rebuild_count: Arc<std::sync::atomic::AtomicU64>,
    pub launch_admission_waits: Arc<crate::orchestrator::wakes::LaunchAdmissionWaits>,
    pub(crate) paced_readings: Arc<crate::execution::pacing::ReadingRequests>,
    pub sweep_pulse: Arc<crate::execution::gates::pulse::SweepPulse>,
    pub write_stops: Arc<crate::callback::write_replay::WriteStops>,
    context_token_snapshots: Arc<RwLock<HashMap<String, ContextTokenState>>>,

    execution_locks: Arc<Mutex<HashMap<String, Arc<TokioMutex<()>>>>>,

    // WHY: a `std` mutex because the launch funnels are synchronous and block on
    // `run_db`; it is not reentrant, so acquire it at exactly one level.
    job_launch_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,

    call_settlement_locks: Arc<Mutex<CallSettlementLocks>>,

    terminal_completion_claims: Arc<Mutex<HashMap<String, Arc<TerminalCompletionOwner>>>>,

    // WHY: a cold start's process registers after an await the launch lock's
    // guard cannot cross, so this claim carries admission across that gap; it is
    // in memory and RAII-released so no crash can leave a job unable to resume.
    job_launch_claims: Arc<Mutex<HashMap<String, String>>>,
    job_openings: JobOpenings,
    pub parent_resumes_in_flight:
        crate::execution::delegation::runtime::resume::ParentResumesInFlight,

    // WHY: keyed by store path, not execution, because concurrent jj ops on one
    // store from forked operation logs mint divergent conflicted changes.
    jj_store_locks: Arc<Mutex<HashMap<String, Arc<store_lock::PriorityLock>>>>,
    pub backups: Arc<crate::backup_coordination::BackupService>,
    #[doc(hidden)]
    pub jj_store_lock_metrics: Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
    jj_store_lock_queued: Arc<tokio::sync::Notify>,
    branch_reservations: Arc<BranchReservations>,

    pub(crate) check_request_preparations:
        Arc<crate::orchestrator::base_advance::preparation::SharedPreparations>,

    pub base_branch_sync: Arc<crate::orchestrator::base_branch_sync::BaseBranchSyncRegistry>,
    pub(crate) upstream_sync: Arc<crate::orchestrator::upstream_sync::UpstreamSyncRegistry>,

    #[doc(hidden)]
    pub build_service_children: Arc<Mutex<HashMap<String, Box<dyn ChildProcess>>>>,

    // WHY: a settings restart, the supervisor tick and a startup launch can
    // arrive at once and would race on one port into competing daemons.
    #[doc(hidden)]
    pub build_service_reconcile: Arc<Mutex<()>>,

    #[doc(hidden)]
    pub compile_cache_service:
        Arc<RwLock<Option<crate::orchestrator::build_services::ObservedCompileCacheService>>>,

    // WHY: a second code-map request is dropped, not queued: the running pass
    // re-reads the base after each round and covers whatever advanced.
    pub(crate) codemap_refresh_in_flight: Arc<Mutex<HashSet<String>>>,

    pub(crate) announced_settings:
        Arc<Mutex<HashMap<String, crate::projects::crud::RecordedSettingsVersion>>>,

    pub(crate) impact_graphs: Arc<crate::projects::impact::ImpactGraphs>,

    pub institutions: Arc<crate::projects::institutions::Institutions>,

    // WHY: one reseed attempt per session: the fallback's fresh session passes no
    // `--resume`, so a second attempt is a duplicate or an unfixable failure.
    pub(crate) session_reseed_fallback_attempted: Arc<Mutex<HashSet<String>>>,

    pub(crate) suspension_resolvers: Arc<crate::runs::durable_suspend::Resolvers>,
    pub(crate) wait_triggers: Arc<Mutex<HashSet<String>>>,
    #[doc(hidden)]
    pub adoption: Arc<crate::runs::batches::adopted::AdoptionState>,
}

#[doc(hidden)]
pub fn resolve_embed_token(account: &AccountManager, anon: &AnonDeviceManager) -> Option<String> {
    account
        .get_jwt()
        .ok()
        .flatten()
        .or_else(|| anon.get_anon_jwt().ok().flatten())
}

struct TerminalCompletionOwner {
    turn_id: String,
}

#[doc(hidden)]
pub struct TerminalCompletionGuard {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpeningVerdict {
    Wanted,
    Undecided,
    Withdrawn,
}

#[derive(Default)]
struct OpeningState {
    preparing: bool,
    withdrawn: bool,
    resolutions: usize,
}

#[derive(Default)]
struct Opening(Mutex<OpeningState>);

impl Opening {
    fn state(&self) -> std::sync::MutexGuard<'_, OpeningState> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn verdict(&self) -> OpeningVerdict {
        let state = self.state();
        if state.withdrawn {
            OpeningVerdict::Withdrawn
        } else if state.resolutions > 0 {
            OpeningVerdict::Undecided
        } else {
            OpeningVerdict::Wanted
        }
    }
}

type HeldOpenings = HashMap<String, Vec<Arc<Opening>>>;

#[derive(Clone, Default)]
pub(crate) struct JobOpenings(Arc<Mutex<HeldOpenings>>);

impl JobOpenings {
    fn held(&self) -> std::sync::MutexGuard<'_, HeldOpenings> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn withdraw(&self, job_id: &str) {
        for opening in self.held().get(job_id).into_iter().flatten() {
            opening.state().withdrawn = true;
        }
    }

    pub(crate) fn begin_resolution(&self) -> OpeningResolution {
        OpeningResolution {
            openings: self.clone(),
            suspended: Mutex::default(),
        }
    }

    fn waiting(&self) -> Vec<String> {
        self.held()
            .iter()
            .filter(|(_, openings)| {
                openings.iter().any(|opening| {
                    let state = opening.state();
                    !state.preparing && !state.withdrawn
                })
            })
            .map(|(job_id, _)| job_id.clone())
            .collect()
    }
}

// WHY: a resolution's transaction can roll back after it reached an opening. The opening stays
// undecided, and its run uninserted, until the transaction commits or this is dropped.
pub(crate) struct OpeningResolution {
    openings: JobOpenings,
    suspended: Mutex<Vec<Arc<Opening>>>,
}

impl OpeningResolution {
    pub(crate) fn suspend(&self, job_id: &str) -> bool {
        let held = self.openings.held();
        let Some(openings) = held.get(job_id) else {
            return false;
        };
        let mut suspended = self
            .suspended
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for opening in openings {
            if !suspended.iter().any(|known| Arc::ptr_eq(known, opening)) {
                opening.state().resolutions += 1;
                suspended.push(opening.clone());
            }
        }
        true
    }

    pub(crate) fn settle(&self, committed: bool) {
        let suspended = std::mem::take(
            &mut *self
                .suspended
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for opening in suspended {
            let mut state = opening.state();
            state.withdrawn |= committed;
            state.resolutions -= 1;
        }
    }
}

impl Drop for OpeningResolution {
    fn drop(&mut self) {
        self.settle(false);
    }
}

// WHY: a start awaits model calls before its run exists. While it waits nothing durable tells it
// from a job with no work, so this claim keeps a status sweep from resetting it. It carries a stop
// or a resolution to the start until the run is inserted.
pub struct JobOpening {
    openings: JobOpenings,
    job_id: String,
    opening: Arc<Opening>,
}

impl JobOpening {
    pub(crate) fn prepare(&self) -> bool {
        let mut state = self.opening.state();
        state.preparing = true;
        !state.withdrawn
    }

    pub(crate) fn verdict(&self) -> impl Fn() -> OpeningVerdict + Send + Sync + 'static {
        let opening = self.opening.clone();
        move || opening.verdict()
    }
}

impl Drop for JobOpening {
    fn drop(&mut self) {
        let mut held = self.openings.held();
        if let Some(openings) = held.get_mut(&self.job_id) {
            openings.retain(|opening| !Arc::ptr_eq(opening, &self.opening));
            if openings.is_empty() {
                held.remove(&self.job_id);
            }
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

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn object_grant_keys_for_test(
        &self,
    ) -> Result<Vec<cairn_common::object_grant::VerifyingKey>, String> {
        self.object_grant_signer.keys(&self.object_grant_issuer())
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn replace_object_plane_for_test(
        &mut self,
        plane: Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    ) {
        Arc::make_mut(&mut self.residency_ports).object_plane = plane.clone();
        self.object_plane = plane;
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn replace_fleet_for_test(&mut self, fleet: cairn_fleet::Fleet) {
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
    pub fn spawn_detached_or(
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

    #[doc(hidden)]
    pub fn supply_changed(&self) -> Arc<tokio::sync::Notify> {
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
        let publishers = cairn_fleet::publishers::fleet_publishers(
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

    pub fn cancel_cell_request(&self, request_id: &str) -> cairn_fleet::coalescing::CancelOutcome {
        let cancelled = self.fleet.cancel_request(request_id);
        if cancelled != cairn_fleet::coalescing::CancelOutcome::Unknown {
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

    pub fn project_overlays(&self) -> &Arc<cairn_core_base::git::overlay::ProjectOverlayRegistry> {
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

    pub fn resolution_responses(
        &self,
    ) -> &Arc<Mutex<HashMap<String, Option<crate::transitions::Resolution>>>> {
        &self.resolution_responses
    }

    pub fn pr(&self) -> &dyn crate::merge_requests::port::PrPort {
        self.surfaces.pr.as_ref()
    }

    pub fn inference(&self) -> &dyn crate::inference_port::InferencePort {
        self.surfaces.inference.as_ref()
    }

    pub fn publications(&self) -> &dyn crate::publication_port::PublicationPort {
        self.surfaces.publications.as_ref()
    }

    pub fn upstream(&self) -> &dyn crate::upstream::UpstreamPort {
        self.surfaces.upstream.as_ref()
    }

    pub fn search(&self) -> &Arc<dyn crate::search_port::SearchPort> {
        &self.surfaces.search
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

    #[expect(
        dead_code,
        reason = "cairn/6268's filing placement is the consumer; it swaps its no-forecaster state for this"
    )]
    pub(crate) fn token_forecaster(
        &self,
    ) -> Arc<dyn cairn_judgment::token_forecast::TokenForecaster> {
        match self.token_forecaster.get() {
            Some(installed) => installed.clone(),
            None => crate::judgment_host::JudgmentHost::new(self).token_forecaster(),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn install_token_forecaster_for_test(
        &self,
        forecaster: Arc<dyn cairn_judgment::token_forecast::TokenForecaster>,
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

    pub fn browser_host(&self) -> cairn_core_base::browsers::BrowserHost {
        self.browser_host
            .as_ref()
            .map_or(cairn_core_base::browsers::BrowserHost::Here, |probe| {
                probe()
            })
    }

    pub fn require_browser_host(&self) -> Result<(), String> {
        match self.browser_host() {
            cairn_core_base::browsers::BrowserHost::Absent => {
                Err(cairn_common::desktop_protocol::NO_BROWSER_HOST.to_string())
            }
            _ => Ok(()),
        }
    }

    // WHY: nothing more will be reported about these panes, and anyone waiting on one, loading or not,
    // would wait out a whole budget. The event names no address, which tells it apart from a page the
    // browser refused.
    pub fn lose_browser_panes(&self, panes: impl IntoIterator<Item = String>) {
        use cairn_core_base::browsers::{BrowserNavEvent, NavPhase};
        for browser_id in panes {
            self.set_browser_loading(&browser_id, false);
            let _ = self.browser_nav_events.send(BrowserNavEvent {
                browser_id,
                url: String::new(),
                phase: NavPhase::Refused,
                reason: Some(cairn_common::desktop_protocol::BROWSER_HOST_LOST.to_string()),
            });
        }
    }

    pub fn set_browser_loading(&self, browser_id: &str, loading: bool) {
        if let Ok(mut map) = self.browser_loading.lock() {
            map.insert(browser_id.to_string(), loading);
        }
    }

    // WHY: WebKit does not say which click or address started a load, so two actions waiting on one
    // pane could each take the other's outcome. Each holds its turn until it has its own.
    pub async fn browser_turn(&self, browser_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let turn = self
            .browser_turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(browser_id.to_string())
            .or_default()
            .clone();
        turn.lock_owned().await
    }

    pub fn record_browser_navigation(&self, report: cairn_core_base::browsers::BrowserNavReport) {
        use cairn_core_base::browsers::{BrowserNavEvent, BrowserRefusal, NavPhase};
        if let Some(loading) = report.loading {
            self.set_browser_loading(&report.browser_id, loading);
        }
        let (Some(url), Some(phase)) = (report.url, report.phase) else {
            return;
        };
        match phase {
            NavPhase::Refused | NavPhase::ActionRefused => self.set_browser_refusal(
                &report.browser_id,
                Some(BrowserRefusal {
                    url: url.clone(),
                    reason: report.reason.clone().unwrap_or_default(),
                }),
            ),
            NavPhase::Started if report.main_frame => {
                self.set_browser_refusal(&report.browser_id, None)
            }
            NavPhase::Started | NavPhase::Finished => {}
        }
        // WHY: waiters follow the page and the action that opened it; a frame decides neither.
        if report.main_frame || phase == NavPhase::ActionRefused {
            let _ = self.browser_nav_events.send(BrowserNavEvent {
                browser_id: report.browser_id,
                url,
                phase,
                reason: report.reason,
            });
        }
    }

    pub fn set_browser_refusal(
        &self,
        browser_id: &str,
        refusal: Option<cairn_core_base::browsers::BrowserRefusal>,
    ) {
        if let Ok(mut map) = self.browser_refusals.lock() {
            match refusal {
                Some(refusal) => map.insert(browser_id.to_string(), refusal),
                None => map.remove(browser_id),
            };
        }
    }

    pub fn browser_refusal(
        &self,
        browser_id: &str,
    ) -> Option<cairn_core_base::browsers::BrowserRefusal> {
        self.browser_refusals.lock().ok()?.get(browser_id).cloned()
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

    pub fn execution_lock(&self, execution_id: &str) -> Arc<TokioMutex<()>> {
        shared_keyed_lock(&self.execution_locks, execution_id.to_string())
    }

    #[doc(hidden)]
    pub fn claim_terminal_completion(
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

    #[doc(hidden)]
    pub fn has_terminal_completion_claim(&self, run_id: &str) -> bool {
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

    #[doc(hidden)]
    pub fn is_turn_terminal_claimed(&self, turn_id: &str) -> bool {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|owner| owner.turn_id == turn_id)
    }

    #[doc(hidden)]
    pub fn call_settlement_lock(&self, run_id: &str, turn_id: &str) -> Arc<Mutex<()>> {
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

    pub fn open_job_launch(&self, job_id: &str) -> JobOpening {
        let opening = Arc::new(Opening::default());
        self.job_openings
            .held()
            .entry(job_id.to_string())
            .or_default()
            .push(opening.clone());
        JobOpening {
            openings: self.job_openings.clone(),
            job_id: job_id.to_string(),
            opening,
        }
    }

    pub(crate) fn job_openings(&self) -> JobOpenings {
        self.job_openings.clone()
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
        let opening = self.job_openings.waiting();
        self.job_launch_claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .cloned()
            .chain(opening)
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

    pub fn search_records(&self) -> &Arc<crate::search_port::SearchRecords> {
        &self.search_records
    }

    pub fn start_background_workers(&self) {
        crate::threads::era_worker::spawn(self.clone(), &self.era_summary_tx);
        crate::tenet_host::spawn_evidence_worker(self.clone());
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
                crate::security::operator_recovery::refresh_notices(&orch).await;
            });
        }
        if let Err(error) = self.upstream().start(self) {
            tracing::error!(%error, "upstream_contribution consumer registration failed");
        }
        crate::operator_requests::create_thread::spawn_recovery(self.clone());
        crate::operator_requests::create_bucket::spawn_recovery(self.clone());
        crate::operator_requests::project_preferences::spawn_recovery(self.clone());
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
        self.inference().start_control(self);
        crate::fleet::models::spawn(self.clone());
        self.spawn_detached(cairn_judgment::token_forecast::worker::run(
            crate::judgment_host::JudgmentHost::new(self),
            self.db.clone(),
            self.services.clock.clone(),
        ));
        self.search().reserve_records(self);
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
        self.inference().start_recovery(self);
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
        let db = self.db.local.clone();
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
                let home = config_dir.clone();
                let db = db.clone();
                match tokio::task::spawn_blocking(move || {
                    cairn_core_base::library_roots::sweep_recorded_views(&home, &db)
                })
                .await
                {
                    Ok(Ok(retired)) if retired != 0 => {
                        log::info!("recorded project library views retired: {retired}");
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => log::warn!("recorded project library retention: {error}"),
                    Err(error) => log::warn!("recorded project library retention task: {error}"),
                }
            }
        });
        self.agent_memory
            .start(self.process_state.clone(), self.services.emitter.clone());
    }

    pub fn session_visibility(&self) -> &cairn_embeddings::visibility::SessionVisibility {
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
        let (tx, rx) = cairn_embeddings::worker::EmbedSender::channel();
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
            cairn_embeddings::turns::spawn_turn_embedding_sweep(keeper.clone(), consented.clone());
            orch.semantic_search().spawn_keeper(keeper.clone());
            cairn_embeddings::resources::spawn_resource_sweep(
                keeper.clone(),
                consented.clone(),
                Arc::new(orch.clone()),
            );
            if let Some(vibes) = orch.vibe_state.clone() {
                cairn_embeddings::vibe_recompute::spawn_vibe_axes_recompute(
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

    #[doc(hidden)]
    pub fn review_durability_errors(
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

    #[doc(hidden)]
    pub fn register_review_log_generation(&self, job_id: &str, attempt_id: &str) {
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

    #[doc(hidden)]
    pub fn end_turn_end_checks(&self, job_id: &str, owner: &TurnEndCancel) -> bool {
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

    // WHY: `act` runs under the in-flight lock, so no wave can start, and under the
    // job's generation lock, so no detached recorder can write; taken in slot
    // acquisition's order. It must stay short and never re-enter either.
    pub(crate) fn while_review_logs_idle<T>(
        &self,
        job_id: &str,
        act: impl FnOnce() -> T,
    ) -> Option<T> {
        let map = self
            .turn_end_checks_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.contains_key(job_id) {
            return None;
        }
        let generation = self
            .review_log_generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .cloned();
        let _writing = generation.as_ref().map(|generation| {
            generation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        });
        Some(act())
    }

    pub fn turn_end_checks_in_flight(&self, job_id: &str) -> bool {
        self.turn_end_checks_in_flight
            .lock()
            .map(|map| map.contains_key(job_id))
            .unwrap_or(false)
    }

    #[doc(hidden)]
    pub fn begin_write_checks(&self, job_id: &str) {
        if let Ok(mut jobs) = self.write_checks_in_flight.lock() {
            *jobs.entry(job_id.to_string()).or_default() += 1;
        }
        self.invalidate_node_check_status(job_id, "head-tree-or-write-check-submission");
    }

    #[doc(hidden)]
    pub fn end_write_checks(&self, job_id: &str) {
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

    #[doc(hidden)]
    pub fn write_checks_in_flight(&self, job_id: &str) -> bool {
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

    #[doc(hidden)]
    pub fn recent_turn_end_check_request_ids(&self, job_id: &str) -> HashMap<String, String> {
        self.recent_turn_end_check_requests
            .lock()
            .ok()
            .and_then(|jobs| jobs.get(job_id).cloned())
            .unwrap_or_default()
    }

    #[doc(hidden)]
    pub fn set_turn_end_check_request_id(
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

    #[doc(hidden)]
    pub fn invalidate_project_check_results(&self, project_id: &str) {
        self.node_check_status_cache
            .invalidate_project_results(project_id);
    }

    pub fn pr_refresh_cache(
        &self,
    ) -> &crate::orchestrator::generation_cache::GenerationCache<
        Arc<cairn_core_base::merge_requests::snapshot::PrSnapshot>,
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

    pub fn announce_holds_changed(&self) {
        let _ = self.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": crate::notifications::HOLDS_TABLE, "action": "update"}),
        );
    }

    pub fn start_anon_device(&self) {
        let orch = self.clone();
        let anon = self.anon_device_manager.clone();
        cairn_common::task::spawn(async move {
            const STORE_RETRY: std::time::Duration = std::time::Duration::from_secs(60);
            let mut store = crate::security::secret_store::changes();
            loop {
                store.borrow_and_update();
                let gateway = cairn_models::types::embedding::CAIRN_GATEWAY_KEY;
                let gateway_requested = orch.embedding_selection().is_some_and(|selection| {
                    selection
                        .split_once('/')
                        .is_some_and(|(provider, _)| provider == gateway)
                });
                let needs_activation =
                    gateway_requested && anon.get_anon_jwt().ok().flatten().is_none();
                if let Err(error) = anon.ensure_registered().await {
                    log::debug!("this device's registration waits for the secret store: {error}");
                    tokio::select! {
                        _ = store.changed() => {}
                        _ = tokio::time::sleep(STORE_RETRY) => {}
                    }
                    continue;
                }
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

    pub fn check_in_risk(&self) -> cairn_judgment::check_in_risk::CheckInRiskService {
        cairn_judgment::check_in_risk::CheckInRiskService::new(
            self.db.local.clone(),
            self.config_dir_path().to_path_buf(),
            crate::judgment_host::JudgmentHost::new(self),
        )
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
        cairn_buckets::gc::spawn(self.db.local.clone(), self.bucket_store.clone());
        self.spawn_attachment_maintenance();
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

    fn spawn_attachment_maintenance(&self) {
        use cairn_core_base::attachment_objects::{
            run_maintenance, DrainBudget, MaintenanceCursor, DRAIN_ENV, MAINTENANCE_INTERVAL,
        };
        let Some(store) = self.db.local.attachment_store().cloned() else {
            return;
        };
        let setting = std::env::var(DRAIN_ENV).ok();
        let drain = cairn_core_base::archival::switch_enabled(setting.as_deref());
        if drain {
            log::info!("attachment drain: on ({DRAIN_ENV}={setting:?})");
        } else {
            log::warn!(
                "attachment drain: off ({DRAIN_ENV}={setting:?}); inline attachments stay in the \
                 database, and recorded deletions still run"
            );
        }
        let db = self.db.local.clone();
        let gate = self.quiesce.clone();
        cairn_common::task::spawn(async move {
            let mut cursor = MaintenanceCursor::default();
            loop {
                tokio::time::sleep(MAINTENANCE_INTERVAL).await;
                let Some(pass) = gate.admit() else {
                    continue;
                };
                let report = run_maintenance(
                    &db,
                    store.as_ref(),
                    &mut cursor,
                    DrainBudget::PRODUCTION,
                    drain,
                    chrono::Utc::now().timestamp(),
                )
                .await;
                drop(pass);
                if report.needs_attention() {
                    log::warn!("attachment maintenance: {report}");
                } else if !report.is_quiet() {
                    log::info!("attachment maintenance: {report}");
                }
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
            match cairn_core_base::merge_requests::changed_files_backfill::run_changed_files_backfill(&db)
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

    pub fn spawn_scheduler(&self) {
        crate::execution::scheduler::spawn_scheduler(self.clone());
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

    pub async fn recover_inline_settings_attempts_on_startup(&self) {
        if let Err(error) =
            crate::operator_requests::settings_change::recover_inline_settings_attempts(self).await
        {
            tracing::warn!(%error, "Could not settle interrupted settings confirmations");
        }
    }

    pub async fn reconcile_turn_end_check_attempts_on_startup(&self) {
        crate::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(self).await;
    }

    pub fn spawn_main_cadence_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            cairn_checks::main_cadence::arm_at_boot(&orch.checks_host()).await;
        });
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::execution::checks::requests::rearm_at_boot(&orch).await;
        });
    }

    pub fn main_cadence_backstop_wired(&self) -> bool {
        cairn_checks::main_cadence::backstop::wired(&self.checks_host())
    }

    pub fn spawn_publications_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            orch.publications().boot(&orch).await;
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
            orch.search().start(&orch).await;
            cairn_checks::main_cadence::origin_observed(&orch.checks_host()).await;
            cairn_fleet::project_services::sources::start_project_launch_services(&orch).await;
            crate::orchestrator::base_branch_sync::spawn_base_branch_poll(&orch);
            cairn_attention::wakes::rebuild::evaluate_pending_rebuild_wakes(
                &crate::attention_host::measurements(&orch),
            )
            .await;
            cairn_attention::wakes::measures::validate_pending_measures_at_boot(
                &crate::attention_host::measurements(&orch),
            )
            .await;
            cairn_attention::wakes::metrics::validate_pending_metrics_at_boot(
                &crate::attention_host::measurements(&orch),
            )
            .await;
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

    #[doc(hidden)]
    pub fn collect_warm_if_needed(&self) -> Vec<String> {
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

    #[doc(hidden)]
    pub fn collect_warm(&self, spawn_room: crate::agent_process::gc::SpawnRoom) -> Vec<String> {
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

    #[doc(hidden)]
    pub fn evict_one_warm_unit(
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
        #[cfg(any(test, feature = "test-utils"))]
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
        self.reconcile_provider_settings();
        let recover = self.clone();
        cairn_common::task::spawn(async move { recover.recover_agy_startup().await });
        let orch = self.clone();
        let sign_in_notices = Arc::new(sign_in_notices::SignInExpiryNotices::new(
            self.credential_store.clone(),
        ));
        self.register_hold_source(sign_in_notices.clone());
        self.register_hold_source(Arc::new(account_notice::AccountSignInNotice(
            self.account_manager.clone(),
        )));
        let starting = self.clone();
        let adopting = self.clone();
        self.register_hold_source(crate::security::secret_store::start(
            self.services.emitter.clone(),
            self.db.local.clone(),
            move |logins_readable| starting.advance_provider_startup(logins_readable),
            move || {
                adopting.emit_config_changed();
                adopting.adopt_web_provider_credentials();
                adopting.relay.notify_channel_changed();
                adopting.relay.notify_repaired();
                adopting.retry_workspace_embedding_for(
                    cairn_models::types::catalog::INFERENCE_BACKEND_KEY,
                );
            },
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
        // WHY: this sweep waits on Codex, so it keeps its own loop, one probe at a time, off the shared tick.
        {
            let orch = self.clone();
            cairn_common::task::spawn(async move {
                let mut interval = tokio::time::interval(SWEEP_INTERVAL);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let orch = orch.clone();
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        lifecycle::sweep_unattached_codex_turns(&orch)
                    })
                    .await
                    {
                        log::error!("Unattached Codex turn sweep panicked: {error}");
                    }
                }
            });
        }
        cairn_common::task::spawn(async move {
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

    #[doc(hidden)]
    pub async fn process_sweep_tick(&self) {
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

    // WHY: only a listing that names its input types and leaves images out counts; many list none.
    pub(crate) fn model_refuses_images(&self, backend: &str, model: &str) -> bool {
        let Ok(catalog) = self.model_catalog.read() else {
            return false;
        };
        catalog
            .get(&backend.to_lowercase())
            .and_then(|entry| {
                entry
                    .models
                    .iter()
                    .find(|listed| listed.model == model || listed.id == model)
            })
            .and_then(|listed| listed.modalities.as_ref())
            .is_some_and(|modalities| {
                !modalities.input.is_empty()
                    && !modalities
                        .input
                        .contains(&cairn_models::types::catalog::Modality::Image)
            })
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

    #[doc(hidden)]
    pub fn refresh_model_catalog(&self) {
        if !self.catalog_rediscovery {
            return;
        }
        let mut backends = self.enabled_providers();
        let inference = crate::backends::inference::INFERENCE_BACKEND_KEY;
        if !backends.iter().any(|key| key == inference) {
            backends.push(inference.to_string());
        }
        let queued: Vec<_> = backends
            .into_iter()
            .map(|backend| (self.catalog_discovery.queue(&backend), backend))
            .collect();
        for (_queued, backend) in queued {
            self.refresh_provider(&backend, true);
        }
        self.model_catalog_refreshed();
    }

    // WHY: a fresh Workspace's root thread is born while the database opens, before any
    // provider's models are known, so it is routed once a refresh has published them.
    fn model_catalog_refreshed(&self) {
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "model_catalog"}),
        );
        // WHY: the route is chosen once, so it waits until accounts that cannot be read yet can
        // compete; their becoming readable refreshes the catalog again.
        if self.provider_metadata().is_err() {
            return;
        }
        let orch = self.clone();
        let routed = crate::execution::jobs::run_db(async move {
            crate::threads::root::route_initial_provider(
                &orch,
                crate::threads::onboarding::WORKSPACE_PROJECT_ID,
            )
            .await;
            Ok(())
        });
        if let Err(error) = routed {
            log::warn!("the Workspace root thread could not be routed: {error}");
        }
    }

    pub async fn run_provider_model_catalog_refresh(
        &self,
        backend: &str,
    ) -> Result<ProviderModelCatalog, String> {
        let backend = backend.to_ascii_lowercase();
        if !cairn_models::types::catalog::is_supported(&backend) {
            return Err(format!("Unsupported backend: {backend}"));
        }
        let installed = self.provider_enabled(&backend);
        if !installed && !cairn_models::types::catalog::is_built_in(&backend) {
            return Err(format!(
                "{backend} is not enabled in this workspace. Add it from Settings → Providers first."
            ));
        }
        let orch = self.clone();
        let name = backend.clone();
        tokio::task::spawn_blocking(move || {
            let mut catalog = orch.refresh_provider(&name, installed);
            if name == crate::backends::inference::INFERENCE_BACKEND_KEY {
                crate::backends::inference::live_catalog(&orch, &mut catalog);
            }
            catalog
        })
        .await
        .map_err(|e| format!("model catalog refresh task failed: {e}"))
    }

    pub async fn rediscover_provider_models(
        &self,
        backend: &str,
    ) -> Result<cairn_models::interface::ListedProvider, String> {
        let listed = self.refresh_catalog_listing(backend).await?;
        let orch = self.clone();
        tokio::task::spawn_blocking(move || orch.model_catalog_refreshed())
            .await
            .map_err(|error| format!("announcing the refreshed catalog failed: {error}"))?;
        Ok(listed)
    }

    // WHY: discovery builds `reqwest::blocking` clients, whose runtimes panic when
    // dropped in an async context, so the refresh runs on a dedicated thread.
    pub fn spawn_model_catalog_refresh(&self) {
        self.catalog_discovery.supersede_all();
        let orch = self.clone();
        std::thread::spawn(move || {
            orch.refresh_model_catalog();
        });
    }

    pub(crate) fn spawn_provider_model_catalog_refresh(&self, backends: Vec<String>) {
        if !self.catalog_rediscovery {
            return;
        }
        for backend in &backends {
            self.catalog_discovery.supersede(backend);
        }
        let orch = self.clone();
        std::thread::spawn(move || {
            for backend in &backends {
                orch.refresh_provider(backend, true);
            }
            orch.model_catalog_refreshed();
        });
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod launch_testing;
#[cfg(any(test, feature = "test-utils"))]
pub mod typesafe_testing {
    use super::models::ModelRuntime;
    use super::Orchestrator;
    use crate::backends::typesafe::{assemble, TYPESAFE_BACKEND_KEY};
    use cairn_models::interface::decide::DecideRequest;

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
            error: error.map(|failure| failure.message),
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
