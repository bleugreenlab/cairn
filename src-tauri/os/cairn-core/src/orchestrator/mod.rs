//! Orchestrator — bundles all runtime state needed for agent execution.
//!
//! Both the Tauri desktop app and cairn-server create their own `Orchestrator`.
//! All orchestration functions take `&Orchestrator` instead of framework-specific
//! handles (e.g. `&AppHandle`).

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

/// Get or create `key`'s lock in a map of per-key locks, first dropping every
/// entry nobody else references.
///
/// Anyone holding or waiting on one of these locks keeps its own `Arc` to it,
/// so an entry only the map references guards nothing: the next caller for
/// its key gets a new lock, and no one can still be using the old one. A held
/// or awaited lock is never dropped. Pruning on every acquisition bounds the
/// map by the locks in use rather than by every key seen since boot.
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

    // Keep this exhaustive and adjacent to the decoder: encoding a new variant
    // without decoding it below would make `cancelled()` park forever after the
    // cancellation had already won its one notification.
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

/// The jj an orchestrator drives when its host names none.
///
/// The runtime always names the bundled sidecar, so outside tests this is only a
/// bare `jj` for PATH. A test build defaults to the sidecar the suites provision
/// and gate on (`cairn_vcs::jj::testing::provisioned_jj`): a fixture that builds
/// its store with that sidecar and then publishes through this orchestrator must
/// drive the same binary, or the outcome depends on whether the machine happens
/// to have its own jj on PATH. `JjEnv::resolve` still honours `CAIRN_JJ_BIN`
/// ahead of this path, so a suite that pins a private copy keeps it.
/// Why a projection rebuild found no databases: the runner that owned them has
/// been dropped.
fn runner_gone() -> String {
    "the runner is shutting down".to_string()
}

/// The automatic compute budget of a fixture that drives real jj, set by
/// [`OrchestratorBuilder::fixture_compute_budgets`].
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
        // Wrap the host's emitter once, here, so that every notification the
        // runtime produces — through `Notifier`, through `services.emitter`, from
        // anywhere in the crate — passes the projection generations on its way
        // out. Wrapping in `build()` instead would leave `Notifier` bound to the
        // raw emitter and silently miss the job and thread mutations it carries.
        //
        // The pending-delivery lists announce what they publish on the host's
        // own emitter, not the wrapped one: an announcement is not a write, and
        // nothing that invalidates a projection should see it. Their rebuilds
        // hold the databases weakly, so a driver task outliving the runner
        // finds nothing to rebuild rather than keeping it alive.
        let dbs = Arc::downgrade(&db);
        let hold_sources = Arc::new(crate::notifications::HoldRegistry::default());
        // One list per job, announced per job, so a change reaches only the panes
        // showing that job. A side-channel notice ages out of its list with no
        // write to say so; the rebuild asks for a re-check then, once per distinct
        // expiry rather than once per rebuild, since a rebuild can run every
        // second and the horizon is a day.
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
        // Stored status announces on the host's own emitter, as the caches'
        // publications do: an announcement is not a write.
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
            // Off in test builds, with no way to turn it off in any other; see
            // `Orchestrator::catalog_rediscovery`.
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

    /// Replace this host's network authority, so a test can drive the route
    /// it reports. Nothing samples it unless the host starts its workers.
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

    /// Build for a host that runs startup recovery: agent launches hold in
    /// durable admission, and the callback gateway refuses calls, until
    /// [`Orchestrator::mark_startup_recovery_ready`]. Without this the latch is
    /// ready from construction, which is what every host that never recovers
    /// (and every test fixture) wants.
    pub fn startup_recovery_pending(mut self) -> Self {
        self.startup_readiness = startup_readiness::StartupReadiness::pending();
        self
    }

    /// Override how long an artifact must go unwritten before its revision is
    /// delivered to the jobs launched with an earlier version. Tests shorten it
    /// so the real write path delivers within the test.
    pub fn artifact_revision_quiet(mut self, quiet: std::time::Duration) -> Self {
        self.artifact_revision_quiet = quiet;
        self
    }

    /// Run every automatic jj computation (preparation that does not size its
    /// own budget, and each reconcile phase under the store lock) under
    /// [`FIXTURE_COMPUTE_BUDGET`] instead of the production bound. For fixtures
    /// that drive real jj: their subject is what is installed and carried, and
    /// a loaded shared host slows a tiny repository past 10 s. A fixture that
    /// tests a timeout injects it (`ReplayBudget::expire_at`) rather than
    /// relying on the bound, and an orchestrator that never calls this keeps
    /// production's.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fixture_compute_budgets(mut self) -> Self {
        self.automatic_compute_budget = FIXTURE_COMPUTE_BUDGET;
        self
    }

    /// Override when this host began owning runs. See [`Orchestrator::boot_at`].
    ///
    /// Only test fixtures set this: they seed `runs` rows with epoch timestamps,
    /// so a fixture orchestrator passes `0` to state that it owns every run in
    /// its fixture database. The ownership fence's own tests set it explicitly to
    /// place seeded runs on either side of boot.
    pub fn boot_at(mut self, boot_at: i64) -> Self {
        self.boot_at = boot_at;
        self
    }

    /// Point the Library at fixture sources. Production builds always read
    /// [`crate::library::LibraryContext::configured`]; there is no setter
    /// outside test builds.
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

    /// Subscription mechanics (managed account homes, subscription usage,
    /// Codex refresh). Defaults to `Unsubscribed`: a runtime that installs
    /// nothing answers every subscription question with "no support".
    pub fn subscriptions(
        mut self,
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    ) -> Self {
        self.subscriptions = subscriptions;
        self
    }

    /// The facet implementations launches go through. Defaults to the ones
    /// that reach providers, with sessions on this machine; tests install
    /// recorders here.
    pub fn models_runtime(mut self, runtime: models::ModelRuntime) -> Self {
        self.models_runtime = Some(runtime);
        self
    }

    /// The managed CLIs the default runtime's sessions launch. Defaults to
    /// this host's ([`cairn_models::managed::ManagedTools::for_host`]); test
    /// builds use planted installations unless the caller supplies another state.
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

    /// Let this test orchestrator rediscover every enabled provider's models
    /// the way production does: after each credential change and when startup
    /// maintenance asks. Test builds leave it off (see
    /// [`Orchestrator::catalog_rediscovery`]); a test that turns it on must
    /// enable only providers that answer without leaving the machine.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn catalog_rediscovery(mut self, enabled: bool) -> Self {
        self.catalog_rediscovery = enabled;
        self
    }

    /// Measure host memory for admission with `probe` instead of the fixed
    /// [`TEST_HOST_MEMORY`] a test build defaults to, for a test that needs a
    /// tight or unmeasurable host. A warm GC's own probe still takes precedence.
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

    /// Construct the orchestrator. Must not spawn any task that holds a strong
    /// `Orchestrator` clone: such a task keeps every channel the orchestrator owns
    /// (e.g. `browser_command_tx`) open after the caller drops it. Long-lived
    /// workers start through the host-called `start_*` methods instead.
    pub fn build(self) -> Orchestrator {
        // Install the process-wide rustls CryptoProvider at the single startup
        // chokepoint every sync-capable host passes through before it can open a
        // team replica. Turso's sync IO builds its hyper-rustls client the
        // instant the `turso-sync-io` thread spawns (inside
        // turso's `sync::Builder::build()`), so the provider must already be
        // installed by then — doing it lazily per-open races that thread spawn
        // (CAIRN-2196). Idempotent and `Once`-guarded; see
        // `storage::install_crypto_provider`.
        cairn_tls::install_crypto_provider();

        // Load the platform root store on its own thread, so no task ever has
        // to: building a TLS client otherwise asks the OS trust store from
        // whichever runtime worker polls the build (see `cairn_tls`). The runner
        // starts this earlier, before its migrations; this call is a no-op there
        // and the start for every other host.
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
        let fleet = Arc::new(crate::fleet::Fleet::with_residency_route_path(
            self.config_dir.join("build-slot-residency-routes.json"),
        ));
        // One identity for this process in every journal it writes. The
        // runner-event journal attaches first, so its `runner_started` row is
        // the incarnation's first: that row is where this process's connection
        // generations begin, which is what makes them joinable at all.
        let runner_incarnation = format!("runner-{}", cairn_fleet::unix_time_ms());
        // Its writer also pairs any previous incarnation's unclosed database
        // write stall before processing this process's queued transitions.
        fleet.attach_runner_event_journal(self.db.local.clone(), runner_incarnation.clone());
        // The execution queue explains its own bindings durably, keyed by this
        // process. Entries a previous incarnation left open are closed rather
        // than resurrected: the futures waiting on them ended with that process.
        fleet.attach_queue_journal(self.db.local.clone(), runner_incarnation);
        fleet.spawn_placement_counter_log();
        // Machines that could not prepare a project's cells stay excluded for
        // that project across a runner restart, until their evidence changes.
        fleet.attach_preparation_store(self.db.local.clone());
        // Capabilities a project was learned to need keep it off machines
        // without them across a restart.
        fleet.attach_learned_requirements_store(self.db.local.clone());
        // Work granted to a machine before a restart is still running there.
        // Its debts reload before any purpose item is admitted, so nothing
        // dispatches beside one.
        fleet.attach_purpose_debt_journal(self.db.local.clone());
        // Project library definitions resolve only for projects the operator
        // trusted; until this load lands, every project reads as untrusted,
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
        // Supply is read from the credential store, so every write to it is
        // a reason for held work to ask again (see `supply_changed`).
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
            seed_refresh: Arc::default(),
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
            decision_segment_ids: Arc::default(),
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
            // The sidebar caches rebuild on the runner's own runtime, whatever
            // thread or short-lived runtime the write that invalidates them
            // arrives on.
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
        // Births need only this database, so every orchestrator serves the
        // kind from the moment it exists; its recovery sweep is a background
        // worker.
        if let Err(error) = crate::operator_requests::create_thread::register(&orchestrator) {
            tracing::error!(%error, "create_thread consumer registration failed");
        }
        if let Err(error) = crate::operator_requests::create_bucket::register(&orchestrator) {
            tracing::error!(%error, "create_bucket consumer registration failed");
        }
        if let Err(error) = crate::operator_requests::settings_change::register(&orchestrator) {
            tracing::error!(%error, "settings_change consumer registration failed");
        }
        // Register before the rebuilt notice so it can link the request it files.
        if let Err(error) = crate::operator_requests::search_upgrade::register(&orchestrator) {
            tracing::error!(%error, "search_upgrade consumer registration failed");
        }
        // Filing and minting need only this database and the fleet's view.
        if let Err(error) = crate::operator_requests::grant::register(&orchestrator) {
            tracing::error!(%error, "grant consumer registration failed");
        }
        orchestrator
    }
}

/// Three heartbeat intervals: startup silence becomes evidence only after the
/// fleet has had ample opportunity to report into this runner session.
const FLEET_STARTUP_GRACE_SECS: i64 = 90;

/// The period of the process sweep (reaping, unowned-running continuation,
/// warm trim). A recovery that sweep owes is due within one interval of
/// becoming eligible.
pub(crate) const PROCESS_SWEEP_INTERVAL_SECS: u64 = 30;
// A progressing watchdog lease keeps its durable deadline one sweep ahead.
const _: () = assert!(
    PROCESS_SWEEP_INTERVAL_SECS as i64
        <= crate::runs::watchdog_ledger::WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS
);

fn fleet_is_warming(executor_count: usize, boot_at: i64, captured_at_unix_ms: u64) -> bool {
    executor_count == 0
        && captured_at_unix_ms / 1_000
            < boot_at.saturating_add(FLEET_STARTUP_GRACE_SECS).max(0) as u64
}

/// Everything one executor has to say for itself, as reasons.
///
/// Free-standing so the mapping can be tested against a machine's shape
/// directly. The rule it has to hold to is that a healthy machine produces
/// nothing: a reason is a statement that something needs attention, and one that
/// a correctly working platform emits forever is noise that makes the whole
/// vocabulary unreadable.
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
    // The link is fine but its facts have aged out. Named separately so an
    // operator is not sent looking for a dead machine.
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
        // Unknown disk pressure is exactly the volume reading being a gap, and
        // the gap loop below names it with its own reason. Tight is the
        // pressure tier at work above the admission watermark: it prices
        // placement and never degrades substrate health, so it gates nothing.
        DiskHealthStatus::Unknown | DiskHealthStatus::Ok | DiskHealthStatus::Tight => {}
    }
    // Bytes this executor has admitted it cannot reclaim. Independent of the
    // physical verdict above: a volume with room to spare is still degraded when
    // the janitor is permanently stuck, and reporting only the physical half is
    // how two unreclaimable trees read as `Ok` for sixteen days (CAIRN-4217).
    // A peer that does not report reclamation at all says nothing here, because
    // silence is not evidence in either direction.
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
    // Each reading this machine needs and cannot take, named. Only placement
    // inputs qualify: the daemon's own size is unavailable by construction off
    // macOS, and letting that permanent diagnostic gap become a reason would
    // hold every healthy Windows and Linux executor at unknown forever. The
    // classification lives on the protocol type so the panel and the placement
    // seam cannot drift apart about it.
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
    // A partial walk is a measured result that is visibly incomplete, so it
    // carries the bounded evidence rather than only a count.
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

/// A one-shot cancellation handle for an in-flight turn-end (`when:review`) check
/// suite. Cloneable so the runner holds one clone while the in-flight registry
/// holds another; an issue resolution, branch advance, or user request pulling
/// [`Orchestrator::cancel_turn_end_checks`] wakes the runner's `select!`, which
/// drops the suite (killing any running check through its process's kill-on-drop
/// guard). The atomic reason is the source of truth — re-checked around the wait
/// — so the `Notify` wakeup can never be lost.
#[derive(Clone)]
pub struct TurnEndCancel {
    inner: Arc<TurnEndCancelInner>,
}

struct TurnEndCancelInner {
    attempt_id: String,
    reason: AtomicU8,
    notify: tokio::sync::Notify,
    status: Mutex<Option<TurnEndCheckRuntimeStatus>>,
    /// A turn end arrived while this wave held the slot. The wave owes the job
    /// one successor when it releases, if the head has moved past the commit
    /// it sealed. Set only under the in-flight map's lock, so a release (which
    /// removes the entry under the same lock before reading this) never misses
    /// a turn end that was refused the slot.
    owed: std::sync::atomic::AtomicBool,
}

/// What a running review wave publishes once its planning finishes: the plan,
/// which is everything the live `/checks` projection reads, so a poll while the
/// wave runs does no VCS or config work of its own, and the fabric request each
/// lane has been submitted as.
///
/// A base replay that keeps the branch's patch does not withdraw the wave, so
/// the node's head can move past `plan.head` while the wave still runs; the
/// status poll names that head on the lanes the wave answers.
#[derive(Clone)]
pub struct TurnEndCheckRuntimeStatus {
    pub plan: Arc<crate::execution::checks_turn_end::WavePlan>,
    pub request_ids: HashMap<String, String>,
    /// The attempt row this wave answers for.
    pub attempt_id: String,
    /// When the wave published its plan.
    pub planned_at_unix_ms: u64,
    /// The wave's own status board, once it has decided which lanes to submit:
    /// which members each placement group is running, which have finished,
    /// and which wait behind their own group's runner. Members run in order
    /// within a group; independent groups can run concurrently, with their own
    /// machine and dispatch phase.
    pub board: Option<crate::execution::checks::CheckStatusBoard>,
    /// When the wave was submitted to the fleet; `None` while it still plans
    /// or defers to the node's own work.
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

    /// Signal cancellation. Idempotent.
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
            // `notify_one` stores a permit when no waiter is parked, so a cancel
            // that races just ahead of the runner's `cancelled().await` is not lost.
            self.inner.notify.notify_one();
        }
    }

    /// Whether cancellation has been signalled.
    fn is_cancelled(&self) -> bool {
        self.inner.reason.load(Ordering::SeqCst) != NOT_CANCELLED
    }

    /// Why the wave was cancelled, if it was.
    pub(crate) fn cancel_reason(&self) -> Option<TurnEndCancelReason> {
        TurnEndCancelReason::from_discriminant(self.inner.reason.load(Ordering::SeqCst))
    }

    fn owe_successor(&self) {
        self.inner.owed.store(true, Ordering::SeqCst);
    }

    fn owes_successor(&self) -> bool {
        self.inner.owed.load(Ordering::SeqCst)
    }

    /// Whether two handles belong to the same wave. A slot entry is released
    /// only by the guard of the wave that holds it.
    fn same_wave(&self, other: &TurnEndCancel) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Resolve as soon as cancellation is signalled — immediately when already
    /// cancelled, otherwise when [`Self::cancel`] next fires.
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

    /// Publish the board the wave narrates its members on. A no-op before the
    /// plan is published.
    pub(crate) fn set_wave_board(&self, board: crate::execution::checks::CheckStatusBoard) {
        if let Ok(mut status) = self.inner.status.lock() {
            if let Some(status) = status.as_mut() {
                status.board = Some(board);
            }
        }
    }

    /// Record that the wave was submitted to the fleet, now.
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

/// The single-flight slot was already held when a wave asked for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnEndSlotHeld;

/// What a released wave owes its job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TurnEndSuccessor {
    /// Nothing: the wave answered the head the job ended on, or it was
    /// cancelled for a reason no successor should undo.
    None,
    /// Arm one now: the wave was cancelled because its tree went stale, or a
    /// turn end arrived before it had sealed a commit to compare against.
    Arm,
    /// A turn end arrived while the wave ran on `sealed`. Arm one only if the
    /// job's head has since moved past it.
    IfHeadMoved { sealed: String },
}

/// Ownership of one job's turn-end (`when:review`) single-flight slot.
///
/// The slot is an in-memory map entry, so it is held for exactly as long as
/// this guard lives. [`Self::finish`] records the attempt's terminal state and
/// releases. Dropping the guard without finishing (an early return, a panic
/// unwinding the wave, a future that never ran because no runtime could be
/// built) records the attempt `failed`, unless something else already
/// terminalized it, and releases. A terminal write that keeps failing is logged
/// and the slot is released anyway: a slot held with nothing behind it makes
/// every later turn end for the job `superseded` until the host restarts, while
/// a released slot behind a non-terminal row is safe, because the next claim
/// moves the job's attempt pointer unconditionally.
///
/// The invariant this gives the rest of the system: within one runner
/// incarnation, a non-terminal `turn_end_check_attempts` row always has a live
/// guard, and so a live wave, behind it. Rows left non-terminal by a previous
/// incarnation are the only exception, and startup reconciliation owns them.
///
/// Releasing also settles what the wave owes: one successor when it was
/// cancelled for staleness, or when a turn end it refused arrived on a head
/// the wave did not check (see [`TurnEndSuccessor`]).
pub struct TurnEndSlot {
    orch: Orchestrator,
    job_id: String,
    attempt_id: String,
    cancel: TurnEndCancel,
    settled: bool,
}

/// The reason a guard records when its wave ended without recording one.
pub(crate) const TURN_END_ABANDONED_REASON: &str =
    "turn-end wave ended without recording an outcome";

/// How many times [`TurnEndSlot::finish`] tries the terminal write before it
/// releases the slot regardless.
const TURN_END_TERMINAL_WRITE_ATTEMPTS: u32 = 3;

impl TurnEndSlot {
    pub(crate) fn cancel(&self) -> &TurnEndCancel {
        &self.cancel
    }

    pub(crate) fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    /// Whether the wave this slot belongs to has been told to stop.
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Record the wave's terminal state, release the slot, arm whatever
    /// successor the wave owes, and announce the settlement to review readiness
    /// and to anyone waiting on the node's checks.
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

    /// Remove this wave's own slot entry and decide what it owes.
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
        // An immediate successor is armed here, synchronously, so it holds the
        // slot before anything else can observe it free. Not while unwinding:
        // arming does database work, and a second panic there would abort.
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

/// The desktop UI attached over the runner's `/ws` channel, tracked so
/// `process_info` (and thus `cairn://dev/pid`) can report the *window* pid.
///
/// Each `/ws` connection that carries a `ui_pid` takes a monotonic generation
/// token when it registers. A connection detaches only when it still holds the
/// current generation, so a same-pid reconnect or in-process reload — where the
/// desktop process id is unchanged — is not clobbered by the old socket's late
/// disconnect cleanup running after the new socket has already re-registered.
#[derive(Debug, Default)]
struct AttachedUi {
    /// Next generation token to hand out; increments on every registration.
    next_generation: u64,
    /// The current registration as `(generation, pid)`, or `None` when no
    /// desktop is attached.
    current: Option<(u64, u32)>,
}

/// Central runtime state for agent orchestration.
///
/// Created once at startup by each host (Tauri app, cairn-server).
/// Passed to all orchestration functions as `&Orchestrator`.
#[derive(Clone)]
pub struct Orchestrator {
    /// Database connection state.
    pub db: Arc<DbState>,
    pub remote_archive: Option<Arc<cairn_core_base::archival::remote::RemoteArchive>>,
    /// Service abstractions (event emitter, process spawner, clock, filesystem)
    pub services: Arc<Services>,
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) replacement_lifecycle_hook:
        Option<Arc<crate::messages::replacement_lifecycle_tests::LifecycleHook>>,
    /// The resource surface, which sits above the engine; see
    /// [`crate::resource_support::port`].
    surfaces: crate::surface_ports::SurfacePorts,
    /// Active Claude CLI process tracking
    pub process_state: Arc<AgentProcessState>,
    /// MCP authentication (shared secret for TOTP passcodes)
    pub mcp_auth: Arc<McpAuthState>,
    /// Per-run bearers for the streamable-HTTP MCP endpoint. Process-local, so
    /// a restart drops them all (see `callback::run_bearer`).
    pub run_bearers: Arc<crate::callback::run_bearer::RunBearerBook>,
    /// Project services: the supervisor's registry and its live runs.
    pub project_services: Arc<crate::project_services::ProjectServices>,
    /// Warm process GC (optional — hosts may not enable warm processes)
    pub warm_gc: Option<Arc<crate::agent_process::gc::WarmProcessGC>>,
    /// Active PTY sessions (terminals)
    pub pty_state: Arc<PtyState>,
    pub(crate) bucket_store: Option<Arc<crate::buckets::BucketBlobStore>>,
    pub(crate) execution_output_writers: Arc<cairn_core_base::execution_outputs::WriterBook>,
    pub repl_state: Arc<crate::execution::repl::state::ReplState>,
    /// Runner-owned immutable base tables and SHA-keyed corrections for
    /// store-native branch tree projections.
    project_overlays: Arc<cairn_core_base::git::overlay::ProjectOverlayRegistry>,

    /// Per-run debounce for the deferred durable-wait park, so a turn suspending
    /// several of its calls at once is interrupted once, after the last of them
    /// has had its handoff grace. Shared across clones behind the `Arc`.
    pub(crate) park_slots: Arc<crate::orchestrator::lifecycle::ParkSlots>,
    pub quiesce: Arc<crate::teardown::QuiesceGate>,
    /// The per-job lanes that run turn-end tails off the provider readers.
    pub(crate) turn_end_tails: Arc<crate::orchestrator::lifecycle::TurnEndTails>,
    pub(crate) permission_waiters: Arc<crate::authorization::permission::PermissionWaiters>,
    /// The `run` calls still waiting on their batches that an escalated
    /// message may answer early. Shared across clones behind the `Arc`.
    pub(crate) steerable_calls: Arc<crate::runs::batches::open_calls::SteerableCalls>,
    /// Physical response transports retained until the provider acknowledges their result.
    pub(crate) resolution_responses:
        Arc<Mutex<HashMap<String, Option<crate::transitions::Resolution>>>>,
    /// The approval service's signing keys, kept across the clients each merge
    /// builds. See [`crate::approvals_client::ApprovalKeys`].
    pub approval_keys: Arc<crate::approvals_client::ApprovalKeys>,
    /// Rendered page reads in flight: the concurrency bound and the readers
    /// holding a render.
    pub(crate) page_renders: Arc<crate::pages::RenderSlots>,
    /// The runner's scratch root: one maintenance pass at a time, and what the
    /// last one found and removed.
    pub host_scratch: Arc<crate::scratch::residences::ResidenceState>,
    /// The preview seed refresh: whether this runner owes the seed (only the
    /// installed production runner does), and what it last found.
    pub seed_refresh: Arc<crate::previews::refresh::SeedRefreshState>,
    /// This install's relay coordination: the operation lock and the signals
    /// its sync loop and doorbell wait on.
    pub relay: Arc<crate::ingress::channel::RelaySignals>,
    /// The last admission decision each private ordinary-session lane made:
    /// the budget it measured and why its queue head waits, if it does.
    pub(crate) private_lanes: Arc<crate::execution::jobs::PrivateLaneLedger>,
    /// The one renewer of every local admission lease this host holds. See
    /// `execution::jobs::admission_renewal`.
    pub(crate) admission_renewal: Arc<crate::execution::jobs::AdmissionRenewal>,
    /// This runner host's fresh-pipe evidence (cairn/6023), the floor every
    /// process-adding launch here admits against. See `pipe_floor`.
    pub(crate) pipe_health: cairn_common::pipe_health::PipeHealthMonitor,
    /// What the floor's release passes and the idle pipe budget share: the
    /// pass lock and release window, and the budget's last tick.
    pub(crate) pipe_floor: Arc<pipe_floor::PipeFloorShared>,
    pub(crate) provider_admission_cache: Arc<crate::runtime_admission::ProviderAdmissionCache>,
    /// Live resident memory of every runner-hosted agent process tree,
    /// published by the shared process-tree sampler and read only from cache.
    pub agent_memory: Arc<crate::agent_process::live_memory::AgentMemorySampler>,
    /// Whether startup recovery has finished: the one authority both the
    /// callback gateway's 503 hold and the admission promoters read. See
    /// [`startup_readiness`].
    pub startup_readiness: startup_readiness::StartupReadiness,
    /// Whether this machine has a usable network route: the one authority
    /// admission holds network-dependent launches on. See
    /// [`cairn_core_base::services::host_network`].
    pub host_network: Arc<cairn_core_base::services::host_network::HostNetwork>,
    runner_storage: Arc<runner_storage::RunnerStorage>,
    /// How far each start through ordinary admission got: its handshake, and
    /// whether its input reached the provider. See
    /// [`crate::backends::start_attempt`].
    pub(crate) start_attempts: Arc<crate::backends::start_attempt::StartAttempts>,
    /// Whether this process's boot restart-resume pass has finished, however
    /// it finished. It never reopens, and a host that runs no pass never sets
    /// it. Sweeps that would misread work the boot pass continues (an answer
    /// recorded before the restart, a stranded marker) wait for it.
    restart_resume_boot_pass_over: Arc<std::sync::atomic::AtomicBool>,

    // === Broadcast channels for cross-component communication ===
    /// Permission response broadcast: (request_id, response_json)
    /// Hosts send on this channel when a user responds to a permission prompt.
    pub(crate) permission_responses: broadcast::Sender<(String, String)>,
    /// Run completion broadcast: run_id
    /// Emitted when a run finishes (used by sub-agent handlers to unblock).
    pub run_completions: broadcast::Sender<String>,
    /// Prompt response broadcast: (prompt_id, the recorded answers and their
    /// rendering). Sent when a user answers an ask_user prompt; an inline
    /// waiter returns both to the asking call.
    pub prompt_responses:
        broadcast::Sender<(String, crate::resource_support::values::AnsweredPrompt)>,

    /// Inline-browser bridge response broadcast: (request_id, payload_json).
    /// The app-side `browser_bridge_message` command sends on this channel when
    /// a webview's content script posts back an extract/interaction result; the
    /// synchronous read/write awaiter filters by `request_id`. Lives in the
    /// orchestrator default; hosts without a webview never publish on it.
    pub browser_bridge_responses: broadcast::Sender<(String, String)>,

    /// Inline-browser navigation lifecycle broadcast. The app's `on_navigation`
    /// and `on_page_load` handlers publish a [`BrowserNavEvent`](cairn_core_base::browsers::BrowserNavEvent)
    /// on nav start / load finish; the interaction path subscribes BEFORE a
    /// click (or submit-typing) to confirm whether it navigated, and the
    /// `waitForNavigation`/`waitForLoad` actions await the next event. Hosts
    /// without a webview never publish on it.
    pub browser_nav_events: broadcast::Sender<cairn_core_base::browsers::BrowserNavEvent>,

    /// Runtime-only, bounded archive of sanitized browser network captures. It
    /// survives page navigation and is cleared when the browser closes or the
    /// runner restarts; payloads are never written to the database.
    pub browser_network: Arc<cairn_core_base::browser_network::BrowserNetworkArchive>,

    /// The durable fact log's lane signals and trigger index. Producers mint
    /// rows and poke it; the fact log worker consumes them.
    pub fact_log: crate::routes::FactLogHandle,

    /// Trigger event channel for event-driven recipe dispatch.
    /// Emission sites send lean `TriggerEvent` values; each host subscribes
    /// and dispatches through `process_trigger_event`.
    pub trigger_events: broadcast::Sender<TriggerEvent>,

    /// Attention-changed broadcast: payload = typed [`AttentionEvent`].
    ///
    /// Each emission corresponds to a discrete actionable fact (a question is
    /// stored, a permission requested, an artifact written, the agent's turn
    /// terminalized with work remaining, a PR state changed, an issue
    /// resolved). The event carries enough content for the `watch` long-poll
    /// handler to build a response without a follow-up `read`. Emit through
    /// [`Orchestrator::emit_attention_event`] so the dedupe cache collapses
    /// repeated-fact bursts (e.g. an artifact patched five times in a 500ms
    /// window emits once with the freshest content).
    pub attention_changed: broadcast::Sender<AttentionEvent>,

    /// Fence crossings and tools an `allow` + `scope: session` answer let one
    /// agent session reuse, and the call a `once` answer is re-dispatching.
    /// Each grant answers its own session or call only; see
    /// [`crate::authorization::containment_grants`].
    pub containment_grants: Arc<crate::authorization::containment_grants::ContainmentGrants>,

    /// Multi-account identity store. None = anonymous/legacy mode.
    /// Populated from local identity store (desktop) or JWT claims (server).
    credential_store: CredentialStoreHandle,
    account_edits: Arc<std::sync::Mutex<()>>,
    pub(crate) pending_account_sign_ins:
        crate::operator_requests::settings_change::PendingAccountsSignIns,
    /// Keeps live Claude processes on their account's current credential,
    /// reading `credential_store`. See `claude_credentials.rs`.
    claude_feeds: cairn_models::claude::feeds::ClaudeCredentialFeeds,

    /// Subscription mechanics, installed by the host. See
    /// [`cairn_models::subscription`].
    subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    /// The facet implementations every launch goes through. See
    /// [`models::ModelRuntime`].
    models_runtime: models::ModelRuntime,
    agy_profiles: Arc<agy_profiles::AgyProfiles>,
    /// Which logprobs offers were seen to answer decisions, and which could
    /// not. See [`decide::DecisionObservations`].
    decision_observations: Arc<decide::DecisionObservations>,
    /// The System One segments decisions have built, by content, so a
    /// context reused across decisions is sent once.
    decision_segment_ids: Arc<cairn_models::decide::segments::SegmentIds>,
    decision_staged_adapters: Arc<decide_adapters::StagedAdapters>,
    /// The recipe chooser an unnamed execution create asks. Empty: none is
    /// installed until judgment has measured one on the resolution records
    /// (tenets 1222, 1243), so `defaultRecipe` answers.
    recipe_chooser: Arc<std::sync::OnceLock<crate::execution::recipe_resolution::InstalledChooser>>,
    /// A token forecaster installed in place of the production one. Empty in
    /// production, where [`Self::token_forecaster`] builds decide's.
    token_forecaster:
        Arc<std::sync::OnceLock<Arc<dyn crate::judgment::token_forecast::TokenForecaster>>>,

    // === Host-specific paths (set by Tauri or cairn-server) ===
    /// Path to the cairn-cmd binary
    pub(crate) mcp_binary_path: String,
    /// Path to the jj binary (bundled sidecar; falls back to PATH `jj`).
    pub jj_binary_path: String,
    /// Directory for writing MCP config files
    pub config_dir: PathBuf,
    /// The bound of every automatic jj computation: a preparation whose request
    /// sizes no budget of its own (a commit, check, run or landing), and each
    /// reconcile phase under the store lock (a default-branch advance's import
    /// and bookmark reconcile, an origin fast-forward, the startup catch-up).
    /// Always `BACKGROUND_RECONCILE_BUDGET` outside tests.
    pub(crate) automatic_compute_budget: std::time::Duration,
    /// Job ids with an in-flight turn-end (`when:idle`/`when:review`) check run,
    /// each mapped to its cancellation handle. Single-flight guard so a rapid
    /// re-idle does not stack suites; the signal the PR-node / `/checks` render
    /// reads to show a "running" state; and the lever an issue resolution, branch
    /// advance, or user request pulls to quit a minutes-long suite mid-flight
    /// ([`Orchestrator::cancel_turn_end_checks`]).
    /// Runtime-only; never persisted.
    build_service_runtime: Arc<
        Mutex<HashMap<String, crate::orchestrator::build_services::BuildServiceRuntimeDiagnostic>>,
    >,
    turn_end_checks_in_flight: Arc<Mutex<HashMap<String, TurnEndCancel>>>,
    /// How long each job's review gate has deferred to its node, across the
    /// waves that deferred. Runtime-only.
    pub(crate) review_deferrals: Arc<crate::execution::checks_turn_end::ReviewDeferrals>,
    /// Fault notices outlive a wave's slot, including late detached completion.
    /// Runtime-only: an unfinished observation is rerun after process exit.
    review_durability_errors:
        Arc<Mutex<HashMap<String, Vec<crate::execution::checks_turn_end::ReviewDurabilityError>>>>,
    /// The newest wave allowed to replace each job's shared member log files.
    /// Entries outlive slot release because completion recorders can detach.
    review_log_generations: Arc<Mutex<HashMap<String, ReviewLogGeneration>>>,
    /// Request identities from the newest review wave for each job. Kept after
    /// settlement so the equally short-lived Work history can join a completed
    /// executor row back to its exact check lane without guessing by command.
    recent_turn_end_check_requests: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    /// The main cadence's per-project slot: one pass in flight, at most one
    /// queued successor.
    pub(crate) main_cadence: Arc<Mutex<crate::execution::checks_main::CadenceSlots>>,
    /// Per-artifact quiet-period debouncer for delivering a revised artifact to
    /// the jobs launched with an earlier version. Runtime-only.
    pub(crate) artifact_revisions: Arc<crate::execution::artifact_revisions::RevisionDeliveries>,
    /// Job ids with a synchronous when:write batch in flight. Runtime-only.
    write_checks_in_flight: Arc<Mutex<HashMap<String, usize>>>,
    /// The write-check lanes being verified right now, by input key, so a fix
    /// fold onto a moved head reuses the head's own verdicts. Runtime-only.
    pub(crate) lane_claims: Arc<crate::execution::lane_claims::LaneClaims>,
    /// Each job's write waves in planning order, so a late summary a newer
    /// wave superseded is folded into that wave's own. Runtime-only.
    pub(crate) late_write_checks: Arc<crate::execution::late_write_checks::LateWriteChecks>,
    /// The status boards of the write waves in flight, by job, so `/checks`
    /// reads each write lane from its own request. Runtime-only.
    pub(crate) write_wave_boards: Arc<crate::execution::checks::WriteWaveBoards>,
    /// Exact settled node-check projection, generation-fenced and single-flight.
    pub(crate) node_check_status_cache: Arc<crate::execution::checks_status::NodeCheckStatusCache>,
    /// The one PR projection, keyed by the job that owns the merge request.
    ///
    /// The PR-owner job, not the action run that happens to be asking: several
    /// action runs render the same pull request, and keying by the asker would
    /// give each its own copy of one remote fact and its own `jj` fan-out.
    pr_refresh_cache: Arc<
        crate::orchestrator::generation_cache::GenerationCache<
            Arc<crate::merge_requests::snapshot::PrSnapshot>,
        >,
    >,
    /// Per-job pending-delivery list (the composer's system chips), keyed by job
    /// id and announced per job, on the same terms.
    pub(crate) pending_deliveries_cache: Arc<generation_cache::PendingDeliveriesCache>,
    /// What the channel router's gate sources key their staleness to, advanced
    /// by the same `db-change` decorator on each kind's input tables.
    pub(crate) gate_inputs: Arc<generation_cache::GateInputGenerations>,
    /// The resolved agent, skill and recipe lists per project context; see
    /// [`config_resource::ContextListCache`]. Its project paths are forgotten
    /// by the same `db-change` decorator when a `projects` row changes.
    pub(crate) context_lists: Arc<config_resource::ContextListCache>,
    /// The producers of hold entries in the notification center.
    pub(crate) hold_sources: Arc<crate::notifications::HoldRegistry>,
    /// Closed, runner-owned adapter slots; never populated from agent input.
    pub(crate) operator_requests: Arc<crate::operator_requests::registry::RequestRegistry>,
    /// The capability to name the operator behind an authenticated invoke,
    /// held until the one transport state serving this orchestrator takes it.
    invoke_authority: Arc<std::sync::Mutex<Option<crate::operator_requests::InvokeAuthority>>>,
    /// Runner-owned persistent commit-addressed execution workspaces.
    pub fleet: Arc<crate::fleet::Fleet>,
    residency_ports: Arc<ResidencyPorts>,
    /// Runtime-only object-channel credentials and staged managed-executor uploads.
    pub(crate) object_grant_signer: Arc<object_plane::grant_signer::GrantSigner>,
    pub object_plane: Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    /// Pool of long-lived Codex app-servers for EPHEMERAL CALLS (CAIRN-2549).
    /// Each pooled call is a `thread/start` on a shared process rather than a
    /// process of its own. Deliberately owned HERE and NOT in
    /// `process_state.processes`, so warm-process GC never treats it as an
    /// evictable per-session process. Empty and inert until the first Codex
    /// call.
    pub(crate) codex_pool: Arc<crate::backends::codex::pool::CodexAppServerPool>,
    /// Directory containing bundled preset schemas (None if not available)
    pub schema_dir: Option<PathBuf>,
    /// Port for the MCP callback server
    pub mcp_callback_port: u16,
    /// Unix seconds at which this host process began owning runs.
    ///
    /// The orchestrator is constructed once per host process, so this is that
    /// process's boot time. It is the fence line in `dispatch::dispatch_tool`
    /// (CAIRN-3287): a `runs` row timestamped before it belongs to a predecessor
    /// runner, and an agent still calling tools for such a run is a zombie whose
    /// transcript reader died with the process that spawned it. Runtime-only;
    /// never persisted.
    pub boot_at: i64,
    /// The Library's remote sources and the git policy used to reach them.
    pub library: crate::library::LibraryContext,
    /// The Tokio runtime this orchestrator was built on, if any.
    ///
    /// Work is often triggered from plain OS threads (process reader and exit
    /// watcher callbacks, attention delivery) that carry no runtime context, so
    /// background work the orchestrator schedules must not depend on the
    /// caller's thread. See [`Orchestrator::spawn_blocking_detached`].
    runtime: Option<tokio::runtime::Handle>,
    /// Desktop UI attached over the runner's `/ws` channel. The window-owning
    /// Tauri process registers its own `std::process::id()` on connect and
    /// detaches on disconnect; the `process_info` tool reads the current pid so
    /// `cairn://dev/pid` reports the *window* pid rather than this windowless
    /// runner daemon's. Generation-tracked (see [`AttachedUi`]) so a same-pid
    /// reconnect/reload is not clobbered by the old socket's late close.
    /// Runtime-only; never persisted.
    attached_ui: Arc<Mutex<AttachedUi>>,
    /// Vibe state for embedding-based color assignment (None if centroids unavailable)
    vibe_state: Option<Arc<VibeState>>,
    session_visibility: crate::embeddings::visibility::SessionVisibility,
    embed_join: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    /// Sender into the async event-embed worker. None until the worker is started.
    embed_tx: Arc<std::sync::Mutex<Option<crate::embeddings::worker::EmbedSender>>>,
    /// Bounded ingress for fallback-era summary upgrades. None only before startup wiring.
    era_summary_tx: crate::threads::era_worker::EraSummarySender,
    /// Wakes the tenet evidence worker after a conclusion commits. Pending
    /// event rows are the source of truth; this only shortens the wait.
    tenet_evidence_hint: Arc<tokio::sync::Notify>,
    /// Wakes the scheduler when the credential store changes: an account added
    /// or signed in, a block set or cleared, a usage reading, a credit top-up.
    /// Work held for want of supply asks again then, without waiting for its
    /// reset or its re-check. A permit, so a change while the scheduler is busy
    /// is not lost.
    supply_changed: Arc<tokio::sync::Notify>,
    /// The embedding health gate every consumer shares, so one outage pauses
    /// all of them and is logged once. See `embeddings::embedder`.
    embed_gate: Arc<EmbedGate>,
    /// The selected embedding offer and search query route, kept between calls.
    embed_caches: Arc<embed::EmbedCaches>,
    inference_availability: Arc<std::sync::Mutex<crate::backends::inference::AvailabilitySnapshot>>,
    /// What keeps the stored vectors in the selected model's space: one
    /// reconcile at a time, the switch counter, the resource sweep's count.
    /// See `embeddings::space`.
    embed_space: Arc<SpaceState>,
    /// Search's semantic lane: the resident copy of the span vectors it scans.
    semantic_search: Arc<SemanticSearch>,
    /// Kept searches: the id minter and each run's recent search results.
    search_records: Arc<crate::search::SearchRecords>,

    // === Team connection state (multi-team) ===
    /// Multi-team manager: handles DB-backed team configs, JWT refresh, credential resolution

    // === Account connection (replaces teams for individual users) ===
    /// Account manager: device code auth, single-account JWT lifecycle
    pub account_manager: Arc<AccountManager>,

    /// Account-free installation credentials for bug filing and logged-out embedding.
    pub anon_device_manager: Arc<AnonDeviceManager>,

    // === Unified notification ===
    /// Emits frontend `db-change` events for write operations. Shares `emitter`.
    pub notifier: Notifier,

    // === Cloud API ===
    /// Cloud API endpoint configuration (account, sync, bug reports)
    api_config: ApiConfig,

    /// Typed effect queue for async draining.
    ///
    /// Sync callers (e.g. `finalize_run`) push `WorkflowEffect`s here.
    /// An async drainer task (spawned by each host) receives effects and
    /// calls `execute_effects`. This replaces the ad-hoc `"dag-advance"`
    /// event → listener → async handler chain.
    ///
    /// `None` when the host hasn't set up an effect drainer yet (backward compat).
    pub effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    pub(crate) effect_permits: cairn_workflow::runtime::EffectPermits,
    /// Admission of execution sweeps: one running and one waiting per
    /// execution, every other recompute joining the waiting one.
    pub(crate) execution_sweeps: Arc<cairn_workflow::advancement::ExecutionSweeps>,

    /// Sender into the app-side browser drain task. Core dispatch and execution
    /// teardown push [`BrowserCommand`](cairn_core_base::browsers::BrowserCommand)s here;
    /// the app applies them to its `BrowserRegistry` (which holds the live
    /// `Webview` handles — a Tauri type cairn-core cannot name). `None` on hosts
    /// without a webview layer (headless/server).
    pub browser_command_tx: Option<cairn_core_base::browsers::BrowserCommandTx>,

    /// In-memory per-browser page-loading flag, keyed by browser id. The
    /// app-side nav handlers set it `true` on navigation start / page-load start
    /// and `false` on page-load finish. The browser read path consults it to
    /// distinguish "the page is still loading / not yet interactive" from "the
    /// page loaded but the content-script bridge failed", so a slow first compile
    /// reads as still-loading rather than a misleading hard timeout. Volatile by
    /// nature: in-memory, never persisted, reset cleanly on restart.
    pub browser_loading: Arc<Mutex<HashMap<String, bool>>>,

    /// Host-specific effect executor for `StartAgentJobs` and `ExecuteAction`.
    ///
    /// Wrapped in `Arc<OnceLock<...>>` so it's Clone-compatible (Orchestrator
    /// derives Clone) and settable after construction via `&self`. The executor
    /// may need a reference to the host's wrapper (e.g. `Arc<ServerState>`)
    /// which isn't available until after the Orchestrator is built.
    pub(crate) executor: Arc<OnceLock<Arc<dyn EffectExecutor>>>,

    /// The merge queue's ports onto its siblings and its wake signals
    /// (`merge_queue::ports`), installed after construction like `executor`.
    merge_queue: merge_queue::ports::MergeQueuePorts,

    /// Host-specific gateway to external MCP servers (the `cairn://mcp/...`
    /// family). `None` until a host sets it; `read`/`run` MCP dispatch returns a
    /// clear error when unset. Wrapped like `executor` so it's Clone-compatible
    /// and settable after construction via `&self`.
    mcp_gateway: Arc<OnceLock<Arc<dyn McpGateway>>>,

    claude_alias_cache:
        Arc<generation_cache::GenerationCache<Vec<cairn_models::interface::AliasResolution>>>,

    /// Cached provider model catalog loaded at startup and refreshed on demand.
    model_catalog: Arc<RwLock<HashMap<String, ProviderModelCatalog>>>,
    /// The workspace settings, until `settings.yaml` changes. See
    /// [`Self::get_settings`].
    settings_memo: Arc<cairn_config::file_memo::FileMemo<(), crate::models::Settings>>,
    /// The pools and ladder each project config file selects within (`None`:
    /// the workspace's), until a file they derive from changes. See
    /// [`Self::effective_models`].
    pub models_memo: Arc<
        cairn_config::file_memo::FileMemo<Option<PathBuf>, cairn_config::allotment::ModelsConfig>,
    >,
    /// Whether [`Self::refresh_model_catalog`] rediscovers anything. Always on
    /// outside test builds. Test builds default it off, because a full refresh
    /// is the one discovery nobody asked for by name: it fires from
    /// `add_account` and the other credential paths on a detached thread,
    /// reaches every enabled provider over the network, and on failure stamps
    /// an error onto each entry, which hides whatever catalog the test seeded.
    /// A scoped single-provider refresh is an explicit request and is not
    /// gated.
    catalog_rediscovery: bool,
    /// Where session and call admission measure host memory when no warm GC
    /// supplies the probe. The OS outside test builds; a fixed host in them
    /// (see [`TEST_HOST_MEMORY`]).
    pub(crate) host_memory: Arc<dyn crate::agent_process::memory::MemoryProbe>,
    /// Latest usage snapshots keyed by backend and requested account.
    pub provider_usage_snapshots: ProviderUsageSnapshots,
    /// Account probes are single-flight so concurrent session starts cannot
    /// duplicate provider traffic or race health writes for one account.
    pub(crate) provider_usage_captures: ProviderUsageCaptures,
    /// The served window-drain fit; see `usage_readings::refit_drain`.
    pub(crate) drain_book: Arc<cairn_models::usage::drain::DrainBook>,
    /// What the credential store held when `subscription_periods` was last
    /// reconciled.
    pub(crate) reconciled_subscriptions: subscription_periods::ReconciledSubscriptions,
    /// Published Nav-equivalent active issue projection. Mutations invalidate it;
    /// the next tray/sidebar read rebuilds it with bounded per-database queries.
    pub sidebar_active_issues:
        Arc<std::sync::RwLock<Option<Vec<crate::models::SidebarActiveIssue>>>>,
    sidebar_active_issues_generation: Arc<std::sync::atomic::AtomicU64>,
    /// Single-flight gate for cold snapshot rebuilds. Readers recheck the cache
    /// after acquiring it so one query pass serves an entire concurrent burst.
    pub sidebar_active_issues_rebuild: Arc<TokioMutex<()>>,
    sidebar_active_issues_rebuild_count: Arc<std::sync::atomic::AtomicU64>,
    /// Dispatched launches admission refused, while they are re-driven; see
    /// `orchestrator::wakes::launch_admission`.
    pub launch_admission_waits: Arc<crate::orchestrator::wakes::LaunchAdmissionWaits>,
    /// The gate sweep loop's liveness and each held execution's last
    /// evaluation; see `execution::gates::pulse`.
    pub sweep_pulse: Arc<crate::execution::gates::pulse::SweepPulse>,
    /// The stop flags of the resource writes now applying items; an operator
    /// Stop raises its run's, and each write stops before its next item.
    pub write_stops: Arc<crate::callback::write_replay::WriteStops>,
    /// Latest normalized context-token snapshots keyed by durable session id.
    context_token_snapshots: Arc<RwLock<HashMap<String, ContextTokenState>>>,

    /// Per-execution locks to serialize read-modify-write operations on snapshots.
    /// Prevents concurrent `persist_task_packet` calls from losing packets.
    execution_locks: Arc<Mutex<HashMap<String, Arc<TokioMutex<()>>>>>,
    merge_queue_branch_gates: Arc<Mutex<MergeQueueBranchGates>>,

    /// Per-job locks serializing the decide-to-resume-and-launch critical
    /// section. Deciding a job is idle, inserting its run, allocating its turn,
    /// spawning the backend process and registering that process are five
    /// separate steps; two wake facts routed concurrently for one job each
    /// passed the idle check before either had created a turn, and each launched
    /// a process against the same session — two independent agent contexts on
    /// one session, racing every side effect of the turn (CAIRN-3283).
    ///
    /// `std::sync::Mutex`, not `TokioMutex`: the launch funnels
    /// (`continue_job_impl_with_intent`, `prepare_job`) are synchronous
    /// functions that already block on `run_db`. Not reentrant — acquire it at
    /// exactly one level.
    job_launch_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,

    /// Serializes transcript answer discovery through persistence for competing
    /// Stop and process-loss causes. Never held while publishing notifications.
    call_settlement_locks: Arc<Mutex<CallSettlementLocks>>,

    /// The fixed turn whose terminal completion is draining calls. Unlike a
    /// process owner, this authority survives transport teardown.
    terminal_completion_claims: Arc<Mutex<HashMap<String, Arc<TerminalCompletionOwner>>>>,

    /// Jobs whose launch has been admitted but whose process has not registered
    /// yet, mapped to the run that launch minted.
    ///
    /// The launch lock alone cannot cover a cold start. `prepare_job` is
    /// synchronous and returns before the transport spawns and registers the
    /// process, so its guard is gone during exactly the interval when the job
    /// has a run and a turn but no serving process — the shape a resume reads as
    /// idle. Holding the lock across that gap is not possible: the spawn happens
    /// after an await, and a `std::sync::MutexGuard` cannot cross one.
    ///
    /// So admission is carried instead of locked. `prepare_job` claims its job
    /// here under the launch lock and hands the claim to the transport, which
    /// holds it until the process is registered or the start has failed; a
    /// resume that acquires the launch lock meanwhile sees the claim and
    /// attaches to its run rather than launching a second process against the
    /// same session (CAIRN-3283).
    ///
    /// Deliberately in memory and RAII-released: a claim cannot outlive the
    /// process holding it, and unwinding drops it, so no crash or panic can
    /// leave a job permanently unable to resume the way a durable marker could.
    job_launch_claims: Arc<Mutex<HashMap<String, String>>>,
    /// Parent jobs whose task-settled resume this process is delivering
    /// (`execution::delegation::runtime::resume::ParentResumesInFlight`).
    pub(crate) parent_resumes_in_flight:
        crate::execution::delegation::runtime::resume::ParentResumesInFlight,

    /// Per-store locks serializing base-advance reconcile and merge-fold
    /// mutations on a shared jj project store, keyed by the store directory.
    /// Concurrent jj rebase/import ops on one store from forked operation logs
    /// mint divergent conflicted copies of the same change-id; this single-writer
    /// discipline closes that window. Keyed by store path (not execution/job) so
    /// reconciles from different executions on the same project store serialize.
    jj_store_locks: Arc<Mutex<HashMap<String, Arc<store_lock::PriorityLock>>>>,
    /// Continuous backup: the one pass permit and this process's restores
    /// (`crate::backup`).
    pub(crate) backups: Arc<crate::backup::BackupService>,
    jj_store_lock_metrics: Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
    /// Signalled each time an acquisition joins any store's waiter queue, so
    /// an observer can wait for a waiter to appear instead of polling.
    jj_store_lock_queued: Arc<tokio::sync::Notify>,
    /// Bookmarks reserved across network I/O (`store_lock::BranchReservations`):
    /// taken before the store lock, held by every writer that moves them.
    branch_reservations: Arc<BranchReservations>,

    /// The check-request preparations in flight, one per project, branch and
    /// named owner, which overlapping captures share
    /// (`base_advance::preparation::prepare_for_check_request`).
    pub(crate) check_request_preparations:
        Arc<crate::orchestrator::base_advance::preparation::SharedPreparations>,

    /// What this process knows about origin's copy of each project's base
    /// branches (the default branch and every tracked integration branch), the
    /// single-flight sync toward each, and the per-repository fetch locks.
    /// See `orchestrator::base_branch_sync`.
    pub(crate) base_branch_sync: Arc<crate::orchestrator::base_branch_sync::BaseBranchSyncRegistry>,
    /// What this process knows about each fork's upstream. See
    /// `orchestrator::upstream_sync`.
    pub(crate) upstream_sync: Arc<crate::orchestrator::upstream_sync::UpstreamSyncRegistry>,

    /// Launcher handles for supervised Managed Build Service daemons, keyed by
    /// service name. The default sccache daemon runs in the FOREGROUND as Cairn's
    /// child (`SCCACHE_NO_DAEMON`), so its handle controls the server directly:
    /// held so the supervisor can kill-then-relaunch a wedged daemon and so the
    /// server is stopped on shutdown. See `orchestrator::build_services`.
    build_service_children: Arc<Mutex<HashMap<String, Box<dyn ChildProcess>>>>,

    /// Serializes build-service reconciliation within this process. A settings
    /// restart, the periodic supervisor tick, and a startup launch can all
    /// arrive at once; without this they race on one port and produce competing
    /// daemons instead of a recovery. See `orchestrator::build_services`.
    build_service_reconcile: Arc<Mutex<()>>,

    /// What the supervisor last observed about this machine's compile-cache
    /// service: which service it is, whether settings enable it, and whether
    /// its launch program resolves.
    ///
    /// Held here because establishing it is not free — it parses the settings
    /// file and resolves the launch program against PATH, which shells out —
    /// while the substrate-health snapshot that reports it is read on every
    /// fleet change. Reconciliation already visits all three facts on every
    /// pass, so it publishes them here and readers only ever consume them.
    /// `None` until this process has reconciled once.
    /// See `orchestrator::build_services`.
    compile_cache_service:
        Arc<RwLock<Option<crate::orchestrator::build_services::ObservedCompileCacheService>>>,

    /// Projects whose code map is being recomputed right now. A code map is a
    /// whole-tree walk, so a second request while one is in flight is dropped
    /// rather than queued: the running pass re-reads the base after each round
    /// and already covers whatever advanced.
    pub(crate) codemap_refresh_in_flight: Arc<Mutex<HashSet<String>>>,

    /// Session identities whose crashed native resume was already handed to the
    /// digest-reseed fallback.
    ///
    /// One attempt per session: the fallback rotates to a fresh session, which
    /// passes no `--resume` flag and therefore can never report itself
    /// unresolvable. A second attempt on the same id is either a duplicate
    /// finalize or a failure that retrying will not fix.
    pub(crate) session_reseed_fallback_attempted: Arc<Mutex<HashSet<String>>>,

    /// Durable suspensions with a live resolver task in this host, by wait id.
    /// Held through `durable_suspend::claim_resolver`'s guard, so the periodic
    /// sweep never re-drives a row its own resolver is still working.
    pub(crate) suspension_resolvers: Arc<Mutex<HashSet<String>>>,
    /// Level-triggered waits whose trigger task is alive in this host, by wait
    /// id. Held through `durable_suspend::claim_trigger`'s guard, so the orphan
    /// sweep re-arms only a pending wait nothing is watching.
    pub(crate) wait_triggers: Arc<Mutex<HashSet<String>>>,
    /// What this runner process adopts of results its predecessors' batches
    /// left on their machines (`runs::batches::adopted`).
    pub(crate) adoption: Arc<crate::runs::batches::adopted::AdoptionState>,
}

/// Resolve the `/embed` gateway token: account JWT preferred, anonymous device
/// JWT as fallback. An *expired* account JWT is treated as absent (see
/// `AccountManager::get_jwt`), so it falls through to the anonymous token rather
/// than shadowing it — keeping vibe coloring and the recommender alive when the
/// account token lapses. Single source of truth for the gateway's token
/// precedence so it can be unit-tested without a full Orchestrator.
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

/// In-memory terminal authority, released under launch authority after the turn
/// settles. Unwinding also releases it; a prior guard cannot erase a new claim.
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

/// Ownership of a job's launch across the gap between admission and process
/// registration. Dropping it re-opens the job to resumes, so it is held by
/// whoever is responsible for the spawn. See `Orchestrator::job_launch_claims`.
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

/// The host a test orchestrator admits against unless it injects a probe: 64
/// GiB total and 48 GiB available, so a 6.4 GiB reserve and 41.6 GiB of
/// headroom. Fixed so that no admission outcome in a test depends on how loaded
/// the machine running the suite is.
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
    pub(crate) fn replace_fleet_for_test(&mut self, fleet: Arc<crate::fleet::Fleet>) {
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

    /// Hand out the invoke authority, exactly once for this orchestrator and
    /// all its clones. The transport's state takes it as it is built and
    /// refuses to start without it, so no later caller can obtain one.
    pub fn take_invoke_authority(&self) -> Option<crate::operator_requests::InvokeAuthority> {
        self.invoke_authority
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Reclaim and promote durable ordinary session requests after host restart.
    pub async fn recover_ordinary_admissions_on_startup(&self) {
        crate::execution::jobs::recover_ordinary_admissions_on_startup(self).await;
    }

    /// Wait for this machine's route to be reconciled with the outage a
    /// previous process left recorded, so the launches readiness releases are
    /// held if the machine is still offline. Bounded: the reconciliation is
    /// two local system calls and a database read, and a sampler that never
    /// answers must not hold recovery.
    pub async fn await_host_network_reconciled(&self) {
        if !self
            .host_network
            .wait_reconciled(std::time::Duration::from_secs(10))
            .await
        {
            log::warn!("host network not reconciled before startup readiness");
        }
    }

    /// Open the startup-readiness latch, then drain every admission queue once.
    ///
    /// Launches that arrived during recovery wrote their durable admission row
    /// before their promoter read the latch, so each was either promoted by its
    /// own pass or is still queued for this drain. Team promotion loops and
    /// deferred unqueued starts wake from the latch themselves, and the process
    /// sweep re-promotes private lanes on every tick, so a drain that misses
    /// heals on its own.
    pub fn mark_startup_recovery_ready(&self) {
        if !self.startup_readiness.mark_ready() {
            return;
        }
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

    /// Each private ordinary-session lane's occupancy and the budget its
    /// promoter last decided against. Cached decisions, never a fresh probe.
    pub async fn private_lane_budgets(
        &self,
    ) -> cairn_core_base::storage::DbResult<Vec<cairn_core_base::storage::LaneBudget>> {
        crate::execution::jobs::private_lane_budgets(self).await
    }

    pub fn runtime_admission_api_config(&self) -> ApiConfig {
        self.api_config.clone()
    }

    /// Run blocking `task` in the background regardless of the caller's thread.
    ///
    /// The task lands on the blocking pool of the runtime this orchestrator was
    /// built on, so it has runtime context for anything it spawns in turn (a
    /// launched session's admission heartbeat, for one). An orchestrator built
    /// off any runtime has no pool to offer, and the task gets its own thread.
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
    /// Run async `task` in the background on the runtime this orchestrator was
    /// built on, regardless of the caller's thread, so whatever it spawns in turn
    /// outlives the caller. Off any runtime it gets a thread and a runtime of
    /// its own.
    ///
    /// This is how work that starts on a thread with no runtime of its own (an
    /// agent backend's stdout loop firing a turn-end hook) gets one: never a
    /// runtime built for the occasion, which would drop every task the work
    /// spawned for others the moment the work itself returned.
    #[track_caller]
    pub(crate) fn spawn_detached(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        self.spawn_detached_or(task, || {});
    }

    /// [`Self::spawn_detached`], calling `on_spawn_failure` in place of `task`
    /// when the task cannot be started at all, so a caller holding something the
    /// task would have released (a single-flight slot) can release it.
    #[track_caller]
    pub(crate) fn spawn_detached_or(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
        on_spawn_failure: impl FnOnce() + Send + 'static,
    ) {
        spawn_onto(self.runtime.as_ref(), task, on_spawn_failure);
    }

    /// Queue a persisted fallback era for its one-way generated-summary upgrade.
    /// Returns false when startup has not wired the worker or its bounded queue
    /// is full; persistence remains authoritative and the startup sweep retries it.
    pub fn enqueue_thread_era_summary(&self, job_id: impl Into<String>, seq: i32) -> bool {
        crate::threads::era_worker::enqueue(&self.era_summary_tx, job_id, seq)
    }

    /// Tell the tenet evidence worker a conclusion's event just committed.
    pub fn notify_tenet_evidence(&self) {
        self.tenet_evidence_hint.notify_one();
    }

    pub(crate) fn tenet_evidence_hint(&self) -> Arc<tokio::sync::Notify> {
        self.tenet_evidence_hint.clone()
    }

    /// Resolves once the credential store has changed since the last wait.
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

    /// Whether the fleet's silence is still explained by this runner's own
    /// startup rather than by an absent fleet, given a count of the executors
    /// the caller has already projected.
    ///
    /// This is the only thing `cairn://executors` needs from the substrate
    /// health snapshot, and it takes the count rather than going and finding
    /// one because that resource has already projected the fleet: building the
    /// whole health snapshot to read one boolean off it would repeat a fleet
    /// clone and a per-executor projection, and add the compile-cache and
    /// store-lock projections besides.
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
            // Read from the supervisor's cached state. Snapshot construction
            // stays non-blocking: it must never probe a daemon or run
            // `--show-stats`, or the panel's own responsiveness would depend on
            // the health of the thing it is reporting on.
            compile_cache: self.compile_cache_health(),
            occupancy,
            inventory,
            fleet,
            store_locks,
            // Read separately from `executors` and left out of every verdict
            // computed above. A machine that is merely unreachable says nothing
            // about whether the machines that ARE attached hold an authoritative
            // inventory, and folding it in would have marked the fleet degraded
            // every time this runner's laptop left the network.
            enrolled_remotes,
            publishers,
            drain_initialization_error: self.fleet.drain_initialization_error(),
        }
    }

    /// Whether the fleet holds the request in flight. See
    /// [`crate::fleet::Fleet::is_request_in_flight`] for when a miss is evidence.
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

    /// The runner's immutable Git tree and blob cache.
    pub fn project_overlays(&self) -> &cairn_core_base::git::overlay::ProjectOverlayRegistry {
        &self.project_overlays
    }

    /// The resource surface this orchestrator reaches through its port.
    pub fn resources(&self) -> &Arc<dyn crate::resource_support::port::ResourcePort> {
        &self.surfaces.resources
    }

    pub fn callbacks(&self) -> &dyn crate::callback::port::CallbackPort {
        self.surfaces.callbacks.as_ref()
    }

    /// The pooled Codex app servers, whose thread bindings attribute a pooled
    /// call to its run.
    pub fn codex_pool(&self) -> &Arc<crate::backends::codex::pool::CodexAppServerPool> {
        &self.codex_pool
    }

    /// The `run` calls still waiting on their batches that an escalated message
    /// may answer early.
    pub fn steerable_calls(&self) -> &Arc<crate::runs::batches::open_calls::SteerableCalls> {
        &self.steerable_calls
    }

    /// The generations of the inputs the channel router's gates read, which
    /// it sweeps on when one of them moves.
    pub fn gate_inputs(&self) -> &Arc<generation_cache::GateInputGenerations> {
        &self.gate_inputs
    }

    /// Physical response transports retained until the provider acknowledges
    /// their result, keyed by request.
    pub fn resolution_responses(
        &self,
    ) -> &Arc<Mutex<HashMap<String, Option<crate::transitions::Resolution>>>> {
        &self.resolution_responses
    }

    pub fn pr(&self) -> &dyn crate::merge_requests::port::PrPort {
        self.surfaces.pr.as_ref()
    }

    /// The config directory, so a test can read what a workspace-scope write
    /// stored there.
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

    /// The recipe chooser installed in the resolution seam, if any.
    pub(crate) fn recipe_chooser(
        &self,
    ) -> Option<crate::execution::recipe_resolution::InstalledChooser> {
        self.recipe_chooser.get().cloned()
    }

    /// Install a recipe chooser. Test-only: production installs none until
    /// one has been measured.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn install_recipe_chooser_for_test(
        &self,
        chooser: crate::execution::recipe_resolution::InstalledChooser,
    ) {
        let _ = self.recipe_chooser.set(chooser);
    }

    /// The token forecaster filing asks (cairn/7356): an installed one, else
    /// the production decide-score forecaster. Built per call rather than
    /// held, since the production one holds this orchestrator.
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

    /// Install a token forecaster in place of the production one. Test-only.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn install_token_forecaster_for_test(
        &self,
        forecaster: Arc<dyn crate::judgment::token_forecast::TokenForecaster>,
    ) {
        let _ = self.token_forecaster.set(forecaster);
    }

    /// Register the OS process id of the desktop UI now attached over the
    /// runner's `/ws` channel and return a generation token identifying THIS
    /// registration. The window-owning Tauri process sends its own
    /// `std::process::id()` when it connects; `process_info` returns it so
    /// `cairn://dev/pid` hands an external tool (e.g. Axon accessibility) the
    /// *window* pid rather than this windowless runner daemon's. Pass the
    /// returned token to [`detach_ui_pid`](Self::detach_ui_pid) on disconnect.
    /// Called on WS connect.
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

    /// Detach the desktop UI registration identified by `generation` on WS
    /// disconnect, but only if it is still the current one. A newer connection
    /// (even the same desktop pid, e.g. a reconnect or in-process reload) that
    /// already re-registered bumped the generation, so this stale close is a
    /// no-op and cannot clobber the live registration.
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

    /// `pid=<pid> generation=<g>` or `none`, for the attach/detach log lines.
    fn describe_ui_registration(registration: Option<(u64, u32)>) -> String {
        registration.map_or_else(
            || "none".to_string(),
            |(generation, pid)| format!("pid={pid} generation={generation}"),
        )
    }

    /// The OS process id of the desktop UI attached over `/ws`, or `None` when no
    /// desktop is connected (a headless server, or the window fully quit).
    pub fn attached_ui_pid(&self) -> Option<u32> {
        self.attached_ui
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .map(|(_, pid)| pid)
    }

    /// Record whether a browser's page is currently loading. Called from the
    /// app-side navigation handlers on the canonical nav-start / load-finish
    /// transitions; the browser read path reads it back via
    /// [`is_browser_loading`](Self::is_browser_loading).
    pub fn set_browser_loading(&self, browser_id: &str, loading: bool) {
        if let Ok(mut map) = self.browser_loading.lock() {
            map.insert(browser_id.to_string(), loading);
        }
    }

    /// Whether a browser's page is currently loading (defaults to `false` for an
    /// id never seen — a webview that has never navigated is treated as idle).
    pub fn is_browser_loading(&self, browser_id: &str) -> bool {
        self.browser_loading
            .lock()
            .ok()
            .and_then(|map| map.get(browser_id).copied())
            .unwrap_or(false)
    }

    /// Set the external MCP gateway after construction (mirrors `set_executor`).
    ///
    /// The gateway is wrapped in
    /// [`crate::gateway::untrusted::UntrustedGateway`] on the way in, so everything
    /// an external MCP server returns is sanitized before any Cairn code sees
    /// it. Wrapping here rather than at each host's wiring is what makes that a
    /// property of the system instead of a convention: this is the only way a
    /// gateway is installed, so an unwrapped one is unreachable.
    pub fn set_mcp_gateway(&self, gateway: Arc<dyn McpGateway>) -> Result<(), Arc<dyn McpGateway>> {
        self.mcp_gateway
            .set(crate::gateway::untrusted::UntrustedGateway::wrap(gateway))
    }

    /// The configured MCP gateway, if a host has set one.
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

    /// Get or create a per-execution lock for serializing snapshot mutations.
    pub fn execution_lock(&self, execution_id: &str) -> Arc<TokioMutex<()>> {
        shared_keyed_lock(&self.execution_locks, execution_id.to_string())
    }

    /// Claim a fixed terminal turn while holding its job's launch lock. Callers
    /// retain this through call draining, then release it under that lock.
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

    /// Query under the same launch lock as the prospective turn mutation.
    pub(crate) fn has_terminal_completion_claim(&self, run_id: &str) -> bool {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(run_id)
    }

    /// Snapshot under launch authority before a job-level bulk turn mutation.
    pub(crate) fn terminal_completion_turn_ids(&self) -> Vec<String> {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|owner| owner.turn_id.clone())
            .collect()
    }

    /// Job-level turn writers must exclude a fixed turn being terminalized.
    pub(crate) fn is_turn_terminal_claimed(&self, turn_id: &str) -> bool {
        self.terminal_completion_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .any(|owner| owner.turn_id == turn_id)
    }

    /// Answer discovery and persistence share one per-turn authority, separate
    /// from launch so a write being drained can still reach its boundary.
    pub(crate) fn call_settlement_lock(&self, run_id: &str, turn_id: &str) -> Arc<Mutex<()>> {
        shared_keyed_lock(
            &self.call_settlement_locks,
            (run_id.to_string(), turn_id.to_string()),
        )
    }

    /// Get or create a per-job lock serializing that job's launch critical
    /// section (idle decision -> run insert -> turn allocation -> spawn ->
    /// registry registration). See `job_launch_locks`.
    pub fn job_launch_lock(&self, job_id: &str) -> Arc<Mutex<()>> {
        shared_keyed_lock(&self.job_launch_locks, job_id.to_string())
    }

    /// Claim this job's launch on behalf of `run_id`, for a launch whose process
    /// registers after the launch lock has been released. Call only while
    /// holding the job's launch lock. Releasing the returned claim re-opens the
    /// job to resumes, so hold it until the process is registered or the start
    /// has failed. See `job_launch_claims`.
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

    /// The run of an admitted-but-unregistered launch for this job, if one is
    /// outstanding. See `job_launch_claims`.
    pub fn claimed_launch_run(&self, job_id: &str) -> Option<String> {
        self.job_launch_claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(job_id)
            .cloned()
    }

    /// Jobs currently admitted for launch but not yet registered as processes.
    /// Startup reconciliation snapshots these identities so it cannot cancel the
    /// pending turn of a launch this host accepted while recovery was running.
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

    /// Emit a typed attention event to any in-flight `watch` long-poll, the
    /// durable attention ledger, and the team push.
    ///
    /// Every emit is delivered; nothing here deduplicates. Repeats are absorbed
    /// downstream: the ledger's keyed items are idempotent, and the team push
    /// keeps its own per-issue fingerprint. Fire-and-forget: a send error (no
    /// subscribers) is ignored.
    pub fn emit_attention_event(&self, event: AttentionEvent) {
        let _ = self.emit_attention_event_recorded(event);
    }

    /// [`Self::emit_attention_event`], answering whether a `Resolved` fact's
    /// push was recorded: how many fresh pushes it created, or why none were.
    /// Every other fact answers `Ok(0)`.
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
        // CAIRN-1647: issue-attention facts drive the durable attention ledger
        // (open/bump/resolve + watcher evaluation), which replaces the frozen
        // `[Child update] … Read X.` system-direct and its 1s dedupe cache —
        // keyed-item idempotency makes the cache unnecessary. The legacy router
        // is retained only for `ExternalMessageReply`, which targets external
        // `cairn watch` drivers rather than a parent wake.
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

    /// Wake any in-flight `cairn watch` for an issue whose actionable state
    /// may have just changed. Reads the live projection and emits a typed
    /// `Resolved` (terminal status) or `AgentIdleWithWork` (attention != None,
    /// or attention None with an open PR work product) event. No-ops if none of
    /// those hold: the agent isn't idle in any way the watcher needs to learn
    /// about.
    ///
    /// Use this at *boundary* sites that don't correspond to a single typed
    /// fact (manual merge resolution, execution start, permission answered,
    /// manual issue close, prompt answered, PR just opened). Discrete
    /// actionable facts — question stored, permission requested, artifact
    /// written, webhook PR state — should construct the event inline so the
    /// watch handler can render the specific content. Fact construction is
    /// shared with the turn-end emit via [`attention::idle_fact_for_issue`].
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
            // No actionable state, not terminal, no open PR — nothing for `watch`.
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

    /// Search's semantic lane. Always available; it answers only when span
    /// vectors exist and the query embeds, and search degrades to the text
    /// index whenever it does not.
    pub fn semantic_search(&self) -> &Arc<SemanticSearch> {
        &self.semantic_search
    }

    /// Kept searches: the id a search is minted under, and the results each
    /// run's recent searches returned, which its later reads are matched to.
    pub(crate) fn search_records(&self) -> &Arc<crate::search::SearchRecords> {
        &self.search_records
    }

    /// Start the process-lifetime workers that hold this orchestrator: thread-era
    /// summary upgrades, tenet evidence evaluation, the wake-condition
    /// evaluator, the inference act side, and placement's model pass, and
    /// reclaim the upload staging an earlier process left behind. Hosts
    /// call this once;
    /// `build()` never does, so a dropped test orchestrator releases every
    /// channel it owns.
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
        // A machine that reconnects holding replicas of closed scratches is
        // told to delete them, whether or not any work has asked for one yet.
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
        // Retry an unavailable sealed store and retire expired verifying keys
        // from any mirror that stayed connected across the grace window.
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
        // Workspace config views are derived copies: retire stale ones, and
        // the `preparing-*` directories a crash left, now and daily.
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

        // Validate a saved choice before publishing the committed vector space.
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
            // Load resident turn vectors in the background so queries need not wait.
            orch.semantic_search().spawn_keeper(keeper.clone());
            crate::embeddings::resources::spawn_resource_sweep(
                keeper.clone(),
                consented.clone(),
                Arc::new(orch.clone()),
            );
            // Colours need axes in the selected model's space: the bundled
            // Cohere set, those learned before, or a set learned now.
            if let Some(vibes) = orch.vibe_state.clone() {
                crate::embeddings::vibe_recompute::spawn_vibe_axes_recompute(
                    keeper, vibes, consented,
                );
            }
        });
    }

    /// The keeper of the stored vectors' space, over this orchestrator's
    /// embedder and shared state.
    pub fn space_keeper(&self) -> Arc<SpaceKeeper> {
        Arc::new(SpaceKeeper::with_state(
            self.db.local.clone(),
            self.embedder(),
            self.embed_tx.clone(),
            self.embed_space.clone(),
        ))
    }

    /// Claim the turn-end-check single-flight slot for a job on behalf of the
    /// attempt `attempt_id`. The returned [`TurnEndSlot`] holds the slot until it
    /// is finished or dropped; `Err` means a wave already holds it, and the
    /// caller must NOT spawn another suite.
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

    /// Keep generation comparison and the entire synchronous write under the
    /// same per-job lock. Never call back into slot acquisition from `write`.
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
        // Invalidate detached old recorders before this wave can start planning.
        // Registration and writes share the generation lock, so an old writer
        // already inside it finishes before the new generation is installed.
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

    /// Record that a turn end was refused `job_id`'s slot, so the wave holding
    /// it owes one successor. `false` when no wave holds the slot any more, in
    /// which case the caller should claim it itself.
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

    /// Release `job_id`'s slot if, and only if, `owner` is the wave holding it,
    /// so a late release can never free a successor's slot. Called only by
    /// [`TurnEndSlot`]. Reports whether this call released it.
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

    /// Whether a turn-end check run is currently in flight for a job — the signal
    /// the PR-node / `/checks` render reads to show the "running" state.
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

    /// Capture a wave's identity and cancellation token together, even before
    /// it has published a plan. The handle never addresses a later successor.
    pub(crate) fn turn_end_wave_handle(&self, job_id: &str) -> Option<TurnEndCancel> {
        self.turn_end_checks_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .cloned()
    }

    /// Signal any in-flight turn-end check suite for `job_id` to quit.
    /// Best-effort and idempotent; reports whether a wave was present.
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

    /// Advance the complete correctness generation for a job's settled check
    /// projection. Call only after the corresponding state transition commits.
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
    /// Advance the correctness generation for a job's PR projection.
    ///
    /// Call after the durable transition commits: the PR is seeded, bound, or
    /// opened; its title/body or publication changes; its source head, base, or
    /// rebase state moves; an authoritative GitHub webhook lands; it merges or
    /// closes; or an operator asks for a refresh. Anything outside that set does
    /// not change the projection and must not invalidate it — the notification a
    /// refresh emits is not itself cache coherence.
    pub fn invalidate_pr_refresh(&self, job_id: &str, reason: &'static str) {
        self.pr_refresh_cache.invalidate(job_id, reason);
    }

    /// Add a producer of hold entries to the notification center. A source
    /// registered under a name already present replaces it.
    pub fn register_hold_source(&self, source: Arc<dyn crate::notifications::HoldSource>) {
        self.hold_sources.register(source);
        self.announce_holds_changed();
    }

    /// Holds are in-memory facts, so a change to one is announced directly:
    /// the notification center rereads them on this frame.
    pub(crate) fn announce_holds_changed(&self) {
        let _ = self.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": crate::notifications::HOLDS_TABLE, "action": "update"}),
        );
    }

    /// Spawn a background task that registers an anonymous device JWT for the
    /// `/embed` gateway and keeps it fresh. Registers immediately, then
    /// re-checks every ~12h (well inside the 30-day token TTL). Best-effort:
    /// failures leave embedding neutral until the next attempt. Idempotent at
    /// the API level (reuses the persisted device_id).
    ///
    /// Runs unconditionally, even when an account is connected: the account JWT
    /// takes precedence in `resolve_embed_token`, but keeping the anon token
    /// warm means embedding keeps working immediately on logout. The anon token
    /// is `type: "device_anon"`; verified installation tokens also authorize bug filing.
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

    /// Run one archival sweep pass: archive the leftover `full` events of every
    /// execution whose issue was resolved more than the grace period ago.
    ///
    /// This frees pages to the freelist but does NOT shrink the database file:
    /// file-size reclamation is a separate offline swap (see the
    /// `archival::sweep` module docs and docs/database.md).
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

    /// Run one archive offload pass over the private database: move the git
    /// range packs and segment blobs it still holds inline into its file
    /// archive. Team replicas hold none.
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

    /// The history window now: the configured hot window, narrowed toward a
    /// week as the database's used pages approach `archive.dbBudgetGb`. The
    /// pack pass and the packed-history eviction both follow it.
    pub async fn history_window(&self) -> cairn_db::storage::history_pack::budget::HistoryWindow {
        let settings = crate::config::settings::load_archive_settings(&self.config_dir);
        cairn_db::storage::history_pack::budget::current_window(
            &self.db.local,
            settings.hot_window_secs(),
            u64::try_from(settings.db_budget_bytes()).unwrap_or(0),
        )
        .await
    }

    /// Run one history pack pass over the private database: write a verified
    /// pack for each execution resolved longer ago than the history window.
    /// Deletes nothing.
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

    /// The private database's total budget, in bytes of used pages
    /// (`archive.dbBudgetGb`).
    pub fn db_budget_bytes(&self) -> i64 {
        crate::config::settings::load_archive_settings(&self.config_dir).db_budget_bytes()
    }

    /// Workspace configuration directory holding `settings.yaml`.
    pub(crate) fn config_dir_path(&self) -> &std::path::Path {
        &self.config_dir
    }

    /// Shadow Check-In risk evaluation, localization, and structural coupling
    /// service (`judgment::check_in_risk`, tenet #1547).
    pub fn check_in_risk(&self) -> crate::judgment::check_in_risk::CheckInRiskService {
        crate::judgment::check_in_risk::CheckInRiskService::new(self.clone())
    }

    /// Run one retention evictor pass over the private database: delete what
    /// the `Evict` rules in `cairn_db::storage::retention` name, a page at a
    /// time, folding the logical log when the pass has grown it. Team replicas
    /// are never evicted here, since their deletes would replicate to every
    /// member.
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
        // The pass as a row, so its figures are one query rather than a log
        // search: `runner_events` where `kind = 'retention_pass'`.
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

    /// Verify the whole database and repair recoverable index-entry drift.
    ///
    /// Whole-database `PRAGMA integrity_check` used to run inside every fk_off
    /// table rebuild, where its cost scaled with the database rather than the
    /// migration and where unrelated pre-existing drift could fail an unrelated
    /// migration and panic the runner's boot (CAIRN-3103). Migrations now verify
    /// their own rebuilt tables; whole-database verification belongs here, off
    /// the boot path, where every finding is a report rather than a gate. Gated
    /// by `integrity_sweep_state` to a weekly cadence, so most boots pay nothing,
    /// and postponed while the host is loaded (see `orchestrator::integrity_sweep`)
    /// until `shutdown`.
    pub async fn run_integrity_sweep_when_host_allows(
        &self,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        integrity_sweep::run(&self.db.local, &self.fleet, shutdown).await;
    }

    /// [`Self::run_integrity_sweep_when_host_allows`] on its own task.
    pub fn spawn_integrity_sweep(&self, shutdown: tokio::sync::watch::Receiver<bool>) {
        let db = self.db.local.clone();
        let fleet = self.fleet.clone();
        cairn_common::task::spawn(async move { integrity_sweep::run(&db, &fleet, shutdown).await });
    }

    /// Refresh the preview seed whenever it is owed and the host has CPU headroom for
    /// it, for the life of the process (`previews::refresh`). Nothing runs on
    /// a runner that was not enabled as the installed production service.
    pub fn spawn_preview_seed_refresh(&self, shutdown: tokio::sync::watch::Receiver<bool>) {
        if self.seed_refresh.host().is_none() {
            return;
        }
        let orch = self.clone();
        cairn_common::task::spawn(crate::previews::refresh::run(orch, shutdown));
    }

    /// Retire the attention queue's historical backlog once, in the background.
    ///
    /// Gated by `attention_push_retirement_backfill`, so it runs to completion
    /// once per install and costs nothing on every later boot. Detached for the
    /// same reason archival maintenance is: it walks a table whose size is a
    /// property of how long this install has been running, and boot must not
    /// wait for it.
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

    /// Spawn the scratch maintenance pass on its own task: one pass now, which
    /// reclaims what nodes that ended while the runner was down left behind,
    /// then one every [`crate::scratch::residences::MAINTENANCE_INTERVAL`].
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

    /// Spawn the runner's host toolchain re-probe on its own task, one every
    /// [`cairn_checkenv::HOST_IDENTITY_REFRESH_INTERVAL`], the cadence every
    /// executor's tool-refresh pass re-probes on. The runner holds the identity
    /// its local fingerprint is keyed by and the expectations every reuse
    /// lookup and merge gate compares a stored verdict against, and nothing
    /// else in this process ever re-reads them: a `rustup` or Bun change on
    /// this machine moves what its colocated executor's lanes run under, and
    /// without this the runner would keep expecting the old tools until it
    /// restarted. The first probe waits a full interval, because startup has
    /// just probed.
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

    /// Spawn the archival sweep on its own task: one pass now, then one every
    /// [`cairn_core_base::archival::sweep::SWEEP_INTERVAL`]. Detached because the first
    /// pass on an install with a backlog is a long catch-up that no other
    /// startup work should wait behind.
    pub fn spawn_archival_maintenance(&self) {
        cairn_core_base::execution_outputs::spawn_maintenance(
            self.db.clone(),
            self.config_dir.clone(),
        );
        // The archive offload runs after each sweep, moving bytes still inline in
        // the private database into its file archive. The operator can stop it
        // without a rebuild, and the boot log says which way it went.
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
        // The offload on the sweep's cadence, but first run well after boot:
        // the minutes after a boot are already the busiest the database sees,
        // and a first pass over a backlog moves gigabytes. It and the sweep
        // serialize on the archival permit, so neither waits on the other's
        // schedule.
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
        // The history pack pass on the same cadence, first run after the
        // offload's: it reads resolved executions a page at a time and writes
        // their packs to the archive, deleting nothing. It serializes with the
        // sweep, the offload and teardown on the archival permit, one execution
        // at a time.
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
        // The archive drain, only under an S3 backend with a file archive to
        // empty: hourly while objects remain, then on the sweep's cadence to
        // re-check. It serializes with the other passes on the archival permit.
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
        // Bucket GC, on its own interval and off-switch.
        crate::buckets::gc::spawn(self);
        // The retention evictor beside it, on its own shorter interval: its
        // passes are bounded, so a backlog clears over many short passes rather
        // than one long one. The first pass waits a full interval so it never
        // competes with startup. The operator can stop it without a rebuild,
        // and the boot log says which way it went.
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

    /// Spawn the one-time historical analytics-rollup backfill on a background
    /// task.
    ///
    /// Call once at startup, on a tokio runtime. Live event inserts now maintain
    /// the token/cost and tool-invocation rollups incrementally, so the analytics
    /// page never folds/backfills on open; this fills both rollups in for events
    /// that predate that per-event seam. Gated by `analytics_rollup_backfill_state`
    /// so it runs once, never on every startup, and detached so it never blocks
    /// startup or the UI (best-effort: a failure logs and is retried next start).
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

    /// Move delegated packets still inline in execution snapshots into the
    /// `delegated_packets` table (cairn/5597), resuming wherever the last start
    /// stopped. Gated by `delegated_packet_backfill_state`, so once the walk has
    /// finished every later start pays one read. Nothing waits on it: the
    /// packet store reads inline packets through until they move.
    pub async fn run_delegated_packet_backfill(&self) {
        match cairn_workflow::delegated_packets::run_backfill(&self.db.local).await {
            Ok(report) if report.packets > 0 || !report.completed => {
                log::info!("delegated packet backfill: {report:?}");
            }
            Ok(_) => {}
            Err(e) => log::warn!("delegated packet backfill failed: {e}"),
        }
    }

    /// [`Self::run_delegated_packet_backfill`] on its own task: on an install
    /// with many executions it is a long walk no other startup work should wait
    /// behind.
    pub fn spawn_delegated_packet_backfill(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_delegated_packet_backfill().await });
    }

    /// Fill `merge_requests.changed_files` for pull requests merged before
    /// refresh recorded it. Once the backfill completes, later starts pay one read.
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

    /// Drop plain passes from `check_result_cache` results earlier builds
    /// stored (cairn/7748), resuming wherever the last start stopped. Gated by
    /// `cached_result_slimming_state`, so once the walk has finished every
    /// later start pays one read. Nothing waits on it: an unrewritten row reads
    /// as before.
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

    /// [`Self::run_cached_result_slimming`] on its own task: its first walk
    /// reads the whole column, gigabytes on a long-lived store.
    pub fn spawn_cached_result_slimming(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_cached_result_slimming().await });
    }

    /// Store the skill prompts execution snapshots copied inline once, by
    /// sha256 (cairn/7805), resuming wherever the last start stopped. Gated by
    /// `skill_prompt_sharing_state`, so once the walk has finished every later
    /// start pays one read. Nothing waits on it: an unshared snapshot reads as
    /// before.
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

    /// [`Self::run_skill_prompt_sharing`] on its own task: its first walk
    /// reads every execution snapshot, gigabytes on a long-lived store.
    pub fn spawn_skill_prompt_sharing(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_skill_prompt_sharing().await });
    }

    /// Fold the plain-pass rows `check_test_results` kept from before
    /// cairn/7717 into pass sets (cairn/8866), resuming wherever the last
    /// start stopped. Gated by `check_pass_backlog_state`, so once the walk
    /// has finished every later start pays one read.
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

    /// [`Self::run_check_pass_backlog`] on its own task: its first walk folds
    /// tens of millions of rows on a long-lived store.
    pub fn spawn_check_pass_backlog(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move { orch.run_check_pass_backlog().await });
    }

    /// Spawn the live recipe scheduler: a detached loop that fires
    /// schedule-triggered recipes. Each fire creates a fresh issue and starts the
    /// recipe as that issue's execution, stamped `triggered_by = schedule`, so a
    /// scheduled run gets the normal issue/execution/attention surface.
    ///
    /// The loop uses a bounded sleep (`min(soonest_fire - now, 60s)`): a capped
    /// wake just recomputes next-fire times, so recipe create/edit/delete lands
    /// within a minute without a poke channel back into core. Firing is
    /// restart-safe and double-fire-safe via the executions-table dedupe
    /// (`MAX(started_at) WHERE triggered_by = 'schedule'`) — no marker table.
    ///
    /// Owned by the always-on hosts (runner and non-inert server); the thin
    /// desktop app must never call this. Must run within a tokio runtime.
    pub fn spawn_recipe_scheduler(&self) {
        crate::execution::scheduler::spawn_recipe_scheduler(self.clone());
    }

    /// Spawn the single host-global scheduler for durable waits. It arms due MCP
    /// continuations across every routed database, and periodically re-drives
    /// suspensions stuck mid-resolution with no live resolver.
    pub fn spawn_durable_wait_scheduler(&self) {
        crate::runs::durable_suspend::spawn_scheduler(self.clone());
    }

    /// Re-arm durable inline waits after a host restart. Overdue deadlines and
    /// retained terminal conditions resolve immediately; pending conditions are
    /// watched again from their authoritative database rows.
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

    /// Own the restart-resume obligation for this host's lifetime: one boot
    /// pass, which also launches message replacements the restart left
    /// installed, then one pass every [`PROCESS_SWEEP_INTERVAL_SECS`], which
    /// retries refused resumes within their bound and gives up the rest. See
    /// [`crate::runs::queries::resume_owed_restart_turns`].
    ///
    /// The transport spawns it on execution hosts once startup recovery is
    /// ready, because every resumed agent calls straight back through the MCP
    /// gateway. A pass before readiness records nothing, so the bound starts
    /// only when an attempt can take. With nothing owed a pass is one seek over
    /// the resting jobs and reads no events.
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

    /// Re-dispatch workflow runs that were in flight when the process died
    /// (CAIRN-2498): re-spawn each crashed workflow's `bun <script>` for the
    /// SAME run_id so its journal replays already-completed `agent()` calls
    /// instead of re-running them. Called once at host startup, after the MCP
    /// callback server is bound so the re-spawned scripts can call back. Owned
    /// by the always-on hosts (runner, non-inert server).
    pub async fn redispatch_crashed_workflows(&self) {
        crate::execution::jobs::redispatch_crashed_workflows(self).await;
    }

    /// Heal node-less delegated children (calls/workflows) left in the CAIRN-2559
    /// stuck shape by a host crash under the old code: run terminal, job status
    /// never terminalized, caller durably blocked. Terminalize each from its
    /// turn+artifact and fire the resume gate. `redispatch_crashed_workflows`
    /// only re-spawns workflows whose latest run is NON-terminal, so it never
    /// revisits this shape; run this once at startup right after it. Idempotent.
    /// Owned by the always-on hosts (runner, non-inert server).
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

    /// Finish the turn-end tails the previous host process owed and never ran
    /// (`lifecycle::turn_end_tail`). Runs after crashed runs have settled and
    /// parked parents are healed, before the cut-turn resume.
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

    /// Deliver artifact revisions whose quiet-period timer was lost with the
    /// previous host process, so a job launched with an older version still
    /// hears about the newer one. Runs after crashed runs have settled, since a
    /// delivery may wake an idle consumer. Idempotent.
    pub async fn deliver_pending_artifact_revisions_on_startup(&self) {
        crate::execution::artifact_revisions::deliver_pending_revisions(self).await;
    }

    /// Fail-fast ephemeral calls left in-flight by a host crash (CAIRN-2548) so a
    /// queued Claude call can never strand `starting` forever once the admission
    /// ceiling makes queuing reachable. Must run at startup BEFORE
    /// [`Self::redispatch_crashed_workflows`], so it only touches stale pre-crash
    /// runs and never a call the workflow replay just re-issued. Owned by the
    /// always-on hosts (runner, non-inert server), which pass the real process
    /// table as `orphans`.
    pub async fn fail_orphaned_calls_on_startup(
        &self,
        orphans: std::sync::Arc<dyn crate::agent_process::orphan::ProcessTable>,
    ) {
        crate::execution::jobs::fail_orphaned_calls_on_startup(self, orphans).await;
    }

    /// Warn about open sessions whose provider launch never confirmed. Reads
    /// only; runs after the stale-run sweep has settled predecessor runs.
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

    /// Terminalize turn-end check attempts whose ephemeral runtime ownership was
    /// lost with the previous host process.
    pub async fn reconcile_turn_end_check_attempts_on_startup(&self) {
        crate::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(self).await;
    }

    /// Arm the main cadence for every project at boot and start its heartbeat.
    /// Both boot schedules call this outside any maintenance gate; see
    /// `checks_main::arm_at_boot` for why.
    pub fn spawn_main_cadence_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::execution::checks_main::arm_at_boot(&orch).await;
        });
        // Every open check request is re-driven or re-adopted beside it.
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::execution::checks::requests::rearm_at_boot(&orch).await;
        });
    }

    /// Whether the main cadence's two-hour independent backstop is scheduling:
    /// its deadline is stored and its loop is live on a runner that is not
    /// stopping. The merge queue's `MergeQueuePromotion::backstop_wired`
    /// capability reads this, because the queue may promote and defer only
    /// while a whole-suite pass armed on main itself still comes at least every
    /// two hours (`checks_main::backstop`).
    pub fn main_cadence_backstop_wired(&self) -> bool {
        crate::execution::checks_main::backstop::wired(self)
    }

    /// Settle the publications a restart interrupted, drive any still queued,
    /// and start the publication heartbeat. Both boot schedules call this
    /// outside any maintenance gate: the heartbeat is its only backstop.
    pub fn spawn_publications_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::publications::boot(&orch).await;
        });
    }

    /// Start thread-owned services and every schedule at boot. Both boot
    /// schedules call this outside any maintenance gate: a thread's services
    /// come from its own store, so they have no reason to wait for the
    /// default-advance catch-up that project services follow.
    pub fn spawn_services_boot(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            cairn_fleet::project_services::sources::start_at_boot(&orch).await;
        });
    }

    /// Reconcile in-flight default-branch workspaces once at startup for remote
    /// advances that landed while the app was closed, then start the polling
    /// floor. Live advances reach the store through `base_branch_sync`: the
    /// GitHub `push` webhook, Cairn's own merge path, and the polling floor
    /// started here, which bounds the lag when the relay is absent.
    ///
    /// The durable reconcile retry sweep is not started here: each host's
    /// startup schedule starts it once on its own, so it never waits on this
    /// catch-up.
    ///
    /// Must be called from within a tokio runtime context.
    pub fn spawn_default_advance_reconcile(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            crate::projects::crud::reconcile_project_repositories(&orch.db.local).await;
            // One-time at startup, before the catch-up: re-detect and persist each
            // local project's real default branch, correcting any row left on the
            // unverified 'main' schema default. The catch-up and merges resolve
            // onto the stored default, so this repair must land first. Best-effort
            // and logged per project.
            crate::projects::crud::reconcile_default_branches(&orch).await;

            crate::orchestrator::base_advance::reconcile_startup_remote_default_advances(&orch)
                .await;
            // After the catch-up, so each project's files index at the head
            // the runner just brought current.
            crate::search::sources::start(&orch).await;
            crate::execution::checks_main::origin_observed(&orch).await;
            // After the catch-up, so project `launch` services start from the
            // base tip the runner has just brought current. Thread-owned
            // services started at boot (`spawn_services_boot`).
            cairn_fleet::project_services::sources::start_project_launch_services(&orch).await;
            crate::orchestrator::base_branch_sync::spawn_base_branch_poll(&orch);
            // After the catch-up, so the store holds the commit this build came
            // from and the ancestry read can answer. Last, and paced, because
            // each delivery can launch a thread's turn.
            crate::orchestrator::wakes::evaluate_pending_rebuild_wakes(&orch).await;
            crate::orchestrator::wakes::measures::validate_pending_measures_at_boot(&orch).await;
            crate::orchestrator::wakes::metrics::validate_pending_metrics_at_boot(&orch).await;
            crate::issues::criteria::start_awaiting_boot_at_boot(&orch).await;
        });
    }

    /// Settle the base-scoped reconcile queue a previous process left behind,
    /// and retry conflict-marker projections still pending.
    ///
    /// Base advance is lazy, so nothing here replays a branch, sends a note or
    /// wakes anyone (`base_advance::retirement`). The first pass captures, by
    /// id, the intents a previous process left queued; only those are retired,
    /// which is exact under the supported single-orchestrator stop, upgrade,
    /// start. Each pass runs as its own task so a panic costs one cycle, not
    /// the loop.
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
                // Once the previous process's queue is fully retired (a pass
                // that completed without error and left nothing to retire),
                // serve the explicit replay requests it accepted, by exact
                // branch. Until then, each cycle tries again.
                // `retired` is set only by a pass that ran to completion.
                if !recovered && retired.load(std::sync::atomic::Ordering::SeqCst) {
                    recovered = true;
                    let recovery = orch.clone();
                    cairn_common::task::spawn(async move {
                        // Regenerations the previous process left holding
                        // branches, before the replays those holds deferred.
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

    /// Send a job to the embed worker. Non-blocking; a no-op if the worker
    /// hasn't been started.
    fn send_embed_job(&self, job: EmbedJob) {
        if let Ok(guard) = self.embed_tx.lock() {
            if let Some(tx) = guard.as_ref() {
                let _ = tx.send(job);
            }
        }
    }

    /// Enqueue an assistant event for async embedding + vibe coloring only
    /// (no session position). Used by the outbox replay/recovery path, where
    /// re-folding would double-count. Non-blocking; a no-op if the worker
    /// hasn't been started.
    pub(crate) fn enqueue_event_embed(&self, session_id: &str, event_id: &str, text: String) {
        self.send_embed_job(EmbedJob::Event {
            session_id: session_id.to_owned(),
            event_id: event_id.to_string(),
            text,
            position: None,
        });
    }

    /// Enqueue an event for async embedding that both (for agent content) colors
    /// and folds into the session's semantic position. `kind` selects the feed
    /// (user / agent content / change signal); `tokens` is the event's token
    /// count when known, used to weight its contribution. Non-blocking; a no-op
    /// if the worker hasn't been started.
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

    /// Enqueue a corpus resource for async embedding. Empty/whitespace text
    /// enqueues a delete instead (e.g. a description cleared to blank).
    /// Non-blocking; a no-op if the worker hasn't been started.
    pub fn enqueue_resource_embed(&self, uri: &str, text: String) {
        self.send_embed_job(EmbedJob::resource(uri, text));
    }

    /// Enqueue removal of a corpus resource's embedding.
    /// Non-blocking; a no-op if the worker hasn't been started.
    pub fn enqueue_resource_delete(&self, uri: &str) {
        self.send_embed_job(EmbedJob::ResourceDelete {
            uri: uri.to_string(),
        });
    }

    /// Retire warm processes to satisfy the memory budget before a new spawn.
    /// Returns the run ids retired.
    pub(crate) fn collect_warm_if_needed(&self) -> Vec<String> {
        self.collect_warm(crate::agent_process::gc::SpawnRoom::NextProcess)
    }

    /// Run a warm-GC lookup to completion from synchronous code, off any async
    /// worker the caller may be on. `None` when the lookup's runtime could not
    /// be built or the lookup panicked.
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

    /// Engine state the PR host's landing tests inspect; production reaches it
    /// only through the engine's own operations.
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

    /// Shared warm-eviction pass. `spawn_room` additionally frees room for work
    /// about to start: one process of unknown size at a spawn, a queued
    /// admission's declared estimate when the private lane's head is blocked,
    /// nothing on the periodic sweep. The collector plans the whole pass, so a
    /// parallel-spawn burst or an over-budget idle pool is trimmed in one pass
    /// rather than one eviction per call (CAIRN-2543). Each planned run is
    /// stopped through [`Self::retire_for_memory`]; a refused one yields to the
    /// next, and only retired runs count toward the budget or are returned.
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

    /// Retire the least relevant unprotected warm process among
    /// `unit_holders` that its fences allow, for a queued admission an
    /// explicit unit ceiling blocks.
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

    /// Stop a run the warm collector chose from an earlier snapshot, through
    /// the fenced idle retire: the launch lock taken without waiting, and
    /// idleness, work in the process and the collector's protection re-read
    /// under it. Whether the run was retired.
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

    /// The periodic process sweep: reconcile durable run rows against the
    /// processes this host actually holds, enforce idle provider-process
    /// lifetimes, then trim the warm pool to its memory budget. Three jobs on one
    /// tick, all decided from the registered process handles.
    ///
    /// Lifetime enforcement is ungated: closed sessions, cancelled jobs, and
    /// expired idle prefixes lose their provider process, but keep job terminals.
    /// It runs before warm trimming and lane promotion measure the room freed.
    ///
    /// Reaping runs unconditionally (`crate::runs::reap`). Nothing else inside a
    /// live session settles a run whose process vanished without finalizing it,
    /// and such a row makes its node read as permanently starting to every reader
    /// until the app restarts (CAIRN-3291).
    ///
    /// Warm trimming is a no-op when warm retention is disabled. Once spawning
    /// stops, an over-budget idle pool would otherwise hold its memory forever
    /// (CAIRN-2543); this re-measures every ~30s and converges (a run whose
    /// stop was refused is retried on a later tick, and each tick re-measures).
    /// It also prunes stale GC view records.
    ///
    /// Must be called from within a tokio runtime.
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
        // An execution whose last sweep failed published nothing and has no
        // later event to sweep it again. Its repair runs on a loop of its own,
        // one pass at a time, so a repair waiting on its execution's sweep or
        // on database retries never holds up the process sweep below.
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
                    // Backfills a first period for every account that
                    // predates the table, and catches up on any change made
                    // while Cairn was not running.
                    orch.reconcile_subscription_periods();
                });
            }
            let mut interval = tokio::time::interval(SWEEP_INTERVAL);
            // After a slow pass, reset the cadence instead of replaying
            // every missed tick in a burst.
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip the immediate first tick: at startup the pool is empty, and a
            // spawn's own admission check covers pressure between sweeps.
            interval.tick().await;
            loop {
                interval.tick().await;
                {
                    // Not awaited: a renewal can wait on a provider round trip,
                    // and the reaping below must not wait with it.
                    let orch = orch.clone();
                    let sign_in_notices = sign_in_notices.clone();
                    tokio::task::spawn_blocking(move || {
                        orch.sweep_claude_credentials();
                        orch.keep_codex_logins_alive();
                        // A deadline crossing a warning stage changes the
                        // center with no write to announce it.
                        if sign_in_notices.changed(chrono::Utc::now().timestamp()) {
                            orch.announce_holds_changed();
                        }
                    });
                }
                // Before the reconciler, which would otherwise take a claim an
                // earlier runner left once it is 300 seconds old and settle
                // its job on the cut turn. Boot hands these over first; this
                // catches one that pass missed.
                {
                    let orch = orch.clone();
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        crate::orchestrator::lifecycle::hand_over_dead_recovery_claims(
                            &orch,
                            orch.boot_at,
                            chrono::Utc::now().timestamp(),
                        )
                    })
                    .await
                    {
                        log::error!("watchdog claim handover task failed: {error}");
                    }
                }
                for db in orch.db.all_dbs().await {
                    match crate::runs::watchdog_reconciler::reconcile_watchdog_leases(
                        &db,
                        crate::runs::watchdog_reconciler::ReconcileScope::Periodic,
                        chrono::Utc::now().timestamp(),
                        crate::runs::watchdog_reconciler::DEFAULT_HEARTBEAT_GRACE_SECS,
                        &orch,
                    )
                    .await
                    {
                        // The all-zero result is the positive control that distinguishes a
                        // healthy idle sweep from a sweep that was never spawned or stalled.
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
                    // A watchdog give-up its recovery did not finish (a restart,
                    // a failed settlement, a filer with no run yet) is settled
                    // and its filer told here.
                    crate::orchestrator::lifecycle::sweep_give_up_notices(&orch, &db).await;
                }
                // A child that lost its session to provider silence and never
                // got another one is not visible from any edge — the edge that
                // would have fired is the successor launch that did not happen —
                // so the parent-facing notice is swept for here, beside the
                // stranded-job recovery that reads the same lifecycle evidence
                // (CAIRN-4609).
                cairn_workflow::advancement::recompute::heal_failed_dependencies(
                    &crate::workflow_host::runtime(&orch),
                )
                .await;
                crate::orchestrator::lifecycle::sweep_stalled_children(&orch).await;
                // A parent parked on children that have all finished has no
                // edge left to wake it, and declines steering while parked.
                crate::execution::advancement::sweep_turnless_calls(&orch).await;
                crate::execution::advancement::heal_parked_parents(&orch).await;
                // Likewise a child whose one restart resume did not take: some of
                // those refusals leave no row to fire from.
                crate::orchestrator::lifecycle::sweep_unresumed_children(&orch).await;
                // A self-suspended head whose continuation was lost has no
                // edge left either; this only records it (cairn/9123).
                crate::execution::handoff_followup::sweep_stranded_yields(&orch).await;
                // A session's containment grants end with it, whichever writer
                // closed it.
                crate::authorization::containment_grants::prune_ended_sessions(&orch).await;
                // Merge-queue repairs: a passed budget, a declined or failed
                // repair, and a launch a crash cut off (tenet 1547).
                crate::orchestrator::merge_queue::repair::sweep(&orch).await;
                let orch = orch.clone();
                // Off the async worker: the eviction lookup and kills block on
                // DB round-trips, so keep the runtime responsive.
                if let Err(error) = tokio::task::spawn_blocking(move || {
                    let _span = tracing::info_span!(target: "profiler", "process_sweep").entered();
                    crate::runs::reap::reap_stale_runs(&orch);
                    // A call row whose run is over holds a lane unit and the
                    // only handle on its process; close both before the warm
                    // trim and promotion measure the lanes.
                    crate::execution::jobs::heal_settled_call_admissions(&orch, None);
                    crate::orchestrator::lifecycle::sweep_missing_callbacks(&orch);
                    crate::orchestrator::lifecycle::sweep_stranded_watchdog_jobs(&orch);
                    // Before the warm trim, so a job whose warm process is the
                    // only thing that can continue it is continued on that
                    // process rather than evicted out from under it.
                    crate::orchestrator::lifecycle::sweep_unowned_running(&orch);
                    // A recipe node idle without handing off, once whatever
                    // excused its turn end has settled (tenet 1548).
                    crate::orchestrator::lifecycle::sweep_dead_air(&orch);
                    // A parent resume owed by a marker no live delivery holds:
                    // its process died, or its delivery failed to prepare.
                    crate::execution::delegation::runtime::resume::resume_stranded_markers(&orch);
                    crate::orchestrator::lifecycle::sweep_process_lifetimes(&orch);
                    orch.collect_warm(crate::agent_process::gc::SpawnRoom::None);
                    // Detached: its census and teardowns never delay the
                    // promotion below.
                    orch.trim_idle_pipe_budget();
                    // After the warm trim, so a queue head measures the memory
                    // that trim freed; and on every tick, so memory freed by
                    // anything other than an agent session still wakes it.
                    crate::execution::jobs::withdraw_orphaned_ordinary_admissions(&orch);
                    crate::execution::jobs::promote_private_lanes_blocking(&orch);
                    crate::execution::jobs::promote_call_lanes(&orch);
                    if let Some(gc) = orch.warm_gc.as_ref() {
                        gc.cleanup_stale_views();
                    }
                })
                .await
                {
                    log::warn!("Process sweep task failed: {error}");
                }
            }
        });
    }

    /// Seed one backend's discovered catalog, for a test outside this module.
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

    /// Store a provider/account usage snapshot and notify the frontend.
    ///
    /// The single store path for both backends: it writes the in-memory cache
    /// (read by `get_provider_usage_snapshot`) **and** emits `provider-usage-updated`
    /// so the usage panel updates live instead of only on a manual refresh. Both
    /// Claude (`rate_limit_event`) and Codex (`account/rateLimits/updated`) route
    /// here, as does the manual refresh command.
    pub fn store_provider_usage_snapshot(&self, snapshot: ProviderUsageSnapshot) {
        self.store_provider_account_usage_snapshot(None, snapshot);
    }

    pub fn store_provider_account_usage_snapshot(
        &self,
        account_id: Option<String>,
        snapshot: ProviderUsageSnapshot,
    ) {
        // The book keeps the richer measurement and records a failure against
        // it rather than dropping either; see `UsageBook::record`.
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

    /// Forget a cached usage result after the credential generation changes.
    /// Account health is invalidated by the credential writer; this keeps the
    /// provider card from displaying an authentication error from the old token.
    pub(crate) fn clear_provider_account_usage_snapshot(&self, backend: &str, account_id: &str) {
        self.provider_usage_snapshots
            .remove(backend, Some(account_id));
        // Publish a neutral, non-canonical replacement through the canonical
        // update event so frontend query caches stop displaying the previous
        // credential's error and remain eligible to fetch the new generation.
        self.store_provider_account_usage_snapshot(
            Some(account_id.to_string()),
            ProviderUsageSnapshot {
                backend: backend.to_string(),
                source: "credential_generation".to_string(),
                captured_at: chrono::Utc::now().timestamp(),
                // Reads as a neutral placeholder in the provider card rather
                // than an empty panel, and ranks below any real snapshot, so
                // the first measurement of the new credential replaces it.
                unsupported_reason: Some(
                    "Usage is refreshing after this profile signed in.".to_string(),
                ),
                ..Default::default()
            },
        );
    }

    /// Store a normalized context-token snapshot and notify the frontend.
    ///
    /// Snapshots are keyed by durable session id and represent the latest turn's
    /// full prompt plus that turn's output, not cumulative usage across turns.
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

        // A team session's events live in its synced replica, so resolve the
        // owning database by the run that carries this session (CAIRN-2225)
        // rather than reading the private DB. Fail-closed: a team session whose
        // replica is not open yields no snapshot (the token meter stays empty)
        // rather than reading the private DB's empty result. A local session
        // short-circuits on the always-open private DB — behavior unchanged.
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
            // A provider that records no measured counts on its turns' rows
            // (Antigravity) may have recorded an estimate on its results.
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
            // Inventory is per provider, and a custom provider IS one account,
            // so discovery is scoped to that account rather than merged across
            // a vendor's hosts. Two custom providers serving the same model id
            // therefore stay two distinct models, each on its own provider.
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
            // Inventory is per target, so discovery needs the configured
            // accounts rather than a vendor-wide list.
            crate::backends::actual::models::discover_catalog_blocking(self)
        } else if backend_name == crate::backends::inference::INFERENCE_BACKEND_KEY {
            // Its models are cairn-inference's deployments, read from the
            // orch's own records rather than from any endpoint.
            crate::backends::inference::discover_catalog_blocking(self)
        } else if backend_name == crate::backends::openrouter::OPENROUTER_BACKEND_KEY {
            // Chat, image and embeddings listings, read side by side; one
            // failing must neither hide the others nor go unsaid, and a failed
            // chat or embeddings listing keeps what the last good one found.
            let previous = self
                .model_catalog
                .read()
                .ok()
                .and_then(|catalog| catalog.get(backend_name).map(|entry| entry.models.clone()))
                .unwrap_or_default();
            crate::backends::openrouter::discover_catalog_blocking(&previous)
        } else if backend_name == crate::backends::typesafe::TYPESAFE_BACKEND_KEY {
            // The declared models need the workspace's key, and the listing
            // that confirms it is authenticated.
            crate::backends::typesafe::discover_catalog_blocking(self)
        } else {
            match backend.discover_models() {
                Ok(models) => (models, None),
                Err(error) => (Vec::new(), Some(error)),
            }
        };
        let mut refreshed_at = error.is_none().then(|| chrono::Utc::now().timestamp());
        // A failed refresh must not erase the last usable catalog. The error is
        // retained so clients can label these models as stale and offer Retry;
        // the prior successful timestamp remains the truthful age of the data.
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
                    // A custom provider's declared embedding models stay
                    // offered when its listing fails; the chat models that
                    // listing named are kept from the last good refresh
                    // rather than dropped beside them.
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
        // The meter registry's offer index caches this catalog; this is the
        // one place a provider's catalog is stored, so it is fed here.
        crate::token_meters::set_offer_tokenizers(backend_name, &entry.models);
        if published {
            self.retry_workspace_embedding_for(backend_name);
        }
        entry
    }

    /// Rediscover every provider's models, then tell clients the catalog moved.
    ///
    /// The announcement belongs here rather than at any one entry point. A full
    /// refresh runs on several schedules — the startup pass, the account paths
    /// that change credentials, and a managed-Codex version swap — and every
    /// one of them leaves clients holding a catalog they fetched before
    /// discovery finished. A scoped single-backend refresh deliberately stays
    /// silent: it hands the new entry straight back to the caller that asked.
    ///
    /// Every full refresh, detached or awaited, passes through here, so this is
    /// where [`Self::catalog_rediscovery`] holds it back.
    fn refresh_model_catalog(&self) {
        if !self.catalog_rediscovery {
            return;
        }
        // Only what this workspace installed. A provider it never enabled has
        // no models anyone can choose, so discovering them would be an
        // unprompted network call on a credential the user did not offer.
        // Cairn inference is built in: its discovery reads Cairn's own
        // deployment records, and what it finds is what installs it.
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

    /// Rediscover every provider's models on a dedicated thread.
    ///
    /// Discovery builds `reqwest::blocking` clients, and each of those owns a
    /// tokio runtime that panics when dropped inside an async context, so the
    /// refresh may never run on a runtime thread. That is also why callers
    /// cannot await a fresh catalog — they learn it landed from the completion
    /// event [`Self::refresh_model_catalog`] emits.
    pub fn spawn_model_catalog_refresh(&self) {
        let orch = self.clone();
        std::thread::spawn(move || {
            orch.refresh_model_catalog();
        });
    }

    /// Rediscover only `backends`, on a dedicated thread for the same reason
    /// as [`Self::spawn_model_catalog_refresh`], and say so when it lands.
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

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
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

    /// TypeSafe's documented `GET /v1/models` reply.
    pub const LISTING: &str = crate::backends::typesafe::testing::LISTING;

    /// Records where each System One request went, then answers it from the
    /// script: TypeSafe's documented reply, or a refusal of an over-long request.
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
                // What the System One wire makes of TypeSafe's 400.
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

    /// A workspace with TypeSafe installed, its key when `keyed`, and the catalog
    /// a refresh would have kept.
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

    /// One System One request as it left: its URL, headers, the endpoint's
    /// stated context limits, and body.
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

    /// Per-key lock maps keep only the locks someone holds or waits on. A
    /// held lock survives every prune and is the one later callers share; an
    /// abandoned one goes at the next acquisition.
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

    /// Fixtures gate on the provisioned sidecar and then publish through the
    /// orchestrator. With a bare `jj` default those were two binaries: on a
    /// machine with no PATH install every such test failed `jj git init
    /// --git-repo: No such file or directory`, and on one with an install it
    /// passed, so the verdict described the machine's PATH rather than the tree.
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

    /// A snapshot shaped like a healthy remote: every reading its platform can
    /// take, taken.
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
                    // Windows working set: taken. macOS physical footprint: no
                    // equivalent exists here, and never will.
                    resident_bytes: Measurement::measured(10, 17_000),
                    physical_footprint_bytes: Measurement::unavailable(
                        10,
                        MeasurementGap::UnsupportedPlatform,
                    ),
                    virtual_bytes: Measurement::unavailable(
                        10,
                        MeasurementGap::UnsupportedPlatform,
                    ),
                    // Allocator bookkeeping is read only from glibc's
                    // `mallinfo2`; every other platform names the gap.
                    allocator: Measurement::unavailable(10, MeasurementGap::UnsupportedPlatform),
                    // Every channel is spelled out rather than defaulted: a
                    // defaulted channel reads `NotSampled`, which a running
                    // executor never reports, so a new channel must be placed
                    // here deliberately.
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

    /// A machine whose only missing reading is one it was never going to have.
    ///
    /// macOS physical footprint has no equivalent anywhere else, Windows has no
    /// single quantity that means mapped address space, and allocator
    /// bookkeeping is read only from glibc, so a healthy Windows executor
    /// reports all three unavailable forever. Counting any of them as a reason made a completely healthy remote hold the entire
    /// fleet at `Unknown` permanently, and conflated the daemon's own size with
    /// the machine pressure placement actually reads.
    #[test]
    fn a_healthy_non_macos_executor_stays_healthy_despite_its_unsupported_footprint() {
        use cairn_common::executor_protocol::{MachineMeasurement, SubstrateHealthStatus};
        use cairn_common::wire_vocabulary::MeasurementGap;

        let executor = healthy_non_macos_executor();
        // The gaps are real and still visible on the machine itself — they are
        // only barred from the fleet-wide verdict.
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

    /// The diagnostic readings are excluded from the verdict, not from view, and
    /// a placement input that goes missing still counts.
    #[test]
    fn a_missing_placement_input_still_reaches_the_verdict() {
        use cairn_common::executor_protocol::{
            MachineMeasurement, SubstrateHealthReason, SubstrateHealthStatus,
        };
        use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

        let mut executor = healthy_non_macos_executor();
        executor.machine.memory = Measurement::unavailable(10, MeasurementGap::SamplingFailed);
        // A failing categorized walk is diagnosis, not a placement input: the
        // executor admits work against free volume bytes, never against the
        // storage breakdown.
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

    /// `build()` must leave nothing running that holds the orchestrator: once the
    /// caller drops it, every sender it owned is gone and the channel closes.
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

        // A phase may deliberately outlive the lock (push/publication). Keeping
        // its timer alive must not keep the mutex locked.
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

        // Codex result rows now contain the sum of every model response in the
        // turn, not context occupancy. After restart the gauge remains empty
        // until the next live token notification supplies a real snapshot.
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

    /// The `(used, window)` reading `session_occupancy` hands the continuation's
    /// capacity trigger: no window, no reading.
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
        // 170k of a 1M window is nowhere near the compaction threshold.
        assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
    }

    /// A Claude session whose job selected `job_model`, which its CLI resolved
    /// to `init_model` at init, with its latest inference `used` tokens full and,
    /// when given, a result whose `modelUsage` is `model_usage`.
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

    /// The default `md` tier selects `sonnet`, which CLI 2.1.302 runs as Sonnet
    /// 5.5 with a 1M window. Read as the 200k alias, 160k already crossed the
    /// 0.8 compaction threshold; read through the model the CLI resolved, it is
    /// a sixth of the window.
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

    /// CLI 2.1.220 resolves `haiku` to Haiku 4.5, whose window really is 200k:
    /// that session must still compact before it overruns.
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

    /// The table reads `claude-sonnet-5` as 200k because one CLI sizes it so;
    /// where the session's own CLI reported 1M, that report decides.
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
        // No model means no known window: the gauge shows a bare count and the
        // capacity trigger has no reading, so it never rebuilds the thread.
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
        // The selected model's real catalog window flows into ContextTokenState,
        // not a hardcoded 1M assumption.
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
        // An expired account JWT must not shadow the valid anon token — otherwise
        // embedding 401s and vibe colors silently stop.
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
