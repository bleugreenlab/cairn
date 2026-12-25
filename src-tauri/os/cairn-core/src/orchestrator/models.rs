use std::collections::HashMap;
use std::sync::Arc;

use cairn_models::complete::HttpComplete;
use cairn_models::image::http::HttpImages;
use cairn_models::interface::complete::Complete;
use cairn_models::interface::image::ImageTransport;
use cairn_models::interface::session::{
    Cli, CodexSessionProvider, SessionError, SessionHost, SessionProvider,
};
use cairn_models::interface::speak::SpeechTransport;
use cairn_models::managed::{InstallProgress, ManagedTools, UpdateOutcome, UPDATE_INTERVAL};
use cairn_models::session::claude::ClaudeCli;
use cairn_models::session::codex::CodexAppServer;
use cairn_models::speak::HttpSpeech;

use cairn_db::storage::run_db_blocking;
use cairn_db::turso::params;
use cairn_models::accounts::AccountInfo;
use cairn_models::interface::{
    Catalog, CatalogProvider, ListedProvider, ModelScope, Models, SessionState, SessionView,
    LOCAL_HOST,
};
use cairn_models::types::catalog::{self, ServedVerb, CLAUDE_FAMILY_BACKEND};
use cairn_models::types::pool::ProviderPoolSnapshot;

use super::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::RowExt;

#[derive(Clone)]
pub struct ModelRuntime {
    pub complete: Arc<dyn Complete>,
    pub images: Arc<dyn ImageTransport>,
    pub speech: Arc<dyn SpeechTransport>,
    pub claude: Arc<dyn SessionProvider>,
    pub codex: Arc<dyn CodexSessionProvider>,
    pub agy: Arc<dyn SessionProvider>,
    pub host: Arc<dyn SessionHost>,
    pub managed: ManagedTools,
    pub relay: Arc<dyn cairn_models::interface::relay::Relay>,
    pub openrouter_zdr: Arc<cairn_models::openrouter::ZdrDirectory>,
}

impl Orchestrator {
    pub(crate) fn call_cost(
        &self,
        project_id: Option<&str>,
        provider: &str,
        model: &str,
        usage: &cairn_models::types::usage::MeteredUsage,
    ) -> (
        Option<f64>,
        Option<cairn_models::interface::retention::CostSource>,
    ) {
        let catalog = match usage.cost_usd {
            Some(_) => None,
            None => self
                .catalog(&ModelScope {
                    project_id: project_id.map(str::to_string),
                })
                .ok(),
        };
        let pricing = catalog
            .as_ref()
            .and_then(|catalog| catalog.provider(provider))
            .and_then(|listed| listed.pricing(model));
        cairn_models::interface::retention::call_cost(usage, pricing)
    }
}

impl ModelRuntime {
    #[doc(hidden)]
    pub fn local(
        process: Arc<dyn cairn_core_base::services::ProcessSpawner>,
        managed: ManagedTools,
    ) -> Self {
        Self {
            complete: Arc::new(HttpComplete),
            images: Arc::new(HttpImages),
            speech: Arc::new(HttpSpeech),
            claude: Arc::new(ClaudeCli),
            codex: Arc::new(CodexAppServer),
            agy: Arc::new(cairn_models::session::agy::AgyCli),
            host: Arc::new(
                cairn_models::session::local::LocalSessionHost::new(
                    process,
                    crate::backends::codex::cairn_codex_home(),
                    managed.clone(),
                )
                .with_agy_profile_unlock(crate::backends::agy::unlock_isolated_home),
            ),
            managed,
            relay: Arc::new(HttpComplete),
            openrouter_zdr: Arc::new(cairn_models::openrouter::ZdrDirectory::http()),
        }
    }
}

pub(crate) const MANAGED_CLI_SWAP_EXIT_REASON: &str = "managed_cli_swap";

#[doc(hidden)]
pub fn resolve_managed_cli(
    orch: &Orchestrator,
    host: &dyn SessionHost,
    cli: Cli,
    run_id: &str,
    session_id: Option<&str>,
) -> Result<String, String> {
    let claim = orch
        .process_state
        .admission_claim(run_id)
        .map(|claim| (claim.request_id, claim.generation));
    let still_wanted =
        || crate::orchestrator::lifecycle::launch_still_wanted(orch, run_id, claim.as_ref());
    let waited = std::cell::Cell::new(false);
    let mut on_wait = |progress: InstallProgress| {
        waited.set(true);
        let raw = serde_json::json!({
            "type": "system",
            "subtype": "managed_cli_install_wait",
            "tool": progress.tool.name,
            "version": progress.version,
            "downloaded": progress.downloaded,
            "total": progress.total,
            "last_error": progress.last_error,
        });
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch,
            run_id,
            session_id,
            None,
            &progress.waiting_message(),
            raw,
        ) {
            log::warn!(
                "managed {}: could not record the wait: {error}",
                progress.tool.name
            );
        }
    };
    let resolved = host
        .resolve_cli_waiting(cli, &mut on_wait, &still_wanted)
        .map_err(|error| {
            match &error {
                SessionError::CliNotFound(reason) => {
                    crate::orchestrator::session::insert_error_event(
                        orch,
                        run_id,
                        session_id,
                        &format!("{cli:?} CLI not found: {reason}"),
                    )
                }
                SessionError::CliInstallFailed(reason) => {
                    crate::orchestrator::session::insert_error_event(
                        orch, run_id, session_id, reason,
                    )
                }
                _ => {}
            }
            error.to_string()
        })?;
    if waited.get() && !still_wanted() {
        return Err(format!(
            "run {run_id} was stopped while its {cli:?} CLI installed; nothing was launched"
        ));
    }
    Ok(resolved)
}

pub fn managed_cli_backend(backend: &str) -> Option<ManagedCli> {
    match backend {
        "claude" => Some(ManagedCli::Claude),
        "codex" => Some(ManagedCli::Codex),
        crate::backends::agy::AGY_BACKEND_KEY => Some(ManagedCli::Agy),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedCli {
    Claude,
    Codex,
    Agy,
}

impl ManagedCli {
    pub const ALL: [ManagedCli; 3] = [ManagedCli::Claude, ManagedCli::Codex, ManagedCli::Agy];

    pub fn backend(self) -> &'static str {
        match self {
            ManagedCli::Claude => "claude",
            ManagedCli::Codex => "codex",
            ManagedCli::Agy => crate::backends::agy::AGY_BACKEND_KEY,
        }
    }

    pub fn tool(self, managed: &ManagedTools) -> &Arc<cairn_models::managed::ManagedTool> {
        match self {
            ManagedCli::Claude => &managed.claude,
            ManagedCli::Codex => &managed.codex,
            ManagedCli::Agy => &managed.agy,
        }
    }
}

impl Orchestrator {
    pub fn spawn_managed_tools_follow(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let managed = self.models_runtime().managed.clone();
        cairn_common::task::spawn(async move {
            while !*shutdown.borrow_and_update() {
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
            managed.shutdown();
        });
        for cli in ManagedCli::ALL {
            let orch = self.clone();
            cairn_common::task::spawn(async move {
                let mut interval = tokio::time::interval(UPDATE_INTERVAL);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    interval.tick().await;
                    orch.follow_installed(cli).await;
                }
            });
        }
    }

    fn admit_managed_install(&self, backend: &str) -> Result<ManagedCli, String> {
        let cli = managed_cli_backend(backend)
            .ok_or_else(|| format!("{backend} has no CLI for Cairn to install"))?;
        if !self.provider_enabled(backend) {
            return Err(format!(
                "Add {} to this workspace before installing its CLI.",
                catalog::descriptor(backend)
                    .map(|entry| entry.display_name.to_string())
                    .unwrap_or_else(|| backend.to_string())
            ));
        }
        cli.tool(&self.models_runtime().managed)
            .check_supported()
            .map_err(|error| error.to_string())?;
        Ok(cli)
    }

    pub(crate) async fn ensure_managed_cli_installed(&self, backend: &str) -> Result<(), String> {
        let cli = self.admit_managed_install(backend)?;
        let tool = cli.tool(&self.models_runtime().managed).clone();
        let name = tool.spec().name;
        let outcome = tokio::task::spawn_blocking(move || {
            if tool.installed().is_none() {
                tool.forget_refusal();
            }
            tool.ensure_installation()
        })
        .await;
        let result = match &outcome {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(error) => Err(format!("The {name} install was interrupted: {error}")),
        };
        if !matches!(&outcome, Ok(Ok(UpdateOutcome::Current(_)))) {
            self.settle_managed_outcome(cli, name, outcome.map(Some));
        }
        result
    }

    pub fn install_managed_cli(&self, backend: &str) -> Result<(), String> {
        let cli = self.admit_managed_install(backend)?;
        let tool = cli.tool(&self.models_runtime().managed).clone();
        tool.forget_refusal();
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let name = tool.spec().name;
            let outcome = tokio::task::spawn_blocking(move || tool.retry_if_idle()).await;
            orch.settle_managed_outcome(cli, name, outcome);
        });
        Ok(())
    }

    pub fn provider_available_on_host(&self, backend: &str) -> bool {
        let Some(cli) = managed_cli_backend(backend) else {
            return true;
        };
        cli.tool(&self.models_runtime().managed).supported()
            && crate::backends::backend_for_name(Some(backend))
                .is_available()
                .is_ok()
    }

    pub fn cancel_managed_install(&self, backend: &str) -> Result<bool, String> {
        let cli = managed_cli_backend(backend)
            .ok_or_else(|| format!("{backend} has no CLI for Cairn to install"))?;
        Ok(cli.tool(&self.models_runtime().managed).cancel())
    }

    async fn follow_installed(&self, cli: ManagedCli) {
        let tool = cli.tool(&self.models_runtime().managed).clone();
        let name = tool.spec().name;
        let outcome = tokio::task::spawn_blocking(move || {
            tool.has_release_on_disk()
                .then(|| tool.update_if_idle())
                .flatten()
        })
        .await;
        self.settle_managed_outcome(cli, name, outcome);
    }

    fn settle_managed_outcome(
        &self,
        cli: ManagedCli,
        name: &str,
        outcome: Result<
            Option<Result<UpdateOutcome, cairn_models::managed::ToolInstallError>>,
            tokio::task::JoinError,
        >,
    ) {
        match outcome {
            Ok(Some(Ok(UpdateOutcome::Installed { resolved, previous }))) => {
                log::info!(
                    "managed {name}: now on {} (was {})",
                    resolved.version,
                    previous.as_deref().unwrap_or("not installed")
                );
                self.on_managed_swap(cli, &resolved.version);
            }
            Ok(Some(Ok(UpdateOutcome::Current(_)))) | Ok(None) => {}
            Ok(Some(Err(_))) => {}
            Err(error) => log::warn!("managed {name}: the update task failed: {error}"),
        }
        self.supply_changed().notify_one();
        let orch = self.clone();
        self.spawn_blocking_detached(move || {
            crate::execution::jobs::promote_private_lanes_blocking(&orch)
        });
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "managed_cli", "backend": cli.backend()}),
        );
    }

    fn on_managed_swap(&self, cli: ManagedCli, version: &str) {
        let cli = match cli {
            ManagedCli::Claude => Cli::Claude,
            ManagedCli::Codex => Cli::Codex,
            ManagedCli::Agy => return,
        };
        match cli {
            Cli::Codex => {
                self.codex_pool.retire_versions_except(version);
                self.spawn_model_catalog_refresh();
            }
            Cli::Claude => {
                let warm: Vec<String> = self
                    .process_state
                    .processes
                    .lock()
                    .map(|processes| {
                        processes
                            .iter()
                            .filter(|(_, handle)| {
                                handle.is_warm()
                                    && handle
                                        .facts
                                        .as_ref()
                                        .map(|facts| facts.provider.as_str())
                                        .or(handle.backend.as_deref())
                                        .is_none_or(|provider| provider == "claude")
                            })
                            .map(|(run_id, _)| run_id.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                let retired = warm
                    .iter()
                    .filter(|run_id| {
                        crate::orchestrator::lifecycle::retire_unowned_idle(
                            self,
                            run_id,
                            crate::orchestrator::lifecycle::RetireGrounds::CliReplaced,
                        )
                        .is_ok()
                    })
                    .count();
                if !warm.is_empty() {
                    log::info!(
                        "managed claude: retired {retired} of {} warm process(es) from the previous release",
                        warm.len()
                    );
                }
                self.spawn_model_catalog_refresh();
            }
        }
    }
}

#[derive(Default)]
struct RunFacts {
    session_id: Option<String>,
    started_at: Option<i64>,
    node_uri: Option<String>,
}

async fn run_facts(dbs: &DbState, run_id: &str) -> Result<RunFacts, String> {
    let db = cairn_core_base::routing::owning_db_for_run(dbs, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let owned = run_id.to_string();
    let row = db
        .read(move |conn| {
            let run_id = owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.session_id, r.started_at, r.job_id FROM runs r WHERE r.id = ?1",
                        params![run_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((row.opt_text(0)?, row.opt_i64(1)?, row.opt_text(2)?)))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((session_id, started_at, job_id)) = row else {
        return Ok(RunFacts::default());
    };
    let node_uri = match job_id {
        Some(job_id) => cairn_core_base::jobs::queries::home_uri_for_job(&db, &job_id)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    Ok(RunFacts {
        session_id,
        started_at,
        node_uri,
    })
}

impl Orchestrator {
    #[doc(hidden)]
    pub fn provider_serves(&self, key: &str, project_id: Option<&str>) -> Vec<ServedVerb> {
        if !catalog::is_supported(key) {
            return Vec::new();
        }
        crate::backends::backend_for_name(Some(key)).serves(self, project_id)
    }

    #[doc(hidden)]
    pub fn catalog_provider(&self, key: &str, project_id: Option<&str>) -> CatalogProvider {
        self.provider_record(
            key,
            project_id,
            &self.provider_catalog(),
            self.provider_installed(key),
        )
    }

    pub(crate) fn installed_providers(&self) -> Vec<String> {
        let mut installed = self.enabled_providers();
        let inference = crate::backends::inference::INFERENCE_BACKEND_KEY;
        if !installed.iter().any(|key| key == inference) && self.serves_any(inference) {
            installed.push(inference.to_string());
        }
        installed
    }

    pub(crate) fn provider_installed(&self, key: &str) -> bool {
        self.installed_providers().iter().any(|entry| entry == key)
    }

    fn serves_any(&self, key: &str) -> bool {
        self.model_catalog
            .read()
            .ok()
            .and_then(|catalog| catalog.get(key).map(|entry| !entry.models.is_empty()))
            .unwrap_or(false)
    }

    pub async fn refresh_catalog_listing(&self, backend: &str) -> Result<ListedProvider, String> {
        let refreshed = self.run_provider_model_catalog_refresh(backend).await?;
        Ok(self.catalog_provider(&refreshed.backend, None).listed(None))
    }

    fn provider_models(
        &self,
        key: &str,
    ) -> Option<cairn_models::types::catalog::ProviderModelCatalog> {
        let mut models = self
            .model_catalog
            .read()
            .ok()
            .and_then(|catalog| catalog.get(key).cloned());
        if key == crate::backends::inference::INFERENCE_BACKEND_KEY {
            if let Some(catalog) = &mut models {
                crate::backends::inference::live_catalog(self, catalog);
            }
        }
        if !catalog::is_supported(key) {
            return models;
        }
        for declared in crate::backends::backend_for_name(Some(key)).declared_models() {
            let entry =
                models.get_or_insert_with(|| cairn_models::types::catalog::ProviderModelCatalog {
                    backend: key.to_string(),
                    models: Vec::new(),
                    options: Vec::new(),
                    refreshed_at: None,
                    error: None,
                });
            if !entry
                .models
                .iter()
                .any(|model| model.id == declared.id || model.model == declared.model)
            {
                entry.models.push(declared);
            }
        }
        models
    }

    fn provider_record(
        &self,
        key: &str,
        project_id: Option<&str>,
        descriptors: &[cairn_models::types::catalog::ProviderDescriptor],
        installed: bool,
    ) -> CatalogProvider {
        CatalogProvider {
            descriptor: descriptors
                .iter()
                .find(|descriptor| descriptor.key == key)
                .cloned()
                .unwrap_or_else(|| catalog::unknown_descriptor(key)),
            installed,
            models: self.provider_models(key),
            alias_resolutions: if key == "claude" {
                self.claude_alias_resolutions()
            } else {
                Vec::new()
            },
            serves: self.provider_serves(key, project_id),
            unable: {
                let mut unable = self.decision_observations.unable(key);
                if key == crate::backends::inference::INFERENCE_BACKEND_KEY {
                    unable.extend(crate::backends::inference::unable_now());
                }
                unable
            },
        }
    }
}

impl Models for Orchestrator {
    fn catalog(&self, scope: &ModelScope) -> Result<Catalog, String> {
        let descriptors = self.provider_catalog();
        let enabled = self.installed_providers();

        let mut providers: Vec<CatalogProvider> = enabled
            .iter()
            .map(|key| self.provider_record(key, scope.project_id.as_deref(), &descriptors, true))
            .collect();
        providers.extend(self.embed_gateway_provider());
        providers.extend(
            descriptors
                .into_iter()
                .filter(|descriptor| !enabled.iter().any(|key| key == descriptor.key.as_ref()))
                .map(|descriptor| CatalogProvider {
                    descriptor,
                    installed: false,
                    models: None,
                    serves: Vec::new(),
                    unable: Vec::new(),
                    alias_resolutions: Vec::new(),
                }),
        );
        Ok(Catalog { providers })
    }

    fn accounts(&self, scope: &ModelScope) -> Result<Vec<AccountInfo>, String> {
        Ok(self.list_accounts(scope.project_id.as_deref()))
    }

    fn usage(
        &self,
        scope: &ModelScope,
        provider: Option<&str>,
    ) -> Result<Vec<ProviderPoolSnapshot>, String> {
        let installed = self.enabled_providers();
        let keys: Vec<&str> = match provider {
            Some(provider) if installed.iter().any(|key| key == provider) => vec![provider],
            Some(provider) => {
                return Err(format!(
                    "Provider '{provider}' is not installed in this workspace. Installed: {}.",
                    installed.join(", ")
                ))
            }
            None => installed.iter().map(String::as_str).collect(),
        };
        Ok(keys
            .into_iter()
            .map(|key| self.provider_usage_pool(key, scope.project_id.as_deref()))
            .collect())
    }

    fn requests(
        &self,
        query: &cairn_models::interface::RequestsQuery,
    ) -> Result<Vec<cairn_models::interface::RequestRecord>, String> {
        use cairn_db::storage::served_api as store;
        let db = self.db.local.clone();
        let query = query.clone();
        run_db_blocking(move || async move {
            let clients = store::list_served_api_clients(&db, crate::authorization::WORKSPACE_ID)
                .await
                .map_err(|error| error.to_string())?;
            let client_id = match &query.client {
                None => None,
                Some(wanted) => Some(
                    clients
                        .iter()
                        .filter(|client| &client.id == wanted || &client.name == wanted)
                        .max_by_key(|client| client.revoked_at.is_none())
                        .map(|client| client.id.clone())
                        .ok_or_else(|| format!("no served-API client is named {wanted}"))?,
                ),
            };
            let since =
                chrono::Utc::now().timestamp_millis() - i64::from(query.hours) * 60 * 60 * 1000;
            let rows = store::list_model_requests(&db, since, client_id.as_deref(), query.limit)
                .await
                .map_err(|error| error.to_string())?;
            Ok(rows
                .into_iter()
                .map(|row| cairn_models::interface::RequestRecord {
                    client: row.client_id.as_ref().and_then(|id| {
                        clients
                            .iter()
                            .find(|client| &client.id == id)
                            .map(|client| client.name.clone())
                    }),
                    id: row.id,
                    at: row.ts,
                    door: row.door,
                    client_id: row.client_id,
                    model_asked: row.model_asked,
                    model: row.model,
                    provider: row.provider,
                    account_id: row.account_id,
                    status: row.status,
                    stream: row.stream,
                    input_tokens: row.input_tokens,
                    output_tokens: row.output_tokens,
                    cached_tokens: row.cached_tokens,
                    cost: row.cost,
                    latency_ms: row.latency_ms,
                    wait_ms: row.wait_ms,
                    outcome: row.outcome,
                    grant_id: row.grant_id,
                    detail: row.detail,
                })
                .collect())
        })
    }

    fn sessions(&self) -> Vec<SessionView> {
        let mut sessions: Vec<SessionView> = match self.process_state.processes.lock() {
            Ok(processes) => processes
                .iter()
                .map(|(run_id, handle)| SessionView {
                    session_id: None,
                    run_id: run_id.clone(),
                    node_uri: None,
                    provider: handle
                        .facts
                        .as_ref()
                        .map(|facts| facts.provider.clone())
                        .or_else(|| handle.backend.clone())
                        .unwrap_or_else(|| CLAUDE_FAMILY_BACKEND.to_string()),
                    model: handle.model.clone(),
                    account_id: handle
                        .facts
                        .as_ref()
                        .and_then(|facts| facts.account_id.clone()),
                    backend_session_id: handle
                        .facts
                        .as_ref()
                        .and_then(|facts| facts.backend_session_id.clone()),
                    state: if handle.is_warm() {
                        SessionState::Warm
                    } else {
                        SessionState::Busy
                    },
                    host: handle
                        .facts
                        .as_ref()
                        .map(|facts| facts.host.clone())
                        .unwrap_or_else(|| LOCAL_HOST.to_string()),
                    pid: handle
                        .child
                        .lock()
                        .ok()
                        .and_then(|child| child.as_ref().map(|child| child.id())),
                    cpu_priority: None,
                    started_at: None,
                })
                .collect(),
            Err(_) => return Vec::new(),
        };
        if sessions.is_empty() {
            return sessions;
        }

        let dbs = self.db.clone();
        let run_ids: Vec<String> = sessions.iter().map(|view| view.run_id.clone()).collect();
        let mut facts: HashMap<String, RunFacts> = run_db_blocking(move || async move {
            let mut facts = HashMap::new();
            for run_id in run_ids {
                match run_facts(&dbs, &run_id).await {
                    Ok(found) => {
                        facts.insert(run_id, found);
                    }
                    Err(error) => log::debug!("model sessions: no run facts for {run_id}: {error}"),
                }
            }
            Ok(facts)
        })
        .unwrap_or_default();

        for view in &mut sessions {
            let found = facts.remove(&view.run_id).unwrap_or_default();
            view.cpu_priority = view.pid.and_then(cairn_platform::priority::of_process);
            view.session_id = found.session_id;
            view.node_uri = found.node_uri;
            view.started_at = found.started_at;
        }
        sessions.sort_by(|a, b| {
            a.started_at
                .cmp(&b.started_at)
                .then_with(|| a.run_id.cmp(&b.run_id))
        });
        sessions
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::backends::{AgentPermissions, SessionConfig, SessionStart};
    use crate::credentials::{
        ApiProvider, ClaudeAuth, CodexAuth, CustomModelPolicy, CustomProtocol, CustomSampling,
        ProviderAuth,
    };
    use crate::models::{Fence, Model, UpdateSettings};
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::identity::UserIdentity;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use cairn_models::interface::session::{Cli, CodexModels, SessionError, SessionHost};
    use cairn_models::types::catalog::{claude_models, DiscoveredModel, ProviderModelCatalog};
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
    use cairn_models::wire::MessageContent;
    use std::sync::Arc;

    pub const API_KEY_SECRET: &str = "sk-ant-secret-api-key-value";

    pub const OAUTH_SECRET: &str = "oauth-secret-token-value";

    pub const HEADER_SECRET: &str = "tenant-secret-header-value";

    pub const CUSTOM_KEY_SECRET: &str = "sk-custom-secret-value";

    pub async fn seed_alias_session(orch: &Orchestrator, name: &str, model: &str, backend: &str) {
        orch.db.local.execute_script(format!(
            "INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
               VALUES ('alias-ws', 'Aliases', 1, 1);
             INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('alias-project', 'alias-ws', 'Aliases', 'ALIAS', '/tmp/alias', 1, 1);
             INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
               VALUES ('{name}-job', 'alias-project', 'running', '{model}', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('{name}-session', '{name}-job', '{backend}', 'open', 1, 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
               VALUES ('{name}-run', 'alias-project', '{name}-job', 'live', '{name}-session', 1, 1);"
        )).await.unwrap();
    }

    pub async fn bare_orchestrator() -> Orchestrator {
        bare_orchestrator_with(Arc::new(cairn_models::subscription::Unsubscribed)).await
    }

    pub async fn bare_orchestrator_with(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    ) -> Orchestrator {
        bare_orchestrator_on(subscriptions, crate::surface_testing::surface_ports()).await
    }

    pub async fn bare_orchestrator_on(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
        resources: crate::surface_ports::SurfacePorts,
    ) -> Orchestrator {
        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let db = LocalDb::open_migrated_for_test(root.join("orch.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(db_state, services, config_dir, resources)
            .subscriptions(subscriptions)
            .build()
    }

    pub async fn seeded_orchestrator() -> Orchestrator {
        seeded_orchestrator_with(Arc::new(cairn_models::subscription::Unsubscribed)).await
    }

    pub async fn seeded_orchestrator_with(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    ) -> Orchestrator {
        seeded_orchestrator_on(subscriptions, crate::surface_testing::surface_ports()).await
    }

    pub async fn seeded_orchestrator_on(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
        resources: crate::surface_ports::SurfacePorts,
    ) -> Orchestrator {
        let orch = bare_orchestrator_on(subscriptions, resources).await;
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec![
                "claude".to_string(),
                "codex".to_string(),
                "ollama".to_string(),
            ]),
            ..Default::default()
        })
        .unwrap();
        let profile = orch
            .add_account(
                ApiProvider::Anthropic,
                "Work Max".into(),
                ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap();
        orch.record_account_health(
            &profile.id,
            vec![
                window("session", ProviderUsageScope::Session, 64.0),
                window("weekly_all", ProviderUsageScope::Weekly, 30.0),
            ],
            None,
        )
        .unwrap();
        orch.add_account(
            ApiProvider::Anthropic,
            "Anthropic key".into(),
            ProviderAuth::ApiKey {
                value: API_KEY_SECRET.into(),
            },
            None,
        )
        .unwrap();
        orch.add_account(
            ApiProvider::OpenAI,
            "ChatGPT token".into(),
            ProviderAuth::OAuthToken {
                value: OAUTH_SECRET.into(),
            },
            None,
        )
        .unwrap();
        orch.add_custom_provider(
            "DGX Spark".into(),
            ProviderAuth::custom_endpoint(
                "http://10.10.10.83:8000",
                CustomProtocol::OpenAiChatCompletions,
                Some(CUSTOM_KEY_SECRET),
                &[("x-tenant".to_string(), HEADER_SECRET.to_string())],
                CustomModelPolicy::Explicit {
                    ids: vec!["qwen3.8-27b".into()],
                },
                CustomSampling::default(),
                32_768,
            )
            .unwrap(),
            None,
        )
        .unwrap();

        let mut ollama = claude_models().remove(0);
        ollama.id = "qwen3:32b".into();
        ollama.model = "qwen3:32b".into();
        ollama.display_name = "qwen3:32b".into();
        ollama.context_window = Some(40_960);
        let mut catalog = orch.model_catalog.write().unwrap();
        for (backend, models) in [("claude", claude_models()), ("ollama", vec![ollama])] {
            catalog.insert(
                backend.to_string(),
                ProviderModelCatalog {
                    backend: backend.to_string(),
                    models,
                    options: Vec::new(),
                    refreshed_at: Some(1_790_000_000),
                    error: None,
                },
            );
        }
        catalog.insert(
            "codex".to_string(),
            ProviderModelCatalog {
                backend: "codex".to_string(),
                models: Vec::<DiscoveredModel>::new(),
                options: Vec::new(),
                refreshed_at: None,
                error: Some("codex is not installed".to_string()),
            },
        );
        drop(catalog);
        orch
    }

    pub fn window(id: &str, scope: ProviderUsageScope, remaining: f64) -> ProviderUsageWindow {
        ProviderUsageWindow {
            id: id.to_string(),
            label: id.to_string(),
            scope,
            scope_target: None,
            used_percent: 100.0 - remaining,
            remaining_percent: remaining,
            resets_at: Some(i64::MAX),
            reset_at_text: None,
            window_duration_mins: None,
        }
    }

    #[doc(hidden)]
    pub const CLAUDE_KEY: &str = "sk-ant-coverage-claude-key";

    #[doc(hidden)]
    pub const CODEX_KEY: &str = "sk-coverage-codex-key";

    #[doc(hidden)]
    pub const PROJECT_DOCTRINE: &str = "Coverage project doctrine, read from the store at launch.";

    #[doc(hidden)]
    pub struct InertHost;

    impl SessionHost for InertHost {
        fn name(&self) -> &str {
            "coverage-host"
        }
        fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
            Ok(format!("/coverage/{cli:?}"))
        }
        fn spawn(
            &self,
            _config: cairn_platform::services::process::SpawnConfig,
        ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
            Err("a coverage launch must not spawn a process".to_string())
        }
        fn place_file(&self, dir: &str, name: &str, _contents: &[u8]) -> Result<String, String> {
            Ok(format!("{dir}/{name}"))
        }
        fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
            match models {
                CodexModels::Refresh { login: Some(_) } => Ok("/coverage/codex-home".to_string()),
                _ => Err(SessionError::Setup(
                    "Codex did not produce a model catalog for hardening".to_string(),
                )),
            }
        }
    }

    #[doc(hidden)]
    pub fn identity() -> UserIdentity {
        UserIdentity {
            user_id: "coverage-user".into(),
            email: "coverage@example.com".into(),
            name: "Coverage".into(),
            claude_auth: Some(ClaudeAuth::ApiKey(CLAUDE_KEY.into())),
            codex_auth: Some(CodexAuth::ApiKey(CODEX_KEY.into())),
            github_token: None,
        }
    }

    #[doc(hidden)]
    pub fn config(run_id: &str, session_id: &str, model: &str, ephemeral: bool) -> SessionConfig {
        SessionConfig {
            run_id: run_id.to_string(),
            working_dir: "/tmp".to_string(),
            project_id: "project-coverage".to_string(),
            project_key: "COVERAGE".to_string(),
            prompt: "hi".to_string(),
            goal_objective: None,
            clear_native_goal: false,
            message_content: MessageContent::text("hi"),
            opening_author: cairn_models::interface::session::InputAuthor::Operator,
            system_prompt_content: None,
            system_prompt_dynamic_tail: None,
            project_instructions: Some(PROJECT_DOCTRINE.to_string()),
            model: Some(Model::new(model)),
            session_start: SessionStart::New {
                session_id: session_id.to_string(),
            },
            mcp: crate::config::mcp_setup::stdio_attachment(
                "cairn-cmd",
                3849,
                None,
                "dev",
                None,
                "standard",
            ),
            mcp_bearer: Some(
                crate::callback::run_bearer::RunBearerBook::default()
                    .mint(
                        run_id,
                        "cairn://p/COVERAGE/1/1/builder",
                        crate::callback::run_bearer::audience_for_host("127.0.0.1"),
                    )
                    .unwrap(),
            ),
            home_uri: "cairn://p/COVERAGE/1/1/builder".to_string(),
            max_thinking_tokens: None,
            reasoning_effort: None,
            service_tier: None,
            permissions: AgentPermissions::new(Fence::Allow),
            bidirectional: true,
            identity: Some(identity()),
            account_id: None,
            output_schema: None,
            prompt_profile: Default::default(),
            prepared_turn: None,
            is_ephemeral_call: ephemeral,
            held_at_gate: false,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;

    use crate::models::UpdateSettings;

    use cairn_models::types::catalog::{claude_models, ProviderModelCatalog};

    fn json<T: serde::Serialize>(value: &T) -> serde_json::Value {
        serde_json::to_value(value).unwrap()
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_facet_reads_exactly_what_the_providers_page_reads() {
        let orch = seeded_orchestrator().await;
        let scope = ModelScope::workspace();
        let catalog = orch.catalog(&scope).unwrap();

        let enabled = orch.enabled_providers();
        assert!(enabled.iter().any(|key| key.starts_with("custom:")));
        let installed: Vec<&str> = catalog
            .installed()
            .map(|provider| provider.descriptor.key.as_ref())
            .collect();
        assert_eq!(
            installed,
            enabled.iter().map(String::as_str).collect::<Vec<_>>()
        );
        let page_catalog = orch.provider_catalog();
        for provider in &catalog.providers {
            let page = page_catalog
                .iter()
                .find(|entry| entry.key == provider.descriptor.key)
                .expect("every provider comes from the page's catalog");
            assert_eq!(json(&provider.descriptor), json(page));
        }
        assert_eq!(catalog.providers.len(), page_catalog.len());

        let listing = orch.catalog_listing(&scope, None).unwrap();
        assert_eq!(listing.providers.len(), catalog.providers.len());
        let ids = |found: Option<&ProviderModelCatalog>| {
            found.map(|found| {
                found
                    .models
                    .iter()
                    .map(|model| model.id.clone())
                    .collect::<Vec<_>>()
            })
        };
        for (listed, provider) in listing.providers.iter().zip(&catalog.providers) {
            assert_eq!(listed.descriptor.key, provider.descriptor.key);
            assert_eq!(ids(listed.catalog.as_ref()), ids(provider.models.as_ref()));
        }
        let codex = catalog
            .installed()
            .find(|provider| provider.descriptor.key == "codex")
            .unwrap();
        assert!(!codex.serves(
            cairn_models::image::codex::CODEX_IMAGE_MODEL,
            cairn_models::types::catalog::VerbKind::Session
        ));

        assert_eq!(
            json(&orch.accounts(&scope).unwrap()),
            json(&orch.list_accounts(None))
        );
        let usage = orch.usage(&scope, None).unwrap();
        let page_usage: Vec<ProviderPoolSnapshot> = enabled
            .iter()
            .map(|key| orch.provider_usage_pool(key, None))
            .collect();
        assert_eq!(json(&usage), json(&page_usage));
        let claude_pool = orch.usage(&scope, Some("claude")).unwrap();
        assert_eq!(claude_pool[0].families[0].remaining_percent, 64.0);
        assert!(orch.usage(&scope, Some("openrouter")).is_err());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_installed_key_this_build_cannot_place_keeps_its_place() {
        let orch = seeded_orchestrator().await;
        let mut enabled = orch.enabled_providers();
        enabled.push("custom:acc_gone".to_string());
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(enabled),
            ..Default::default()
        })
        .unwrap();
        let catalog = orch.catalog(&ModelScope::workspace()).unwrap();
        let gone = catalog
            .installed()
            .find(|provider| provider.descriptor.key == "custom:acc_gone")
            .expect("kept");
        assert_eq!(gone.descriptor.display_name, "custom:acc_gone");
        assert!(gone.descriptor.setup_requirement.contains("remove it"));
        assert!(gone.models.is_none());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_workspace_with_no_providers_refuses_launches_and_installs() {
        let orch = bare_orchestrator().await;
        std::fs::write(
            cairn_config::settings::get_settings_path(&orch.config_dir),
            "enabledProviders: []\n",
        )
        .unwrap();
        assert!(orch.enabled_providers().is_empty());

        assert!(orch
            .preview_selection(None, None, catalog::VerbKind::Session)
            .record
            .is_err());
        assert!(orch
            .select_for_agent(
                "no-project",
                None,
                &[],
                crate::execution::model_selection::SelectionSubject::default(),
            )
            .is_err());

        for backend in ["claude", "codex", "agy"] {
            let refused = orch.install_managed_cli(backend).unwrap_err();
            assert!(refused.starts_with("Add "), "{backend}: {refused}");
        }
        assert!(orch.install_managed_cli("openrouter").is_err());
        assert!(!orch.cancel_managed_install("claude").unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_live_process_means_no_sessions() {
        let orch = bare_orchestrator().await;
        assert!(orch.sessions().is_empty());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_catalog_listing_says_what_each_model_serves_as_its_golden() {
        use cairn_models::types::catalog::{ServedVerb, VerbKind, Wire};
        let orch = bare_orchestrator().await;
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(vec![
                "claude".to_string(),
                "codex".to_string(),
                "opencode-go".to_string(),
            ]),
            ..Default::default()
        })
        .unwrap();
        let named = |id: &str, serves: Option<Vec<ServedVerb>>| {
            let mut model = claude_models().remove(0);
            model.id = id.to_string();
            model.model = id.to_string();
            model.display_name = id.to_string();
            model.serves = serves;
            model
        };
        for (backend, models) in [
            (
                "codex",
                vec![
                    cairn_models::image::codex::discovered_model(),
                    named("gpt-5.5", None),
                ],
            ),
            (
                "opencode-go",
                vec![
                    named("glm-unpublished", None),
                    named(
                        "kimi-k3",
                        Some(ServedVerb::conversation(Wire::OpenAiChatCompletions)),
                    ),
                ],
            ),
        ] {
            orch.seed_model_catalog_for_test(ProviderModelCatalog {
                backend: backend.to_string(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1_790_000_000),
                error: None,
            });
        }

        let listing = orch
            .catalog_listing(&ModelScope::workspace(), None)
            .unwrap();
        let view: Vec<ProviderModelCatalog> = listing
            .providers
            .iter()
            .filter(|provider| matches!(provider.descriptor.key.as_ref(), "codex" | "opencode-go"))
            .filter_map(|provider| provider.catalog.clone())
            .collect();
        let serves = |backend: &str, model: &str| -> Vec<VerbKind> {
            let mut kinds: Vec<VerbKind> = Vec::new();
            let found = view
                .iter()
                .find(|entry| entry.backend == backend)
                .unwrap()
                .models
                .iter()
                .find(|entry| entry.model == model)
                .unwrap();
            for served in found.serves.as_deref().expect("always resolved") {
                if !kinds.contains(&served.verb.kind()) {
                    kinds.push(served.verb.kind());
                }
            }
            kinds
        };
        assert_eq!(
            serves("codex", cairn_models::image::codex::CODEX_IMAGE_MODEL),
            [VerbKind::Image]
        );
        assert_eq!(
            serves("codex", "gpt-5.5"),
            [VerbKind::Complete, VerbKind::Session]
        );
        assert!(serves("opencode-go", "glm-unpublished").is_empty());
        assert_eq!(
            serves("opencode-go", "kimi-k3"),
            [VerbKind::Complete, VerbKind::Session]
        );
        for entry in &view {
            let provider = orch.catalog_provider(&entry.backend, None);
            for model in &entry.models {
                let verbs = serves(&entry.backend, &model.model);
                for verb in VerbKind::ALL {
                    assert_eq!(
                        verbs.contains(&verb),
                        provider.serves(&model.model, verb),
                        "{} {verb}",
                        model.model
                    );
                }
            }
        }

        let rendered = serde_json::to_string_pretty(&view).unwrap() + "\n";
        crate::backends::assert_golden_file(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/orchestrator/fixtures/catalog_listing.json"
            ),
            &rendered,
        );
    }
}
