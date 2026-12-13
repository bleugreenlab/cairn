//! The orchestrator's answer to the cairn-models facet's read side.
//!
//! Every method is composed from the same orchestrator functions the Settings →
//! Providers page calls: `provider_catalog` (the page's provider tabs and
//! Add-provider list), the discovered `model_catalog`, `list_accounts`,
//! and `provider_usage_pool` (the provider card). So `cairn://models/*` shows
//! what the page shows by construction,
//! and the parity tests below pin it.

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
use crate::db::DbState;
use crate::storage::RowExt;

/// The cairn-models facet's launch side as this orchestrator uses it.
///
/// Every HTTP token request goes through `complete`; every image drawn over
/// HTTP through `images`, and every utterance through `speech`; every Claude
/// process is opened by `claude`, and every Codex app-server and thread by
/// `codex`, on `host`. The builder installs the implementations that
/// reach providers, with sessions on this machine; a test replaces them to
/// observe or script every launch without touching a network or a CLI.
///
/// A test builds one by struct update from a real runtime, naming only the
/// fields it replaces (`ModelRuntime { complete, ..orch.models_runtime().clone() }`),
/// never as a full literal: a full literal stops compiling whenever a field
/// is added. `model_runtime_literals_fill_the_rest_by_struct_update` holds
/// the crate to this.
#[derive(Clone)]
pub struct ModelRuntime {
    pub complete: Arc<dyn Complete>,
    /// The HTTP image wires. Codex's image offer draws on a pooled
    /// app-server instead, through a transport built per call.
    pub images: Arc<dyn ImageTransport>,
    pub speech: Arc<dyn SpeechTransport>,
    pub claude: Arc<dyn SessionProvider>,
    pub codex: Arc<dyn CodexSessionProvider>,
    /// Every Antigravity (`agy`) process.
    pub agy: Arc<dyn SessionProvider>,
    /// Where session processes run.
    pub host: Arc<dyn SessionHost>,
    /// The CLIs the local host launches (Codex, Claude Code and agy),
    /// installed on the operator's choice and kept on their published pins.
    pub managed: ManagedTools,
    /// Every outside client's request the served API relays.
    pub relay: Arc<dyn cairn_models::interface::relay::Relay>,
    /// OpenRouter's zero-data-retention list, which admits a call that
    /// requires zero retention on an OpenRouter model.
    pub openrouter_zdr: Arc<cairn_models::openrouter::ZdrDirectory>,
}

impl Orchestrator {
    /// What a call on `model` at `provider` cost and where that figure came
    /// from: the provider's own when `usage` carries it, else `usage` priced
    /// at the catalog's list price for the offer, else nothing.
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
    /// The implementations that reach providers, with sessions run as
    /// children of this runner from the CLIs `managed` installs.
    pub(crate) fn local(
        process: Arc<dyn crate::services::ProcessSpawner>,
        managed: ManagedTools,
    ) -> Self {
        Self {
            complete: Arc::new(HttpComplete),
            images: Arc::new(HttpImages),
            speech: Arc::new(HttpSpeech),
            claude: Arc::new(ClaudeCli),
            codex: Arc::new(CodexAppServer),
            agy: Arc::new(cairn_models::session::agy::AgyCli),
            host: Arc::new(cairn_models::session::local::LocalSessionHost::new(
                process,
                crate::backends::codex::cairn_codex_home(),
                managed.clone(),
            )),
            managed,
            relay: Arc::new(HttpComplete),
            openrouter_zdr: Arc::new(cairn_models::openrouter::ZdrDirectory::http()),
        }
    }
}

/// Exit reason for an idle provider process retired because its managed CLI
/// was replaced.
pub(crate) const MANAGED_CLI_SWAP_EXIT_REASON: &str = "managed_cli_swap";

/// The managed `cli` on the session host for the run `run_id`.
///
/// Never installs it. While an install the operator started is still
/// landing, the launch waits on it, and the run's transcript is told once
/// where the install stands; with nothing installed and no install running,
/// the launch is refused as not installed. A launch that is
/// stopped meanwhile (its run settled, or its admission claim lost) stops
/// waiting at once, and one that waited is checked again before anything is
/// spawned, so stopped work never reaches the provider. A refusal (the
/// install's own text, naming the manual route) is written to the transcript
/// once. Never a CLI found on the `PATH`.
pub(crate) fn resolve_managed_cli(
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

/// The managed CLI a provider runs on, by backend key: Claude Code for
/// `claude`, Codex for `codex`, agy for `agy`. Every other provider has none.
pub fn managed_cli_backend(backend: &str) -> Option<ManagedCli> {
    match backend {
        "claude" => Some(ManagedCli::Claude),
        "codex" => Some(ManagedCli::Codex),
        crate::backends::agy::AGY_BACKEND_KEY => Some(ManagedCli::Agy),
        _ => None,
    }
}

/// One of the CLIs Cairn installs and keeps on a pin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedCli {
    Claude,
    Codex,
    Agy,
}

impl ManagedCli {
    pub const ALL: [ManagedCli; 3] = [ManagedCli::Claude, ManagedCli::Codex, ManagedCli::Agy];

    /// The provider that runs on it.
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
    /// Keep every managed CLI with a release on disk on its published pin:
    /// each tool once now, then every [`UPDATE_INTERVAL`]. A release on disk
    /// is the operator's consent, so it is kept current whether or not its
    /// provider is still enabled; a tool with none is never installed here,
    /// only by [`Self::install_managed_cli`]. Each tool follows on its own
    /// task, so one tool's update waiting out a network fault never holds
    /// another's. Running sessions finish on the release they started with.
    ///
    /// When `shutdown` turns true (or its sender goes away), every tool is
    /// told to stop: an install retrying past a network fault ends at its
    /// next wait, and launches waiting on it return.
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

    /// Install `backend`'s managed CLI now, on the operator's explicit
    /// choice, forgetting any refusal that stands for its pin. The install
    /// runs in the background; its status reports progress, and
    /// [`Self::cancel_managed_install`] stops it. Refused for a provider this
    /// workspace has not added, for one with no managed CLI, and on a host
    /// the publisher ships no package for.
    pub fn install_managed_cli(&self, backend: &str) -> Result<(), String> {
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
        let tool = cli.tool(&self.models_runtime().managed).clone();
        tool.check_supported().map_err(|error| error.to_string())?;
        tool.forget_refusal();
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let name = tool.spec().name;
            let outcome = tokio::task::spawn_blocking(move || tool.retry_if_idle()).await;
            orch.settle_managed_outcome(cli, name, outcome);
        });
        Ok(())
    }

    /// Whether `backend` can run on this host at all: a provider whose CLI
    /// Cairn installs needs a package published for this platform, and its
    /// backend's own platform check to pass (agy has no Windows build). Every
    /// other provider can.
    pub fn provider_available_on_host(&self, backend: &str) -> bool {
        let Some(cli) = managed_cli_backend(backend) else {
            return true;
        };
        cli.tool(&self.models_runtime().managed).supported()
            && crate::backends::backend_for_name(Some(backend))
                .is_available()
                .is_ok()
    }

    /// Stop `backend`'s install in progress, if there is one. Nothing is left
    /// installed and nothing restarts it.
    pub fn cancel_managed_install(&self, backend: &str) -> Result<bool, String> {
        let cli = managed_cli_backend(backend)
            .ok_or_else(|| format!("{backend} has no CLI for Cairn to install"))?;
        Ok(cli.tool(&self.models_runtime().managed).cancel())
    }

    /// Update `cli` to its pin if a release of it is on disk.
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
            // The tool logs and records the refusal; its status reports it.
            Ok(Some(Err(_))) => {}
            Err(error) => log::warn!("managed {name}: the update task failed: {error}"),
        }
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "managed_cli", "backend": cli.backend()}),
        );
    }

    /// What a newly active release changes, per tool.
    fn on_managed_swap(&self, cli: ManagedCli, version: &str) {
        let cli = match cli {
            ManagedCli::Claude => Cli::Claude,
            ManagedCli::Codex => Cli::Codex,
            // A running agy keeps the release it started on, which pruning
            // keeps; the next launch resolves the new one.
            ManagedCli::Agy => return,
        };
        match cli {
            // Pooled app-servers on the old release retire; the catalog is
            // the new release's.
            Cli::Codex => {
                self.codex_pool.retire_versions_except(version);
                self.spawn_model_catalog_refresh();
            }
            // Every warm Claude process predates the swap. Each one still
            // idle is retired (provider only: its job's terminals keep
            // running), so the next session starts on the new release; one a
            // launch or resume holds is left alone, and a session mid-turn
            // finishes on the release it started with, which pruning keeps.
            // The catalog is refreshed because a first install is what makes
            // a signed-in profile's models visible.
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

/// What the database knows about a live run: which session it is, when it
/// started, and the node it belongs to. The provider, account, and backend
/// session id come from the live handle's launch facts instead.
#[derive(Default)]
struct RunFacts {
    session_id: Option<String>,
    started_at: Option<i64>,
    node_uri: Option<String>,
}

async fn run_facts(dbs: &DbState, run_id: &str) -> Result<RunFacts, String> {
    let db = crate::execution::routing::owning_db_for_run(dbs, run_id)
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
        Some(job_id) => crate::jobs::queries::home_uri_for_job(&db, &job_id)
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
    /// What provider `key` serves for any model it routes in `project_id`'s
    /// scope. A key this build does not ship serves nothing, rather than
    /// whatever the backend fallback would claim.
    pub(crate) fn provider_serves(&self, key: &str, project_id: Option<&str>) -> Vec<ServedVerb> {
        if !catalog::is_supported(key) {
            return Vec::new();
        }
        crate::backends::backend_for_name(Some(key)).serves(self, project_id)
    }

    /// Provider `key` as the catalog sees it in `project_id`'s scope: the one
    /// record the launch doors, the pickers, and the frontend's resolved
    /// serves all ask, so none of them can disagree about what a model
    /// serves.
    ///
    /// It is built whether or not the workspace installed `key` (`installed`
    /// says which), because a session can launch on a provider the workspace
    /// has not installed; installation policy is enforced elsewhere.
    pub(crate) fn catalog_provider(&self, key: &str, project_id: Option<&str>) -> CatalogProvider {
        self.provider_record(
            key,
            project_id,
            &self.provider_catalog(),
            self.provider_installed(key),
        )
    }

    /// The providers that serve this workspace: the ones it installed, then
    /// Cairn inference whenever its deployments serve a model, which is what
    /// installs a built-in provider.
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

    /// Whether `key`'s last discovery found any model.
    fn serves_any(&self, key: &str) -> bool {
        self.model_catalog
            .read()
            .ok()
            .and_then(|catalog| catalog.get(key).map(|entry| !entry.models.is_empty()))
            .unwrap_or(false)
    }

    /// Rediscover `backend`'s models and answer with that provider as the
    /// workspace's [`Models::catalog_listing`] lists it, unnarrowed.
    pub async fn refresh_catalog_listing(&self, backend: &str) -> Result<ListedProvider, String> {
        let refreshed = self.run_provider_model_catalog_refresh(backend).await?;
        Ok(self.catalog_provider(&refreshed.backend, None).listed(None))
    }

    /// What discovery last found for `key`, with every model its backend
    /// declares itself ([`crate::backends::AgentBackend::declared_models`])
    /// added when discovery has not run, failed, or left it out. A declared
    /// model is never mistaken for an unlisted one.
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
        // What the process registry knows; the database facts are filled in
        // below, after the registry lock is released.
        let mut sessions: Vec<SessionView> = match self.process_state.processes.lock() {
            Ok(processes) => processes
                .iter()
                .map(|(run_id, handle)| SessionView {
                    session_id: None,
                    run_id: run_id.clone(),
                    node_uri: None,
                    // The launch's own facts. A handle without them (one no
                    // launch registered) and without a backend is Claude's,
                    // by the registry's own convention.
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

/// Fixtures this module's tests share with other modules' and crates' tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::credentials::{
        ApiProvider, CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth,
    };
    use crate::db::DbState;
    use crate::models::UpdateSettings;
    use crate::orchestrator::OrchestratorBuilder;
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::{LocalDb, SearchIndex};
    use cairn_models::types::catalog::{claude_models, DiscoveredModel, ProviderModelCatalog};
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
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

    /// [`bare_orchestrator`] with `subscriptions` installed.
    ///
    /// Pins the process's scratch root first: a response or a Codex server this
    /// orchestrator starts provisions its working directory there, which must
    /// not be the machine's real Cairn scratch on any entry point.
    pub async fn bare_orchestrator_with(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    ) -> Orchestrator {
        bare_orchestrator_on(subscriptions, crate::resource_support::testing::port()).await
    }

    /// [`bare_orchestrator_with`] answering resources through `resources`.
    pub async fn bare_orchestrator_on(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
        resources: Arc<dyn crate::resource_support::port::ResourcePort>,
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

    /// Shipped and custom providers, a discovered catalog, and managed,
    /// API-key, OAuth and custom-endpoint accounts, one with measured windows.
    /// Every secret value it stores is one of the constants above.
    pub async fn seeded_orchestrator() -> Orchestrator {
        seeded_orchestrator_with(Arc::new(cairn_models::subscription::Unsubscribed)).await
    }

    /// [`seeded_orchestrator`] with `subscriptions` installed.
    pub async fn seeded_orchestrator_with(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    ) -> Orchestrator {
        seeded_orchestrator_on(subscriptions, crate::resource_support::testing::port()).await
    }

    /// [`seeded_orchestrator_with`] answering resources through `resources`.
    pub async fn seeded_orchestrator_on(
        subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
        resources: Arc<dyn crate::resource_support::port::ResourcePort>,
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
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;

    use crate::models::UpdateSettings;

    use cairn_models::types::catalog::{claude_models, ProviderModelCatalog};

    /// Every `ModelRuntime` struct expression in this crate, outside the
    /// constructors that build it with `Self`, ends in `..` and fills the
    /// fields it does not name from a real runtime, so adding a field breaks
    /// no test.
    #[test]
    fn model_runtime_literals_fill_the_rest_by_struct_update() {
        // Split so this test's own source holds no match.
        let needle = concat!("ModelRuntime", " {");
        let mut full = Vec::new();
        let mut dirs = vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                    continue;
                }
                if path.extension() != Some(std::ffi::OsStr::new("rs")) {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                for (at, _) in text.match_indices(needle) {
                    let lead = &text[text[..at].rfind('\n').map_or(0, |i| i + 1)..at];
                    // The definition, its impl, a signature returning it, a comment.
                    if lead.contains("struct ")
                        || lead.contains("impl ")
                        || lead.contains("->")
                        || lead.trim_start().starts_with("//")
                    {
                        continue;
                    }
                    if !fills_the_rest(&text[at + needle.len()..]) {
                        let line = text[..at].matches('\n').count() + 1;
                        full.push(format!("{}:{line}", path.display()));
                    }
                }
            }
        }
        assert!(
            full.is_empty(),
            "full ModelRuntime literals; name only the fields the test replaces and fill \
             the rest with `..orch.models_runtime().clone()`: {full:?}"
        );
    }
    /// Whether the struct body `rest` opens (just past its `{`) has a `..`
    /// line at its own depth before it closes.
    fn fills_the_rest(rest: &str) -> bool {
        let mut depth = 0i32;
        for line in rest.lines() {
            if depth == 0 && line.trim_start().starts_with("..") {
                return true;
            }
            for c in line.chars() {
                match c {
                    '{' | '(' | '[' => depth += 1,
                    '}' | ')' | ']' => {
                        depth -= 1;
                        if depth < 0 {
                            return false;
                        }
                    }
                    _ => {}
                }
            }
        }
        false
    }
    fn json<T: serde::Serialize>(value: &T) -> serde_json::Value {
        serde_json::to_value(value).unwrap()
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_facet_reads_exactly_what_the_providers_page_reads() {
        let orch = seeded_orchestrator().await;
        let scope = ModelScope::workspace();
        let catalog = orch.catalog(&scope).unwrap();

        // Installed providers: the page's tabs, in its order, described by the
        // same catalog the page fetches.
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
        // Not installed: the Add-provider list is every other catalog entry.
        assert_eq!(catalog.providers.len(), page_catalog.len());

        // Models: what the app's pages read (`get_catalog_listing`) is the
        // catalog's own discovery, entry for entry, a backend's own declared
        // models included.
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
        // Codex's discovery failed here, and its image offer is still known.
        let codex = catalog
            .installed()
            .find(|provider| provider.descriptor.key == "codex")
            .unwrap();
        assert!(!codex.serves(
            cairn_models::image::codex::CODEX_IMAGE_MODEL,
            cairn_models::types::catalog::VerbKind::Session
        ));

        // Accounts and usage: the page's commands, unchanged.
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
        // A custom provider whose account is gone: still a supported key, so
        // the workspace may keep it installed, but no catalog entry names it.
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
    /// A workspace that has added no provider runs nothing: a launch's
    /// selection refuses, naming why, rather than falling back to Claude, and
    /// no CLI can be installed for a provider it has not added.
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
    /// The frontend reads what each model serves from the catalog listing, and
    /// `packages/ui/src/models.test.ts` holds its pickers against the same
    /// golden, so the two languages cannot disagree about a model.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_catalog_listing_says_what_each_model_serves_as_its_golden() {
        use cairn_models::types::catalog::{ServedVerb, VerbKind, Wire};
        let orch = bare_orchestrator().await;
        orch.update_settings(UpdateSettings {
            // Claude stays: the default tiers are bound to it.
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
        // Every listed model agrees with the facet's own answer for its
        // provider.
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
