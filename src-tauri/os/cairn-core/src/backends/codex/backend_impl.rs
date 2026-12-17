use super::thread_params::build_resume_fallback_prompt;
use super::{CodexBackend, CODEX_BACKEND_NAME};
use crate::agent_process::process::ActiveProcess;
use crate::backends::run_state::{
    resolve_run_db, run_job_id, set_session_backend_id, transition_run_to_live,
};
use crate::credentials::CodexAuth;
use crate::credentials::RoutedProvider;
use crate::orchestrator::session::{
    assemble_prompt_segments, base_instructions_from_segments,
    developer_instructions_from_segments, insert_error_event, persist_system_prompt_event,
    select_routed_serving_identity, SelectionMode,
};
use crate::orchestrator::Orchestrator;
use cairn_models::codex::token_requests::renew_for_launch;
use cairn_models::codex::tokens::{find_codex_oauth_account_id, CodexAuthState};
use cairn_models::interface::session::{
    Cli, CodexModels, CodexNativeTools, CodexServer, CodexSpec, CodexToolScope, NativeGoal,
    ProviderSpec, Secret, SecretEnv, ServerLaunch, SessionError, SessionEvents, SessionHost,
    SessionSpec, SessionStart,
};
use cairn_models::managed::codex::CODEX;
use cairn_models::managed::ManagedToolStatus;
use cairn_models::session::codex::models::discover_codex_models;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex};

static CODEX_START_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
use cairn_models::codex::app_server::AppServerClient;
use cairn_session::backends::codex::runtime::CodexRuntime;
use std::thread;

/// A session's own app-server that no reader has taken over yet. Its router
/// holds the client, so letting go of every other handle no longer closes
/// Codex's stdin and ends the process; a launch that fails before its reader
/// runs shuts the server down instead.
struct UnclaimedServer(Option<Arc<AppServerClient>>);

/// How long a failed open waits for the server it killed to be reaped.
const REAP_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

impl UnclaimedServer {
    /// The session's reader runs: the server is the session's to stop.
    fn claim(mut self) {
        self.0 = None;
    }

    /// Stop the server and answer whether it was reaped.
    fn reap(mut self) -> bool {
        self.0
            .take()
            .is_some_and(|client| client.shutdown_and_reap(REAP_BOUND))
    }
}

impl Drop for UnclaimedServer {
    fn drop(&mut self) {
        if let Some(client) = self.0.take() {
            client.shutdown();
        }
    }
}

use super::super::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use cairn_models::types::catalog::{
    DiscoveredModel, OptionChoice, OptionKind, ProviderOptionDescriptor, ProviderOptionKey,
};

/// The managed Codex on the session host: waited for while its first
/// install lands, its refusal written to the run's transcript as-is.
fn resolve_codex_cli(
    orch: &Orchestrator,
    host: &dyn SessionHost,
    run_id: &str,
    session_id: Option<&str>,
) -> Result<String, String> {
    crate::orchestrator::models::resolve_managed_cli(orch, host, Cli::Codex, run_id, session_id)
}

/// The Codex catalog, asked of the installed managed Codex. Never installs:
/// only the operator does, and the catalog is refreshed once an install
/// lands.
pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
) -> (Vec<DiscoveredModel>, Option<String>) {
    let codex = &orch.models_runtime().managed.codex;
    let discovered = (|| {
        let Some(installed) = codex.installed() else {
            return Err(match codex.status() {
                ManagedToolStatus::Failed(refusal) => refusal,
                ManagedToolStatus::Installing { .. } => {
                    "Cairn is installing Codex; its models appear once the install finishes."
                        .to_string()
                }
                _ => "Codex is not installed. Install it in its provider section.".to_string(),
            });
        };
        let _guard = CODEX_START_LOCK
            .lock()
            .map_err(|_| "Codex start lock poisoned".to_string())?;
        let auth = orch
                .get_identity()
                .and_then(|identity| identity.codex_auth)
                .ok_or_else(|| "Codex models are not discovered yet. Sign in to Codex or add an OpenAI API key in Settings → Providers.".to_string())?;
        let (state, _) = codex_oauth_state(orch, &auth)?;
        let login = codex_login(orch, &auth, state.as_ref())?;
        let models = discover_codex_models(
            &installed.path.to_string_lossy(),
            &super::cairn_codex_home(),
            login.as_ref(),
            &HashMap::new(),
        )?;
        if models.is_empty() {
            return Err("Codex models are not discovered yet: the signed-in model/list returned no models. Retry discovery in Settings → Providers.".to_string());
        }
        Ok(models)
    })();
    match discovered {
        Ok(mut models) => {
            // Codex's own listing is its chat models; the image offer is declared
            // beside them.
            models.extend(CodexBackend.declared_models());
            (models, None)
        }
        Err(error) => (Vec::new(), Some(error)),
    }
}

/// A Codex OAuth credential's live state, and the Cairn account it belongs
/// to. `None` for an API key.
type CodexOAuth = (Option<Arc<Mutex<CodexAuthState>>>, Option<String>);

/// The live state a Codex launch signs in on, with tokens worth presenting.
///
/// The dedicated and the pooled host both build their login from this before
/// anything is spawned, so a subscription whose access token has expired, or
/// is about to, is renewed here first ([`renew_for_launch`]), and one that can
/// no longer be renewed refuses the launch with the operator's instruction
/// instead of starting Codex on dead tokens.
fn codex_oauth_state(orch: &Orchestrator, auth: &CodexAuth) -> Result<CodexOAuth, String> {
    let CodexAuth::OAuthToken(json) = auth else {
        return Ok((None, None));
    };
    let account_id = orch
        .get_credential_store()
        .and_then(|store| find_codex_oauth_account_id(&store, json));
    let state = CodexAuthState::new_for_account(orch, json, account_id.clone())
        .map_err(|e| format!("Invalid Codex OAuth tokens: {}", e))?;
    let state = Arc::new(Mutex::new(state));
    renew_for_launch(orch, orch.subscriptions(), &state)
        .map_err(|failure| failure.operator_message())?;
    Ok((Some(state), account_id))
}

/// The `account/login/start` params an app-server is signed in with. A
/// subscription's are the subscription support's to present; an API key is
/// presented as itself.
fn codex_login(
    orch: &Orchestrator,
    auth: &CodexAuth,
    oauth_state: Option<&Arc<Mutex<CodexAuthState>>>,
) -> Result<Option<Secret<serde_json::Value>>, String> {
    match (auth, oauth_state) {
        (CodexAuth::OAuthToken(_), Some(state)) => {
            let guard = state
                .lock()
                .map_err(|_| "Codex auth state lock poisoned".to_string())?;
            orch.subscriptions()
                .codex_session_login(orch, &guard)
                .map(Some)
        }
        (CodexAuth::ApiKey(key), _) => Ok(Some(Secret::new(serde_json::json!({
            "type": "apiKey",
            "apiKey": key,
        })))),
        _ => Ok(None),
    }
}

/// The tool scope every Codex thread of `config`'s session opens in, on its
/// own server or the pool. A run held at Cairn's gate gets the Cairn-only
/// thread [`CodexBackend::native_tools_removed`] answers for.
fn tool_scope(config: &SessionConfig) -> CodexToolScope {
    if config.held_at_gate {
        CodexToolScope::CairnOnly
    } else {
        CodexToolScope::Ordinary
    }
}

fn native_goal(config: &SessionConfig) -> NativeGoal {
    if config.clear_native_goal {
        NativeGoal::Clear
    } else {
        config
            .goal_objective
            .clone()
            .map_or(NativeGoal::Leave, NativeGoal::Objective)
    }
}

impl AgentBackend for CodexBackend {
    fn name(&self) -> &str {
        "Codex"
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        context_window_tokens.filter(|window| *window > 0).map_or(
            cairn_common::delivery::WINDOW_SHARE_MAX_DELIVERY_BYTES,
            |window| cairn_common::delivery::window_share_delivery_bytes(Some(window)),
        )
    }

    /// Cairn installs Codex itself, so it is available wherever OpenAI
    /// publishes a package for the host.
    fn is_available(&self) -> Result<(), String> {
        CODEX
            .host_supported()
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn serves(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Vec<cairn_models::types::catalog::ServedVerb> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        ServedVerb::conversation(Wire::CodexAppServer)
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        // Discovery runs the managed Codex, which the orchestrator owns, so it
        // routes Codex through `discover_catalog_blocking` instead.
        Err("Codex discovery requires the managed Codex CLI".to_string())
    }

    /// The image offer is the facet's, serving `image` alone, so neither a
    /// picker nor a launch door ever takes it for a session or a completion,
    /// discovered or not.
    fn declared_models(&self) -> Vec<DiscoveredModel> {
        vec![cairn_models::image::codex::discovered_model()]
    }

    fn option_descriptors(&self) -> Vec<ProviderOptionDescriptor> {
        vec![
            ProviderOptionDescriptor {
                key: ProviderOptionKey::ReasoningEffort,
                label: "Effort".to_string(),
                kind: OptionKind::Enum,
                choices: cairn_models::types::catalog::CODEX_EFFORT
                    .levels
                    .iter()
                    .copied()
                    .map(|value| OptionChoice {
                        value: value.to_string(),
                        label: value.to_string(),
                    })
                    .collect(),
                default: None,
            },
            ProviderOptionDescriptor {
                key: ProviderOptionKey::FastMode,
                label: "Fast mode".to_string(),
                kind: OptionKind::Boolean,
                choices: Vec::new(),
                default: None,
            },
        ]
    }

    /// Every thread of a run held at Cairn's gate opens Cairn-only
    /// ([`tool_scope`]), on its own server or the pool, at start, resume and
    /// fork. Cairn's Codex home removes the native shell and `apply_patch`
    /// from every thread; the Cairn-only scope also removes `view_image` and
    /// hosted web search. What such a thread is still offered (its MCP
    /// servers' tools, their resource readers, its own goal tools and
    /// `request_user_input`) reaches no machine, file or network, and the
    /// codex-contract case `cairn_only_thread_offers_only_cairn` holds the
    /// pinned Codex to exactly that list.
    fn native_tools_removed(&self) -> Result<(), String> {
        Ok(())
    }

    fn start_session(
        &self,
        mut config: SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        // A call is a lightweight thread on a shared app-server (CAIRN-2549);
        // a session is one too where it was admitted onto the pool.
        if config.is_ephemeral_call {
            return start_pooled_thread(config, orch, super::pool::AttachmentKind::OneShot, None);
        }
        // Resolve the run's owning DB ONCE (CAIRN-2208) and thread it through the
        // run-state, resume-fallback, and streaming-transcript writes below. A team
        // run lives wholly in its synced replica; routing those writes to the
        // private DB would fail the message_streams→runs foreign key. Fail-closed.
        let run_db = resolve_run_db(CODEX_BACKEND_NAME, orch, &config.run_id)?;

        // An installed replacement's prepared successor is decided here, at the
        // actual start, from the durable record rather than anything a queued
        // launch carried: the first start in the boot that rewound the thread
        // resumes it; every other start is a fresh conversation from the
        // recorded safe prefix, since the corrected message may already have
        // reached the provider once.
        // Only the unseeded resume the launch shapes for the prepared run is
        // decided here; a launch that already chose the fresh, seeded start
        // recorded that start itself and passes through untouched.
        if let Some((native, claimed)) = crate::execution::jobs::replacement::decide_native_start(
            &run_db,
            &config.run_id,
            &config.session_start,
            orch.boot_at,
        )? {
            let successor = config.session_start.session_id().to_string();
            let model = config
                .model
                .as_ref()
                .map(|model| model.as_str().to_string());
            if !claimed {
                log::warn!(
                    "replacement {} for run {}: not the first start of its rewound thread in the boot that rewound it; starting from the recorded safe prefix",
                    native.operation_id,
                    config.run_id
                );
                config.session_start = crate::backends::SessionStart::New {
                    session_id: successor.clone(),
                };
                config.prompt = format!("{}\n\n{}", native.fallback_seed, config.prompt);
                config.message_content = config.message_content.with_text(config.prompt.clone());
            }
            crate::execution::jobs::replacement::record_native_start(
                orch,
                &native,
                CODEX_BACKEND_NAME,
                &config.run_id,
                &successor,
                model.as_deref(),
                claimed,
            )?;
        }

        if let OrdinaryStart::Pooled(ticket) = ordinary_start(orch, &config)? {
            return start_pooled_thread(config, orch, super::pool::AttachmentKind::Session, ticket);
        }

        let start_time = std::time::Instant::now();
        let session_id = Some(config.session_start.session_id().to_string());

        let runtime = orch.models_runtime();
        let codex_path = resolve_codex_cli(
            orch,
            runtime.host.as_ref(),
            &config.run_id,
            session_id.as_deref(),
        )?;
        log::debug!(
            "CodexBackend(app-server): codex_path={}, working_dir={}",
            codex_path,
            config.working_dir
        );
        log::info!(
            "[PROFILE] CodexBackend command resolved: {:?}",
            start_time.elapsed()
        );

        let mcp_bearer = config.mcp_bearer.as_ref().ok_or_else(|| {
            format!(
                "run {} has no MCP bearer to attach Cairn with",
                config.run_id
            )
        })?;
        let mcp_credential =
            crate::callback::run_bearer::mcp_credential_env(&config.mcp, mcp_bearer)?;

        let identity = config
            .identity
            .as_ref()
            .cloned()
            .or_else(|| orch.get_identity());
        let Some(codex_auth) = identity.as_ref().and_then(|i| i.codex_auth.clone()) else {
            insert_error_event(
                orch,
                &config.run_id,
                session_id.as_deref(),
                "Codex credentials not configured. Run `connect_codex_auth`.",
            );
            return Err("Missing Codex credentials".to_string());
        };
        let (oauth_state, account_id) =
            codex_oauth_state(orch, &codex_auth).inspect_err(|error| {
                insert_error_event(orch, &config.run_id, session_id.as_deref(), error);
            })?;
        let login = codex_login(orch, &codex_auth, oauth_state.as_ref())?;

        let start_guard = CODEX_START_LOCK
            .lock()
            .map_err(|_| "Codex start lock poisoned".to_string())?;
        let codex_home = runtime
            .host
            .prepare_codex_home(CodexModels::Refresh {
                login: login.as_ref(),
            })
            .map_err(String::from)?;

        let env = BTreeMap::from([
            ("CODEX_HOME".to_string(), codex_home),
            ("CAIRN_RUN_ID".to_string(), config.run_id.clone()),
            ("CAIRN_HOME_URI".to_string(), config.home_uri.clone()),
        ]);
        let secrets = match mcp_credential {
            Some((var, value)) => SecretEnv::new().with(var, value),
            None => SecretEnv::new(),
        };

        orch.collect_warm_if_needed();

        let root = orch.run_bearers.pending_root(
            &config.mcp,
            crate::callback::run_bearer::BearerScope::Run(config.run_id.clone()),
        );
        orch.start_attempts.handshake_began(&config.run_id);
        let client = runtime
            .codex
            .start_server(
                runtime.host.as_ref(),
                ServerLaunch {
                    cli_path: &codex_path,
                    cwd: &config.working_dir,
                    env: &env,
                    secrets: &secrets,
                    mcp: &crate::backends::cairn_servers(&config.mcp),
                    login: login.as_ref(),
                },
            )
            .map_err(|error| {
                if let SessionError::Spawn(reason) = &error {
                    insert_error_event(
                        orch,
                        &config.run_id,
                        session_id.as_deref(),
                        &format!("Failed to start Codex app-server: {}", reason),
                    );
                }
                error.to_string()
            })?;
        orch.run_bearers.record_root(root, server_pid(&client));
        drop(start_guard);

        // The session answers its server from here on, before its thread
        // opens: a token refresh Codex asks for while `thread/start` is
        // pending is answered as it arrives, not after the start returns,
        // by which time Codex has given up on it.
        let reader_host = CodexBackend::session_runtime(
            orch,
            &config.run_id,
            session_id.clone(),
            run_db.clone(),
            client.clone(),
            oauth_state,
            None,
        );
        let (router, events) = reader_host.own_server(client.clone());
        let unclaimed = UnclaimedServer(Some(client));

        let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
        // Assemble the uniform segment stack once, then derive Codex's two
        // payloads by slicing it: baseInstructions = cairn + workspace + project,
        // developerInstructions = agent + orientation. Sent and persisted bytes
        // are then equal by construction.
        let prompt_segments = assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
            workspace_instructions.as_deref(),
            config.project_instructions.as_deref(),
            config.system_prompt_content.as_deref(),
            config.system_prompt_dynamic_tail.as_deref(),
        );

        // A resumed or forked thread that is gone is rebuilt from Cairn's
        // transcript; the first turn then carries that transcript before the
        // latest message.
        let resume_fallback = {
            let run_db = run_db.clone();
            let start = config.session_start.clone();
            let prompt = config.prompt.clone();
            Box::new(move || build_resume_fallback_prompt(&run_db, &start, &prompt))
                as Box<dyn FnMut() -> Option<String> + Send>
        };
        let spec = SessionSpec {
            start: config.session_start.clone(),
            model: config.model.as_ref().map(|model| model.to_string()),
            effort: config.reasoning_effort.clone(),
            approval: crate::backends::approval_mode(config.permissions.fence),
            output_schema: config.output_schema.clone(),
            cwd: config.working_dir.clone(),
            env: BTreeMap::new(),
            mcp: Some(crate::backends::cairn_servers(&config.mcp)),
            secrets: SecretEnv::new(),
            account_id,
            provider: ProviderSpec::Codex(CodexSpec {
                server: CodexServer::Dedicated { router, events },
                base_instructions: base_instructions_from_segments(&prompt_segments),
                developer_instructions: developer_instructions_from_segments(&prompt_segments),
                service_tier: config.service_tier.clone(),
                native_goal: native_goal(&config),
                native_tools: CodexNativeTools::None,
                tool_scope: tool_scope(&config),
                resume_fallback: Some(resume_fallback),
            }),
        };
        let launched = match runtime.codex.open(runtime.host.as_ref(), spec) {
            Ok(launched) => launched,
            Err(error) => {
                if let SessionError::McpUnavailable(reason) = &error {
                    insert_error_event(orch, &config.run_id, session_id.as_deref(), reason);
                }
                if let SessionError::HandshakeTimeout { .. } = &error {
                    let reaped = unclaimed.reap();
                    orch.start_attempts
                        .handshake_timed_out(&config.run_id, reaped);
                }
                return Err(error.to_string());
            }
        };
        let thread_id = launched
            .facts
            .backend_session_id
            .clone()
            .ok_or_else(|| "Codex opened a thread without an id".to_string())?;

        // Store only a verified Codex thread_id as the session's backend resume handle.
        if let Some(ref sid) = session_id {
            let _ = set_session_backend_id(CODEX_BACKEND_NAME, &run_db, sid, &thread_id);
        }

        persist_system_prompt_event(
            orch,
            &config.run_id,
            session_id.as_deref(),
            "codex",
            &prompt_segments,
        );

        let mut control = launched.control;
        super::apply_goal_intent_at_launch(
            orch,
            &config.run_id,
            &native_goal(&config),
            control.as_mut(),
        )?;
        orch.start_attempts.delivering_input(&config.run_id);
        control.open_turn(
            &config.message_content.with_text(config.prompt.clone()),
            config.opening_author,
        )?;
        crate::backends::rewind_checkpoint::bind_delivered_turn(
            &run_db,
            &config.run_id,
            None,
            control.delivery_receipt(),
        );

        // Transition run to Running AFTER successful spawn (sets started_at accurately)
        if let Err(e) = transition_run_to_live(CODEX_BACKEND_NAME, orch, &run_db, &config.run_id) {
            log::warn!("Failed to transition codex run to running: {}", e);
            // The job is already Running: the cold start's compare-and-set or the
            // resume's `transition_job_to_running` wrote it before the spawn.
        }

        let SessionEvents::CodexAppServer {
            notifications: Some(notification_rx),
            current_turn,
            ..
        } = launched.events
        else {
            return Err("a dedicated Codex thread opened without its notifications".to_string());
        };

        let process_job_id: Option<String> =
            run_job_id(CODEX_BACKEND_NAME, &run_db, &config.run_id);
        {
            let mut active_process = ActiveProcess::new(
                launched.process,
                Arc::new(Mutex::new(Some(control))),
                session_id.clone(),
                process_job_id,
            );
            active_process.backend = Some("codex".to_string());
            active_process.model = config.model.as_ref().map(|m| m.as_str().to_string());
            active_process.account_id = config.account_id.clone();
            crate::backends::run_state::record_run_account(
                CODEX_BACKEND_NAME,
                &run_db,
                &config.run_id,
                config.account_id.as_deref(),
            );
            active_process.facts = Some(launched.facts);
            orch.process_state
                .register_process(config.run_id.clone(), active_process)?;
        }

        let run_id = config.run_id.clone();
        let emitter = orch.services.emitter.clone();
        // Use the Cairn UUID for event storage, not the Codex thread_id
        let event_session_id = session_id;
        let reader_identity = orch
            .process_state
            .capture_process_identity(&run_id)
            .ok_or_else(|| "Codex reader lost its process before spawning".to_string())?;
        thread::spawn(move || {
            CodexRuntime::reader_thread_app_server(
                &reader_host,
                &emitter,
                &run_id,
                event_session_id,
                notification_rx,
                current_turn,
                "codex".to_string(),
                run_db,
                false,
                reader_identity,
            );
        });
        unclaimed.claim();

        log::info!(
            "[PROFILE] CodexBackend(app-server)::start_session returning: {:?}",
            start_time.elapsed()
        );
        Ok(())
    }

    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<(), String> {
        codex_response_availability(orch, project_id, None)
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        codex_response_availability(orch, project_id, Some(model))
    }

    /// One tool-free turn on a pooled app-server signed in as the account
    /// routing chose. The thread is ephemeral and bound to no run.
    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        use crate::backends::one_shot::{
            instructions, map_one_shot_error, map_open_error, one_shot_timeout,
            response_scratch_dir,
        };
        use cairn_models::interface::session::ApprovalMode;
        use cairn_models::session::one_shot::await_one_shot;
        use cairn_models::wire::MessageContent;

        if request.messages.is_empty() {
            return Err(CompletionError::InvalidRequest(
                "at least one message is required".to_string(),
            )
            .into());
        }
        let selection = select_routed_serving_identity(
            orch,
            RoutedProvider::Codex,
            request.project_id.as_deref(),
            Some(&request.model),
            SelectionMode::Serve,
        )
        .map_err(CompletionError::Upstream)?;
        // From here on the call runs on the routed account, so a failure names
        // it.
        let account_id = selection.account_id.clone();
        let serve = || -> Result<CompletionOutcome, CompletionError> {
            let codex_auth = selection.identity.codex_auth.as_ref().ok_or_else(|| {
                CompletionError::Upstream(crate::backends::codex::NO_CODEX_CREDENTIAL.to_string())
            })?;
            let (server, ticket, _) =
                acquire_shard(orch, codex_auth, None).map_err(CompletionError::Upstream)?;
            let scratch = response_scratch_dir()?;
            let extras = request.options.clone();
            let spec = SessionSpec {
                start: SessionStart::New {
                    session_id: uuid::Uuid::new_v4().to_string(),
                },
                model: Some(request.model.clone()),
                effort: extras.reasoning_effort,
                approval: ApprovalMode::Deny,
                output_schema: request.output_schema.clone(),
                cwd: scratch.path(),
                env: BTreeMap::new(),
                mcp: None,
                secrets: SecretEnv::new(),
                account_id: selection.account_id.clone(),
                provider: ProviderSpec::Codex(CodexSpec {
                    server: CodexServer::Shared(server.router()),
                    base_instructions: instructions(&request),
                    developer_instructions: None,
                    service_tier: extras.service_tier,
                    native_goal: NativeGoal::Leave,
                    native_tools: CodexNativeTools::None,
                    tool_scope: CodexToolScope::Ordinary,
                    resume_fallback: None,
                }),
            };
            let started = std::time::Instant::now();
            let runtime = orch.models_runtime();
            let mut launched = runtime
                .codex
                .open(runtime.host.as_ref(), spec)
                .map_err(map_open_error)?;
            server.record_thread_start(started.elapsed());
            let thread_id = launched.facts.backend_session_id.clone().ok_or_else(|| {
                CompletionError::InvalidResponse("Codex opened a thread without an id".to_string())
            })?;
            // Routed before the turn starts, so none of its notifications are
            // dropped; the attachment lets the thread go on every exit. A
            // completion has no tools, so it binds no run.
            let SessionEvents::CodexAppServer {
                notifications: slot,
                current_turn,
                ..
            } = &mut launched.events
            else {
                return Err(CompletionError::InvalidResponse(
                    "a pooled Codex thread opened with no app-server".to_string(),
                ));
            };
            let (_attachment, notifications) = server
                .attach(
                    &thread_id,
                    ticket,
                    super::pool::AttachmentKind::OneShot,
                    None,
                    None,
                    current_turn.clone(),
                )
                .map_err(|refused| CompletionError::Upstream(refused.to_string()))?;
            *slot = Some(notifications);
            launched
                .control
                .open_turn(
                    &MessageContent::text(request.single_prompt()),
                    cairn_models::interface::session::InputAuthor::Operator,
                )
                .map_err(CompletionError::Upstream)?;
            let reply =
                await_one_shot(launched, one_shot_timeout(&request)).map_err(map_one_shot_error)?;
            let latency_ms = started.elapsed().as_millis() as u64;

            let parsed = match request.output_schema {
                Some(_) => Some(serde_json::from_str(&reply.text).map_err(|error| {
                    CompletionError::InvalidResponse(format!(
                        "Codex's answer is not the requested JSON: {error}"
                    ))
                })?),
                None => None,
            };
            Ok(CompletionOutcome {
                text: reply.text,
                reasoning: None,
                parsed,
                model: request.model,
                // Codex reports no price; a subscription's would be notional.
                usage: reply
                    .usage
                    .as_ref()
                    .map(cairn_models::usage::metered)
                    .unwrap_or_default()
                    .with_cost(None),
                latency_ms,
                account_id: selection.account_id,
            })
        };
        serve().map_err(CompletionFailure::on_account(account_id))
    }

    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::PooledSessions
    }

    fn supports_resume(&self) -> bool {
        true // app-server can resume persisted threads via thread/resume
    }

    fn supports_warm_processes(&self) -> bool {
        true // app-server stays alive after turn completion and accepts more user_input
    }

    fn ordinary_placement(
        &self,
        orch: &Orchestrator,
        identity: Option<&cairn_core_base::identity::UserIdentity>,
    ) -> Option<crate::backends::OrdinaryPlacement> {
        let host = self
            .runtime_launch_capability(&crate::backends::RuntimeLaunch {
                is_ephemeral_call: false,
                server_instance_key: None,
            })
            .ok()?
            .host_requirement;
        let auth = identity
            .cloned()
            .or_else(|| orch.get_identity())
            .and_then(|identity| identity.codex_auth);
        Some(super::placement::codex_placement(orch, auth.as_ref(), &host).into())
    }

    fn runtime_launch_capability(
        &self,
        launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        use crate::backends::{
            RuntimeClass, RuntimeHostKind, RuntimeHostRequirement, RuntimeLane,
            RuntimeLaunchCapability, RuntimeResourceClaim,
        };
        if launch.is_ephemeral_call {
            return Ok(RuntimeLaunchCapability {
                class: RuntimeClass::MultiplexedServer,
                lane: RuntimeLane::new("codex-app-server"),
                host_requirement: RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Runner),
                claim: RuntimeResourceClaim {
                    resident_process_units: 1,
                    // WHY: calls are classified before routing picks an account, so the key is
                    // absent and start_call_run starts them outside admission (docs/runtime-admission.md).
                    server_instance_key: launch.server_instance_key.clone(),
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                },
                supports_warm_reuse: true,
            });
        }
        // A session admitted onto the pool is one more stream on its server:
        // the lane charges that server's process once, however many sessions
        // share it.
        if let Some(server_instance_key) = &launch.server_instance_key {
            return Ok(RuntimeLaunchCapability {
                class: RuntimeClass::MultiplexedServer,
                lane: RuntimeLane::new("codex-session-process"),
                host_requirement: RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Runner),
                claim: RuntimeResourceClaim {
                    resident_process_units: 1,
                    server_instance_key: Some(server_instance_key.clone()),
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                },
                supports_warm_reuse: true,
            });
        }
        Ok(RuntimeLaunchCapability {
            class: RuntimeClass::DedicatedProcess,
            lane: RuntimeLane::new("codex-session-process"),
            host_requirement: RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Runner),
            claim: RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: None,
            },
            supports_warm_reuse: true,
        })
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        // Codex app-server is one long-lived pooled process; each call is a
        // lightweight `thread/start` session on it. Unbounded today.
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::PooledSessions,
            max_concurrency: None,
        }
    }
}

/// Whether a response can run on Codex in this scope: routing must find a
/// credential. No CLI probe; resolving the Codex CLI runs it.
fn codex_response_availability(
    orch: &Orchestrator,
    project_id: Option<&str>,
    model: Option<&str>,
) -> Result<(), String> {
    select_routed_serving_identity(
        orch,
        RoutedProvider::Codex,
        project_id,
        model,
        SelectionMode::Probe,
    )
    .map(|_| ())
}

/// The `cairn` MCP entry a pooled app-server is started with, built from
/// the orchestrator alone so it never depends on which caller spawned the
/// server. It carries no home: every pooled tool call is attributed by its
/// `_meta.threadId`. A pooled server serves many runs, so no one run's bearer
/// could credential it: it reaches Cairn over the stdio shim with a bearer
/// scoped to that server's own calls.
pub(super) fn pooled_mcp_attachment(orch: &Orchestrator) -> cairn_models::session::mcp::McpServer {
    crate::config::mcp_setup::runner_stdio_attachment(orch, None)
}

/// The pid of the process behind `client`, for recording its lineage root.
fn server_pid(client: &cairn_models::codex::app_server::AppServerClient) -> Option<u32> {
    client
        .child_handle()
        .lock()
        .ok()
        .and_then(|child| child.as_ref().map(|child| child.id()))
}

/// The transport that draws Codex's image offer: image worker threads on the
/// pooled app-server signed in as the ChatGPT account routing chooses for
/// `model`, exactly as a Codex completion is routed. Every non-Codex body it
/// is handed goes over HTTP.
pub(crate) fn codex_image_transport(
    orch: &Orchestrator,
    project_id: Option<&str>,
    model: &str,
) -> Result<cairn_models::image::codex::CodexImages, String> {
    let selection = select_routed_serving_identity(
        orch,
        RoutedProvider::Codex,
        project_id,
        Some(model),
        SelectionMode::Serve,
    )?;
    let codex_auth = selection
        .identity
        .codex_auth
        .as_ref()
        .ok_or_else(|| crate::backends::codex::NO_CODEX_CREDENTIAL.to_string())?;
    let (server, ticket, _) = acquire_shard(orch, codex_auth, None)?;
    Ok(cairn_models::image::codex::CodexImages {
        session_host: orch.models_runtime().host.clone(),
        server: server.router(),
        // The pooled server runs in Cairn's Codex home, where each worker
        // removes what Codex saved for its thread.
        codex_home: super::cairn_codex_home(),
        http: cairn_models::image::http::HttpImages,
        // One slot for the call, however many worker threads it opens.
        slot: Some(Box::new(ticket)),
    })
}

/// The pooled app-server one slot on `codex_auth`'s key is on, started if it
/// is a new shard, with that slot and the Cairn account the server's login
/// belongs to. The slot is `ticket`, the one admission reserved for an
/// ordinary session; every other open reserves its own here. Records
/// nothing: a caller with a run reports a failure there itself.
fn acquire_shard(
    orch: &Orchestrator,
    codex_auth: &CodexAuth,
    ticket: Option<super::pool::SlotTicket>,
) -> Result<
    (
        Arc<super::pool::PooledAppServer>,
        super::pool::SlotTicket,
        Option<String>,
    ),
    String,
> {
    let runtime = orch.models_runtime().clone();
    let (oauth_state, account_id) = codex_oauth_state(orch, codex_auth)?;
    // The release is part of the key, so after the managed Codex swaps, the
    // next call starts a server on the new release.
    let pool_key = super::placement::pool_key(orch, codex_auth);
    let mut ticket = match ticket {
        Some(ticket) if ticket.key() != pool_key => {
            return Err(
                "this session was admitted onto another pooled Codex server than its credential now names"
                    .to_string(),
            )
        }
        Some(ticket) => ticket,
        None => orch.codex_pool.reserve_slot(&pool_key),
    };
    orch.collect_warm_if_needed();

    // Get-or-start the ticket's server (spawn + initialize + login run ONCE
    // per shard, serialized by the pool's per-key init lock).
    let codex_auth = codex_auth.clone();
    let pool_key_for_record = pool_key.clone();
    let server = orch
        .codex_pool
        .start_shard(&mut ticket, move |server_id| {
            // Only a new server is refused: a slot on a running one never
            // calls this, so calls on an existing shard go on. This is the
            // one gate a provisional pooled call meets, since it starts
            // without a lease (cairn/6023).
            if let Some(floor) = orch.process_floor_refusal() {
                return Err(format!(
                    "not starting a new Codex app-server: {}",
                    floor.describe()
                ));
            }
            let codex_path = runtime.host.resolve_cli(Cli::Codex).map_err(String::from)?;
            let login = codex_login(orch, &codex_auth, oauth_state.as_ref())?;
            // The home is hardened from a model catalog, which only a refresh
            // signed in as this identity writes. The pool may be the first thing
            // on this host to start Codex (a response needs no session first),
            // so it refreshes exactly as a dedicated session does, under the
            // same lock that keeps two writers off the shared home.
            let codex_home = {
                let _home = CODEX_START_LOCK
                    .lock()
                    .map_err(|_| "Codex start lock poisoned".to_string())?;
                runtime
                    .host
                    .prepare_codex_home(CodexModels::Refresh {
                        login: login.as_ref(),
                    })
                    .map_err(String::from)?
            };
            let mcp = pooled_mcp_attachment(orch);
            let bearer = crate::callback::run_bearer::bearer_for_pool(orch, &mcp, server_id)?;
            let revoke = || {
                orch.run_bearers
                    .revoke_pool(server_id, "closed (pooled Codex server failed to start)")
            };
            let mcp_credential = crate::callback::run_bearer::mcp_credential_env(&mcp, &bearer)
                .inspect_err(|_| {
                    revoke();
                })?;
            // `CAIRN_RUN_ID` is a sentinel, not a run: every pooled tool call is
            // attributed by its `_meta.threadId`, and the server's bearer is
            // refused for a call that names no thread of its own.
            let env = BTreeMap::from([
                ("CODEX_HOME".to_string(), codex_home),
                (
                    "CAIRN_RUN_ID".to_string(),
                    crate::callback::run_bearer::POOLED_CODEX_RUN_SENTINEL.to_string(),
                ),
            ]);
            let secrets = match mcp_credential {
                Some((var, value)) => SecretEnv::new().with(var, value),
                None => SecretEnv::new(),
            };
            // The process's own residence only; each thread passes its cwd.
            let residence = cairn_common::scratch::scratch_root();
            std::fs::create_dir_all(&residence).map_err(|error| {
                revoke();
                format!("Failed to prepare {}: {error}", residence.display())
            })?;
            // The one root that speaks for several runs: each call it makes
            // must name a thread that is a live call on this server.
            let root = orch.run_bearers.pending_root(
                &mcp,
                crate::callback::run_bearer::BearerScope::CodexPool(server_id.to_string()),
            );
            let client = runtime
                .codex
                .start_server(
                    runtime.host.as_ref(),
                    ServerLaunch {
                        cli_path: &codex_path,
                        cwd: &residence.to_string_lossy(),
                        env: &env,
                        secrets: &secrets,
                        mcp: &crate::backends::cairn_servers(&mcp),
                        login: login.as_ref(),
                    },
                )
                .inspect_err(|_| {
                    revoke();
                })?;
            let pid = server_pid(&client);
            orch.run_bearers.record_root(root, pid);
            // Charged to its lane from here until its exit is confirmed.
            let record = cairn_core_base::storage::PoolServerRecord {
                server_id: server_id.to_string(),
                pool_key: pool_key_for_record.clone(),
                pid,
                start_token: pid.and_then(cairn_common::process_identity::process_start_token),
                boot_id: cairn_common::process_identity::boot_id(),
                started_at: chrono::Utc::now().timestamp(),
                exited_at: None,
            };
            // A server nobody records is charged to no lane and is out of
            // reach of orphan reconciliation, so it is never published.
            if let Err(error) = record_started_server(orch, record) {
                revoke();
                client.shutdown_and_reap(REAP_BOUND);
                return Err(format!(
                    "not publishing a Codex app-server it could not record: {error}"
                ));
            }
            Ok((client, super::pool::pool_host(orch, oauth_state)))
        })
        .map_err(|error| format!("Failed to start Codex app-server pool: {error}"))?;
    Ok((server, ticket, account_id))
}

/// Record a shared server as started, charged to its lane until its exit is
/// confirmed.
fn record_started_server(
    orch: &Orchestrator,
    record: cairn_core_base::storage::PoolServerRecord,
) -> Result<(), String> {
    cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        move || async move {
            cairn_core_base::storage::record_pool_server(&db, &record)
                .await
                .map_err(|error| error.to_string())
        }
    })
}

/// What a pooled session keeps with its attachment so its thread can be
/// resumed on a successor server if its own is lost: the login its server
/// signed in with, and the thread's own parameters.
pub(crate) struct PooledSessionRecovery {
    pub(crate) codex_auth: CodexAuth,
    pub(crate) cwd: String,
    pub(crate) model: Option<String>,
    pub(crate) effort: Option<String>,
    pub(crate) service_tier: Option<String>,
    /// The `thread/resume` params for the session's thread, built at launch.
    pub(crate) resume_params: serde_json::Value,
}

/// What resuming a lost session's thread on a successor came to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reattached {
    /// The run now holds its thread on the successor, through `attachment`,
    /// with a reader of its own.
    Resumed {
        goal_paused: bool,
        attachment: super::pool::AttachmentIdentity,
    },
    /// The run no longer held the lost attachment by the time the successor
    /// was ready: it was torn down or moved on, and the successor's hold on
    /// the thread was let go.
    Superseded,
}

/// One recovery attempt's single publication: whoever moves first, the
/// attempt committing its result or its owner abandoning it at the deadline,
/// decides, and the other finds it decided. Committing runs under the gate,
/// so an abandoned attempt can never install a result afterwards.
#[derive(Default)]
pub(crate) struct AttemptGate {
    state: Mutex<AttemptState>,
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum AttemptState {
    #[default]
    Open,
    Committed,
    Abandoned,
}

impl AttemptGate {
    /// Run `publish` as the attempt's result, unless the attempt was
    /// abandoned first. Answers whether it ran and succeeded.
    pub(crate) fn commit(&self, publish: impl FnOnce() -> bool) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if *state != AttemptState::Open || !publish() {
            return false;
        }
        *state = AttemptState::Committed;
        true
    }

    /// Abandon the attempt. Answers whether nothing had been published, so
    /// the owner may publish its failure.
    pub(crate) fn abandon(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if *state == AttemptState::Open {
            *state = AttemptState::Abandoned;
            return true;
        }
        false
    }
}

/// Resume a lost session's thread on a successor server for its key, with
/// its native goal paused before the resume (P3-recovery), and move its run
/// onto it. One resume runs per server at a time; queueing for that and every
/// request are bounded by `deadline`, and the move itself is published only
/// through `gate`, so an attempt its owner abandoned installs nothing. The
/// loss already fenced the run's registration; the new reader captures the
/// current one, because the old one's channel died with the server. No turn
/// is started here.
pub(crate) fn reattach_pooled_session(
    orch: &Orchestrator,
    lost: &super::pool::LostAttachment,
    deadline: std::time::Instant,
    gate: &AttemptGate,
) -> Result<Reattached, String> {
    let context = lost
        .recovery
        .clone()
        .ok_or_else(|| "the session kept nothing to resume its thread with".to_string())?;
    let recovery = context
        .clone()
        .downcast::<PooledSessionRecovery>()
        .map_err(|_| "the session's recovery context is not a Codex session's".to_string())?;
    let identity = &lost.identity;
    let run_id = identity
        .run_id
        .clone()
        .ok_or_else(|| "a session attachment without a run".to_string())?;
    let past = || std::time::Instant::now() >= deadline;
    // The lost server has left lookup, so the slot lands on another shard.
    let (server, ticket, _) = acquire_shard(orch, &recovery.codex_auth, None)?;
    if server.id() == identity.server_id {
        return Err("the lost server is still the pool's server for its key".to_string());
    }
    if past() {
        return Err("the successor server was not ready before the deadline".to_string());
    }
    let _permit = server
        .resume_permit(deadline)
        .ok_or_else(|| "no resume slot on the successor before the deadline".to_string())?;
    let mut reservation = server
        .reserve(&identity.thread_id, ticket)
        .map_err(|refused| refused.to_string())?;
    let client = server.router().client();
    // From the first request on, the successor may hold the thread: a
    // reservation dropped on any failure below lets it go there.
    reservation.opened();
    let (_, goal_paused) = cairn_models::session::codex::thread::resume_with_goal_paused(
        &client,
        &identity.thread_id,
        recovery.resume_params.clone(),
        deadline,
    )?;
    if past() {
        return Err("the resume answered after the deadline".to_string());
    }
    let current_turn = Arc::new(Mutex::new(None));
    let (attachment, notifications) = reservation
        .attach(
            super::pool::AttachmentKind::Session,
            Some(&run_id),
            identity.session_id.as_deref(),
            current_turn.clone(),
        )
        .map_err(|refused| refused.to_string())?;
    attachment.keep_for_recovery(context);
    let attachment = Arc::new(attachment);
    let resumed_identity = attachment.identity().clone();
    let control = cairn_models::session::codex::CodexControl::new(
        client.clone(),
        identity.thread_id.clone(),
        recovery.cwd.clone(),
        recovery.model.clone(),
        recovery.effort.clone(),
        recovery.service_tier.clone(),
        current_turn.clone(),
    );
    // Everything that can fail is done before the run is moved.
    let run_db = resolve_run_db(CODEX_BACKEND_NAME, orch, &run_id)?;
    if !gate.commit(|| {
        orch.process_state.replace_pooled_attachment(
            &run_id,
            identity,
            attachment.clone(),
            Box::new(control),
        )
    }) {
        attachment.release();
        return Ok(Reattached::Superseded);
    }
    // The session's admission now names the server it lives on, so the
    // lease charges that one and not the lost one.
    let concrete = super::pool::concrete_key(server.key(), server.id());
    if let Err(error) = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let run_id = run_id.clone();
        move || async move {
            cairn_core_base::storage::repoint_pooled_claim(&db, &run_id, &concrete)
                .await
                .map_err(|error| error.to_string())
        }
    }) {
        log::warn!("codex pool: run {run_id}'s admission still names its lost server: {error}");
    }
    // A run torn down after the move took its attachment with it.
    let Some(reader_identity) = orch.process_state.capture_process_identity(&run_id) else {
        log::warn!("codex pool: run {run_id} ended as its thread was resumed");
        return Ok(Reattached::Superseded);
    };
    let reader_host = CodexBackend::session_runtime(
        orch,
        &run_id,
        identity.session_id.clone(),
        run_db.clone(),
        client,
        None,
        Some(attachment),
    );
    let emitter = orch.services.emitter.clone();
    let session_id = identity.session_id.clone();
    thread::spawn(move || {
        CodexRuntime::reader_thread_app_server(
            &reader_host,
            &emitter,
            &run_id,
            session_id,
            notifications,
            current_turn,
            "codex".to_string(),
            run_db,
            false,
            reader_identity,
        );
    });
    Ok(Reattached::Resumed {
        goal_paused,
        attachment: resumed_identity,
    })
}

/// How an ordinary session starts.
enum OrdinaryStart {
    /// As a thread on the pool: on the slot admission reserved for it, or,
    /// for a start admission never saw, on one it reserves itself.
    Pooled(Option<super::pool::SlotTicket>),
    /// In a Codex process of its own.
    Dedicated,
}

/// What `config`'s session starts as. A launch starts exactly what admission
/// reserved for it: the slot admission handed its start, or a process of its
/// own. Anything that changed while it waited is caught before the start,
/// which re-admits the launch instead, so one admitted onto the pool that
/// arrives here with no slot is refused rather than started on something
/// nobody reserved. A start admission never saw (a replacement's, say)
/// follows the placement, and reserves its own slot.
fn ordinary_start(orch: &Orchestrator, config: &SessionConfig) -> Result<OrdinaryStart, String> {
    if let Some(ticket) = orch.codex_pool.take_admitted(&config.run_id) {
        return Ok(OrdinaryStart::Pooled(Some(ticket)));
    }
    let admitted = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let run_id = config.run_id.clone();
        move || async move {
            cairn_core_base::storage::prepared_launch_capability_for_run(&db, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?
    .map(|capability| capability.claim.server_instance_key.is_some());
    match admitted {
        Some(false) => Ok(OrdinaryStart::Dedicated),
        Some(true) => Err(format!(
            "run {} was admitted onto the Codex pool, but its start holds no slot there",
            config.run_id
        )),
        None => {
            let pooled = CodexBackend
                .ordinary_placement(orch, config.identity.as_ref())
                .is_some_and(|placement| placement.server_instance_key.is_some());
            Ok(if pooled {
                OrdinaryStart::Pooled(None)
            } else {
                OrdinaryStart::Dedicated
            })
        }
    }
}

/// Start a run as a thread on the shared pooled Codex app-server (CAIRN-2549,
/// cairn/9382, cairn/9590). One process hosts many threads. A one-shot call
/// opens a fresh thread, finalizes its one turn, and lets the thread go. A
/// session keeps the start it was given (new, resume, fork or rewind) and
/// holds its thread across turns until its run is torn down. Isolation: the
/// `RunHandle` carries a NULL child so kill/stop/finalize never signal the
/// shared process.
pub(crate) fn start_pooled_thread(
    config: SessionConfig,
    orch: &Orchestrator,
    kind: super::pool::AttachmentKind,
    ticket: Option<super::pool::SlotTicket>,
) -> Result<(), String> {
    let session_kind = kind == super::pool::AttachmentKind::Session;
    let start_time = std::time::Instant::now();
    let session_id = Some(config.session_start.session_id().to_string());
    let run_db = resolve_run_db(CODEX_BACKEND_NAME, orch, &config.run_id)?;
    let runtime = orch.models_runtime().clone();
    // Checked here, against the run, so a missing CLI is reported on its
    // transcript the way it always has been.
    resolve_codex_cli(
        orch,
        runtime.host.as_ref(),
        &config.run_id,
        session_id.as_deref(),
    )?;

    let identity = config
        .identity
        .as_ref()
        .cloned()
        .or_else(|| orch.get_identity());
    let Some(codex_auth) = identity.as_ref().and_then(|i| i.codex_auth.clone()) else {
        insert_error_event(
            orch,
            &config.run_id,
            session_id.as_deref(),
            "Codex credentials not configured. Run `connect_codex_auth`.",
        );
        return Err("Missing Codex credentials".to_string());
    };
    let (server, ticket, account_id) =
        acquire_shard(orch, &codex_auth, ticket).inspect_err(|error| {
            insert_error_event(orch, &config.run_id, session_id.as_deref(), error);
        })?;

    let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
    let prompt_segments = assemble_prompt_segments(
        &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
        workspace_instructions.as_deref(),
        config.project_instructions.as_deref(),
        config.system_prompt_content.as_deref(),
        config.system_prompt_dynamic_tail.as_deref(),
    );

    // A call is always a fresh thread; a session keeps its start, and a
    // resumed or forked thread that is gone is rebuilt from the transcript.
    let (start, native, resume_fallback) = if session_kind {
        let run_db = run_db.clone();
        let start = config.session_start.clone();
        let prompt = config.prompt.clone();
        (
            config.session_start.clone(),
            native_goal(&config),
            Some(
                Box::new(move || build_resume_fallback_prompt(&run_db, &start, &prompt))
                    as Box<dyn FnMut() -> Option<String> + Send>,
            ),
        )
    } else {
        (
            SessionStart::New {
                session_id: config.session_start.session_id().to_string(),
            },
            NativeGoal::Leave,
            None,
        )
    };
    // A thread the open resumes is held on this server across the resume, so
    // no release of it can run meanwhile and no other owner can take it.
    let known_thread = match &start {
        SessionStart::Resume { backend_id, .. } => Some(backend_id.clone()),
        SessionStart::Rewind { rewind, .. } => Some(rewind.conversation_id().to_string()),
        SessionStart::Fork { .. } | SessionStart::New { .. } => None,
    };
    // The slot becomes that thread's; a fresh thread's slot waits as the
    // ticket until the open names it.
    let (mut reservation, mut ticket) = match known_thread.as_deref() {
        Some(thread) => (
            Some(
                server
                    .reserve(thread, ticket)
                    .map_err(|refused| refused.to_string())?,
            ),
            None,
        ),
        None => (None, Some(ticket)),
    };
    let approval = crate::backends::approval_mode(config.permissions.fence);
    let base_instructions = base_instructions_from_segments(&prompt_segments);
    let developer_instructions = developer_instructions_from_segments(&prompt_segments);
    let spec = SessionSpec {
        start,
        model: config.model.as_ref().map(|model| model.to_string()),
        effort: config.reasoning_effort.clone(),
        approval,
        output_schema: config.output_schema.clone(),
        cwd: config.working_dir.clone(),
        env: BTreeMap::new(),
        mcp: Some(crate::backends::cairn_servers(&config.mcp)),
        secrets: SecretEnv::new(),
        account_id,
        provider: ProviderSpec::Codex(CodexSpec {
            server: CodexServer::Shared(server.router()),
            base_instructions: base_instructions.clone(),
            developer_instructions: developer_instructions.clone(),
            service_tier: config.service_tier.clone(),
            native_goal: native.clone(),
            native_tools: CodexNativeTools::None,
            tool_scope: tool_scope(&config),
            resume_fallback,
        }),
    };
    let opening = std::time::Instant::now();
    let launched = runtime.codex.open(runtime.host.as_ref(), spec)?;
    server.record_thread_start(opening.elapsed());
    let thread_id = launched
        .facts
        .backend_session_id
        .clone()
        .ok_or_else(|| "Codex opened a thread without an id".to_string())?;

    if let Some(ref sid) = session_id {
        let _ = set_session_backend_id(CODEX_BACKEND_NAME, &run_db, sid, &thread_id);
    }

    let SessionEvents::CodexAppServer {
        client,
        current_turn,
        ..
    } = launched.events
    else {
        return Err("a pooled Codex thread opened with no app-server".to_string());
    };

    // Publish the thread's route and `threadId -> run` binding BEFORE
    // `turn/start`, so the first tool call routes to this run and the
    // dispatcher delivers this thread's notifications. A resume that rebuilt
    // a fresh thread gives up its unopened reservation of the stale id and
    // attaches the fresh thread on the same slot.
    let fresh_slot = match reservation.take() {
        Some(mut reservation) if known_thread.as_deref() == Some(thread_id.as_str()) => {
            reservation.opened();
            Err(reservation)
        }
        Some(stale) => Ok(stale.into_ticket()),
        None => Ok(ticket
            .take()
            .ok_or_else(|| "a pooled open lost its slot".to_string())?),
    };
    let attached = match fresh_slot {
        Err(reservation) => reservation.attach(
            kind,
            Some(&config.run_id),
            session_id.as_deref(),
            current_turn.clone(),
        ),
        Ok(slot) => server.attach(
            &thread_id,
            slot,
            kind,
            Some(&config.run_id),
            session_id.as_deref(),
            current_turn.clone(),
        ),
    };
    let (attachment, notification_rx) = attached.map_err(|refused| refused.to_string())?;
    if session_kind {
        let approval_policy = cairn_models::session::codex::params::codex_approval_policy(approval);
        let sandbox_mode = cairn_models::session::codex::params::codex_sandbox_mode(approval);
        let model = config.model.as_ref().map(|model| model.to_string());
        attachment.keep_for_recovery(Arc::new(PooledSessionRecovery {
            codex_auth: codex_auth.clone(),
            cwd: config.working_dir.clone(),
            model: model.clone(),
            effort: config.reasoning_effort.clone(),
            service_tier: config.service_tier.clone(),
            resume_params: cairn_models::session::codex::params::scoped_thread_params(
                cairn_models::session::codex::params::build_thread_resume_params(
                    &thread_id,
                    &config.working_dir,
                    approval_policy,
                    sandbox_mode,
                    model.as_deref(),
                    config.reasoning_effort.as_deref(),
                    config.service_tier.as_deref(),
                    &base_instructions,
                    developer_instructions.as_deref(),
                ),
                tool_scope(&config),
            ),
        }));
    }

    persist_system_prompt_event(
        orch,
        &config.run_id,
        session_id.as_deref(),
        "codex",
        &prompt_segments,
    );

    let mut control = launched.control;
    // A session's first turn carries its prompt as a dedicated session's
    // does; a call's carries its message as it always has.
    let opening = if session_kind {
        super::apply_goal_intent_at_launch(orch, &config.run_id, &native, control.as_mut())?;
        orch.start_attempts.delivering_input(&config.run_id);
        config.message_content.with_text(config.prompt.clone())
    } else {
        config.message_content.clone()
    };
    control.open_turn(&opening, config.opening_author)?;
    crate::backends::rewind_checkpoint::bind_delivered_turn(
        &run_db,
        &config.run_id,
        None,
        control.delivery_receipt(),
    );

    if let Err(e) = transition_run_to_live(CODEX_BACKEND_NAME, orch, &run_db, &config.run_id) {
        log::warn!("Failed to transition codex pooled thread to running: {}", e);
    }

    // A NULL child is the isolation lever: teardown finds no child to stop,
    // so the shared app-server is never signalled. It releases the thread
    // through `pooled_thread` instead, which pauses an active goal,
    // interrupts the turn the reader tracks in `current_turn`, and
    // unsubscribes it.
    let cleanup = Arc::new(attachment);
    let process_job_id: Option<String> = run_job_id(CODEX_BACKEND_NAME, &run_db, &config.run_id);
    {
        let mut active_process = ActiveProcess::new(
            launched.process,
            Arc::new(Mutex::new(Some(control))),
            session_id.clone(),
            process_job_id,
        );
        active_process.backend = Some("codex".to_string());
        active_process.model = config.model.as_ref().map(|m| m.as_str().to_string());
        active_process.account_id = config.account_id.clone();
        crate::backends::run_state::record_run_account(
            CODEX_BACKEND_NAME,
            &run_db,
            &config.run_id,
            config.account_id.as_deref(),
        );
        active_process.facts = Some(launched.facts);
        active_process.pooled_thread = Some(cleanup.clone());
        orch.process_state
            .register_process(config.run_id.clone(), active_process)?;
    }
    // `transition_to_active` (CAIRN-2526) is applied by the calls path
    // (`start_call_run_now`) after this returns, exactly like the process path.

    let run_id = config.run_id.clone();
    let emitter = orch.services.emitter.clone();
    let event_session_id = session_id;
    let reader_host = CodexBackend::session_runtime(
        orch,
        &run_id,
        event_session_id.clone(),
        run_db.clone(),
        client,
        // Pool-scoped auth-token refresh is answered by the pool dispatcher
        // (it carries no threadId), so the per-call reader needs no oauth state.
        None,
        Some(cleanup),
    );
    let reader_identity = orch
        .process_state
        .capture_process_identity(&run_id)
        .ok_or_else(|| "Codex pooled reader lost its process before spawning".to_string())?;
    // A one-shot reader ends at its first terminal turn; a session's
    // survives every turn and ends only when its route closes.
    let one_shot = !session_kind;
    thread::spawn(move || {
        CodexRuntime::reader_thread_app_server(
            &reader_host,
            &emitter,
            &run_id,
            event_session_id,
            notification_rx,
            current_turn,
            "codex".to_string(),
            run_db,
            one_shot,
            reader_identity,
        );
    });

    log::info!(
        "[PROFILE] CodexBackend pooled {kind:?} thread {thread_id} started: {:?}",
        start_time.elapsed()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_models::codex::app_server::AppServerClient;
    use cairn_models::interface::session::SessionControl;
    use cairn_models::session::codex::CodexControl;
    use cairn_models::subscription::testing::RenewingCodex;
    use cairn_platform::services::process::RecordingProcessSpawner;

    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    /// An orchestrator renewing Codex tokens through `subscriptions`, whose
    /// every process spawn is recorded.
    async fn launching_orchestrator(
        name: &str,
        subscriptions: RenewingCodex,
    ) -> (Orchestrator, RecordingProcessSpawner) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            db,
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let spawner = RecordingProcessSpawner::new();
        let orch = OrchestratorBuilder::new(
            state,
            Arc::new(
                TestServicesBuilder::new()
                    .with_process(spawner.clone())
                    .build(),
            ),
            root,
            crate::surface_testing::surface_ports(),
        )
        .subscriptions(Arc::new(subscriptions))
        .build();
        (orch, spawner)
    }

    /// A stored subscription credential whose access token expired a minute
    /// ago.
    fn expired_subscription() -> CodexAuth {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        let exp = chrono::Utc::now().timestamp() - 60;
        let access_token = format!(
            "e30.{}.at-1",
            URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string())
        );
        CodexAuth::OAuthToken(
            serde_json::json!({"tokens": {
                "id_token": "id-1",
                "access_token": access_token,
                "refresh_token": "rt-1",
                "account_id": "chatgpt-1",
            }})
            .to_string(),
        )
    }

    /// A stored subscription credential whose access token is good for an
    /// hour, so a launch signs in on it without renewing.
    fn live_subscription() -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        let exp = chrono::Utc::now().timestamp() + 3600;
        let access_token = format!(
            "e30.{}.at-live",
            URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string())
        );
        serde_json::json!({"tokens": {
            "id_token": "id-live",
            "access_token": access_token,
            "refresh_token": "rt-live",
            "account_id": "chatgpt-pool",
        }})
        .to_string()
    }

    /// A launch on an expired stored access token renews it before the
    /// app-server is signed in, and signs it in on the renewed token, never on
    /// the refresh token.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_launch_on_an_expired_access_token_signs_in_on_the_renewed_one() {
        let authority = RenewingCodex::default();
        let (orch, _) = launching_orchestrator("codex-launch-renews", authority.clone()).await;
        let auth = expired_subscription();

        let (state, _) = codex_oauth_state(&orch, &auth).expect("the launch goes ahead");
        let login = codex_login(&orch, &auth, state.as_ref())
            .unwrap()
            .expect("a subscription is signed in");

        assert_eq!(authority.asked().len(), 1, "renewed once, before login");
        assert_eq!(authority.asked()[0].spending.as_deref(), Some("rt-1"));
        let login = login.expose();
        assert_eq!(login["accessToken"], "at-2");
        assert!(
            !login.to_string().contains("rt-1"),
            "a login never carries the refresh token: {login}"
        );
    }

    /// An account that can no longer be renewed refuses the launch with the
    /// instruction that fixes it, and Codex is never started.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unrecoverable_renewal_refuses_the_launch_before_codex_starts() {
        let (orch, spawner) =
            launching_orchestrator("codex-launch-refused", RenewingCodex::refusing()).await;
        let auth = expired_subscription();

        let Err(_) = acquire_shard(&orch, &auth, None) else {
            panic!("a launch on dead tokens must be refused");
        };

        assert_eq!(spawner.spawn_count(), 0, "Codex was never spawned");
        assert!(
            codex_oauth_state(&orch, &auth).is_err(),
            "the dedicated host refuses through the same seam"
        );
        assert_eq!(spawner.spawn_count(), 0);
    }

    /// Codex answers that it removes native tools, and the answer holds only
    /// because a gate-held session is the one that opens Cairn-only; every
    /// other session keeps the ordinary thread.
    #[test]
    fn codex_removes_native_tools_exactly_for_a_gate_held_session() {
        assert!(CodexBackend.native_tools_removed().is_ok());
        for ephemeral in [false, true] {
            let mut config = crate::orchestrator::launch_coverage_tests::config(
                "run-1",
                "session-1",
                "gpt-test",
                ephemeral,
            );
            assert_eq!(tool_scope(&config), CodexToolScope::Ordinary);
            config.held_at_gate = true;
            assert_eq!(tool_scope(&config), CodexToolScope::CairnOnly);
        }
    }

    #[test]
    fn codex_send_set_model_is_unsupported() {
        let mut control = CodexControl::new(
            Arc::new(AppServerClient::for_test_scripted(
                Vec::new(),
                Arc::new(Mutex::new(Vec::new())),
            )),
            "thread-1".to_string(),
            "/tmp/project".to_string(),
            None,
            None,
            None,
            Arc::new(Mutex::new(None)),
        );
        control.set_model("gpt-5.4").unwrap_err();
    }

    type Requests = Arc<Mutex<Vec<serde_json::Value>>>;

    /// Every request any scripted server received, tagged with the ordinal of
    /// the server that received it (0 for the first one started).
    type Sent = Arc<Mutex<Vec<(usize, serde_json::Value)>>>;

    /// Codex whose app-server is the scripted transport rather than a spawned
    /// process: every server records into one `requests`, and every thread
    /// opens through the production [`CodexAppServer`], so what reaches the
    /// wire is what a real launch sends. Shared and dedicated servers alike
    /// start through [`CodexSessionProvider::start_server`] here, so `sent`
    /// tells one server's traffic from another's.
    struct ScriptedAppServer {
        requests: Requests,
        sent: Sent,
        servers: std::sync::atomic::AtomicUsize,
        turns: Arc<std::sync::atomic::AtomicUsize>,
        /// Each server's notification stream, held open for the test.
        streams: Mutex<Vec<Box<dyn std::any::Any + Send>>>,
        /// Whether each `thread/start` opens a thread of its own id rather
        /// than `thread-fresh`, for tests that open many threads.
        unique_threads: Arc<std::sync::atomic::AtomicBool>,
        threads: Arc<std::sync::atomic::AtomicUsize>,
        missing_threads: Arc<Mutex<std::collections::HashSet<String>>>,
    }

    impl ScriptedAppServer {
        fn new(requests: Requests) -> Self {
            Self {
                requests,
                sent: Arc::default(),
                servers: Default::default(),
                turns: Arc::default(),
                streams: Mutex::default(),
                unique_threads: Arc::default(),
                threads: Arc::default(),
                missing_threads: Arc::default(),
            }
        }

        /// How many servers have been started.
        fn servers_started(&self) -> usize {
            self.servers.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// Every request server `ordinal` received, in order.
        fn sent_to(&self, ordinal: usize) -> Vec<serde_json::Value> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .filter(|(server, _)| *server == ordinal)
                .map(|(_, request)| request.clone())
                .collect()
        }
    }

    /// The requests that open, resume, drive or let go of a thread, as
    /// `(method, threadId)`.
    fn thread_lifecycle(sent: &[serde_json::Value]) -> Vec<(String, String)> {
        const LIFECYCLE: [&str; 6] = [
            "initialize",
            "thread/start",
            "thread/resume",
            "thread/fork",
            "turn/start",
            "thread/unsubscribe",
        ];
        sent.iter()
            .filter_map(|request| {
                let method = request["method"].as_str()?;
                LIFECYCLE.contains(&method).then(|| {
                    (
                        method.to_string(),
                        request["params"]["threadId"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string(),
                    )
                })
            })
            .collect()
    }

    fn pair(method: &str, thread: &str) -> (String, String) {
        (method.to_string(), thread.to_string())
    }

    fn app_server_reply(
        request: &serde_json::Value,
        turns: &std::sync::atomic::AtomicUsize,
    ) -> serde_json::Value {
        use serde_json::json;
        let thread =
            |id: &str| json!({"result": {"thread": {"id": id, "historyMode": "paginated"}}});
        match request["method"].as_str().unwrap_or_default() {
            "thread/resume" => thread(request["params"]["threadId"].as_str().unwrap_or("thread-s")),
            "thread/start" => thread("thread-fresh"),
            "thread/fork" => thread("thread-forked"),
            "thread/revert" => json!({"result": {
                "thread": {"id": "thread-s", "forkedFromId": null, "historyMode": "paginated"},
                "turnsBackwardsCursor": null, "itemsBackwardsCursor": null
            }}),
            "mcpServerStatus/list" => json!({"result": {"data": [
                {"name": "cairn", "tools": {"read": {}, "run": {}, "write": {}}}
            ]}}),
            "turn/start" => {
                let n = turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                json!({"result": {"turn": {"id": format!("turn-{n}")}}})
            }
            // The replaced turn had already settled when the edit stopped it.
            "turn/interrupt" => {
                json!({"error": {"code": -32600, "message": "no active turn to interrupt"}})
            }
            "thread/unsubscribe" => json!({"result": {"status": "unsubscribed"}}),
            // The goal as set, the way Codex answers with it.
            "thread/goal/set" => json!({"result": {"goal": {
                "threadId": request["params"]["threadId"],
                "objective": request["params"]["objective"],
                "status": request["params"]["status"].as_str().unwrap_or("active"),
                "tokenBudget": null,
                "tokensUsed": 0,
                "timeUsedSeconds": 0,
                "createdAt": 1,
                "updatedAt": 1
            }}}),
            _ => json!({"result": {}}),
        }
    }

    impl cairn_models::interface::session::SessionProvider for ScriptedAppServer {
        fn open(
            &self,
            host: &dyn SessionHost,
            spec: SessionSpec,
        ) -> Result<cairn_models::interface::session::LaunchedSession, SessionError> {
            cairn_models::interface::session::SessionProvider::open(
                &cairn_models::session::codex::CodexAppServer,
                host,
                spec,
            )
        }
    }

    impl cairn_models::interface::session::CodexSessionProvider for ScriptedAppServer {
        fn start_server(
            &self,
            _host: &dyn SessionHost,
            _launch: ServerLaunch<'_>,
        ) -> Result<Arc<AppServerClient>, SessionError> {
            let turns = self.turns.clone();
            let ordinal = self
                .servers
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let sent = self.sent.clone();
            let (unique, threads) = (self.unique_threads.clone(), self.threads.clone());
            let missing_threads = self.missing_threads.clone();
            let (client, stream) = AppServerClient::for_test_with_notifications(
                move |request| {
                    sent.lock().unwrap().push((ordinal, request.clone()));
                    if request["method"] == "thread/resume" {
                        if let Some(id) = request["params"]["threadId"].as_str() {
                            if missing_threads.lock().unwrap().contains(id) {
                                return Err(format!("no rollout found for thread id {id}"));
                            }
                        }
                    }
                    if request["method"] == "thread/start"
                        && unique.load(std::sync::atomic::Ordering::SeqCst)
                    {
                        let n = threads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        return Ok(serde_json::json!({"result": {"thread": {
                            "id": format!("thread-{n}"), "historyMode": "paginated"
                        }}}));
                    }
                    Ok(app_server_reply(request, &turns))
                },
                self.requests.clone(),
            );
            self.streams.lock().unwrap().push(Box::new(stream));
            Ok(Arc::new(client))
        }
    }

    /// A host that resolves Codex and spawns nothing.
    struct ScriptedHost;

    impl SessionHost for ScriptedHost {
        fn name(&self) -> &str {
            "scripted-host"
        }
        fn resolve_cli(&self, _cli: Cli) -> Result<String, SessionError> {
            Ok("/scripted/codex".to_string())
        }
        fn spawn(
            &self,
            _config: cairn_platform::services::process::SpawnConfig,
        ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
            Err("the scripted app-server spawns nothing".to_string())
        }
        fn place_file(&self, dir: &str, name: &str, _contents: &[u8]) -> Result<String, String> {
            Ok(format!("{dir}/{name}"))
        }
        fn prepare_codex_home(&self, _models: CodexModels<'_>) -> Result<String, SessionError> {
            Ok("/scripted/codex-home".to_string())
        }
    }

    /// The verified Codex rewind of `thread-s` to just before `turn`.
    fn codex_rewind(turn: &str) -> cairn_models::interface::rewind::NativeRewind {
        use cairn_models::interface::rewind::{
            select_rewind, BoundCheckpoint, BoundaryEvidence, CodexHistoryMode, DeliveryPosition,
            ExchangeOutcome, LiveConversation, ProviderCheckpoint, ProviderPin, RewindProvider,
            RewindSelection,
        };
        let pin = ProviderPin::built(RewindProvider::Codex).expect("Codex has a pin");
        let selection = select_rewind(
            Some(&BoundCheckpoint {
                delivery_id: "delivery-b".to_string(),
                checkpoint: ProviderCheckpoint::Codex {
                    pin: pin.clone(),
                    thread_id: "thread-s".to_string(),
                    delivered_turn_id: turn.to_string(),
                    history_mode: CodexHistoryMode::Paginated,
                },
            }),
            &BoundaryEvidence {
                delivery_id: "delivery-b".to_string(),
                position: DeliveryPosition::TurnOpening,
                preceding_exchange: ExchangeOutcome::Completed,
                excluded_exchange: ExchangeOutcome::Completed,
                tool_free: true,
                source_complete: true,
            },
            &LiveConversation {
                provider: RewindProvider::Codex,
                conversation_id: Some("thread-s".to_string()),
                pin: Some(pin),
            },
        );
        let RewindSelection::Native(rewind) = selection else {
            panic!("a verified Codex boundary selects native rewind");
        };
        rewind
    }

    /// An orchestrator whose Codex app-servers are scripted, with a project,
    /// issue, job, run `run-pool` (session `session-pool`, pinned to a ChatGPT
    /// subscription as a routed launch pins it) and its running turn
    /// `turn-pool` seeded, and the scripted provider kept for its streams.
    async fn pooled_fixture() -> (Orchestrator, Requests, Arc<ScriptedAppServer>) {
        let requests: Requests = Arc::default();
        let scripted = Arc::new(ScriptedAppServer::new(requests.clone()));
        let mut orch = crate::orchestrator::models::testing::seeded_orchestrator_with(Arc::new(
            RenewingCodex::default(),
        ))
        .await;
        let runtime = crate::orchestrator::models::ModelRuntime {
            codex: scripted.clone(),
            host: Arc::new(ScriptedHost),
            ..orch.models_runtime().clone()
        };
        orch.set_models_runtime_for_test(runtime);
        orch.db
            .local
            .execute_script(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('project-pool', 'default', 'Pool', 'POOL', '/tmp', 1, 1);
                 INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-pool', 'project-pool', 1, 'Pool', 'active', 1, 1);
                 INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, created_at, updated_at)
                     VALUES ('job-pool', 'project-pool', 'issue-pool', 'builder', 'builder', 'running', 1, 1);
                 INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                     VALUES ('session-pool', 'job-pool', 'codex', 'open', 1, 1, 1);
                 UPDATE jobs SET current_session_id = 'session-pool' WHERE id = 'job-pool';
                 INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                     VALUES ('run-pool', 'project-pool', 'job-pool', 'starting', 'session-pool', 1, 1);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                         created_at, started_at, updated_at)
                     VALUES ('turn-pool', 'session-pool', 'run-pool', 'job-pool', 1, 'running',
                             'initial', 1, 1, 1);
                 UPDATE jobs SET current_turn_id = 'turn-pool' WHERE id = 'job-pool';",
            )
            .await
            .unwrap();
        // A subscription a dedicated server can sign in with, as the only
        // account Codex routing can choose: the seeded ChatGPT account's token
        // is a placeholder no launch can parse.
        for seeded in orch.list_accounts(None) {
            if seeded.api_provider == crate::credentials::ApiProvider::OpenAI {
                orch.remove_account(&seeded.id).unwrap();
            }
        }
        let account = orch
            .add_account(
                crate::credentials::ApiProvider::OpenAI,
                "Pool subscription".into(),
                crate::credentials::ProviderAuth::OAuthToken {
                    value: live_subscription(),
                },
                None,
            )
            .unwrap()
            .id;
        orch.db
            .local
            .execute(
                "UPDATE sessions SET account_id = ?1 WHERE id = 'session-pool'",
                (account,),
            )
            .await
            .unwrap();
        (orch, requests, scripted)
    }

    /// The account `session-pool` is pinned to.
    async fn pinned_account(orch: &Orchestrator) -> Option<String> {
        orch.db
            .local
            .query_opt(
                "SELECT account_id FROM sessions WHERE id = 'session-pool'",
                (),
                |row| cairn_db::storage::RowExt::opt_text(row, 0),
            )
            .await
            .unwrap()
            .flatten()
    }

    /// Start `run-pool` as a pooled thread of `kind`, through the production
    /// pooled launch, on the account its session is pinned to.
    async fn start_pooled(orch: &Orchestrator, kind: super::super::pool::AttachmentKind) {
        let mut config = crate::orchestrator::launch_coverage_tests::config(
            "run-pool",
            "session-pool",
            "gpt-coverage",
            false,
        );
        config.account_id = pinned_account(orch).await;
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || start_pooled_thread(config, &orch, kind, None))
            .await
            .unwrap()
            .unwrap();
    }

    fn sent_methods(requests: &Requests, from: usize) -> Vec<String> {
        requests.lock().unwrap()[from..]
            .iter()
            .filter_map(|request| request["method"].as_str().map(str::to_string))
            .collect()
    }

    /// Wait up to five seconds for `done`.
    fn eventually(done: impl Fn() -> bool) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if done() {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        done()
    }

    /// A session opens on the shared server through the production pooled
    /// launch: its route and binding are published before its first turn, no
    /// per-run MCP attachment check is made (the server's set is the pool's),
    /// and a Stop lets the thread go there once while the server lives on.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pooled_session_starts_on_the_shared_server_and_stop_releases_its_thread_once() {
        let (orch, requests, _scripted) = pooled_fixture().await;
        start_pooled(&orch, super::super::pool::AttachmentKind::Session).await;

        let methods = sent_methods(&requests, 0);
        let opened = methods.iter().position(|m| m == "thread/start").unwrap();
        let first_turn = methods.iter().position(|m| m == "turn/start").unwrap();
        assert!(opened < first_turn, "{methods:?}");
        assert!(!methods.contains(&"mcpServerStatus/list".to_string()));
        assert_eq!(
            orch.codex_pool
                .binding_for_thread("thread-fresh")
                .map(|binding| binding.run_id),
            Some("run-pool".to_string())
        );
        let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
        assert_eq!(
            attachment.kind(),
            super::super::pool::AttachmentKind::Session
        );
        let server = attachment.server().clone();
        drop(attachment);

        let stopped = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::kill_session_with_reason(
                &stopped,
                "run-pool",
                "user_stop",
                crate::orchestrator::lifecycle::TerminalPolicy::Finalize,
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert!(server.settle_releases(std::time::Duration::from_secs(10)));

        let unsubscribes = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "thread/unsubscribe")
            .count();
        assert_eq!(unsubscribes, 1, "released once");
        assert!(orch.codex_pool.binding_for_thread("thread-fresh").is_none());
        assert!(!server.is_closed(), "the shared server is never stopped");
    }

    /// An ephemeral call through the same launch: its reader ends at its
    /// first terminal turn and lets its thread go.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pooled_call_releases_its_thread_at_its_first_terminal_turn() {
        let (orch, requests, scripted) = pooled_fixture().await;
        start_pooled(&orch, super::super::pool::AttachmentKind::OneShot).await;
        let server = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .server()
            .clone();

        server.router().deliver(serde_json::json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread-fresh",
                "turn": {"id": "turn-1", "status": "completed"}
            }
        }));
        assert!(eventually(|| requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request["method"] == "thread/unsubscribe")));
        assert!(orch.codex_pool.binding_for_thread("thread-fresh").is_none());
        drop(scripted);
    }

    /// A server lost under an idle pooled session: the session's thread is
    /// resumed on a successor with its goal read (and paused, were it
    /// active) before the resume, no turn is started, and the successor's
    /// binding answers for the run.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_idle_pooled_session_resumes_on_a_successor_without_a_turn() {
        let (orch, requests, scripted) = pooled_fixture().await;
        start_pooled(&orch, super::super::pool::AttachmentKind::Session).await;
        orch.process_state.set_current_turn_id("run-pool", None);
        let lost = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .identity()
            .clone();
        let before = requests.lock().unwrap().len();

        // The server's channel closes: its process is gone.
        scripted.streams.lock().unwrap().clear();
        assert!(eventually(|| orch
            .process_state
            .pooled_attachment("run-pool")
            .is_some_and(
                |current| current.identity().server_id != lost.server_id
            )));

        assert_eq!(
            sent_methods(&requests, before),
            ["thread/goal/get", "thread/resume"],
            "the goal is read before the resume, and no turn follows"
        );
        let resumed = orch.process_state.pooled_attachment("run-pool").unwrap();
        assert_eq!(resumed.thread_id(), "thread-fresh");
        assert_eq!(
            orch.codex_pool
                .binding_for_server_thread(&resumed.identity().server_id, "thread-fresh")
                .map(|binding| binding.run_id),
            Some("run-pool".to_string())
        );
    }

    /// The turns `job-pool` started after `turn-pool`, as `(turn, run)`.
    async fn successor_turns(orch: &Orchestrator) -> Vec<(String, Option<String>)> {
        orch.db
            .local
            .query_all(
                "SELECT id, run_id FROM turns WHERE job_id = 'job-pool' AND id != 'turn-pool'",
                (),
                |row| {
                    Ok((
                        cairn_db::storage::RowExt::text(row, 0)?,
                        cairn_db::storage::RowExt::opt_text(row, 1)?,
                    ))
                },
            )
            .await
            .unwrap()
    }

    /// Start `run-pool` pooled with `turn-pool` in flight, lose its server,
    /// and wait for the session to be resumed on a successor and for one
    /// successor turn to start. Returns how many requests the lost server had
    /// received when it was lost.
    async fn lose_a_turn_in_flight(orch: &Orchestrator, scripted: &ScriptedAppServer) -> usize {
        start_pooled(orch, super::super::pool::AttachmentKind::Session).await;
        orch.process_state
            .set_current_turn_id("run-pool", Some("turn-pool"));
        let lost = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .identity()
            .clone();
        let on_lost_server = scripted.sent_to(0).len();

        scripted.streams.lock().unwrap().clear();
        assert!(eventually(|| orch
            .process_state
            .pooled_attachment("run-pool")
            .is_some_and(
                |current| current.identity().server_id != lost.server_id
            )));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while successor_turns(orch).await.is_empty() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        // Anything recovery would send twice has had time to arrive.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        on_lost_server
    }

    async fn turn_end_reason(orch: &Orchestrator, turn: &str) -> Option<String> {
        orch.db
            .local
            .query_opt(
                "SELECT end_reason FROM turns WHERE id = ?1",
                (turn.to_string(),),
                |row| cairn_db::storage::RowExt::opt_text(row, 0),
            )
            .await
            .unwrap()
            .flatten()
    }

    /// A server lost under a turn in flight, its session on the same account
    /// and model: the turn ends `codex_server_lost`, never complete; the
    /// thread is resumed on the successor server with its goal read first;
    /// and recovery reuses that resumed attachment warm, so the one successor
    /// turn is sent on the same thread, by the same run, to the same
    /// successor server, with no other server started and nothing opened or
    /// resumed twice. The thread is let go once, at teardown.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_in_flight_on_a_lost_server_continues_warm_on_the_successor() {
        let (orch, _requests, scripted) = pooled_fixture().await;
        let on_lost_server = lose_a_turn_in_flight(&orch, &scripted).await;

        let successors = successor_turns(&orch).await;
        let successor = scripted.sent_to(1);
        assert_eq!(
            successors.len(),
            1,
            "exactly one successor turn: {successors:?}; successor server got {:?}",
            thread_lifecycle(&successor)
        );
        assert_eq!(
            successors[0].1.as_deref(),
            Some("run-pool"),
            "the successor turn runs on the same run"
        );
        assert_eq!(
            scripted.sent_to(0).len(),
            on_lost_server,
            "nothing more reaches the lost server"
        );
        assert_eq!(
            scripted.servers_started(),
            2,
            "the successor is the only server started after the loss"
        );
        assert_eq!(successor[0]["method"], "thread/goal/get");
        assert_eq!(
            thread_lifecycle(&successor),
            [
                pair("thread/resume", "thread-fresh"),
                pair("turn/start", "thread-fresh"),
            ],
            "one resume of the original thread, then its one successor turn"
        );
        assert_eq!(
            turn_end_reason(&orch, "turn-pool").await.as_deref(),
            Some("codex_server_lost")
        );

        let server = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .server()
            .clone();
        let stopped = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::kill_session_with_reason(
                &stopped,
                "run-pool",
                "user_stop",
                crate::orchestrator::lifecycle::TerminalPolicy::Finalize,
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert!(server.settle_releases(std::time::Duration::from_secs(10)));
        assert_eq!(
            thread_lifecycle(&scripted.sent_to(1))[2..],
            [pair("thread/unsubscribe", "thread-fresh")],
            "let go once, at teardown"
        );
    }

    /// The same loss on a session whose job now asks for another Codex model: the
    /// resumed attachment cannot be reused, so the continuation funnel lets
    /// it go and the successor launches cold on a dedicated server, which
    /// resumes the ORIGINAL thread and sends the one successor turn on it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_in_flight_on_a_lost_server_continues_cold_when_its_model_changed() {
        let (orch, _requests, scripted) = pooled_fixture().await;
        orch.db
            .local
            .execute(
                "UPDATE jobs SET model = 'gpt-5-other' WHERE id = 'job-pool'",
                (),
            )
            .await
            .unwrap();
        lose_a_turn_in_flight(&orch, &scripted).await;

        let successors = successor_turns(&orch).await;
        let runs = orch
            .db
            .local
            .query_all(
                "SELECT id || ':' || status || ':' || COALESCE(exit_reason, '') FROM runs WHERE job_id = 'job-pool'",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
        let errors = orch
            .db
            .local
            .query_all(
                "SELECT event_type || ':' || substr(data, 1, 300) FROM events
                  WHERE run_id IS NOT NULL AND run_id != 'run-pool' AND event_type LIKE '%error%'",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
        let evidence = format!(
            "successors {successors:?}; runs {runs:?}; errors {errors:?}; servers {:?}",
            (0..scripted.servers_started())
                .map(|server| thread_lifecycle(&scripted.sent_to(server)))
                .collect::<Vec<_>>()
        );
        assert_eq!(successors.len(), 1, "exactly one successor: {evidence}");
        assert_ne!(
            successors[0].1.as_deref(),
            Some("run-pool"),
            "a cold successor is a new run: {evidence}"
        );
        assert_eq!(scripted.servers_started(), 3, "{evidence}");
        assert_eq!(
            thread_lifecycle(&scripted.sent_to(1)),
            [
                pair("thread/resume", "thread-fresh"),
                pair("thread/unsubscribe", "thread-fresh"),
            ],
            "the pooled successor resumed the thread and let it go once: {evidence}"
        );
        assert_eq!(
            thread_lifecycle(&scripted.sent_to(2)),
            [
                pair("thread/resume", "thread-fresh"),
                pair("turn/start", "thread-fresh"),
            ],
            "the dedicated successor resumed the original thread: {evidence}"
        );
        assert_eq!(
            turn_end_reason(&orch, "turn-pool").await.as_deref(),
            Some("codex_server_lost")
        );
    }

    /// Record `run-pool`'s ordinary launch as admission would have, reserving
    /// a stream on the pooled server `server_instance_key`, or a process of
    /// its own when that is `None`.
    async fn admit_run_pool(orch: &Orchestrator, server_instance_key: Option<&str>) {
        let capability = serde_json::json!({
            "class": if server_instance_key.is_some() { "multiplexed_server" } else { "dedicated_process" },
            "lane": "codex-session-process",
            "host_requirement": {"requirement": "resident_on", "host_kind": "runner"},
            "claim": {
                "resident_process_units": 1,
                "server_instance_key": server_instance_key,
                "logical_stream_units": 1,
                "estimated_memory_bytes": null
            },
            "supports_warm_reuse": true
        });
        orch.db
            .local
            .execute(
                "INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane,
                         launch_key, claim_json, priority, enqueue_seq, state, lease_generation,
                         created_at, updated_at)
                 VALUES ('req-pool', 'private-runtime', 'codex-session-process',
                         'ordinary:run-pool', ?1, 0, 1, 'leased', 1, 1, 1)",
                (capability["claim"].to_string(),),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO prepared_ordinary_launches(request_id, job_id, run_id, session_id,
                         turn_id, execution_id, prompt, reason, session_start_json, model,
                         agent_config_json, runtime_capability_json, created_at)
                 VALUES ('req-pool', 'job-pool', 'run-pool', 'session-pool', 'turn-pool', '',
                         'hi', 'initial', '{\"kind\":\"new\",\"session_id\":\"session-pool\"}',
                         'gpt-coverage', 'null', ?1, 1)",
                (capability.to_string(),),
            )
            .await
            .unwrap();
    }

    async fn launch_route(orch: &Orchestrator) -> (Option<String>, Option<String>) {
        orch.db
            .local
            .query_opt(
                "SELECT route, pool_ineligible_reason FROM prepared_ordinary_launches
                  WHERE run_id = 'run-pool'",
                (),
                |row| {
                    Ok((
                        cairn_db::storage::RowExt::opt_text(row, 0)?,
                        cairn_db::storage::RowExt::opt_text(row, 1)?,
                    ))
                },
            )
            .await
            .unwrap()
            .unwrap()
    }

    /// An ordinary session starts what admission reserved for it, through the
    /// production launch: one admitted onto the pool starts as a thread there,
    /// keyed exactly as admission keyed it; one admitted to a process of its
    /// own starts one; and one admitted onto the pool whose host can no longer
    /// pool it (its lineage socket is down) starts in a process of its own,
    /// with the reason written on its launch.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_ordinary_session_starts_where_it_was_admitted() {
        use crate::backends::{backend_for_name, launch};
        let config = |orch: &Orchestrator| {
            let orch = orch.clone();
            async move {
                let mut config = crate::orchestrator::launch_coverage_tests::config(
                    "run-pool",
                    "session-pool",
                    "gpt-coverage",
                    false,
                );
                config.account_id = pinned_account(&orch).await;
                config
            }
        };
        let try_start = |orch: &Orchestrator, config: SessionConfig| {
            let orch = orch.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    launch::start_session(
                        &orch,
                        "codex",
                        backend_for_name(Some("codex")).as_ref(),
                        config,
                    )
                })
                .await
                .unwrap()
            }
        };
        let start = |orch: &Orchestrator, config: SessionConfig| {
            let started = try_start(orch, config);
            async move { started.await.unwrap() }
        };

        // Admitted onto the pool, on a host that can pool it.
        let (orch, _requests, scripted) = pooled_fixture().await;
        orch.run_bearers.mark_callback_socket_live();
        let pooled = config(&orch).await;
        let auth = pooled
            .identity
            .as_ref()
            .unwrap()
            .codex_auth
            .clone()
            .unwrap();
        let placement = CodexBackend
            .ordinary_placement(&orch, pooled.identity.as_ref())
            .unwrap();
        assert_eq!(
            placement.server_instance_key.as_deref(),
            Some(super::super::placement::pool_key(&orch, &auth).as_str()),
            "admission keys the launch as the live pool keys its server"
        );
        assert_eq!(placement.pool_ineligible_reason, None);
        let key = placement.server_instance_key.clone().unwrap();
        let slot = orch.codex_pool.reserve_slot(&key);
        admit_run_pool(&orch, Some(&slot.concrete_key())).await;
        let admitted = orch.codex_pool.admit("run-pool", slot);
        start(&orch, pooled).await;
        drop(admitted);
        let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
        assert_eq!(
            attachment.kind(),
            super::super::pool::AttachmentKind::Session
        );
        assert_eq!(scripted.servers_started(), 1);
        assert_eq!(
            thread_lifecycle(&scripted.sent_to(0))[..2],
            [pair("thread/start", ""), pair("turn/start", "thread-fresh")]
        );

        // Admitted to a process of its own: it starts one, pool or no pool.
        let (orch, _requests, scripted) = pooled_fixture().await;
        orch.run_bearers.mark_callback_socket_live();
        admit_run_pool(&orch, None).await;
        let dedicated = config(&orch).await;
        start(&orch, dedicated).await;
        assert!(orch.process_state.pooled_attachment("run-pool").is_none());
        assert_eq!(scripted.servers_started(), 1);
        assert!(
            scripted
                .sent_to(0)
                .iter()
                .any(|request| request["method"] == "mcpServerStatus/list"),
            "a dedicated server checks its own MCP attachment"
        );

        // Admitted onto the pool, but its start holds no slot there: refused,
        // never started dedicated on capacity nobody reserved.
        let (orch, _requests, scripted) = pooled_fixture().await;
        admit_run_pool(&orch, Some("codex:stale@codex-1")).await;
        let stranded = config(&orch).await;
        let refused = try_start(&orch, stranded).await.unwrap_err();
        assert!(refused.contains("holds no slot"), "{refused}");
        assert!(orch.process_state.pooled_attachment("run-pool").is_none());
        assert_eq!(scripted.servers_started(), 0, "nothing started");
    }

    /// `run-pool`'s admission as a leased launch would see it, made
    /// launchable: its turn awaits launch, and its model is a Codex one.
    async fn leased_launch(
        orch: &Orchestrator,
        admitted: Option<&str>,
    ) -> (
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        admit_run_pool(orch, admitted).await;
        orch.db
            .local
            .execute_script(
                "UPDATE turns SET state = 'pending' WHERE id = 'turn-pool';
                 UPDATE prepared_ordinary_launches SET model = 'gpt-5.4' WHERE request_id = 'req-pool';",
            )
            .await
            .unwrap();
        (
            cairn_core_base::storage::get_admission_request(&orch.db.local, "req-pool")
                .await
                .unwrap()
                .unwrap(),
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req-pool")
                .await
                .unwrap()
                .unwrap(),
        )
    }

    /// `req-pool`'s state, place in line, and the server its claim names.
    async fn admission_row(orch: &Orchestrator) -> (String, i64, Option<String>) {
        orch.db
            .local
            .query_opt(
                "SELECT state, enqueue_seq,
                        COALESCE(json_extract(claim_json, '$.serverInstanceKey'),
                                 json_extract(claim_json, '$.server_instance_key'))
                   FROM runtime_admission_requests WHERE request_id = 'req-pool'",
                (),
                |row| {
                    Ok((
                        cairn_db::storage::RowExt::text(row, 0)?,
                        cairn_db::storage::RowExt::i64(row, 1)?,
                        cairn_db::storage::RowExt::opt_text(row, 2)?,
                    ))
                },
            )
            .await
            .unwrap()
            .unwrap()
    }

    /// A leased launch whose placement changed while it waited is sent back
    /// to the queue in its place, re-admitted as it now stands, before
    /// anything starts: a launch admitted on another pool key (here, an
    /// older Codex release) and one whose host stopped serving its lineage
    /// socket. Its recorded route follows it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_launch_whose_placement_changed_is_readmitted_before_it_starts() {
        let start =
            |orch: &Orchestrator,
             lease: cairn_core_base::storage::AdmissionRequest,
             snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch| {
                let orch = orch.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        crate::execution::jobs::start_leased_for_test(&orch, lease, snapshot, None)
                    })
                    .await
                    .unwrap()
                    .unwrap()
                }
            };

        // Admitted on an older release's key.
        let (orch, _requests, scripted) = pooled_fixture().await;
        orch.run_bearers.mark_callback_socket_live();
        let (lease, snapshot) = leased_launch(&orch, Some("codex:stale@codex-0.0.1")).await;
        assert!(!start(&orch, lease, snapshot).await, "nothing started");
        let now = CodexBackend.ordinary_placement(&orch, None).unwrap();
        assert_eq!(
            admission_row(&orch).await,
            ("queued".to_string(), 1, now.server_instance_key.clone()),
            "back in its place, admitted as it now stands"
        );
        assert_eq!(
            launch_route(&orch).await.0.as_deref(),
            Some(if now.server_instance_key.is_some() {
                "pooled"
            } else {
                "dedicated"
            })
        );
        assert_eq!(scripted.servers_started(), 0);

        // Admitted onto the pool; the lineage socket is down at its start.
        let (orch, _requests, scripted) = pooled_fixture().await;
        let (lease, snapshot) = leased_launch(&orch, Some("codex:k@codex-1#codex-pool-1-0")).await;
        assert!(!start(&orch, lease, snapshot).await, "nothing started");
        assert_eq!(admission_row(&orch).await, ("queued".to_string(), 1, None));
        assert_eq!(
            launch_route(&orch).await,
            (
                Some("dedicated".to_string()),
                Some("no_lineage_socket".to_string())
            )
        );
        assert_eq!(scripted.servers_started(), 0);
    }

    /// A pooled session resumed on a successor after its server was lost:
    /// its admission names the successor, so the lease charges that server.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovered_session_s_claim_names_its_successor() {
        let (orch, _requests, scripted) = pooled_fixture().await;
        admit_run_pool(&orch, Some("codex:k@codex-1#lost")).await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state = 'active' WHERE request_id = 'req-pool'",
                (),
            )
            .await
            .unwrap();
        start_pooled(&orch, super::super::pool::AttachmentKind::Session).await;
        orch.process_state.set_current_turn_id("run-pool", None);
        let lost = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .identity()
            .clone();
        scripted.streams.lock().unwrap().clear();
        assert!(eventually(|| orch
            .process_state
            .pooled_attachment("run-pool")
            .is_some_and(
                |current| current.identity().server_id != lost.server_id
            )));
        let successor = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .identity()
            .server_id
            .clone();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let claimed = admission_row(&orch).await.2;
            if claimed
                .as_deref()
                .is_some_and(|key| key.ends_with(&format!("#{successor}")))
                || std::time::Instant::now() > deadline
            {
                assert!(
                    claimed.unwrap().ends_with(&format!("#{successor}")),
                    "the claim names the successor"
                );
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// A shard whose server cannot be recorded is never published: the open
    /// fails, the started process is let go, and the pool holds nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shard_it_cannot_record_is_never_published() {
        let (orch, _requests, scripted) = pooled_fixture().await;
        orch.db
            .local
            .exclusive(|conn| {
                Box::pin(async move {
                    conn.execute("DROP TABLE codex_pool_servers", ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        let auth = CodexAuth::OAuthToken(live_subscription());
        let refused = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || acquire_shard(&orch, &auth, None).err())
                .await
                .unwrap()
        }
        .expect("the open is refused");
        assert!(refused.contains("could not record"), "{refused}");
        assert_eq!(scripted.servers_started(), 1, "it was started, then let go");
        assert!(
            orch.codex_pool.snapshot().servers.is_empty(),
            "nothing published"
        );
    }

    /// One hundred ordinary Codex launches queued on one pool key, promoted
    /// by the real admission pass (lease, pin, detached start, ticket to
    /// thread): their attachments and their concrete active claims split 64
    /// and 36 across two servers, which are charged two units in all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_hundred_admitted_launches_fill_two_shards_charged_two_units() {
        let (orch, _requests, scripted) = pooled_fixture().await;
        scripted
            .unique_threads
            .store(true, std::sync::atomic::Ordering::SeqCst);
        orch.run_bearers.mark_callback_socket_live();
        orch.update_settings(crate::models::UpdateSettings {
            private_dedicated_process_capacity: Some(2),
            ..Default::default()
        })
        .unwrap();
        let key = CodexBackend
            .ordinary_placement(&orch, None)
            .and_then(|placement| placement.server_instance_key)
            .expect("the fixture's identity pools");
        const LAUNCHES: u32 = 100;
        for n in 1..=LAUNCHES {
            orch.db.local.execute_script(format!("\
                INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)\
                    VALUES('job-{n}', 'project-pool', 'issue-pool', 'builder{n}', 'builder{n}', 'running', 'session-{n}', 1, 1);\
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)\
                    VALUES('session-{n}', 'job-{n}', 'codex', 'open', 1, 1, 1);\
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)\
                    VALUES('run-{n}', 'project-pool', 'job-{n}', 'starting', 'session-{n}', 1, 1);\
                INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)\
                    VALUES('turn-{n}', 'session-{n}', 'run-{n}', 'job-{n}', 1, 'pending', 'resume', 1, 1);\
                INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)\
                    VALUES('event-{n}', 'run-{n}', 'turn-{n}', 1, 'user', '{{\"eventType\":\"user\",\"content\":\"go {n}\",\"isError\":false}}', 1, 1);\
                INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane, launch_key, claim_json, priority, enqueue_seq, state, lease_owner, lease_generation, lease_expires_at, created_at, updated_at)\
                    VALUES('req-{n}', 'private-runtime', 'codex-session-process', 'ordinary:run-{n}', '{{\"residentProcessUnits\":1,\"serverInstanceKey\":\"{key}\",\"logicalStreamUnits\":1}}', 0, {n}, 'queued', NULL, 0, NULL, 1, 1);"
            )).await.unwrap();
            cairn_core_base::storage::persist_prepared_ordinary_launch(
                &orch.db.local,
                cairn_core_base::storage::PreparedOrdinaryLaunch {
                    launch_branch: None,
                    resume_json: None,
                    request_id: format!("req-{n}"),
                    job_id: format!("job-{n}"),
                    run_id: format!("run-{n}"),
                    session_id: format!("session-{n}"),
                    turn_id: format!("turn-{n}"),
                    execution_id: String::new(),
                    prompt: format!("go {n}"),
                    reason: crate::models::TurnStartReason::FollowUp,
                    session_start: cairn_core_base::storage::PreparedSessionStart::New {
                        session_id: format!("session-{n}"),
                    },
                    model: "gpt-5.4".into(),
                    agent_config: serde_json::Value::Null,
                    output_schema: None,
                    runtime_capability: serde_json::from_value(serde_json::json!({
                        "class": "multiplexed_server",
                        "lane": "codex-session-process",
                        "host_requirement": {"requirement": "resident_on", "host_kind": "runner"},
                        "claim": {
                            "resident_process_units": 1,
                            "server_instance_key": key,
                            "logical_stream_units": 1,
                            "estimated_memory_bytes": null
                        },
                        "supports_warm_reuse": true,
                        "provider": "codex"
                    }))
                    .unwrap(),
                    provider_account_id: None,
                    identity_override: None,
                    origin: cairn_core_base::storage::LaunchOrigin::Background,
                    created_at: 1,
                },
            )
            .await
            .unwrap();
        }
        orch.mark_startup_recovery_ready();
        let began = std::time::Instant::now();
        crate::execution::jobs::promote_private_lane(&orch, "codex-session-process");
        let attached = |orch: &Orchestrator| {
            (1..=LAUNCHES)
                .filter_map(|n| orch.process_state.pooled_attachment(&format!("run-{n}")))
                .map(|attachment| attachment.identity().server_id.clone())
                .collect::<Vec<_>>()
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        let active = |orch: &Orchestrator| {
            let db = orch.db.local.clone();
            async move {
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM runtime_admission_requests
                      WHERE request_id LIKE 'req-%' AND state = 'active'",
                    (),
                )
                .await
                .unwrap()
                .unwrap_or(0)
            }
        };
        while (attached(&orch).len() < LAUNCHES as usize
            || active(&orch).await < i64::from(LAUNCHES))
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let elapsed = began.elapsed();
        let states = orch
            .db
            .local
            .query_all(
                "SELECT state || ':' || COALESCE(failure_detail, '') FROM runtime_admission_requests
                  WHERE request_id LIKE 'req-%' GROUP BY state, failure_detail",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
        let servers = attached(&orch);
        assert_eq!(
            servers.len(),
            LAUNCHES as usize,
            "every launch attached; admission rows {states:?}"
        );
        let split = |keys: Vec<String>| {
            let mut per: BTreeMap<String, usize> = BTreeMap::new();
            for key in keys {
                *per.entry(key).or_default() += 1;
            }
            let mut counts: Vec<usize> = per.values().copied().collect();
            counts.sort_unstable();
            (per, counts)
        };
        let (by_server, counts) = split(servers);
        assert_eq!(counts, [36, 64], "attachments per server");
        assert_eq!(scripted.servers_started(), 2);
        let claims = orch
            .db
            .local
            .query_all(
                "SELECT COALESCE(json_extract(claim_json, '$.serverInstanceKey'), '')
                   FROM runtime_admission_requests WHERE request_id LIKE 'req-%' AND state = 'active'",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
        let (by_claim, claim_counts) = split(claims);
        assert_eq!(claim_counts, [36, 64], "concrete active claims per server");
        for (server, count) in &by_server {
            assert_eq!(
                by_claim.get(&super::super::pool::concrete_key(&key, server)),
                Some(count),
                "each claim names the server its thread is on"
            );
        }
        cairn_core_base::storage::enqueue_admission_request(
            &orch.db.local,
            cairn_core_base::storage::NewAdmissionRequest {
                request_id: "dedicated".into(),
                workspace_key: "private-runtime".into(),
                resource_lane: "codex-session-process".into(),
                launch_key: "dedicated".into(),
                resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                    resident_process_units: 1,
                    server_instance_key: None,
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                    requires_network: false,
                },
                urgent: false,
                now: 1,
            },
        )
        .await
        .unwrap();
        let decision = cairn_core_base::storage::lease_next_admission_within(
            &orch.db.local,
            "private-runtime",
            "codex-session-process",
            "runner",
            10,
            300,
            cairn_core_base::storage::RuntimeResourceCapacity {
                resident_process_units: 2,
                logical_stream_units: u32::MAX,
            },
            None,
            None,
            cairn_core_base::storage::MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert!(
            matches!(
                decision,
                cairn_core_base::storage::LeaseDecision::Blocked {
                    shortfall: cairn_core_base::storage::LaneShortfall::Units { active: 2, .. },
                    ..
                }
            ),
            "two servers, two units: {decision:?}"
        );
        println!(
            "codex pool admission stress: {LAUNCHES} launches promoted, leased, pinned and attached in {elapsed:?}; per server {counts:?}"
        );
    }

    /// One hundred sessions on one key take exactly two shards (64 and 36),
    /// each with one open server row, and the lane is charged two units for
    /// them. Records how long each slot took, for execution's review.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_hundred_sessions_on_one_key_fill_two_shards_charged_two_units() {
        let (orch, _requests, scripted) = pooled_fixture().await;
        orch.run_bearers.mark_callback_socket_live();
        let auth = CodexAuth::OAuthToken(live_subscription());
        let held = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                (0..100)
                    .map(|_| {
                        let began = std::time::Instant::now();
                        let (server, ticket, _) = acquire_shard(&orch, &auth, None).unwrap();
                        (server.id().to_string(), ticket, began.elapsed())
                    })
                    .collect::<Vec<_>>()
            })
            .await
            .unwrap()
        };
        let mut per_server: BTreeMap<String, usize> = BTreeMap::new();
        for (server, _, _) in &held {
            *per_server.entry(server.clone()).or_default() += 1;
        }
        let mut counts: Vec<usize> = per_server.values().copied().collect();
        counts.sort_unstable();
        assert_eq!(counts, [36, 64]);
        assert_eq!(scripted.servers_started(), 2);
        let open = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM codex_pool_servers WHERE exited_at IS NULL AND resource_lane = 'codex-session-process'",
                (),
            )
            .await
            .unwrap()
            .unwrap_or(0);
        assert_eq!(open, 2);

        // A process of its own waits under a ceiling of two units, and leases
        // under three: the two servers are charged one unit each.
        cairn_core_base::storage::enqueue_admission_request(
            &orch.db.local,
            cairn_core_base::storage::NewAdmissionRequest {
                request_id: "dedicated".into(),
                workspace_key: "w".into(),
                resource_lane: "codex-session-process".into(),
                launch_key: "dedicated".into(),
                resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                    resident_process_units: 1,
                    server_instance_key: None,
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                    requires_network: false,
                },
                urgent: false,
                now: 1,
            },
        )
        .await
        .unwrap();
        let lease = |units: u32| {
            let db = orch.db.local.clone();
            async move {
                cairn_core_base::storage::lease_next_admission_within(
                    &db,
                    "w",
                    "codex-session-process",
                    "runner",
                    10,
                    300,
                    cairn_core_base::storage::RuntimeResourceCapacity {
                        resident_process_units: units,
                        logical_stream_units: u32::MAX,
                    },
                    None,
                    None,
                    cairn_core_base::storage::MemoryPriority::Interactive,
                    None,
                    None,
                    None,
                )
                .await
                .unwrap()
            }
        };
        assert!(matches!(
            lease(2).await,
            cairn_core_base::storage::LeaseDecision::Blocked {
                shortfall: cairn_core_base::storage::LaneShortfall::Units { active: 2, .. },
                ..
            }
        ));
        assert!(matches!(
            lease(3).await,
            cairn_core_base::storage::LeaseDecision::Leased(_)
        ));

        let mut timings: Vec<u128> = held.iter().map(|(_, _, took)| took.as_micros()).collect();
        timings.sort_unstable();
        println!(
            "codex pool stress: 100 slots on one key; per-slot micros min {} p50 {} p90 {} max {}; shards {counts:?}",
            timings[0], timings[50], timings[90], timings[99]
        );
    }

    mod pool_admission {
        include!("pool_admission_tests.rs");
    }

    mod pool_rollout {
        include!("pool_rollout_tests.rs");
    }

    /// A message replacement installed with `continuation`, whose successor
    /// is `run` on turn `turn-<id>`.
    async fn install_replacement(
        db: &cairn_core_base::storage::LocalDb,
        id: &str,
        run: &str,
        continuation: &crate::execution::jobs::replacement::ReplacementContinuation,
    ) {
        db.execute(
            "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                 expected_history_revision, send_generation, target_delivery_id, target_revision,
                 captured_turn_id, old_session_id, replacement_payload, cut_event_id,
                 cut_item_ordinal, continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at)
             VALUES (?1, 'job', ?1, '{}', 0, 0, 'delivery-b', 0, 'old-turn', 'session-prior',
                 '{\"text\":\"fixed\"}', 'cut', 0, ?2, 'installed', ?1, 'turn-' || ?1, ?3,
                 'event-' || ?1, (SELECT COUNT(*) + 1 FROM message_replacements), 1)",
            (
                id.to_string(),
                serde_json::to_string(continuation).unwrap(),
                run.to_string(),
            ),
        )
        .await
        .unwrap();
    }

    /// A prepared native replacement through the production Codex start, on
    /// the scripted app-server: the edit reverts the live thread with the
    /// production RPCs; the prepared run's first start claims the one native
    /// start and resumes the reverted thread with the corrected message alone;
    /// a retry of that run, and a start after a restart, open a fresh thread
    /// whose one turn carries the recorded safe prefix and then the correction,
    /// each once. Nothing forks and nothing resends the replaced message.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_prepared_native_start_resumes_once_and_every_other_start_is_seeded_fresh() {
        use crate::backends::{backend_for_name, launch};
        use crate::execution::jobs::replacement::ReplacementContinuation;
        use cairn_db::storage::RowExt;
        use cairn_models::wire::MessageContent;
        use serde_json::{json, Value};

        const REPLACED: &str = "REPLACED-B";
        const CORRECTED: &str = "CORRECTED-C";
        const SEED: &str = "SAFE PREFIX KEEP-A";

        let requests: Requests = Arc::default();
        let mut orch = crate::orchestrator::models::testing::seeded_orchestrator().await;
        let runtime = crate::orchestrator::models::ModelRuntime {
            codex: Arc::new(ScriptedAppServer::new(requests.clone())),
            host: Arc::new(ScriptedHost),
            ..orch.models_runtime().clone()
        };
        orch.set_models_runtime_for_test(runtime);
        let db = orch.db.local.clone();
        // Every parent the launch and the replacement rows reference, so the
        // pool's enforced foreign keys hold on whichever connection writes.
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-coverage', 'default', 'Coverage', 'COVERAGE', '/tmp', 1, 1);
             INSERT INTO jobs(id, project_id, node_name, uri_segment, status, created_at, updated_at)
                 VALUES ('job', 'project-coverage', 'builder', 'builder', 'running', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-prior', 'project-coverage', 'job', 'starting', 'session-prior', 1, 1),
                        ('run-next', 'project-coverage', 'job', 'starting', 'session-next', 1, 1),
                        ('run-restarted', 'project-coverage', 'job', 'starting', 'session-restarted', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                     created_at, started_at, updated_at)
                 VALUES ('turn-op-native', 'session-next', 'run-next', 'job', 2, 'pending',
                         'correction', 1, 1, 1),
                        ('turn-op-restarted', 'session-restarted', 'run-restarted', 'job', 2,
                         'pending', 'correction', 1, 1, 1);",
        )
        .await
        .unwrap();

        let start = |run: &str, session: &str, text: &str| {
            let mut config = crate::orchestrator::launch_coverage_tests::config(
                run,
                session,
                "gpt-coverage",
                false,
            );
            config.session_start = SessionStart::Resume {
                session_id: session.to_string(),
                backend_id: "thread-s".to_string(),
            };
            config.prompt = text.to_string();
            config.message_content = MessageContent::text(text);
            let orch = orch.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    launch::start_session(
                        &orch,
                        "codex",
                        backend_for_name(Some("codex")).as_ref(),
                        config,
                    )
                })
                .await
                .unwrap()
            }
        };
        let sent_from = |from: usize| requests.lock().unwrap()[from..].to_vec();
        let methods = |sent: &[Value]| {
            sent.iter()
                .map(|request| request["method"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        let input = |text: &str| {
            cairn_models::wire::codex_app_server::build_codex_input(&MessageContent::text(text))
                .unwrap()
        };
        let token = |id: &str| {
            let (db, id) = (db.clone(), id.to_string());
            async move {
                db.query_opt(
                    "SELECT native_start_token FROM message_replacements WHERE id = ?1",
                    (id,),
                    |row| row.opt_text(0),
                )
                .await
                .unwrap()
                .flatten()
            }
        };
        let rows = |turn: &str, event_type: &str| {
            let (db, turn, event_type) = (db.clone(), turn.to_string(), event_type.to_string());
            async move {
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE turn_id = ?1 AND event_type = ?2",
                    (turn, event_type),
                )
                .await
                .unwrap()
                .unwrap_or(0)
            }
        };

        // The message the operator then edits, delivered on the live thread.
        start("run-prior", "session-prior", REPLACED).await.unwrap();
        let delivered = requests.lock().unwrap().len();
        assert_eq!(
            methods(&sent_from(0)),
            ["thread/resume", "mcpServerStatus/list", "turn/start"]
        );

        // The edit's native preparation, as message replacement applies it:
        // through the captured run's live control, the replaced turn stopped
        // and the thread reverted to just before it.
        let thread = crate::backends::stdin::prepare_rewind(
            &orch.process_state,
            "run-prior",
            &codex_rewind("turn-1"),
        )
        .unwrap();
        assert_eq!(thread, "thread-s");
        let prepared = sent_from(delivered);
        assert_eq!(methods(&prepared), ["turn/interrupt", "thread/revert"]);
        assert_eq!(
            prepared[1]["params"],
            json!({"threadId": "thread-s", "beforeTurnId": "turn-1"})
        );

        let boot = orch.boot_at;
        let native = |prepared_boot: i64| ReplacementContinuation::Native {
            conversation_id: thread.clone(),
            fallback_seed: SEED.to_string(),
            prepared_boot,
        };
        install_replacement(&db, "op-native", "run-next", &native(boot)).await;
        install_replacement(&db, "op-restarted", "run-restarted", &native(boot - 1)).await;

        // The prepared run's first start in the boot that reverted the thread.
        let before = requests.lock().unwrap().len();
        start("run-next", "session-next", CORRECTED).await.unwrap();
        let first = sent_from(before);
        assert_eq!(
            methods(&first),
            ["thread/resume", "mcpServerStatus/list", "turn/start"]
        );
        assert_eq!(first[0]["params"]["threadId"], "thread-s");
        assert_eq!(first[2]["params"]["input"], input(CORRECTED));
        assert_eq!(token("op-native").await, Some(format!("{boot}:run-next")));
        assert_eq!(rows("turn-op-native", "system:session_boundary").await, 1);
        assert_eq!(rows("turn-op-native", "user:seed").await, 0);

        // A retry of the same run, its native start spent.
        let before = requests.lock().unwrap().len();
        start("run-next", "session-next", CORRECTED).await.unwrap();
        let retried = sent_from(before);
        assert_eq!(
            methods(&retried),
            ["thread/start", "mcpServerStatus/list", "turn/start"]
        );
        assert_eq!(
            retried[2]["params"]["input"],
            input(&format!("{SEED}\n\n{CORRECTED}"))
        );
        assert_eq!(token("op-native").await, Some(format!("{boot}:run-next")));
        assert_eq!(rows("turn-op-native", "system:session_boundary").await, 2);
        assert_eq!(rows("turn-op-native", "user:seed").await, 1);

        // A prepared run first started after the reverting boot ended.
        let before = requests.lock().unwrap().len();
        start("run-restarted", "session-restarted", CORRECTED)
            .await
            .unwrap();
        let restarted = sent_from(before);
        assert_eq!(
            methods(&restarted),
            ["thread/start", "mcpServerStatus/list", "turn/start"]
        );
        assert_eq!(
            restarted[2]["params"]["input"],
            input(&format!("{SEED}\n\n{CORRECTED}"))
        );
        assert_eq!(token("op-restarted").await, None);
        assert_eq!(
            rows("turn-op-restarted", "system:session_boundary").await,
            1
        );
        assert_eq!(rows("turn-op-restarted", "user:seed").await, 1);

        let after_edit = sent_from(delivered);
        assert!(!methods(&after_edit).iter().any(|m| m == "thread/fork"));
        let turns: Vec<String> = after_edit
            .iter()
            .filter(|request| request["method"] == "turn/start")
            .map(|request| request["params"].to_string())
            .collect();
        assert_eq!(turns.len(), 3);
        for turn in &turns {
            assert_eq!(turn.matches(CORRECTED).count(), 1, "{turn}");
            assert_eq!(turn.matches(REPLACED).count(), 0, "{turn}");
        }
        assert_eq!(turns.iter().filter(|turn| turn.contains(SEED)).count(), 2);
    }
}
