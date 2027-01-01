use super::thread_params::build_resume_fallback_prompt;
use super::{CodexBackend, CODEX_BACKEND_NAME};
use crate::agent_process::process::ActiveProcess;
use crate::backends::run_state::{
    resolve_run_db, run_job_id, set_session_backend_id, transition_run_to_live,
};
use crate::backends::session_login::{self, LoginRefusal};
use crate::credentials::{
    ApiProvider, CodexAuth, CredentialAccess, LoginError, RoutedProvider, SecretRef,
};
use crate::orchestrator::catalog_discovery::Discovered;
use crate::orchestrator::session::{
    assemble_prompt_segments, base_instructions_from_segments,
    developer_instructions_from_segments, insert_error_event, persist_system_prompt_event,
    select_routed_serving_identity, SelectionMode,
};
use crate::orchestrator::Orchestrator;
use cairn_models::codex::token_requests::renew_for_launch;
use cairn_models::codex::tokens::{CodexAuthState, CodexRefreshFailureKind};
use cairn_models::discovery::{Deadline, DiscoveryFailure};
use cairn_models::interface::session::{
    Cli, CodexModels, CodexNativeTools, CodexResumeLaunch, CodexServer, CodexSpec, CodexToolScope,
    NativeGoal, ProviderSpec, Secret, SecretEnv, ServerLaunch, SessionError, SessionEvents,
    SessionHost, SessionSpec, SessionStart,
};
use cairn_models::managed::codex::CODEX;
use cairn_models::managed::ManagedToolStatus;
use cairn_models::session::codex::models::{
    discover_codex_models, CodexDiscovery, CodexModelsCache,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex};

static CODEX_START_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
use cairn_models::codex::app_server::AppServerClient;
use cairn_session::backends::codex::runtime::CodexRuntime;
use std::thread;

// WHY: The router holds the client, so a failed open must shut down the server explicitly.
struct UnclaimedServer(Option<Arc<AppServerClient>>);

const REAP_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

impl UnclaimedServer {
    fn claim(mut self) {
        self.0 = None;
    }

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

fn resume_guard(orch: &Orchestrator, run_id: &str) -> Box<dyn Fn() -> bool + Send> {
    let orch = orch.clone();
    let run_id = run_id.to_owned();
    let claim = orch
        .process_state
        .admission_claim(&run_id)
        .map(|claim| (claim.request_id, claim.generation));
    Box::new(move || {
        crate::orchestrator::lifecycle::launch_still_wanted(&orch, &run_id, claim.as_ref())
    })
}

fn resolve_codex_cli(
    orch: &Orchestrator,
    host: &dyn SessionHost,
    run_id: &str,
    session_id: Option<&str>,
) -> Result<String, String> {
    crate::orchestrator::models::resolve_managed_cli(orch, host, Cli::Codex, run_id, session_id)
}

pub(crate) fn discover_catalog_blocking(orch: &Orchestrator, deadline: Deadline) -> Discovered {
    match discover_signed_in(orch, deadline) {
        Ok(mut found) => {
            found.models.extend(CodexBackend.declared_models());
            Discovered {
                once_accepted: found
                    .cache
                    .map(|cache| Box::new(move || publish_models_cache(&cache)) as _),
                ..(found.models, None).into()
            }
        }
        Err(failure) => (Vec::new(), Some(failure)).into(),
    }
}

// WHY: a launch refreshes and reads this cache under the start lock with its own login, so
// discovery leaves it alone while one is under way.
fn publish_models_cache(cache: &CodexModelsCache) {
    let Ok(_guard) = CODEX_START_LOCK.try_lock() else {
        return;
    };
    if let Err(error) = cache.publish(&super::cairn_codex_home()) {
        log::warn!("models: {error}");
    }
}

fn discover_signed_in(
    orch: &Orchestrator,
    deadline: Deadline,
) -> Result<CodexDiscovery, DiscoveryFailure> {
    use cairn_core_base::identity::CredentialStoreExt;

    let codex = &orch.models_runtime().managed.codex;
    let Some(installed) = codex.installed() else {
        return Err(DiscoveryFailure::settled(match codex.status() {
            ManagedToolStatus::Failed(refusal) => refusal,
            ManagedToolStatus::Installing { .. } => {
                "Cairn is installing Codex; its models appear once the install finishes."
                    .to_string()
            }
            _ => "Codex is not installed. Install it in its provider section.".to_string(),
        }));
    };
    let auth = orch
        .provider_metadata()
        .map_err(DiscoveryFailure::transient)?
        .and_then(|metadata| metadata.resolve(None, None).codex_auth)
        .ok_or_else(|| {
            DiscoveryFailure::settled("Codex models are not discovered yet. Sign in to Codex or add an OpenAI API key in Settings → Providers.")
        })?;
    let access = CredentialAccess::NoPrompt;
    let state = open_oauth_state(orch, &auth, access)
        .map_err(|error| DiscoveryFailure::transient(error.to_string()))?;
    if let Some(state) = &state {
        renew_for_launch(orch, orch.subscriptions(), state, access).map_err(|failure| {
            DiscoveryFailure {
                transient: failure.kind != CodexRefreshFailureKind::Unrecoverable,
                ..DiscoveryFailure::settled(failure.operator_message())
            }
        })?;
    }
    let login = codex_login(orch, &auth, state.as_ref(), access).map_err(|error| match error {
        LoginError::Unavailable(reason) => DiscoveryFailure::transient(reason),
        LoginError::Other(reason) => DiscoveryFailure::settled(reason),
    })?;
    let found = discover_codex_models(
        &installed.path.to_string_lossy(),
        login.as_ref(),
        &HashMap::new(),
        deadline,
    )?;
    if found.models.is_empty() {
        return Err(DiscoveryFailure::transient(
            "Codex models are not discovered yet: the signed-in model/list returned no models",
        ));
    }
    Ok(found)
}

type CodexOAuth = (Option<Arc<Mutex<CodexAuthState>>>, Option<String>);

#[doc(hidden)]
pub fn codex_oauth_state(
    orch: &Orchestrator,
    auth: &CodexAuth<SecretRef>,
    access: CredentialAccess,
) -> Result<CodexOAuth, LoginError> {
    let (Some(state), CodexAuth::ManagedLogin { account_id }) =
        (open_oauth_state(orch, auth, access)?, auth)
    else {
        return Ok((None, None));
    };
    renew_for_launch(orch, orch.subscriptions(), &state, access).map_err(|failure| {
        let message = failure.operator_message();
        match failure.kind {
            CodexRefreshFailureKind::Unavailable => LoginError::Unavailable(message),
            _ => LoginError::Other(message),
        }
    })?;
    Ok((Some(state), Some(account_id.clone())))
}

fn open_oauth_state(
    orch: &Orchestrator,
    auth: &CodexAuth<SecretRef>,
    access: CredentialAccess,
) -> Result<Option<Arc<Mutex<CodexAuthState>>>, LoginError> {
    let CodexAuth::ManagedLogin { account_id } = auth else {
        return Ok(None);
    };
    CodexAuthState::open(orch, orch.subscriptions(), account_id, access)
        .map(|state| Some(Arc::new(Mutex::new(state))))
}

fn refused_login(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    auth: &CodexAuth<SecretRef>,
    error: LoginError,
) -> String {
    match &error {
        LoginError::Unavailable(_) => {
            let account_id = super::placement::login_account(orch, auth);
            return session_login::refused_login(orch, run_id, LoginRefusal { account_id, error });
        }
        LoginError::Other(reason)
            if reason != POOL_KEY_DRIFT && reason != super::pool::RESUME_OWNER_GONE =>
        {
            insert_error_event(orch, run_id, session_id, reason);
        }
        LoginError::Other(_) => {}
    }
    error.into()
}

#[doc(hidden)]
pub fn codex_login(
    orch: &Orchestrator,
    auth: &CodexAuth<SecretRef>,
    oauth_state: Option<&Arc<Mutex<CodexAuthState>>>,
    access: CredentialAccess,
) -> Result<Option<Secret<serde_json::Value>>, LoginError> {
    match (auth, oauth_state) {
        (CodexAuth::ManagedLogin { .. }, Some(state)) => {
            let guard = state
                .lock()
                .map_err(|_| "Codex auth state lock poisoned".to_string())?;
            Ok(Some(
                orch.subscriptions().codex_session_login(orch, &guard)?,
            ))
        }
        (CodexAuth::ApiKey(slot), _) => {
            let key = orch.resolve_provider_api_key_with_access(
                ApiProvider::OpenAI,
                slot,
                "Codex sign-in",
                access,
            )?;
            Ok(Some(Secret::new(serde_json::json!({
                "type": "apiKey",
                "apiKey": key.expose(),
            }))))
        }
        _ => Ok(None),
    }
}

#[doc(hidden)]
pub fn tool_scope(config: &SessionConfig) -> CodexToolScope {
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
        Err("Codex discovery requires the managed Codex CLI".to_string())
    }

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

    fn native_tools_removed(&self) -> Result<(), String> {
        Ok(())
    }

    fn start_session(
        &self,
        mut config: SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        if config.is_ephemeral_call {
            return start_pooled_thread(config, orch, super::pool::AttachmentKind::OneShot, None);
        }
        let run_db = resolve_run_db(CODEX_BACKEND_NAME, orch, &config.run_id)?;

        if let OrdinaryStart::Pooled(ticket) = ordinary_start(orch, &config)? {
            return start_pooled_thread(config, orch, super::pool::AttachmentKind::Session, ticket);
        }
        prepare_native_start(orch, &run_db, &mut config)?;

        let still_wanted = resume_guard(orch, &config.run_id);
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
        let refused = |error| {
            refused_login(
                orch,
                &config.run_id,
                session_id.as_deref(),
                &codex_auth,
                error,
            )
        };
        let access = config.credential_access;
        let (oauth_state, account_id) =
            codex_oauth_state(orch, &codex_auth, access).map_err(refused)?;
        let login =
            codex_login(orch, &codex_auth, oauth_state.as_ref(), access).map_err(refused)?;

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
        let start_folder = cairn_common::agent_start::ready().inspect_err(|error| {
            insert_error_event(orch, &config.run_id, session_id.as_deref(), error);
        })?;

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
                    cwd: &start_folder,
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

        // WHY: Codex can request token refresh while thread/start is still awaiting its reply.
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
        let resume_deadline = client.request_deadline();
        let unclaimed = UnclaimedServer(Some(client));

        let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
        let prompt_segments = assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
            workspace_instructions.as_deref(),
            config.project_preferences.as_deref(),
            config.project_instructions.as_deref(),
            config.system_prompt_content.as_deref(),
            config.system_prompt_dynamic_tail.as_deref(),
        );

        let resume_fallback = {
            let run_db = run_db.clone();
            let start = config.session_start.clone();
            let prompt = config.prompt.clone();
            let author = config.opening_author;
            Box::new(move || build_resume_fallback_prompt(&run_db, &start, &prompt, author))
                as Box<dyn FnMut() -> Option<String> + Send>
        };
        let spec = SessionSpec {
            start: config.session_start.clone(),
            model: config.model.as_ref().map(|model| model.to_string()),
            effort: config.reasoning_effort.clone(),
            approval: crate::backends::approval_mode(config.permissions.fence),
            output_schema: config.output_schema.clone(),
            cwd: start_folder,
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
                resume_launch: Some(CodexResumeLaunch {
                    deadline: resume_deadline,
                    still_wanted,
                }),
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
        transition_run_to_live(CODEX_BACKEND_NAME, orch, &run_db, &config.run_id)?;
        orch.start_attempts.delivering_input(&config.run_id);
        let opened = control.open_turn(
            &config.message_content.with_text(config.prompt.clone()),
            config.opening_author,
        );
        let opened = keep_unconfirmed_opening(orch, &config.run_id, control.as_mut(), opened);
        orch.start_attempts.input_answered(&config.run_id, opened)?;
        crate::backends::rewind_checkpoint::bind_delivered_turn(
            &run_db,
            &config.run_id,
            None,
            control.delivery_receipt(),
        );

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

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        use crate::backends::one_shot::{
            instructions, map_one_shot_error, map_open_error, one_shot_timeout,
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
        let account_id = selection.account_id.clone();
        let serve = || -> Result<CompletionOutcome, CompletionError> {
            let codex_auth = selection.identity.codex_auth.as_ref().ok_or_else(|| {
                CompletionError::Upstream(crate::backends::codex::NO_CODEX_CREDENTIAL.to_string())
            })?;
            let (server, ticket, _) =
                acquire_shard(orch, codex_auth, None, CredentialAccess::PromptAllowed)
                    .map_err(|error| CompletionError::Upstream(error.into()))?;
            let extras = request.options.clone();
            let spec = SessionSpec {
                start: SessionStart::New {
                    session_id: uuid::Uuid::new_v4().to_string(),
                },
                model: Some(request.model.clone()),
                effort: extras.reasoning_effort,
                approval: ApprovalMode::Deny,
                output_schema: request.output_schema.clone(),
                cwd: cairn_common::agent_start::ready().map_err(CompletionError::Upstream)?,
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
                    resume_launch: None,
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
                .map_err(|error| CompletionError::Upstream(error.into()))?;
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
                usage: reply
                    .usage
                    .as_ref()
                    .map(cairn_models::usage::metered)
                    .unwrap_or_default()
                    .with_cost(None),
                latency_ms,
                account_id: selection.account_id,
                segment_stats: None,
            })
        };
        serve().map_err(CompletionFailure::on_account(account_id))
    }

    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::PooledSessions
    }

    fn supports_resume(&self) -> bool {
        true
    }

    fn supports_warm_processes(&self) -> bool {
        true
    }

    fn ordinary_placement(
        &self,
        orch: &Orchestrator,
        identity: Option<&cairn_core_base::identity::RuntimeIdentity>,
        access: CredentialAccess,
    ) -> Result<Option<crate::backends::OrdinaryPlacement>, LoginRefusal> {
        let Ok(capability) = self.runtime_launch_capability(&crate::backends::RuntimeLaunch {
            is_ephemeral_call: false,
            server_instance_key: None,
        }) else {
            return Ok(None);
        };
        let host = capability.host_requirement;
        let auth = identity
            .cloned()
            .or_else(|| orch.get_identity())
            .and_then(|identity| identity.codex_auth);
        super::placement::codex_placement(orch, auth.as_ref(), &host, access)
            .map(|placement| Some(placement.into()))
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
                    // WHY: Calls are classified before routing picks an account and start outside ordinary admission.
                    server_instance_key: launch.server_instance_key.clone(),
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                },
                supports_warm_reuse: true,
            });
        }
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
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::PooledSessions,
            max_concurrency: None,
        }
    }
}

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

pub(super) fn pooled_mcp_attachment(orch: &Orchestrator) -> cairn_models::session::mcp::McpServer {
    crate::config::mcp_setup::runner_stdio_attachment(orch, None)
}

fn server_pid(client: &cairn_models::codex::app_server::AppServerClient) -> Option<u32> {
    client
        .child_handle()
        .lock()
        .ok()
        .and_then(|child| child.as_ref().map(|child| child.id()))
}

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
    let (server, ticket, _) =
        acquire_shard(orch, codex_auth, None, CredentialAccess::PromptAllowed)?;
    Ok(cairn_models::image::codex::CodexImages {
        session_host: orch.models_runtime().host.clone(),
        server: server.router(),
        codex_home: super::cairn_codex_home(),
        http: cairn_models::image::http::HttpImages,
        slot: Some(Box::new(ticket)),
    })
}

pub(crate) struct ThreadSnapshot<'a> {
    pub(crate) settings: &'a crate::execution::jobs::replacement::RecordedSettings,
    pub(crate) account: &'a str,
    pub(crate) source_thread: &'a str,
    pub(crate) through_turn: &'a str,
    pub(crate) run_id: &'a str,
    pub(crate) prompt: &'a str,
    pub(crate) timeout: std::time::Duration,
    pub(crate) refused_calls: u32,
    pub(crate) owner: crate::execution::jobs::rollover::SnapshotOwner<'a>,
}

// WHY: the parent's own server is its thread's live writer and holds its account, so the
// snapshot opens there or not at all.
pub(crate) fn snapshot_pooled_thread(
    orch: &Orchestrator,
    snapshot: ThreadSnapshot<'_>,
) -> Result<cairn_models::session::one_shot::OneShotTurn, String> {
    use cairn_models::session::one_shot::{await_one_shot_with, OneShotAllow};
    let settings = snapshot.settings;
    let (server, ticket) = orch
        .codex_pool
        .reserve_slot_beside(snapshot.source_thread)
        .ok_or("the session's thread is not on a live Codex server with room beside it")?;
    let spec = SessionSpec {
        start: SessionStart::Snapshot {
            session_id: uuid::Uuid::new_v4().to_string(),
            source_backend_id: snapshot.source_thread.to_string(),
            through: Some(snapshot.through_turn.to_string()),
        },
        model: settings.model.clone(),
        effort: settings.reasoning_effort.clone(),
        approval: crate::backends::approval_mode(settings.permissions.fence),
        output_schema: None,
        cwd: cairn_common::agent_start::ready()?,
        env: BTreeMap::new(),
        mcp: Some(crate::backends::cairn_servers(&settings.mcp)),
        secrets: SecretEnv::new(),
        account_id: Some(snapshot.account.to_string()),
        provider: ProviderSpec::Codex(CodexSpec {
            server: CodexServer::Shared(server.router()),
            base_instructions: base_instructions_from_segments(&settings.segments),
            developer_instructions: developer_instructions_from_segments(&settings.segments),
            service_tier: settings.service_tier.clone(),
            native_goal: NativeGoal::Leave,
            native_tools: CodexNativeTools::None,
            tool_scope: CodexToolScope::Ordinary,
            resume_launch: None,
            resume_fallback: None,
        }),
    };
    let runtime = orch.models_runtime();
    let mut launched = runtime.codex.open(runtime.host.as_ref(), spec)?;
    let thread_id = launched
        .facts
        .backend_session_id
        .clone()
        .ok_or("Codex opened a snapshot without a thread id")?;
    let SessionEvents::CodexAppServer {
        client,
        notifications: slot,
        current_turn,
    } = &mut launched.events
    else {
        return Err("a pooled Codex snapshot opened with no app-server".to_string());
    };
    let (_attachment, notifications) = server
        .attach(
            &thread_id,
            ticket,
            super::pool::AttachmentKind::OneShot,
            Some(snapshot.run_id),
            None,
            current_turn.clone(),
        )
        .map_err(|refused| refused.to_string())?;
    *slot = Some(notifications);
    let stop = interrupt_thread(client.clone(), thread_id.clone(), current_turn.clone());
    launched.control.open_turn(
        &cairn_models::wire::MessageContent::text(snapshot.prompt),
        cairn_models::interface::session::InputAuthor::Cairn,
    )?;
    let _watch = snapshot.owner.watch(stop);
    Ok(await_one_shot_with(
        launched,
        snapshot.timeout,
        OneShotAllow::RefusedCalls(snapshot.refused_calls),
    ))
}

pub(crate) fn interrupt_thread(
    client: Arc<AppServerClient>,
    thread_id: String,
    current_turn: Arc<Mutex<Option<String>>>,
) -> impl Fn() + Send + 'static {
    move || {
        let turn = current_turn.lock().ok().and_then(|turn| turn.clone());
        let Some(turn) = turn else { return };
        let cause = cairn_models::interface::session::InterruptCause::OneShotStop;
        if let Err(error) = client.interrupt_turn(&thread_id, &turn, cause, None) {
            log::debug!("Could not interrupt the snapshot on Codex thread {thread_id}: {error}");
        }
    }
}

pub(crate) const POOL_KEY_DRIFT: &str = "Codex pool placement changed before launch";

#[cfg(any(test, feature = "test-utils"))]
thread_local! {
    #[doc(hidden)]
    pub static BEFORE_ACQUIRE_SHARD: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[doc(hidden)]
pub fn acquire_shard(
    orch: &Orchestrator,
    codex_auth: &CodexAuth<SecretRef>,
    ticket: Option<super::pool::SlotTicket>,
    access: CredentialAccess,
) -> Result<
    (
        Arc<super::pool::PooledAppServer>,
        super::pool::SlotTicket,
        Option<String>,
    ),
    LoginError,
> {
    let runtime = orch.models_runtime().clone();
    let pool_key = super::placement::pool_key(orch, codex_auth, access)?;
    let admitted = ticket
        .as_ref()
        .is_some_and(|ticket| !ticket.is_loaded_owner());
    let mut ticket = match ticket {
        Some(ticket) if !ticket.matches_pool_key(&pool_key) => return Err(POOL_KEY_DRIFT.into()),
        Some(ticket) => ticket,
        None => orch.codex_pool.reserve_slot(&pool_key),
    };
    let (oauth_state, account_id) = codex_oauth_state(orch, codex_auth, access)?;
    orch.collect_warm_if_needed();

    let codex_auth = codex_auth.clone();
    let key_drifted = || {
        admitted
            && super::placement::pool_key(orch, &codex_auth, access)
                .is_ok_and(|current| current != pool_key)
    };
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(before_start) = BEFORE_ACQUIRE_SHARD.with(|hook| hook.borrow_mut().take()) {
        before_start();
    }
    let login_unavailable = std::cell::Cell::new(false);
    let server = orch
        .codex_pool
        .start_shard(&mut ticket, |server_id| {
            if let Some(floor) = orch.process_floor_refusal() {
                return Err(format!(
                    "not starting a new Codex app-server: {}",
                    floor.describe()
                ));
            }
            let codex_path = runtime.host.resolve_cli(Cli::Codex).map_err(String::from)?;
            if key_drifted() {
                return Err(POOL_KEY_DRIFT.into());
            }
            let login = codex_login(orch, &codex_auth, oauth_state.as_ref(), access).inspect_err(
                |error| {
                    login_unavailable.set(matches!(error, LoginError::Unavailable(_)));
                },
            )?;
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
            let start_folder = cairn_common::agent_start::ready().inspect_err(|_| {
                revoke();
            })?;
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
                        cwd: &start_folder,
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
            let record = cairn_core_base::storage::PoolServerRecord {
                server_id: server_id.to_string(),
                pool_key: pool_key.clone(),
                pid,
                start_token: pid.and_then(cairn_common::process_identity::process_start_token),
                boot_id: cairn_common::process_identity::boot_id(),
                started_at: chrono::Utc::now().timestamp(),
                exited_at: None,
            };
            let anchor = record
                .pid
                .zip(record.start_token.clone())
                .map(
                    |(pid, start_token)| cairn_common::process_identity::ProcessAnchor {
                        pid,
                        start_token,
                    },
                );
            if let Err(error) = record_started_server(orch, record) {
                revoke();
                client.shutdown_and_reap(REAP_BOUND);
                return Err(format!(
                    "not publishing a Codex app-server it could not record: {error}"
                ));
            }
            let memory_watch =
                anchor.and_then(|anchor| orch.agent_memory.register_server(server_id, anchor));
            Ok((
                client,
                super::pool::measured_pool_host(orch, oauth_state.clone(), memory_watch),
            ))
        })
        .map_err(|error| {
            if login_unavailable.get() {
                LoginError::Unavailable(error)
            } else if error == super::pool::RESUME_OWNER_GONE {
                error.into()
            } else if error == POOL_KEY_DRIFT || key_drifted() {
                POOL_KEY_DRIFT.into()
            } else {
                format!("Failed to start Codex app-server pool: {error}").into()
            }
        })?;
    if key_drifted() {
        return Err(POOL_KEY_DRIFT.into());
    }
    Ok((server, ticket, account_id))
}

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

pub(crate) struct PooledSessionRecovery {
    pub(crate) codex_auth: CodexAuth<SecretRef>,
    pub(crate) model: Option<String>,
    pub(crate) effort: Option<String>,
    pub(crate) service_tier: Option<String>,
    pub(crate) resume_params: serde_json::Value,
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Reattached {
    Resumed {
        goal_paused: bool,
        attachment: super::pool::AttachmentIdentity,
    },
    Superseded,
}

#[derive(Default)]
#[doc(hidden)]
pub struct AttemptGate {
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
    #[doc(hidden)]
    pub fn commit(&self, publish: impl FnOnce() -> bool) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if *state != AttemptState::Open || !publish() {
            return false;
        }
        *state = AttemptState::Committed;
        true
    }

    pub(crate) fn abandon(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if *state == AttemptState::Open {
            *state = AttemptState::Abandoned;
            return true;
        }
        false
    }
}

pub(crate) fn reattach_pooled_session(
    orch: &Orchestrator,
    lost: &super::pool::LostAttachment,
    deadline: std::time::Instant,
    gate: &AttemptGate,
) -> Result<Reattached, LoginError> {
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
    let start_folder = cairn_common::agent_start::ready()?;
    let (server, ticket, _) =
        acquire_shard(orch, &recovery.codex_auth, None, CredentialAccess::NoPrompt)?;
    if server.id() == identity.server_id {
        return Err("the lost server is still the pool's server for its key".into());
    }
    if past() {
        return Err("the successor server was not ready before the deadline".into());
    }
    let _permit = server
        .resume_permit(deadline)
        .ok_or_else(|| "no resume slot on the successor before the deadline".to_string())?;
    let mut reservation = server
        .reserve(&identity.thread_id, ticket)
        .map_err(|refused| refused.to_string())?;
    let client = server.router().client();
    reservation.opened();
    let unrouted = server.router().hold_unrouted(Some(&identity.thread_id));
    let (_, goal_paused) = cairn_models::session::codex::thread::resume_with_goal_paused(
        &client,
        &identity.thread_id,
        recovery.resume_params.clone(),
        deadline,
    )?;
    if past() {
        return Err("the resume answered after the deadline".into());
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
    drop(unrouted);
    attachment.keep_for_recovery(context);
    let attachment = Arc::new(attachment);
    let resumed_identity = attachment.identity().clone();
    let control = cairn_models::session::codex::CodexControl::new(
        client.clone(),
        identity.thread_id.clone(),
        start_folder,
        recovery.model.clone(),
        recovery.effort.clone(),
        recovery.service_tier.clone(),
        current_turn.clone(),
    );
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

enum OrdinaryStart {
    Pooled(Option<super::pool::SlotTicket>),
    Dedicated,
}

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
                .ordinary_placement(orch, config.identity.as_ref(), config.credential_access)
                .map_err(|refusal| session_login::refused_login(orch, &config.run_id, refusal))?
                .is_some_and(|placement| placement.server_instance_key.is_some());
            Ok(if pooled {
                OrdinaryStart::Pooled(None)
            } else {
                OrdinaryStart::Dedicated
            })
        }
    }
}

fn prepare_native_start(
    orch: &Orchestrator,
    run_db: &Arc<cairn_core_base::storage::LocalDb>,
    config: &mut SessionConfig,
) -> Result<(), String> {
    if let Some((native, claimed)) = crate::execution::jobs::replacement::decide_native_start(
        run_db,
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
            config.prompt = cairn_models::interface::session::OperatorQuote::prompt_behind(
                &native.fallback_seed,
                &config.prompt,
                config.opening_author,
            );
            config.opening_author = cairn_models::interface::session::InputAuthor::Cairn;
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
    Ok(())
}

// WHY: Codex may be working on an opening whose reply was lost, so its session stays registered and
// admission fails the turn, as it does for a warm prompt. Only a dead connection ends the session.
fn keep_unconfirmed_opening(
    orch: &Orchestrator,
    run_id: &str,
    control: &mut dyn cairn_models::interface::session::SessionControl,
    opened: Result<(), cairn_models::interface::session::InputError>,
) -> Result<(), cairn_models::interface::session::InputError> {
    use cairn_models::interface::session::InputError;
    let connected = control
        .as_any_mut()
        .downcast_mut::<cairn_models::session::codex::CodexControl>()
        .is_some_and(|codex| !codex.connection_failed());
    match opened {
        Err(InputError::Unconfirmed(reason))
            if connected && orch.start_attempts.keep_unconfirmed(run_id, &reason) =>
        {
            Ok(())
        }
        opened => opened,
    }
}

#[doc(hidden)]
pub fn start_pooled_thread(
    mut config: SessionConfig,
    orch: &Orchestrator,
    kind: super::pool::AttachmentKind,
    ticket: Option<super::pool::SlotTicket>,
) -> Result<(), String> {
    let session_kind = kind == super::pool::AttachmentKind::Session;
    let still_wanted = resume_guard(orch, &config.run_id);
    let start_time = std::time::Instant::now();
    let session_id = Some(config.session_start.session_id().to_string());
    let run_db = resolve_run_db(CODEX_BACKEND_NAME, orch, &config.run_id)?;
    let runtime = orch.models_runtime().clone();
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
    let loaded_owner = ticket
        .as_ref()
        .is_some_and(super::pool::SlotTicket::is_loaded_owner);
    if loaded_owner
        && ticket
            .as_ref()
            .is_some_and(super::pool::SlotTicket::is_stale)
    {
        return Err(super::pool::RESUME_OWNER_GONE.to_string());
    }
    let (server, ticket, account_id) =
        acquire_shard(orch, &codex_auth, ticket, config.credential_access).map_err(|error| {
            refused_login(
                orch,
                &config.run_id,
                session_id.as_deref(),
                &codex_auth,
                error,
            )
        })?;
    if session_kind {
        prepare_native_start(orch, &run_db, &mut config)?;
    }

    let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
    let prompt_segments = assemble_prompt_segments(
        &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
        workspace_instructions.as_deref(),
        config.project_preferences.as_deref(),
        config.project_instructions.as_deref(),
        config.system_prompt_content.as_deref(),
        config.system_prompt_dynamic_tail.as_deref(),
    );

    let (start, native, resume_fallback) = if session_kind {
        let run_db = run_db.clone();
        let start = config.session_start.clone();
        let prompt = config.prompt.clone();
        let author = config.opening_author;
        (
            config.session_start.clone(),
            native_goal(&config),
            Some(
                Box::new(move || build_resume_fallback_prompt(&run_db, &start, &prompt, author))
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
    let known_thread = match &start {
        SessionStart::Resume { backend_id, .. } => Some(backend_id.clone()),
        SessionStart::Rewind { rewind, .. } => Some(rewind.conversation_id().to_string()),
        SessionStart::Fork { .. } | SessionStart::Snapshot { .. } | SessionStart::New { .. } => {
            None
        }
    };
    let deadline = server.router().client().request_deadline();
    let (mut reservation, mut ticket) = match known_thread.as_deref() {
        Some(thread) if loaded_owner => (
            Some(
                server
                    .reserve_until(
                        thread,
                        ticket,
                        deadline
                            .min(std::time::Instant::now() + std::time::Duration::from_secs(30)),
                        still_wanted.as_ref(),
                    )
                    .map_err(|error| {
                        if server.is_lost() || server.is_closed() {
                            super::pool::RESUME_OWNER_GONE.to_string()
                        } else {
                            error
                        }
                    })?,
            ),
            None,
        ),
        Some(thread) if matches!(&start, SessionStart::Resume { .. }) => (
            Some(server.reserve_until(
                thread,
                ticket,
                deadline.min(std::time::Instant::now() + std::time::Duration::from_secs(30)),
                still_wanted.as_ref(),
            )?),
            None,
        ),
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
    let start_folder = cairn_common::agent_start::ready()?;
    let approval = crate::backends::approval_mode(config.permissions.fence);
    let base_instructions = base_instructions_from_segments(&prompt_segments);
    let developer_instructions = developer_instructions_from_segments(&prompt_segments);
    let spec = SessionSpec {
        start,
        model: config.model.as_ref().map(|model| model.to_string()),
        effort: config.reasoning_effort.clone(),
        approval,
        output_schema: config.output_schema.clone(),
        cwd: start_folder.clone(),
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
            resume_launch: Some(CodexResumeLaunch {
                deadline,
                still_wanted,
            }),
            resume_fallback,
        }),
    };
    let opening = std::time::Instant::now();
    let unrouted = server.router().hold_unrouted(known_thread.as_deref());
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

    // WHY: The first tool call and notification can arrive before turn/start replies.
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
    drop(unrouted);
    if session_kind {
        let approval_policy = cairn_models::session::codex::params::codex_approval_policy(approval);
        let sandbox_mode = cairn_models::session::codex::params::codex_sandbox_mode(approval);
        let model = config.model.as_ref().map(|model| model.to_string());
        attachment.keep_for_recovery(Arc::new(PooledSessionRecovery {
            codex_auth: codex_auth.clone(),
            model: model.clone(),
            effort: config.reasoning_effort.clone(),
            service_tier: config.service_tier.clone(),
            resume_params: cairn_models::session::codex::params::scoped_thread_params(
                cairn_models::session::codex::params::build_thread_resume_params(
                    &thread_id,
                    &start_folder,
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
    let opening = if session_kind {
        super::apply_goal_intent_at_launch(orch, &config.run_id, &native, control.as_mut())?;
        config.message_content.with_text(config.prompt.clone())
    } else {
        config.message_content.clone()
    };
    transition_run_to_live(CODEX_BACKEND_NAME, orch, &run_db, &config.run_id)?;
    orch.start_attempts.delivering_input(&config.run_id);
    let opened = control.open_turn(&opening, config.opening_author);
    if matches!(
        opened,
        Err(cairn_models::interface::session::InputError::Unconfirmed(_))
    ) {
        attachment.opening_unconfirmed();
    }
    let opened = if session_kind {
        keep_unconfirmed_opening(orch, &config.run_id, control.as_mut(), opened)
    } else {
        opened
    };
    orch.start_attempts.input_answered(&config.run_id, opened)?;
    crate::backends::rewind_checkpoint::bind_delivered_turn(
        &run_db,
        &config.run_id,
        None,
        control.delivery_receipt(),
    );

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

    let run_id = config.run_id.clone();
    let emitter = orch.services.emitter.clone();
    let event_session_id = session_id;
    let reader_host = CodexBackend::session_runtime(
        orch,
        &run_id,
        event_session_id.clone(),
        run_db.clone(),
        client,
        None,
        Some(cleanup),
    );
    let reader_identity = orch
        .process_state
        .capture_process_identity(&run_id)
        .ok_or_else(|| "Codex pooled reader lost its process before spawning".to_string())?;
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
