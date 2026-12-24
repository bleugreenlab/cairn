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
    Cli, CodexModels, CodexNativeTools, CodexResumeLaunch, CodexServer, CodexSpec, CodexToolScope,
    NativeGoal, ProviderSpec, Secret, SecretEnv, ServerLaunch, SessionError, SessionEvents,
    SessionHost, SessionSpec, SessionStart,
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
            models.extend(CodexBackend.declared_models());
            (models, None)
        }
        Err(error) => (Vec::new(), Some(error)),
    }
}

type CodexOAuth = (Option<Arc<Mutex<CodexAuthState>>>, Option<String>);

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
    let (server, ticket, _) = acquire_shard(orch, codex_auth, None)?;
    Ok(cairn_models::image::codex::CodexImages {
        session_host: orch.models_runtime().host.clone(),
        server: server.router(),
        codex_home: super::cairn_codex_home(),
        http: cairn_models::image::http::HttpImages,
        slot: Some(Box::new(ticket)),
    })
}

pub(crate) const POOL_KEY_DRIFT: &str = "Codex pool placement changed before launch";

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_ACQUIRE_SHARD: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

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
    let pool_key = super::placement::pool_key(orch, codex_auth);
    let admitted = ticket
        .as_ref()
        .is_some_and(|ticket| !ticket.is_loaded_owner());
    let mut ticket = match ticket {
        Some(ticket) if !ticket.matches_pool_key(&pool_key) => return Err(POOL_KEY_DRIFT.into()),
        Some(ticket) => ticket,
        None => orch.codex_pool.reserve_slot(&pool_key),
    };
    let (oauth_state, account_id) = codex_oauth_state(orch, codex_auth)?;
    orch.collect_warm_if_needed();

    let codex_auth = codex_auth.clone();
    let key_drifted = || admitted && super::placement::pool_key(orch, &codex_auth) != pool_key;
    #[cfg(test)]
    if let Some(before_start) = BEFORE_ACQUIRE_SHARD.with(|hook| hook.borrow_mut().take()) {
        before_start();
    }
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
            let login = codex_login(orch, &codex_auth, oauth_state.as_ref())?;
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
            let residence = cairn_common::scratch::scratch_root();
            std::fs::create_dir_all(&residence).map_err(|error| {
                revoke();
                format!("Failed to prepare {}: {error}", residence.display())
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
            let record = cairn_core_base::storage::PoolServerRecord {
                server_id: server_id.to_string(),
                pool_key: pool_key.clone(),
                pid,
                start_token: pid.and_then(cairn_common::process_identity::process_start_token),
                boot_id: cairn_common::process_identity::boot_id(),
                started_at: chrono::Utc::now().timestamp(),
                exited_at: None,
            };
            if let Err(error) = record_started_server(orch, record) {
                revoke();
                client.shutdown_and_reap(REAP_BOUND);
                return Err(format!(
                    "not publishing a Codex app-server it could not record: {error}"
                ));
            }
            Ok((client, super::pool::pool_host(orch, oauth_state.clone())))
        })
        .map_err(|error| {
            if error == super::pool::RESUME_OWNER_GONE {
                error
            } else if error == POOL_KEY_DRIFT || key_drifted() {
                POOL_KEY_DRIFT.into()
            } else {
                format!("Failed to start Codex app-server pool: {error}")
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
    pub(crate) codex_auth: CodexAuth,
    pub(crate) cwd: String,
    pub(crate) model: Option<String>,
    pub(crate) effort: Option<String>,
    pub(crate) service_tier: Option<String>,
    pub(crate) resume_params: serde_json::Value,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reattached {
    Resumed {
        goal_paused: bool,
        attachment: super::pool::AttachmentIdentity,
    },
    Superseded,
}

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
    pub(crate) fn commit(&self, publish: impl FnOnce() -> bool) -> bool {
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

fn start_pooled_thread(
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
        acquire_shard(orch, &codex_auth, ticket).inspect_err(|error| {
            if error != POOL_KEY_DRIFT && error != super::pool::RESUME_OWNER_GONE {
                insert_error_event(orch, &config.run_id, session_id.as_deref(), error);
            }
        })?;
    if session_kind {
        prepare_native_start(orch, &run_db, &mut config)?;
    }

    let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
    let prompt_segments = assemble_prompt_segments(
        &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
        workspace_instructions.as_deref(),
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
        SessionStart::Fork { .. } | SessionStart::New { .. } => None,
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
            resume_launch: Some(CodexResumeLaunch {
                deadline,
                still_wanted,
            }),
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
    let opening = if session_kind {
        super::apply_goal_intent_at_launch(orch, &config.run_id, &native, control.as_mut())?;
        config.message_content.with_text(config.prompt.clone())
    } else {
        config.message_content.clone()
    };
    transition_run_to_live(CODEX_BACKEND_NAME, orch, &run_db, &config.run_id)?;
    orch.start_attempts.delivering_input(&config.run_id);
    control.open_turn(&opening, config.opening_author)?;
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

    type Sent = Arc<Mutex<Vec<(usize, serde_json::Value)>>>;

    struct ScriptedAppServer {
        requests: Requests,
        sent: Sent,
        servers: std::sync::atomic::AtomicUsize,
        turns: Arc<std::sync::atomic::AtomicUsize>,
        streams: Mutex<Vec<Box<dyn std::any::Any + Send>>>,
        unique_threads: Arc<std::sync::atomic::AtomicBool>,
        threads: Arc<std::sync::atomic::AtomicUsize>,
        missing_threads: Arc<Mutex<std::collections::HashSet<String>>>,
        writer_held: Arc<std::sync::atomic::AtomicBool>,
        writer_refused: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        first_client: Mutex<Option<Arc<AppServerClient>>>,
        lose_turn_reply: Arc<std::sync::atomic::AtomicBool>,
        first_client_has_child: std::sync::atomic::AtomicBool,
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
                writer_held: Arc::default(),
                writer_refused: Arc::default(),
                first_client: Mutex::default(),
                lose_turn_reply: Arc::default(),
                first_client_has_child: Default::default(),
            }
        }

        fn servers_started(&self) -> usize {
            self.servers.load(std::sync::atomic::Ordering::SeqCst)
        }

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
                {"name": "cairn", "tools": {"read": {}, "run": {}, "search": {}, "write": {}}}
            ]}}),
            "turn/start" => {
                let n = turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                json!({"result": {"turn": {"id": format!("turn-{n}")}}})
            }
            "turn/interrupt" => {
                json!({"error": {"code": -32600, "message": "no active turn to interrupt"}})
            }
            "thread/unsubscribe" => json!({"result": {"status": "unsubscribed"}}),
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
            let writer_held = self.writer_held.clone();
            let writer_refused = self.writer_refused.clone();
            let lose_turn_reply = self.lose_turn_reply.clone();
            let (client, stream) = AppServerClient::for_test_with_notifications(
                move |request| {
                    sent.lock().unwrap().push((ordinal, request.clone()));
                    if request["method"] == "turn/start"
                        && lose_turn_reply.swap(false, std::sync::atomic::Ordering::AcqRel)
                    {
                        return Err("the transport closed after turn/start was written".into());
                    }
                    if request["method"] == "thread/resume" {
                        if let Some(id) = request["params"]["threadId"].as_str() {
                            if writer_held.load(std::sync::atomic::Ordering::Acquire) {
                                if let Some(refused) = writer_refused.lock().unwrap().take() {
                                    let _ = refused.send(());
                                }
                                return Ok(serde_json::json!({"error": {
                                    "code": -32600,
                                    "message": format!("thread {id} already has an active writer"),
                                }}));
                            }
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
            let client = Arc::new(client);
            if ordinal == 0
                && self
                    .first_client_has_child
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                use cairn_platform::services::process::MockChildProcess;
                *client.child_handle().lock().unwrap() = Some(Box::new(
                    MockChildProcess::with_stdout(i32::MAX as u32, Vec::new()),
                ));
                *self.first_client.lock().unwrap() = Some(client.clone());
            }
            Ok(client)
        }
    }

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

    #[tokio::test(flavor = "multi_thread")]
    async fn a_suspended_codex_session_restarts_on_account_and_model_changes() {
        use crate::runs::durable_suspend::{self, Condition, Record};
        use std::time::Duration;

        for change_account in [true, false] {
            let (orch, requests, scripted) = pooled_fixture().await;
            let db = &orch.db.local;
            scripted
                .first_client_has_child
                .store(!change_account, std::sync::atomic::Ordering::Release);
            db.execute_script(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                    VALUES ('exec-pool', 'recipe', 'issue-pool', 'project-pool', 'running', 1, 1);
                 UPDATE jobs SET execution_id = 'exec-pool', model = 'gpt-5.4' WHERE id = 'job-pool';",
            )
            .await
            .unwrap();
            let mut config = crate::orchestrator::launch_coverage_tests::config(
                "run-pool",
                "session-pool",
                "gpt-5.4",
                false,
            );
            config.account_id = pinned_account(&orch).await;
            let host = orch.clone();
            tokio::task::spawn_blocking(move || {
                if change_account {
                    start_pooled_thread(
                        config,
                        &host,
                        super::super::pool::AttachmentKind::Session,
                        None,
                    )
                } else {
                    crate::backends::launch::start_session(
                        &host,
                        "codex",
                        crate::backends::backend_for_name(Some("codex")).as_ref(),
                        config,
                    )
                }
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                orch.process_state.pooled_attachment("run-pool").is_some(),
                change_account
            );

            let old_server = orch
                .process_state
                .pooled_attachment("run-pool")
                .map(|attachment| attachment.server().clone());

            let now = chrono::Utc::now().timestamp_millis();
            let wait = Record {
                id: "writer-wait".into(),
                job_id: "job-pool".into(),
                run_id: "run-pool".into(),
                session_id: "session-pool".into(),
                turn_id: "turn-pool".into(),
                tool_use_id: "wait-tool".into(),
                condition: Condition::Duration,
                deadline: Some(now),
                created: now,
            };
            assert!(durable_suspend::park_for_test(db, &wait).await.unwrap());
            assert!(orch.process_state.transition_to_warm("run-pool"));
            let successor_key = if change_account {
                let account = orch
                    .add_account(
                        crate::credentials::ApiProvider::OpenAI,
                        "Successor account".into(),
                        crate::credentials::ProviderAuth::OAuthToken {
                            value: live_subscription().replace("chatgpt-pool", "chatgpt-successor"),
                        },
                        None,
                    )
                    .unwrap();
                db.execute(
                    "UPDATE sessions SET account_id = ?1 WHERE id = 'session-pool'",
                    (account.id.clone(),),
                )
                .await
                .unwrap();
                orch.run_bearers.mark_callback_socket_live();
                let identity = orch
                    .resolve_available_routed_account(
                        RoutedProvider::Codex,
                        Some("project-pool"),
                        &account.id,
                        Some("gpt-5.4"),
                    )
                    .unwrap();
                Some(
                    crate::backends::AgentBackend::ordinary_placement(
                        &CodexBackend,
                        &orch,
                        Some(&identity),
                    )
                    .unwrap()
                    .server_instance_key
                    .unwrap(),
                )
            } else {
                db.execute(
                    "UPDATE jobs SET model = 'gpt-5.6-sol' WHERE id = 'job-pool'",
                    (),
                )
                .await
                .unwrap();
                None
            };

            let pending_input = "pending-writer-input";
            if change_account {
                orch.resolution_responses
                    .lock()
                    .unwrap()
                    .insert("run-pool".into(), None);
                let error = durable_suspend::resolve(&orch, db, &wait, pending_input, false)
                    .await
                    .unwrap_err();
                assert!(error.starts_with("Resume deferred:"), "{error}");
                assert_eq!(orch.process_state.has_process("run-pool"), Some(true));
                assert_eq!(scripted.servers_started(), 1);
                assert_eq!(
                    db.query_opt_text(
                        "SELECT t.state FROM agent_waits w JOIN turns t ON t.id = w.successor_turn_id
                         WHERE w.id = 'writer-wait' AND w.state = 'resolving'",
                        (),
                    ).await.unwrap().as_deref(),
                    Some("pending")
                );
                orch.resolution_responses.lock().unwrap().remove("run-pool");
            }
            if let Some(key) = successor_key.as_deref() {
                use crate::orchestrator::wakes::{
                    active_provider_hold, release_holds_on_supply_change,
                };
                let owner = old_server.unwrap();
                assert_ne!(owner.key(), key);
                durable_suspend::resolve(&orch, db, &wait, pending_input, true)
                    .await
                    .expect("account change should settle the wait into an ownership hold");
                let hold = tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        if let Some(hold) = active_provider_hold(db, "job-pool").await.unwrap() {
                            let settled = db
                                .query_opt_i64(
                                    "SELECT 1 FROM agent_waits w JOIN turns t ON t.id = w.successor_turn_id
                                     WHERE w.id = 'writer-wait' AND w.state = 'resolved'
                                       AND w.result_stored_at IS NOT NULL AND t.state = 'cancelled'
                                       AND t.end_reason = 'launch_refused'",
                                    (),
                                )
                                .await
                                .unwrap();
                            if settled == Some(1) {
                                break hold;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("admission should record a Codex ownership hold");
                assert_eq!(
                    hold.subject.as_deref(),
                    Some(
                        format!(
                            "{}thread-fresh/{key}",
                            super::super::THREAD_OWNERSHIP_HOLD_PREFIX
                        )
                        .as_str()
                    )
                );
                assert_ne!(
                    db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-pool'", ())
                        .await
                        .unwrap()
                        .as_deref(),
                    Some("failed")
                );
                assert!(owner.settle_releases(Duration::from_secs(5)));
                assert!(!owner.is_closed());
                assert!(!orch.codex_pool.can_place_resume(key, "thread-fresh"));
                assert_eq!(scripted.servers_started(), 1);
                let old_requests = scripted.sent_to(0);
                assert!(old_requests.iter().all(|r| r["method"] != "thread/resume"));
                assert_eq!(
                    old_requests
                        .iter()
                        .filter(|r| r["method"] == "turn/start")
                        .count(),
                    1
                );

                owner.lose_channel_for_test();
                assert!(orch.codex_pool.can_place_resume(key, "thread-fresh"));
                assert_eq!(
                    release_holds_on_supply_change(&orch, orch.services.clock.now()).await,
                    1
                );
            } else {
                let (refused, observed) = tokio::sync::oneshot::channel();
                *scripted.writer_refused.lock().unwrap() = Some(refused);
                scripted
                    .writer_held
                    .store(true, std::sync::atomic::Ordering::Release);
                let host = orch.clone();
                let resolved = cairn_common::task::spawn(async move {
                    durable_suspend::resolve(&host, &host.db.local, &wait, pending_input, false)
                        .await
                });
                match tokio::time::timeout(Duration::from_secs(10), observed).await {
                    Ok(observed) => observed.unwrap(),
                    Err(_) if resolved.is_finished() => {
                        panic!(
                            "model change settled before the writer refusal: {:?}",
                            resolved.await
                        );
                    }
                    Err(_) => panic!("replacement should attempt to resume"),
                }
                if let Some(client) = scripted.first_client.lock().unwrap().as_ref() {
                    assert!(client
                        .child_handle()
                        .lock()
                        .unwrap()
                        .as_mut()
                        .unwrap()
                        .try_wait()
                        .unwrap()
                        .is_some());
                }
                scripted
                    .writer_held
                    .store(false, std::sync::atomic::Ordering::Release);
                resolved.await.unwrap().unwrap();
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let running = db
                    .query_opt_i64(
                        "SELECT 1 FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                         WHERE j.id = 'job-pool' AND t.state = 'running'
                           AND t.session_id = 'session-pool' AND t.run_id != 'run-pool'",
                        (),
                    )
                    .await
                    .unwrap();
                if running == Some(1) {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "replacement should start one turn"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(orch.process_state.has_process("run-pool"), Some(false));
            let sent = requests.lock().unwrap().clone();
            let resumes = sent
                .iter()
                .filter(|r| r["method"] == "thread/resume")
                .count();
            if let Some(key) = successor_key {
                assert_eq!(resumes, 1);
                assert_eq!(scripted.servers_started(), 2);
                let binding = orch.codex_pool.binding_for_thread("thread-fresh").unwrap();
                let attachment = orch
                    .process_state
                    .pooled_attachment(&binding.run_id)
                    .unwrap();
                assert_eq!(attachment.server().key(), key);
                let successor = scripted.sent_to(1);
                assert_eq!(
                    successor
                        .iter()
                        .filter(|r| r["method"] == "turn/start")
                        .count(),
                    1
                );
            } else {
                assert!(resumes >= 2);
            }
            assert!(sent
                .iter()
                .filter(|r| r["method"] == "thread/resume")
                .all(|r| r["params"]["threadId"] == "thread-fresh"));
            assert_eq!(
                sent.iter()
                    .filter(|r| r["method"] == "thread/start")
                    .count(),
                1
            );
            let mut turns = sent.iter().filter(|r| r["method"] == "turn/start");
            turns.next().unwrap();
            let turn = turns.next().unwrap();
            assert!(turns.next().is_none());
            assert_eq!(turn["params"]["threadId"], "thread-fresh");
            assert_eq!(
                turn["params"]["input"]
                    .to_string()
                    .matches(pending_input)
                    .count(),
                1
            );
            assert_eq!(
                db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-pool'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("running")
            );
            assert_eq!(db.query_opt_i64("SELECT count(*) FROM operator_notifications WHERE job_id = 'job-pool' AND kind = 'agent_failed'", ()).await.unwrap(), Some(0));
            assert_eq!(
                db.query_opt_i64(
                    "SELECT count(*) FROM parent_wakes WHERE job_id = 'job-pool'",
                    ()
                )
                .await
                .unwrap(),
                Some(0)
            );
            assert_eq!(
                sent.iter().any(|r| r["method"] == "thread/unsubscribe"),
                change_account
            );
        }
    }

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

        let (orch, _requests, scripted) = pooled_fixture().await;
        admit_run_pool(&orch, Some("codex:stale@codex-1")).await;
        let stranded = config(&orch).await;
        let refused = try_start(&orch, stranded).await.unwrap_err();
        assert!(refused.contains("holds no slot"), "{refused}");
        assert!(orch.process_state.pooled_attachment("run-pool").is_none());
        assert_eq!(scripted.servers_started(), 0, "nothing started");
    }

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
        let assert_seeded = |sent: &Value| {
            let text = sent[0]["text"].as_str().unwrap();
            assert!(
                text.starts_with(cairn_models::interface::session::RELAYED_LABEL),
                "{text}"
            );
            let seed = text.find(SEED).unwrap();
            assert!(
                text[seed..].contains(&format!("\">\n{CORRECTED}\n</operator-message")),
                "his correction is quoted behind the seed: {text}"
            );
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

        start("run-prior", "session-prior", REPLACED).await.unwrap();
        let delivered = requests.lock().unwrap().len();
        assert_eq!(
            methods(&sent_from(0)),
            ["thread/resume", "mcpServerStatus/list", "turn/start"]
        );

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

        db.execute("UPDATE runs SET started_at = 1 WHERE id = 'run-next'", ())
            .await
            .unwrap();
        let before = requests.lock().unwrap().len();
        let launch_began_at = chrono::Utc::now().timestamp();
        start("run-next", "session-next", CORRECTED).await.unwrap();
        let started_at = db
            .query_opt_i64("SELECT started_at FROM runs WHERE id = 'run-next'", ())
            .await
            .unwrap()
            .unwrap();
        assert!((launch_began_at..=chrono::Utc::now().timestamp()).contains(&started_at));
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

        db.execute("UPDATE runs SET started_at = 1 WHERE id = 'run-next'", ())
            .await
            .unwrap();
        let before = requests.lock().unwrap().len();
        start("run-next", "session-next", CORRECTED).await.unwrap();
        assert_eq!(
            db.query_opt_i64("SELECT started_at FROM runs WHERE id = 'run-next'", ())
                .await
                .unwrap(),
            Some(1)
        );
        let retried = sent_from(before);
        assert_eq!(
            methods(&retried),
            ["thread/start", "mcpServerStatus/list", "turn/start"]
        );
        assert_seeded(&retried[2]["params"]["input"]);
        assert_eq!(token("op-native").await, Some(format!("{boot}:run-next")));
        assert_eq!(rows("turn-op-native", "system:session_boundary").await, 2);
        assert_eq!(rows("turn-op-native", "user:seed").await, 1);

        let before = requests.lock().unwrap().len();
        start("run-restarted", "session-restarted", CORRECTED)
            .await
            .unwrap();
        let restarted = sent_from(before);
        assert_eq!(
            methods(&restarted),
            ["thread/start", "mcpServerStatus/list", "turn/start"]
        );
        assert_seeded(&restarted[2]["params"]["input"]);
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
