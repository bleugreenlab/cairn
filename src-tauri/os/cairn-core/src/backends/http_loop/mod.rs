mod host;
#[doc(hidden)]
pub mod persist;
#[doc(hidden)]
pub mod tools;
#[doc(hidden)]
pub mod transcript;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod scripted;

#[doc(hidden)]
pub use cairn_models::wire::{repair, TurnToolCall, TurnUsage};
pub(in crate::backends) use persist::TranscriptSink;
pub(in crate::backends) use tools::render_tool_result;

use persist::{
    store_assistant_message, store_assistant_tool_call, store_success_result, store_tool_result,
};
use tools::{delivered_images, execute_tool_call};

use crate::agent_process::completion::OwnedTurnOutcome;
use crate::agent_process::process::{
    AgentProcessState, ProcessIdentity, RunHandle, SessionControl,
};
use crate::agent_process::stream::TokenCounts;
use crate::backends::run_state::{
    resolve_run_db, run_backend_db, run_job_id, set_session_backend_id, transition_run_to_live,
};
use crate::backends::session_login::{refused_login, LoginRefusal, SessionLogin};
use crate::backends::{PreparedTurnReceiver, SessionConfig, SessionStart};
use crate::callback::dispatch_types::DispatchOutput;
use crate::credentials::LoginError;
use crate::models::{ContextTokenEventSnapshot, ContextTokenState};
use crate::orchestrator::lifecycle::apply_owned_turn_outcome;
use crate::orchestrator::session::{
    assemble_prompt_segments, flatten_prompt_segments, insert_error_event,
    persist_system_prompt_event,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_models::interface::complete::CompletionError;
use cairn_models::interface::session::InputError;
use cairn_models::interface::session::SessionInput;
use cairn_models::turn::{FamilyTurn, ProtocolFamily, Reroute, TurnExit};
use cairn_models::wire::MessageContent;
use std::any::Any;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

#[cfg(feature = "test-utils")]
pub fn serve_provider_tool_call_for_test(
    orch: &Orchestrator,
    (working_dir, run_id, session_id): (&str, &str, &str),
    (id, name, arguments): (&str, &str, &str),
) -> Result<Vec<cairn_models::wire::MessageImage>, String> {
    let call = TurnToolCall {
        id: id.into(),
        name: name.into(),
        arguments: arguments.into(),
    };
    let run_db = &orch.db.local;
    let calls = std::slice::from_ref(&call);
    store_assistant_tool_call(
        orch, run_db, run_id, session_id, None, "", calls, None, None, None, None, "test",
    )?;
    let place = host::CallPlace {
        orch,
        run_db,
        working_dir,
        run_id,
        session_id,
        turn_id: None,
        backend_key: "test",
    };
    place
        .execute_tool(&call, false)
        .map(|dispatch| match dispatch {
            cairn_models::turn::ToolDispatch::Result { images, .. } => images,
            cairn_models::turn::ToolDispatch::Suspend(_) => Vec::new(),
        })
}

#[doc(hidden)]
pub trait HttpUsageExt {
    fn token_counts(&self) -> TokenCounts;
}

impl HttpUsageExt for TurnUsage {
    fn token_counts(&self) -> TokenCounts {
        TokenCounts::from(&cairn_models::usage::metered(self))
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct Connection {
    #[doc(hidden)]
    pub api_key: Option<String>,
}

#[doc(hidden)]
pub trait WireAdapter {
    type Family: ProtocolFamily;

    fn backend_key(&self) -> &str;

    fn backend_name(&self) -> &str;
    fn account_id(&self) -> Option<String> {
        None
    }

    fn default_model(&self) -> &'static str;

    fn connection(
        &self,
        orch: &Orchestrator,
        login: SessionLogin<'_>,
    ) -> Result<Connection, LoginRefusal>;

    fn prepare_turn(
        &mut self,
        _orch: &Orchestrator,
        _config: &SessionConfig,
        _session_id: &str,
        _cancel: &AtomicBool,
    ) -> Result<(), String> {
        Ok(())
    }

    fn rerouter(
        &self,
        _orch: &Orchestrator,
        _config: &SessionConfig,
        _session_id: &str,
        _cancel: &Arc<AtomicBool>,
    ) -> Option<Reroute<Self::Family>> {
        None
    }

    fn wire_model(&self, model: &str) -> String {
        model.to_string()
    }

    fn family(&self, connection: &Connection) -> Result<Self::Family, String>;

    fn explain_error(&self, error: CompletionError) -> String {
        error.into_stream_text()
    }

    fn build_conversation(
        &self,
        orch: &Orchestrator,
        config: &SessionConfig,
        session_id: &str,
        system_prompt: &str,
    ) -> Result<Vec<<Self::Family as ProtocolFamily>::Message>, String>;

    fn context_window(&self, orch: &Orchestrator, model: &str) -> Option<i64>;
}

#[doc(hidden)]
pub struct HttpTurnControl {
    #[doc(hidden)]
    pub cancel: Arc<AtomicBool>,
    #[doc(hidden)]
    pub provider: String,
}

impl HttpTurnControl {
    fn no_warm_stdin(&self) -> InputError {
        InputError::NotAccepted(format!(
            "{} HTTP turns do not keep a warm stdin; start a new run/turn",
            self.provider
        ))
    }
}

impl SessionControl for HttpTurnControl {
    fn open_turn(
        &mut self,
        _content: &MessageContent,
        _author: cairn_models::interface::session::InputAuthor,
    ) -> Result<(), InputError> {
        Err(self.no_warm_stdin())
    }

    fn send(&mut self, _input: &SessionInput<'_>) -> Result<(), InputError> {
        Err(self.no_warm_stdin())
    }

    fn interrupt(
        &mut self,
        _cause: cairn_models::interface::session::InterruptCause,
    ) -> Result<cairn_models::interface::session::InterruptDisposition, String> {
        self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(cairn_models::interface::session::InterruptDisposition::SessionStays)
    }

    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Err(format!(
            "{} model changes apply to the next HTTP turn",
            self.provider
        ))
    }

    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Err(format!(
            "{} permission changes apply to the next HTTP turn",
            self.provider
        ))
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

pub(in crate::backends) fn start_session<A>(
    mut config: SessionConfig,
    orch: &Orchestrator,
    adapter: A,
) -> Result<(), String>
where
    A: WireAdapter + Send + 'static,
{
    let session_id = config.session_start.session_id().to_string();
    let backend_key = adapter.backend_key().to_string();
    let backend_name = adapter.backend_name().to_string();
    let connection = adapter
        .connection(orch, config.login())
        .map_err(|refusal| {
            if let LoginError::Other(reason) = &refusal.error {
                insert_error_event(orch, &config.run_id, Some(&session_id), reason);
            }
            refused_login(orch, &config.run_id, refusal)
        })?;

    let workspace_instructions = crate::workspace::instructions::read_workspace_instructions();
    let prompt_segments = assemble_prompt_segments(
        &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
        workspace_instructions.as_deref(),
        config.project_preferences.as_deref(),
        config.project_instructions.as_deref(),
        config.system_prompt_content.as_deref(),
        config.system_prompt_dynamic_tail.as_deref(),
    );
    // WHY: A team run's transcript must use its synced replica to satisfy the stream-to-run foreign key.
    let run_db = match resolve_run_db(&backend_name, orch, &config.run_id) {
        Ok(db) => db,
        Err(error) => {
            insert_error_event(orch, &config.run_id, Some(&session_id), &error);
            return Err(error);
        }
    };

    let records_system_prompt = match config.session_start {
        SessionStart::New { .. } | SessionStart::Fork { .. } => true,
        SessionStart::Resume { .. } => {
            crate::execution::primer::awaits_first_system_prompt(&run_db, &session_id)
        }
        SessionStart::Rewind { .. } | SessionStart::Snapshot { .. } => false,
    };
    if records_system_prompt {
        persist_system_prompt_event(
            orch,
            &config.run_id,
            Some(&session_id),
            &backend_key,
            &prompt_segments,
        );
    }
    // WHY: Providers receive a fresh conversation each turn, so resume needs the full system prompt too.
    let system_prompt = flatten_prompt_segments(&prompt_segments);

    if let Err(error) = set_session_backend_id(&backend_name, &run_db, &session_id, &session_id) {
        log::warn!("Failed to set {backend_name} backend id: {error}");
    }

    let process_job_id = run_job_id(&backend_name, &run_db, &config.run_id);
    let cancel = Arc::new(AtomicBool::new(false));
    {
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(Box::new(HttpTurnControl {
                cancel: cancel.clone(),
                provider: backend_name.clone(),
            })))),
            Some(session_id.clone()),
            process_job_id,
        );
        handle.backend = Some(backend_key.clone());
        handle.model = config.model.as_ref().map(|model| model.to_string());
        handle.facts = Some(cairn_models::interface::session::SessionFacts {
            provider: backend_key.clone(),
            backend_session_id: Some(session_id.clone()),
            account_id: adapter.account_id(),
            host: cairn_models::interface::LOCAL_HOST.to_string(),
            model: handle.model.clone(),
        });
        handle.owns_turn_loop = true;
        orch.process_state
            .register_process(config.run_id.clone(), handle)?;
    }

    let identity = orch
        .process_state
        .capture_process_identity(&config.run_id)
        .ok_or_else(|| format!("{backend_name} run handle disappeared before startup"))?;
    let prepared_turn = config.prepared_turn.take();
    let orch_clone = orch.clone();
    let run_id = config.run_id.clone();
    let error_session_id = session_id.clone();
    std::thread::spawn(move || {
        // WHY: Admission owns failure cleanup until it publishes the anchored turn.
        let turn_id = match prepared_turn {
            Some(prepared_turn) => {
                let Some(turn_id) =
                    await_prepared_turn(&orch_clone.process_state, &identity, prepared_turn)
                else {
                    return;
                };
                Some(turn_id)
            }
            None if orch_clone
                .process_state
                .is_process_identity_current(&identity) =>
            {
                None
            }
            None => return,
        };
        drive_http_turn(
            &orch_clone,
            &run_id,
            &error_session_id,
            &backend_name,
            || {
                transition_run_to_live(&backend_name, &orch_clone, &run_db, &run_id)?;
                orch_clone.start_attempts.delivering_input(&run_id);
                run_http_turn(
                    &orch_clone,
                    run_db,
                    config,
                    connection,
                    session_id,
                    turn_id,
                    cancel,
                    system_prompt,
                    adapter,
                )
            },
        );
    });

    Ok(())
}

#[doc(hidden)]
pub fn await_prepared_turn(
    state: &AgentProcessState,
    identity: &ProcessIdentity,
    prepared_turn: PreparedTurnReceiver,
) -> Option<String> {
    let owner = prepared_turn.recv().ok()?;
    (owner.process_identity() == identity && state.is_turn_owner_current(&owner))
        .then(|| owner.turn_id().to_string())
}

#[allow(clippy::too_many_arguments)]
fn run_http_turn<A: WireAdapter>(
    orch: &Orchestrator,
    run_db: Arc<LocalDb>,
    mut config: SessionConfig,
    connection: Connection,
    session_id: String,
    turn_id: Option<String>,
    cancel: Arc<AtomicBool>,
    system_prompt: String,
    mut adapter: A,
) -> Result<TurnExit, String> {
    if cancel.load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(TurnExit::Cancelled);
    }
    if let Err(error) = adapter.prepare_turn(orch, &config, &session_id, &cancel) {
        if cancel.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(TurnExit::Cancelled);
        }
        return Err(error);
    }
    let backend_key = adapter.backend_key().to_string();
    let backend_name = adapter.backend_name().to_string();
    let model = config
        .model
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| adapter.default_model().to_string());
    let wire_model = adapter.wire_model(&model);
    if !config.message_content.images.is_empty()
        && crate::backends::run_refuses_images(orch, &config.run_id)
    {
        let withheld =
            crate::agent_process::stdin::withheld_from_text_model(config.message_content);
        withheld.record_note(orch, &config.run_id, Some(&session_id), turn_id.as_deref());
        config.message_content = withheld.content;
    }
    let conversation = adapter.build_conversation(orch, &config, &session_id, &system_prompt)?;
    let context_window = adapter.context_window(orch, &model);
    if let Some(window) = context_window {
        orch.process_state
            .set_reported_context_window(&config.run_id, window);
    }
    let family = adapter.family(&connection)?;
    let generation_config = (&config).into();
    let complete = orch.models_runtime().complete.clone();
    let reroute = adapter.rerouter(orch, &config, &session_id, &cancel);
    let mut turn = FamilyTurn {
        family,
        model: wire_model,
        config: generation_config,
        context_window,
        conversation,
        delivered_images: Vec::new(),
        effects: host::CairnEffects {
            orch,
            run_db,
            config,
            session_id,
            turn_id,
            adapter,
            backend_key,
            backend_name,
            model,
            context_window,
        },
        complete: &*complete,
        cancel,
        reroute,
    };
    turn.run()
}

fn drive_http_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    backend_name: &str,
    run: impl FnOnce() -> Result<TurnExit, String>,
) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let exit = run()?;
        apply_owned_turn_outcome(orch, run_id, session_id, backend_name, exit.into());
        Ok::<(), String>(())
    }));
    let failure = match result {
        Ok(Ok(())) => return,
        Ok(Err(message)) => OwnedTurnOutcome::Failed { message },
        Err(panic) => OwnedTurnOutcome::Panicked {
            message: panic_message(panic.as_ref()),
        },
    };
    apply_owned_turn_outcome(orch, run_id, session_id, backend_name, failure);
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

fn emit_context_snapshot(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    backend_key: &str,
    model: &str,
    context_window: Option<i64>,
    usage: &TurnUsage,
) {
    orch.store_context_token_snapshot(context_state(
        run_id,
        session_id,
        backend_key,
        model,
        context_window,
        usage,
        chrono::Utc::now().timestamp(),
    ));
}

#[doc(hidden)]
pub fn context_state(
    run_id: &str,
    session_id: &str,
    backend_key: &str,
    model: &str,
    context_window: Option<i64>,
    usage: &TurnUsage,
    captured_at: i64,
) -> ContextTokenState {
    let counts = usage.token_counts();
    ContextTokenEventSnapshot {
        run_id: run_id.to_string(),
        session_id: session_id.to_string(),
        backend: backend_key.to_string(),
        model: Some(model.to_string()),
        resolved_model: None,
        model_usage: None,
        input_tokens: counts.input.map(i64::from),
        cache_read_tokens: counts.cache_read.map(i64::from),
        cache_create_tokens: counts.cache_create.map(i64::from),
        output_tokens: counts.output.map(i64::from),
        thinking_tokens: counts.thinking.map(i64::from),
        captured_at,
    }
    .into_state(context_window)
}
