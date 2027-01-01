use super::run_state::{
    resolve_run_db, run_backend_db, run_job_id, run_status, transition_run_to_live,
};
use super::session_login::{refused_login, LoginRefusal};
use super::{AgentBackend, SessionConfig};
use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::agent_process::process::ProcessTurnOwner;
use crate::credentials::CredentialAccess;
use crate::models::{RunStatus, TurnEndReason, TurnState};
use crate::orchestrator::lifecycle::common::turn_state;
use crate::orchestrator::lifecycle::{
    apply_claude_turn_completion, fail_owned_turn, finish_resolution_response,
    transition_owned_completion_to_warm, was_host_interrupted, ClaudeTurnContext, ProcessAfterTurn,
};
use crate::orchestrator::session::{
    assemble_prompt_segments, flatten_prompt_segments, insert_error_event,
    persist_system_prompt_event,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, RowExt};
use cairn_models::accounts::crypto::{machine_marker, read_machine_id, MACHINE_MARKER_PREFIX};
use cairn_models::interface::session::{
    AgyHome, AgySpec, ProviderSpec, SecretEnv, SessionError, SessionSpec, SessionStart,
};
use cairn_models::session::agy::{AGY_LAUNCH_ENV, FOREIGN_IDENTITY_ENV};
use cairn_models::types::catalog::{
    is_agy_model, DiscoveredModel, DiscoveredReasoningEffort, ServedVerb, Verb, Wire,
    AGY_MODEL_SPECS,
};
use cairn_models::types::usage::{ProviderUsageSnapshot, ProviderUsageWindow};
use cairn_models::wire::agy_acp::{ProviderRefusal, QuotaReset};
pub use cairn_session::backends::agy::AGY_BACKEND_NAME;
use cairn_session::backends::agy::{
    AgyHost, AgyRuntime, AgyTurnEnd, AnsweredTurn, PromptAnswer, AGY_SILENT_END,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;

pub const AGY_BACKEND_KEY: &str = cairn_models::session::agy::AGY_PROVIDER;

#[cfg(all(test, unix))]
mod acp_pipe;
#[cfg(target_os = "macos")]
#[doc(hidden)]
pub mod keychain;
#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod launch_tests;
#[doc(hidden)]
pub mod retention;
#[cfg(all(test, unix))]
mod sign_in_tests;

pub struct AgyBackend;

#[doc(hidden)]
pub fn register_launched_process(
    state: &crate::agent_process::process::AgentProcessState,
    run_id: &str,
    mut process: crate::agent_process::process::ActiveProcess,
    selected_model: Option<&str>,
    facts: cairn_models::interface::session::SessionFacts,
) -> Result<(), String> {
    process.model = selected_model.map(str::to_string);
    process.backend = Some(AGY_BACKEND_KEY.to_string());
    process.account_id = facts.account_id.clone();
    let reported_model = facts.model.clone();
    process.facts = Some(facts);
    state.register_process(run_id.to_string(), process)?;
    if let Some(model) = reported_model {
        state.set_reported_model(run_id, &model);
    }
    Ok(())
}

impl AgentBackend for AgyBackend {
    fn name(&self) -> &str {
        AGY_BACKEND_NAME
    }

    fn tool_result_delivery_bytes(&self, _context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::AGY_TOOL_RESULT_DELIVERY_BYTES
    }

    fn tool_result_image_limits(&self) -> Option<cairn_image_shape::Limits> {
        use cairn_common::delivery::{AGY_TOOL_RESULT_IMAGES, AGY_TOOL_RESULT_IMAGE_BYTES};
        Some(cairn_image_shape::Limits {
            image_bytes: AGY_TOOL_RESULT_IMAGE_BYTES,
            result_bytes: AGY_TOOL_RESULT_IMAGE_BYTES * AGY_TOOL_RESULT_IMAGES,
            images: AGY_TOOL_RESULT_IMAGES,
        })
    }

    fn is_available(&self) -> Result<(), String> {
        cairn_models::managed::agy::AGY
            .host_supported()
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    // WHY: Catalog refresh must not start the CLI.
    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Ok(self.declared_models())
    }

    fn declared_models(&self) -> Vec<DiscoveredModel> {
        AGY_MODEL_SPECS
            .iter()
            .map(|spec| DiscoveredModel {
                availability: None,
                availability_by_verb: Default::default(),
                id: spec.id.to_string(),
                model: spec.id.to_string(),
                display_name: spec.display_name.to_string(),
                description: None,
                hidden: false,
                is_default: false,
                default_reasoning_effort: Some(spec.default_effort.to_string()),
                supported_reasoning_efforts: spec
                    .efforts
                    .iter()
                    .map(|level| DiscoveredReasoningEffort {
                        reasoning_effort: (*level).to_string(),
                        description: None,
                    })
                    .collect(),
                context_window: Some(spec.context_window),
                canonical_slug: None,
                serving_account_ids: Vec::new(),
                pricing: None,
                supported_parameters: Vec::new(),
                router: false,
                modalities: None,
                serves: Some(vec![ServedVerb {
                    verb: Verb::Session,
                    wire: Wire::AgyAcp,
                }]),
                tokenizer: None,
                maker: Some("google".to_string()),
            })
            .collect()
    }

    fn serves(&self, _orch: &Orchestrator, _project_id: Option<&str>) -> Vec<ServedVerb> {
        vec![ServedVerb {
            verb: Verb::Session,
            wire: Wire::AgyAcp,
        }]
    }

    // WHY: native_tools_removed keeps the default refusal; agy injects its own
    // helpers even when Cairn's custom agent declares none.

    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        _admitted: super::Admitted,
    ) -> Result<(), String> {
        if !config.bidirectional {
            return Err(
                "Antigravity runs only as a live agent session; it has no one-shot launch"
                    .to_string(),
            );
        }
        let run_id = config.run_id.clone();
        let session_id = Some(config.session_start.session_id().to_string());
        let run_db = resolve_run_db(AGY_BACKEND_NAME, orch, &run_id)?;

        agy_home(config.account_id.as_deref())
            .and_then(|home| {
                settle_residence(
                    &run_db,
                    &config.session_start,
                    this_machine().as_deref(),
                    std::path::Path::new(&home.private),
                )
            })
            .inspect_err(|message| {
                insert_error_event(orch, &run_id, session_id.as_deref(), message)
            })?;

        // WHY: Lineage authenticates without writing a separate secret into agy's on-disk MCP configuration.
        let bearer = config
            .mcp_bearer
            .as_ref()
            .ok_or_else(|| format!("run {run_id} has no MCP bearer to attach Cairn with"))?;
        if crate::callback::run_bearer::mcp_credential_env(&config.mcp, bearer)?.is_some() {
            return Err(
                "Antigravity attaches Cairn only by process lineage; this host's attachment needs a credential, which Cairn will not write into agy's config"
                    .to_string(),
            );
        }

        let workspace = crate::workspace::instructions::read_workspace_instructions();
        let segments = assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
            workspace.as_deref(),
            config.project_preferences.as_deref(),
            config.project_instructions.as_deref(),
            config.system_prompt_content.as_deref(),
            config.system_prompt_dynamic_tail.as_deref(),
        );
        persist_system_prompt_event(
            orch,
            &run_id,
            session_id.as_deref(),
            AGY_BACKEND_KEY,
            &segments,
        );

        let scope = crate::callback::run_bearer::BearerScope::Run(run_id.clone());
        let job_id = run_job_id(AGY_BACKEND_NAME, &run_db, &run_id);
        let launch_folder =
            launch_folder(orch, &run_id, job_id.as_deref()).inspect_err(|message| {
                insert_error_event(orch, &run_id, session_id.as_deref(), message)
            })?;

        let spec = SessionSpec {
            start: config.session_start.clone(),
            model: config.model.as_ref().map(|model| model.to_string()),
            effort: config.reasoning_effort.clone(),
            approval: super::approval_mode(config.permissions.fence),
            output_schema: config.output_schema.clone(),
            cwd: launch_folder,
            env: launch_env(
                &run_id,
                config
                    .identity
                    .as_ref()
                    .cloned()
                    .or_else(|| orch.get_identity()),
            ),
            mcp: Some(super::cairn_servers(&config.mcp)),
            secrets: SecretEnv::new(),
            account_id: config.account_id.clone(),
            provider: ProviderSpec::Agy(AgySpec {
                instructions: flatten_prompt_segments(&segments),
                home: agy_home(config.account_id.as_deref()).inspect_err(|message| {
                    insert_error_event(orch, &run_id, session_id.as_deref(), message)
                })?,
                working_dir: config.working_dir.clone(),
                credential_access: config.credential_access,
            }),
        };

        let profile_lease = config
            .account_id
            .as_deref()
            .map(|id| orch.try_acquire_agy_profile(id))
            .transpose()?
            .map(|guard| Box::new(guard) as Box<dyn Send + Sync>);
        let runtime = orch.models_runtime();
        let root = orch.run_bearers.pending_root(&config.mcp, scope);
        orch.start_attempts.handshake_began(&run_id);
        let launched = match runtime.agy.open(runtime.host.as_ref(), spec) {
            Ok(launched) => launched,
            Err(SessionError::ProviderRefused { refusal, evidence }) => {
                if let Some(id) = config
                    .account_id
                    .as_deref()
                    .filter(|_| evidence == KEYCHAIN_UNUSABLE)
                {
                    orch.hold_agy_profile_with_unusable_keychain(id);
                }
                // WHY: Admission must attach the placeholder before the refusal handler can yield the turn.
                // Wait on the launch lock before settling the hold.
                if let Err(error) = transition_run_to_live(AGY_BACKEND_NAME, orch, &run_db, &run_id)
                {
                    log::warn!("Failed to transition Antigravity run {run_id} to live: {error}");
                }
                let job_id = run_job_id(AGY_BACKEND_NAME, &run_db, &run_id);
                let mut process = crate::agent_process::process::ActiveProcess::new(
                    Arc::new(Mutex::new(None)),
                    Arc::new(Mutex::new(None)),
                    session_id.clone(),
                    job_id.clone(),
                );
                process.profile_lease = profile_lease;
                process.account_id = config.account_id.clone();
                process.backend = Some(AGY_BACKEND_KEY.to_string());
                orch.process_state
                    .register_process(run_id.clone(), process)?;
                let orch = orch.clone();
                thread::spawn(move || {
                    if let Some(job_id) = job_id.as_deref() {
                        let lock = orch.job_launch_lock(job_id);
                        let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    }
                    match hold_run_for_refusal(
                        &orch, &run_db, &run_id, &refusal, &evidence, false, None,
                    ) {
                        Ok(_) => {
                            crate::orchestrator::lifecycle::finalize_run(
                                &orch,
                                &run_id,
                                RunStatus::Exited,
                            );
                        }
                        Err(hold_err) => {
                            log::warn!(
                                "Could not hold Antigravity run {run_id} after open-time refusal: {hold_err}"
                            );
                            let message = format!(
                                "Cairn could not hold this work after Antigravity's refusal ({hold_err}): {evidence}"
                            );
                            insert_error_event(&orch, &run_id, session_id.as_deref(), &message);
                            crate::orchestrator::lifecycle::release_and_stop_process(
                                &orch, &run_id,
                            );
                            crate::orchestrator::lifecycle::finalize_run(
                                &orch,
                                &run_id,
                                RunStatus::Crashed,
                            );
                        }
                    }
                });
                return Ok(());
            }
            Err(SessionError::LoginUnavailable(reason)) => {
                return Err(refused_login(
                    orch,
                    &run_id,
                    LoginRefusal {
                        account_id: config.account_id.clone(),
                        error: crate::credentials::LoginError::Unavailable(reason),
                    },
                ));
            }
            Err(error) => {
                if let SessionError::HandshakeTimeout { process_reaped, .. } = &error {
                    orch.start_attempts
                        .handshake_timed_out(&run_id, *process_reaped);
                }
                let message = match &error {
                    SessionError::Spawn(reason) => format!("Failed to start Antigravity: {reason}"),
                    other => other.to_string(),
                };
                insert_error_event(orch, &run_id, session_id.as_deref(), &message);
                return Err(message);
            }
        };
        orch.run_bearers.record_root(
            root,
            launched
                .process
                .lock()
                .ok()
                .and_then(|child| child.as_ref().map(|child| child.id())),
        );
        if let Err(error) = transition_run_to_live(AGY_BACKEND_NAME, orch, &run_db, &run_id) {
            log::warn!("Failed to transition Antigravity run {run_id} to live: {error}");
        }

        let control = Arc::new(Mutex::new(Some(launched.control)));
        {
            let mut process = crate::agent_process::process::ActiveProcess::new(
                launched.process,
                control.clone(),
                session_id.clone(),
                run_job_id(AGY_BACKEND_NAME, &run_db, &run_id),
            );
            process.profile_lease = profile_lease;
            register_launched_process(
                &orch.process_state,
                &run_id,
                process,
                config.model.as_ref().map(|model| model.as_str()),
                launched.facts,
            )?;
        }
        {
            let mut guard = control.lock().map_err(|error| error.to_string())?;
            if let Some(control) = guard.as_mut() {
                // WHY: The cancelled warm-up carries no turn input; only the real prompt ends replay eligibility.
                if let Some(agy) = control
                    .as_any_mut()
                    .downcast_mut::<cairn_models::session::agy::AgyControl>()
                {
                    agy.warm_up(&config.message_content, config.opening_author)?;
                }
                orch.start_attempts.delivering_input(&run_id);
                let opened = control.open_turn(&config.message_content, config.opening_author);
                orch.start_attempts.input_answered(&run_id, opened)?;
            }
        }

        let confirm_conversation = matches!(
            config.session_start,
            SessionStart::New { .. } | SessionStart::Fork { .. }
        );
        orch.capture_agy_usage_after_launch(config.account_id.as_deref());
        let orch = orch.clone();
        let emitter = orch.services.emitter.clone();
        crate::execution::jobs::spawn_reports_first_output(&orch, &run_id);
        let events = launched.events;
        thread::spawn(move || {
            let runtime = AgyRuntime {
                process_state: orch.process_state.clone(),
                boot_id: orch.boot_at.to_string(),
                host: Arc::new(AgyReaderHost {
                    transcripts: super::transcript_host::SessionTranscriptHost {
                        orch: orch.clone(),
                        emitter,
                        run_id: run_id.clone(),
                        session_id: session_id.clone(),
                        run_db: run_db.clone(),
                    },
                }),
            };
            runtime.reader_thread(&run_id, session_id, confirm_conversation, events, run_db);
        });
        Ok(())
    }

    fn supports_resume(&self) -> bool {
        true
    }

    fn supports_warm_processes(&self) -> bool {
        true
    }

    fn takes_input_only_between_turns(&self) -> bool {
        true
    }
}

#[doc(hidden)]
pub fn refuse_off_provider(backend: &str, model: Option<&str>) -> Result<(), String> {
    match model {
        Some(model) if backend != AGY_BACKEND_KEY && is_agy_model(model) => Err(format!(
            "{model} runs only on Antigravity, but this session resolved to {backend}. Select it with its provider (agy) in the agent's model selection; Cairn never infers a provider from a Gemini model's name."
        )),
        _ => Ok(()),
    }
}

fn conversation_file(home: &std::path::Path, conversation: &str) -> Option<std::path::PathBuf> {
    let id = uuid::Uuid::parse_str(conversation).ok()?;
    Some(retention::conversation_database(home, &id.to_string()))
}

// WHY: Cairn's device id moves with its database, so a record made under it says nothing
// about this machine. Retention deletes finished conversations, and one stopped before its
// first prompt may never have been written, so a record of this machine is not enough either.
#[doc(hidden)]
pub fn conversation_lives_here(
    residence: &crate::sessions::queries::ConversationResidence,
    here: Option<&str>,
    home: &std::path::Path,
    conversation: &str,
) -> bool {
    let Some(here) = here else {
        return false;
    };
    let elsewhere = residence
        .host_id
        .as_deref()
        .is_some_and(|host| host.starts_with(MACHINE_MARKER_PREFIX) && host != here);
    !elsewhere && conversation_file(home, conversation).is_some_and(|file| file.is_file())
}

pub(crate) fn this_machine() -> Option<String> {
    read_machine_id().map(|id| machine_marker(&id))
}

// WHY: a successor's row is written before this is asked, so waiting out a deletion in progress
// means either retention saw that row and kept the conversation, or this sees it gone.
pub(crate) async fn agy_conversation_is_here(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    session_id: &str,
    conversation: Option<&str>,
    account_id: Option<&str>,
) -> Result<bool, String> {
    let Some(conversation) = conversation.filter(|id| !id.is_empty()) else {
        return Ok(true);
    };
    if orch.agy_conversations_in_use().contains(conversation) {
        return Ok(true);
    }
    let _settled = orch.agy_deletions().read().await;
    let home = match account_id {
        Some(id) => match cairn_common::paths::resolve_agy_profile_home(id) {
            Ok(home) => home,
            Err(_) => return Ok(false),
        },
        None => cairn_common::paths::agy_home(),
    };
    let residence =
        crate::sessions::queries::conversation_residence(db, session_id, Some(conversation))
            .await?;
    Ok(conversation_lives_here(
        &residence,
        this_machine().as_deref(),
        &home,
        conversation,
    ))
}

#[doc(hidden)]
pub fn settle_residence(
    run_db: &Arc<cairn_core_base::storage::LocalDb>,
    start: &SessionStart,
    here: Option<&str>,
    home: &std::path::Path,
) -> Result<(), String> {
    let session = start.session_id().to_string();
    if let Some(conversation) = start.replayed_backend_id().map(str::to_string) {
        let db = run_db.clone();
        let (id, backend_id) = (session.clone(), conversation.clone());
        let residence = run_backend_db(AGY_BACKEND_NAME, async move {
            crate::sessions::queries::conversation_residence(&db, &id, Some(&backend_id)).await
        })?;
        if !conversation_lives_here(&residence, here, home, &conversation) {
            return Err(
                "Antigravity has no copy of this conversation on this machine: it was deleted after its session finished, was never saved, or is on another machine. Cairn keeps its history; send a message to continue it here as a new conversation."
                    .to_string(),
            );
        }
    }
    let Some(here) = here.map(str::to_string) else {
        return Ok(());
    };
    let db = run_db.clone();
    run_backend_db(AGY_BACKEND_NAME, async move {
        crate::sessions::queries::claim_machine(&db, &session, &here).await
    })
}

#[doc(hidden)]
pub fn agy_home(account_id: Option<&str>) -> Result<AgyHome, String> {
    let private = match account_id {
        Some(id) => cairn_common::paths::resolve_agy_profile_home(id)?,
        None => cairn_common::paths::agy_home(),
    };
    let runner_home = cairn_common::paths::os_home_dir().ok_or_else(|| {
        "Cairn could not determine this machine's home directory, which Antigravity's MCP attachment needs".to_string()
    })?;
    Ok(AgyHome {
        private: private
            .into_os_string()
            .into_string()
            .map_err(|_| "Antigravity requires a UTF-8 home path".to_string())?,
        runner_home: runner_home.to_string_lossy().into_owned(),
        cairn_home: cairn_common::paths::cairn_home()
            .to_string_lossy()
            .into_owned(),
    })
}

const EARLIER_PROCESS_EXIT_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

fn launch_folder(
    orch: &Orchestrator,
    run_id: &str,
    job_id: Option<&str>,
) -> Result<String, String> {
    let job_id = job_id
        .filter(|job| !job.is_empty())
        .ok_or_else(|| format!("run {run_id} has no job to start Antigravity for"))?;
    end_earlier_process(orch, run_id, job_id)?;
    crate::scratch::agy_session_dir(job_id)
        .into_os_string()
        .into_string()
        .map_err(|_| "Antigravity requires a UTF-8 launch folder".to_string())
}

// WHY: preparing the launch folder replaces it whole, which must not happen under a running agy.
fn end_earlier_process(orch: &Orchestrator, run_id: &str, job_id: &str) -> Result<(), String> {
    let earlier: Vec<_> = orch
        .process_state
        .processes
        .lock()
        .map_err(|error| error.to_string())?
        .iter()
        .filter(|(id, process)| {
            id.as_str() != run_id
                && process.job_id.as_deref() == Some(job_id)
                && process.backend.as_deref() == Some(AGY_BACKEND_KEY)
        })
        .map(|(id, process)| (id.clone(), process.is_warm(), process.child.clone()))
        .collect();
    for (earlier_run, warm, child) in earlier {
        let running = || {
            child.lock().is_ok_and(|mut child| {
                child
                    .as_mut()
                    .is_some_and(|child| !matches!(child.try_wait(), Ok(Some(_))))
            })
        };
        if !running() {
            continue;
        }
        if warm {
            crate::orchestrator::lifecycle::release_and_stop_process(orch, &earlier_run);
            let deadline = std::time::Instant::now() + EARLIER_PROCESS_EXIT_BOUND;
            while running() && std::time::Instant::now() < deadline {
                thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        if running() {
            return Err(format!(
                "Antigravity is still running for this work (run {earlier_run}), so a new session cannot start yet"
            ));
        }
    }
    Ok(())
}

fn launch_env(
    run_id: &str,
    user: Option<cairn_core_base::identity::RuntimeIdentity>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([("CAIRN_RUN_ID".to_string(), run_id.to_string())]);
    if let Some(user) = user {
        for (name, value) in [
            ("GIT_AUTHOR_NAME", &user.name),
            ("GIT_AUTHOR_EMAIL", &user.email),
            ("GIT_COMMITTER_NAME", &user.name),
            ("GIT_COMMITTER_EMAIL", &user.email),
        ] {
            env.insert(name.to_string(), value.clone());
        }
    }
    env
}

#[doc(hidden)]
pub struct AgyReaderHost {
    #[doc(hidden)]
    pub transcripts: super::transcript_host::SessionTranscriptHost,
}

impl std::ops::Deref for AgyReaderHost {
    type Target = super::transcript_host::SessionTranscriptHost;
    fn deref(&self) -> &Self::Target {
        &self.transcripts
    }
}

#[derive(Debug, PartialEq, Eq)]
enum HoldOutcome {
    Held,
    TurnGone,
}

fn hold_run_for_refusal(
    orch: &Orchestrator,
    run_db: &Arc<cairn_core_base::storage::LocalDb>,
    run_id: &str,
    refusal: &ProviderRefusal,
    evidence: &str,
    tool_in_flight: bool,
    owner: Option<&ProcessTurnOwner>,
) -> Result<HoldOutcome, String> {
    use crate::orchestrator::wakes::yield_and_arm_provider_limit_hold;
    use cairn_attention::wakes::provider_limits::{
        ProviderLimitObservation, RESUME_GATE_AUTHENTICATION_REQUIRED, RESUME_GATE_TOOL_IN_FLIGHT,
        RESUME_GATE_UNDECLARED_RESET,
    };
    let now = chrono::Utc::now().timestamp();
    let hold = refusal_hold(refusal, now);
    // WHY: An unanswered tool call might execute twice on resume.
    let gate = if tool_in_flight {
        Some(RESUME_GATE_TOOL_IN_FLIGHT)
    } else {
        match hold.gate {
            Some(HoldGate::UndeclaredReset) => Some(RESUME_GATE_UNDECLARED_RESET),
            Some(HoldGate::AuthenticationRequired) => Some(RESUME_GATE_AUTHENTICATION_REQUIRED),
            None => None,
        }
    };
    let db = run_db.clone();
    let run = run_id.to_string();
    let (job_id, turn_id, account_id) = run_backend_db(AGY_BACKEND_NAME, async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.job_id, t.id, s.account_id FROM runs r
                         JOIN turns t ON t.run_id = r.id
                         LEFT JOIN sessions s ON s.id = r.session_id
                         WHERE r.id = ?1 ORDER BY t.sequence DESC LIMIT 1",
                        (run.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::internal("provider hold has no owning turn"))?;
                Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?))
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    let launch_lock = orch.job_launch_lock(&job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if owner.is_some_and(|owner| owner.turn_id() != turn_id || !turn_still_open(orch, owner)) {
        return Ok(HoldOutcome::TurnGone);
    }
    if let (Some(id), Some(reset)) = (account_id.as_deref(), hold.retry_not_before) {
        if let Err(error) = orch.record_agy_quota_block(id, reset, now) {
            log::warn!("Could not record Antigravity account quota block: {error}");
        }
    }
    let recheck_supply = !tool_in_flight && matches!(refusal, ProviderRefusal::Quota { .. });
    let observation = ProviderLimitObservation {
        job_id: job_id.clone(),
        run_id: run_id.to_string(),
        turn_id: turn_id.clone(),
        backend: AGY_BACKEND_KEY.to_string(),
        account_id: account_id.clone(),
        retry_not_before: hold.retry_not_before,
        boundary_source: hold.boundary_source.to_string(),
        observed_text: Some(evidence.to_string()),
        resume_gate: gate,
        boundary_account_id: hold.retry_not_before.and(account_id),
        now,
    };
    let db = run_db.clone();
    let emitter = orch.services.emitter.clone();
    run_backend_db(AGY_BACKEND_NAME, async move {
        yield_and_arm_provider_limit_hold(&db, observation).await?;
        let change = cairn_db::changes::turn_db_change_for_id(&db, &turn_id, "update").await;
        let _ = emitter.emit("db-change", change);
        Ok::<_, String>(())
    })?;
    let idle = match owner {
        Some(owner) => orch.process_state.transition_to_warm_if_owned(owner),
        None => orch.process_state.transition_to_warm(run_id),
    };
    if idle {
        crate::orchestrator::lifecycle::stop_process_launch_locked(orch, run_id);
    }
    drop(launch_guard);
    if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
        log::error!("Failed to recompute held Antigravity job {job_id}: {error}");
    }
    if recheck_supply {
        orch.supply_changed().notify_one();
    }
    Ok(HoldOutcome::Held)
}

fn turn_still_runs(orch: &Orchestrator, owner: &ProcessTurnOwner) -> bool {
    orch.process_state.is_turn_owner_current(owner)
        && turn_state(orch, owner.turn_id()).as_deref() == Some("running")
}

fn turn_still_open(orch: &Orchestrator, owner: &ProcessTurnOwner) -> bool {
    orch.process_state.is_turn_owner_current(owner)
        && turn_state(orch, owner.turn_id())
            .and_then(|state| state.parse::<TurnState>().ok())
            .is_some_and(|state| !state.is_terminal())
}

fn silent_end_quota_refusal(
    snapshot: &ProviderUsageSnapshot,
    model: Option<&str>,
    now: i64,
) -> Option<(ProviderRefusal, String)> {
    let exhausted: Vec<&ProviderUsageWindow> = snapshot
        .windows
        .iter()
        .filter(|window| {
            window.matches_model(model)
                && window.is_live_at(snapshot.captured_at, now)
                && window.remaining_percent <= 0.0
        })
        .collect();
    if exhausted.is_empty() {
        return None;
    }
    let reset = exhausted
        .iter()
        .filter_map(|window| window.resets_at)
        .max()
        .and_then(|at| chrono::DateTime::from_timestamp(at, 0))
        .map(|at| QuotaReset::At(at.to_rfc3339()));
    let labels: Vec<&str> = exhausted
        .iter()
        .map(|window| window.label.as_str())
        .collect();
    Some((
        ProviderRefusal::Quota { reset },
        format!(
            "{AGY_SILENT_END}. A usage reading taken just after shows no quota left in this account's {} window.",
            labels.join(" and ")
        ),
    ))
}

fn silent_end_failure(
    reading: &Result<ProviderUsageSnapshot, String>,
    model: Option<&str>,
    now: i64,
) -> String {
    let observed = match reading {
        Ok(snapshot) => {
            let left: Vec<String> = snapshot
                .windows
                .iter()
                .filter(|window| window.matches_model(model))
                .map(|window| {
                    let left = if !window.is_live_at(snapshot.captured_at, now) {
                        "reset since the reading".to_string()
                    } else if window.remaining_percent < 0.1 {
                        "under 0.1%".to_string()
                    } else {
                        format!("{:.1}%", window.remaining_percent)
                    };
                    format!("{}: {left}", window.label)
                })
                .collect();
            format!(
                "A usage reading taken just after shows this account's quota left as {}. Why there was no reply is unknown.",
                left.join(", ")
            )
        }
        Err(error) => format!(
            "Cairn could not read this account's usage ({}), so whether its quota ran out is unknown.",
            error.trim_end_matches('.')
        ),
    };
    format!("{AGY_SILENT_END}. {observed} Cairn has not retried it; send a message to continue.")
}

impl AgyReaderHost {
    fn settle_completed(&self, turn: Option<&ProcessTurnOwner>, terminal_tool_called: bool) {
        let account_id = self.orch.process_state.get_account_id(&self.run_id);
        self.orch
            .capture_agy_usage_after_launch(account_id.as_deref());
        if terminal_tool_called && finish_resolution_response(&self.orch, &self.run_id) {
            return;
        }
        self.warm(turn, None);
    }

    fn warm(&self, turn: Option<&ProcessTurnOwner>, reason: Option<TurnEndReason>) {
        let processes = &self.orch.process_state;
        let warmed = match turn {
            Some(owner) => transition_owned_completion_to_warm(
                &self.orch,
                owner.process_identity(),
                Some(owner),
                Some((TurnState::Complete, reason)),
            ),
            None => processes
                .capture_process_identity(&self.run_id)
                .is_some_and(|identity| {
                    transition_owned_completion_to_warm(&self.orch, &identity, None, None)
                }),
        };
        if warmed || processes.is_warm(&self.run_id) {
            let _ = self.emitter.emit(
                "run-turn-completed",
                serde_json::json!({"run_id": self.run_id, "is_warm": true}),
            );
        }
    }

    fn settle_silent(
        &self,
        turn: Option<&ProcessTurnOwner>,
        tool_in_flight: bool,
        terminal_tool_called: bool,
    ) {
        let ended_at = chrono::Utc::now().timestamp();
        let processes = &self.orch.process_state;
        let Some(owner) = turn.filter(|owner| turn_still_runs(&self.orch, owner)) else {
            self.settle_completed(turn, terminal_tool_called);
            return;
        };
        let model = processes.effective_model(&self.run_id);
        let reading = self.usage_measured_after(ended_at);
        #[cfg(any(test, feature = "test-utils"))]
        crate::orchestrator::lifecycle::test_hooks::reach(
            &self.orch.db.local,
            crate::orchestrator::lifecycle::test_hooks::Seam::BeforeSilentEndSettles,
        );
        let now = chrono::Utc::now().timestamp();
        let refusal = reading
            .as_ref()
            .ok()
            .and_then(|snapshot| silent_end_quota_refusal(snapshot, model.as_deref(), now));
        let message = match refusal {
            Some((refusal, evidence)) => match hold_run_for_refusal(
                &self.orch,
                &self.run_db,
                &self.run_id,
                &refusal,
                &evidence,
                tool_in_flight,
                Some(owner),
            ) {
                Ok(HoldOutcome::Held | HoldOutcome::TurnGone) => return,
                Err(error) => {
                    log::warn!("Could not hold Antigravity run {}: {error}", self.run_id);
                    format!("{evidence} Cairn could not hold this work ({error}), so it failed instead.")
                }
            },
            None => silent_end_failure(&reading, model.as_deref(), now),
        };
        if turn_still_runs(&self.orch, owner) {
            crate::orchestrator::lifecycle::set_aside_calls_open_at_turn_end(
                &self.orch,
                &self.run_id,
                owner.turn_id(),
            );
        }
        // WHY: agy answered the prompt, so its process stays; settling delivers messages that
        // waited for this turn to that process, and stopping it here would lose them.
        fail_owned_turn(
            &self.orch,
            &self.emitter,
            owner,
            self.session_id.as_deref(),
            &message,
            ProcessAfterTurn::Kept,
        );
    }

    fn served_turn(&self) -> Option<ProcessTurnOwner> {
        let processes = &self.orch.process_state;
        processes
            .capture_process_identity(&self.run_id)
            .and_then(|identity| processes.capture_turn_owner_for_identity(&identity))
    }

    // WHY: the ACP reader is a std thread, and the probe needs the orchestrator's Tokio runtime.
    fn usage_measured_after(&self, instant: i64) -> Result<ProviderUsageSnapshot, String> {
        use crate::orchestrator::usage_refresh::AGY_USAGE_CHECK_TIMEOUT;
        let account_id = self.orch.process_state.get_account_id(&self.run_id);
        let orch = self.orch.clone();
        let (answer, answered) = std::sync::mpsc::channel();
        self.orch.spawn_detached(async move {
            let _ = answer.send(
                orch.agy_usage_measured_after(account_id.as_deref(), instant)
                    .await,
            );
        });
        answered
            .recv_timeout(AGY_USAGE_CHECK_TIMEOUT + std::time::Duration::from_secs(5))
            .unwrap_or_else(|_| Err("the usage check did not finish".to_string()))
    }

    fn launch_lock(&self) -> Option<Arc<Mutex<()>>> {
        self.orch
            .process_state
            .processes
            .lock()
            .ok()
            .and_then(|procs| procs.get(&self.run_id).and_then(|p| p.job_id.clone()))
            .or_else(|| run_job_id(AGY_BACKEND_NAME, &self.run_db, &self.run_id))
            .map(|job_id| self.orch.job_launch_lock(&job_id))
    }

    fn host_owns_the_end(&self) -> bool {
        was_host_interrupted(&self.orch, &self.run_id)
            || self
                .orch
                .process_state
                .get_occupancy(&self.run_id)
                .is_none()
    }

    fn a_later_prompt_was_sent(&self, answered: Option<u64>) -> bool {
        let last = crate::backends::stdin::last_agy_prompt(&self.orch.process_state, &self.run_id);
        answered
            .zip(last)
            .is_some_and(|(answered, last)| answered != last)
    }

    fn retire(&self, answer: &PromptAnswer, message: &str) {
        let turn = answer.turn.as_ref();
        let running = turn.filter(|owner| turn_still_runs(&self.orch, owner));
        #[cfg(any(test, feature = "test-utils"))]
        crate::orchestrator::lifecycle::test_hooks::reach(
            &self.orch.db.local,
            crate::orchestrator::lifecycle::test_hooks::Seam::BeforeFailedTurnSettles,
        );
        let settled = running.is_some_and(|owner| {
            fail_owned_turn(
                &self.orch,
                &self.emitter,
                owner,
                self.session_id.as_deref(),
                message,
                ProcessAfterTurn::Stopped,
            )
        });
        let still_this_turn = match running {
            Some(owner) => turn_still_runs(&self.orch, owner),
            None => self.served_turn().as_ref() == turn,
        };
        if !settled && still_this_turn && !self.host_owns_the_end() {
            apply_claude_turn_completion(
                &self.orch,
                &self.emitter,
                &self.run_id,
                self.session_id.as_deref(),
                ClaudeTurnOutcome::Failed {
                    message: message.to_string(),
                    resume_note: None,
                },
                ClaudeTurnContext {
                    terminal_tool_completed: false,
                    terminal_interrupt_ack_pending: false,
                },
            );
        }
        crate::orchestrator::lifecycle::stop_process_if_idle(&self.orch, &self.run_id, || {
            self.orch
                .process_state
                .capture_process_identity(&self.run_id)
                == answer.process
                && !self.a_later_prompt_was_sent(answer.prompt_id)
        });
    }
}

impl AgyHost for AgyReaderHost {
    fn subscription_tier(&self, id: Option<&str>, name: Option<&str>) {
        let account_id = self.orch.process_state.get_account_id(&self.run_id);
        self.orch
            .observe_agy_subscription_tier(account_id.as_deref(), id.zip(name));
    }

    fn transcripts(&self) -> &dyn cairn_session::transcripts::TranscriptHost {
        &self.transcripts
    }

    fn emitter(&self) -> &Arc<dyn cairn_platform::services::emitter::EventEmitter> {
        &self.transcripts.emitter
    }

    fn error(&self, message: &str) {
        insert_error_event(
            &self.orch,
            &self.run_id,
            self.session_id.as_deref(),
            message,
        );
    }

    fn first_output(&self) {
        crate::execution::jobs::spawn_produced_first_output(&self.orch, &self.run_id);
    }

    // WHY: a warm send attaches its turn and then waits for agy to answer the prompt before it, so
    // the turn being served may not be the one answered. The send holds the launch lock until its
    // prompt is written, and one prompt can span two turns, so the prompts decide, under that lock.
    fn answered_turn(&self, prompt_id: Option<u64>) -> AnsweredTurn {
        let lock = self.launch_lock();
        let _guard = lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        if self.a_later_prompt_was_sent(prompt_id) {
            return AnsweredTurn::Earlier;
        }
        AnsweredTurn::Current(PromptAnswer {
            prompt_id,
            process: self
                .orch
                .process_state
                .capture_process_identity(&self.run_id),
            turn: self.served_turn(),
        })
    }

    fn complete(&self, end: AgyTurnEnd, answer: &PromptAnswer, terminal_tool_called: bool) {
        let turn = answer.turn.as_ref();
        match end {
            AgyTurnEnd::Completed => self.settle_completed(turn, terminal_tool_called),
            AgyTurnEnd::Silent { tool_in_flight } => {
                self.settle_silent(turn, tool_in_flight, terminal_tool_called)
            }
            AgyTurnEnd::Interrupted { .. } if terminal_tool_called => {
                if !finish_resolution_response(&self.orch, &self.run_id) {
                    self.warm(turn, Some(TurnEndReason::ArtifactHandoff));
                }
            }
            AgyTurnEnd::Interrupted {
                message,
                host_requested,
            } => {
                if host_requested || was_host_interrupted(&self.orch, &self.run_id) {
                    self.warm(turn, None);
                } else {
                    self.retire(answer, &message);
                }
            }
            AgyTurnEnd::Failed { message } => self.retire(answer, &message),
            AgyTurnEnd::Refused {
                refusal,
                evidence,
                message,
                tool_in_flight,
            } => {
                let Some(owner) = turn else {
                    self.retire(answer, &message);
                    return;
                };
                if let Err(error) = hold_run_for_refusal(
                    &self.orch,
                    &self.run_db,
                    &self.run_id,
                    &refusal,
                    &evidence,
                    tool_in_flight,
                    Some(owner),
                ) {
                    log::warn!("Could not hold Antigravity run {}: {error}", self.run_id);
                    self.error(&format!(
                        "Cairn could not hold this work after Antigravity's refusal ({error}); it failed instead: {message}"
                    ));
                    self.retire(answer, &message);
                }
            }
        }
    }

    fn recover_watchdog(
        &self,
        identity: &cairn_session::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String> {
        crate::orchestrator::lifecycle::recover_provider_watchdog(&self.orch, identity, now)
            .map(|_| ())
    }

    fn context_usage(&self, used_tokens: u64, context_window: Option<u64>) {
        let model = self.orch.process_state.effective_model(&self.run_id);
        let context_window = context_window
            .and_then(|size| i64::try_from(size).ok())
            .or_else(|| {
                self.orch
                    .context_window_for_context_tokens(AGY_BACKEND_KEY, model.as_deref())
            });
        self.orch
            .store_context_token_snapshot(crate::models::ContextTokenState {
                run_id: self.run_id.clone(),
                session_id: self.session_id.clone(),
                backend: AGY_BACKEND_KEY.to_string(),
                model,
                used_tokens: i64::try_from(used_tokens).unwrap_or(i64::MAX),
                context_window,
                auto_compact_limit: None,
                reasoning_tokens: None,
                last_output_tokens: None,
                captured_at: chrono::Utc::now().timestamp(),
                estimate: false,
            });
    }

    fn eof(&self) {
        let status = run_status(AGY_BACKEND_NAME, &self.run_db, &self.run_id);
        let active = matches!(status.as_deref(), Some("starting" | "live"));
        if !active {
            return;
        }
        if self.host_owns_the_end() {
            crate::orchestrator::lifecycle::finalize_run(
                &self.orch,
                &self.run_id,
                RunStatus::Exited,
            );
            return;
        }
        // WHY: The provider may already have recorded the opening input; never replay it blindly on resume.
        let message = "Antigravity's process ended without completing the turn. Whether it recorded the message that opened the turn is unknown; Cairn has not sent it again.";
        let owned = crate::orchestrator::lifecycle::record_run_failure_if_active(
            &self.orch,
            &self.run_id,
            Some(&crate::models::TurnEndReason::Crash.to_string()),
            message,
        )
        .unwrap_or(true);
        if owned {
            self.error(message);
            crate::orchestrator::lifecycle::finalize_run(
                &self.orch,
                &self.run_id,
                RunStatus::Crashed,
            );
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum HoldGate {
    UndeclaredReset,
    AuthenticationRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct RefusalHold {
    #[doc(hidden)]
    pub retry_not_before: Option<i64>,
    #[doc(hidden)]
    pub boundary_source: &'static str,
    #[doc(hidden)]
    pub gate: Option<HoldGate>,
}

#[doc(hidden)]
pub fn refusal_hold(refusal: &ProviderRefusal, now: i64) -> RefusalHold {
    match refusal {
        ProviderRefusal::Quota { reset } => {
            let reset = match reset {
                Some(QuotaReset::At(text)) => chrono::DateTime::parse_from_rfc3339(text)
                    .ok()
                    .map(|at| at.timestamp()),
                Some(QuotaReset::InSeconds(seconds)) => now.checked_add(*seconds),
                None => None,
            }
            .filter(|at| *at > now);
            match reset {
                Some(at) => RefusalHold {
                    retry_not_before: Some(at),
                    boundary_source: "result_text",
                    gate: None,
                },
                None => RefusalHold {
                    retry_not_before: None,
                    boundary_source: "unknown",
                    gate: Some(HoldGate::UndeclaredReset),
                },
            }
        }
        ProviderRefusal::AuthenticationRequired => RefusalHold {
            retry_not_before: None,
            boundary_source: "unknown",
            gate: Some(HoldGate::AuthenticationRequired),
        },
    }
}

fn agy_command(
    agy_path: &str,
    home: &std::path::Path,
    args: &[&str],
    isolated: bool,
) -> tokio::process::Command {
    let mut command = cairn_common::spawn::tokio_command(agy_path);
    command
        .current_dir(home)
        .env("HOME", home)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    command.envs(AGY_LAUNCH_ENV.iter().copied());
    for name in FOREIGN_IDENTITY_ENV {
        command.env_remove(name);
    }
    if isolated {
        for name in cairn_models::session::agy::ISOLATED_CONFIG_OVERRIDES {
            command.env_remove(name);
        }
        command.envs(
            cairn_models::session::agy::ISOLATED_LAUNCH_ENV
                .iter()
                .copied(),
        );
        cairn_platform::process::keep_files_private(command.as_std_mut());
    }
    command.args(args);
    command
}

async fn run_agy_command(
    agy_path: &str,
    home: &std::path::Path,
    args: &[&str],
    timeout: std::time::Duration,
    isolated: bool,
) -> Result<std::process::Output, String> {
    tokio::time::timeout(
        timeout,
        agy_command(agy_path, home, args, isolated).output(),
    )
    .await
    .map_err(|_| "Antigravity CLI command timed out".to_string())?
    .map_err(|error| format!("Could not run Antigravity CLI: {error}"))
}

pub(crate) const KEYCHAIN_UNUSABLE: &str = "macOS would not open this profile's keychain, so the account needs a new sign-in. Cairn could not sign the old login out; you can remove it from your Google account's page.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IsolatedFailure {
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    KeychainUnusable,
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    Unavailable(String),
    Failed(String),
}

impl From<String> for IsolatedFailure {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<&str> for IsolatedFailure {
    fn from(message: &str) -> Self {
        Self::Failed(message.to_string())
    }
}

impl From<IsolatedFailure> for SessionError {
    fn from(failure: IsolatedFailure) -> Self {
        match failure {
            IsolatedFailure::KeychainUnusable => Self::ProviderRefused {
                refusal: ProviderRefusal::AuthenticationRequired,
                evidence: KEYCHAIN_UNUSABLE.to_string(),
            },
            IsolatedFailure::Unavailable(reason) => Self::LoginUnavailable(reason),
            IsolatedFailure::Failed(message) => Self::Setup(message),
        }
    }
}

impl std::fmt::Display for IsolatedFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::KeychainUnusable => KEYCHAIN_UNUSABLE,
            Self::Unavailable(message) | Self::Failed(message) => message,
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum IsolatedOperation {
    Status,
    Logout,
    Usage,
}

pub(crate) const ISOLATED_HOMES_SUPPORTED: bool =
    cfg!(any(target_os = "macos", target_os = "linux"));
pub(crate) const SIGN_IN_ASKS_FOR_CODE: bool = cfg!(target_os = "linux");

async fn isolated_program(
    orch: &Orchestrator,
    account_id: &str,
    access: CredentialAccess,
) -> Result<(String, std::path::PathBuf), IsolatedFailure> {
    let home = cairn_common::paths::resolve_agy_profile_home(account_id)?;
    let host = orch.models_runtime().host.clone();
    let id = account_id.to_string();
    let program = tokio::task::spawn_blocking(move || {
        let path = host.resolve_agy().map_err(|error| error.to_string())?;
        unlock_isolated_home(&id, access)?;
        Ok::<_, IsolatedFailure>(path)
    })
    .await
    .map_err(|_| "Could not prepare isolated Antigravity command")??;
    Ok((program, home))
}

pub(crate) async fn run_isolated_operation(
    orch: &Orchestrator,
    account_id: &str,
    operation: IsolatedOperation,
    access: CredentialAccess,
) -> Result<std::process::Output, IsolatedFailure> {
    use std::time::Duration;

    let (program, home) = isolated_program(orch, account_id, access).await?;
    let (args, timeout): (&[&str], _) = match operation {
        IsolatedOperation::Status => (
            cairn_models::session::agy::launch::LOGIN_STATUS_ARGS,
            Duration::from_secs(30),
        ),
        IsolatedOperation::Logout => (&["logout"], Duration::from_secs(30)),
        IsolatedOperation::Usage => (
            cairn_models::usage::agy::AGY_USAGE_ARGS,
            crate::orchestrator::usage_refresh::USAGE_REFRESH_TIMEOUT,
        ),
    };
    Ok(run_agy_command(&program, &home, args, timeout, true).await?)
}

pub(crate) struct SignInPrompt {
    pub link: tokio::sync::watch::Sender<Option<String>>,
    pub code: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<String>>,
}

pub(crate) enum LoginError {
    TimedOut(&'static str),
    CodeRefused,
    Failed(String),
}

impl From<IsolatedFailure> for LoginError {
    fn from(failure: IsolatedFailure) -> Self {
        Self::Failed(failure.to_string())
    }
}

impl From<String> for LoginError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

pub(crate) async fn sign_in_isolated(
    orch: &Orchestrator,
    account_id: &str,
    prompt: &SignInPrompt,
) -> Result<std::process::Output, LoginError> {
    let (program, home) =
        isolated_program(orch, account_id, CredentialAccess::PromptAllowed).await?;
    if !SIGN_IN_ASKS_FOR_CODE {
        return Ok(run_agy_command(
            &program,
            &home,
            &["login"],
            std::time::Duration::from_secs(300),
            true,
        )
        .await?);
    }
    let output = sign_in_with_code(&program, &home, prompt).await?;
    #[cfg(unix)]
    {
        let home = home.clone();
        tokio::task::spawn_blocking(move || require_private_files(&home))
            .await
            .map_err(|_| "Could not check Antigravity's saved files".to_string())??;
    }
    Ok(output)
}

const LINK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const CODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
const CODE_EXCHANGE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

pub(crate) async fn sign_in_with_code(
    program: &str,
    home: &std::path::Path,
    prompt: &SignInPrompt,
) -> Result<std::process::Output, LoginError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut code = prompt.code.lock().await;
    while code.try_recv().is_ok() {}
    prompt.link.send_replace(None);
    let mut child = agy_command(program, home, &["login", "--no-browser"], true)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .map_err(|error| format!("Could not run Antigravity CLI: {error}"))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or("Antigravity has no input".to_string())?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or("Antigravity has no output".to_string())?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or("Antigravity has no output".to_string())?;
    let errors = cairn_common::task::spawn(async move {
        let mut text = Vec::new();
        let _ = stderr.read_to_end(&mut text).await;
        text
    });

    let link = tokio::time::timeout(LINK_TIMEOUT, async {
        let mut text = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let read = stdout.read(&mut chunk).await.unwrap_or(0);
            if read == 0 {
                return None;
            }
            text.extend_from_slice(&chunk[..read]);
            if let Some(link) =
                cairn_models::session::agy::launch::sign_in_link(&String::from_utf8_lossy(&text))
            {
                return Some(link);
            }
        }
    })
    .await
    .map_err(|_| LoginError::TimedOut("Antigravity did not show a sign-in link in time"))?
    .ok_or_else(|| "Antigravity stopped before it showed a sign-in link".to_string())?;
    prompt.link.send_replace(Some(link));

    let entered = tokio::select! {
        entered = code.recv() => {
            entered.ok_or_else(|| "Antigravity sign-in was abandoned".to_string())?
        }
        _ = child.wait() => {
            prompt.link.send_replace(None);
            return Err("Antigravity stopped while waiting for the sign-in code".to_string().into());
        }
        _ = tokio::time::sleep(CODE_TIMEOUT) => {
            prompt.link.send_replace(None);
            return Err(LoginError::TimedOut(
                "No sign-in code arrived within 10 minutes. Start the sign-in again to get a new link.",
            ));
        }
    };
    prompt.link.send_replace(None);
    stdin
        .write_all(format!("{entered}\n").as_bytes())
        .await
        .map_err(|_| "Antigravity did not accept the sign-in code".to_string())?;
    drop(stdin);
    let (status, stdout) = tokio::time::timeout(CODE_EXCHANGE_TIMEOUT, async {
        let mut text = Vec::new();
        let _ = stdout.read_to_end(&mut text).await;
        (child.wait().await, text)
    })
    .await
    .map_err(|_| LoginError::TimedOut("Google did not answer the sign-in in time"))?;
    let status = status.map_err(|error| format!("Could not run Antigravity CLI: {error}"))?;
    if !status.success() {
        return Err(LoginError::CodeRefused);
    }
    Ok(std::process::Output {
        status,
        stdout,
        stderr: errors.await.unwrap_or_default(),
    })
}

// WHY: checks owner and mode only. agy's login is in one of these files, and Cairn never
// opens it.
#[cfg(unix)]
pub(crate) fn require_private_files(home: &std::path::Path) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let owner = unsafe { libc::geteuid() };
    let mut pending = vec![home.to_path_buf()];
    while let Some(path) = pending.pop() {
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(format!(
                    "Could not check Antigravity's saved files: {error}"
                ))
            }
        };
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.uid() != owner || metadata.mode() & 0o077 != 0 {
            return Err(format!(
                "Antigravity left {} readable by other accounts on this machine, so Cairn did not keep this sign-in",
                path.strip_prefix(home).unwrap_or(&path).display()
            ));
        }
        if metadata.is_dir() {
            let entries = std::fs::read_dir(&path)
                .map_err(|error| format!("Could not check Antigravity's saved files: {error}"))?;
            pending.extend(entries.flatten().map(|entry| entry.path()));
        }
    }
    Ok(())
}

pub(crate) fn unlock_for_session(
    account_id: &str,
    access: CredentialAccess,
) -> Result<(), SessionError> {
    unlock_isolated_home(account_id, access).map_err(SessionError::from)
}

pub(crate) fn sealed_login_unavailable(account_id: &str) -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        keychain::password_unavailable(account_id)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = account_id;
        None
    }
}

pub(crate) fn adopt_login_named_keychain(account_id: &str) -> Result<(), IsolatedFailure> {
    #[cfg(target_os = "macos")]
    {
        keychain::adopt_login_named(account_id)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = account_id;
        Ok(())
    }
}

pub(crate) fn renew_isolated_keychain(
    account_id: &str,
    writer: cairn_common::identity::PrincipalRef,
    unusable: bool,
) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        keychain::renew(account_id, writer, unusable)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (account_id, writer, unusable);
        Ok(())
    }
}

fn unlock_isolated_home(account_id: &str, access: CredentialAccess) -> Result<(), IsolatedFailure> {
    #[cfg(target_os = "macos")]
    {
        keychain::unlock(account_id, access)
    }
    #[cfg(target_os = "linux")]
    {
        let _ = access;
        cairn_common::paths::resolve_agy_profile_home(account_id)?;
        Ok(())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (account_id, access);
        Err("Isolated Antigravity accounts are unavailable on this host".into())
    }
}

pub(crate) fn initialize_isolated_home(
    account_id: &str,
    writer: cairn_common::identity::PrincipalRef,
) -> Result<(), String> {
    #[cfg(not(unix))]
    {
        let _ = (account_id, writer);
        Err("Isolated Antigravity sign-in is unavailable on this host".into())
    }
    #[cfg(unix)]
    {
        let id = cairn_common::paths::parse_agy_account_id(account_id)
            .ok_or("Invalid Antigravity profile ID")?;
        cairn_models::session::agy::launch::create_isolated_home(id)?;
        #[cfg(target_os = "macos")]
        keychain::install(account_id, writer)?;
        #[cfg(not(target_os = "macos"))]
        let _ = writer;
        Ok(())
    }
}

pub(crate) fn isolated_home_exists(account_id: &str) -> bool {
    cairn_common::paths::parse_agy_account_id(account_id).is_some_and(|id| {
        !matches!(
            std::fs::symlink_metadata(cairn_common::paths::agy_profile_home(id)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        )
    })
}

pub(crate) fn finish_isolated_cleanup(account_id: &str) -> Result<(), String> {
    let id = cairn_common::paths::parse_agy_account_id(account_id)
        .ok_or("Invalid Antigravity profile ID")?;
    let path = cairn_common::paths::agy_profile_home(id);
    match std::fs::symlink_metadata(path) {
        Ok(_) => {
            let validated = cairn_common::paths::resolve_agy_profile_home(account_id)?;
            std::fs::remove_dir_all(validated)
                .map_err(|error| format!("Could not remove profile home: {error}"))?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("Could not inspect profile home: {error}")),
    }
    #[cfg(target_os = "macos")]
    keychain::forget_password(account_id)?;
    Ok(())
}

pub async fn collect_agy_usage_snapshot(
    orch: &Orchestrator,
) -> cairn_models::types::usage::ProviderUsageSnapshot {
    use cairn_models::types::usage::ProviderUsageSnapshot;
    use cairn_models::usage::agy::{AGY_USAGE_ARGS, AGY_USAGE_SOURCE};

    let now = chrono::Utc::now().timestamp();
    let host = orch.models_runtime().host.clone();
    let agy_path = match tokio::task::spawn_blocking(move || host.resolve_agy()).await {
        Ok(Ok(path)) => path,
        Ok(Err(error)) => {
            return ProviderUsageSnapshot::error(
                AGY_BACKEND_KEY,
                AGY_USAGE_SOURCE,
                error.to_string(),
                None,
            );
        }
        Err(error) => {
            return ProviderUsageSnapshot::error(
                AGY_BACKEND_KEY,
                AGY_USAGE_SOURCE,
                format!("Failed to resolve agy binary: {error}"),
                None,
            );
        }
    };

    let home = cairn_common::paths::agy_home();
    if let Err(error) = cairn_models::session::agy::launch::prepare_legacy_home(
        &home,
        cairn_common::paths::os_home_dir().as_deref(),
    ) {
        return ProviderUsageSnapshot::error(AGY_BACKEND_KEY, AGY_USAGE_SOURCE, error, None);
    }

    let output = match run_agy_command(
        &agy_path,
        &home,
        AGY_USAGE_ARGS,
        crate::orchestrator::usage_refresh::USAGE_REFRESH_TIMEOUT,
        false,
    )
    .await
    {
        Ok(output) => output,
        Err(error) => {
            return ProviderUsageSnapshot::error(AGY_BACKEND_KEY, AGY_USAGE_SOURCE, error, None);
        }
    };

    parse_usage_output(output, now)
}

pub(crate) fn parse_usage_output(
    output: std::process::Output,
    captured_at: i64,
) -> cairn_models::types::usage::ProviderUsageSnapshot {
    use cairn_models::types::usage::{ProviderUsageErrorKind, ProviderUsageSnapshot};
    use cairn_models::usage::agy::{parse_agy_usage_stream, AgyUsageError, AGY_USAGE_SOURCE};

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    match parse_agy_usage_stream(&stdout, &stderr, output.status.code()) {
        Ok(windows) => ProviderUsageSnapshot {
            backend: AGY_BACKEND_KEY.to_string(),
            source: AGY_USAGE_SOURCE.to_string(),
            captured_at,
            windows,
            ..Default::default()
        },
        Err(AgyUsageError::AuthenticationRequired(message)) => {
            let mut snapshot =
                ProviderUsageSnapshot::error(AGY_BACKEND_KEY, AGY_USAGE_SOURCE, message, None);
            snapshot.error_kind = Some(ProviderUsageErrorKind::UsageProbeAuthentication);
            snapshot
        }
        Err(AgyUsageError::Failed(message)) => {
            ProviderUsageSnapshot::error(AGY_BACKEND_KEY, AGY_USAGE_SOURCE, message, None)
        }
    }
}

impl Orchestrator {
    pub(crate) fn agy_conversations_in_use(&self) -> std::collections::HashSet<String> {
        self.process_state
            .processes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|(_, process)| process.backend.as_deref() == Some(AGY_BACKEND_KEY))
            .filter_map(|(_, process)| process.facts.as_ref()?.backend_session_id.clone())
            .collect()
    }

    pub(crate) fn retire_idle_agy_profile_processes(&self, account_id: &str) {
        use crate::orchestrator::lifecycle::{retire_unowned_idle, RetireGrounds};

        for process in self.process_state.warm_processes() {
            let id = &process.run_id;
            if self
                .process_state
                .get_backend(id)
                .is_some_and(|backend| backend.eq_ignore_ascii_case(AGY_BACKEND_KEY))
                && self.process_state.get_account_id(id).as_deref() == Some(account_id)
            {
                let _ = retire_unowned_idle(self, id, RetireGrounds::ProfileDraining);
            }
        }
    }

    pub fn open_cli_sign_in(&self, backend: &str) -> Result<(), String> {
        if let Some(refusal) =
            cairn_common::installation_move::ordinary_start_refusal(&self.config_dir)
        {
            return Err(refusal);
        }
        if backend != AGY_BACKEND_KEY {
            return Err(format!("{backend} has no CLI sign-in to open"));
        }
        let agy = self
            .models_runtime()
            .host
            .resolve_agy()
            .map_err(|error| error.to_string())?;
        let home = cairn_common::paths::agy_home();
        cairn_models::session::agy::launch::prepare_legacy_home(
            &home,
            cairn_common::paths::os_home_dir().as_deref(),
        )?;
        open_terminal_running(&sign_in_script(&agy, &home.to_string_lossy()))
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn sign_in_command(agy: &str, home: &str) -> String {
    let env: Vec<String> = AGY_LAUNCH_ENV
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    format!(
        "cd {home} && exec env HOME={home} {} {}",
        env.join(" "),
        shell_quote(agy),
        home = shell_quote(home)
    )
}

#[doc(hidden)]
pub fn sign_in_script(agy: &str, home: &str) -> String {
    let foreign_identity = FOREIGN_IDENTITY_ENV.join(" ");
    format!(
        "#!/bin/sh\n# Opened by Cairn. Sign in to Antigravity here, then continue the held work in Cairn.\nunset {foreign_identity}\n{}\n",
        sign_in_command(agy, home)
    )
}

// WHY: Opening a .command file avoids the Automation permission needed to script Terminal.
#[cfg(target_os = "macos")]
fn open_terminal_running(script: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let path = std::env::temp_dir().join("cairn-agy-sign-in.command");
    std::fs::write(&path, script)
        .and_then(|()| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)))
        .map_err(|error| format!("Cairn could not write the sign-in script: {error}"))?;
    let status = cairn_common::spawn::command("/usr/bin/open")
        .args(["-a", "Terminal"])
        .arg(&path)
        .status()
        .map_err(|error| format!("Cairn could not open Terminal: {error}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("Terminal did not open ({status})"))
    }
}

#[cfg(not(target_os = "macos"))]
fn open_terminal_running(script: &str) -> Result<(), String> {
    let command = script.lines().last().unwrap_or_default();
    Err(format!(
        "Cairn opens a terminal for this only on macOS. Run this in a terminal on this machine to sign in: {command}"
    ))
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;

    #[test]
    fn a_window_that_reset_since_its_reading_holds_nothing() {
        const NOW: i64 = 1_798_000_000;
        let window = |label: &str, left: f64, resets_at: i64| ProviderUsageWindow {
            id: label.to_string(),
            label: label.to_string(),
            scope: cairn_models::types::usage::ProviderUsageScope::RollingWindow,
            scope_target: None,
            used_percent: 100.0 - left,
            remaining_percent: left,
            resets_at: Some(resets_at),
            reset_at_text: None,
            window_duration_mins: None,
        };
        let reading = |five_hour_reset| ProviderUsageSnapshot {
            captured_at: NOW - 30,
            windows: vec![
                window("5-hour", 0.0, five_hour_reset),
                window("Week", 40.0, NOW + 9_000),
            ],
            ..Default::default()
        };
        assert!(silent_end_quota_refusal(&reading(NOW + 1), None, NOW).is_some());
        let reset = reading(NOW);
        assert!(silent_end_quota_refusal(&reset, None, NOW).is_none());
        let message = silent_end_failure(&Ok(reset), None, NOW);
        assert!(
            message.contains("5-hour: reset since the reading, Week: 40.0%"),
            "{message}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovered_replacement_reaches_agy_as_one_prompt_leading_seed_and_correction() {
        use super::acp_pipe::{is_real_prompt, AcpPipeHost};
        use serde_json::Value;

        const SAFE: &str = "SAFE_PREFIX_CANARY: the operator asked for the parser fix";
        const CORRECTION: &str = "CORRECTED_MESSAGE_CANARY: fix the lexer instead";
        const ABANDONED: [&str; 3] = [
            "ABANDONED_MESSAGE_CANARY",
            "ABANDONED_REPLY_CANARY",
            "ABANDONED_CONVERSATION_CANARY",
        ];
        const RUN: &str = "run-rep";

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let local_db =
            cairn_core_base::storage::LocalDb::open_migrated_for_test(root.join("orch.db"))
                .await
                .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        let db_state = Arc::new(cairn_core_base::db::DbState::new(
            Arc::new(local_db),
            search,
        ));
        let services =
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
        let host = Arc::new(AcpPipeHost::default());
        let base_runtime = crate::orchestrator::models::ModelRuntime::local(
            services.process.clone(),
            cairn_models::managed::ManagedTools::for_host(),
        );
        let runtime = crate::orchestrator::models::ModelRuntime {
            agy: Arc::new(cairn_models::session::agy::AgyCli),
            host: host.clone(),
            ..base_runtime
        };
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .models_runtime(runtime)
        .build();
        orch.provider_usage_captures
            .lock()
            .unwrap()
            .insert((AGY_BACKEND_KEY.to_string(), AGY_BACKEND_KEY.to_string()));

        let db = orch.db.local.clone();
        db.execute_batch(
            r#"INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w-rep', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p-rep', 'w-rep', 'P', 'PREP', '/tmp/prep', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job-rep', 'p-rep', 'running', 1, 1);
             INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
               VALUES ('sess-abandoned', 'job-rep', 'agy', 'conv-ABANDONED_CONVERSATION_CANARY', 'closed', 1, 1, 1),
                      ('sess-successor', 'job-rep', 'agy', NULL, 'open', 2, 2, 2);
             INSERT INTO runs(id, project_id, job_id, session_id, status, start_mode, created_at, updated_at)
               VALUES ('run-abandoned', 'p-rep', 'job-rep', 'sess-abandoned', 'exited', 'new', 1, 1),
                      ('run-rep', 'p-rep', 'job-rep', 'sess-successor', 'starting', 'new', 2, 2);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('ev-abandoned-user', 'run-abandoned', 'sess-abandoned', 1, 1, 'user', '{"content":"ABANDONED_MESSAGE_CANARY"}', 1),
                      ('ev-abandoned-reply', 'run-abandoned', 'sess-abandoned', 2, 1, 'assistant', '{"content":"ABANDONED_REPLY_CANARY"}', 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('turn-rep', 'sess-successor', 'run-rep', 'job-rep', 1, 'pending', 'initial', 2, 2);
             UPDATE jobs SET current_turn_id = 'turn-rep', current_session_id = 'sess-successor' WHERE id = 'job-rep';"#,
        )
        .await
        .unwrap();

        let seed = crate::execution::jobs::lifecycle::build_reseed_seed_content(SAFE, None);
        let prompt = crate::execution::jobs::lifecycle::apply_reseed_seed(
            CORRECTION.to_string(),
            Some(&crate::execution::jobs::lifecycle::ReseedOutcome {
                new_session_id: "sess-successor".to_string(),
                seed_content: seed.clone(),
                handoff: None,
            }),
        );

        let home_uri = "cairn://p/PREP/1/1/builder".to_string();
        let audience = crate::callback::run_bearer::audience_for_host("127.0.0.1");
        let mcp_bearer = orch.run_bearers.mint(RUN, &home_uri, audience).unwrap();
        let cfg = SessionConfig {
            run_id: RUN.to_string(),
            working_dir: root.join("residence").to_string_lossy().into_owned(),
            project_id: "p-rep".to_string(),
            project_key: "PREP".to_string(),
            prompt: prompt.clone(),
            goal_objective: None,
            clear_native_goal: false,
            message_content: crate::agent_process::stdin::MessageContent::text(prompt.as_str()),
            opening_author: cairn_models::interface::session::InputAuthor::Operator,
            system_prompt_content: None,
            system_prompt_dynamic_tail: None,
            project_preferences: None,
            project_instructions: None,
            model: Some(crate::models::Model::new("gemini-4-neon")),
            session_start: super::super::SessionStart::New {
                session_id: "sess-successor".to_string(),
            },
            mcp: crate::config::mcp_setup::stdio_attachment(
                "cairn-cmd",
                3849,
                None,
                "dev",
                None,
                "standard",
            ),
            mcp_bearer: Some(mcp_bearer),
            home_uri,
            max_thinking_tokens: None,
            reasoning_effort: None,
            service_tier: None,
            permissions: super::super::AgentPermissions::new(crate::models::Fence::Allow),
            bidirectional: true,
            identity: None,
            account_id: None,
            output_schema: None,
            prompt_profile: crate::system_prompt::PromptProfile::Authoring,
            prepared_turn: None,
            is_ephemeral_call: false,
            held_at_gate: false,
            login_account: None,
            credential_access: crate::credentials::CredentialAccess::PromptAllowed,
        };

        let launch_orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            AgyBackend.start_session(cfg, &launch_orch, crate::backends::Admitted::for_test(None))
        })
        .await
        .unwrap()
        .expect("the recovered replacement opens and dispatches its turn");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !host.frames.lock().unwrap().iter().any(is_real_prompt) {
            assert!(
                std::time::Instant::now() < deadline,
                "agy never received the replacement prompt"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let frames = host.frames.lock().unwrap().clone();

        assert_eq!(host.spawned.lock().unwrap().len(), 1, "one agy process");
        let methods: Vec<&str> = frames
            .iter()
            .filter_map(|frame| frame["method"].as_str())
            .collect();
        assert_eq!(
            methods.iter().filter(|m| **m == "session/new").count(),
            1,
            "a new conversation: {methods:?}"
        );
        for reopen in ["session/resume", "session/fork", "session/load"] {
            assert!(!methods.contains(&reopen), "{reopen} sent: {methods:?}");
        }

        let prompts: Vec<&Value> = frames.iter().filter(|f| is_real_prompt(f)).collect();
        assert_eq!(prompts.len(), 1, "exactly one real prompt: {methods:?}");
        assert_eq!(
            prompts[0]["params"]["sessionId"],
            super::acp_pipe::CONVERSATION
        );
        let blocks = prompts[0]["params"]["prompt"].as_array().unwrap();
        assert_eq!(blocks.len(), 1, "one text block: {blocks:?}");
        assert_eq!(blocks[0]["type"], "text");
        let sent = blocks[0]["text"].as_str().unwrap();
        assert!(
            sent.starts_with(&seed),
            "the seed leads the prompt: {sent:?}"
        );
        assert_eq!(sent.matches(SAFE).count(), 1, "safe prefix once: {sent:?}");
        assert_eq!(
            sent.matches(CORRECTION).count(),
            1,
            "correction once: {sent:?}"
        );
        assert!(sent.find(SAFE) < sent.find(CORRECTION));
        assert!(
            sent.ends_with(CORRECTION),
            "the correction is the trigger: {sent:?}"
        );
        assert_eq!(sent, prompt, "the composed prompt arrives verbatim");

        let wire = serde_json::to_string(&frames).unwrap();
        assert_eq!(
            wire.matches(SAFE).count(),
            1,
            "safe prefix once on the wire"
        );
        assert_eq!(
            wire.matches(CORRECTION).count(),
            1,
            "correction once on the wire"
        );
        for canary in ABANDONED {
            assert!(!wire.contains(canary), "{canary} reached agy: {wire}");
        }

        let placed = host.placed.lock().unwrap().clone();
        assert!(!placed.is_empty(), "the residence was placed");
        for (path, contents) in &placed {
            for marker in [SAFE, CORRECTION].iter().chain(ABANDONED.iter()) {
                assert!(!contents.contains(marker), "{path} carries {marker}");
            }
        }
    }
}
