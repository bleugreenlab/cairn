//! Antigravity (`agy`) backend: Gemini agents run by Google's own CLI, which
//! owns its sign-in, its model calls and its agent loop. Cairn supplies the
//! instructions, the messages and its MCP server, and applies run and job
//! policy to what the session driver (`cairn_session::backends::agy`) reports.
//!
//! Policy this backend keeps (tenet 1472):
//! - The session verb only. Nothing here serves `complete`, `decide` or
//!   `embed`, and the facet refuses a tool-free launch.
//! - No credential from Cairn. Sessions run under Cairn's private agy home
//!   (`cairn_common::paths::agy_home`), which isolates agy's configuration
//!   and conversations; on macOS the sign-in itself lives in the login
//!   keychain, shared with the operator's own `agy`. The operator signs in
//!   in the interactive `agy` that "Open agy" starts there; a signed-out CLI
//!   holds the work as "authentication required" until they have, and Cairn
//!   never signs in.
//! - Limits come only from agy's own output. A quota holds the work until the
//!   reset agy printed; with none printed, until the operator continues it.
//!   Nothing retries on a clock of Cairn's.
//! - A turn completes only on agy's protocol result. Any other end retires
//!   the process, and the conversation continues in a new process resumed by
//!   its recorded id.
//!
//! The catalog ships it opt-in, and it is reached only through an atomic
//! `{ backend: "agy", model }` selection: a Gemini slug alone never names it,
//! and [`refuse_off_provider`] stops one whose provider was lost from
//! starting anywhere else.
//!
//! A conversation lives in agy's state on one machine, recorded on its
//! session as that machine's device id; a resume anywhere else is refused.
//! A message for a running turn waits in Cairn's queue for the turn's end
//! ([`AgentBackend::takes_input_only_between_turns`]).

use super::run_state::{
    resolve_run_db, run_backend_db, run_job_id, run_status, transition_run_to_live,
};
use super::{AgentBackend, SessionConfig};
use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::models::RunStatus;
use crate::orchestrator::lifecycle::{
    apply_claude_artifact_handoff, apply_claude_turn_completion, was_host_interrupted,
    ClaudeTurnContext,
};
use crate::orchestrator::session::{
    assemble_prompt_segments, flatten_prompt_segments, insert_error_event,
    persist_system_prompt_event,
};
use crate::orchestrator::Orchestrator;
use crate::storage::{DbError, RowExt};
use cairn_models::interface::session::{
    AgyHome, AgySpec, ProviderSpec, SecretEnv, SessionError, SessionSpec, SessionStart,
};
use cairn_models::types::catalog::{
    is_agy_model, DiscoveredModel, DiscoveredReasoningEffort, ServedVerb, Verb, Wire,
    AGY_MODEL_SPECS,
};
use cairn_models::wire::agy_acp::ProviderRefusal;
pub use cairn_session::backends::agy::AGY_BACKEND_NAME;
use cairn_session::backends::agy::{AgyHost, AgyRuntime, AgyTurnEnd};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;

/// The backend key: the provider key the facet's session facts carry.
pub const AGY_BACKEND_KEY: &str = cairn_models::session::agy::AGY_PROVIDER;

pub struct AgyBackend;

pub(crate) fn register_launched_process(
    state: &crate::agent_process::process::AgentProcessState,
    run_id: &str,
    mut process: crate::agent_process::process::ActiveProcess,
    selected_model: Option<&str>,
    facts: cairn_models::interface::session::SessionFacts,
) -> Result<(), String> {
    // Warm reuse compares the selection, not the provider's resolved base ID.
    process.model = selected_model.map(str::to_string);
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

    /// Whether agy is installed, at the pinned version, is the session host's
    /// to answer at launch; there is no build of it for Windows.
    fn is_available(&self) -> Result<(), String> {
        if cfg!(windows) {
            Err("Antigravity's CLI runs only on macOS and Linux".to_string())
        } else {
            Ok(())
        }
    }

    /// The declared models: the CLI's own listing is not read, because
    /// refreshing a catalog must not start agy.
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

    /// An agent session over agy's ACP wire, and nothing else.
    fn serves(&self, _orch: &Orchestrator, _project_id: Option<&str>) -> Vec<ServedVerb> {
        vec![ServedVerb {
            verb: Verb::Session,
            wire: Wire::AgyAcp,
        }]
    }

    // `native_tools_removed` keeps the default refusal: Cairn's custom agent
    // declares no native tool, but agy still injects helpers of its own
    // (`call_mcp_tool`, `list_resources`, `read_resource`, `manage_task`).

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
        refuse_account_pin(config.account_id.as_deref())?;
        let run_id = config.run_id.clone();
        let session_id = Some(config.session_start.session_id().to_string());
        let run_db = resolve_run_db(AGY_BACKEND_NAME, orch, &run_id)?;

        // The conversation lives in agy's state on one machine. Check it is
        // this one before anything is placed, and claim it for a new or forked
        // session.
        settle_residence(
            &run_db,
            &config.session_start,
            &orch.anon_device_manager.device_id(),
        )
        .inspect_err(|message| insert_error_event(orch, &run_id, session_id.as_deref(), message))?;

        // The stdio attachment authenticates by process lineage, which needs
        // no secret. One that did would have to be written into agy's MCP
        // config file, so it is refused rather than placed on disk.
        let bearer = config
            .mcp_bearer
            .as_ref()
            .ok_or_else(|| format!("run {run_id} has no MCP bearer to attach Cairn with"))?;
        if crate::mcp::run_bearer::mcp_credential_env(&config.mcp, bearer)?.is_some() {
            return Err(
                "Antigravity attaches Cairn only by process lineage; this host's attachment needs a credential, which Cairn will not write into agy's config"
                    .to_string(),
            );
        }

        let workspace = crate::workspace::instructions::read_workspace_instructions();
        let project = crate::workspace::instructions::read_project_instructions(
            std::path::Path::new(&config.working_dir),
        );
        let segments = assemble_prompt_segments(
            &crate::system_prompt::cairn_system_prompt(config.prompt_profile),
            workspace.as_deref(),
            project.as_deref(),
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

        let scope = crate::mcp::run_bearer::BearerScope::Run(run_id.clone());
        let mcp_ready = orch.run_bearers.prepare_tools_listed_signal(scope.clone());

        let spec = SessionSpec {
            start: config.session_start.clone(),
            model: config.model.as_ref().map(|model| model.to_string()),
            // Passed through so the facet validates or refuses what agy cannot
            // honour, rather than this backend silently dropping it.
            effort: config.reasoning_effort.clone(),
            approval: super::approval_mode(config.permissions.fence),
            output_schema: config.output_schema.clone(),
            cwd: agy_residence(&config.working_dir),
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
            account_id: None,
            provider: ProviderSpec::Agy(AgySpec {
                instructions: flatten_prompt_segments(&segments),
                home: agy_home().inspect_err(|message| {
                    insert_error_event(orch, &run_id, session_id.as_deref(), message)
                })?,
                mcp_ready,
            }),
        };

        let runtime = orch.models_runtime();
        let root = orch.run_bearers.pending_root(&config.mcp, scope);
        orch.start_attempts.handshake_began(&run_id);
        let launched = match runtime.agy.open(runtime.host.as_ref(), spec) {
            Ok(launched) => launched,
            Err(SessionError::ProviderRefused { refusal, evidence }) => {
                // Under ordinary_admission, start_session runs while the caller
                // holds job_launch_lock and BEFORE start_prepared_turn_and_publish
                // transitions the pending turn to `running` and captures the
                // registered ProcessIdentity. Register a placeholder ActiveProcess
                // so admission attaches the turn cleanly, then synchronize on
                // job_launch_lock in a background thread before yielding the now-
                // running turn and arming the provider-limit hold (which also
                // releases the admission claim and removes the placeholder).
                if let Err(error) = transition_run_to_live(AGY_BACKEND_NAME, orch, &run_db, &run_id)
                {
                    log::warn!("Failed to transition Antigravity run {run_id} to live: {error}");
                }
                let job_id = run_job_id(AGY_BACKEND_NAME, &run_db, &run_id);
                let process = crate::agent_process::process::ActiveProcess::new(
                    Arc::new(Mutex::new(None)),
                    Arc::new(Mutex::new(None)),
                    session_id.clone(),
                    job_id.clone(),
                );
                orch.process_state
                    .register_process(run_id.clone(), process)?;
                let orch = orch.clone();
                thread::spawn(move || {
                    if let Some(job_id) = job_id.as_deref() {
                        let lock = orch.job_launch_lock(job_id);
                        let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    }
                    match hold_run_for_refusal(&orch, &run_db, &run_id, &refusal, &evidence, false)
                    {
                        Ok(()) => {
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
            let process = crate::agent_process::process::ActiveProcess::new(
                launched.process,
                control.clone(),
                session_id.clone(),
                run_job_id(AGY_BACKEND_NAME, &run_db, &run_id),
            );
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
                // The cancelled warm-up carries none of the turn: the input
                // boundary is the real `session/prompt` after it.
                if let Some(agy) = control
                    .as_any_mut()
                    .downcast_mut::<cairn_models::session::agy::AgyControl>()
                {
                    agy.warm_up(&config.message_content, config.opening_author)?;
                }
                orch.start_attempts.delivering_input(&run_id);
                control.open_turn(&config.message_content, config.opening_author)?;
            }
        }

        let confirm_conversation = matches!(
            config.session_start,
            SessionStart::New { .. } | SessionStart::Fork { .. }
        );
        orch.capture_agy_usage_after_launch();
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

    /// A process whose turn completed takes the next message.
    fn supports_warm_processes(&self) -> bool {
        true
    }

    /// agy delivers a message written mid-turn at the next turn boundary, as
    /// a turn of its own (measured), so Cairn keeps it queued until then.
    fn takes_input_only_between_turns(&self) -> bool {
        true
    }
}

/// Antigravity runs on the one Google account signed in to agy on this
/// machine. Cairn holds no account for it, so a launch pinned to one is asking
/// for a second account, which is refused rather than ignored.
fn refuse_account_pin(account_id: Option<&str>) -> Result<(), String> {
    match account_id {
        Some(account) => Err(format!(
            "Antigravity runs only on the Google account signed in to agy on this machine; Cairn does not choose an account for it, so the pinned account {account} cannot be used. Remove the account pin, or switch accounts by signing in to agy yourself."
        )),
        None => Ok(()),
    }
}

/// Refuse to start a model only Antigravity serves on any other provider.
/// Its selection names the provider; a launch that lost it would otherwise
/// infer Claude from the bare name and hand Claude a Gemini slug.
pub(crate) fn refuse_off_provider(backend: &str, model: Option<&str>) -> Result<(), String> {
    match model {
        Some(model) if backend != AGY_BACKEND_KEY && is_agy_model(model) => Err(format!(
            "{model} runs only on Antigravity, but this session resolved to {backend}. Select it with its provider (agy) in the agent's model selection; Cairn never infers a provider from a Gemini model's name."
        )),
        _ => Ok(()),
    }
}

/// Check that the conversation `start` opens (whether resumed or forked) lives
/// on this machine (`here`, its stable device id), and claim this machine for
/// a session that has none recorded.
///
/// A session with no recorded host is claimed rather than refused: before
/// the host was recorded, agy ran only on the machine of the Cairn that owns
/// this database, so an unrecorded conversation is already this machine's.
fn settle_residence(
    run_db: &Arc<crate::storage::LocalDb>,
    start: &SessionStart,
    here: &str,
) -> Result<(), String> {
    let session = start.session_id().to_string();
    let backend_id = start.replayed_backend_id().map(str::to_string);
    let db = run_db.clone();
    let residence = run_backend_db(AGY_BACKEND_NAME, async move {
        crate::sessions::queries::conversation_residence(&db, &session, backend_id.as_deref()).await
    })?;
    check_residence(&residence, here)?;
    let db = run_db.clone();
    let session = start.session_id().to_string();
    let here = here.to_string();
    run_backend_db(AGY_BACKEND_NAME, async move {
        crate::sessions::queries::claim_host_if_unset(&db, &session, &here).await
    })?;
    Ok(())
}

/// Refuse when a conversation's recorded residence belongs to another machine.
fn check_residence(
    residence: &crate::sessions::queries::ConversationResidence,
    here: &str,
) -> Result<(), String> {
    if let Some(host) = residence.host_id.as_deref().filter(|host| *host != here) {
        return Err(format!(
            "This Antigravity conversation lives in agy's state on another machine (device {host}), not this one (device {here}). Continue it from Cairn on that machine: a conversation never moves between machines."
        ));
    }
    Ok(())
}

/// The homes a launch spans: agy's private one, and the runner's own `HOME`
/// and Cairn home, which Cairn's MCP server gets back. `cairn run` batches
/// execute through the runner and its executors, never agy's shell, so they
/// keep the executor's `HOME`, Git and SSH configuration and toolchains.
fn agy_home() -> Result<AgyHome, String> {
    let runner_home = cairn_common::paths::os_home_dir().ok_or_else(|| {
        "Cairn could not determine this machine's home directory, which Antigravity's MCP attachment needs".to_string()
    })?;
    Ok(AgyHome {
        private: cairn_common::paths::agy_home()
            .to_string_lossy()
            .into_owned(),
        runner_home: runner_home.to_string_lossy().into_owned(),
        cairn_home: cairn_common::paths::cairn_home()
            .to_string_lossy()
            .into_owned(),
    })
}

/// agy's working directory: its own directory inside the run's residence.
/// agy reads `.agents/` from its working directory, and project instructions
/// are read from `AGENTS.md` in the residence itself; keeping agy's files a
/// level down means nothing Cairn writes for agy is ever read back as the
/// next launch's project instructions.
fn agy_residence(working_dir: &str) -> String {
    std::path::Path::new(working_dir)
        .join("agy")
        .to_string_lossy()
        .into_owned()
}

/// The non-secret environment of a launch: the run identity Cairn's MCP
/// entry reports, and the git identity commits are authored with.
fn launch_env(
    run_id: &str,
    user: Option<crate::identity::UserIdentity>,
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

struct AgyReaderHost {
    transcripts: super::transcript_host::SessionTranscriptHost,
}

impl std::ops::Deref for AgyReaderHost {
    type Target = super::transcript_host::SessionTranscriptHost;
    fn deref(&self) -> &Self::Target {
        &self.transcripts
    }
}

fn hold_run_for_refusal(
    orch: &Orchestrator,
    run_db: &Arc<crate::storage::LocalDb>,
    run_id: &str,
    refusal: &ProviderRefusal,
    evidence: &str,
    tool_in_flight: bool,
) -> Result<(), String> {
    use crate::orchestrator::wakes::{
        yield_and_arm_provider_limit_hold, ProviderLimitObservation,
        RESUME_GATE_AUTHENTICATION_REQUIRED, RESUME_GATE_TOOL_IN_FLIGHT,
        RESUME_GATE_UNDECLARED_RESET,
    };
    let now = chrono::Utc::now().timestamp();
    let hold = refusal_hold(refusal, now);
    // A tool call with no answer could run twice on resume, whatever the
    // refusal: only the operator decides.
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
    let (job_id, turn_id) = run_backend_db(AGY_BACKEND_NAME, async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT r.job_id, t.id FROM runs r JOIN turns t ON t.run_id = r.id
                         WHERE r.id = ?1 ORDER BY t.sequence DESC LIMIT 1",
                        (run.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::internal("provider hold has no owning turn"))?;
                Ok((row.text(0)?, row.text(1)?))
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    let observation = ProviderLimitObservation {
        job_id: job_id.clone(),
        run_id: run_id.to_string(),
        turn_id: turn_id.clone(),
        backend: AGY_BACKEND_KEY.to_string(),
        account_id: None,
        retry_not_before: hold.retry_not_before,
        boundary_source: hold.boundary_source.to_string(),
        observed_text: Some(evidence.to_string()),
        resume_gate: gate,
        boundary_account_id: None,
        now,
    };
    // The hold is state, not history: the job's chat shows it while it is
    // active (`job_provider_hold`), and nothing is written to the
    // transcript that would outlive it. The turn's change is what tells
    // that view to look again.
    let db = run_db.clone();
    let emitter = orch.services.emitter.clone();
    run_backend_db(AGY_BACKEND_NAME, async move {
        yield_and_arm_provider_limit_hold(&db, observation).await?;
        let change = cairn_db::changes::turn_db_change_for_id(&db, &turn_id, "update").await;
        let _ = emitter.emit("db-change", change);
        Ok::<_, String>(())
    })?;
    let warmed = crate::orchestrator::lifecycle::warm_provider_held_run(orch, run_id);
    if !warmed {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
            log::error!("Failed to recompute held Antigravity job {job_id}: {error}");
        }
    }
    // The process is retired (if one was registered): the held work resumes in a new one.
    crate::orchestrator::lifecycle::release_and_stop_process(orch, run_id);
    Ok(())
}

impl AgyReaderHost {
    /// Whoever asked for this process's end (a stop, a park, a teardown, a
    /// handoff) settles the run; the reader only reports.
    fn host_owns_the_end(&self) -> bool {
        was_host_interrupted(&self.orch, &self.run_id)
            || self
                .orch
                .process_state
                .get_occupancy(&self.run_id)
                .is_none()
    }

    /// The turn ended short of completion and the process is retired. The run
    /// ends crashed with the turn interrupted, so the job stays resumable: its
    /// next message resumes the conversation in a new process.
    fn retire(&self, message: &str) {
        if !self.host_owns_the_end() {
            apply_claude_turn_completion(
                &self.orch,
                &self.emitter,
                &self.run_id,
                self.session_id.as_deref(),
                ClaudeTurnOutcome::Failed {
                    message: message.to_string(),
                },
                ClaudeTurnContext {
                    terminal_tool_completed: false,
                    terminal_interrupt_ack_pending: false,
                },
            );
        }
        crate::orchestrator::lifecycle::release_and_stop_process(&self.orch, &self.run_id);
    }

    fn hold(
        &self,
        refusal: &ProviderRefusal,
        evidence: &str,
        tool_in_flight: bool,
    ) -> Result<(), String> {
        hold_run_for_refusal(
            &self.orch,
            &self.run_db,
            &self.run_id,
            refusal,
            evidence,
            tool_in_flight,
        )
    }
}

impl AgyHost for AgyReaderHost {
    fn subscription_tier(&self, id: Option<&str>, name: Option<&str>) {
        self.orch.observe_agy_subscription_tier(id.zip(name));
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

    fn complete(&self, end: AgyTurnEnd, terminal_tool_called: bool) {
        match end {
            AgyTurnEnd::Completed => {
                self.orch.capture_agy_usage_after_launch();
                apply_claude_turn_completion(
                    &self.orch,
                    &self.emitter,
                    &self.run_id,
                    self.session_id.as_deref(),
                    ClaudeTurnOutcome::Completed,
                    ClaudeTurnContext {
                        terminal_tool_completed: terminal_tool_called,
                        terminal_interrupt_ack_pending: false,
                    },
                )
            }
            // The work was handed off before the turn was cancelled; under ACP
            // the process stays warm.
            AgyTurnEnd::Interrupted { .. } if terminal_tool_called => {
                apply_claude_artifact_handoff(&self.orch, &self.emitter, &self.run_id);
            }
            // Host-requested cancel keeps the ACP process warm; an unexpected
            // provider-initiated cancel retires it.
            AgyTurnEnd::Interrupted {
                message,
                host_requested,
            } => {
                if host_requested {
                    // stop_session_internal / park_owned_turn_launch_locked hold
                    // job_launch_lock across send_interrupt and
                    // transition_to_warm_if_owned. A 2 ms ACP session/cancel
                    // response can arrive before transition_to_warm_if_owned
                    // executes; synchronize on job_launch_lock so we never race
                    // ahead of warming and falsely retire the warm process.
                    let job_id = self
                        .orch
                        .process_state
                        .processes
                        .lock()
                        .ok()
                        .and_then(|procs| procs.get(&self.run_id).and_then(|p| p.job_id.clone()))
                        .or_else(|| run_job_id(AGY_BACKEND_NAME, &self.run_db, &self.run_id));
                    if let Some(job_id) = job_id {
                        let lock = self.orch.job_launch_lock(&job_id);
                        let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    }
                    if was_host_interrupted(&self.orch, &self.run_id) {
                        apply_claude_turn_completion(
                            &self.orch,
                            &self.emitter,
                            &self.run_id,
                            self.session_id.as_deref(),
                            ClaudeTurnOutcome::Failed { message },
                            ClaudeTurnContext {
                                terminal_tool_completed: false,
                                terminal_interrupt_ack_pending: false,
                            },
                        );
                    } else if self.orch.process_state.has_process(&self.run_id) == Some(true) {
                        // Host requested cancel and the process is still live:
                        // keep it warm instead of crashing or retiring it.
                        crate::orchestrator::lifecycle::transition_to_warm_state(
                            &self.orch,
                            &self.run_id,
                            None,
                        );
                        let _ = self.emitter.emit(
                            "run-turn-completed",
                            serde_json::json!({"run_id": self.run_id, "is_warm": true}),
                        );
                    }
                } else if was_host_interrupted(&self.orch, &self.run_id) {
                    apply_claude_turn_completion(
                        &self.orch,
                        &self.emitter,
                        &self.run_id,
                        self.session_id.as_deref(),
                        ClaudeTurnOutcome::Failed { message },
                        ClaudeTurnContext {
                            terminal_tool_completed: false,
                            terminal_interrupt_ack_pending: false,
                        },
                    );
                } else {
                    self.retire(&message);
                }
            }
            AgyTurnEnd::Failed { message } => self.retire(&message),
            AgyTurnEnd::Refused {
                refusal,
                evidence,
                message,
                tool_in_flight,
            } => {
                if let Err(error) = self.hold(&refusal, &evidence, tool_in_flight) {
                    log::warn!("Could not hold Antigravity run {}: {error}", self.run_id);
                    self.error(&format!(
                        "Cairn could not hold this work after Antigravity's refusal ({error}); it failed instead: {message}"
                    ));
                    self.retire(&message);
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

    /// Every turn the stream owed was reported before this. A process that a
    /// completed turn left warm, and that then died (a hard kill, an exit),
    /// ends its run as an exit: the conversation resumes from its id.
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
        // The message that opened the turn was written and claimed; whether
        // agy recorded it before the process ended is unknown, and it is not
        // sent again, so a resume never repeats it blindly.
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
enum HoldGate {
    UndeclaredReset,
    AuthenticationRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RefusalHold {
    retry_not_before: Option<i64>,
    boundary_source: &'static str,
    gate: Option<HoldGate>,
}

/// How a refusal holds the work. A quota waits on the reset agy printed, and
/// only a future one; anything else waits on the operator, never on a clock.
fn refusal_hold(refusal: &ProviderRefusal, now: i64) -> RefusalHold {
    match refusal {
        ProviderRefusal::Quota { resets_at } => {
            let reset = resets_at
                .as_deref()
                .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
                .map(|at| at.timestamp())
                .filter(|at| *at > now);
            // The hold table's own vocabulary, as Claude's holds use it: a
            // reset read from the provider's words, or none known. What kind
            // of hold it is lives in the gate.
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

/// Collect Antigravity's live Gemini quota windows by running the unmodified
/// managed `agy usage --output-format stream-json` inside Cairn's private agy
/// home (tenet 1472: Cairn never reads agy's credentials or calls Google's
/// endpoints).
pub async fn collect_agy_usage_snapshot(
    orch: &Orchestrator,
) -> cairn_models::types::usage::ProviderUsageSnapshot {
    use cairn_models::session::agy::{AGY_LAUNCH_ENV, FOREIGN_IDENTITY_ENV};
    use cairn_models::types::usage::{ProviderUsageErrorKind, ProviderUsageSnapshot};
    use cairn_models::usage::agy::{
        parse_agy_usage_stream, AgyUsageError, AGY_USAGE_ARGS, AGY_USAGE_SOURCE,
    };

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
    if let Err(error) = cairn_models::session::agy::launch::prepare_private_home(&home) {
        return ProviderUsageSnapshot::error(AGY_BACKEND_KEY, AGY_USAGE_SOURCE, error, None);
    }

    let mut command = tokio::process::Command::new(&agy_path);
    command
        .args(AGY_USAGE_ARGS)
        .current_dir(&home)
        .env("HOME", &home)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    for (name, value) in AGY_LAUNCH_ENV {
        command.env(name, value);
    }
    for name in FOREIGN_IDENTITY_ENV {
        command.env_remove(name);
    }

    let output = match command.output().await {
        Ok(output) => output,
        Err(error) => {
            return ProviderUsageSnapshot::error(
                AGY_BACKEND_KEY,
                AGY_USAGE_SOURCE,
                format!("Failed to run agy usage: {error}"),
                None,
            );
        }
    };

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    match parse_agy_usage_stream(&stdout, &stderr, output.status.code()) {
        Ok(windows) => ProviderUsageSnapshot {
            backend: AGY_BACKEND_KEY.to_string(),
            source: AGY_USAGE_SOURCE.to_string(),
            captured_at: now,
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
    /// Open a terminal on this machine running `backend`'s own CLI (only
    /// Antigravity has one to sign in with), for the operator to sign in.
    /// The terminal is the operator's: Cairn starts it and reads nothing of
    /// what passes through it. Only macOS opens one; any other host is told
    /// the command to run instead. Blocks while a first install lands.
    pub fn open_cli_sign_in(&self, backend: &str) -> Result<(), String> {
        if backend != AGY_BACKEND_KEY {
            return Err(format!("{backend} has no CLI sign-in to open"));
        }
        let agy = self
            .models_runtime()
            .host
            .resolve_agy()
            .map_err(|error| error.to_string())?;
        let home = cairn_common::paths::agy_home();
        cairn_models::session::agy::launch::prepare_private_home(&home)?;
        open_terminal_running(&sign_in_script(&agy, &home.to_string_lossy()))
    }
}

/// `value` as one single-quoted shell word.
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// The command that runs `agy` interactively as every launch runs it: in
/// Cairn's private agy `home` (as `HOME` and as its working directory), so
/// the sign-in lands where sessions look for it, and with its self-updater
/// off, so the pinned binary stays the pinned one.
fn sign_in_command(agy: &str, home: &str) -> String {
    let env: Vec<String> = cairn_models::session::agy::AGY_LAUNCH_ENV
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

fn sign_in_script(agy: &str, home: &str) -> String {
    format!(
        "#!/bin/sh\n# Opened by Cairn. Sign in to Antigravity here, then continue the held work in Cairn.\n{}\n",
        sign_in_command(agy, home)
    )
}

/// A `.command` file opens in Terminal.app as a new window that runs it,
/// without the Automation permission scripting Terminal would need.
#[cfg(target_os = "macos")]
fn open_terminal_running(script: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let path = std::env::temp_dir().join("cairn-agy-sign-in.command");
    std::fs::write(&path, script)
        .and_then(|()| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)))
        .map_err(|error| format!("Cairn could not write the sign-in script: {error}"))?;
    let status = std::process::Command::new("/usr/bin/open")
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
mod tests {
    use super::*;

    const NOW: i64 = 1_796_000_000;

    /// The operator signs in to the same pinned binary every launch runs, in
    /// the same private home, with its self-updater off as on every launch.
    #[test]
    fn the_sign_in_script_runs_the_managed_agy_in_the_private_home_without_its_updater() {
        let script = sign_in_script(
            "/Users/o'neil/tools/agy/1.5.22-mac_arm64/agy",
            "/Users/o'neil/My Cairn/agy-home",
        );
        assert!(script.starts_with("#!/bin/sh\n"));
        assert!(script.ends_with(
            "\ncd '/Users/o'\\''neil/My Cairn/agy-home' && exec env HOME='/Users/o'\\''neil/My Cairn/agy-home' AGY_CLI_DISABLE_AUTO_UPDATE=true '/Users/o'\\''neil/tools/agy/1.5.22-mac_arm64/agy'\n"
        ));
        assert!(cairn_common::paths::agy_home().ends_with(cairn_common::paths::AGY_HOME_DIR));
    }

    /// What a launch writes for agy is the assembled prompt; read back as
    /// project instructions it would compound into every later launch's
    /// prompt.
    #[test]
    fn a_launchs_files_are_never_read_back_as_project_instructions() {
        let residence = tempfile::tempdir().unwrap();
        let working_dir = residence.path().to_string_lossy().into_owned();
        let files = cairn_models::session::agy::launch::residence_files(
            &agy_residence(&working_dir),
            "the whole assembled prompt",
            &cairn_models::session::mcp::McpServers::new(Vec::new()).unwrap(),
            &BTreeMap::new(),
            &AgyHome {
                private: "/h/.cairn/agy-home".to_string(),
                runner_home: "/h".to_string(),
                cairn_home: "/h/.cairn".to_string(),
            },
        )
        .unwrap();
        for file in files {
            std::fs::create_dir_all(&file.dir).unwrap();
            std::fs::write(
                std::path::Path::new(&file.dir).join(&file.name),
                file.contents,
            )
            .unwrap();
        }

        assert_eq!(
            crate::workspace::instructions::read_project_instructions(residence.path()),
            None
        );
    }

    #[test]
    fn a_quota_waits_only_on_a_future_reset_agy_printed() {
        let hold = refusal_hold(
            &ProviderRefusal::Quota {
                resets_at: Some("2026-12-08T19:53:36Z".to_string()),
            },
            NOW,
        );
        assert_eq!(hold.retry_not_before, Some(1_796_759_616));
        assert_eq!(hold.gate, None);

        for resets_at in [None, Some("2020-01-01T00:00:00Z"), Some("not a time")] {
            let hold = refusal_hold(
                &ProviderRefusal::Quota {
                    resets_at: resets_at.map(str::to_string),
                },
                NOW,
            );
            assert_eq!(hold.retry_not_before, None, "{resets_at:?}");
            assert_eq!(hold.gate, Some(HoldGate::UndeclaredReset), "{resets_at:?}");
        }
    }

    #[test]
    fn a_conversation_resumes_and_forks_only_on_its_machine() {
        use crate::sessions::queries::ConversationResidence;
        let recorded = ConversationResidence {
            host_id: Some("mac".to_string()),
            usage_baseline: None,
        };
        let refused = check_residence(&recorded, "linux").unwrap_err();
        assert!(refused.contains("another machine"), "{refused}");
        assert!(check_residence(&recorded, "mac").is_ok());

        let unclaimed = ConversationResidence {
            host_id: None,
            usage_baseline: None,
        };
        assert!(check_residence(&unclaimed, "linux").is_ok());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn settle_residence_refuses_cross_machine_resume_and_fork() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-residence-fork.db").await);
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w1', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'w1', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-1', 'p1', 'running', 1, 1);",
        )
        .await
        .unwrap();
        crate::sessions::queries::create_with_id(&db, "src-sess", Some("job-1"), None, "agy")
            .await
            .unwrap();
        crate::sessions::queries::create_with_id(&db, "fork-sess", Some("job-1"), None, "agy")
            .await
            .unwrap();
        db.execute_batch(
            "UPDATE sessions SET backend_id = 'conv-1', host_id = 'mac-a' WHERE id = 'src-sess'",
        )
        .await
        .unwrap();

        let resume = SessionStart::Resume {
            session_id: "src-sess".to_string(),
            backend_id: "conv-1".to_string(),
        };
        let fork = SessionStart::Fork {
            session_id: "fork-sess".to_string(),
            source_backend_id: "conv-1".to_string(),
        };

        let db_r = db.clone();
        let err = tokio::task::spawn_blocking(move || settle_residence(&db_r, &resume, "mac-b"))
            .await
            .unwrap()
            .unwrap_err();
        assert!(err.contains("another machine"), "{err}");

        let db_f = db.clone();
        let fork_clone = fork.clone();
        let err =
            tokio::task::spawn_blocking(move || settle_residence(&db_f, &fork_clone, "mac-b"))
                .await
                .unwrap()
                .unwrap_err();
        assert!(err.contains("another machine"), "{err}");

        // Same machine succeeds and claims host_id on the forked session.
        let db_ok = db.clone();
        tokio::task::spawn_blocking(move || settle_residence(&db_ok, &fork, "mac-a"))
            .await
            .unwrap()
            .unwrap();
        let forked_host = db
            .query_opt_text("SELECT host_id FROM sessions WHERE id = 'fork-sess'", ())
            .await
            .unwrap();
        assert_eq!(forked_host.as_deref(), Some("mac-a"));
    }

    /// The hold table checks its `boundary_source`; a value outside that
    /// check fails the insert, and the work fails instead of being held.
    #[tokio::test]
    async fn every_hold_agy_arms_records_a_boundary_the_table_admits() {
        let db = cairn_db::storage::migrated_test_db("agy-holds.db").await;
        let schema = db
            .query_opt_text(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'provider_limit_holds'",
                (),
            )
            .await
            .unwrap()
            .expect("the hold table");
        for refusal in [
            ProviderRefusal::Quota {
                resets_at: Some("2026-12-08T19:53:36Z".to_string()),
            },
            ProviderRefusal::Quota { resets_at: None },
            ProviderRefusal::AuthenticationRequired,
        ] {
            let source = refusal_hold(&refusal, NOW).boundary_source;
            assert!(
                schema.contains(&format!("'{source}'")),
                "{refusal:?} records {source}, which the table refuses"
            );
        }
    }

    #[test]
    fn a_second_account_is_refused_by_name() {
        assert!(refuse_account_pin(None).is_ok());
        let refused = refuse_account_pin(Some("acc_google_2")).unwrap_err();
        assert!(refused.contains("acc_google_2"), "{refused}");
        assert!(refused.contains("signing in to agy yourself"), "{refused}");
    }

    #[test]
    fn a_signed_out_cli_waits_on_the_operator() {
        let hold = refusal_hold(&ProviderRefusal::AuthenticationRequired, NOW);
        assert_eq!(hold.retry_not_before, None);
        assert_eq!(hold.gate, Some(HoldGate::AuthenticationRequired));
    }

    /// Tenet 1472: the session verb, over agy's own wire, and nothing a
    /// one-shot route could select. agy injects helpers of its own beside
    /// Cairn's tools, so the backend never claims native tools are removed.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_registered_backend_serves_only_sessions() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let backend = super::super::backend_for_name(Some(AGY_BACKEND_KEY));
        assert_eq!(backend.name(), AGY_BACKEND_NAME);
        assert_eq!(
            backend.serves(&orch, None),
            vec![ServedVerb {
                verb: Verb::Session,
                wire: Wire::AgyAcp,
            }]
        );
        assert!(backend
            .response_completion_availability(&orch, None)
            .is_err());
        assert!(backend.native_tools_removed().is_err());
        assert!(backend.takes_input_only_between_turns());
        let declared = backend.declared_models();
        assert_eq!(
            declared.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            cairn_models::types::catalog::AGY_MODELS
        );
        assert!(declared.iter().all(|model| !model.is_default
            && model.context_window
                == Some(cairn_models::types::catalog::AGY_GEMINI_4_CONTEXT_WINDOW)
            && !model.supported_reasoning_efforts.is_empty()
            && model.default_reasoning_effort.as_deref() == Some("high")
            && model.serves
                == Some(vec![ServedVerb {
                    verb: Verb::Session,
                    wire: Wire::AgyAcp,
                }])));
    }

    /// Tenet 1472 at the catalog: once installed, an explicit Antigravity
    /// model is offered for a session and refused for every other verb.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_explicit_antigravity_model_is_offered_only_for_a_session() {
        use cairn_models::interface::{ModelScope, Models, OfferQuery};
        use cairn_models::types::catalog::{VerbKind, AGY_MODELS};
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let mut enabled = orch.enabled_providers();
        enabled.push(AGY_BACKEND_KEY.to_string());
        orch.update_settings(crate::models::UpdateSettings {
            enabled_providers: Some(enabled),
            ..Default::default()
        })
        .unwrap();
        let catalog = orch.catalog(&ModelScope::default()).unwrap();
        for slug in AGY_MODELS.iter().copied().chain(["gemini-4-neon-high"]) {
            let requested = format!("{AGY_BACKEND_KEY}/{slug}");
            assert!(
                catalog
                    .offer_for(OfferQuery {
                        requested: Some(&requested),
                        ..OfferQuery::new(VerbKind::Session)
                    })
                    .is_ok(),
                "{requested} as a session"
            );
            for verb in VerbKind::ALL
                .into_iter()
                .filter(|verb| *verb != VerbKind::Session)
            {
                assert!(
                    catalog
                        .offer_for(OfferQuery {
                            requested: Some(&requested),
                            ..OfferQuery::new(verb)
                        })
                        .is_err(),
                    "{requested} must not serve {verb:?}"
                );
            }
        }
    }

    /// Tenet 349: a Gemini model selected under Antigravity runs on
    /// Antigravity at every resolution a launch makes, and one whose provider
    /// was lost (only the bare name left) is refused, never run on Claude.
    #[test]
    fn a_gemini_model_selected_under_antigravity_never_lands_on_claude() {
        use crate::models::{Model, ModelSelection};
        for slug in cairn_models::types::catalog::AGY_MODELS
            .iter()
            .copied()
            .chain(["gemini-4-neon-high", "gemini-4-carbon-medium"])
        {
            let selected = ModelSelection::new(AGY_BACKEND_KEY, Model::new(slug));
            assert_eq!(
                super::super::effective_backend_name(Some(&selected), Some(slug)).as_deref(),
                Some(AGY_BACKEND_KEY)
            );
            assert_eq!(
                crate::execution::jobs::node_selection::pinned(Some(slug), Some(&selected))
                    .unwrap()
                    .backend,
                AGY_BACKEND_KEY
            );
            assert!(refuse_off_provider(AGY_BACKEND_KEY, Some(slug)).is_ok());

            // The bare name infers Claude; the launch refuses it.
            let inferred = super::super::effective_backend_name(None, Some(slug)).unwrap();
            assert_eq!(inferred, "claude", "the trap this guards");
            let refused = refuse_off_provider(&inferred, Some(slug)).unwrap_err();
            assert!(refused.contains("only on Antigravity"), "{refused}");
        }
        assert!(refuse_off_provider("claude", Some("sonnet")).is_ok());
    }

    #[tokio::test]
    async fn agy_success_settles_from_reader_thread_when_usage_needs_refresh() {
        let orch = crate::orchestrator::models::tests::bare_orchestrator().await;
        let db = orch.db.local.clone();
        db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','P','/tmp/agy-success',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j','agy','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j',1,'running','initial',1,1);
             UPDATE jobs SET current_turn_id='t',current_session_id='s' WHERE id='j';",
        ).await.unwrap();
        let process = crate::agent_process::process::ActiveProcess::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Some("s".into()),
            Some("j".into()),
        );
        orch.process_state
            .register_process("r".into(), process)
            .unwrap();
        orch.process_state.begin_turn("r", "t");
        let host = AgyReaderHost {
            transcripts: super::super::transcript_host::SessionTranscriptHost {
                orch: orch.clone(),
                emitter: orch.services.emitter.clone(),
                run_id: "r".into(),
                session_id: Some("s".into()),
                run_db: db.clone(),
            },
        };
        // ACP readers are std threads without an entered runtime. Keep this
        // current-thread runtime unpolled during completion, so the detached
        // usage probe cannot run a real CLI or hold up turn settlement.
        let state = thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            host.complete(AgyTurnEnd::Completed, false);
            run_backend_db(AGY_BACKEND_NAME, async move {
                db.read(|conn| {
                    Box::pin(async move {
                        let mut rows = conn
                            .query("SELECT state FROM turns WHERE id='t'", ())
                            .await?;
                        rows.next().await?.unwrap().text(0)
                    })
                })
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap()
        })
        .join()
        .expect("successful ACP completion must not panic");
        assert!(orch.process_state.is_warm("r"));
        assert_eq!(orch.process_state.get_current_turn_id("r"), None);
        assert!(orch
            .provider_usage_captures
            .lock()
            .unwrap()
            .contains(&("agy".to_string(), "agy".to_string())));
        assert_eq!(state, "complete");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn agy_reader_host_keeps_process_warm_when_host_cancel_beats_transition_to_warm() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let run_id = "run-agy-warm-cancel".to_string();
        let job_id = "job-agy-warm-cancel".to_string();
        let control: Arc<Mutex<Option<Box<dyn cairn_models::interface::session::SessionControl>>>> =
            Arc::new(Mutex::new(None));
        let process = crate::agent_process::process::ActiveProcess::new(
            Arc::new(Mutex::new(None)),
            control,
            Some("sess-agy".to_string()),
            Some(job_id.clone()),
        );
        orch.process_state
            .register_process(run_id.clone(), process)
            .unwrap();

        let host = Arc::new(AgyReaderHost {
            transcripts: super::super::transcript_host::SessionTranscriptHost {
                orch: orch.clone(),
                emitter: orch.services.emitter.clone(),
                run_id: run_id.clone(),
                session_id: Some("sess-agy".to_string()),
                run_db: orch.db.local.clone(),
            },
        });

        // 1. Reproduce the 2 ms ACP cancel race: stop.rs holds job_launch_lock
        //    and has NOT yet called transition_to_warm when reader_thread calls
        //    host.complete(..., host_requested: true).
        let lock = orch.job_launch_lock(&job_id);
        let guard = lock.lock().unwrap();
        assert!(!orch.process_state.is_warm(&run_id));
        let host_bg = Arc::clone(&host);
        let handle = thread::spawn(move || {
            host_bg.complete(
                AgyTurnEnd::Interrupted {
                    message: "Antigravity turn interrupted by operator".to_string(),
                    host_requested: true,
                },
                false,
            );
        });
        thread::sleep(std::time::Duration::from_millis(30));
        orch.process_state.transition_to_warm(&run_id);
        drop(guard);
        handle.join().unwrap();

        assert_eq!(
            orch.process_state.has_process(&run_id),
            Some(true),
            "host-requested ACP cancel arriving before transition_to_warm must keep the process warm"
        );
        assert!(orch.process_state.is_warm(&run_id));

        // 2. Artifact handoff Interrupted keeps the process registered and warm.
        host.complete(
            AgyTurnEnd::Interrupted {
                message: "Antigravity turn stopped after artifact handoff".to_string(),
                host_requested: true,
            },
            true,
        );
        assert_eq!(
            orch.process_state.has_process(&run_id),
            Some(true),
            "artifact handoff ACP cancel must keep the process warm"
        );
        assert!(orch.process_state.is_warm(&run_id));

        // 3. Unsolicited provider cancel when NOT host-warmed retires the process.
        let unsolicited_run = "run-agy-unsolicited-cancel".to_string();
        let proc2 = crate::agent_process::process::ActiveProcess::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Some("sess-agy-2".to_string()),
            None,
        );
        orch.process_state
            .register_process(unsolicited_run.clone(), proc2)
            .unwrap();
        let host2 = AgyReaderHost {
            transcripts: super::super::transcript_host::SessionTranscriptHost {
                orch: orch.clone(),
                emitter: orch.services.emitter.clone(),
                run_id: unsolicited_run.clone(),
                session_id: Some("sess-agy-2".to_string()),
                run_db: orch.db.local.clone(),
            },
        };
        host2.complete(
            AgyTurnEnd::Interrupted {
                message: "Antigravity cancelled the turn".to_string(),
                host_requested: false,
            },
            false,
        );
        assert_eq!(
            orch.process_state.has_process(&unsolicited_run),
            Some(false),
            "unsolicited provider cancel must retire the process"
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn open_time_provider_refused_arms_hold_after_prepared_turn_attachment() {
        use cairn_models::interface::session::{
            LaunchedSession, SessionHost, SessionProvider, SessionSpec,
        };

        struct SignedOutAgy;
        impl SessionProvider for SignedOutAgy {
            fn open(
                &self,
                _host: &dyn SessionHost,
                _spec: SessionSpec,
            ) -> Result<LaunchedSession, SessionError> {
                Err(SessionError::ProviderRefused {
                    refusal: ProviderRefusal::AuthenticationRequired,
                    evidence: "Authentication required".to_string(),
                })
            }
        }

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let local_db = crate::storage::LocalDb::open_migrated_for_test(root.join("orch.db"))
            .await
            .unwrap();
        let search =
            Arc::new(crate::storage::SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(crate::db::DbState::new(Arc::new(local_db), search));
        let services = Arc::new(crate::services::testing::TestServicesBuilder::new().build());
        let base_runtime = crate::orchestrator::models::ModelRuntime::local(
            services.process.clone(),
            cairn_models::managed::ManagedTools::for_host(),
        );
        let runtime = crate::orchestrator::models::ModelRuntime {
            agy: Arc::new(SignedOutAgy),
            ..base_runtime
        };
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::resource_support::testing::port(),
        )
        .models_runtime(runtime)
        .build();

        let db = orch.db.local.clone();
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w-ref', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-ref', 'w-ref', 'P', 'PREF', '/tmp/pref', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-ref', 'p-ref', 'running', 1, 1);",
        )
        .await
        .unwrap();
        crate::sessions::queries::create_with_id(&db, "sess-ref", Some("job-ref"), None, "agy")
            .await
            .unwrap();
        db.execute_batch(
            "INSERT INTO runs(id, project_id, job_id, session_id, status, start_mode, created_at, updated_at)
             VALUES ('run-ref', 'p-ref', 'job-ref', 'sess-ref', 'starting', 'new', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('turn-ref', 'sess-ref', 'run-ref', 'job-ref', 1, 'pending', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-ref' WHERE id = 'job-ref';",
        )
        .await
        .unwrap();

        let home_uri = "cairn://p/PREF/1/1/builder".to_string();
        let audience = crate::mcp::run_bearer::audience_for_host("127.0.0.1");
        let mcp_bearer = orch
            .run_bearers
            .mint("run-ref", &home_uri, audience.clone())
            .unwrap();
        let bearer_token =
            crate::mcp::run_bearer::service_credential(&mcp_bearer, &audience).unwrap();
        assert!(orch.run_bearers.verify(&bearer_token, &audience).is_ok());
        let cfg = SessionConfig {
            run_id: "run-ref".to_string(),
            working_dir: "/tmp".to_string(),
            project_id: "p-ref".to_string(),
            project_key: "PREF".to_string(),
            prompt: "hi".to_string(),
            goal_objective: None,
            clear_native_goal: false,
            message_content: crate::agent_process::stdin::MessageContent::text("hi"),
            opening_author: cairn_models::interface::session::InputAuthor::Operator,
            system_prompt_content: None,
            system_prompt_dynamic_tail: None,
            model: Some(crate::models::Model::new("gemini-4-neon")),
            session_start: super::super::SessionStart::New {
                session_id: "sess-ref".to_string(),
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
            is_ephemeral_call: false,
            held_at_gate: false,
        };

        // Mirror ordinary_admission::start_leased_inner: hold job_launch_lock
        // across start_session -> capture_process_identity -> pending->running
        // turn attachment, then drop the lock.
        let orch_clone = orch.clone();
        tokio::task::spawn_blocking(move || {
            let lock = orch_clone.job_launch_lock("job-ref");
            let guard = lock.lock().unwrap();
            let admitted = crate::backends::Admitted::for_test(None);
            AgyBackend
                .start_session(cfg, &orch_clone, admitted)
                .expect("open-time ProviderRefused should return Ok for admission handoff");
            let identity = orch_clone
                .process_state
                .capture_process_identity("run-ref")
                .expect("placeholder process registered for admission handoff");
            // Transition prepared turn pending -> running and publish on process.
            let db_run = orch_clone.db.local.clone();
            run_backend_db(AGY_BACKEND_NAME, async move {
                db_run
                    .execute(
                        "UPDATE turns SET state = 'running', updated_at = 2 WHERE id = 'turn-ref' AND state = 'pending'",
                        (),
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
            .unwrap();
            orch_clone
                .process_state
                .begin_turn_if_identity(&identity, "turn-ref")
                .expect("placeholder process adopts prepared turn");
            drop(guard);
        })
        .await
        .unwrap();

        // Wait for the spawned hold thread to yield the turn, arm the hold,
        // remove the placeholder process, and finalize the run.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let hold_gate = db
                .query_opt_text(
                    "SELECT resume_gate FROM provider_limit_holds WHERE job_id = 'job-ref' AND state = 'active'",
                    (),
                )
                .await
                .unwrap();
            let run_status = db
                .query_opt_text("SELECT status FROM runs WHERE id = 'run-ref'", ())
                .await
                .unwrap();
            if hold_gate.is_some()
                && run_status.as_deref() == Some("exited")
                && orch.process_state.has_process("run-ref") == Some(false)
            {
                assert_eq!(hold_gate.as_deref(), Some("authentication_required"));
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for open-time provider hold (gate={hold_gate:?}, run_status={run_status:?}, has_process={:?})",
                orch.process_state.has_process("run-ref")
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let run_status = db
            .query_opt_text("SELECT status FROM runs WHERE id = 'run-ref'", ())
            .await
            .unwrap();
        assert_eq!(run_status.as_deref(), Some("exited"));
        assert!(
            orch.run_bearers.verify(&bearer_token, &audience).is_err(),
            "open-time refusal finalization must revoke the run's MCP bearer"
        );

        let turn_state = db
            .query_opt_text("SELECT state || ':' || COALESCE(yield_reason, '') FROM turns WHERE id = 'turn-ref'", ())
            .await
            .unwrap();
        assert_eq!(turn_state.as_deref(), Some("yielded:provider_limit"));

        let error_count = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE run_id = 'run-ref' AND event_type = 'error'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            error_count,
            Some(0),
            "open-time provider refusal must not write an error transcript row"
        );
    }

    /// A recovered replacement starts Antigravity cold. Through the production
    /// backend, facet and ACP client, the recorded safe seed leads the corrected
    /// message in the one real `session/prompt` the process receives, exactly
    /// once; the conversation is new (never resumed or forked), the seed is not
    /// carried as residence instructions, and nothing of the abandoned
    /// conversation reaches the wire. The "process" is a scripted ACP peer on a
    /// socket pair, so no CLI, sign-in or network is involved.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovered_replacement_reaches_agy_as_one_prompt_leading_seed_and_correction() {
        use cairn_models::interface::session::{Cli, CodexModels, SessionHost};
        use cairn_platform::services::process::{ChildProcess, SpawnConfig};
        use serde_json::{json, Value};
        use std::io::{BufRead, BufReader, Write};
        use std::os::unix::net::UnixStream;
        use std::sync::OnceLock;

        const SAFE: &str = "SAFE_PREFIX_CANARY: the operator asked for the parser fix";
        const CORRECTION: &str = "CORRECTED_MESSAGE_CANARY: fix the lexer instead";
        const ABANDONED: [&str; 3] = [
            "ABANDONED_MESSAGE_CANARY",
            "ABANDONED_REPLY_CANARY",
            "ABANDONED_CONVERSATION_CANARY",
        ];
        const RUN: &str = "run-rep";

        type Frames = Arc<Mutex<Vec<Value>>>;

        struct PipeChild {
            stdin: Option<UnixStream>,
            stdout: Option<UnixStream>,
        }
        impl ChildProcess for PipeChild {
            // No such process: nothing Cairn signals by pid can land anywhere.
            fn id(&self) -> u32 {
                3_999_999
            }
            fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
                self.stdout
                    .take()
                    .map(|out| Box::new(BufReader::new(out)) as Box<dyn BufRead + Send>)
            }
            fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
                None
            }
            fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
                self.stdin
                    .take()
                    .map(|input| Box::new(input) as Box<dyn Write + Send>)
            }
            fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
                Ok(None)
            }
            fn kill(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        fn respond(out: &mut UnixStream, id: &Value, result: Value) {
            let mut line =
                serde_json::to_string(&json!({"jsonrpc": "2.0", "id": id, "result": result}))
                    .unwrap();
            line.push('\n');
            let _ = out.write_all(line.as_bytes());
        }

        /// The agy side of the pipe: records every frame Cairn writes, answers
        /// the handshake, reports Cairn's tools listed during the warm-up, and
        /// leaves the real prompt open (its delivery is the question here).
        fn serve(stream: UnixStream, frames: Frames, orch: Arc<OnceLock<Orchestrator>>) {
            let mut out = stream.try_clone().unwrap();
            let mut reader = BufReader::new(stream);
            let mut warmup: Option<Value> = None;
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
                let Ok(frame) = serde_json::from_str::<Value>(line.trim()) else {
                    continue;
                };
                frames.lock().unwrap().push(frame.clone());
                let id = frame.get("id").cloned().unwrap_or(Value::Null);
                match frame["method"].as_str().unwrap_or_default() {
                    "initialize" => respond(&mut out, &id, json!({"protocolVersion": 1})),
                    "session/new" | "session/resume" | "session/fork" | "session/load" => respond(
                        &mut out,
                        &id,
                        json!({
                            "sessionId": "conv-successor",
                            "_meta": {"antigravity": {"tier": {
                                "id": "g1-ultra-lite-tier", "name": "Google AI Ultra"
                            }}}
                        }),
                    ),
                    "session/set_config_option" => {
                        respond(&mut out, &id, json!({"configOptions": []}))
                    }
                    "session/prompt" if frame["params"]["prompt"][0]["text"] == "." => {
                        warmup = Some(id);
                        orch.get()
                            .expect("orchestrator set before launch")
                            .run_bearers
                            .mark_tools_listed(&crate::mcp::run_bearer::BearerScope::Run(
                                RUN.to_string(),
                            ));
                    }
                    "session/cancel" => {
                        if let Some(warmup) = warmup.take() {
                            respond(&mut out, &warmup, json!({"stopReason": "cancelled"}));
                        }
                    }
                    _ => {}
                }
            }
        }

        struct AcpPipeHost {
            frames: Frames,
            orch: Arc<OnceLock<Orchestrator>>,
            spawned: Mutex<Vec<SpawnConfig>>,
            placed: Mutex<Vec<(String, String)>>,
        }
        impl SessionHost for AcpPipeHost {
            fn name(&self) -> &str {
                "acp-pipe-host"
            }
            fn resolve_cli(&self, _cli: Cli) -> Result<String, SessionError> {
                Err(SessionError::CliNotFound("no other CLI here".to_string()))
            }
            // A path that runs nothing, should anything try to execute it.
            fn resolve_agy(&self) -> Result<String, SessionError> {
                Ok("/nonexistent/acp-pipe/agy".to_string())
            }
            fn prepare_agy(&self, _home: &str, _residence: &str) -> Result<(), SessionError> {
                Ok(())
            }
            fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
                self.spawned.lock().unwrap().push(config);
                let (cairn_end, agy_end) = UnixStream::pair().map_err(|e| e.to_string())?;
                let frames = Arc::clone(&self.frames);
                let orch = Arc::clone(&self.orch);
                thread::spawn(move || serve(agy_end, frames, orch));
                Ok(Box::new(PipeChild {
                    stdin: Some(cairn_end.try_clone().map_err(|e| e.to_string())?),
                    stdout: Some(cairn_end),
                }))
            }
            fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
                self.placed.lock().unwrap().push((
                    format!("{dir}/{name}"),
                    String::from_utf8_lossy(contents).into_owned(),
                ));
                Ok(format!("{dir}/{name}"))
            }
            fn prepare_codex_home(&self, _models: CodexModels<'_>) -> Result<String, SessionError> {
                Err(SessionError::Setup("no Codex here".to_string()))
            }
        }

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let local_db = crate::storage::LocalDb::open_migrated_for_test(root.join("orch.db"))
            .await
            .unwrap();
        let search =
            Arc::new(crate::storage::SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(crate::db::DbState::new(Arc::new(local_db), search));
        let services = Arc::new(crate::services::testing::TestServicesBuilder::new().build());
        let host = Arc::new(AcpPipeHost {
            frames: Arc::new(Mutex::new(Vec::new())),
            orch: Arc::new(OnceLock::new()),
            spawned: Mutex::new(Vec::new()),
            placed: Mutex::new(Vec::new()),
        });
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
            crate::resource_support::testing::port(),
        )
        .models_runtime(runtime)
        .build();
        assert!(host.orch.set(orch.clone()).is_ok());
        // Hold the post-launch usage probe's reservation, so no agy CLI runs.
        orch.provider_usage_captures
            .lock()
            .unwrap()
            .insert((AGY_BACKEND_KEY.to_string(), AGY_BACKEND_KEY.to_string()));

        // The job's abandoned conversation, which the replacement must not
        // carry, and the successor session the recovery rotated onto.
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

        // The recovered branch's composition: the recorded seed, framed as a
        // replacement seed is, leads the corrected message as one prompt.
        let seed = crate::execution::jobs::lifecycle::build_reseed_seed_content(SAFE, None);
        let prompt = crate::execution::jobs::lifecycle::apply_reseed_seed(
            CORRECTION.to_string(),
            Some(&crate::execution::jobs::lifecycle::ReseedOutcome {
                new_session_id: "sess-successor".to_string(),
                seed_content: seed.clone(),
            }),
        );

        let home_uri = "cairn://p/PREP/1/1/builder".to_string();
        let audience = crate::mcp::run_bearer::audience_for_host("127.0.0.1");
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
            is_ephemeral_call: false,
            held_at_gate: false,
        };

        let launch_orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            AgyBackend.start_session(cfg, &launch_orch, crate::backends::Admitted::for_test(None))
        })
        .await
        .unwrap()
        .expect("the recovered replacement opens and dispatches its turn");

        let is_real_prompt = |frame: &Value| {
            frame["method"] == "session/prompt" && frame["params"]["prompt"][0]["text"] != "."
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !host.frames.lock().unwrap().iter().any(is_real_prompt) {
            assert!(
                std::time::Instant::now() < deadline,
                "agy never received the replacement prompt"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Let anything written after the prompt arrive before reading the wire.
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
        assert_eq!(prompts[0]["params"]["sessionId"], "conv-successor");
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

        // Across every frame of the session: the seed and correction travel
        // once, and nothing of the abandoned conversation travels at all.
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

        // The seed is the prompt's, not the residence's: no placed file (the
        // agent definition carrying the instructions, the MCP config) holds it.
        let placed = host.placed.lock().unwrap().clone();
        assert!(!placed.is_empty(), "the residence was placed");
        for (path, contents) in &placed {
            for marker in [SAFE, CORRECTION].iter().chain(ABANDONED.iter()) {
                assert!(!contents.contains(marker), "{path} carries {marker}");
            }
        }
    }
}
